"""Core storage engine for the thin-section masking service.

Responsibilities
----------------
* Serve a 8192x8192 uint16-LE grayscale RAW image from a local volume.
* Apply mask transactions (<=2 non-overlapping rectangles zeroed out) with
  WAL-grade durability: an undo log is written and fsynced *before* the image
  is touched, the commit record is written and fsynced *after* the image is
  fully updated and fsynced.  Recovery rolls back uncommitted transactions
  and rolls forward committed ones.
* Give every download a consistent snapshot: a reader/writer lock guarantees
  the image is never modified while a download is streaming.  A mask
  transaction waits for in-flight downloads to finish; downloads that start
  after the commit observe the new version only.

On-disk layout under DATA_DIR
-----------------------------
    image.raw            128 MiB image, modified in place
    meta.db(+ -wal/-shm) SQLite in WAL mode, synchronous=FULL: tx journal
    wal/undo-<txid>.bin  undo log: header + original bytes of masked rects
    wal/undo-<txid>.tmp  staging file, atomically renamed to .bin
    logs/app.log         small rotating application log

Disk budget: a mask transaction only adds the undo log (sum of masked rect
bytes, capped at 16 MiB) plus a few KiB of SQLite WAL and log lines, so the
peak of *new* data stays far below the 17 MiB drill limit.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
import sqlite3
import struct
import threading
import time
import uuid
from pathlib import Path

IMG_W = IMG_H = 8192
BPP = 2  # 16-bit little-endian grayscale
ROW_BYTES = IMG_W * BPP
IMG_SIZE = IMG_W * IMG_H * BPP  # 128 MiB

MAX_RECTS = 2
# Undo-log budget guard: keeps peak new-data (undo + sqlite wal + logs) < 17 MiB.
MAX_MASK_BYTES = 16 * 1024 * 1024

UNDO_MAGIC = b"MWAL0001"
_HDR = struct.Struct("<8s32sI")        # magic, txid hex, rect count
_RCT = struct.Struct("<IIIIQ32s")      # x, y, w, h, data_len, sha256(data)

# Transaction states persisted in meta.db
ST_WAITING = "waiting"        # accepted, waiting for in-flight downloads
ST_PREPARED = "prepared"      # undo log durable, image not yet touched
ST_APPLYING = "applying"      # image being zeroed (partially on disk)
ST_COMMITTED = "committed"    # commit record durable -> mask is confirmed
ST_DONE = "done"              # undo log checkpointed away
ST_ROLLEDBACK = "rolledback"  # recovery restored the old image
ST_FAILED = "failed"          # unrecoverable (should never happen)

PENDING_STATES = (ST_WAITING, ST_PREPARED, ST_APPLYING, ST_COMMITTED)


class ConflictError(Exception):
    """Another mask transaction is currently in progress."""


class ValidationError(Exception):
    """Rectangle set failed validation."""


class RWLock:
    """Reader-preference read/write lock.

    Readers are only blocked while a writer is actively modifying the image;
    a writer waits until all in-flight readers have drained.  This gives every
    download a consistent snapshot while keeping reads cheap.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self.readers = 0
        self.writer = False
        self.waiting_writers = 0

    def acquire_read(self) -> None:
        with self._cond:
            while self.writer:
                self._cond.wait()
            self.readers += 1

    def release_read(self) -> None:
        with self._cond:
            self.readers -= 1
            if self.readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self.waiting_writers += 1
            try:
                while self.writer or self.readers > 0:
                    self._cond.wait()
                self.writer = True
            finally:
                self.waiting_writers -= 1

    def release_write(self) -> None:
        with self._cond:
            self.writer = False
            self._cond.notify_all()

    def stats(self) -> dict:
        with self._cond:
            return {
                "active_readers": self.readers,
                "writer_active": self.writer,
                "waiting_writers": self.waiting_writers,
            }


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class MaskStore:
    def __init__(self, data_dir: str | os.PathLike, test_hooks: bool = False) -> None:
        self.dir = Path(data_dir)
        self.wal_dir = self.dir / "wal"
        self.image_path = self.dir / "image.raw"
        self.db_path = self.dir / "meta.db"
        self.wal_dir.mkdir(parents=True, exist_ok=True)
        self.rw = RWLock()
        self.tx_lock = threading.Lock()  # one mask transaction at a time
        self.test_hooks = test_hooks
        self._crash_point: str | None = None
        self._hw_lock = threading.Lock()
        self._disk_hw = 0  # high-water mark of new-data bytes (wal+db+logs)
        self._init_db()
        self.recover()

    # -------------------------------------------------- disk budget gauge
    def _measure_new_data(self) -> int:
        """Allocated bytes of everything the service adds on top of the given
        sample data: wal/ (undo logs, staging), meta.db* (tx journal) and
        logs/.  Updates the high-water mark; called at every protocol step so
        even short-lived undo logs are accounted for exactly."""
        total = 0
        for d in (self.wal_dir, self.dir / "logs"):
            try:
                entries = list(d.iterdir())
            except FileNotFoundError:
                continue
            for p in entries:
                try:
                    total += p.stat().st_blocks * 512
                except FileNotFoundError:
                    pass
        for name in ("meta.db", "meta.db-wal", "meta.db-shm"):
            try:
                total += (self.dir / name).stat().st_blocks * 512
            except FileNotFoundError:
                pass
        with self._hw_lock:
            self._disk_hw = max(self._disk_hw, total)
            hw = self._disk_hw
        return total

    def disk_gauge(self) -> dict:
        current = self._measure_new_data()
        with self._hw_lock:
            hw = self._disk_hw
        return {"new_data_bytes": current, "new_data_highwater_bytes": hw}

    def reset_highwater(self) -> None:
        current = self._measure_new_data()
        with self._hw_lock:
            self._disk_hw = current

    # ------------------------------------------------------------------ db
    def _db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _init_db(self) -> None:
        with self._db() as c:
            c.execute(
                """CREATE TABLE IF NOT EXISTS mask_tx(
                       txid TEXT PRIMARY KEY,
                       state TEXT NOT NULL,
                       rects TEXT NOT NULL,
                       created_at REAL NOT NULL,
                       updated_at REAL NOT NULL,
                       note TEXT)"""
            )

    def _insert_tx(self, txid: str, rects: list[dict]) -> None:
        now = time.time()
        with self._db() as c:
            c.execute(
                "INSERT INTO mask_tx(txid,state,rects,created_at,updated_at) VALUES(?,?,?,?,?)",
                (txid, ST_WAITING, json.dumps(rects), now, now),
            )

    def _set_state(self, txid: str, state: str, note: str | None = None) -> None:
        with self._db() as c:
            c.execute(
                "UPDATE mask_tx SET state=?, updated_at=?, note=COALESCE(?,note) WHERE txid=?",
                (state, time.time(), note, txid),
            )

    def get_tx(self, txid: str) -> dict | None:
        with self._db() as c:
            row = c.execute("SELECT * FROM mask_tx WHERE txid=?", (txid,)).fetchone()
        return dict(row) if row else None

    def list_tx(self) -> list[dict]:
        with self._db() as c:
            rows = c.execute("SELECT * FROM mask_tx ORDER BY created_at DESC").fetchall()
        return [dict(r) for r in rows]

    def version(self) -> int:
        with self._db() as c:
            n = c.execute(
                "SELECT COUNT(*) FROM mask_tx WHERE state IN (?,?)", (ST_COMMITTED, ST_DONE)
            ).fetchone()[0]
        return int(n)

    # ------------------------------------------------------------- recovery
    def recover(self) -> list[str]:
        """Run at startup, before serving.  Returns human-readable actions."""
        actions: list[str] = []
        self._measure_new_data()  # crash leftovers (undo logs) still on disk
        # 1. stale staging files from a crash mid-undo-write
        for p in self.wal_dir.glob("undo-*.tmp"):
            p.unlink()
            actions.append(f"discarded stale staging file {p.name}")
        # 2. resolve every non-terminal transaction
        for tx in self.list_tx():
            txid, state = tx["txid"], tx["state"]
            undo = self.wal_dir / f"undo-{txid}.bin"
            if state in (ST_WAITING, ST_PREPARED, ST_APPLYING):
                if undo.exists():
                    self._rollback_from_undo(txid, undo)
                    actions.append(f"rolled back {state} tx {txid[:8]} from undo log")
                elif state == ST_APPLYING:
                    self._set_state(txid, ST_FAILED, "undo log missing at recovery")
                    actions.append(f"CRITICAL: tx {txid[:8]} applying but undo log missing")
                    continue
                # waiting/prepared without undo: image was never touched
                self._set_state(txid, ST_ROLLEDBACK)
            elif state == ST_COMMITTED:
                if undo.exists():
                    # committed but checkpoint (undo delete) did not finish: redo
                    rects = json.loads(tx["rects"])
                    self._apply_zero(rects)
                    self._fsync_image()
                    undo.unlink()
                    _fsync_dir(self.wal_dir)
                    actions.append(f"redid committed tx {txid[:8]} and checkpointed undo log")
                self._set_state(txid, ST_DONE)
        # 3. orphan undo logs whose tx is already terminal (crash after unlink
        #    but before the directory fsync made the delete durable)
        for p in self.wal_dir.glob("undo-*.bin"):
            txid = p.name[len("undo-"):-len(".bin")]
            tx = self.get_tx(txid)
            if tx is None or tx["state"] in (ST_DONE, ST_ROLLEDBACK, ST_FAILED):
                p.unlink()
                actions.append(f"removed orphan undo log {p.name}")
        if actions:
            _fsync_dir(self.wal_dir)
        self._measure_new_data()
        return actions

    # ------------------------------------------------------------ undo/redo
    def _read_rect(self, img, r: dict) -> bytes:
        buf = bytearray()
        span = r["w"] * BPP
        for y in range(r["y"], r["y"] + r["h"]):
            img.seek(y * ROW_BYTES + r["x"] * BPP)
            buf += img.read(span)
        return bytes(buf)

    def _write_undo(self, txid: str, rects: list[dict]) -> None:
        tmp = self.wal_dir / f"undo-{txid}.tmp"
        fin = self.wal_dir / f"undo-{txid}.bin"
        blobs = []
        with open(self.image_path, "rb") as img:
            for r in rects:
                blobs.append((r, self._read_rect(img, r)))
        with open(tmp, "wb") as f:
            f.write(_HDR.pack(UNDO_MAGIC, txid.encode(), len(rects)))
            for r, data in blobs:
                f.write(_RCT.pack(r["x"], r["y"], r["w"], r["h"], len(data),
                                  hashlib.sha256(data).digest()))
            for _, data in blobs:
                f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, fin)          # atomic publish
        _fsync_dir(self.wal_dir)      # make the rename durable

    def _parse_undo(self, path: Path) -> list[tuple[dict, bytes]]:
        raw = path.read_bytes()
        magic, txid, count = _HDR.unpack_from(raw, 0)
        if magic != UNDO_MAGIC:
            raise ValueError(f"bad undo magic in {path}")
        off = _HDR.size
        metas = []
        for _ in range(count):
            x, y, w, h, dlen, digest = _RCT.unpack_from(raw, off)
            off += _RCT.size
            metas.append(({"x": x, "y": y, "w": w, "h": h}, dlen, digest))
        blobs = []
        for rect, dlen, digest in metas:
            data = raw[off:off + dlen]
            off += dlen
            if len(data) != dlen or hashlib.sha256(data).digest() != digest:
                raise ValueError(f"undo log {path} corrupt for rect {rect}")
            blobs.append((rect, data))
        if off != len(raw):
            raise ValueError(f"undo log {path} has trailing garbage")
        return blobs

    def _rollback_from_undo(self, txid: str, undo: Path) -> None:
        blobs = self._parse_undo(undo)  # verify everything before touching image
        with open(self.image_path, "r+b") as img:
            for rect, data in blobs:
                span = rect["w"] * BPP
                for i, y in enumerate(range(rect["y"], rect["y"] + rect["h"])):
                    img.seek(y * ROW_BYTES + rect["x"] * BPP)
                    img.write(data[i * span:(i + 1) * span])
            img.flush()
            os.fsync(img.fileno())
        undo.unlink()
        _fsync_dir(self.wal_dir)

    def _apply_zero(self, rects: list[dict]) -> None:
        with open(self.image_path, "r+b") as img:
            for r in rects:
                row = b"\x00" * (r["w"] * BPP)
                for y in range(r["y"], r["y"] + r["h"]):
                    img.seek(y * ROW_BYTES + r["x"] * BPP)
                    img.write(row)
            img.flush()
            os.fsync(img.fileno())

    def _fsync_image(self) -> None:
        fd = os.open(self.image_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # --------------------------------------------------------- test hooks
    def arm_crash(self, point: str) -> None:
        if not self.test_hooks:
            raise ValidationError("test hooks disabled")
        if point not in ("mid_apply", "after_commit"):
            raise ValidationError(f"unknown crash point {point!r}")
        self._crash_point = point

    def _maybe_crash(self, point: str) -> None:
        if self._crash_point == point:
            self._crash_point = None
            # Hard stop, no cleanup: equivalent to `docker compose kill -s SIGKILL`.
            os.kill(os.getpid(), signal.SIGKILL)

    # -------------------------------------------------------------- masking
    @staticmethod
    def validate(rects: list[dict]) -> None:
        if not 1 <= len(rects) <= MAX_RECTS:
            raise ValidationError(f"need 1..{MAX_RECTS} rectangles")
        total = 0
        norm = []
        for r in rects:
            try:
                x, y, w, h = int(r["x"]), int(r["y"]), int(r["w"]), int(r["h"])
            except (KeyError, TypeError, ValueError):
                raise ValidationError(f"bad rectangle {r!r}")
            if x < 0 or y < 0 or w <= 0 or h <= 0:
                raise ValidationError(f"rectangle out of range: {r!r}")
            if x + w > IMG_W or y + h > IMG_H:
                raise ValidationError(f"rectangle exceeds image bounds: {r!r}")
            total += w * h * BPP
            norm.append((x, y, w, h))
        if total > MAX_MASK_BYTES:
            raise ValidationError(
                f"mask covers {total} bytes, limit is {MAX_MASK_BYTES} (disk budget)")
        if len(norm) == 2:
            (x1, y1, w1, h1), (x2, y2, w2, h2) = norm
            if x1 < x2 + w2 and x2 < x1 + w1 and y1 < y2 + h2 and y2 < y1 + h1:
                raise ValidationError("rectangles overlap")

    def submit_mask(self, rects: list[dict]) -> dict:
        """Run one mask transaction to durable commit.  Blocks while downloads
        are in flight; returns the final transaction row (state == done)."""
        self.validate(rects)
        if not self.tx_lock.acquire(blocking=False):
            raise ConflictError("another mask transaction is in progress")
        try:
            txid = uuid.uuid4().hex
            self._insert_tx(txid, rects)              # state: waiting
            self.rw.acquire_write()                   # wait for downloads to drain
            try:
                self._write_undo(txid, rects)         # 1. WAL: undo log durable
                self._measure_new_data()
                self._set_state(txid, ST_PREPARED)
                self._set_state(txid, ST_APPLYING)
                self._apply_staged(txid, rects)       # 2. zero rects (crash hook inside)
                self._fsync_image()
                self._measure_new_data()
                self._set_state(txid, ST_COMMITTED)   # 3. commit record durable
                self._measure_new_data()
                self._maybe_crash("after_commit")
                (self.wal_dir / f"undo-{txid}.bin").unlink(missing_ok=True)  # 4. checkpoint
                _fsync_dir(self.wal_dir)
                self._set_state(txid, ST_DONE)
                self._measure_new_data()
            finally:
                self.rw.release_write()
            return self.get_tx(txid)
        finally:
            self.tx_lock.release()

    def _apply_staged(self, txid: str, rects: list[dict]) -> None:
        """Zero rect by rect, fsyncing between rects so a mid-apply crash
        leaves a genuinely partial image on disk (drill crash point #1)."""
        with open(self.image_path, "r+b") as img:
            for i, r in enumerate(rects):
                row = b"\x00" * (r["w"] * BPP)
                for y in range(r["y"], r["y"] + r["h"]):
                    img.seek(y * ROW_BYTES + r["x"] * BPP)
                    img.write(row)
                img.flush()
                os.fsync(img.fileno())
                if i == 0:
                    self._maybe_crash("mid_apply")
