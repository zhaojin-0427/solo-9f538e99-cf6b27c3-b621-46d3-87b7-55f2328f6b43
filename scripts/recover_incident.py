#!/usr/bin/env python3
"""Incident recovery drill for the missing-image volume.

Scenario (the task's incident)
------------------------------
A micrograph volume is restored from backup with **only image.raw missing**.
The journal already contains three mask transactions:

  tx1  confirmed (done)  rect RA                -> version 1
  tx2  confirmed (done)  rect RB                -> version 2
  tx3  uncommitted, partially overlapping the
       old frames; killed with SIGKILL right
       after its first rectangle hit disk
       (state=applying, durable undo log present)

The fixed service must, on startup recovery:
  * reconstruct image.raw byte-for-byte equal to the RAW at the second
    confirmation (deterministic pristine chain + replay of tx1/tx2 rects),
    with X-Image-Version / digest == 2's;
  * answer GET /mask/<orig-txid> as done / done / rolledback;
  * never serve a half-built image or confirm a new mask while recovering;
  * survive ANOTHER SIGKILL mid-reconstruction and still converge on the same
    volume after restart;
  * on a later ordinary restart (no new masks), write zero bytes to RAW
    (manifest fast path; proven here with a read-only image.raw and the
    /stats image_write_bytes counter);
  * keep the volume's allocated footprint (excluding the two shipped
    mask_sample_*.bin files) at or below 145 MiB throughout.

Runs the real app code as local subprocesses (same code the Docker image runs;
process SIGKILL is equivalent to `docker compose kill -s SIGKILL`).

Usage:
  /workspace/.venv/bin/python scripts/recover_incident.py            # full
  python3 scripts/recover_incident.py --data-root /tmp/inc          # custom root
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

WS = Path(__file__).resolve().parent.parent


def _pick_service_python() -> str:
    """Interpreter used for the seed/uvicorn subprocesses.

    The driver is stdlib-only and may be launched with a system python that
    lacks FastAPI; prefer the workspace venv (same convention as
    scripts/drill.py) and probe that it actually has the service deps."""
    candidates = []
    venv_py = WS / ".venv" / "bin" / "python"
    if venv_py.exists():
        candidates.append(str(venv_py))
    candidates.append(sys.executable)
    for py in candidates:
        try:
            probe = subprocess.run(
                [py, "-c", "import fastapi, uvicorn"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
            if probe.returncode == 0:
                return py
        except OSError:
            continue
    return sys.executable


PY = _pick_service_python()

IMG_W = IMG_H = 8192
BPP = 2
ROW_BYTES = IMG_W * BPP
IMG_BYTES = IMG_W * IMG_H * BPP  # 128 MiB
BUDGET_MIB = 145
BUDGET_BYTES = BUDGET_MIB * 2**20
EXCLUDED_SAMPLES = {"mask_sample_1.bin", "mask_sample_2.bin"}

# tx1 / tx2: the two confirmed masks (each one 2048x1024 px = 4 MiB, matching
# the two shipped mask samples).  Together they are the drill's R1/R2 pair, so
# the expected v2 digest is the known masked hash 46092ce2... when the base
# is the deterministic seed image.
RA = {"x": 512, "y": 512, "w": 2048, "h": 1024}
RB = {"x": 4096, "y": 4096, "w": 2048, "h": 1024}
CONFIRMED_RECTS = [RA, RB]
EXPECTED_V2_SHA = "46092ce28d98e95680e5b356cc40bbe241e3ab5de0c7ea8396441e77854dca60"

# tx3: two rects that partially overlap the old frames, mutually disjoint and
# within the 16 MiB request cap (2 MiB + 2 MiB).  T1's bottom strip lies
# outside RA; T2's origin lies above RB (used for crash-artifact checks).
T1 = {"x": 1024, "y": 768, "w": 1024, "h": 1024}   # overlaps RA (1024x768 px)
T2 = {"x": 4200, "y": 3500, "w": 1024, "h": 1024}   # overlaps RB (1024x428 px)
TX3_RECTS = [T1, T2]


# ---------------------------------------------------------------- helpers
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def materialize_expected(target: Path, pristine: Path, rects: list[dict]) -> str:
    """Write pristine with all rect spans zeroed; return its sha256."""
    spans: dict[int, list[tuple[int, int]]] = {}
    for r in rects:
        for y in range(r["y"], r["y"] + r["h"]):
            spans.setdefault(y, []).append((r["x"] * BPP, (r["x"] + r["w"]) * BPP))
    h = hashlib.sha256()
    with open(pristine, "rb") as fin, open(target, "wb") as fout:
        for y in range(IMG_H):
            row = bytearray(fin.read(ROW_BYTES))
            for a, b in spans.get(y, ()):  # type: ignore[arg-type]
                row[a:b] = b"\x00" * (b - a)
            fout.write(row)
            h.update(row)
    return h.hexdigest()


def volume_usage_excl_samples(vol: Path) -> int:
    """Allocated bytes (st_blocks*512) of every volume file except the two
    in-repo mask samples at the volume root."""
    total = 0
    for root, dirs, files in os.walk(vol):
        for name in dirs + files:
            p = Path(root) / name
            if name in EXCLUDED_SAMPLES and p.parent == vol:
                continue
            try:
                total += os.lstat(p).st_blocks * 512
            except FileNotFoundError:
                pass
    return total


def file_breakdown(vol: Path) -> dict:
    out = {}
    for p in sorted(vol.rglob("*")):
        if p.is_file():
            rel = str(p.relative_to(vol))
            out[rel] = {"size": p.stat().st_size,
                        "allocated": p.stat().st_blocks * 512}
    return out


class DiskSampler(threading.Thread):
    def __init__(self, vol: Path, interval: float = 0.002):
        super().__init__(daemon=True)
        self.vol = vol
        self.interval = interval
        self.samples: list[tuple[float, int]] = []
        self._stop_evt = threading.Event()

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                self.samples.append((time.time(), volume_usage_excl_samples(self.vol)))
            except FileNotFoundError:
                pass
            self._stop_evt.wait(self.interval)

    def stop(self) -> None:
        self._stop_evt.set()
        self.join(timeout=10)

    def peak(self) -> int:
        return max((u for _, u in self.samples), default=0)


def http_request(method: str, port: int, path: str, body=None,
                  timeout: float = 180.0):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    payload = json.dumps(body) if body is not None else None
    c.request(method, path, body=payload,
              headers={"Content-Type": "application/json"} if body is not None else {})
    r = c.getresponse()
    data = r.read()
    c.close()
    if data:
        try:
            return r.status, json.loads(data), dict(r.headers)
        except json.JSONDecodeError:
            return r.status, data, dict(r.headers)
    return r.status, {}, dict(r.headers)


def download_image(port: int) -> dict:
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=300)
    c.request("GET", "/image")
    r = c.getresponse()
    version = r.getheader("X-Image-Version")
    h = hashlib.sha256()
    buf = bytearray()
    n = 0
    while True:
        chunk = r.read(1 << 16)
        if not chunk:
            break
        h.update(chunk)
        buf += chunk
        n += len(chunk)
    c.close()
    return {"sha256": h.hexdigest(), "bytes": n, "version": version,
            "data": bytes(buf)}


class ReadyPoller(threading.Thread):
    """Hits /readyz while a recovery is supposed to be in flight; records any
    successful answer (the blocking lifespan should make the port unavailable
    until recovery completes)."""

    def __init__(self, port: int):
        super().__init__(daemon=True)
        self.port = port
        self.statuses: list[int] = []
        self.ready_bodies: list[dict] = []
        self._stop_evt = threading.Event()

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                code, body, _ = http_request("GET", self.port, "/readyz", timeout=2)
                self.statuses.append(code)
                if code == 200:
                    self.ready_bodies.append(body)
            except OSError:
                pass
            self._stop_evt.wait(0.01)

    def stop(self) -> None:
        self._stop_evt.set()
        self.join(timeout=5)


class Service:
    def __init__(self, vol: Path, port: int, log_path: Path,
                 crash_at: str | None = None):
        self.vol = vol
        self.port = port
        self.log_path = log_path
        self.crash_at = crash_at
        self.proc: subprocess.Popen | None = None
        self.logf = open(log_path, "ab")

    def seed(self) -> None:
        env = {**os.environ, "DATA_DIR": str(self.vol)}
        r = subprocess.run([PY, "-m", "app.seed"], cwd=WS, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"seed failed:\n{r.stdout}")

    def start(self, tag: str, wait_ready: bool = True, timeout: float = 150.0) -> None:
        env = {**os.environ, "DATA_DIR": str(self.vol), "TEST_HOOKS": "1"}
        if self.crash_at:
            env["MASK_RECOVERY_CRASH_AT"] = self.crash_at
        self.proc = subprocess.Popen(
            [PY, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port)],
            cwd=WS, stdout=self.logf, stderr=subprocess.STDOUT, env=env,
        )
        if wait_ready:
            self.wait_ready(timeout)

    def wait_ready(self, timeout: float = 150.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                tail = self.log_path.read_text(errors="replace")[-4000:] if self.log_path.exists() else ""
                raise RuntimeError(f"service exited early rc={self.proc.returncode}\n{tail}")
            try:
                code, body, _ = http_request("GET", self.port, "/readyz", timeout=2)
                if code == 200 and body.get("ready") is True:
                    return
            except OSError:
                pass
            time.sleep(0.25)
        raise RuntimeError("service did not become ready in time")

    def wait_exit(self, timeout: float = 30.0) -> int:
        assert self.proc is not None
        return self.proc.wait(timeout=timeout)

    def kill9(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait()

    def terminate(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        try:
            self.logf.close()
        except Exception:
            pass

    def log_tail(self, n: int = 3000) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-n:]
        except FileNotFoundError:
            return ""


# ---------------------------------------------------------------- fixture
def newest_tx_states(vol: Path) -> dict[str, str]:
    con = sqlite3.connect(vol / "meta.db")
    con.row_factory = sqlite3.Row
    rows = con.execute("SELECT txid,state,created_at FROM mask_tx ORDER BY created_at ASC, rowid ASC").fetchall()
    con.close()
    return {r["txid"]: r["state"] for r in rows}


def build_incident_fixture(sdir: Path, port: int) -> dict:
    """Create the exact incident volume: tx1/tx2 done, tx3 mid-apply SIGKILL,
    then image.raw removed (backup restore missing only that file)."""
    vol = sdir / "vol"
    vol.mkdir(parents=True, exist_ok=True)
    setup_log = sdir / "setup-service.log"
    svc = Service(vol, port, setup_log)
    try:
        svc.seed()
        pristine = sdir / "pristine.raw"
        shutil.copyfile(vol / "image.raw", pristine)

        expected_file = sdir / "expected-v2.raw"
        h_expected = materialize_expected(expected_file, pristine, CONFIRMED_RECTS)
        assert h_expected == EXPECTED_V2_SHA, f"expected v2 hash drift: {h_expected}"

        svc.start("setup")

        code, r1, _ = http_request("POST", port, "/mask", {"rects": [RA]}, timeout=180)
        assert code == 200, f"tx1 failed: {code} {r1}"
        assert r1["state"] == "done" and r1["version"] == 1, r1
        tx1 = r1["txid"]

        code, r2, _ = http_request("POST", port, "/mask", {"rects": [RB]}, timeout=180)
        assert code == 200, f"tx2 failed: {code} {r2}"
        assert r2["state"] == "done" and r2["version"] == 2, r2
        tx2 = r2["txid"]
        assert sha256_file(vol / "image.raw") == h_expected, "post-tx2 image hash mismatch"

        code, _, _ = http_request("POST", port, "/_test/arm", {"point": "mid_apply"})
        assert code == 200

        crash_client_error = None
        try:
            http_request("POST", port, "/mask", {"rects": TX3_RECTS}, timeout=60)
        except Exception as e:  # noqa: BLE001 - process dies mid-request
            crash_client_error = repr(e)

        rc = svc.wait_exit(timeout=30)
        assert rc == -signal.SIGKILL, f"setup service did not SIGKILL: rc={rc}"

        states = newest_tx_states(vol)
        assert states[tx1] == "done" and states[tx2] == "done", states
        pending = [t for t, s in states.items() if s == "applying"]
        assert len(pending) == 1, f"expected one applying tx, got {states}"
        tx3 = pending[0]

        undos = list((vol / "wal").glob("undo-*.bin"))
        assert len(undos) == 1, f"expected one undo log at crash, got {undos}"
        undo_size = undos[0].stat().st_size

        # Crash-scene pixel evidence (image still present at this point).
        with open(vol / "image.raw", "rb") as f:
            def px(x, y):
                f.seek((y * IMG_W + x) * BPP)
                return f.read(2)
            t1_outside_ra = px(1100, 1700)   # inside T1, below RA -> zeroed by tx3
            t2_origin = px(T2["x"], T2["y"])  # above RB -> untouched by tx3
        assert t1_outside_ra == b"\x00\x00", f"T1 first rect not durable-zeroed: {t1_outside_ra.hex()}"
        assert t2_origin != b"\x00\x00", f"T2 second rect should be untouched: {t2_origin.hex()}"

        # The backup restore: every volume file survives EXCEPT image.raw.
        (vol / "image.raw").unlink()
        assert not (vol / "image.raw").exists()

        return {
            "vol": vol, "tx1": tx1, "tx2": tx2, "tx3": tx3,
            "expected_file": expected_file, "expected_sha": h_expected,
            "undo_size": undo_size, "crash_client_error": crash_client_error,
            "t1_pixel_at_crash": t1_outside_ra.hex(),
            "t2_pixel_at_crash": t2_origin.hex(),
        }
    finally:
        svc.terminate()


def assert_recovered(port: int, fx: dict, label: str,
                     expect_image_write_zero: bool = False) -> dict:
    """All task acceptance criteria after a successful recovery start."""
    vol = fx["vol"]
    code, ready, _ = http_request("GET", port, "/readyz")
    assert code == 200 and ready.get("ready") is True, (label, code, ready)
    assert ready.get("version") == 2, f"{label}: ready version {ready}"

    for txid, want in ((fx["tx1"], "done"), (fx["tx2"], "done"), (fx["tx3"], "rolledback")):
        code, tx, _ = http_request("GET", port, f"/mask/{txid}")
        assert code == 200, f"{label}: GET /mask/{txid[:8]} -> {code}"
        assert tx["state"] == want, (
            f"{label}: tx {txid[:8]} state={tx['state']} want {want}; row={tx}")

    code, lst, _ = http_request("GET", port, "/mask")
    assert code == 200 and len(lst["txs"]) == 3, (label, len(lst.get("txs", [])))

    code, info, _ = http_request("GET", port, "/image/info")
    assert code == 200 and info["version"] == 2 and info["bytes"] == IMG_BYTES, (label, info)

    code, hs, _ = http_request("GET", port, "/image/sha256")
    assert code == 200, (label, hs)
    assert hs["sha256"] == fx["expected_sha"], (label, hs["sha256"], fx["expected_sha"])
    assert hs["version"] == 2 or hs["version"] == "2", (label, hs["version"])

    d = download_image(port)
    assert d["bytes"] == IMG_BYTES, f"{label}: download {d['bytes']} bytes"
    assert d["version"] == "2", f"{label}: X-Image-Version={d['version']!r}"
    assert d["sha256"] == fx["expected_sha"], f"{label}: download hash {d['sha256']}"
    expected_bytes = fx["expected_file"].read_bytes()
    assert d["data"] == expected_bytes, f"{label}: downloaded RAW differs byte-for-byte from v2"
    del d, expected_bytes

    assert not list((vol / "wal").glob("undo-*.bin")), f"{label}: undo logs left behind"

    code, stats, _ = http_request("GET", port, "/stats")
    assert code == 200
    if expect_image_write_zero:
        assert stats["image_write_bytes"] == 0, (
            f"{label}: image_write_bytes={stats['image_write_bytes']} (expected 0 fast path)")
    return {"ready": ready, "sha": hs["sha256"], "stats": stats}


# ---------------------------------------------------------------- scenarios
def scenario_plain(root: Path, port: int) -> dict:
    print("\n=== S1: plain recovery of the missing-image volume + zero-write restart ===")
    sdir = root / "s1"
    mon = DiskSampler(sdir / "vol")
    mon.start()
    result = {"name": "plain_recovery"}
    try:
        fx = build_incident_fixture(sdir, port)
        result["fixture"] = {k: v for k, v in fx.items() if k not in ("vol", "expected_file")}
        mon.vol = fx["vol"]

        rec = Service(fx["vol"], port, sdir / "recovery.log")
        t0 = time.time()
        rec.start("s1-recover")
        result["recovery_secs"] = round(time.time() - t0, 2)
        info = assert_recovered(port, fx, "S1")
        result["after_recovery"] = {"sha256": info["sha"], "version": info["ready"]["version"],
                                   "image_write_bytes": info["stats"]["image_write_bytes"]}
        print(f"  recovery OK in {result['recovery_secs']}s; v2 sha={info['sha'][:16]}…; "
              f"tx states done/done/rolledback")

        # Ordinary restart with no new masks, image made read-only: the fast
        # manifest path must not even open image.raw for writing.
        rec.terminate()
        img = fx["vol"] / "image.raw"
        os.chmod(img, 0o444)
        sb = img.stat()
        rs = Service(fx["vol"], port, sdir / "restart.log")
        rs.start("s1-restart")
        code, stats, _ = http_request("GET", port, "/stats")
        assert code == 200 and stats["image_write_bytes"] == 0, stats
        code, hs, _ = http_request("GET", port, "/image/sha256")
        assert hs["sha256"] == fx["expected_sha"], hs
        sa = img.stat()
        assert sa.st_mtime_ns == sb.st_mtime_ns, "normal restart modified image.raw mtime"
        assert sa.st_ctime_ns == sb.st_ctime_ns, "normal restart modified image.raw ctime"
        result["zero_write_restart"] = {
            "image_write_bytes": stats["image_write_bytes"],
            "mtime_unchanged": sa.st_mtime_ns == sb.st_mtime_ns,
            "ctime_unchanged": sa.st_ctime_ns == sb.st_ctime_ns,
            "sha256": hs["sha256"],
        }
        print(f"  normal restart: image_write_bytes=0, mtime/ctime unchanged, hash still v2")
        rs.terminate()
        os.chmod(img, 0o644)

        result["disk_peak_bytes"] = mon.peak()
        result["disk_peak_mib"] = round(mon.peak() / 2**20, 3)
        result["disk_final"] = volume_usage_excl_samples(fx["vol"])
        result["breakdown"] = file_breakdown(fx["vol"])
        return result
    finally:
        mon.stop()


def scenario_mid_tile_kill(root: Path, port: int) -> dict:
    print("\n=== S2: SIGKILL mid reconstruction (after first tile), same volume restart ===")
    sdir = root / "s2"
    mon = DiskSampler(sdir / "vol")
    mon.start()
    result = {"name": "mid_reconstruction_kill_tile1"}
    try:
        fx = build_incident_fixture(sdir, port)
        mon.vol = fx["vol"]

        poller = ReadyPoller(port)
        poller.start()
        crash = Service(fx["vol"], port, sdir / "crash-tile1.log",
                        crash_at="recon_after_tile_1")
        crash.start("s2-crash", wait_ready=False)
        rc = crash.wait_exit(timeout=60)
        poller.stop()
        assert rc == -signal.SIGKILL, f"crash run rc={rc}"
        result["crash_rc"] = rc
        result["poller_statuses_before_death"] = poller.statuses[:10]
        result["unexpected_ready_answers"] = poller.ready_bodies
        assert not poller.ready_bodies, "service answered /readyz while recovery was in flight"
        partial = fx["vol"] / "image.raw"
        result["image_size_at_kill"] = partial.stat().st_size if partial.exists() else 0
        print(f"  mid-reconstruction SIGKILL confirmed (rc={rc}); partial image "
              f"{result['image_size_at_kill']} bytes; no ready answer during recovery")
        crash.terminate()

        rec = Service(fx["vol"], port, sdir / "recovery-after-kill.log")
        rec.start("s2-recover")
        info = assert_recovered(port, fx, "S2")
        result["after_recovery"] = {"sha256": info["sha"],
                                    "image_write_bytes": info["stats"]["image_write_bytes"]}
        print(f"  restart on same volume converged: v2 sha={info['sha'][:16]}…, "
              f"tx done/done/rolledback")
        rec.terminate()

        result["disk_peak_bytes"] = mon.peak()
        result["disk_peak_mib"] = round(mon.peak() / 2**20, 3)
        return result
    finally:
        mon.stop()


def scenario_kill_after_manifest(root: Path, port: int) -> dict:
    print("\n=== S3: SIGKILL after manifest commit, before tx3 resolution ===")
    sdir = root / "s3"
    mon = DiskSampler(sdir / "vol")
    mon.start()
    result = {"name": "mid_recovery_kill_after_manifest"}
    try:
        fx = build_incident_fixture(sdir, port)
        mon.vol = fx["vol"]

        crash = Service(fx["vol"], port, sdir / "crash-manifest.log",
                        crash_at="recon_after_manifest")
        crash.start("s3-crash", wait_ready=False)
        rc = crash.wait_exit(timeout=60)
        assert rc == -signal.SIGKILL, f"crash run rc={rc}"
        crash.terminate()
        result["crash_rc"] = rc

        # Manifest is durable and image is complete; tx3 is still applying.
        con = sqlite3.connect(fx["vol"] / "meta.db")
        row = con.execute("SELECT v FROM meta_kv WHERE k='image_manifest'").fetchone()
        tx3_state = con.execute("SELECT state FROM mask_tx WHERE txid=?", (fx["tx3"],)).fetchone()[0]
        con.close()
        assert row is not None, "manifest missing after crash point"
        manifest = json.loads(row[0])
        assert manifest["sha256"] == fx["expected_sha"] and manifest["version"] == 2
        assert tx3_state == "applying", tx3_state
        result["manifest_at_kill"] = {"version": manifest["version"], "sha256": manifest["sha256"]}
        print(f"  kill after manifest durable; tx3 still '{tx3_state}'; manifest v2 recorded")

        rec = Service(fx["vol"], port, sdir / "recovery-after-manifest-kill.log")
        rec.start("s3-recover")
        # This process must take the manifest fast path (zero RAW writes) and
        # only resolve tx3 + checkpoint its undo.
        info = assert_recovered(port, fx, "S3", expect_image_write_zero=True)
        log_text = rec.log_tail()
        result["fast_path_logged"] = "verified against manifest" in log_text
        print(f"  restart used manifest fast path (image_write_bytes=0); "
              f"tx done/done/rolledback")
        rec.terminate()

        result["disk_peak_bytes"] = mon.peak()
        result["disk_peak_mib"] = round(mon.peak() / 2**20, 3)
        return result
    finally:
        mon.stop()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-root", type=Path,
                     default=Path("/workspace/.incident-tests") /
                             time.strftime("run-%Y%m%d-%H%M%S"))
    ap.add_argument("--port-base", type=int, default=8160)
    args = ap.parse_args()

    root = args.data_root
    root.mkdir(parents=True, exist_ok=True)
    print(f"incident recovery verification root: {root}")
    print(f"python: {PY}")

    report = {"started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
              "budget_mib": BUDGET_MIB, "rects": {
                  "tx1": RA, "tx2": RB, "tx3": TX3_RECTS},
              "expected_v2_sha256": EXPECTED_V2_SHA, "scenarios": {}}
    failures = []
    for name, fn, port_off in (
        ("s1_plain", scenario_plain, 0),
        ("s2_kill_tile1", scenario_mid_tile_kill, 1),
        ("s3_kill_manifest", scenario_kill_after_manifest, 2),
    ):
        try:
            report["scenarios"][name] = fn(root, args.port_base + port_off)
        except Exception as e:  # noqa: BLE001
            import traceback
            traceback.print_exc()
            failures.append(f"{name}: {e!r}")
            report["scenarios"][name] = {"error": repr(e)}

    # Budget verdict across all scenarios (sampled allocated footprint).
    peaks = {name: s.get("disk_peak_mib") for name, s in report["scenarios"].items()
             if isinstance(s, dict) and "disk_peak_mib" in s}
    overall_peak_mib = max((v for v in peaks.values() if v is not None), default=0)
    report["disk_peaks_mib"] = peaks
    report["overall_peak_mib"] = round(overall_peak_mib, 3)
    report["budget_ok"] = overall_peak_mib <= BUDGET_MIB and not failures

    out = WS / "logs" / "incident_results.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print("\n=== Incident verification summary ===")
    for name, mib in peaks.items():
        print(f"  {name}: volume peak (excl. mask samples) {mib} MiB "
              f"[budget {BUDGET_MIB}]")
    print(f"  overall peak: {report['overall_peak_mib']} MiB")
    print(f"  report: {out}")
    if failures:
        print("FAILURES:")
        for f in failures:
            print("  -", f)
        return 1
    print("ALL INCIDENT CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
