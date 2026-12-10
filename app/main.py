"""FastAPI surface for the thin-section masking service.

Endpoints (interactive demo at /docs):
  GET  /healthz            liveness
  GET  /readyz             readiness (recovery done, image present)
  GET  /image              stream the 128 MiB RAW, snapshot-consistent
  GET  /image/info         dimensions + current version
  GET  /image/sha256       hash of the current image (snapshot-consistent)
  POST /mask               submit 1-2 non-overlapping rects; blocks until the
                           mask transaction is durably committed ("confirmed")
  GET  /mask               list mask transactions
  GET  /mask/{txid}        one transaction (poll state while a mask waits)
  GET  /stats              reader/writer lock state + version
  POST /_test/arm          arm a crash point (only when TEST_HOOKS=1)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .core import (
    IMG_H,
    IMG_SIZE,
    IMG_W,
    ConflictError,
    MaskStore,
    ValidationError,
)

DATA_DIR = os.environ.get("DATA_DIR", "./data")
TEST_HOOKS = os.environ.get("TEST_HOOKS", "0") == "1"
CHUNK = 1 << 20  # 1 MiB streaming chunk

store: MaskStore | None = None
log = logging.getLogger("masksvc")


def _setup_logging() -> None:
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    log.addHandler(sh)
    log_dir = Path(DATA_DIR) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    # Small capped log file inside the volume so the drill's disk budget
    # ("including logs and staging") is honestly accounted for.
    fh = RotatingFileHandler(log_dir / "app.log", maxBytes=512 * 1024, backupCount=1)
    fh.setFormatter(fmt)
    log.addHandler(fh)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global store
    _setup_logging()
    t0 = time.time()
    store = MaskStore(DATA_DIR, test_hooks=TEST_HOOKS)  # runs crash recovery
    log.info("startup recovery finished in %.3fs", time.time() - t0)
    yield


app = FastAPI(title="Thin-section mask service", version="1.0.0", lifespan=lifespan)


class Rect(BaseModel):
    x: int = Field(ge=0)
    y: int = Field(ge=0)
    w: int = Field(gt=0)
    h: int = Field(gt=0)


class MaskRequest(BaseModel):
    rects: list[Rect] = Field(min_length=1, max_length=2)


class ArmRequest(BaseModel):
    point: str


def _require_store() -> MaskStore:
    if store is None:
        raise HTTPException(503, "service not ready")
    return store


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/readyz")
def readyz():
    s = _require_store()
    if not getattr(s, "ready", False):
        raise HTTPException(503, "recovery in progress")
    if not s.image_path.exists():
        raise HTTPException(503, "image not seeded yet")
    return {"ready": True, "version": s.version(),
            "image_verified": getattr(s, "image_verified", False)}


@app.get("/image/info")
def image_info():
    s = _require_store()
    return {"width": IMG_W, "height": IMG_H, "bytes": IMG_SIZE,
            "format": "uint16-le-gray", "version": s.version()}


@app.get("/image")
async def get_image(pace_mib_s: float = 0.0,
                    pause_after_mib: int = 0,
                    pause_secs: float = 0.0):
    """Stream the RAW image.  Holds a read lock for the whole stream, so one
    download always sees exactly one version.  `pace_mib_s` throttles the
    stream; the pause_* parameters (test hooks only) stall it mid-flight."""
    s = _require_store()
    if not s.image_path.exists():
        raise HTTPException(404, "image not found")
    await asyncio.to_thread(s.rw.acquire_read)
    version = s.version()
    log.info("download start version=%d", version)

    async def gen():
        f = open(s.image_path, "rb")
        sent = 0
        stalled = False
        try:
            while True:
                chunk = await asyncio.to_thread(f.read, CHUNK)
                if not chunk:
                    break
                yield chunk
                sent += len(chunk)
                if pace_mib_s > 0:
                    await asyncio.sleep(len(chunk) / (pace_mib_s * 2**20))
                if (TEST_HOOKS and pause_after_mib and not stalled
                        and sent >= pause_after_mib * 2**20):
                    stalled = True
                    log.info("download stalled mid-stream at %d MiB for %.1fs",
                             sent // 2**20, pause_secs)
                    await asyncio.sleep(pause_secs)
        finally:
            f.close()
            s.rw.release_read()
            log.info("download end version=%d bytes=%d", version, sent)

    return StreamingResponse(
        gen(),
        media_type="application/octet-stream",
        headers={
            "Content-Length": str(IMG_SIZE),
            "Content-Disposition": 'attachment; filename="image.raw"',
            "X-Image-Version": str(version),
        },
    )


@app.get("/image/sha256")
def image_sha256():
    s = _require_store()
    if not s.image_path.exists():
        raise HTTPException(404, "image not found")
    s.rw.acquire_read()
    try:
        version = s.version()
        h = hashlib.sha256()
        with open(s.image_path, "rb") as f:
            for chunk in iter(lambda: f.read(CHUNK), b""):
                h.update(chunk)
    finally:
        s.rw.release_read()
    return {"sha256": h.hexdigest(), "version": version}


@app.post("/mask")
async def post_mask(req: MaskRequest):
    """Submit a mask transaction.  The request blocks until the transaction is
    durably committed; the 200 response is the confirmation.  While an old
    download is still streaming, the transaction waits (state `waiting`,
    observable via GET /mask and GET /stats)."""
    s = _require_store()
    rects = [r.model_dump() for r in req.rects]
    try:
        tx = await asyncio.to_thread(s.submit_mask, rects)
    except ConflictError as e:
        raise HTTPException(409, str(e))
    except ValidationError as e:
        raise HTTPException(422, str(e))
    log.info("mask %s committed rects=%s", tx["txid"][:8], tx["rects"])
    return {
        "txid": tx["txid"],
        "state": tx["state"],
        "rects": json.loads(tx["rects"]),
        "version": s.version(),
    }


@app.get("/mask")
def list_masks():
    s = _require_store()
    return {"txs": s.list_tx()}


@app.get("/mask/{txid}")
def get_mask(txid: str):
    s = _require_store()
    tx = s.get_tx(txid)
    if tx is None:
        raise HTTPException(404, "unknown txid")
    return tx


@app.get("/stats")
def stats():
    s = _require_store()
    out = s.rw.stats()
    out["version"] = s.version()
    out["image_write_bytes"] = s.image_write_bytes
    out["image_verified"] = s.image_verified
    out.update(s.disk_gauge())
    return out


@app.post("/_test/reset_hw")
def reset_hw():
    if not TEST_HOOKS:
        raise HTTPException(404, "test hooks disabled")
    s = _require_store()
    s.reset_highwater()
    return s.disk_gauge()


@app.post("/_test/arm")
def arm(req: ArmRequest):
    if not TEST_HOOKS:
        raise HTTPException(404, "test hooks disabled")
    s = _require_store()
    try:
        s.arm_crash(req.point)
    except ValidationError as e:
        raise HTTPException(400, str(e))
    return {"armed": req.point}


@app.exception_handler(Exception)
async def unhandled(request, exc):  # pragma: no cover
    log.exception("unhandled error: %s", exc)
    return JSONResponse(status_code=500, content={"detail": "internal error"})
