#!/usr/bin/env python3
"""End-to-end drill for the thin-section masking service.

Phases
  A  interleaved downloads + paused old download + mask commit semantics
  B  force-stop while pending changes are being flushed  -> old image restored
  C  force-stop after the confirmation was returned      -> new image kept
  D  force-stop after commit, before checkpoint          -> redo at recovery

Measures the peak on-disk footprint of NEW data under DATA_DIR (undo log,
SQLite WAL, app logs, staging) from mask submission to recovery completion.

Usage:
  python3 scripts/drill.py [--mode native|compose] [--keep]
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
DATA = WS / "data"
LOGS = WS / "logs"
VENV_PY = WS / ".venv" / "bin" / "python"
RESULTS = WS / "drill_results.json"

IMG_BYTES = 8192 * 8192 * 2
ROW_BYTES = 8192 * 2
BUDGET_MIB = 17

# Two non-overlapping rects, 2048x1024 px = 4 MiB each (matches mask samples).
R1 = {"x": 512, "y": 512, "w": 2048, "h": 1024}
R2 = {"x": 4096, "y": 4096, "w": 2048, "h": 1024}
RECTS = [R1, R2]


# ----------------------------------------------------------------- helpers
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def rect_spans(rects):
    """Map row index -> list of (start,end) byte spans to zero within a row."""
    spans = {}
    for r in rects:
        for y in range(r["y"], r["y"] + r["h"]):
            spans.setdefault(y, []).append((r["x"] * 2, (r["x"] + r["w"]) * 2))
    return spans


def masked_hash(pristine: Path, rects) -> str:
    """sha256 of the pristine image with the rect spans zeroed."""
    spans = rect_spans(rects)
    h = hashlib.sha256()
    with open(pristine, "rb") as f:
        for y in range(8192):
            row = bytearray(f.read(ROW_BYTES))
            for a, b in spans.get(y, ()):
                row[a:b] = b"\x00" * (b - a)
            h.update(row)
    return h.hexdigest()


def verify_masked_bytes(pristine: Path, rects, data: bytes) -> dict:
    """Byte-exact check: inside rects all zero, outside identical to pristine."""
    assert len(data) == IMG_BYTES, f"download size {len(data)} != {IMG_BYTES}"
    spans = rect_spans(rects)
    inside_nonzero = outside_diff = 0
    with open(pristine, "rb") as f:
        for y in range(8192):
            old = f.read(ROW_BYTES)
            got = data[y * ROW_BYTES:(y + 1) * ROW_BYTES]
            sp = spans.get(y)
            if not sp:
                if got != old:
                    outside_diff += 1
                continue
            exp = bytearray(old)
            for a, b in sp:
                exp[a:b] = b"\x00" * (b - a)
                if any(got[a:b]):
                    inside_nonzero += 1
            if got != bytes(exp):
                outside_diff += 1
    return {"rows_with_nonzero_inside": inside_nonzero,
            "rows_differing_outside": outside_diff}


def dir_usage(path: Path) -> int:
    """Allocated bytes (st_blocks) of everything under path."""
    total = 0
    for root, dirs, files in os.walk(path):
        for name in dirs + files:
            try:
                total += os.lstat(os.path.join(root, name)).st_blocks * 512
            except FileNotFoundError:
                pass
    return total


class DiskMonitor(threading.Thread):
    """Hybrid sampler: polls the wal/ directory every ~1 ms and takes a full
    usage sample on any change (the undo log is published by atomic rename, so
    its final size is always observable), plus a 50 ms heartbeat for slowly
    growing files (SQLite WAL, app.log)."""

    def __init__(self, path: Path):
        super().__init__(daemon=True)
        self.path = path
        self.samples: list[tuple[float, int]] = []
        self._stop_event = threading.Event()
        self._last_listing: list | None = None

    def run(self):
        wal = self.path / "wal"
        last_full = 0.0
        while not self._stop_event.is_set():
            now = time.time()
            try:
                listing = sorted(os.listdir(wal))
            except (FileNotFoundError, NotADirectoryError):
                listing = []
            if listing != self._last_listing or now - last_full >= 0.05:
                self.samples.append((now, dir_usage(self.path)))
                self._last_listing = listing
                last_full = now
            self._stop_event.wait(0.001)

    def stop(self):
        self._stop_event.set()
        self.join()

    def peak_since(self, t0: float) -> int:
        vals = [u for t, u in self.samples if t >= t0]
        return max(vals) if vals else 0


# ------------------------------------------------------------------ service
class NativeService:
    """Runs the same app code as the container, as a local subprocess."""

    def __init__(self, port: int):
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.log = None

    def seed(self):
        subprocess.run([str(VENV_PY), "-m", "app.seed"], cwd=WS,
                       env={**os.environ, "DATA_DIR": str(DATA)}, check=True,
                       stdout=subprocess.DEVNULL)

    def start(self, tag: str):
        LOGS.mkdir(exist_ok=True)
        self.log = open(LOGS / f"app-{tag}.log", "ab")
        self.proc = subprocess.Popen(
            [str(VENV_PY), "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port)],
            cwd=WS, stdout=self.log, stderr=subprocess.STDOUT,
            env={**os.environ, "DATA_DIR": str(DATA), "TEST_HOOKS": "1"})
        self.wait_ready()

    def wait_ready(self, timeout: float = 90):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(f"service process exited early rc={self.proc.returncode}")
            try:
                c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
                c.request("GET", "/readyz")
                if c.getresponse().status == 200:
                    c.close()
                    return
                c.close()
            except OSError:
                pass
            time.sleep(0.3)
        raise RuntimeError("service did not become ready")

    def kill(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()
        self.log.close()

    def wait_dead(self, timeout: float = 30):
        self.proc.wait(timeout=timeout)

    def died_by_sigkill(self) -> bool:
        return self.proc.returncode == -signal.SIGKILL

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait()
        if self.log:
            self.log.close()


class ComposeService:
    """Same drill against `docker compose` (requires a docker daemon; not
    exercisable in this sandbox, kept for environments that have one)."""

    def __init__(self, port: int = 8000):
        self.port = port
        self.proc = None  # wait_ready() duck-typing

    def _compose(self, *args, check=True):
        return subprocess.run(["docker", "compose", *args], cwd=WS, check=check,
                              capture_output=True, text=True)

    def seed(self):
        self._compose("up", "-d", "--build", "seed")
        self._compose("wait", "seed")

    def start(self, tag: str):
        self._compose("up", "-d", "app")
        NativeService.wait_ready(self)

    def kill(self):
        self._compose("kill", "-s", "SIGKILL", "app")

    def wait_dead(self, timeout: float = 30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            out = self._compose("ps", "--format", "json", "app").stdout
            if not out.strip() or '"running"' not in out.lower():
                return
            time.sleep(0.5)
        raise RuntimeError("app container still running after kill")

    def died_by_sigkill(self) -> bool:
        out = self._compose("ps", "-a", "--format", "json", "app").stdout
        for line in out.splitlines():
            try:
                if json.loads(line).get("ExitCode") == 137:  # 128 + SIGKILL
                    return True
            except json.JSONDecodeError:
                pass
        return False

    def stop(self):
        self._compose("stop", check=False)


# --------------------------------------------------------------- http client
def http_json(method: str, port: int, path: str, body=None, timeout=180):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    payload = json.dumps(body) if body is not None else None
    c.request(method, path, body=payload,
              headers={"Content-Type": "application/json"} if body else {})
    r = c.getresponse()
    data = r.read()
    c.close()
    return r.status, json.loads(data) if data else {}


def download(port: int, params: str = "") -> dict:
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=300)
    c.request("GET", "/image" + params)
    r = c.getresponse()
    version = r.getheader("X-Image-Version")
    h = hashlib.sha256()
    n = 0
    t0 = time.time()
    buf = bytearray()
    while True:
        chunk = r.read(1 << 16)
        if not chunk:
            break
        h.update(chunk)
        buf += chunk
        n += len(chunk)
    c.close()
    return {"sha256": h.hexdigest(), "bytes": n, "version": version,
            "secs": round(time.time() - t0, 2), "data": bytes(buf)}


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def gauge_reset(port: int) -> int:
    _, st = http_json("POST", port, "/_test/reset_hw")
    return st["new_data_bytes"]


def gauge_read(port: int) -> tuple[int, int]:
    _, st = http_json("GET", port, "/stats")
    return st["new_data_bytes"], st["new_data_highwater_bytes"]


# ------------------------------------------------------------------- phases
def reset_and_start(svc, tag):
    svc.stop()
    if DATA.exists():
        shutil.rmtree(DATA)
    DATA.mkdir(parents=True)
    svc.seed()
    svc.start(tag)


def phase_a(svc, mon, results):
    print("\n=== Phase A: interleaved downloads, paused old download, mask commit ===")
    reset_and_start(svc, "A")
    port = svc.port

    # /docs demo surface
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    c.request("GET", "/docs")
    docs_status = c.getresponse().status
    c.close()
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    c.request("GET", "/openapi.json")
    openapi = json.loads(c.getresponse().read())
    c.close()
    expect(docs_status == 200, "/docs not reachable")
    expect("/mask" in openapi["paths"] and "/image" in openapi["paths"],
           "openapi missing endpoints")

    pristine = Path("/tmp/pristine.raw")
    shutil.copyfile(DATA / "image.raw", pristine)
    h0 = sha256_file(DATA / "image.raw")
    h_masked = masked_hash(pristine, RECTS)

    baseline_t = time.time()
    baseline_u = dir_usage(DATA)
    gauge_base = gauge_reset(port)
    d1 = {}
    t_d1 = threading.Thread(
        target=lambda: d1.update(download(port, "?pace_mib_s=64&pause_after_mib=8&pause_secs=6")),
        daemon=True)
    t_d1.start()
    time.sleep(1.0)  # D1 is now inside its 6 s stall window

    # mask transaction submitted while D1 is paused -> must wait
    mask_resp = {}
    mask_err = {}

    def do_mask():
        try:
            mask_resp.update(http_json("POST", port, "/mask", {"rects": RECTS})[1])
        except Exception as e:  # noqa: BLE001
            mask_err["err"] = repr(e)

    t_mask = threading.Thread(target=do_mask, daemon=True)
    t_submit = time.time()
    t_mask.start()

    # observe the mask state while the old download is paused
    paused_snapshot = None
    deadline = time.time() + 4.5
    while time.time() < deadline:
        _, lst = http_json("GET", port, "/mask")
        _, stats = http_json("GET", port, "/stats")
        waiting = [t for t in lst["txs"] if t["state"] == "waiting"]
        if waiting and stats["active_readers"] >= 1:
            paused_snapshot = {"tx": waiting[0], "stats": stats,
                               "at": round(time.time() - t_submit, 2)}
            break
        time.sleep(0.2)
    expect(paused_snapshot, "never observed the mask waiting behind the paused download")

    # a second mask submitted while one is in flight -> 409
    code409, body409 = http_json("POST", port, "/mask", {"rects": [R1]})
    expect(code409 == 409, f"expected 409 for concurrent mask, got {code409}: {body409}")

    # D2: interleaved fast download while the mask is still waiting
    d2 = download(port)
    expect(d2["sha256"] == h0, "D2 (pre-confirmation) did not get the old version")
    expect(d2["version"] == "0", "D2 version header should be 0")

    t_d1.join(timeout=60)
    expect(d1["sha256"] == h0, "D1 (paused old download) was torn")
    expect(d1["version"] == "0", "D1 version header should be 0")
    expect(d1["bytes"] == IMG_BYTES, "D1 truncated")

    t_mask.join(timeout=60)
    expect(not mask_err, f"mask request failed: {mask_err}")
    expect(mask_resp.get("state") == "done", f"mask not done: {mask_resp}")
    expect(mask_resp.get("version") == 1, "version should be 1 after commit")

    # D3: new download after confirmation -> new version only
    d3 = download(port)
    expect(d3["sha256"] == h_masked, "D3 (post-confirmation) did not get the new version")
    expect(d3["version"] == "1", "D3 version header should be 1")
    check = verify_masked_bytes(pristine, RECTS, d3["data"])
    expect(check["rows_with_nonzero_inside"] == 0, "non-zero bytes inside mask rects")
    expect(check["rows_differing_outside"] == 0, "bytes outside rects changed")

    _, gauge_hw = gauge_read(port)
    gauge_peak = gauge_hw - gauge_base
    ext_peak = mon.peak_since(baseline_t) - baseline_u
    peak = max(ext_peak, gauge_peak)
    results["A"] = {
        "h0_pristine": h0, "h_masked": h_masked,
        "d1": {k: v for k, v in d1.items() if k != "data"},
        "d2": {k: v for k, v in d2.items() if k != "data"},
        "d3": {k: v for k, v in d3.items() if k != "data"},
        "mask_response": mask_resp,
        "mask_state_while_download_paused": paused_snapshot,
        "concurrent_mask_rejected": code409,
        "byte_check": check,
        "docs_status": docs_status,
        "gauge_peak_bytes": gauge_peak,
        "external_peak_bytes": ext_peak,
        "new_data_peak_bytes": peak,
        "new_data_peak_mib": round(peak / 2**20, 3),
    }
    print(f"  paused-download mask state: {paused_snapshot['tx']['state']} "
          f"(readers={paused_snapshot['stats']['active_readers']}, "
          f"waiting_writers={paused_snapshot['stats']['waiting_writers']})")
    print(f"  D1==D2==pristine, D3==masked, outside-rect bytes unchanged")
    print(f"  new-data peak: {peak/2**20:.2f} MiB")


def phase_b(svc, mon, results):
    print("\n=== Phase B: force-stop while pending changes are flushed -> old image ===")
    reset_and_start(svc, "B")
    port = svc.port
    h0 = sha256_file(DATA / "image.raw")
    baseline_t = time.time()
    baseline_u = dir_usage(DATA)
    gauge_base = gauge_reset(port)

    code, _ = http_json("POST", port, "/_test/arm", {"point": "mid_apply"})
    expect(code == 200, "failed to arm mid_apply crash point")

    err = None
    try:
        http_json("POST", port, "/mask", {"rects": RECTS})
    except Exception as e:  # noqa: BLE001 - process died mid-request, expected
        err = repr(e)
    svc.wait_dead()
    expect(svc.died_by_sigkill(), "service did not die by SIGKILL")

    # on-disk state at the crash: rect1 zeroed, rect2 untouched, undo log present
    with open(DATA / "image.raw", "rb") as f:
        f.seek((R1["y"] * 8192 + R1["x"]) * 2)
        r1_px = f.read(2)
        f.seek((R2["y"] * 8192 + R2["x"]) * 2)
        r2_px = f.read(2)
    undos = list((DATA / "wal").glob("undo-*.bin"))
    expect(r1_px == b"\x00\x00", "rect1 should be zeroed at crash")
    expect(r2_px != b"\x00\x00", "rect2 should be untouched at crash")
    expect(len(undos) == 1, "undo log missing at crash")
    undo_size = undos[0].stat().st_size
    crash_u = dir_usage(DATA)

    svc.start("B-recovered")
    h_after = sha256_file(DATA / "image.raw")
    d = download(port)
    _, lst = http_json("GET", port, "/mask")
    tx = lst["txs"][0]
    expect(h_after == h0, "image.raw not rolled back to the old image")
    expect(d["sha256"] == h0, "download after recovery != old image")
    expect(tx["state"] == "rolledback", f"tx state {tx['state']} != rolledback")
    expect(not list((DATA / "wal").glob("undo-*.bin")), "undo log not checkpointed")

    _, gauge_hw = gauge_read(port)
    gauge_peak = gauge_hw - gauge_base
    ext_peak = mon.peak_since(baseline_t) - baseline_u
    peak = max(ext_peak, gauge_peak, crash_u - baseline_u)
    results["B"] = {
        "kill": "SIGKILL (self, armed mid_apply) while flushing rect 1 of 2",
        "client_error_on_crash": err,
        "at_crash": {"rect1_pixel": r1_px.hex(), "rect2_pixel": r2_px.hex(),
                     "undo_log_bytes": undo_size,
                     "new_data_bytes": crash_u - baseline_u},
        "after_recovery": {"image_sha256": h_after, "download_sha256": d["sha256"],
                           "matches_old_image": h_after == h0, "tx_state": tx["state"]},
        "gauge_peak_bytes": gauge_peak,
        "external_peak_bytes": ext_peak,
        "new_data_peak_bytes": peak,
        "new_data_peak_mib": round(peak / 2**20, 3),
    }
    print(f"  crash state: rect1 zeroed, rect2 intact, undo log {undo_size} bytes")
    print(f"  after recovery: image == old image, tx=rolledback, peak {peak/2**20:.2f} MiB")


def phase_c(svc, mon, results):
    print("\n=== Phase C: force-stop after confirmation returned -> new image ===")
    # same volume as phase B (rolled back to pristine)
    port = svc.port
    h0 = sha256_file(DATA / "image.raw")
    pristine = Path("/tmp/pristine.raw")
    h_masked = masked_hash(pristine, RECTS)
    baseline_t = time.time()
    baseline_u = dir_usage(DATA)
    gauge_base = gauge_reset(port)

    _, resp = http_json("POST", port, "/mask", {"rects": RECTS})
    expect(resp.get("state") == "done", f"mask not confirmed: {resp}")
    _, gauge_hw = gauge_read(port)  # read the tx-time high-water before the kill
    svc.kill()  # force-stop right after the confirmation was returned
    expect(svc.died_by_sigkill(), "service did not die by SIGKILL")

    svc.start("C-recovered")
    h_after = sha256_file(DATA / "image.raw")
    d = download(port)
    _, lst = http_json("GET", port, "/mask")
    tx = lst["txs"][0]
    expect(h_after == h_masked, "image.raw != new (masked) image after recovery")
    expect(h_after != h0, "image unexpectedly reverted to old")
    expect(d["sha256"] == h_masked, "download after recovery != new image")
    expect(tx["state"] == "done", f"tx state {tx['state']} != done")

    gauge_peak = gauge_hw - gauge_base
    ext_peak = mon.peak_since(baseline_t) - baseline_u
    peak = max(ext_peak, gauge_peak)
    results["C"] = {
        "kill": "SIGKILL (external) immediately after 200 confirmation",
        "confirmation": resp,
        "after_recovery": {"image_sha256": h_after, "download_sha256": d["sha256"],
                           "matches_new_image": h_after == h_masked,
                           "tx_state": tx["state"]},
        "gauge_peak_bytes": gauge_peak,
        "external_peak_bytes": ext_peak,
        "new_data_peak_bytes": peak,
        "new_data_peak_mib": round(peak / 2**20, 3),
    }
    print(f"  confirmed then killed; after recovery image == new image, tx=done, "
          f"peak {peak/2**20:.2f} MiB")


def phase_d(svc, mon, results):
    print("\n=== Phase D: force-stop after commit, before checkpoint -> redo ===")
    reset_and_start(svc, "D")
    port = svc.port
    pristine = Path("/tmp/pristine.raw")
    h_masked = masked_hash(pristine, RECTS)
    baseline_t = time.time()
    baseline_u = dir_usage(DATA)
    gauge_base = gauge_reset(port)

    code, _ = http_json("POST", port, "/_test/arm", {"point": "after_commit"})
    expect(code == 200, "failed to arm after_commit crash point")
    try:
        http_json("POST", port, "/mask", {"rects": RECTS})
    except Exception:  # noqa: BLE001 - process died before responding
        pass
    svc.wait_dead()
    expect(svc.died_by_sigkill(), "service did not die by SIGKILL")

    # committed but not checkpointed: undo log still present, db says committed
    undos = list((DATA / "wal").glob("undo-*.bin"))
    expect(len(undos) == 1, "undo log should still exist at this crash point")
    db = sqlite3.connect(DATA / "meta.db")
    state = db.execute("SELECT state FROM mask_tx ORDER BY created_at DESC LIMIT 1").fetchone()[0]
    db.close()
    expect(state == "committed", f"db state {state} != committed at crash")
    crash_u = dir_usage(DATA)

    svc.start("D-recovered")
    h_after = sha256_file(DATA / "image.raw")
    d = download(port)
    _, lst = http_json("GET", port, "/mask")
    tx = lst["txs"][0]
    expect(h_after == h_masked, "redo failed: image != new image")
    expect(d["sha256"] == h_masked, "download after redo != new image")
    expect(tx["state"] == "done", f"tx state {tx['state']} != done after redo")
    expect(not list((DATA / "wal").glob("undo-*.bin")), "undo log not checkpointed after redo")

    _, gauge_hw = gauge_read(port)
    gauge_peak = gauge_hw - gauge_base
    ext_peak = mon.peak_since(baseline_t) - baseline_u
    peak = max(ext_peak, gauge_peak, crash_u - baseline_u)
    results["D"] = {
        "kill": "SIGKILL (self, armed after_commit) after durable commit, before checkpoint",
        "at_crash": {"db_state": state, "undo_log_present": True,
                     "new_data_bytes": crash_u - baseline_u},
        "after_recovery": {"image_sha256": h_after, "matches_new_image": h_after == h_masked,
                           "tx_state": tx["state"]},
        "gauge_peak_bytes": gauge_peak,
        "external_peak_bytes": ext_peak,
        "new_data_peak_bytes": peak,
        "new_data_peak_mib": round(peak / 2**20, 3),
    }
    print(f"  committed-not-checkpointed crash; recovery redid mask, tx=done, "
          f"peak {peak/2**20:.2f} MiB")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["native", "compose"], default="native")
    ap.add_argument("--keep", action="store_true", help="keep service running at the end")
    args = ap.parse_args()

    svc = ComposeService() if args.mode == "compose" else NativeService(port=8137)
    DATA.mkdir(exist_ok=True)
    mon = DiskMonitor(DATA)
    mon.start()
    results = {"mode": args.mode, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                   "budget_mib": BUDGET_MIB, "phases": {}}
    t0 = time.time()
    try:
        phase_a(svc, mon, results["phases"])
        phase_b(svc, mon, results["phases"])
        phase_c(svc, mon, results["phases"])
        phase_d(svc, mon, results["phases"])
    finally:
        if not args.keep:
            svc.stop()
        mon.stop()

    peaks = {k: v["new_data_peak_mib"] for k, v in results["phases"].items()}
    overall = max(peaks.values())
    results["new_data_peak_mib_per_phase"] = peaks
    results["new_data_peak_mib_overall"] = overall
    results["budget_ok"] = overall <= BUDGET_MIB
    results["duration_secs"] = round(time.time() - t0, 1)
    RESULTS.write_text(json.dumps(results, indent=2))
    with open(LOGS / "disk_samples.csv", "w") as f:
        f.write("ts,used_bytes\n")
        for t, u in mon.samples:
            f.write(f"{t:.3f},{u}\n")

    print("\n=== Drill summary ===")
    for k, v in peaks.items():
        print(f"  phase {k}: new-data peak {v:.2f} MiB")
    print(f"  overall peak: {overall:.2f} MiB (budget {BUDGET_MIB} MiB) -> "
          f"{'OK' if results['budget_ok'] else 'OVER BUDGET'}")
    print(f"  results written to {RESULTS}")
    if not results["budget_ok"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
