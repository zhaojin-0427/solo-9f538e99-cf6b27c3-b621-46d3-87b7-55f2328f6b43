"""Deterministic sample-data generator.

Creates, under DATA_DIR:
  image.raw          8192x8192 uint16-LE grayscale RAW (128 MiB), content
                     derived from SHA-256 chains so it is reproducible anywhere
  mask_sample_1.bin  4 MiB zero block (reference payload for a masked rect)
  mask_sample_2.bin  4 MiB zero block
  seed_meta.json     sizes + sha256 of the generated image

Idempotent: existing files are left untouched.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

IMG_W = IMG_H = 8192
BPP = 2
IMG_SIZE = IMG_W * IMG_H * BPP  # 128 MiB
TILE = 1 << 20                  # 1 MiB
MASK_SAMPLE_SIZE = 4 << 20      # 4 MiB


def _tile(i: int) -> bytes:
    """1 MiB of deterministic bytes for tile index i (SHA-256 chain)."""
    out = bytearray()
    block = hashlib.sha256(b"thin-section-sample/tile/" + i.to_bytes(4, "little")).digest()
    while len(out) < TILE:
        out += block
        block = hashlib.sha256(block).digest()
    return bytes(out[:TILE])


def _write_atomic(path: Path, size: int, make_chunk) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "wb") as f:
        written = 0
        i = 0
        while written < size:
            chunk = make_chunk(i)
            f.write(chunk)
            written += len(chunk)
            i += 1
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def main() -> None:
    data_dir = Path(os.environ.get("DATA_DIR", "./data"))
    data_dir.mkdir(parents=True, exist_ok=True)

    image = data_dir / "image.raw"
    meta_db = data_dir / "meta.db"

    # The two 4 MiB reference mask payloads are always ensured (small, and
    # excluded from the recovery disk budget).
    for n in (1, 2):
        sample = data_dir / f"mask_sample_{n}.bin"
        if not sample.exists():
            _write_atomic(sample, MASK_SAMPLE_SIZE, lambda i: b"\x00" * TILE)
            print(f"seeded {sample} ({MASK_SAMPLE_SIZE} bytes)")

    if image.exists():
        print(f"kept existing {image}")
    elif meta_db.exists():
        # Restored volume missing only image.raw while the transaction journal
        # is present.  Regenerating the pristine base here would hide the
        # confirmed masks (the API would label version N while masked pixels
        # were exposed).  The app's startup recovery reconstructs the exact
        # latest confirmed RAW from the deterministic tile chain plus the
        # confirmed tx rects, in place and within the 145 MiB volume budget.
        print(f"{image} missing but {meta_db.name} present; "
              f"leaving image reconstruction to app startup recovery")
        return
    else:
        _write_atomic(image, IMG_SIZE, _tile)
        print(f"seeded {image} ({IMG_SIZE} bytes)")

    h = hashlib.sha256()
    with open(image, "rb") as f:
        for chunk in iter(lambda: f.read(TILE), b""):
            h.update(chunk)
    meta = {
        "image": {"width": IMG_W, "height": IMG_H, "bytes": IMG_SIZE,
                  "format": "uint16-le-gray", "sha256": h.hexdigest()},
        "mask_samples": [f"mask_sample_{n}.bin" for n in (1, 2)],
        "mask_sample_bytes": MASK_SAMPLE_SIZE,
    }
    (data_dir / "seed_meta.json").write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
