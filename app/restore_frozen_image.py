"""Recreate the published opening image and verify its original SHA-256."""

import gzip
import hashlib
import os
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

from . import seed


SIZE = 134217728
BLOCK = 4096
BASE_SHA = '412af5425a82653409fa25acbca63989ddee61f63ff4bca5be6984f85528e6d1'
FROZEN_SHA = '46092ce28d98e95680e5b356cc40bbe241e3ab5de0c7ea8396441e77854dca60'
PATCH = Path(__file__).with_name('section-mask-image.delta.gz')


def checksum(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def main():
    directory = Path(os.environ.get('DATA_DIR', './data'))
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / 'image.raw'
    if not destination.exists():
        with TemporaryDirectory(prefix='.image-seed-', dir=directory) as temporary:
            draft = Path(temporary) / 'image.raw'
            seed._write_atomic(draft, SIZE, seed._tile)
            if checksum(draft) != BASE_SHA:
                raise ValueError('Unexpected seed image digest')
            with gzip.open(PATCH, 'rb') as delta, draft.open('r+b') as image:
                previous = -1
                while record := delta.read(BLOCK + 4):
                    if len(record) != BLOCK + 4:
                        raise ValueError('Incomplete image patch block')
                    block, = struct.unpack_from('<I', record)
                    if not previous < block < SIZE // BLOCK:
                        raise ValueError('Invalid image patch block')
                    image.seek(block * BLOCK)
                    image.write(record[4:])
                    previous = block
                image.flush()
                os.fsync(image.fileno())
            if checksum(draft) != FROZEN_SHA:
                raise ValueError('Unexpected restored image digest')
            try:
                os.link(draft, destination)
            except FileExistsError:
                pass
    seed.main()


if __name__ == '__main__':
    main()
