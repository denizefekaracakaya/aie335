"""Raw zone: write files atomically and never modify them afterwards.

Layout (one folder per extraction run, grouped by extraction date):

    data/raw/cfpb/extract_date=YYYY-MM-DD/run_id=<run_id>/page_00001.json
                                                         .../manifest.json

A file is first written as `<name>.tmp`, flushed and fsync-ed, and only then renamed with
os.replace(), which is atomic on the same filesystem. A crash therefore leaves either the
complete file or a stray .tmp file, never a half-written page that looks valid.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_bytes(path: Path, data: bytes, *, overwrite: bool = False) -> None:
    """Write `data` to `path` via a .tmp file and an atomic rename.

    Raw pages are immutable, so by default an existing file is an error rather than
    something to overwrite. The manifest (which is rewritten as the run progresses) passes
    overwrite=True.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not overwrite:
        raise FileExistsError(f"refusing to overwrite immutable raw file {path}")
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def run_dir(raw_root: Path, extract_date: str, run_id: str) -> Path:
    return raw_root / f"extract_date={extract_date}" / f"run_id={run_id}"


def page_filename(page_number: int) -> str:
    return f"page_{page_number:05d}.json"
