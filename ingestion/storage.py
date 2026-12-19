"""Penulisan file ke bronze: folder lokal atau Cloudflare R2 (via STORAGE_BACKEND).

Bronze bersifat append-only: file yang sudah ada tidak pernah ditimpa.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol


def bronze_key(feed: str, ingested_at: datetime) -> str:
    """Path bronze: bronze/bmkg/{feed}/dt=YYYY-MM-DD/{feed}_{YYYYMMDDTHHMMSSZ}.json"""
    if ingested_at.utcoffset() != timedelta(0):
        raise ValueError("ingested_at harus timezone-aware dalam UTC")
    dt = ingested_at.strftime("%Y-%m-%d")
    ts = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    return f"bronze/bmkg/{feed}/dt={dt}/{feed}_{ts}.json"


class Storage(Protocol):
    def write(self, key: str, data: bytes) -> str:
        """Tulis data ke key, kembalikan lokasi lengkapnya (untuk log)."""
        ...


class LocalStorage:
    def __init__(self, base_dir: str | Path) -> None:
        self.base_dir = Path(base_dir)

    def write(self, key: str, data: bytes) -> str:
        path = self.base_dir / key
        path.parent.mkdir(parents=True, exist_ok=True)
        # mode "xb": gagal kalau file sudah ada -> bronze tidak pernah ditimpa
        with path.open("xb") as f:
            f.write(data)
        return str(path)


def get_storage() -> Storage:
    backend = os.environ.get("STORAGE_BACKEND", "local").strip().lower()
    if backend == "local":
        return LocalStorage(os.environ.get("LOCAL_DATA_DIR", "./data"))
    if backend == "r2":
        raise NotImplementedError("STORAGE_BACKEND=r2 belum diimplementasikan (menyusul).")
    raise ValueError(f"STORAGE_BACKEND tidak dikenal: {backend!r} (pilihan: local, r2)")
