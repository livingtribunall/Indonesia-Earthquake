"""Penulisan respons mentah ke bronze: folder lokal atau MotherDuck (via STORAGE_BACKEND).

Bronze bersifat append-only: data yang sudah ada tidak pernah ditimpa.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

# Tabel bronze di MotherDuck: satu baris per respons mentah (pengganti satu file JSON)
RAW_SCHEMA = "raw"
RAW_TABLE = f"{RAW_SCHEMA}.bmkg_files"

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

class MotherDuckStorage:
    """Bronze sebagai tabel append-only `raw.bmkg_files` di DuckDB/MotherDuck.

    Kolom `source_file` berisi key bronze yang sama dengan layout file lokal, dan
    `payload` berisi teks respons BMKG apa adanya (tidak di-parse).
    """

    def __init__(self, con: Any) -> None:
        self.con = con
        con.execute(f"create schema if not exists {RAW_SCHEMA}")
        con.execute(
            f"create table if not exists {RAW_TABLE} ("
            "source_file varchar not null, payload varchar not null)"
        )

    def write(self, key: str, data: bytes) -> str:
        exists = self.con.execute(
            f"select count(*) from {RAW_TABLE} where source_file = ?", [key]
        ).fetchall()[0][0]
        if exists:
            raise FileExistsError(f"{RAW_TABLE}: {key} sudah ada")
        self.con.execute(f"insert into {RAW_TABLE} values (?, ?)", [key, data.decode("utf-8")])
        return f"{RAW_TABLE}/{key}"

def motherduck_database() -> str:
    return os.environ.get("MOTHERDUCK_DATABASE", "indonesia_earthquake").strip()

def get_storage() -> Storage:
    backend = os.environ.get("STORAGE_BACKEND", "local").strip().lower()
    if backend == "local":
        return LocalStorage(os.environ.get("LOCAL_DATA_DIR", "./data"))
    if backend == "motherduck":
        import duckdb

        if not os.environ.get("MOTHERDUCK_TOKEN", "").strip():
            raise ValueError("env MOTHERDUCK_TOKEN wajib diisi untuk STORAGE_BACKEND=motherduck")
        # token dibaca otomatis oleh DuckDB dari env MOTHERDUCK_TOKEN
        return MotherDuckStorage(duckdb.connect(f"md:{motherduck_database()}"))
    raise ValueError(f"STORAGE_BACKEND tidak dikenal: {backend!r} (pilihan: local, motherduck)")
