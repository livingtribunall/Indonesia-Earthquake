"""Penulisan file ke bronze: folder lokal atau Cloudflare R2 (via STORAGE_BACKEND).

Bronze bersifat append-only: file yang sudah ada tidak pernah ditimpa.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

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

class R2Storage:
    """Cloudflare R2 lewat API S3-compatible (boto3)."""

    def __init__(self, bucket: str, client: Any) -> None:
        self.bucket = bucket
        self.client = client

    def write(self, key: str, data: bytes) -> str:
        from botocore.exceptions import ClientError

        try:
            # IfNoneMatch="*": R2 menolak (412) kalau key sudah ada -> tidak pernah menimpa
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType="application/json",
                IfNoneMatch="*",
            )
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code == "PreconditionFailed" or status == 412:
                raise FileExistsError(f"r2://{self.bucket}/{key} sudah ada") from e
            raise
        return f"r2://{self.bucket}/{key}"

def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"env {name} wajib diisi untuk STORAGE_BACKEND=r2")
    return value

def make_r2_client(account_id: str, access_key_id: str, secret_access_key: str) -> Any:
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        region_name="auto",
        # checksum default boto3 >=1.36 tidak selalu didukung R2; kirim hanya bila wajib
        config=Config(
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )

def get_storage() -> Storage:
    backend = os.environ.get("STORAGE_BACKEND", "local").strip().lower()
    if backend == "local":
        return LocalStorage(os.environ.get("LOCAL_DATA_DIR", "./data"))
    if backend == "r2":
        client = make_r2_client(
            _require_env("R2_ACCOUNT_ID"),
            _require_env("R2_ACCESS_KEY_ID"),
            _require_env("R2_SECRET_ACCESS_KEY"),
        )
        return R2Storage(_require_env("R2_BUCKET"), client)
    raise ValueError(f"STORAGE_BACKEND tidak dikenal: {backend!r} (pilihan: local, r2)")
