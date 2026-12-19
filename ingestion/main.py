"""Entrypoint ingestion: python -m ingestion.main

Fetch semua feed BMKG sekali, simpan mentah ke bronze. Satu feed gagal tidak
menghentikan feed lain; exit code 1 di akhir kalau ada yang gagal.
"""

import logging
import sys
from datetime import UTC, datetime

import httpx

from ingestion.bmkg import FEEDS, fetch_feed, make_client
from ingestion.storage import Storage, bronze_key, get_storage

logger = logging.getLogger("ingestion")


def run(storage: Storage, client: httpx.Client, ingested_at: datetime | None = None) -> list[str]:
    """Jalankan satu kali ingestion. Kembalikan daftar feed yang gagal."""
    ingested_at = ingested_at or datetime.now(UTC).replace(microsecond=0)
    failed: list[str] = []

    for feed in FEEDS:
        try:
            body = fetch_feed(client, feed)
            location = storage.write(bronze_key(feed, ingested_at), body)
            logger.info("Feed %s: %d bytes -> %s", feed, len(body), location)
        except Exception:
            logger.exception("Feed %s gagal", feed)
            failed.append(feed)

    return failed


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    storage = get_storage()
    with make_client() as client:
        failed = run(storage, client)

    if failed:
        logger.error("Ingestion selesai dengan %d feed gagal: %s", len(failed), ", ".join(failed))
        return 1
    logger.info("Ingestion selesai, semua feed OK.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
