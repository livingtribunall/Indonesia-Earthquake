"""Tulis status.json (ringkasan dataset) untuk keep-alive repo.

    python -m ingestion.status [path]   # default: status.json

GitHub menonaktifkan scheduled workflow di repo publik yang tidak ada aktivitas
±60 hari. Workflow keepalive.yml menjalankan modul ini seminggu sekali lalu
meng-commit status.json, supaya repo tetap aktif dan cron ingest tidak mati.
"""

import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from ingestion.notify import database_path

logger = logging.getLogger("status")

STATUS_SQL = """
select
    count(*) as total_events,
    max(event_time_utc) as latest_event_utc,
    max(magnitude) filter (where event_time_utc >= ?) as max_magnitude_7d,
    count(*) filter (where event_time_utc >= ?) as events_7d
from silver_earthquakes
"""

def build_status(con: Any, now: datetime) -> dict:
    week_ago = (now - timedelta(days=7)).astimezone(UTC).replace(tzinfo=None)
    total, latest, max_mag, events_7d = con.execute(STATUS_SQL, [week_ago, week_ago]).fetchone()
    return {
        "updated_at_utc": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_events": total,
        "latest_event_utc": latest.strftime("%Y-%m-%dT%H:%M:%SZ") if latest else None,
        "events_last_7d": events_7d,
        "max_magnitude_last_7d": max_mag,
        "source": "BMKG (https://www.bmkg.go.id/)",
    }

def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    path = Path(argv[0]) if argv else Path("status.json")
    with duckdb.connect(database_path()) as con:
        status = build_status(con, datetime.now(UTC))
    path.write_text(json.dumps(status, indent=2) + "\n", encoding="utf-8")
    logger.info("Status ditulis ke %s: %s", path, status)
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
