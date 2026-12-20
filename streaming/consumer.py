"""Consumer: topic Redpanda `bmkg.earthquakes.raw` -> ClickHouse `bmkg.earthquake_records`.

    python -m streaming.consumer

Pesan diparse dengan streaming.parse (logika sama dengan silver dbt) lalu
di-insert per batch lewat HTTP interface ClickHouse (format JSONEachRow), jadi
tidak perlu client ClickHouse tambahan.

Semantik at-least-once: offset di-commit SETELAH insert sukses. Kalau insert
gagal, proses berhenti dan (lewat `restart` di docker compose) mulai lagi dari
offset terakhir. Duplikat aman: tabelnya ReplacingMergeTree, dan view
`bmkg.earthquakes` mengagregasi per event_id.
"""

import json
import logging
import os
import signal
import sys
from datetime import datetime
from typing import Any

import httpx

from streaming.parse import FEEDS, parse_record
from streaming.producer import DEFAULT_TOPIC

logger = logging.getLogger("streaming.consumer")

TABLE = "bmkg.earthquake_records"
BATCH_SIZE = 500
POLL_TIMEOUT_SECONDS = 1.0

def to_rows(values: list[bytes]) -> tuple[list[dict[str, Any]], int]:
    """Nilai pesan mentah -> baris ClickHouse. Kembalikan (baris, jumlah pesan dibuang)."""
    rows, skipped = [], 0
    for value in values:
        try:
            message = json.loads(value)
            feed = message["feed"]
            if feed not in FEEDS:
                raise ValueError(f"feed tidak dikenal: {feed}")
            ingested_at = datetime.fromisoformat(message["ingested_at"])
            row = parse_record(message["record"], feed, ingested_at)
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning("Pesan dibuang (tidak valid): %s", exc)
            skipped += 1
            continue
        if row is None:
            skipped += 1
            continue
        rows.append(row)
    return rows, skipped

def insert_rows(client: httpx.Client, rows: list[dict[str, Any]], table: str = TABLE) -> None:
    if not rows:
        return
    body = "\n".join(json.dumps(row, ensure_ascii=False) for row in rows).encode()
    response = client.post(
        "/", params={"query": f"INSERT INTO {table} FORMAT JSONEachRow"}, content=body
    )
    if response.is_error:
        raise RuntimeError(f"Insert ClickHouse gagal ({response.status_code}): {response.text}")

def clickhouse_client() -> httpx.Client:
    return httpx.Client(
        base_url=os.environ.get("CLICKHOUSE_URL") or "http://localhost:8123",
        auth=(
            os.environ.get("CLICKHOUSE_USER") or "bmkg",
            os.environ.get("CLICKHOUSE_PASSWORD") or "bmkg",
        ),
        timeout=30,
    )

def main() -> int:
    from confluent_kafka import Consumer

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS") or "localhost:19092"
    topic = os.environ.get("KAFKA_TOPIC") or DEFAULT_TOPIC
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "clickhouse-sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])

    running = True

    def stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    logger.info("Membaca %s @ %s -> %s", topic, bootstrap, TABLE)
    try:
        with clickhouse_client() as clickhouse:
            while running:
                messages = consumer.consume(BATCH_SIZE, timeout=POLL_TIMEOUT_SECONDS)
                if not messages:
                    continue
                values = []
                for message in messages:
                    if message.error():
                        logger.warning("Error Kafka: %s", message.error())
                    else:
                        values.append(message.value())
                rows, skipped = to_rows(values)
                insert_rows(clickhouse, rows)
                consumer.commit(asynchronous=False)
                logger.info("Insert %d baris (dibuang %d)", len(rows), skipped)
    finally:
        consumer.close()
    return 0

if __name__ == "__main__":
    sys.exit(main())
