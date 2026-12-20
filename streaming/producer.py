"""Producer: polling BMKG -> topic Redpanda `bmkg.earthquakes.raw`.

    python -m streaming.producer

Tiap putaran mengambil 3 feed BMKG (fetch + retry dipakai ulang dari
ingestion.bmkg) dan mengirim SATU pesan per record gempa, isinya record mentah
apa adanya + `feed` + `ingested_at`. Tidak ada parsing di sini; itu tugas
consumer, sama seperti bronze vs silver di mode batch.

Rate limit BMKG 60 request/menit: satu putaran = 3 request, dan interval
dipaksa minimal MIN_POLL_SECONDS (default 60 detik = 3 request/menit).
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from ingestion.bmkg import FEEDS, fetch_feed, make_client
from streaming.parse import split_records

logger = logging.getLogger("streaming.producer")

DEFAULT_TOPIC = "bmkg.earthquakes.raw"
DEFAULT_POLL_SECONDS = 60
MIN_POLL_SECONDS = 30

def poll_interval() -> int:
    seconds = int(os.environ.get("POLL_INTERVAL_SECONDS") or DEFAULT_POLL_SECONDS)
    return max(seconds, MIN_POLL_SECONDS)

def build_messages(feed: str, payload: bytes, ingested_at: datetime) -> list[tuple[str, bytes]]:
    """Respons satu feed -> list (key, value) pesan Kafka, satu per record."""
    messages = []
    for record in split_records(payload):
        value: dict[str, Any] = {
            "feed": feed,
            "ingested_at": ingested_at.astimezone(UTC).isoformat(),
            "record": record,
        }
        # key = waktu + koordinat: record event yang sama masuk partisi yang sama
        key = f"{record.get('DateTime', '')}|{record.get('Coordinates', '')}"
        messages.append((key, json.dumps(value, ensure_ascii=False).encode()))
    return messages

def poll_once(client: httpx.Client, send, now: datetime | None = None) -> tuple[int, list[str]]:
    """Satu putaran polling. `send(key, value)` mengirim satu pesan.

    Satu feed gagal tidak menghentikan feed lain. Kembalikan (jumlah pesan, feed gagal).
    """
    ingested_at = now or datetime.now(UTC).replace(microsecond=0)
    sent, failed = 0, []
    for feed in FEEDS:
        try:
            messages = build_messages(feed, fetch_feed(client, feed), ingested_at)
        except Exception:
            logger.exception("Feed %s gagal", feed)
            failed.append(feed)
            continue
        for key, value in messages:
            send(key, value)
        sent += len(messages)
    return sent, failed

def ensure_topic(bootstrap: str, topic: str) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    for future in admin.create_topics([NewTopic(topic, num_partitions=1)]).values():
        try:
            future.result()
        except Exception as exc:  # dibuat proses lain di saat yang sama
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    logger.info("Topic %s dibuat", topic)

def main() -> int:
    from confluent_kafka import Producer

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS") or "localhost:19092"
    topic = os.environ.get("KAFKA_TOPIC") or DEFAULT_TOPIC
    interval = poll_interval()
    ensure_topic(bootstrap, topic)
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})

    def send(key: str, value: bytes) -> None:
        producer.produce(topic, key=key.encode(), value=value)

    running = True

    def stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    logger.info("Polling BMKG tiap %d detik -> %s @ %s", interval, topic, bootstrap)
    with make_client() as client:
        while running:
            started = time.monotonic()
            sent, failed = poll_once(client, send)
            producer.flush(30)
            logger.info("Terkirim %d pesan; feed gagal: %s", sent, ", ".join(failed) or "-")
            while running and time.monotonic() - started < interval:
                time.sleep(1)
    producer.flush(30)
    return 0

if __name__ == "__main__":
    sys.exit(main())
