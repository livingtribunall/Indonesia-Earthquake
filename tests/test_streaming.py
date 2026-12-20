"""Test mode streaming (Fase 4) tanpa Docker: parser, producer, dan consumer.

Redpanda dan ClickHouse diganti fungsi `send` palsu dan httpx.MockTransport.
Kesamaan event_id dengan silver dbt dicek di test_dbt_pipeline.py.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx

from ingestion.bmkg import FEEDS as BMKG_FEEDS
from streaming.consumer import insert_rows, to_rows
from streaming.parse import event_id, mmi_max, parse_record, split_records
from streaming.producer import (
    MIN_POLL_SECONDS,
    build_messages,
    poll_interval,
    poll_once,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures"
NOW = datetime(2026, 12, 20, 1, 2, 3, tzinfo=UTC)

def fixture(feed: str) -> bytes:
    return (FIXTURES / f"bmkg_{feed}.json").read_bytes()

def test_split_records_handles_object_and_list():
    assert len(split_records(fixture("latest"))) == 1
    assert len(split_records(fixture("m5"))) == 15
    assert len(split_records(fixture("felt"))) == 15

def test_parse_latest_record():
    (record,) = split_records(fixture("latest"))
    row = parse_record(record, "latest", NOW)
    assert row["event_time_utc"] == "2026-12-19 06:03:03"
    assert row["ingested_at"] == "2026-12-20 01:02:03"
    assert (row["latitude"], row["longitude"], row["magnitude"], row["depth_km"]) == (
        -4.92,
        130.44,
        5.9,
        15.0,
    )
    assert row["felt_description"] == "II-III Banda"
    assert row["felt_mmi_max"] == 3
    assert row["shakemap"] == "20261219130303.mmi.jpg"
    assert len(row["event_id"]) == 32

def test_m5_record_has_null_felt_and_shakemap():
    row = parse_record(split_records(fixture("m5"))[0], "m5", NOW)
    assert row["felt_description"] is None
    assert row["felt_mmi_max"] is None
    assert row["shakemap"] is None
    assert row["potential"]

def test_event_id_normalizes_number_formatting():
    t = datetime(2026, 12, 12, 11, 20, 37)
    assert event_id(t, 3.00, 126.81, 5.4) == event_id(t, 3.0, 126.810, 5.40)
    record = {"DateTime": "2026-12-12T18:20:37+07:00", "Coordinates": "3.0,126.810",
              "Magnitude": "5.40"}
    assert parse_record(record, "m5", NOW)["event_id"] == event_id(t, 3.0, 126.81, 5.4)

def test_mmi_max():
    assert mmi_max("IV-V Saburaijua, IV Kab. Sumba Timur, III Waingapu") == 5
    assert mmi_max("II - III Padang Panjang") == 3
    assert mmi_max("Dirasakan warga") is None
    assert mmi_max(None) is None

def test_unparseable_record_returns_none():
    base = {"DateTime": "2026-12-12T11:00:00+00:00", "Coordinates": "1.00,120.00",
            "Magnitude": "5.0"}
    assert parse_record(base, "m5", NOW) is not None
    assert parse_record({**base, "Magnitude": "tidak tersedia"}, "m5", NOW) is None
    assert parse_record({**base, "Coordinates": "1.00"}, "m5", NOW) is None
    assert parse_record({**base, "DateTime": "kemarin"}, "m5", NOW) is None
    assert parse_record({**base, "DateTime": "2026-12-12T11:00:00"}, "m5", NOW) is None

def test_build_messages_one_per_record():
    messages = build_messages("m5", fixture("m5"), NOW)
    assert len(messages) == 15
    key, value = messages[0]
    message = json.loads(value)
    assert message["feed"] == "m5"
    assert message["ingested_at"] == "2026-12-20T01:02:03+00:00"
    assert message["record"] == split_records(fixture("m5"))[0]  # mentah, tanpa diubah
    assert key == f"{message['record']['DateTime']}|{message['record']['Coordinates']}"

def test_poll_once_continues_when_a_feed_fails(monkeypatch):
    monkeypatch.setattr("ingestion.bmkg.time.sleep", lambda _: None)
    urls = {url: feed for feed, url in BMKG_FEEDS.items()}

    def handler(request: httpx.Request) -> httpx.Response:
        feed = urls[str(request.url)]
        if feed == "m5":
            return httpx.Response(503)
        return httpx.Response(200, content=fixture(feed))

    sent = []
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        count, failed = poll_once(client, lambda k, v: sent.append((k, v)), now=NOW)
    assert failed == ["m5"]
    assert count == len(sent) == 16  # latest 1 + felt 15

def test_poll_interval_has_minimum(monkeypatch):
    monkeypatch.setenv("POLL_INTERVAL_SECONDS", "5")
    assert poll_interval() == MIN_POLL_SECONDS
    monkeypatch.setenv("POLL_INTERVAL_SECONDS", "120")
    assert poll_interval() == 120

def test_consumer_roundtrip_from_producer_messages():
    values = [value for _, value in build_messages("felt", fixture("felt"), NOW)]
    values.append(b"bukan json")
    values.append(json.dumps({"feed": "lain", "ingested_at": NOW.isoformat(),
                              "record": {}}).encode())
    values.append(json.dumps({"feed": "m5", "ingested_at": NOW.isoformat(),
                              "record": {"Magnitude": "x"}}).encode())
    rows, skipped = to_rows(values)
    assert len(rows) == 15
    assert skipped == 3
    assert {row["feed"] for row in rows} == {"felt"}

def test_insert_rows_posts_json_each_row():
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    rows, _ = to_rows([value for _, value in build_messages("latest", fixture("latest"), NOW)])
    client = httpx.Client(base_url="http://clickhouse:8123",
                          transport=httpx.MockTransport(handler))
    insert_rows(client, rows)
    insert_rows(client, [])  # batch kosong tidak mengirim apa-apa
    (request,) = requests
    assert request.url.params["query"] == "INSERT INTO bmkg.earthquake_records FORMAT JSONEachRow"
    assert json.loads(request.content)["shakemap"] == "20261219130303.mmi.jpg"

def test_insert_rows_raises_on_clickhouse_error():
    client = httpx.Client(
        base_url="http://clickhouse:8123",
        transport=httpx.MockTransport(lambda r: httpx.Response(500, text="boom")),
    )
    try:
        insert_rows(client, [{"event_id": "x"}])
    except RuntimeError as exc:
        assert "boom" in str(exc)
    else:
        raise AssertionError("harus gagal")
