"""Test ingestion tanpa request ke BMKG (pakai httpx.MockTransport + fixture)."""

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from ingestion.bmkg import FEEDS, fetch_feed
from ingestion.main import run
from ingestion.storage import LocalStorage, bronze_key

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE_BY_URL = {url: FIXTURES / f"bmkg_{feed}.json" for feed, url in FEEDS.items()}
INGESTED_AT = datetime(2026, 12, 20, 1, 2, 3, tzinfo=UTC)


def fixture_handler(request: httpx.Request) -> httpx.Response:
    path = FIXTURE_BY_URL[str(request.url)]
    return httpx.Response(200, content=path.read_bytes())


def make_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_bronze_key_layout():
    assert bronze_key("m5", INGESTED_AT) == "bronze/bmkg/m5/dt=2026-12-20/m5_20261220T010203Z.json"


def test_bronze_key_rejects_non_utc():
    wib = timezone(timedelta(hours=7))
    with pytest.raises(ValueError):
        bronze_key("m5", datetime(2026, 12, 20, 8, 0, tzinfo=wib))
    with pytest.raises(ValueError):
        bronze_key("m5", datetime(2026, 12, 20, 8, 0))


def test_run_writes_raw_bytes_unchanged(tmp_path):
    storage = LocalStorage(tmp_path)
    with make_client(fixture_handler) as client:
        failed = run(storage, client, ingested_at=INGESTED_AT)

    assert failed == []
    for feed in FEEDS:
        written = tmp_path / bronze_key(feed, INGESTED_AT)
        assert written.read_bytes() == (FIXTURES / f"bmkg_{feed}.json").read_bytes()


def test_local_storage_never_overwrites(tmp_path):
    storage = LocalStorage(tmp_path)
    key = bronze_key("latest", INGESTED_AT)
    storage.write(key, b"{}")
    with pytest.raises(FileExistsError):
        storage.write(key, b'{"x": 1}')
    assert (tmp_path / key).read_bytes() == b"{}"


def test_one_feed_failing_does_not_stop_others(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == FEEDS["m5"]:
            return httpx.Response(404)
        return fixture_handler(request)

    storage = LocalStorage(tmp_path)
    with make_client(handler) as client:
        failed = run(storage, client, ingested_at=INGESTED_AT)

    assert failed == ["m5"]
    assert (tmp_path / bronze_key("latest", INGESTED_AT)).exists()
    assert (tmp_path / bronze_key("felt", INGESTED_AT)).exists()
    assert not (tmp_path / bronze_key("m5", INGESTED_AT)).exists()


def test_fetch_retries_then_succeeds():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(503)
        return fixture_handler(request)

    with make_client(handler) as client:
        body = fetch_feed(client, "latest", backoff=0)
    assert calls["n"] == 2
    assert body == (FIXTURES / "bmkg_latest.json").read_bytes()


def test_fetch_rejects_non_json():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"<html>maintenance</html>")

    with make_client(handler) as client, pytest.raises(RuntimeError):
        fetch_feed(client, "latest", backoff=0)
