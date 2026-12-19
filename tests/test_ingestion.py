"""Test ingestion tanpa request ke BMKG (pakai httpx.MockTransport + fixture)."""

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
from botocore.stub import Stubber

from ingestion.bmkg import FEEDS, fetch_feed
from ingestion.main import run
from ingestion.storage import (
    LocalStorage,
    R2Storage,
    bronze_key,
    get_storage,
    make_r2_client,
)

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

def make_stubbed_r2() -> tuple[R2Storage, Stubber]:
    # kredensial palsu; Stubber mencegat semua call sehingga tidak ada request jaringan
    client = make_r2_client("acc123", "key", "secret")
    return R2Storage("bucket", client), Stubber(client)

def test_r2_storage_writes_with_if_none_match():
    storage, stub = make_stubbed_r2()
    key = bronze_key("m5", INGESTED_AT)
    stub.add_response(
        "put_object",
        {},
        {
            "Bucket": "bucket",
            "Key": key,
            "Body": b"{}",
            "ContentType": "application/json",
            "IfNoneMatch": "*",
        },
    )
    with stub:
        assert storage.write(key, b"{}") == f"r2://bucket/{key}"
    stub.assert_no_pending_responses()

def test_r2_storage_never_overwrites():
    storage, stub = make_stubbed_r2()
    stub.add_client_error("put_object", "PreconditionFailed", http_status_code=412)
    with stub, pytest.raises(FileExistsError):
        storage.write(bronze_key("m5", INGESTED_AT), b"{}")

def test_get_storage_r2_requires_env(monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "r2")
    for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET"):
        monkeypatch.setenv(name, "x")
    monkeypatch.setenv("R2_BUCKET", "")
    with pytest.raises(ValueError, match="R2_BUCKET"):
        get_storage()
    monkeypatch.setenv("R2_BUCKET", "bucket")
    storage = get_storage()
    assert isinstance(storage, R2Storage)
    assert storage.client.meta.endpoint_url == "https://x.r2.cloudflarestorage.com"
