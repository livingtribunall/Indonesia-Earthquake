import json
from datetime import UTC, datetime

import duckdb
import httpx
import pytest

from ingestion import notify

NOW = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)

def make_warehouse() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(
        "create table silver_earthquakes (event_id varchar, event_time_utc timestamp, "
        "magnitude double, depth_km double, region varchar, potential varchar)"
    )
    con.executemany(
        "insert into silver_earthquakes values (?, ?, ?, ?, ?, ?)",
        [
            # baru, M >= 5 -> dikirim
            ("a", datetime(2026, 12, 19, 6, 3, 3), 5.9, 15, "Seram <Maluku>",
             "Tidak berpotensi tsunami"),
            # baru tapi M < 5 -> tidak
            ("b", datetime(2026, 12, 19, 8, 0, 0), 4.2, 10, "Garut", None),
            # M >= 5 tapi lebih dari 24 jam lalu -> tidak
            ("c", datetime(2026, 12, 18, 0, 0, 0), 6.1, 30, "Nias", None),
        ],
    )
    return con

def recording_client(status: int = 200) -> tuple[httpx.Client, list[httpx.Request]]:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, json={"ok": status == 200})

    return httpx.Client(transport=httpx.MockTransport(handler)), requests

def test_notifies_only_new_strong_quakes_once():
    con = make_warehouse()
    client, requests = recording_client()

    assert notify.notify_new_quakes(con, client, "TOKEN", "123", now=NOW) == 1
    assert len(requests) == 1
    assert requests[0].url.path == "/botTOKEN/sendMessage"
    body = json.loads(requests[0].content)
    assert body["chat_id"] == "123"
    assert body["parse_mode"] == "HTML"
    text = body["text"]
    assert "M 5.9" in text
    assert "19-12-2026 13:03:03 WIB" in text
    assert "Seram &lt;Maluku&gt;" in text
    assert "Kedalaman: 15 km" in text
    assert "Sumber: BMKG" in text

    # run berikutnya tidak mengirim ulang
    assert notify.notify_new_quakes(con, client, "TOKEN", "123", now=NOW) == 0
    assert len(requests) == 1

def test_failed_send_is_retried_next_run():
    con = make_warehouse()
    failing, _ = recording_client(status=500)
    with pytest.raises(httpx.HTTPStatusError):
        notify.notify_new_quakes(con, failing, "TOKEN", "123", now=NOW)

    client, requests = recording_client()
    assert notify.notify_new_quakes(con, client, "TOKEN", "123", now=NOW) == 1
    assert len(requests) == 1

def test_failure_message_links_to_run(monkeypatch):
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_RUN_ID", "42")
    monkeypatch.setenv("GITHUB_WORKFLOW", "ingest")
    text = notify.failure_message()
    assert "ingest gagal" in text
    assert "https://github.com/owner/repo/actions/runs/42" in text

def test_skips_without_telegram_config(monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    assert notify.main(["new-quakes"]) == 0
    assert notify.main(["failure"]) == 0

def test_rejects_unknown_command():
    assert notify.main(["foo"]) == 2

def test_status_summary():
    from ingestion import status

    result = status.build_status(make_warehouse(), NOW)
    assert result["total_events"] == 3
    assert result["latest_event_utc"] == "2026-12-19T08:00:00Z"
    assert result["events_last_7d"] == 3
    assert result["max_magnitude_last_7d"] == 6.1
    assert result["updated_at_utc"] == "2026-12-20T00:00:00Z"
    assert "BMKG" in result["source"]
