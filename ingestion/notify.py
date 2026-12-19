"""Notifikasi Telegram: gempa baru M >= 5 dan workflow gagal.

    python -m ingestion.notify new-quakes   # setelah dbt build
    python -m ingestion.notify failure      # kalau workflow gagal

Kalau TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID kosong, notifikasi dilewati (exit 0),
supaya run lokal dan CI tidak butuh Telegram.

Gempa yang sudah dikirim dicatat di tabel ops.notified_events (database yang sama
dengan dbt), jadi tidak ada notifikasi ganda walau workflow diulang, dan gempa yang
terlewat karena satu run gagal tetap terkirim di run berikutnya.
"""

import html
import logging
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import httpx

logger = logging.getLogger("notify")

MIN_MAGNITUDE = 5.0
# hanya gempa yang terjadi dalam jendela ini yang dianggap "baru"; mencegah banjir
# notifikasi untuk gempa lama (mis. saat pertama kali dipasang)
NEW_WINDOW = timedelta(hours=24)
WIB_OFFSET = timedelta(hours=7)
TELEGRAM_API = "https://api.telegram.org"

def database_path() -> str:
    target = os.environ.get("DBT_TARGET", "local").strip().lower()
    if target == "prod":
        return "md:" + os.environ.get("MOTHERDUCK_DATABASE", "indonesia_earthquake").strip()
    if target == "local":
        return str(Path(os.environ.get("LOCAL_DATA_DIR", "./data")) / "earthquakes.duckdb")
    raise ValueError(f"DBT_TARGET tidak dikenal: {target!r} (pilihan: local, prod)")

def telegram_config() -> tuple[str, str] | None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        return None
    return token, chat_id

def send_telegram(client: httpx.Client, token: str, chat_id: str, text: str) -> None:
    response = client.post(
        f"{TELEGRAM_API}/bot{token}/sendMessage",
        json={
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
        timeout=20.0,
    )
    response.raise_for_status()

def ensure_notified_table(con: Any) -> None:
    con.execute("create schema if not exists ops")
    con.execute(
        "create table if not exists ops.notified_events ("
        "event_id varchar not null, notified_at timestamp not null)"
    )

def pending_quakes(con: Any, now: datetime) -> list[dict]:
    """Gempa M >= 5 dalam NEW_WINDOW terakhir yang belum pernah dinotifikasi."""
    since = (now - NEW_WINDOW).astimezone(UTC).replace(tzinfo=None)
    cur = con.execute(
        """
        select event_id, event_time_utc, magnitude, depth_km, region, potential
        from silver_earthquakes
        where magnitude >= ?
          and event_time_utc >= ?
          and event_id not in (select event_id from ops.notified_events)
        order by event_time_utc
        """,
        [MIN_MAGNITUDE, since],
    )
    columns = [c[0] for c in cur.description]
    return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]

def format_quake(quake: dict) -> str:
    time_wib = (quake["event_time_utc"] + WIB_OFFSET).strftime("%d-%m-%Y %H:%M:%S WIB")
    lines = [
        f"<b>Gempa M {quake['magnitude']:.1f}</b>",
        time_wib,
        html.escape(quake["region"] or "-"),
    ]
    if quake["depth_km"] is not None:
        lines.append(f"Kedalaman: {quake['depth_km']:.0f} km")
    if quake["potential"]:
        lines.append(html.escape(quake["potential"]))
    lines.append("Sumber: BMKG")
    return "\n".join(lines)

def notify_new_quakes(con: Any, client: httpx.Client, token: str, chat_id: str,
                      now: datetime | None = None) -> int:
    """Kirim notifikasi gempa baru; kembalikan jumlah yang terkirim."""
    now = now or datetime.now(UTC)
    ensure_notified_table(con)
    sent = 0
    for quake in pending_quakes(con, now):
        send_telegram(client, token, chat_id, format_quake(quake))
        # dicatat per gempa setelah berhasil terkirim -> kalau gagal di tengah, sisanya
        # dicoba lagi di run berikutnya
        con.execute(
            "insert into ops.notified_events values (?, ?)",
            [quake["event_id"], now.astimezone(UTC).replace(tzinfo=None)],
        )
        sent += 1
    return sent

def failure_message() -> str:
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    workflow = os.environ.get("GITHUB_WORKFLOW", "ingest")
    text = f"<b>Workflow {html.escape(workflow)} gagal</b>"
    if repo and run_id:
        text += f"\n{server}/{repo}/actions/runs/{run_id}"
    return text

def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if len(argv) != 1 or argv[0] not in ("new-quakes", "failure"):
        logger.error("Pemakaian: python -m ingestion.notify (new-quakes|failure)")
        return 2

    config = telegram_config()
    if config is None:
        logger.warning("TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID kosong, notifikasi dilewati")
        return 0
    token, chat_id = config

    with httpx.Client() as client:
        if argv[0] == "failure":
            send_telegram(client, token, chat_id, failure_message())
            logger.info("Notifikasi kegagalan terkirim")
            return 0

        with duckdb.connect(database_path()) as con:
            sent = notify_new_quakes(con, client, token, chat_id)
        logger.info("%d notifikasi gempa baru terkirim", sent)
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
