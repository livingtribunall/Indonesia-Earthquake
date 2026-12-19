"""Fetch feed gempa BMKG.

Hanya mengambil respons mentah (bytes) apa adanya. Parsing dan casting dilakukan
di layer silver (dbt), bukan di sini.
"""

import json
import logging
import time

import httpx

logger = logging.getLogger(__name__)

BASE_URL = "https://www.bmkg.go.id/publik/gempa"

# feed -> URL endpoint. Nama feed dipakai di path bronze.
FEEDS: dict[str, str] = {
    "latest": BASE_URL,
    "m5": f"{BASE_URL}/m5",
    "felt": f"{BASE_URL}/dirasakan",
}

USER_AGENT = "indonesia-earthquake-data-platform/0.1"
TIMEOUT_SECONDS = 20.0
MAX_ATTEMPTS = 3
BACKOFF_SECONDS = 2.0


def make_client() -> httpx.Client:
    return httpx.Client(
        timeout=TIMEOUT_SECONDS,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        follow_redirects=True,
    )


def _is_retryable_status(status: int) -> bool:
    return status == 429 or status >= 500


def fetch_feed(client: httpx.Client, feed: str, *, backoff: float = BACKOFF_SECONDS) -> bytes:
    """Ambil satu feed BMKG dan kembalikan body mentahnya.

    Retry sederhana (maks MAX_ATTEMPTS) untuk error jaringan, HTTP 429/5xx, dan
    body yang bukan JSON. Body divalidasi sebagai JSON supaya halaman error HTML
    tidak masuk bronze, tapi yang dikembalikan tetap bytes asli tanpa diubah.
    """
    url = FEEDS[feed]
    last_error: Exception | None = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = client.get(url)
            response.raise_for_status()
            body = response.content
            json.loads(body)  # validasi saja, hasilnya tidak dipakai
            return body
        except httpx.HTTPStatusError as exc:
            last_error = exc
            if not _is_retryable_status(exc.response.status_code):
                break  # 4xx lain tidak akan sembuh dengan retry
        except (httpx.TransportError, json.JSONDecodeError) as exc:
            last_error = exc

        if attempt < MAX_ATTEMPTS:
            wait = backoff * attempt
            logger.warning(
                "Feed %s gagal (percobaan %d/%d): %s. Retry %.0fs lagi.",
                feed,
                attempt,
                MAX_ATTEMPTS,
                last_error,
                wait,
            )
            time.sleep(wait)

    raise RuntimeError(f"Gagal fetch feed {feed} dari {url}: {last_error}") from last_error
