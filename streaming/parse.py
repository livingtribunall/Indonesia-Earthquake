"""Parser record BMKG untuk mode streaming.

Logikanya sengaja disamakan dengan model dbt `silver_earthquakes` (casting,
`felt_mmi_max`, dan terutama `event_id`), supaya event yang sama punya ID yang
sama di MotherDuck dan di ClickHouse. Kesamaan ini dicek di
tests/test_streaming.py terhadap hasil dbt build.

Bedanya: di sini satu record diparse sendiri-sendiri. Dedup lintas feed (nilai
non-null terbaru per kolom) dilakukan di ClickHouse (view `bmkg.earthquakes`).
"""

import hashlib
import json
import re
from datetime import UTC, datetime
from typing import Any

FEEDS = ("latest", "m5", "felt")

ROMAN = {
    "I": 1, "II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6,
    "VII": 7, "VIII": 8, "IX": 9, "X": 10, "XI": 11, "XII": 12,
}
# urutan alternatif sama dengan regex di silver (yang panjang dulu)
ROMAN_RE = re.compile(r"\b(XII|XI|IX|X|VIII|VII|VI|IV|V|III|II|I)\b")
NUMBER_RE = re.compile(r"([0-9]+(\.[0-9]+)?)")

def split_records(payload: bytes | str) -> list[dict[str, Any]]:
    """Respons mentah satu feed -> list record (latest: object tunggal, m5/felt: list)."""
    gempa = json.loads(payload)["Infogempa"]["gempa"]
    return [gempa] if isinstance(gempa, dict) else list(gempa)

def _text(value: Any) -> str | None:
    if value is None:
        return None
    value = str(value).strip()
    return value or None

def _float(value: Any) -> float | None:
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None

def parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).strip())
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC).replace(tzinfo=None)

def mmi_max(felt: str | None) -> int | None:
    if not felt:
        return None
    levels = [ROMAN[match] for match in ROMAN_RE.findall(felt)]
    return max(levels) if levels else None

def event_id(event_time_utc: datetime, latitude: float, longitude: float, magnitude: float) -> str:
    """Sama persis dengan md5(...) di silver_earthquakes."""
    key = (
        f"{event_time_utc:%Y-%m-%dT%H:%M:%SZ}"
        f"|{latitude:.2f}|{longitude:.2f}|{magnitude:.1f}"
    )
    return hashlib.md5(key.encode()).hexdigest()

def parse_record(record: dict[str, Any], feed: str, ingested_at: datetime) -> dict[str, Any] | None:
    """Satu record BMKG -> satu baris ClickHouse. None kalau field kuncinya rusak.

    Seperti di silver, record yang waktu/koordinat/magnitudonya tidak bisa
    di-parse dibuang, bukan membuat consumer berhenti.
    """
    event_time = parse_time(record.get("DateTime"))
    coordinates = str(record.get("Coordinates") or "").split(",")
    latitude = _float(coordinates[0]) if len(coordinates) >= 1 else None
    longitude = _float(coordinates[1]) if len(coordinates) >= 2 else None
    magnitude = _float(record.get("Magnitude"))
    if event_time is None or latitude is None or longitude is None or magnitude is None:
        return None

    depth_match = NUMBER_RE.search(str(record.get("Kedalaman") or ""))
    felt = _text(record.get("Dirasakan"))
    return {
        "event_id": event_id(event_time, latitude, longitude, magnitude),
        "feed": feed,
        "ingested_at": ingested_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S"),
        "event_time_utc": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "latitude": latitude,
        "longitude": longitude,
        "magnitude": magnitude,
        "depth_km": float(depth_match.group(1)) if depth_match else None,
        "region": _text(record.get("Wilayah")),
        "potential": _text(record.get("Potensi")),
        "felt_description": felt,
        "felt_mmi_max": mmi_max(felt),
        "shakemap": _text(record.get("Shakemap")),
    }
