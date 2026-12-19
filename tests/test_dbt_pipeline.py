"""Test dbt bronze -> silver -> gold di atas fixture BMKG nyata, tanpa network.

Fixture disalin ke layout bronze di folder sementara (dua kali run dengan
timestamp berbeda + satu file sintetis), lalu `dbt build` dijalankan dengan
LOCAL_DATA_DIR menunjuk ke folder itu. Hasilnya dicek langsung dari DuckDB.
"""

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from dbt.cli.main import dbtRunner

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures"
DBT_DIR = ROOT / "dbt"
FEEDS = ("latest", "m5", "felt")
RUN_1 = "20261220T000000Z"
RUN_2 = "20261220T001500Z"
SYNTHETIC_RUN = "20261220T003000Z"

# Record sintetis di feed m5:
# - gempa Melonguane yang sama dengan fixture ("3.00,126.81", "5.4") tapi angkanya
#   ditulis beda -> harus tetap jadi satu event dengan yang asli
# - record rusak (magnitudo bukan angka) -> harus dibuang, build tetap sukses
SYNTHETIC_M5 = {
    "Infogempa": {
        "gempa": [
            {
                "Tanggal": "12 Des 2026",
                "Jam": "18:20:37 WIB",
                "DateTime": "2026-12-12T11:20:37+00:00",
                "Coordinates": "3.0,126.810",
                "Lintang": "3.0 LU",
                "Bujur": "126.81 BT",
                "Magnitude": "5.40",
                "Kedalaman": "10 km",
                "Wilayah": "111 km Tenggara MELONGUANE-SULUT",
                "Potensi": "Tidak berpotensi tsunami",
            },
            {
                "Tanggal": "12 Des 2026",
                "Jam": "18:00:00 WIB",
                "DateTime": "2026-12-12T11:00:00+00:00",
                "Coordinates": "1.00,120.00",
                "Lintang": "1.00 LU",
                "Bujur": "120.00 BT",
                "Magnitude": "tidak tersedia",
                "Kedalaman": "10 km",
                "Wilayah": "10 km Utara CONTOH-SULTENG",
                "Potensi": "Tidak berpotensi tsunami",
            },
        ]
    }
}

FIXTURE_RECORDS = 31  # latest 1 + m5 15 + felt 15
FIXTURE_EVENTS = 27  # setelah dedup lintas feed (cek manual dari fixture)

def write_bronze(data_dir: Path, feed: str, ts: str, content: bytes) -> None:
    dt = datetime.strptime(ts, "%Y%m%dT%H%M%SZ").strftime("%Y-%m-%d")
    path = data_dir / "bronze" / "bmkg" / feed / f"dt={dt}" / f"{feed}_{ts}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)

def dbt_build(data_dir: Path) -> None:
    """Jalankan dbt build (target local) dengan bronze di data_dir."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("STORAGE_BACKEND", "local")
        mp.setenv("LOCAL_DATA_DIR", data_dir.as_posix())
        mp.setenv("DBT_TARGET", "local")
        result = dbtRunner().invoke(
            [
                "build",
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target", "local",
                "--target-path", str(data_dir / "dbt_target"),
                "--log-path", str(data_dir / "dbt_logs"),
                "--no-partial-parse",
                "--quiet",
            ]
        )
    assert result.success, f"dbt build gagal: {result.exception}"

@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    """Bangun bronze dari fixture, jalankan dbt build, kembalikan koneksi DuckDB."""
    data_dir = tmp_path_factory.mktemp("data")
    for ts in (RUN_1, RUN_2):
        for feed in FEEDS:
            write_bronze(data_dir, feed, ts, (FIXTURES / f"bmkg_{feed}.json").read_bytes())
    write_bronze(data_dir, "m5", SYNTHETIC_RUN, json.dumps(SYNTHETIC_M5).encode())

    dbt_build(data_dir)

    # tanpa read_only: dbt-duckdb masih memegang koneksi ke file yang sama di proses ini,
    # dan DuckDB menolak koneksi kedua dengan konfigurasi berbeda
    con = duckdb.connect(str(data_dir / "earthquakes.duckdb"))
    yield con
    con.close()
    shutil.rmtree(data_dir / "dbt_target", ignore_errors=True)

def one(con, sql: str, params: list | None = None):
    rows = con.execute(sql, params or []).fetchall()
    assert len(rows) == 1, f"harus tepat 1 baris, dapat {len(rows)}"
    return rows[0]

def event(con, event_time_utc: str) -> dict:
    cur = con.execute(
        "select * from silver_earthquakes where event_time_utc = cast(? as timestamp)",
        [event_time_utc],
    )
    rows = cur.fetchall()
    assert len(rows) == 1, f"event {event_time_utc}: harus tepat 1 baris, dapat {len(rows)}"
    return dict(zip([c[0] for c in cur.description], rows[0], strict=True))

def test_bronze_flattens_object_and_list(warehouse):
    # 2 run fixture + 2 record sintetis
    (n,) = one(warehouse, "select count(*) from bronze_bmkg_records")
    assert n == FIXTURE_RECORDS * 2 + 2
    rows = warehouse.execute(
        "select feed, count(*) from bronze_bmkg_records group by 1 order by 1"
    ).fetchall()
    assert rows == [("felt", 30), ("latest", 2), ("m5", 32)]

def test_silver_dedups_across_runs_and_feeds(warehouse):
    (n,) = one(warehouse, "select count(*) from silver_earthquakes")
    assert n == FIXTURE_EVENTS
    (distinct_ids,) = one(warehouse, "select count(distinct event_id) from silver_earthquakes")
    assert distinct_ids == n

def test_event_id_normalizes_number_formatting(warehouse):
    # "3.00,126.81"/"5.4" (fixture) dan "3.0,126.810"/"5.40" (sintetis) = satu event
    e = event(warehouse, "2026-12-12 11:20:37")
    assert len(e["event_id"]) == 32
    assert e["latitude"] == 3.0
    assert e["magnitude"] == 5.4
    assert e["last_ingested_at"] == datetime(2026, 12, 20, 0, 30, 0)

def test_unparseable_record_is_dropped(warehouse):
    (n,) = one(
        warehouse,
        "select count(*) from silver_earthquakes where event_time_utc = '2026-12-12 11:00:00'",
    )
    assert n == 0

def test_event_in_all_feeds(warehouse):
    e = event(warehouse, "2026-12-19 06:03:03")
    assert e["feeds"] == "felt,latest,m5"
    assert (e["latitude"], e["longitude"], e["magnitude"], e["depth_km"]) == (
        -4.92,
        130.44,
        5.9,
        15.0,
    )
    # region & potential dari feed latest (prioritas tertinggi saat ingested_at seri)
    assert e["region"] == "Pusat gempa berada di laut 201 km barat daya Seram Bagian Timur"
    assert e["potential"] == "Gempa ini dirasakan untuk diteruskan pada masyarakat"
    assert e["shakemap"] == "20261219130303.mmi.jpg"
    assert e["felt_description"] == "II-III Banda"
    assert e["felt_mmi_max"] == 3
    assert e["region_place"] == "Seram Bagian Timur"
    assert e["region_key"] == "SERAMBAGIANTIMUR"
    assert e["first_ingested_at"] == datetime(2026, 12, 20, 0, 0, 0)
    assert e["last_ingested_at"] == datetime(2026, 12, 20, 0, 15, 0)

def test_event_in_felt_and_m5(warehouse):
    e = event(warehouse, "2026-12-18 07:06:49")
    assert e["feeds"] == "felt,m5"
    # region dari felt (format kalimat), potential hanya ada di m5
    assert e["region"] == "Pusat gempa berada di laut 103 km barat laut Saburaijua"
    assert e["potential"] == "Tidak berpotensi tsunami"
    assert e["felt_mmi_max"] == 5  # "IV-V Saburaijua, IV Kab. Sumba Timur, ..."
    assert e["shakemap"] is None

def test_m5_only_event(warehouse):
    e = event(warehouse, "2026-12-11 16:24:55")
    assert e["feeds"] == "m5"
    assert e["region_place"] == "TAHUNA"
    assert e["region_key"] == "TAHUNA"
    assert e["felt_description"] is None
    assert e["felt_mmi_max"] is None

@pytest.mark.parametrize(
    ("event_time_utc", "region_place", "felt_mmi_max"),
    [
        ("2026-12-10 02:56:47", "Jantho", 4),  # "... timur laut Jantho, Aceh Besar"
        ("2026-12-18 04:31:14", "Padang Panjang", 3),  # "II - III Padang Panjang, ..."
        ("2026-12-17 02:48:19", "Kolaka Timur", 3),  # arah "Barat Daya" huruf besar
        ("2026-12-09 18:01:21", "Pacitan", 3),  # ada di felt & m5
    ],
)
def test_region_place_and_mmi(warehouse, event_time_utc, region_place, felt_mmi_max):
    e = event(warehouse, event_time_utc)
    assert e["region_place"] == region_place
    assert e["felt_mmi_max"] == felt_mmi_max

def test_gold_totals_match_silver(warehouse):
    for table in ("gold_daily_counts", "gold_by_region", "gold_by_magnitude_band"):
        (total,) = one(warehouse, f"select sum(event_count) from {table}")
        assert total == FIXTURE_EVENTS, table

def test_gold_by_region_prefers_sentence_label(warehouse):
    row = one(
        warehouse,
        "select region_name, event_count from gold_by_region where region_key = 'PACITAN'",
    )
    assert row == ("Pacitan", 1)

def test_gold_magnitude_bands_always_complete(warehouse):
    rows = warehouse.execute(
        "select magnitude_band, event_count from gold_by_magnitude_band order by band_order"
    ).fetchall()
    assert rows == [
        ("< 3.0", 1),
        ("3.0 - 3.9", 10),
        ("4.0 - 4.9", 1),
        ("5.0 - 5.9", 14),
        ("6.0 - 6.9", 1),
        (">= 7.0", 0),
    ]

def test_bronze_incremental_reads_only_new_recent_files(tmp_path):
    for feed in FEEDS:
        write_bronze(tmp_path, feed, RUN_1, (FIXTURES / f"bmkg_{feed}.json").read_bytes())
    dbt_build(tmp_path)

    # run berikutnya: satu file baru di partisi hari ini (UTC) + file rusak di partisi
    # lama. File lama di luar lookback tidak boleh dibaca sama sekali (kalau dibaca,
    # build gagal karena JSON rusak) dan file yang sudah dimuat tidak boleh dobel.
    now_ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    write_bronze(tmp_path, "felt", now_ts, (FIXTURES / "bmkg_felt.json").read_bytes())
    old = tmp_path / "bronze" / "bmkg" / "m5" / "dt=2000-01-01" / "m5_20000101T000000Z.json"
    old.parent.mkdir(parents=True)
    old.write_bytes(b"{ rusak")
    dbt_build(tmp_path)

    con = duckdb.connect(str(tmp_path / "earthquakes.duckdb"))
    try:
        rows = con.execute(
            "select feed, count(*), count(distinct source_file) "
            "from bronze_bmkg_records group by 1 order by 1"
        ).fetchall()
        assert rows == [("felt", 30, 2), ("latest", 1, 1), ("m5", 15, 1)]
        (n,) = con.execute("select count(*) from silver_earthquakes").fetchone()
        assert n == FIXTURE_EVENTS
    finally:
        con.close()
