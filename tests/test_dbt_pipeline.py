"""Test dbt bronze -> silver -> gold di atas fixture BMKG nyata, tanpa network.

Fixture disalin ke layout bronze di folder sementara (dua kali run dengan
timestamp berbeda + satu file sintetis), lalu `dbt build` dijalankan dengan
LOCAL_DATA_DIR menunjuk ke folder itu. Hasilnya dicek langsung dari DuckDB.
"""

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from dbt.cli.main import dbtRunner

from ingestion.storage import LocalStorage, MotherDuckStorage, bronze_key

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures"
DBT_DIR = ROOT / "dbt"
FEEDS = ("latest", "m5", "felt")
RUN_1 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
RUN_2 = datetime(2026, 12, 20, 0, 15, tzinfo=UTC)
SYNTHETIC_RUN = datetime(2026, 12, 20, 0, 30, tzinfo=UTC)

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

def bronze_items() -> list[tuple[str, bytes]]:
    """Key bronze + isi: fixture 2x run dengan timestamp berbeda + satu run sintetis."""
    items = [
        (bronze_key(feed, run), (FIXTURES / f"bmkg_{feed}.json").read_bytes())
        for run in (RUN_1, RUN_2)
        for feed in FEEDS
    ]
    items.append((bronze_key("m5", SYNTHETIC_RUN), json.dumps(SYNTHETIC_M5).encode()))
    return items

def run_dbt(data_dir: Path, backend: str, command: str = "build"):
    """Jalankan perintah dbt (target local) dengan bronze di data_dir."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("STORAGE_BACKEND", backend)
        mp.setenv("LOCAL_DATA_DIR", data_dir.as_posix())
        mp.setenv("DBT_TARGET", "local")
        return dbtRunner().invoke(
            [
                *command.split(),
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target", "local",
                "--target-path", str(data_dir / "dbt_target"),
                "--log-path", str(data_dir / "dbt_logs"),
                "--no-partial-parse",
                "--quiet",
            ]
        )

def dbt_build(data_dir: Path, backend: str) -> None:
    result = run_dbt(data_dir, backend)
    assert result.success, f"dbt build gagal: {result.exception}"

# local: bronze berupa file JSON; motherduck: bronze berupa tabel raw.bmkg_files
# (diuji di file DuckDB lokal, logikanya sama dengan MotherDuck). Hasil harus identik.
@pytest.fixture(scope="module", params=["local", "motherduck"])
def warehouse(request, tmp_path_factory):
    """Bangun bronze dari fixture, jalankan dbt build, kembalikan koneksi DuckDB."""
    backend = request.param
    data_dir = tmp_path_factory.mktemp(f"data_{backend}")
    db_path = data_dir / "earthquakes.duckdb"
    if backend == "local":
        storage = LocalStorage(data_dir)
        for key, content in bronze_items():
            storage.write(key, content)
    else:
        with duckdb.connect(str(db_path)) as raw_con:
            storage = MotherDuckStorage(raw_con)
            for key, content in bronze_items():
                storage.write(key, content)

    dbt_build(data_dir, backend)

    # tanpa read_only: dbt-duckdb masih memegang koneksi ke file yang sama di proses ini,
    # dan DuckDB menolak koneksi kedua dengan konfigurasi berbeda
    con = duckdb.connect(str(db_path))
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

def test_quality_tests_flag_out_of_range_values(tmp_path):
    # magnitudo 12 -> error (mustahil); latitude 20 (di luar Indonesia) -> cukup warn
    record = dict(SYNTHETIC_M5["Infogempa"]["gempa"][0])
    record.update({"Coordinates": "20.00,126.81", "Magnitude": "12.0"})
    payload = json.dumps({"Infogempa": {"gempa": [record]}}).encode()
    LocalStorage(tmp_path).write(bronze_key("m5", RUN_1), payload)

    result = run_dbt(tmp_path, "local")
    assert not result.success
    status = {r.node.name: str(r.status) for r in result.result.results}

    def test_status(column: str) -> str:
        prefix = f"value_between_silver_earthquakes_{column}"
        return next(v for name, v in status.items() if name.startswith(prefix))

    assert test_status("magnitude") == "fail"
    assert test_status("latitude") == "warn"

@pytest.mark.parametrize(
    ("age", "expected"),
    [(timedelta(minutes=5), "pass"), (timedelta(hours=2), "warn"), (timedelta(hours=7), "error")],
)
def test_source_freshness(tmp_path, age, expected):
    ingested_at = datetime.now(UTC).replace(microsecond=0) - age
    with duckdb.connect(str(tmp_path / "earthquakes.duckdb")) as con:
        MotherDuckStorage(con).write(bronze_key("m5", ingested_at), b"{}")

    result = run_dbt(tmp_path, "motherduck", "source freshness")
    statuses = [str(r.status) for r in result.result.results]
    assert statuses == [expected]

def test_streaming_parser_matches_silver(warehouse):
    # Mode streaming (Fase 4) memakai parser Python sendiri; event_id dan kolom
    # kuncinya harus sama dengan silver supaya kedua mode bisa dibandingkan.
    from streaming.parse import parse_record, split_records

    events = {}
    for key, content in bronze_items():
        feed = key.split("/")[2]
        for record in split_records(content):
            row = parse_record(record, feed, RUN_1)
            if row is not None:
                events[row["event_id"]] = row
    silver = {
        r[0]: r[1:]
        for r in warehouse.execute(
            "select event_id, strftime(event_time_utc, '%Y-%m-%d %H:%M:%S'), latitude,"
            " longitude, magnitude, depth_km from silver_earthquakes"
        ).fetchall()
    }
    assert set(events) == set(silver)
    for eid, row in events.items():
        expected = (row["event_time_utc"], row["latitude"], row["longitude"], row["magnitude"],
                    row["depth_km"])
        assert silver[eid] == expected
