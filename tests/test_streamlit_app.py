"""Smoke test dashboard Streamlit dengan DuckDB sementara (tanpa network)."""

import json
from datetime import date
from pathlib import Path

import duckdb
from streamlit.testing.v1 import AppTest

APP = str(Path(__file__).resolve().parent.parent / "app" / "streamlit_app.py")

def make_db(data_dir: Path, n: int) -> None:
    with duckdb.connect(str(data_dir / "earthquakes.duckdb")) as con:
        con.execute(
            """
            create table silver_earthquakes as
            select
                'ev' || i as event_id,
                timestamp '2026-12-01 00:00:00' + to_hours(i) as event_time_utc,
                -2.0 as latitude,
                120.0 as longitude,
                4.0 + i / 10 as magnitude,
                10.0 as depth_km,
                'Pusat gempa berada di darat 5 km utara Contoh' as region,
                'Contoh' as region_place,
                -- dua wilayah supaya top wilayah punya lebih dari satu grup
                case when i % 2 = 0 then 'CONTOH' else 'LAIN' end as region_key,
                cast(null as varchar) as felt_description,
                cast(null as integer) as felt_mmi_max,
                'Tidak berpotensi tsunami' as potential,
                case when i = ? - 1 then '20261201000000.mmi.jpg' end as shakemap
            from range(?) t(i)
            """,
            [n, n],
        )

def run_app(monkeypatch, data_dir: Path) -> AppTest:
    monkeypatch.setenv("DBT_TARGET", "local")
    monkeypatch.setenv("LOCAL_DATA_DIR", data_dir.as_posix())
    at = AppTest.from_file(APP, default_timeout=30)
    at.run()
    assert not at.exception, at.exception
    return at

def test_shows_latest_20_in_wib_and_bmkg_footer(monkeypatch, tmp_path):
    make_db(tmp_path, 25)
    at = run_app(monkeypatch, tmp_path)

    table = at.dataframe[0].value
    assert len(table) == 20
    # event terbaru: 2026-12-01 24:00 UTC = 2026-12-02 07:00 WIB
    assert table["Waktu (WIB)"].iloc[0] == "02-12-2026 07:00:00"
    assert any("Sumber data" in c.value and "BMKG" in c.value for c in at.caption)

def test_map_points_have_tooltip_details(monkeypatch, tmp_path):
    make_db(tmp_path, 3)
    at = run_app(monkeypatch, tmp_path)

    chart = at.get("deck_gl_json_chart")[0].proto
    assert "{region}" in chart.tooltip and "{magnitude}" in chart.tooltip
    points = json.loads(chart.json)["layers"][0]["data"]
    assert len(points) == 3
    assert points[0]["time_wib"] == "01-12-2026 09:00 WIB"
    assert points[0]["region"] == "Contoh"
    assert points[0]["felt"] == "-"

def test_missing_database_shows_error(monkeypatch, tmp_path):
    at = run_app(monkeypatch, tmp_path)
    assert at.error and "belum ada" in at.error[0].value
    assert not at.dataframe

def test_filters_charts_and_event_detail(monkeypatch, tmp_path):
    # 25 gempa per jam mulai 2026-12-01 00:00 UTC, magnitudo 4.0 .. 6.4
    make_db(tmp_path, 25)
    at = run_app(monkeypatch, tmp_path)

    assert at.metric[0].value == "25"
    assert at.metric[1].value == "15"  # M >= 5.0: i = 10..24
    assert len(at.tabs) == 3

    # detail default = gempa terbaru, yang punya shakemap
    assert "M 6.4" in at.selectbox[0].format_func(at.selectbox[0].value)
    details = " ".join(m.value for m in at.markdown)
    assert "Magnitudo:** 6.4" in details
    assert "cdn.bmkg.go.id/20261201000000.mmi.jpg" in details

    # filter magnitudo 5.0 - 10.0 -> 15 gempa, tabel tetap maks 20 baris
    at.sidebar.slider[0].set_value((5.0, 10.0)).run()
    assert not at.exception, at.exception
    assert at.metric[0].value == "15"
    assert len(at.dataframe[0].value) == 15

    # filter tanggal WIB 01-12 saja: 00:00-16:00 UTC = 07:00-23:00 WIB (17 gempa, M >= 5: 7)
    at.sidebar.date_input[0].set_value((date(2026, 12, 1), date(2026, 12, 1))).run()
    assert not at.exception, at.exception
    assert at.metric[0].value == "7"

def test_empty_filter_result_shows_info(monkeypatch, tmp_path):
    make_db(tmp_path, 3)
    at = run_app(monkeypatch, tmp_path)
    at.sidebar.slider[0].set_value((9.0, 10.0)).run()
    assert not at.exception, at.exception
    assert any("Tidak ada gempa" in i.value for i in at.info)
