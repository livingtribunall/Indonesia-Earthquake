"""Smoke test dashboard Streamlit dengan DuckDB sementara (tanpa network)."""

import json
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
                timestamp '2026-12-01 00:00:00' + to_hours(i) as event_time_utc,
                -2.0 as latitude,
                120.0 as longitude,
                4.0 + i / 10 as magnitude,
                10.0 as depth_km,
                'Pusat gempa berada di darat 5 km utara Contoh' as region,
                'Contoh' as region_place,
                cast(null as varchar) as felt_description,
                'Tidak berpotensi tsunami' as potential
            from range(?) t(i)
            """,
            [n],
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
