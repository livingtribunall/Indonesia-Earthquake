"""Dashboard minimal (Fase 1): peta gempa + tabel 20 gempa terakhir dari silver_earthquakes.

Sumber data mengikuti DBT_TARGET:
- local: file DuckDB hasil dbt di {LOCAL_DATA_DIR}/earthquakes.duckdb
- prod:  MotherDuck md:{MOTHERDUCK_DATABASE} (token dari env MOTHERDUCK_TOKEN)

Jalankan: uv run streamlit run app/streamlit_app.py
"""

import os
from pathlib import Path

import duckdb
import pandas as pd
import pydeck as pdk
import streamlit as st

LATEST_LIMIT = 20

# Waktu disimpan UTC; konversi ke WIB (UTC+7, tanpa DST) hanya di layer tampilan ini
EVENTS_SQL = """
select
    event_time_utc,
    latitude,
    longitude,
    magnitude,
    depth_km,
    coalesce(region_place, region) as region,
    felt_description,
    potential
from silver_earthquakes
order by event_time_utc desc
"""

def database_path() -> str:
    target = os.environ.get("DBT_TARGET", "local").strip().lower()
    if target == "prod":
        return "md:" + os.environ.get("MOTHERDUCK_DATABASE", "indonesia_earthquake").strip()
    if target == "local":
        return str(Path(os.environ.get("LOCAL_DATA_DIR", "./data")) / "earthquakes.duckdb")
    raise ValueError(f"DBT_TARGET tidak dikenal: {target!r} (pilihan: local, prod)")

@st.cache_data(ttl=300, show_spinner="Memuat data gempa...")
def load_events(path: str) -> pd.DataFrame:
    if not path.startswith("md:") and not Path(path).exists():
        raise FileNotFoundError(path)
    # koneksi dibuka per query lalu ditutup, supaya file lokal tidak terkunci untuk dbt
    with duckdb.connect(path, read_only=not path.startswith("md:")) as con:
        df = con.execute(EVENTS_SQL).df()
    df["event_time_wib"] = (
        pd.to_datetime(df["event_time_utc"]).dt.tz_localize("UTC").dt.tz_convert("Asia/Jakarta")
    )
    return df

MAP_TOOLTIP = {
    "html": (
        "<b>M {magnitude}</b> · {time_wib}<br/>"
        "{region}<br/>"
        "Kedalaman: {depth_km} km<br/>"
        "Dirasakan: {felt}"
    ),
    "style": {"fontSize": "12px"},
}

def map_points(df: pd.DataFrame) -> pd.DataFrame:
    """Data titik peta; semua kolom tooltip berupa teks/angka biasa supaya bisa diserialisasi."""
    return pd.DataFrame(
        {
            "latitude": df["latitude"],
            "longitude": df["longitude"],
            "magnitude": df["magnitude"],
            "depth_km": df["depth_km"].fillna(0).round().astype(int),
            "region": df["region"].fillna("-"),
            "felt": df["felt_description"].fillna("-"),
            "time_wib": df["event_time_wib"].dt.strftime("%d-%m-%Y %H:%M WIB"),
            # radius (meter) membesar mengikuti magnitudo supaya gempa besar menonjol
            "radius": df["magnitude"].clip(lower=1) ** 2 * 1500,
        }
    )

def render_map(df: pd.DataFrame) -> None:
    # pydeck (bawaan streamlit) dipakai alih-alih st.map karena st.map tidak punya tooltip
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=map_points(df),
        get_position=["longitude", "latitude"],
        get_radius="radius",
        get_fill_color=[220, 38, 38, 160],
        get_line_color=[255, 255, 255, 200],
        line_width_min_pixels=1,
        stroked=True,
        pickable=True,
    )
    view = pdk.ViewState(latitude=-2.5, longitude=118.0, zoom=3.6)
    # map_style "road" = basemap terang Carto (gratis, tanpa token). Default pydeck di
    # Streamlit mengikuti tema (gelap kalau browser/OS dalam mode gelap).
    deck = pdk.Deck(
        layers=[layer], initial_view_state=view, tooltip=MAP_TOOLTIP, map_style="road"
    )
    st.pydeck_chart(deck, height=480)

def render_latest_table(df: pd.DataFrame) -> None:
    latest = df.head(LATEST_LIMIT)
    table = pd.DataFrame(
        {
            "Waktu (WIB)": latest["event_time_wib"].dt.strftime("%d-%m-%Y %H:%M:%S"),
            "Magnitudo": latest["magnitude"],
            "Kedalaman (km)": latest["depth_km"],
            "Wilayah": latest["region"],
            "Dirasakan": latest["felt_description"],
            "Potensi": latest["potential"],
        }
    )
    st.dataframe(table, hide_index=True, width="stretch")

def main() -> None:
    st.set_page_config(page_title="Gempa Indonesia", layout="wide")
    st.title("Gempa Bumi Indonesia")

    path = database_path()
    try:
        df = load_events(path)
    except FileNotFoundError:
        st.error(
            f"Database {path} belum ada. Jalankan ingestion lalu "
            "`dbt build --project-dir dbt --profiles-dir dbt --target local` dulu."
        )
        st.stop()

    if df.empty:
        st.info("Belum ada data gempa.")
    else:
        last = df["event_time_wib"].iloc[0].strftime("%d-%m-%Y %H:%M WIB")
        st.caption(f"{len(df)} gempa tercatat · terbaru {last}")
        render_map(df)
        st.subheader(f"{LATEST_LIMIT} gempa terakhir")
        render_latest_table(df)

    st.divider()
    st.caption(
        "Sumber data: [BMKG](https://www.bmkg.go.id/) (Badan Meteorologi, Klimatologi, "
        "dan Geofisika)."
    )

main()
