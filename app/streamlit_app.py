"""Dashboard gempa Indonesia dari silver_earthquakes.

Fase 1: peta + tabel gempa terakhir. Fase 3: filter magnitudo/tanggal, ringkasan,
tren harian, top wilayah, sebaran magnitudo, dan detail event (termasuk shakemap).

Sumber data mengikuti DBT_TARGET:
- local: file DuckDB hasil dbt di {LOCAL_DATA_DIR}/earthquakes.duckdb
- prod:  MotherDuck md:{MOTHERDUCK_DATABASE} (token dari env MOTHERDUCK_TOKEN)

Agregat dihitung di sini dari silver yang sudah difilter, bukan dibaca dari tabel
gold, karena gold tidak bisa mengikuti filter dan tanggal harus dalam WIB
(gold_daily_counts per tanggal UTC). Datanya kecil, jadi aman dihitung di pandas.

Jalankan: uv run streamlit run app/streamlit_app.py
"""

import os
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import pydeck as pdk
import streamlit as st

LATEST_LIMIT = 20
TOP_REGIONS = 10
SHAKEMAP_BASE_URL = "https://cdn.bmkg.go.id/"

# Waktu disimpan UTC; konversi ke WIB (UTC+7, tanpa DST) hanya di layer tampilan ini
EVENTS_SQL = """
select
    event_id,
    event_time_utc,
    latitude,
    longitude,
    magnitude,
    depth_km,
    coalesce(region_place, region) as region,
    region as region_full,
    region_key,
    felt_description,
    felt_mmi_max,
    potential,
    shakemap
from silver_earthquakes
order by event_time_utc desc
"""

# Sama dengan rentang di gold_by_magnitude_band: (label, min inklusif, max eksklusif)
MAGNITUDE_BANDS = [
    ("< 3.0", None, 3.0),
    ("3.0 - 3.9", 3.0, 4.0),
    ("4.0 - 4.9", 4.0, 5.0),
    ("5.0 - 5.9", 5.0, 6.0),
    ("6.0 - 6.9", 6.0, 7.0),
    (">= 7.0", 7.0, None),
]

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

def filter_events(df: pd.DataFrame, magnitude_range: tuple[float, float],
                  date_range: tuple[date, date]) -> pd.DataFrame:
    """Filter magnitudo (inklusif) dan tanggal WIB (inklusif)."""
    wib_date = df["event_time_wib"].dt.date
    mask = (
        df["magnitude"].between(*magnitude_range)
        & (wib_date >= date_range[0])
        & (wib_date <= date_range[1])
    )
    return df[mask]

def daily_counts(df: pd.DataFrame, date_range: tuple[date, date]) -> pd.DataFrame:
    """Jumlah gempa per tanggal WIB; hari tanpa gempa tetap muncul dengan nilai 0."""
    days = pd.date_range(date_range[0], date_range[1], freq="D").date
    counts = df["event_time_wib"].dt.date.value_counts()
    return pd.DataFrame(
        {"Tanggal": pd.to_datetime(days), "Jumlah": [int(counts.get(d, 0)) for d in days]}
    )

def top_regions(df: pd.DataFrame, limit: int = TOP_REGIONS) -> pd.DataFrame:
    """Wilayah dengan gempa terbanyak, dikelompokkan dengan region_key dari silver."""
    if df.empty:
        return pd.DataFrame({"Wilayah": [], "Jumlah": []})
    data = df.assign(
        key=df["region_key"].fillna("UNKNOWN"),
        # label: utamakan nama berformat kalimat ("Seram Bagian Timur") dibanding m5
        has_lower=df["region"].fillna("").str.contains("[a-z]"),
    ).sort_values(["has_lower", "event_time_utc"], ascending=False)
    grouped = data.groupby("key", sort=False).agg(
        Wilayah=("region", "first"), Jumlah=("event_id", "count")
    )
    grouped["Wilayah"] = grouped["Wilayah"].fillna("Tidak diketahui")
    return grouped.sort_values("Jumlah", ascending=False).head(limit).reset_index(drop=True)

def magnitude_distribution(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for label, low, high in MAGNITUDE_BANDS:
        mask = pd.Series(True, index=df.index)
        if low is not None:
            mask &= df["magnitude"] >= low
        if high is not None:
            mask &= df["magnitude"] < high
        rows.append({"Magnitudo": label, "Jumlah": int(mask.sum())})
    return pd.DataFrame(rows)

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

def render_filters(df: pd.DataFrame) -> tuple[tuple[float, float], tuple[date, date]]:
    st.sidebar.header("Filter")
    max_mag = max(10.0, float(df["magnitude"].max()))
    magnitude_range = st.sidebar.slider(
        "Magnitudo", min_value=0.0, max_value=max_mag, value=(0.0, max_mag), step=0.1
    )
    first_day = df["event_time_wib"].min().date()
    last_day = df["event_time_wib"].max().date()
    picked = st.sidebar.date_input(
        "Tanggal (WIB)", value=(first_day, last_day), min_value=first_day,
        max_value=last_day, format="DD/MM/YYYY",
    )
    # saat user baru memilih tanggal awal, date_input mengembalikan 1 tanggal saja
    if isinstance(picked, (list, tuple)):
        date_range = (picked[0], picked[-1]) if picked else (first_day, last_day)
    else:
        date_range = (picked, picked)
    return magnitude_range, date_range

def render_summary(df: pd.DataFrame) -> None:
    cols = st.columns(4)
    cols[0].metric("Jumlah gempa", len(df))
    cols[1].metric("M ≥ 5", int((df["magnitude"] >= 5).sum()))
    cols[2].metric("Magnitudo maks", f"{df['magnitude'].max():.1f}")
    cols[3].metric("Dirasakan", int(df["felt_description"].notna().sum()))

def render_charts(df: pd.DataFrame, date_range: tuple[date, date]) -> None:
    trend, regions, bands = st.tabs(["Tren harian", "Top wilayah", "Sebaran magnitudo"])
    with trend:
        st.bar_chart(daily_counts(df, date_range), x="Tanggal", y="Jumlah")
    with regions:
        st.bar_chart(top_regions(df), x="Wilayah", y="Jumlah", horizontal=True, sort="-Jumlah")
    with bands:
        st.bar_chart(magnitude_distribution(df), x="Magnitudo", y="Jumlah", sort=False)

def text(value: object) -> str:
    """Nilai teks untuk tampilan; null/NaN jadi "-"."""
    return "-" if pd.isna(value) or value == "" else str(value)

def event_label(row: pd.Series) -> str:
    time_wib = row["event_time_wib"].strftime("%d-%m-%Y %H:%M WIB")
    return f"{time_wib} · M {row['magnitude']:.1f} · {text(row['region'])}"

def render_event_detail(df: pd.DataFrame) -> None:
    st.subheader("Detail gempa")
    labels = {row["event_id"]: event_label(row) for _, row in df.iterrows()}
    event_id = st.selectbox("Pilih gempa", list(labels), format_func=labels.get)
    event = df[df["event_id"] == event_id].iloc[0]

    info, image = st.columns([3, 2])
    with info:
        depth = "-" if pd.isna(event["depth_km"]) else f"{event['depth_km']:.0f} km"
        mmi = "-" if pd.isna(event["felt_mmi_max"]) else str(int(event["felt_mmi_max"]))
        st.markdown(
            f"**Waktu:** {event['event_time_wib'].strftime('%d-%m-%Y %H:%M:%S WIB')}  \n"
            f"**Magnitudo:** {event['magnitude']:.1f}  \n"
            f"**Kedalaman:** {depth}  \n"
            f"**Koordinat:** {event['latitude']:.2f}, {event['longitude']:.2f}  \n"
            f"**Wilayah:** {text(event['region_full'])}  \n"
            f"**Potensi:** {text(event['potential'])}  \n"
            f"**Dirasakan:** {text(event['felt_description'])}  \n"
            f"**MMI maks:** {mmi}"
        )
    with image:
        if not pd.isna(event["shakemap"]):
            url = SHAKEMAP_BASE_URL + event["shakemap"]
            # gambar dimuat langsung oleh browser dari CDN BMKG
            st.image(url, caption="Shakemap (BMKG)")
            st.markdown(f"[Buka shakemap]({url})")
        else:
            st.caption("Shakemap hanya tersedia untuk gempa yang muncul di feed gempa terbaru.")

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
        magnitude_range, date_range = render_filters(df)
        filtered = filter_events(df, magnitude_range, date_range)
        last = df["event_time_wib"].iloc[0].strftime("%d-%m-%Y %H:%M WIB")
        st.caption(f"{len(df)} gempa tercatat · terbaru {last}")
        if filtered.empty:
            st.info("Tidak ada gempa yang cocok dengan filter.")
        else:
            render_summary(filtered)
            render_map(filtered)
            render_charts(filtered, date_range)
            render_event_detail(filtered)
            st.subheader(f"{LATEST_LIMIT} gempa terakhir")
            render_latest_table(filtered)

    st.divider()
    st.caption(
        "Sumber data: [BMKG](https://www.bmkg.go.id/) (Badan Meteorologi, Klimatologi, "
        "dan Geofisika)."
    )

main()
