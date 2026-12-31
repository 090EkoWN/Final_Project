"""Role 3 - Dashboard gempa (Streamlit) yang membaca Supabase PostgreSQL."""
import os
from datetime import timedelta

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

MAG = ["Minor", "Light", "Moderate", "Strong"]
DEPTH = ["Shallow", "Intermediate", "Deep"]
MAG_COLOR = dict(zip(MAG, ["#9ecae1", "#6baed6", "#3182bd", "#08519c"]))
DEPTH_COLOR = dict(zip(DEPTH, ["#2a78d6", "#eb8a2f", "#1baf9a"]))
MAP_LIMIT, TABLE_LIMIT = 3000, 1000

st.set_page_config(page_title="Dashboard Gempa Bumi", page_icon="🌏", layout="wide")


def _cfg(key, default=None):
    """st.secrets['supabase'] lebih dulu, lalu variabel lingkungan."""
    try:
        return st.secrets["supabase"][key]
    except Exception:
        return os.environ.get(f"SUPABASE_{key.upper()}", default)


@st.cache_resource
def connect():
    conn = psycopg2.connect(
        host=_cfg("host"), port=int(_cfg("port", 5432)), dbname=_cfg("db", "postgres"),
        user=_cfg("user"), password=_cfg("password"),
        sslmode=_cfg("sslmode", "require"), connect_timeout=15)
    conn.set_session(readonly=True, autocommit=True)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    return conn


@st.cache_data(ttl=300, show_spinner="Mengambil data...")
def query(sql, params=()):
    for attempt in (1, 2):
        try:
            with connect().cursor() as cur:
                cur.execute(sql, params or None)
                return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            connect.clear()  # koneksi putus: buat ulang sekali
            if attempt == 2:
                raise


def build_where(start, end, regions, mags, depths, mag_range, tsunami_only):
    """Nilai filter selalu dikirim sebagai parameter, tidak disambung ke SQL."""
    clauses = ["event_date_utc BETWEEN %s AND %s", "magnitude BETWEEN %s AND %s"]
    params = [start, end, *mag_range]
    for column, values in (("country_region", regions), ("magnitude_category", mags), ("depth_category", depths)):
        if values:
            clauses.append(f"{column} = ANY(%s)")
            params.append(list(values))
    if tsunami_only:
        clauses.append("tsunami = 1")
    return " WHERE " + " AND ".join(clauses), tuple(params)


def bar(df, x, y, title, **kw):
    fig = px.bar(df, x=x, y=y, title=title, **kw)
    fig.update_layout(showlegend=False, xaxis_title=None, yaxis_title=None)
    st.plotly_chart(fig)


st.title("Dashboard Gempa Bumi")
st.caption("Sumber: USGS, diproses dengan Spark, disimpan di Supabase. Semua waktu dalam UTC.")

try:
    info = query("""SELECT MIN(event_date_utc) AS first, MAX(event_date_utc) AS last, COUNT(*) AS total,
                    MIN(magnitude) AS low, MAX(magnitude) AS high FROM earthquakes_clean""").iloc[0]
except Exception as exc:
    st.error("Tidak bisa terhubung ke database. Periksa isi Secrets.")
    st.caption(type(exc).__name__)
    st.stop()
if not info["total"]:
    st.warning("Database belum berisi data. Jalankan pipeline lebih dulu.")
    st.stop()

with st.sidebar:
    st.header("Filter")
    if st.button("Muat ulang data"):
        st.cache_data.clear()
    picked = st.date_input("Rentang tanggal (UTC)", (info["first"], info["last"]),
                           min_value=info["first"], max_value=info["last"])
    start, end = (picked[0], picked[-1]) if picked else (info["first"], info["last"])
    regions = st.multiselect("Wilayah", query(
        "SELECT DISTINCT country_region FROM earthquakes_clean ORDER BY 1")["country_region"])
    mags = st.multiselect("Kategori magnitudo", MAG)
    depths = st.multiselect("Kategori kedalaman", DEPTH)
    low, high = float(info["low"]), float(info["high"])
    mag_range = st.slider("Magnitudo", low, max(high, low + 0.1), (low, max(high, low + 0.1)))
    tsunami_only = st.checkbox("Hanya event berpenanda tsunami")

where, params = build_where(start, end, regions, mags, depths, mag_range, tsunami_only)

kpi = query("""SELECT COUNT(*) AS n, AVG(magnitude) AS avg_mag, MAX(magnitude) AS max_mag,
               AVG(depth_km) AS avg_depth, COUNT(*) FILTER (WHERE tsunami = 1) AS tsunami
               FROM earthquakes_clean""" + where, params).iloc[0]
if not kpi["n"]:
    st.warning("Tidak ada gempa yang cocok. Longgarkan filter di panel kiri.")
    st.stop()

cols = st.columns(5)
for col, (label, value) in zip(cols, [
        ("Jumlah gempa", f"{int(kpi['n']):,}"), ("Rata-rata magnitudo", f"{kpi['avg_mag']:.2f}"),
        ("Magnitudo terbesar", f"{kpi['max_mag']:.1f}"), ("Rata-rata kedalaman", f"{kpi['avg_depth']:.0f} km"),
        ("Penanda tsunami", f"{int(kpi['tsunami']):,}")]):
    col.metric(label, value)
st.caption(f"Menampilkan {int(kpi['n']):,} dari {int(info['total']):,} gempa di database.")

summary, map_tab, cross, data_tab, audit = st.tabs(
    ["Ringkasan", "Peta episentrum", "Lintas dimensi", "Data", "Riwayat pipeline"])

with summary:
    daily = query("SELECT event_date_utc AS tanggal, COUNT(*) AS jumlah FROM earthquakes_clean"
                  + where + " GROUP BY 1 ORDER BY 1", params)
    bar(daily, "tanggal", "jumlah", "Gempa per hari")
    left, right = st.columns(2)
    with left:
        df = query("SELECT magnitude_category AS kategori, COUNT(*) AS jumlah FROM earthquakes_clean"
                   + where + " GROUP BY 1", params)
        bar(df, "kategori", "jumlah", "Kategori magnitudo", color="kategori",
            color_discrete_map=MAG_COLOR, category_orders={"kategori": MAG})
        df = query("SELECT event_hour_utc AS jam, COUNT(*) AS jumlah FROM earthquakes_clean"
                   + where + " GROUP BY 1 ORDER BY 1", params)
        bar(df, "jam", "jumlah", "Gempa per jam (UTC)")
    with right:
        df = query("SELECT FLOOR(magnitude * 2) / 2 AS magnitudo, COUNT(*) AS jumlah FROM earthquakes_clean"
                   + where + " GROUP BY 1 ORDER BY 1", params)
        bar(df, "magnitudo", "jumlah", "Sebaran magnitudo (bin 0,5)")
        df = query("SELECT country_region AS wilayah, COUNT(*) AS jumlah FROM earthquakes_clean"
                   + where + " GROUP BY 1 ORDER BY 2 DESC LIMIT 15", params)
        bar(df.iloc[::-1], "jumlah", "wilayah", "15 wilayah teratas", orientation="h")

with map_tab:
    points = query("SELECT latitude, longitude, magnitude, depth_km, depth_category, place, event_time "
                   "FROM earthquakes_clean" + where + f" ORDER BY magnitude DESC LIMIT {MAP_LIMIT}", params)
    points["ukuran"] = points["magnitude"].clip(lower=0.5) ** 2
    fig = px.scatter_map(points, lat="latitude", lon="longitude", color="depth_category", size="ukuran",
                         size_max=18, zoom=1, height=600, map_style="open-street-map",
                         color_discrete_map=DEPTH_COLOR, category_orders={"depth_category": DEPTH},
                         hover_name="place", hover_data={"magnitude": True, "depth_km": True,
                         "event_time": True, "ukuran": False, "latitude": False, "longitude": False},
                         labels={"depth_category": "Kedalaman"})
    st.plotly_chart(fig)
    st.caption(f"Peta menampilkan paling banyak {MAP_LIMIT:,} gempa dengan magnitudo terbesar.")

with cross:
    df = query("""SELECT depth_category AS kedalaman, COUNT(*) AS jumlah, AVG(significance) AS significance,
                  100.0 * COUNT(*) FILTER (WHERE tsunami = 1) / COUNT(*) AS persen_tsunami
                  FROM earthquakes_clean""" + where + " GROUP BY 1", params)
    df["persen_tsunami"] = df["persen_tsunami"].astype(float)
    df["significance"] = df["significance"].astype(float)
    for col, (metric, title) in zip(st.columns(2), [("significance", "Rata-rata significance"),
                                                    ("persen_tsunami", "Event berpenanda tsunami (%)")]):
        with col:
            bar(df, "kedalaman", metric, title, color="kedalaman",
                color_discrete_map=DEPTH_COLOR, category_orders={"kedalaman": DEPTH})
    st.dataframe(df, hide_index=True)

with data_tab:
    table = query("SELECT event_time, place, country_region, magnitude, magnitude_category, depth_km, "
                  "depth_category, tsunami, significance, alert FROM earthquakes_clean"
                  + where + f" ORDER BY event_time DESC LIMIT {TABLE_LIMIT}", params)
    st.dataframe(table, hide_index=True)
    st.caption(f"Paling banyak {TABLE_LIMIT:,} baris terbaru.")

with audit:
    st.caption("Riwayat ini mencakup semua run dan tidak mengikuti filter.")
    st.dataframe(query("""SELECT run_id, status, window_start_utc, window_end_utc, raw_count, clean_count,
        rejected_count, upserted_count, execution_duration_sec, started_at, error_message
        FROM pipeline_run_audit ORDER BY started_at DESC LIMIT 50"""), hide_index=True)
    st.subheader("Record dikarantina per alasan")
    st.dataframe(query("""SELECT reject_reason, COUNT(*) AS jumlah, COUNT(DISTINCT run_id) AS jumlah_run
        FROM earthquakes_rejected GROUP BY 1 ORDER BY 2 DESC"""), hide_index=True)
