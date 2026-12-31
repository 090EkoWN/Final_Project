"""Role 2 - Spark & Warehouse Engineer (Eka Angga Widya Kurniawan, L200240085).

Bagian PySpark: quality gate (karantina), feature engineering multidimensi,
dan agregasi ringkasan. Input: raw_df (schema RAW_SCHEMA dari Role 1).
"""
from pyspark.sql import Window, functions as F

US_STATE_NAMES = [
    "Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut", "Delaware",
    "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa", "Kansas", "Kentucky",
    "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan", "Minnesota", "Mississippi",
    "Missouri", "Montana", "Nebraska", "Nevada", "New Hampshire", "New Jersey", "New Mexico",
    "New York", "North Carolina", "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania",
    "Rhode Island", "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont",
    "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming", "District of Columbia",
]
US_STATE_CODES = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY "
    "NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC"
).split()
US_ALIASES = US_STATE_NAMES + US_STATE_CODES


def quality_rules(start_utc, end_excl_utc):
    """Daftar (nama_aturan, kondisi) berurutan. Urutan = prioritas alasan utama penolakan."""
    s = lambda c: F.coalesce(c, F.lit(False))          # kondisi NULL dianggap tidak melanggar
    blank_id = F.col("id").isNull() | (F.trim(F.col("id")) == "")
    t, lat, lon = F.col("event_time"), F.col("latitude"), F.col("longitude")
    return [
        ("null_id",            blank_id),
        ("duplicate_id",       (~blank_id) & (F.col("_rn") > 1)),
        ("null_event_time",    t.isNull()),
        ("outside_window",     s((t < F.lit(start_utc)) | (t >= F.lit(end_excl_utc)))),
        ("null_magnitude",     F.col("magnitude").isNull()),
        ("negative_magnitude", s(F.col("magnitude") < 0)),
        ("null_depth",         F.col("depth_km").isNull()),
        ("negative_depth",     s(F.col("depth_km") < 0)),
        ("null_coordinate",    lat.isNull() | lon.isNull()),
        ("invalid_latitude",   s((lat < -90) | (lat > 90))),
        ("invalid_longitude",  s((lon < -180) | (lon > 180))),
    ]


def quality_gate(raw_df, start_utc, end_excl_utc):
    """Pisahkan record valid dan karantina.

    Setiap aturan dievaluasi mandiri, jadi satu record bisa melanggar beberapa aturan.
    Kolom reject_reason berisi alasan utama (aturan pertama yang dilanggar menurut
    urutan prioritas), dan semua alasan disimpan di reject_reasons.
    Mengembalikan (clean_df, rejected_df, rule_counts: dict aturan -> jumlah pelanggar).
    """
    raw_cols = raw_df.columns
    w = Window.partitionBy("id").orderBy(F.col("updated_time").desc_nulls_last(),
                                         F.col("event_time").desc_nulls_last(), F.col("_seq"))
    df = (raw_df.withColumn("_seq", F.monotonically_increasing_id())
                .withColumn("_rn", F.row_number().over(w)))
    rules = quality_rules(start_utc, end_excl_utc)
    for name, cond in rules:
        df = df.withColumn(f"_f_{name}", cond)
    df = df.withColumn("reject_reasons", F.array_compact(F.array(*[F.when(F.col(f"_f_{n}"), F.lit(n)) for n, _ in rules])))
    df = df.withColumn("reject_reason", F.when(F.size("reject_reasons") > 0, F.element_at("reject_reasons", 1))).cache()

    counts_row = df.agg(*[F.sum(F.col(f"_f_{n}").cast("int")).alias(n) for n, _ in rules]).first()
    rule_counts = {n: int(counts_row[n] or 0) for n, _ in rules}

    clean_df = df.filter(F.size("reject_reasons") == 0).select(*raw_cols)
    payload = F.to_json(F.struct(*[F.col(c) for c in raw_cols], F.col("reject_reasons").alias("all_reasons")))
    rejected_df = (df.filter(F.size("reject_reasons") > 0)
                     .select(F.col("id").alias("event_id"), "reject_reason", payload.alias("raw_record")))
    return clean_df, rejected_df, rule_counts


def null_rates(raw_df):
    """Persentase NULL tiap atribut mentah, diurutkan dari tertinggi (bahan analisis dimensi 2)."""
    total = raw_df.count()
    row = raw_df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw_df.columns]).first()
    rows = [(c, int(row[c] or 0), round(100.0 * (row[c] or 0) / total, 2) if total else 0.0) for c in raw_df.columns]
    return sorted(rows, key=lambda r: -r[2])


# ---------------------------------------------------------------- fitur
def _region_expr():
    """Label negara/wilayah dari teks `place` USGS, cadangan: bounding box koordinat.

    Format umum: "12 km SW of Ridgecrest, CA" -> segmen setelah koma terakhir.
    Singkatan/nama negara bagian AS dipetakan ke "United States".
    Tanpa koma: nama wilayah ("Fiji region", "Mid-Atlantic Ridge") dipakai apa adanya,
    kecuali bentuk "N km DIR of Kota" (kota bukan wilayah) yang memakai bounding box.
    """
    place = F.col("place")
    after_comma = F.trim(F.regexp_extract(place, r",\s*([^,]+)$", 1))
    has_distance = place.rlike(r"^\d+(\.\d+)?\s*km\s+[NSEW]{1,3}\s+of\s+")
    seg = (F.when(after_comma != "", after_comma)
            .when(place.isNotNull() & (~has_distance) & (F.trim(place) != ""), F.trim(place)))
    seg = F.regexp_replace(seg, r"(?i)^(off|near)\s+(the\s+)?([a-z]+\s+)?coast\s+of\s+", "")   # "off the coast of Oregon" -> "Oregon"
    seg = F.when(F.length(seg) >= 2, seg)
    canon = F.when(seg.isin(*US_ALIASES), F.lit("United States")).otherwise(seg)
    bbox = (F.when(F.col("latitude") >= 66, "Arctic Ocean")
             .when(F.col("latitude") <= -60, "Southern Ocean")
             .when(F.col("longitude").between(-70, 20), "Atlantic Ocean")
             .when(F.col("longitude").between(20, 120), "Indian Ocean")
             .otherwise("Pacific Ocean"))
    return F.coalesce(canon, bbox), F.when(canon.isNotNull(), F.lit("place_text")).otherwise(F.lit("bounding_box"))


def enrich(clean_df):
    """Tambahkan dimensi analitik: temporal, tier magnitudo/kedalaman, wilayah."""
    mag, depth, t = F.col("magnitude"), F.col("depth_km"), F.col("event_time")
    region, source = _region_expr()
    return (clean_df
        .withColumn("event_date_utc", F.to_date(t))                       # session timezone = UTC
        .withColumn("event_hour_utc", F.hour(t).cast("short"))
        .withColumn("day_of_week", (((F.dayofweek(t) + 5) % 7) + 1).cast("short"))   # ISO: 1=Senin ... 7=Minggu
        .withColumn("day_name", F.date_format(t, "EEEE"))
        .withColumn("magnitude_category", F.when(mag < 3, "Minor").when(mag < 4, "Light").when(mag < 5, "Moderate").otherwise("Strong"))
        .withColumn("depth_category", F.when(depth < 70, "Shallow").when(depth <= 300, "Intermediate").otherwise("Deep"))
        .withColumn("country_region", region)
        .withColumn("geo_source", source))


# ------------------------------------------------------------- agregasi
def build_summaries(enriched):
    """Lima tabel ringkasan, semua berbutir hari UTC (lihat sql/schema.sql)."""
    measures = {
        "total_events":         F.count(F.lit(1)),
        "average_magnitude":    F.round(F.avg("magnitude"), 4),
        "maximum_magnitude":    F.max("magnitude"),
        "average_depth_km":     F.round(F.avg("depth_km"), 4),
        "tsunami_events":       F.sum(F.coalesce(F.col("tsunami"), F.lit(0))).cast("long"),
        "average_significance": F.round(F.avg("significance"), 4),
    }
    agg = lambda *names: [measures[n].alias(n) for n in (names or measures)]
    d = "event_date_utc"
    return {
        "summary_daily":        enriched.groupBy(d).agg(*agg()),
        "summary_hourly":       enriched.groupBy(d, "event_hour_utc").agg(*agg("total_events", "average_magnitude", "maximum_magnitude")),
        "summary_by_magnitude": enriched.groupBy(d, "magnitude_category").agg(*agg()),
        "summary_by_depth":     enriched.groupBy(d, "depth_category").agg(*agg()),
        "summary_by_country":   enriched.groupBy(d, "country_region", "depth_category").agg(
                                    *agg("total_events", "average_magnitude", "maximum_magnitude", "tsunami_events", "average_significance")),
    }


FACT_COLUMNS = ["id", "event_time", "event_date_utc", "event_hour_utc", "day_of_week", "day_name",
                "magnitude", "magnitude_category", "depth_km", "depth_category", "latitude", "longitude",
                "place", "country_region", "geo_source", "magnitude_type", "alert", "tsunami", "significance",
                "event_type", "status", "net", "felt", "cdi", "mmi", "nst", "gap", "rms",
                "source_updated_at", "run_id"]


def fact_for_db(enriched, run_id):
    """Susun kolom sesuai tabel earthquakes_clean. Timestamp dikirim sebagai teks ISO-8601
    berakhiran Z, supaya tidak bergantung pada zona waktu proses Python (naive datetime)."""
    iso = lambda c: F.date_format(F.col(c), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    return (enriched
        .withColumn("source_updated_at", iso("updated_time"))
        .withColumn("event_time", iso("event_time"))
        .withColumn("run_id", F.lit(run_id))
        .select(*FACT_COLUMNS))
