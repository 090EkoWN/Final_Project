"""Role 2 - Pemuatan idempoten ke Supabase PostgreSQL + audit run.

Koneksi memakai Supabase SESSION POOLER (IPv4): salin host dan user dari
Supabase Dashboard -> Connect -> Session pooler. Direct connection memakai IPv6
sehingga gagal dari Colab dan Streamlit Cloud yang hanya IPv4.
"""
import json
import os
import time
from itertools import islice

import psycopg2
from psycopg2.extras import Json, execute_values

BATCH_SIZE = 2000
REQUIRED_TABLES = ["earthquakes_clean", "earthquakes_rejected", "pipeline_run_audit", "summary_daily",
                   "summary_hourly", "summary_by_magnitude", "summary_by_depth", "summary_by_country"]


def get_secret(name, default=None):
    """Colab Secrets lebih dulu; jika bukan Colab, pakai environment variable."""
    try:
        from google.colab import userdata
        value = userdata.get(name)
        if value:
            return value
    except Exception:
        pass
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Secret '{name}' belum diisi. Tambahkan di Colab: ikon kunci di sidebar kiri -> Add new secret.")
    return value


def connect():
    return psycopg2.connect(
        host=get_secret("SUPABASE_HOST"), port=int(get_secret("SUPABASE_PORT", "5432")),
        dbname=get_secret("SUPABASE_DB", "postgres"), user=get_secret("SUPABASE_USER"),
        password=get_secret("SUPABASE_PASSWORD"), sslmode=get_secret("SUPABASE_SSLMODE", "require"),
        connect_timeout=15)


def query(conn, sql, params=None):
    """Jalankan SELECT, kembalikan DataFrame pandas."""
    import pandas as pd
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    conn.rollback()                       # akhiri transaksi baca agar tidak menggantung
    return pd.DataFrame(rows, columns=cols)


def check_schema(conn):
    have = set(query(conn, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")["table_name"])
    missing = [t for t in REQUIRED_TABLES if t not in have]
    if missing:
        raise RuntimeError(f"Tabel belum ada: {missing}. Jalankan sql/schema.sql di Supabase SQL Editor lebih dulu.")
    return True


def batches(df, size=BATCH_SIZE):
    """Ambil DataFrame Spark per potongan lewat toLocalIterator, bukan toPandas().
    Memori driver hanya menampung satu partisi dan satu batch, bukan seluruh hasil."""
    it = df.toLocalIterator()
    while True:
        chunk = [tuple(r) for r in islice(it, size)]
        if not chunk:
            return
        yield chunk


def start_audit(conn, run_id, start_utc, end_excl_utc):
    with conn, conn.cursor() as cur:
        cur.execute("INSERT INTO pipeline_run_audit (run_id, window_start_utc, window_end_utc, status) VALUES (%s, %s, %s, 'RUNNING')",
                    (run_id, start_utc, end_excl_utc))


def _fail_audit(conn, run_id, run_started, exc):
    try:
        conn.rollback()
        with conn, conn.cursor() as cur:
            cur.execute("UPDATE pipeline_run_audit SET status='FAILED', error_message=%s, execution_duration_sec=%s, finished_at=NOW() WHERE run_id=%s",
                        (f"{type(exc).__name__}: {exc}"[:2000], round(time.time() - run_started, 3), run_id))
    except Exception:
        pass


def load_run(conn, *, run_id, run_started, start_utc, end_excl_utc, raw_count, fact_df, fact_columns,
             rejected_df, summaries, rule_counts, ingest_stats=None):
    """Muat satu run dalam SATU transaksi: fakta (UPSERT), karantina, ringkasan, audit SUCCESS.
    Jika ada kegagalan, semuanya di-rollback dan audit dicatat FAILED."""
    try:
        with conn.cursor() as cur:
            # 1) fakta: ON CONFLICT (id) DO UPDATE -> re-run memperbarui baris, tidak menggandakan.
            #    xmax = 0 hanya untuk baris yang baru di-INSERT; selain itu berarti UPDATE.
            set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in fact_columns if c != "id")
            upsert = (f"INSERT INTO earthquakes_clean ({', '.join(fact_columns)}) VALUES %s "
                      f"ON CONFLICT (id) DO UPDATE SET {set_clause}, updated_at = NOW() RETURNING (xmax = 0)")
            inserted = updated = 0
            for chunk in batches(fact_df):
                flags = execute_values(cur, upsert, chunk, page_size=len(chunk), fetch=True)
                inserted += sum(1 for (f,) in flags if f)
                updated += sum(1 for (f,) in flags if not f)

            # 2) karantina: baris baru per run (riwayat penolakan tiap run dipertahankan)
            rejected = 0
            for chunk in batches(rejected_df):
                rows = [(run_id, eid, reason, Json(json.loads(raw)) if raw else None) for eid, reason, raw in chunk]
                execute_values(cur, "INSERT INTO earthquakes_rejected (run_id, event_id, reject_reason, raw_record) VALUES %s", rows, page_size=len(rows))
                rejected += len(rows)

            # 3) ringkasan: ganti seluruh hari dalam window (DELETE + INSERT dalam transaksi yang sama)
            summary_rows = {}
            for table, sdf in summaries.items():
                cols = sdf.columns
                cur.execute(f"DELETE FROM {table} WHERE event_date_utc >= %s AND event_date_utc < %s", (start_utc.date(), end_excl_utc.date()))
                n = 0
                for chunk in batches(sdf):
                    execute_values(cur, f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s", chunk, page_size=len(chunk))
                    n += len(chunk)
                summary_rows[table] = n

            # 4) audit SUCCESS
            clean_count = inserted + updated
            notes = {"inserted": inserted, "updated": updated, "rule_violations": rule_counts, "summary_rows": summary_rows}
            if ingest_stats:
                notes.update({"duplicates_dropped": ingest_stats.get("duplicates_dropped"), "chunks": len(ingest_stats.get("chunks", []))})
            cur.execute("""UPDATE pipeline_run_audit SET raw_count=%s, clean_count=%s, rejected_count=%s, upserted_count=%s,
                           execution_duration_sec=%s, status='SUCCESS', notes=%s, finished_at=NOW() WHERE run_id=%s""",
                        (raw_count, clean_count, rejected, clean_count, round(time.time() - run_started, 3), Json(notes), run_id))
        conn.commit()
        return {"inserted": inserted, "updated": updated, "rejected": rejected, "summary_rows": summary_rows}
    except Exception as exc:
        _fail_audit(conn, run_id, run_started, exc)
        raise
