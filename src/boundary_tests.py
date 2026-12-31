"""Role 1 - Pengujian batas window UTC (dijalankan di Colab terhadap API USGS asli)."""
from datetime import timedelta


def _ids_between(session, a, b):
    """id event pada [a, b] inklusif (detik bulat) menurut USGS."""
    return {f.get("id") for f in fetch_chunk(session, a, b)}


def run_boundary_tests(session, start_text, end_text, records, stats):
    """Kembalikan daftar hasil uji: test, expected, observed, status (PASS/FAIL/INFO)."""
    start, end_excl = effective_window(start_text, end_text)
    sec1 = timedelta(seconds=1)
    out = []

    def add(test, expected, observed, status=None):
        out.append({"test": test, "expected": expected, "observed": observed,
                    "status": status or ("PASS" if expected == observed else "FAIL")})

    fetched_total = sum(c["fetched"] for c in stats["chunks"])
    add("1. Total fetch per-chunk = endpoint /count seluruh window",
        count_window(session, start, end_excl), fetched_total)
    inside = [r for r in records if r["event_time"] is not None]
    outside = sum(1 for r in inside if not (start <= r["event_time"] < end_excl))
    add("2. Event di luar [start, end) yang terambil", 0, outside)
    add("3. Duplikat id lintas chunk (batas tengah malam)", 0, stats["duplicates_dropped"])

    timed = sorted((r for r in inside if r["id"]), key=lambda r: r["event_time"])
    if timed:
        first, last = timed[0], timed[-1]
        for label, ev in (("awal", first), ("akhir", last)):
            s = ev["event_time"].replace(microsecond=0)      # API hanya teliti sampai detik
            add(f"4. Probe {label}: event {ev['id']} ditemukan pada [s, s+1 dtk] (UTC)",
                True, ev["id"] in _ids_between(session, s, s + sec1))
            add(f"5. Probe {label}: event TIDAK ada pada [s-2 dtk, s-1 dtk] (tidak bocor)",
                False, ev["id"] in _ids_between(session, s - 2 * sec1, s - sec1))

    # perluasan window satu hari di kedua sisi
    ext_start = start - timedelta(days=1)
    ext_end = end_excl + timedelta(days=1)
    ext_records, _ = ingest_window(ext_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                  (ext_end - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                  session=session, log=lambda *_: None)
    base_ids = {r["id"] for r in records if r["id"]}
    ext_ids = {r["id"] for r in ext_records if r["id"]}
    add("6. Window diperluas +-1 hari adalah superset window awal", True, base_ids <= ext_ids)
    extra_expected = count_window(session, ext_start, start) + count_window(session, end_excl, ext_end)
    add("7. Tambahan event = jumlah event di dua hari tambahan", extra_expected, len(ext_ids - base_ids))

    # re-run: hasil boleh berubah karena USGS memperbarui/menambah event, jadi dilaporkan (INFO)
    again, _ = ingest_window(start_text, end_text, session=session, log=lambda *_: None)
    again_ids = {r["id"] for r in again if r["id"]}
    add("8. Re-run window identik: id baru / id hilang vs run pertama",
        "0 / 0", f"{len(again_ids - base_ids)} / {len(base_ids - again_ids)}",
        "PASS" if again_ids == base_ids else "INFO")

    # detik terakhir setiap hari: event 23:59:59.xxx tidak boleh hilang di antara dua chunk
    last_sec, missing = 0, 0
    for _, c_end in daily_chunks(start, end_excl):
        for f in fetch_chunk(session, c_end - sec1, c_end):
            t = flatten(f)["event_time"]
            if t is not None and t < c_end and f.get("id"):
                last_sec += 1
                missing += f["id"] not in base_ids
    add(f"9. Event di detik terakhir tiap hari (ada {last_sec}) yang hilang", 0, missing)

    # ketelitian API: apakah pecahan detik pada endtime dihormati?
    frac = next((r for r in timed if r["event_time"].microsecond), None)
    if frac:
        s = fmt_api(frac["event_time"].replace(microsecond=0))
        feats = _get(session, f"{API_BASE}/query",
                     {"format": "geojson", "starttime": s, "endtime": s + ".999"}).json()["features"]
        seen = frac["id"] in {f.get("id") for f in feats}
        add("10. Perilaku API: pecahan detik pada endtime", "-", "dihormati" if seen else "diabaikan", "INFO")
    return out
