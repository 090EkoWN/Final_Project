"""Role 1 - Ingestion & Time-Window Engineer (Eko Wahyu Nugroho, L200240090).

Isi file ini disalin apa adanya ke sel notebook Colab. Dipisah menjadi file
agar logika batas window UTC bisa diuji tanpa jaringan.

Aturan window (keputusan desain):
  * Input pengguna: WINDOW_START_UTC dan WINDOW_END_UTC, ISO-8601 dengan 'Z'.
  * End dianggap INKLUSIF pada presisi detik: 23:59:59Z berarti semua event
    sampai 23:59:59.999. Secara internal window dipakai setengah-terbuka
    [start, end_excl) dengan end_excl = end + 1 detik.
  * Dipecah menjadi chunk harian setengah-terbuka. API USGS mengabaikan pecahan
    detik pada parameter waktu (terbukti lewat uji probe), jadi endtime dikirim
    sebagai detik bulat end_excl, bukan 23:59:59.999 yang dibaca 23:59:59.
  * Karena USGS inklusif, event tepat pukul 00:00:00.000 hari berikutnya ikut
    terambil. Event itu dipotong di klien dan menjadi milik chunk berikutnya.
  * Filter setengah-terbuka dan dedup berdasarkan id dilakukan lagi di klien
    sebagai pengaman terakhir.
"""
import time
from datetime import datetime, timedelta, timezone

import requests

API_BASE = "https://earthquake.usgs.gov/fdsnws/event/1"
API_MAX_LIMIT = 20000   # batas keras USGS; lebih dari ini -> HTTP 400
PAGE_SIZE = 5000        # ukuran halaman agar respons tetap ringan
MAX_RETRIES = 5
TIMEOUT_SEC = 60


def parse_utc(text: str) -> datetime:
    """Parse ISO-8601 menjadi datetime UTC yang sadar zona waktu."""
    dt = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)   # tanpa zona = UTC (sama seperti USGS)
    return dt.astimezone(timezone.utc)


def fmt_api(dt: datetime) -> str:
    """Format waktu untuk parameter USGS: UTC, detik bulat, tanpa 'Z'."""
    if dt.microsecond:
        raise ValueError("API USGS mengabaikan pecahan detik; kirim batas dalam detik bulat")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def effective_window(start_text: str, end_text: str):
    """Kembalikan (start, end_exclusive) setengah-terbuka dari input pengguna."""
    start = parse_utc(start_text)
    end_excl = parse_utc(end_text) + timedelta(seconds=1)
    if end_excl <= start:
        raise ValueError("WINDOW_END_UTC harus setelah WINDOW_START_UTC")
    return start, end_excl


def is_day_aligned(start: datetime, end_excl: datetime) -> bool:
    """True jika window berisi hari UTC penuh (00:00:00 sampai 23:59:59).

    Tabel ringkasan dibangun per hari UTC dan di-upsert per hari. Hari yang
    hanya terambil sebagian akan menimpa ringkasan hari itu dengan angka
    yang kurang, jadi notebook menolak window yang tidak rata ke hari penuh.
    """
    midnight = lambda d: d.hour == d.minute == d.second == d.microsecond == 0
    return midnight(start) and midnight(end_excl)


def daily_chunks(start: datetime, end_excl: datetime):
    """Pecah [start, end_excl) menjadi sub-window harian UTC setengah-terbuka."""
    cur = start
    while cur < end_excl:
        nxt = min((cur + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0), end_excl)
        yield cur, nxt
        cur = nxt


def _get(session, url, params):
    """GET dengan retry: backoff eksponensial untuk timeout, 429, dan 5xx."""
    last = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(url, params=params, timeout=TIMEOUT_SEC)
            if r.status_code == 429 or r.status_code >= 500:
                wait = float(r.headers.get("Retry-After", 2 ** attempt))
                last = f"HTTP {r.status_code}"
                time.sleep(min(wait, 60))
                continue
            r.raise_for_status()      # 4xx lain (mis. 400) tidak di-retry
            return r
        except (requests.Timeout, requests.ConnectionError) as exc:
            last = repr(exc)
            time.sleep(min(2 ** attempt, 60))
    raise RuntimeError(f"Gagal setelah {MAX_RETRIES} percobaan: {last}")


def count_window(session, start, end_excl):
    """Jumlah event menurut USGS untuk [start, end_excl) (endpoint /count)."""
    def count(a, b):
        p = {"starttime": fmt_api(a), "endtime": fmt_api(b)}
        return int(_get(session, f"{API_BASE}/count", p).text.strip())
    return count(start, end_excl) - count(end_excl, end_excl)   # endtime inklusif: kurangi event tepat di batas akhir


def fetch_chunk(session, start, end_excl, page_size=PAGE_SIZE):
    """Ambil semua feature pada [start, end_excl] dengan paginasi offset (kedua ujung inklusif)."""
    page_size = min(page_size, API_MAX_LIMIT)
    base = {
        "format": "geojson",
        "starttime": fmt_api(start),
        "endtime": fmt_api(end_excl),
        "orderby": "time-asc",    # urutan stabil agar offset tidak melompat
        "limit": page_size,
    }
    features, offset = [], 1       # offset USGS dimulai dari 1
    while True:
        page = _get(session, f"{API_BASE}/query", {**base, "offset": offset}).json().get("features", [])
        features.extend(page)
        if len(page) < page_size:
            break
        offset += page_size
    return features


def to_float(v):
    return float(v) if v is not None else None


def to_int(v):
    return int(v) if v is not None else None


def to_utc(ms):
    return datetime.fromtimestamp(float(ms) / 1000.0, tz=timezone.utc) if ms is not None else None


def flatten(feature: dict) -> dict:
    """Ratakan satu feature GeoJSON dan normalkan tipe Python (int vs float)."""
    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or [None, None, None]
    coords = list(coords) + [None] * (3 - len(coords))
    return {
        "id": feature.get("id"),
        "magnitude": to_float(props.get("mag")),
        "place": props.get("place"),
        "event_time": to_utc(props.get("time")),
        "longitude": to_float(coords[0]),
        "latitude": to_float(coords[1]),
        "depth_km": to_float(coords[2]),
        "magnitude_type": props.get("magType"),
        "alert": props.get("alert"),
        "tsunami": to_int(props.get("tsunami")),
        "significance": to_int(props.get("sig")),
        "event_type": props.get("type"),
        "status": props.get("status"),
        "net": props.get("net"),
        "felt": to_int(props.get("felt")),
        "cdi": to_float(props.get("cdi")),
        "mmi": to_float(props.get("mmi")),
        "nst": to_int(props.get("nst")),
        "gap": to_float(props.get("gap")),
        "rms": to_float(props.get("rms")),
        "updated_time": to_utc(props.get("updated")),
    }


def ingest_window(start_text: str, end_text: str, session=None, log=print):
    """Ambil seluruh window. Mengembalikan (records, ingest_stats)."""
    session = session or requests.Session()
    start, end_excl = effective_window(start_text, end_text)
    records, per_chunk, dup_dropped, out_of_window = {}, [], 0, 0
    for c_start, c_end in daily_chunks(start, end_excl):
        feats, spill = fetch_chunk(session, c_start, c_end), 0
        for f in feats:
            rec = flatten(f)
            t = rec["event_time"]
            if t is not None and t >= c_end:
                spill += 1                  # tepat 00:00:00.000 berikutnya: milik chunk sesudahnya
                continue
            if t is None or not (start <= t < end_excl):
                out_of_window += 1          # tetap disimpan agar karantina Spark yang menolaknya
            key = rec["id"] if rec["id"] else f"__no_id_{len(records)}"   # ID kosong tetap diteruskan ke karantina
            if key in records:
                dup_dropped += 1
                continue
            records[key] = rec
        per_chunk.append({"chunk_start": fmt_api(c_start), "chunk_end_excl": fmt_api(c_end), "fetched": len(feats) - spill})
        log(f"  {c_start:%Y-%m-%d}: {len(feats) - spill} event")
    stats = {
        "window_start_utc": start, "window_end_utc_excl": end_excl,
        "raw_count": len(records), "duplicates_dropped": dup_dropped,
        "out_of_window_fetched": out_of_window, "chunks": per_chunk,
    }
    return list(records.values()), stats
