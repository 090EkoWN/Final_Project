-- =====================================================================
-- Final Project IPSD - Time-Windowed Cloud Data Platform
-- Skema Supabase PostgreSQL. Aman dijalankan berulang (IF NOT EXISTS).
-- Jalankan di Supabase: SQL Editor -> New query -> Run.
--
-- Desain ringkasan (penting untuk idempotensi):
--   Semua tabel summary_* berbutir HARI UTC (event_date_utc ada di primary key).
--   Setiap run menghitung agregat untuk hari-hari di dalam window, lalu
--   meng-UPSERT per hari. Re-run pada window yang sama atau tumpang tindih
--   menimpa angka hari itu dengan nilai yang sama, tidak menggandakannya.
--   Window harus berisi hari UTC penuh (dijaga oleh is_day_aligned di notebook).
-- =====================================================================

-- 1) Fact table: satu baris per event gempa yang lolos quality gate ----
CREATE TABLE IF NOT EXISTS public.earthquakes_clean (
    id                 TEXT PRIMARY KEY,
    event_time         TIMESTAMPTZ      NOT NULL,
    event_date_utc     DATE             NOT NULL,
    event_hour_utc     SMALLINT         NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    day_of_week        SMALLINT         NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),  -- 1=Senin ... 7=Minggu (ISO)
    day_name           TEXT             NOT NULL,
    magnitude          DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    magnitude_category TEXT             NOT NULL CHECK (magnitude_category IN ('Minor','Light','Moderate','Strong')),
    depth_km           DOUBLE PRECISION NOT NULL CHECK (depth_km >= 0),
    depth_category     TEXT             NOT NULL CHECK (depth_category IN ('Shallow','Intermediate','Deep')),
    latitude           DOUBLE PRECISION NOT NULL CHECK (latitude  BETWEEN -90  AND 90),
    longitude          DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    place              TEXT,
    country_region     TEXT             NOT NULL DEFAULT 'Unknown',
    geo_source         TEXT,            -- asal label wilayah: 'place_text' atau 'bounding_box'
    magnitude_type     TEXT,
    alert              TEXT,            -- green/yellow/orange/red atau NULL
    tsunami            INTEGER          CHECK (tsunami IN (0, 1)),
    significance       INTEGER,
    event_type         TEXT,
    status             TEXT,
    net                TEXT,
    felt               INTEGER,
    cdi                DOUBLE PRECISION,
    mmi                DOUBLE PRECISION,
    nst                INTEGER,
    gap                DOUBLE PRECISION,
    rms                DOUBLE PRECISION,
    source_updated_at  TIMESTAMPTZ,     -- waktu pembaruan terakhir di sisi USGS
    run_id             TEXT,            -- run terakhir yang menulis baris ini
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_eq_event_time ON public.earthquakes_clean (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_eq_date       ON public.earthquakes_clean (event_date_utc);
CREATE INDEX IF NOT EXISTS idx_eq_country    ON public.earthquakes_clean (country_region);
CREATE INDEX IF NOT EXISTS idx_eq_mag_cat    ON public.earthquakes_clean (magnitude_category);
CREATE INDEX IF NOT EXISTS idx_eq_depth_cat  ON public.earthquakes_clean (depth_category);
CREATE INDEX IF NOT EXISTS idx_eq_tsunami    ON public.earthquakes_clean (event_date_utc) WHERE tsunami = 1;

-- 2) Audit per run ---------------------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_run_audit (
    run_id                 TEXT PRIMARY KEY,
    window_start_utc       TIMESTAMPTZ      NOT NULL,
    window_end_utc         TIMESTAMPTZ      NOT NULL,   -- batas akhir eksklusif (end + 1 detik)
    raw_count              INTEGER,
    clean_count            INTEGER,
    rejected_count         INTEGER,
    upserted_count         INTEGER,
    execution_duration_sec DOUBLE PRECISION,
    status                 TEXT             NOT NULL CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    error_message          TEXT,
    notes                  JSONB,                       -- chunk harian, duplikat dibuang, dsb.
    started_at             TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    finished_at            TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_audit_started ON public.pipeline_run_audit (started_at DESC);

-- 3) Karantina: record yang ditolak beserta alasan spesifik ----------
CREATE TABLE IF NOT EXISTS public.earthquakes_rejected (
    reject_id     BIGSERIAL PRIMARY KEY,
    run_id        TEXT        NOT NULL REFERENCES public.pipeline_run_audit (run_id) ON DELETE CASCADE,
    event_id      TEXT,                                 -- bisa NULL (alasan: id kosong)
    reject_reason TEXT        NOT NULL,                 -- null_id | null_magnitude | negative_magnitude | ...
    raw_record    JSONB,
    rejected_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_rej_run    ON public.earthquakes_rejected (run_id);
CREATE INDEX IF NOT EXISTS idx_rej_reason ON public.earthquakes_rejected (reject_reason);

-- 4) Tabel ringkasan multidimensi (butir: hari UTC) ------------------
CREATE TABLE IF NOT EXISTS public.summary_daily (
    event_date_utc       DATE PRIMARY KEY,
    total_events         BIGINT NOT NULL,
    average_magnitude    DOUBLE PRECISION,
    maximum_magnitude    DOUBLE PRECISION,
    average_depth_km     DOUBLE PRECISION,
    tsunami_events       BIGINT,
    average_significance DOUBLE PRECISION,
    generated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.summary_hourly (
    event_date_utc       DATE     NOT NULL,
    event_hour_utc       SMALLINT NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    total_events         BIGINT   NOT NULL,
    average_magnitude    DOUBLE PRECISION,
    maximum_magnitude    DOUBLE PRECISION,
    generated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date_utc, event_hour_utc)
);

CREATE TABLE IF NOT EXISTS public.summary_by_magnitude (
    event_date_utc       DATE NOT NULL,
    magnitude_category   TEXT NOT NULL,
    total_events         BIGINT NOT NULL,
    average_magnitude    DOUBLE PRECISION,
    maximum_magnitude    DOUBLE PRECISION,
    average_depth_km     DOUBLE PRECISION,
    tsunami_events       BIGINT,
    average_significance DOUBLE PRECISION,
    generated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date_utc, magnitude_category)
);

CREATE TABLE IF NOT EXISTS public.summary_by_depth (
    event_date_utc       DATE NOT NULL,
    depth_category       TEXT NOT NULL,
    total_events         BIGINT NOT NULL,
    average_magnitude    DOUBLE PRECISION,
    maximum_magnitude    DOUBLE PRECISION,
    average_depth_km     DOUBLE PRECISION,
    tsunami_events       BIGINT,
    average_significance DOUBLE PRECISION,
    generated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date_utc, depth_category)
);

-- Butir terhalus (tanggal x wilayah x kedalaman) untuk analisis lintas dimensi:
-- hubungan geografi, kedalaman, tsunami, dan significance.
CREATE TABLE IF NOT EXISTS public.summary_by_country (
    event_date_utc       DATE NOT NULL,
    country_region       TEXT NOT NULL,
    depth_category       TEXT NOT NULL,
    total_events         BIGINT NOT NULL,
    average_magnitude    DOUBLE PRECISION,
    maximum_magnitude    DOUBLE PRECISION,
    tsunami_events       BIGINT,
    average_significance DOUBLE PRECISION,
    generated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date_utc, country_region, depth_category)
);
CREATE INDEX IF NOT EXISTS idx_sum_country ON public.summary_by_country (country_region);

-- 5) Keamanan ---------------------------------------------------------
-- Tabel di schema public Supabase otomatis terbuka lewat REST API dengan anon key.
-- RLS dinyalakan tanpa policy: anon/authenticated ditolak. Pipeline dan dashboard
-- tetap bisa membaca/menulis karena memakai koneksi Postgres langsung (Session
-- Pooler) dengan role postgres yang melewati RLS.
ALTER TABLE public.earthquakes_clean    ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.earthquakes_rejected ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.pipeline_run_audit   ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.summary_daily        ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.summary_hourly       ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.summary_by_magnitude ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.summary_by_depth     ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.summary_by_country   ENABLE ROW LEVEL SECURITY;
