-- Idempotent schema: safe to run on every pipeline start.

-- Dimension: one row per SMARD series ("filter" in SMARD terms).
-- Seeded from pipeline/series.py on every run, so names/bounds stay in sync with code.
CREATE TABLE IF NOT EXISTS dim_series (
    series_id    integer PRIMARY KEY,          -- SMARD filter id, e.g. 4068 = Photovoltaik
    name_de      text    NOT NULL,
    name_en      text    NOT NULL,
    category     text    NOT NULL CHECK (category IN ('generation', 'consumption')),
    source_group text    NOT NULL,             -- renewable | conventional | storage | load
    min_mw       double precision NOT NULL,    -- plausibility bounds used by the quality checks
    max_mw       double precision NOT NULL
);

-- Fact: tidy long format, one row per (series, region, resolution, timestamp).
CREATE TABLE IF NOT EXISTS fact_electricity (
    series_id   integer     NOT NULL REFERENCES dim_series (series_id),
    region      text        NOT NULL,
    resolution  text        NOT NULL,
    ts_utc      timestamptz NOT NULL,          -- start of the interval, UTC
    value_mwh   double precision NOT NULL,     -- energy within the interval
    run_id      integer     NOT NULL,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (series_id, region, resolution, ts_utc)
);

-- Watermark: the newest timestamp successfully loaded, per series.
-- This single row per series is what makes the load incremental.
CREATE TABLE IF NOT EXISTS etl_watermark (
    series_id    integer     NOT NULL REFERENCES dim_series (series_id),
    region       text        NOT NULL,
    resolution   text        NOT NULL,
    last_ts_utc  timestamptz NOT NULL,
    last_run_id  integer     NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (series_id, region, resolution)
);

-- Run log: one row per pipeline run, for observability.
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id       serial PRIMARY KEY,
    started_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,
    status       text        NOT NULL DEFAULT 'running',   -- running | success | failed
    rows_loaded  integer,
    message      text
);

-- Reporting view for Power BI: names, local time, and average power in MW.
-- value_mwh / interval length in hours = average power over the interval.
CREATE OR REPLACE VIEW v_electricity AS
SELECT
    f.ts_utc,
    (f.ts_utc AT TIME ZONE 'Europe/Berlin')                    AS ts_local,
    (f.ts_utc AT TIME ZONE 'Europe/Berlin')::date              AS date_local,
    f.region,
    f.resolution,
    f.series_id,
    s.name_de,
    s.name_en,
    s.category,
    s.source_group,
    f.value_mwh,
    f.value_mwh / CASE f.resolution WHEN 'quarterhour' THEN 0.25 ELSE 1.0 END AS avg_mw
FROM fact_electricity f
JOIN dim_series s USING (series_id);

-- Dashboard: daily energy per generation source (German local calendar days).
CREATE OR REPLACE VIEW v_daily_generation AS
SELECT
    date_local,
    name_en      AS source,
    source_group,
    sum(value_mwh) / 1000.0 AS gwh
FROM v_electricity
WHERE category = 'generation'
GROUP BY date_local, name_en, source_group;

-- Dashboard: one row per day with the headline KPIs.
CREATE OR REPLACE VIEW v_daily_summary AS
SELECT
    date_local,
    sum(value_mwh) FILTER (WHERE category = 'generation') / 1000.0                     AS generation_gwh,
    sum(value_mwh) FILTER (WHERE source_group = 'renewable') / 1000.0                  AS renewable_gwh,
    100.0 * sum(value_mwh) FILTER (WHERE source_group = 'renewable')
          / NULLIF(sum(value_mwh) FILTER (WHERE category = 'generation'), 0)           AS renewable_share_pct,
    sum(value_mwh) FILTER (WHERE series_id = 410)  / 1000.0                            AS load_gwh,
    sum(value_mwh) FILTER (WHERE series_id = 4359) / 1000.0                            AS residual_load_gwh
FROM v_electricity
GROUP BY date_local;
