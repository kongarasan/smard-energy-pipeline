# SMARD Electricity Pipeline → Postgres → Power BI

An end-to-end batch pipeline for German electricity **generation and consumption** data
from [SMARD](https://www.smard.de) (Bundesnetzagentur). It pulls hourly data for 15 series
(lignite, wind, solar, gas, total grid load, residual load, …), cleans it into a tidy long
table, validates it with quality checks that fail loudly, and loads it into Postgres
**incrementally**, so each run only processes what's new.

Built deliberately without Airflow or dbt, using only `requests`, `pandas`, `psycopg2` and
`python-dotenv`, so every mechanism (retries, caching, watermarks, transactional loads,
data quality gates) is visible in plain Python and SQL.

**What this demonstrates:** incremental loads driven by per-series watermarks · all-or-nothing transactional writes so data and watermark can never disagree · four data-quality gates that reject a bad batch before it lands · star-schema reporting views · a Power BI model using ratio-of-sums measures.

![Power BI dashboard](dashboard/dashboard.jpg)

---

## Architecture

```
                         python -m pipeline run
                                   │
  ┌────────────────────────────────┼────────────────────────────────────────────┐
  │                                ▼                                            │
  │  ┌──────────────┐   1. read    ┌──────────────────────┐                     │
  │  │ etl_watermark│─────────────▶│  window per series   │  since = watermark  │
  │  └──────────────┘              │  (or BACKFILL_START) │        − lookback   │
  │         ▲                      └──────────┬───────────┘                     │
  │         │                                 ▼                                 │
  │         │   ┌───────────────────── EXTRACT (extract.py) ──────────────────┐ │
  │         │   │  index_hour.json ──▶ pick weekly chunks overlapping window  │ │
  │         │   │  GET chunk ──▶ retry w/ exponential backoff + jitter        │ │
  │         │   │        ▲  │                                                 │ │
  │         │   │        │  ▼                                                 │ │
  │         │   │   ./data/raw/DE/hour/<series>/chunk_<ts>.json  (raw cache)  │ │
  │         │   └──────────────────────────────┬──────────────────────────────┘ │
  │         │                                  ▼                                │
  │         │   ┌─────────────────── TRANSFORM (transform.py) ────────────────┐ │
  │         │   │  [[epoch_ms, value], …] ──▶ tidy long DataFrame              │ │
  │         │   │  ts_utc | series_id | region | resolution | value_mwh       │ │
  │         │   │  UTC timestamps, explicit dtypes, drop not-yet-published    │ │
  │         │   └──────────────────────────────┬──────────────────────────────┘ │
  │         │                                  ▼                                │
  │         │   ┌─────────────────── QUALITY GATE (quality.py) ───────────────┐ │
  │         │   │  not_null_keys · unique_series_ts · no_gaps · plausible_range│ │
  │         │   │  any FAIL ──▶ print table, log run as failed, exit 1        │ │
  │         │   └──────────────────────────────┬──────────────────────────────┘ │
  │         │                                  ▼                                │
  │         │   ┌──────────────── LOAD (load.py) ─ ONE TRANSACTION ───────────┐ │
  │         │   │  COPY ──▶ temp stage_electricity                             │ │
  │         │   │  INSERT … ON CONFLICT ──▶ fact_electricity                   │ │
  │         └───┼─ UPSERT GREATEST(max ts) ──▶ etl_watermark                   │ │
  │             │  COMMIT (all or nothing)                                    │ │
  │             └─────────────────────────────────────────────────────────────┘ │
  └─────────────────────────────────────────────────────────────────────────────┘
                                   │
          Postgres 16 (docker)     ▼
     ┌──────────────┐   ┌──────────────────┐   ┌──────────────┐   ┌──────────────┐
     │ dim_series   │◀──│ fact_electricity │   │ etl_watermark│   │ etl_run_log  │
     └──────────────┘   └──────────────────┘   └──────────────┘   └──────────────┘
              └──────────────┬───────┘
                             ▼
                    view v_electricity  ──▶  Power BI
           (names, ts_local Europe/Berlin, avg_mw)
```

### Project layout

```
docker-compose.yml        Postgres 16
.env.example              all settings (copy to .env)
pipeline/
  __main__.py             CLI: run | check | status, logging to stdout
  config.py               env-driven settings
  series.py               the 15 SMARD series + plausibility bounds (MW)
  extract.py              HTTP client, retries/backoff, raw cache, chunk selection
  transform.py            raw JSON -> tidy, typed DataFrame
  quality.py              the four checks + summary table
  load.py                 watermark logic + transactional load (read this one)
  db.py                   connection, schema bootstrap, run log
  sql/schema.sql          tables + Power BI view
dashboard/                Power BI report (.pbix) + screenshot
data/raw/                 cached raw API responses (git-ignored)
```

---

## Why SMARD (and not GENESIS or DWD)

I checked the SMARD API before writing any code, and it was easy to work with, so there
was no reason to switch:
- no API key or registration (GENESIS needs an account for larger queries)
- clean JSON with epoch-millisecond timestamps, so timezone handling is simple
- a simple, predictable URL scheme: an **index** of weekly chunks, then one file per
  chunk. That's a natural fit for incremental extraction and caching.

The one quirk: "pagination" is the weekly-chunk index rather than `?page=N`. See below.

---

## How to run

Prerequisites: Docker Desktop, Python 3.10+.

```powershell
copy .env.example .env
```
```powershell
docker compose up -d --wait
```
```powershell
python -m venv .venv
```
```powershell
.\.venv\Scripts\pip install -r requirements.txt
```
```powershell
.\.venv\Scripts\python -m pipeline run
```

The first run backfills from `BACKFILL_START` (default 2026-01-01): about 600 HTTP requests
and about 110k rows in about 30 s. Every later run only fetches the newest chunks and
loads the new hours.

Other commands:

```powershell
.\.venv\Scripts\python -m pipeline status                 # watermark + row count per series
```
```powershell
.\.venv\Scripts\python -m pipeline check                  # quality checks over the whole table
```
```powershell
.\.venv\Scripts\python -m pipeline run --series 4068 410  # only some series
```
```powershell
.\.venv\Scripts\python -m pipeline run --no-cache         # ignore ./data/raw
```

**Exit codes:** `0` success · `1` a data quality check failed · `2` any other error.
This means a scheduler (Task Scheduler, cron, CI) can alert on failures without parsing logs.

Postgres listens on **localhost:5440** (not 5432, to avoid clashing with a local install).
Change `PG_PORT` in `.env` if needed.

### Dashboard

![Power BI dashboard](dashboard/dashboard.jpg)

`dashboard/smard_dashboard.pbix` is built on two reporting views:

- `v_daily_summary`: one row per day with generation, renewables, load and residual load
- `v_daily_generation`: one row per day and source

It uses three DAX measures:

```dax
Renewable Share % = DIVIDE(SUM('public v_daily_summary'[renewable_gwh]),
                           SUM('public v_daily_summary'[generation_gwh]))
Generation TWh    = SUM('public v_daily_summary'[generation_gwh]) / 1000
Load TWh          = SUM('public v_daily_summary'[load_gwh]) / 1000
```

The renewable share is a ratio of sums, not an average of daily percentages. That way a
windy holiday with low demand doesn't weigh as much as a full working day. To get the
latest data, run the pipeline, then click **Refresh** in Power BI.

### Connecting Power BI

*Get Data → PostgreSQL database* → server `localhost:5440`, database `smard`, user and
password `smard` / `smard` → pick the view **`v_electricity`**. It already has readable names,
`category` (generation / consumption), `source_group` (renewable / conventional / storage / load),
local time (`ts_local`, `date_local`) and `avg_mw`, so no Power Query reshaping is needed.

---

## How the incremental load works

> The full commentary is in [`pipeline/load.py`](pipeline/load.py). This is the summary.

**The watermark** is one row per series in `etl_watermark`: *the newest timestamp that is
safely in the database.* Each run asks "what is newer than that?" and loads only that.

```
 etl_watermark                     run N+1
┌─────────┬──────────────────┐      since = 2026-11-29 10:00
│ series  │ last_ts_utc      │      fetch chunks whose week ends after `since`
├─────────┼──────────────────┤      (usually just the current week: 1 request)
│ 4068    │ 2026-11-29 10:00 │      keep rows with ts_utc > since
│ 410     │ 2026-11-29 10:00 │      check → load → watermark := max(ts_utc)
└─────────┴──────────────────┘
```

Step by step:

1. **Read watermarks.** A series with no row has never been loaded.
2. **Compute the window.** `since = watermark − LOOKBACK_HOURS`. On the first run,
   `since = BACKFILL_START − 1 ms`, which bounds the backfill.
3. **Extract only what's needed.** SMARD splits each series into weekly chunks. Chunk *i*
   covers `[index[i], index[i+1])`, and it's fetched only if it ends after `since`.
4. **Filter.** A fetched chunk still contains the hours before the watermark, so
   `rows_after()` keeps only `ts_utc > since`. Using `>` and not `>=` means the watermark
   row itself, which is already loaded, isn't re-processed.
5. **Validate before writing.** If the batch fails a check, nothing is written and the
   watermark doesn't move. The next run retries the same window.
6. **One transaction:** `COPY` into a temp staging table → `INSERT … ON CONFLICT` into the
   fact table → upsert the watermark to `GREATEST(old, max(ts_utc))` → `COMMIT`.

**Why step 6 must be a single transaction.** If the watermark moved in a separate step
and the process crashed between the insert and the watermark update, you'd get one of
two outcomes:

| crash after…                | consequence                                        |
|-----------------------------|----------------------------------------------------|
| insert, before watermark    | rows reloaded next run (wasteful, but harmless)    |
| watermark, before insert    | **rows skipped forever, silently**                 |

The second is the classic incremental-load data-loss bug. With one transaction, the data
and the watermark become visible together, or neither does.

**Per-series watermarks.** Series are published with different delays, and some stop
entirely (nuclear has had no data since the April 2023 shutdown). One global watermark
would either skip late series or re-read early ones. A watermark per series handles both
cases.

**Late or revised data.** `LOOKBACK_HOURS=N` re-reads the last *N* hours on each run.
`ON CONFLICT DO UPDATE … WHERE value IS DISTINCT FROM` then rewrites only values that
actually changed. `GREATEST()` keeps re-loaded older rows from moving the watermark
backwards. The run log reports inserted and updated counts separately.

**Idempotency.** You can run it as often as you like. Twice in a row → the second run finds
0 new rows, makes 0 HTTP requests (it's served from the cache), and exits 0. Concurrent
runs are serialized by a Postgres advisory lock.

**Reset.** To reload a series from scratch, delete its rows from `fact_electricity` and its
row from `etl_watermark`.

---

## Data quality checks

The checks run on every incoming batch (as a gate before loading) and on demand over the
whole table (`python -m pipeline check`). Each run prints a summary table and exits 1 on
any failure, with example rows:

```
Data quality: incoming batch (run 6)
+------------------+--------+------+------------+-----------------------------+
| check            | status | rows | violations | detail                      |
+------------------+--------+------+------------+-----------------------------+
| not_null_keys    | PASS   | 22   | 0          | no NULLs                    |
| unique_series_ts | PASS   | 22   | 0          | all keys unique             |
| no_gaps          | FAIL   | 22   | 1          | 1 gaps, 2 missing intervals |
| plausible_range  | FAIL   | 22   | 1          | 1 out of range              |
+------------------+--------+------+------------+-----------------------------+
  no_gaps examples:
    - series 1225: 2026-11-28T10:00:00+00:00 -> 2026-11-28T13:00:00+00:00 (3h apart, 2 missing)
  plausible_range examples:
    - series 1225 @ 2026-11-28T20:00:00+00:00: 99,999,999 MW not in [0, 15,000]
ERROR data quality checks failed: no_gaps, plausible_range -- nothing was loaded, watermark unchanged
```

| check | what it guards against |
|---|---|
| **not_null_keys**: `series_id, region, resolution, ts_utc, value_mwh` are never NULL | Schema drift in the API response, or a broken timestamp parse. A NULL key can't be joined or deduplicated, and a NULL value silently becomes a blank in Power BI sums. |
| **unique_series_ts**: one row per (series, timestamp) | Overlapping chunks, a DST bug, or the same file processed twice. Duplicates double-count energy in every aggregate. In the database the primary key would also stop them, but with an unreadable error halfway through the load. This check names the offending keys first. |
| **no_gaps**: consecutive points are exactly one interval apart (1 h or 15 min) | Missing hours from the source, nulls in the middle of a series (dropped in transform), or a broken window computation. The check also tests the step from the **last stored point (the watermark) to the first new one**, so a gap at the batch boundary is caught too. Without it, the watermark would jump past the hole and it would never be filled. |
| **plausible_range**: average power (MW) is within per-series physical bounds | Unit errors (kWh vs. MWh, MW vs. MWh at 15-min resolution), sign flips, and garbage values. Bounds are about Germany's installed capacity plus headroom (`pipeline/series.py`). Residual load may legitimately be negative. |

Things deliberately **not** fixed silently in transform: duplicates and gaps are left in the
data so the checks can see them. A pipeline that auto-deduplicates hides upstream bugs.

### Scenarios verified while building this

| scenario | result |
|---|---|
| fresh backfill of 14 live series | 111,706 rows, all checks pass |
| immediate re-run | 0 new rows, 0 HTTP requests (cache), exit 0 |
| watermark rewound 48 h | exactly 48 rows reloaded |
| hole deleted from stored data → `check` | `no_gaps` FAIL, exit 1 |
| corrupted cached chunk (missing hours + absurd value) | batch rejected, exit 1, watermark and table unchanged, run logged `failed`; next run with good data recovers |
| one stored value altered, `LOOKBACK_HOURS=6` | 0 inserted, 1 updated, watermark unchanged |
| connection error then HTTP 503 | 2 retries with backoff, then success; HTTP 404 fails at once (not retryable) |

---

## Extract details

- **Retries:** connection errors, timeouts, invalid JSON, and HTTP 429/5xx are retried up to
  5 times with exponential backoff (1, 2, 4, 8, 16 s, capped at 30 s) plus random jitter,
  and `Retry-After` is respected. Other 4xx responses fail immediately, since retrying
  won't help.
- **Cache:** every raw response is saved verbatim under `./data/raw/`. Chunks fully in the
  past are immutable and cached forever. The index and the two newest chunks are re-fetched
  once the cached copy is older than `CACHE_TTL_MINUTES`. Writes are atomic
  (write to `.tmp`, then rename), so an interrupted run never leaves a corrupt cache file.

## Data model

| table | grain | notes |
|---|---|---|
| `dim_series` | one SMARD series | names DE/EN, category, group, plausibility bounds (seeded from code each run) |
| `fact_electricity` | series × region × resolution × hour | `value_mwh`, `run_id` lineage, PK on the grain |
| `etl_watermark` | series × region × resolution | `last_ts_utc`, `last_run_id` |
| `etl_run_log` | one pipeline run | status, rows loaded, failure message |
| `v_electricity` | view | Power BI-facing: joins names, adds `ts_local`, `date_local`, `avg_mw` |

Timestamps are stored as `timestamptz` (UTC) and mark the **start** of the interval.
`value_mwh` is the energy delivered within the interval. For hourly data, MWh numerically
equals average MW.

## Possible next steps

- Schedule it (Windows Task Scheduler / cron), then move it to Airflow or Dagster once the
  mechanics are clear.
- Add a freshness check (watermark older than *X* hours → fail).
- Add SMARD day-ahead prices (series 4169) for a price-vs-renewables dashboard.
- Rebuild the reporting layer (`v_electricity`, daily aggregates) as dbt models.
