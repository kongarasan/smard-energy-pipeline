"""Incremental loader driven by a watermark table.

THE IDEA IN ONE PARAGRAPH
-------------------------
A full reload re-downloads and re-inserts everything on every run. That is
simple but slow, wasteful, and gets worse every day as history grows. An
*incremental* load remembers how far it got last time and only processes what
came after. That "how far" is the WATERMARK: for each series, the newest
timestamp that is already safely in the database. Each run asks

    "what is newer than my watermark?"

loads exactly that, and moves the watermark forward -- in the SAME database
transaction as the data, so the two can never disagree.

THE LIFECYCLE OF ONE RUN
------------------------
    1. read_watermarks()    -> {series_id: last_ts_utc}   (missing = never loaded)
    2. window_start()       -> the "since" timestamp per series
                               - first run:  BACKFILL_START  (bounded history)
                               - later runs: watermark - LOOKBACK_HOURS
    3. extract + transform  -> only chunks that can contain ts > since
    4. rows_after()         -> keep only rows with ts > since
    5. quality checks       -> on the new batch, BEFORE touching the table
    6. load_batch()         -> one transaction:
                                 a. COPY batch into a temp staging table
                                 b. INSERT .. ON CONFLICT into the fact table
                                 c. move the watermark to max(ts) per series
                               COMMIT  (or ROLLBACK everything on any error)

WHY THE TRANSACTION MATTERS
---------------------------
Imagine the watermark were updated in a separate step after the insert:
  - crash after insert, before watermark  -> next run re-loads the same rows
    (harmless only because of ON CONFLICT, but wasteful and confusing)
  - crash after watermark, before insert  -> those rows are skipped FOREVER,
    silently. This is the classic incremental-load data-loss bug.
Doing both in one transaction makes the run all-or-nothing: either the rows
and the new watermark are both visible, or neither is and the next run simply
retries from the old watermark.

WHY "ts > watermark" AND NOT "ts >= watermark"
----------------------------------------------
The watermark row itself is already loaded; ">" avoids reprocessing it. The
first run has no watermark, so we pretend the watermark is 1 ms before
BACKFILL_START, which makes the same ">" rule include BACKFILL_START itself.

LATE-ARRIVING / REVISED DATA (LOOKBACK)
---------------------------------------
A pure watermark assumes a value never changes once published. Grid operators
do sometimes revise recent values. LOOKBACK_HOURS=N re-reads the last N hours
before the watermark on each run; ON CONFLICT DO UPDATE then overwrites rows
whose value changed and leaves identical rows alone. The watermark is moved
with GREATEST(), so re-loading older rows can never move it backwards.

IDEMPOTENCY
-----------
Running the pipeline twice in a row must not duplicate or corrupt anything.
That is guaranteed three ways: the watermark filter (nothing new -> empty
batch), the primary key on the fact table, and ON CONFLICT.
"""
from __future__ import annotations

import io
import logging

import pandas as pd

from .config import Config
from .transform import COLUMNS

log = logging.getLogger(__name__)

# Arbitrary constant used as a Postgres advisory-lock key. Two overlapping runs
# (say, a cron job and you by hand) would otherwise both read the same
# watermark and race each other.
ADVISORY_LOCK_KEY = 0x5A4D_4152  # "SMAR"


# ---------------------------------------------------------------- step 1
def read_watermarks(conn, cfg: Config) -> dict[int, pd.Timestamp]:
    """Return {series_id: last loaded ts_utc}. Series never loaded are absent."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT series_id, last_ts_utc FROM etl_watermark
               WHERE region = %s AND resolution = %s""",
            (cfg.region, cfg.resolution),
        )
        rows = cur.fetchall()
    conn.commit()
    return {sid: pd.Timestamp(ts).tz_convert("UTC") for sid, ts in rows}


# ---------------------------------------------------------------- step 2
def window_start(cfg: Config, watermark: pd.Timestamp | None) -> pd.Timestamp:
    """The exclusive lower bound ("since") for this run's batch of one series.

    Rows with ts_utc > since are new; everything <= since is already loaded.
    """
    if watermark is None:
        # Never loaded: bounded backfill. Minus 1 ms so that "> since"
        # includes the BACKFILL_START instant itself.
        return cfg.backfill_start - pd.Timedelta(milliseconds=1)
    # Normal incremental run, optionally re-reading a lookback window.
    return watermark - cfg.lookback


# ---------------------------------------------------------------- step 4
def rows_after(df: pd.DataFrame, since: pd.Timestamp) -> pd.DataFrame:
    """Keep only rows strictly newer than `since`.

    Extraction works in whole weekly chunks, so a chunk usually contains rows we
    already have (everything in that week before the watermark). This is where
    those are cut away.
    """
    return df[df["ts_utc"] > since]


# ---------------------------------------------------------------- step 6
def load_batch(conn, batch: pd.DataFrame, run_id: int) -> dict[str, int]:
    """Write one validated batch atomically. Returns {"inserted": n, "updated": n}."""
    if batch.empty:
        return {"inserted": 0, "updated": 0}

    # `with conn:` = one transaction. psycopg2 COMMITs when the block exits
    # normally and ROLLs BACK if any exception escapes it.
    with conn, conn.cursor() as cur:

        # Transaction-scoped advisory lock: released automatically at
        # COMMIT/ROLLBACK. A second concurrent run would block here.
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (ADVISORY_LOCK_KEY,))

        # (a) STAGING. A temp table lives only in this session and is dropped
        # at commit. Loading into it first lets us use COPY (by far the fastest
        # way to bulk-load Postgres) and then merge with plain SQL.
        cur.execute(
            """
            CREATE TEMP TABLE stage_electricity (
                ts_utc     timestamptz      NOT NULL,
                series_id  integer          NOT NULL,
                region     text             NOT NULL,
                resolution text             NOT NULL,
                value_mwh  double precision NOT NULL
            ) ON COMMIT DROP
            """
        )
        buf = io.StringIO()
        out = batch[COLUMNS].copy()
        out["ts_utc"] = out["ts_utc"].map(lambda t: t.isoformat())  # e.g. 2026-03-01T13:00:00+00:00
        out.to_csv(buf, index=False, header=False)
        buf.seek(0)
        cur.copy_expert(
            "COPY stage_electricity (ts_utc, series_id, region, resolution, value_mwh) "
            "FROM STDIN WITH (FORMAT csv)",
            buf,
        )

        # (b) MERGE into the fact table.
        # - New key          -> INSERT.
        # - Existing key     -> UPDATE, but only if the value actually changed
        #                       (the WHERE on DO UPDATE). Identical rows are
        #                       untouched, so re-runs don't churn the table.
        # - RETURNING (xmax = 0) is a Postgres idiom: xmax is 0 for a freshly
        #   inserted row version and non-zero for an updated one, so we can
        #   count inserts vs. updates in one statement.
        cur.execute(
            """
            INSERT INTO fact_electricity AS f
                   (series_id, region, resolution, ts_utc, value_mwh, run_id)
            SELECT series_id, region, resolution, ts_utc, value_mwh, %s
            FROM stage_electricity
            ON CONFLICT (series_id, region, resolution, ts_utc) DO UPDATE
                SET value_mwh = EXCLUDED.value_mwh,
                    run_id    = EXCLUDED.run_id,
                    loaded_at = now()
                WHERE f.value_mwh IS DISTINCT FROM EXCLUDED.value_mwh
            RETURNING (xmax = 0) AS inserted
            """,
            (run_id,),
        )
        flags = [r[0] for r in cur.fetchall()]
        counts = {"inserted": sum(flags), "updated": len(flags) - sum(flags)}

        # (c) ADVANCE THE WATERMARK, still inside the same transaction.
        # One row per series = the newest timestamp in this batch.
        # GREATEST() guarantees the watermark only ever moves forward, even
        # when a lookback window re-loaded rows older than the current mark.
        cur.execute(
            """
            INSERT INTO etl_watermark AS w (series_id, region, resolution, last_ts_utc, last_run_id)
            SELECT series_id, region, resolution, max(ts_utc), %s
            FROM stage_electricity
            GROUP BY series_id, region, resolution
            ON CONFLICT (series_id, region, resolution) DO UPDATE
                SET last_ts_utc = GREATEST(w.last_ts_utc, EXCLUDED.last_ts_utc),
                    last_run_id = EXCLUDED.last_run_id,
                    updated_at  = now()
            """,
            (run_id,),
        )
    # <- COMMIT happened here. Fact rows and watermark became visible together.
    return counts


def read_fact(conn, cfg: Config) -> pd.DataFrame:
    """The whole fact table (for this region/resolution) as a typed DataFrame."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT ts_utc, series_id, region, resolution, value_mwh
               FROM fact_electricity WHERE region = %s AND resolution = %s
               ORDER BY series_id, ts_utc""",
            (cfg.region, cfg.resolution),
        )
        rows = cur.fetchall()
    conn.commit()
    df = pd.DataFrame(rows, columns=COLUMNS)
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    return df.astype({"series_id": "int32", "region": "string",
                      "resolution": "string", "value_mwh": "float64"})
