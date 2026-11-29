"""CLI entrypoint.

    python -m pipeline run      extract -> transform -> check -> load (incremental)
    python -m pipeline check    run the quality checks over everything already loaded
    python -m pipeline status   show the watermark per series

Exit codes: 0 = success, 1 = data quality check failed, 2 = any other error.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time

import pandas as pd

from . import db
from .config import Config, load_config
from .extract import SmardClient, extract_series
from .load import load_batch, read_fact, read_watermarks, rows_after, window_start
from .quality import DataQualityError, run_checks
from .series import SERIES, SERIES_BY_ID
from .transform import to_tidy

log = logging.getLogger("pipeline")

EXIT_OK, EXIT_DQ_FAILED, EXIT_ERROR = 0, 1, 2


def setup_logging(level: str) -> None:
    logging.basicConfig(
        stream=sys.stdout,
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)-18s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    logging.Formatter.converter = time.gmtime  # log timestamps in UTC, like the data


def cmd_run(cfg: Config, args) -> int:
    series_ids = args.series or [s.series_id for s in SERIES]
    unknown = [s for s in series_ids if s not in SERIES_BY_ID]
    if unknown:
        log.error("unknown series ids: %s", unknown)
        return EXIT_ERROR

    conn = db.connect(cfg)
    db.bootstrap(conn)
    run_id = db.start_run(conn)
    log.info("run %d started: %d series, region=%s, resolution=%s",
             run_id, len(series_ids), cfg.region, cfg.resolution)
    try:
        # 1. Where did we stop last time?
        watermarks = read_watermarks(conn, cfg)
        client = SmardClient(cfg, use_cache=not args.no_cache)

        frames, anchors = [], {}
        for sid in series_ids:
            wm = watermarks.get(sid)
            # 2. Compute this series' window: everything strictly after `since`.
            since = window_start(cfg, wm)
            # 3. Extract only the chunks that can hold such rows, then tidy them.
            df = to_tidy(extract_series(client, sid, since), cfg.region, cfg.resolution)
            # 4. Cut away rows we already have.
            new = rows_after(df, since)
            log.info("series %-5s %-28s watermark=%s -> %d rows in window",
                     sid, SERIES_BY_ID[sid].name_en, wm.isoformat() if wm is not None else "none", len(new))
            frames.append(new)
            if wm is not None:
                anchors[sid] = since  # last point already stored, for the gap check
        batch = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        log.info("extract done: %s", client.stats)

        if batch.empty:
            log.info("nothing new since last run; database is up to date")
            db.finish_run(conn, run_id, "success", 0, "no new rows")
            return EXIT_OK

        # 5. Validate BEFORE writing. A failing batch never reaches the table
        #    and the watermark stays put, so the next run retries it.
        run_checks(batch, cfg.interval, f"incoming batch (run {run_id})", anchors)

        # 6. Atomic write: fact rows + watermark in one transaction.
        counts = load_batch(conn, batch, run_id)
        log.info("run %d loaded: %d inserted, %d updated", run_id, counts["inserted"], counts["updated"])
        db.finish_run(conn, run_id, "success", counts["inserted"] + counts["updated"])
        print_status(conn, cfg)
        return EXIT_OK

    except DataQualityError as exc:
        log.error("%s -- nothing was loaded, watermark unchanged", exc)
        db.finish_run(conn, run_id, "failed", 0, str(exc))
        return EXIT_DQ_FAILED
    except Exception as exc:
        log.exception("run %d failed", run_id)
        db.finish_run(conn, run_id, "failed", 0, f"{type(exc).__name__}: {exc}")
        return EXIT_ERROR
    finally:
        conn.close()


def cmd_check(cfg: Config, args) -> int:
    conn = db.connect(cfg)
    try:
        df = read_fact(conn, cfg)
        log.info("checking %d rows in fact_electricity", len(df))
        run_checks(df, cfg.interval, "fact_electricity (full table)")
        return EXIT_OK
    except DataQualityError as exc:
        log.error("%s", exc)
        return EXIT_DQ_FAILED
    finally:
        conn.close()


def print_status(conn, cfg: Config) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """SELECT s.series_id, s.name_en, w.last_ts_utc, count(f.ts_utc)
               FROM dim_series s
               LEFT JOIN etl_watermark w
                 ON w.series_id = s.series_id AND w.region = %s AND w.resolution = %s
               LEFT JOIN fact_electricity f
                 ON f.series_id = s.series_id AND f.region = %s AND f.resolution = %s
               GROUP BY 1, 2, 3 ORDER BY 1""",
            (cfg.region, cfg.resolution, cfg.region, cfg.resolution),
        )
        rows = cur.fetchall()
    conn.commit()
    print(f"\n{'series':>6}  {'name':<30} {'watermark (UTC)':<26} {'rows':>8}")
    for sid, name, wm, n in rows:
        print(f"{sid:>6}  {name:<30} {wm.isoformat() if wm else '-':<26} {n:>8,}")
    print(flush=True)


def cmd_status(cfg: Config, args) -> int:
    conn = db.connect(cfg)
    try:
        print_status(conn, cfg)
        return EXIT_OK
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pipeline", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p_run = sub.add_parser("run", help="incremental extract-transform-check-load")
    p_run.add_argument("--series", type=int, nargs="+", metavar="ID", help="only these SMARD series ids")
    p_run.add_argument("--no-cache", action="store_true", help="ignore ./data/raw and re-download")
    sub.add_parser("check", help="run quality checks over the loaded fact table")
    sub.add_parser("status", help="show watermarks and row counts")
    args = parser.parse_args(argv)

    cfg = load_config()
    setup_logging(cfg.log_level)
    handler = {"run": cmd_run, "check": cmd_check, "status": cmd_status}[args.command]
    try:
        return handler(cfg, args)
    except Exception:
        log.exception("fatal error")
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
