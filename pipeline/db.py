"""Thin Postgres helpers: connection, schema bootstrap, dimension seeding, run log."""
from __future__ import annotations

import logging
from pathlib import Path

import psycopg2
import psycopg2.extras

from .config import Config
from .series import SERIES

log = logging.getLogger(__name__)

SCHEMA_SQL = Path(__file__).with_name("sql") / "schema.sql"


def connect(cfg: Config):
    conn = psycopg2.connect(cfg.dsn, connect_timeout=10)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def bootstrap(conn) -> None:
    """Create tables/views if missing and upsert the series catalogue."""
    with conn, conn.cursor() as cur:
        cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO dim_series (series_id, name_de, name_en, category, source_group, min_mw, max_mw)
            VALUES %s
            ON CONFLICT (series_id) DO UPDATE SET
                name_de = EXCLUDED.name_de, name_en = EXCLUDED.name_en,
                category = EXCLUDED.category, source_group = EXCLUDED.source_group,
                min_mw = EXCLUDED.min_mw, max_mw = EXCLUDED.max_mw
            """,
            [
                (s.series_id, s.name_de, s.name_en, s.category, s.source_group, s.min_mw, s.max_mw)
                for s in SERIES
            ],
        )
    log.info("schema ready, %d series in dim_series", len(SERIES))


def start_run(conn) -> int:
    with conn, conn.cursor() as cur:
        cur.execute("INSERT INTO etl_run_log DEFAULT VALUES RETURNING run_id")
        return cur.fetchone()[0]


def finish_run(conn, run_id: int, status: str, rows_loaded: int | None, message: str = "") -> None:
    conn.rollback()  # discard any half-done transaction before writing the log row
    with conn, conn.cursor() as cur:
        cur.execute(
            """UPDATE etl_run_log
               SET finished_at = now(), status = %s, rows_loaded = %s, message = %s
               WHERE run_id = %s""",
            (status, rows_loaded, message[:2000], run_id),
        )
