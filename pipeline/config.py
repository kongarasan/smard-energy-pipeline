"""Runtime configuration, read once from environment variables / .env."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Expected spacing between two consecutive data points, per SMARD resolution.
RESOLUTION_INTERVAL = {
    "quarterhour": pd.Timedelta(minutes=15),
    "hour": pd.Timedelta(hours=1),
}


@dataclass(frozen=True)
class Config:
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_db: str
    region: str
    resolution: str
    backfill_start: pd.Timestamp
    lookback: pd.Timedelta
    cache_ttl: pd.Timedelta
    raw_dir: Path
    log_level: str

    @property
    def interval(self) -> pd.Timedelta:
        return RESOLUTION_INTERVAL[self.resolution]

    @property
    def dsn(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )


def load_config() -> Config:
    resolution = os.getenv("SMARD_RESOLUTION", "hour")
    if resolution not in RESOLUTION_INTERVAL:
        raise ValueError(
            f"SMARD_RESOLUTION={resolution!r} not supported; use one of {list(RESOLUTION_INTERVAL)}"
        )
    return Config(
        pg_host=os.getenv("PG_HOST", "localhost"),
        pg_port=int(os.getenv("PG_PORT", "5440")),
        pg_user=os.getenv("PG_USER", "smard"),
        pg_password=os.getenv("PG_PASSWORD", "smard"),
        pg_db=os.getenv("PG_DB", "smard"),
        region=os.getenv("SMARD_REGION", "DE"),
        resolution=resolution,
        backfill_start=pd.Timestamp(os.getenv("BACKFILL_START", "2026-01-01"), tz="UTC"),
        lookback=pd.Timedelta(hours=float(os.getenv("LOOKBACK_HOURS", "0"))),
        cache_ttl=pd.Timedelta(minutes=float(os.getenv("CACHE_TTL_MINUTES", "60"))),
        raw_dir=PROJECT_ROOT / "data" / "raw",
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
