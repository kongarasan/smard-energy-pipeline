"""Transform: raw SMARD chunks -> tidy long DataFrame with explicit dtypes.

Output contract (one row = one series at one point in time):

    column       dtype                  meaning
    ----------   --------------------   ------------------------------------
    ts_utc       datetime64[ns, UTC]    start of the interval
    series_id    int32                  SMARD filter id
    region       string                 e.g. "DE"
    resolution   string                 "hour" | "quarterhour"
    value_mwh    float64                energy within the interval, MWh

Nothing is silently fixed here: duplicates and gaps are left in place so the
quality checks can see (and reject) them.
"""
from __future__ import annotations

import logging

import pandas as pd

from .extract import RawChunk

log = logging.getLogger(__name__)

COLUMNS = ["ts_utc", "series_id", "region", "resolution", "value_mwh"]
DTYPES = {
    "series_id": "int32",
    "region": "string",
    "resolution": "string",
    "value_mwh": "float64",
}


def empty_frame() -> pd.DataFrame:
    df = pd.DataFrame({c: pd.Series(dtype=DTYPES.get(c, "object")) for c in COLUMNS})
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    return df


def to_tidy(chunks: list[RawChunk], region: str, resolution: str) -> pd.DataFrame:
    rows = [
        (point[0], chunk.series_id, point[1])
        for chunk in chunks
        for point in chunk.points
    ]
    if not rows:
        return empty_frame()

    df = pd.DataFrame(rows, columns=["epoch_ms", "series_id", "value_mwh"])

    # Epoch milliseconds are timezone-free by definition; interpret them as UTC.
    # (SMARD chunks start at local midnight, but the epoch values are absolute
    # instants, so DST transitions need no special handling.)
    df["ts_utc"] = pd.to_datetime(df["epoch_ms"], unit="ms", utc=True)
    df["region"] = region
    df["resolution"] = resolution
    # pd.to_numeric turns SMARD's null into NaN and rejects anything non-numeric.
    df["value_mwh"] = pd.to_numeric(df["value_mwh"], errors="raise")

    # SMARD pads the current week with nulls for intervals not published yet.
    # Those are "not yet known", not zero, so they are dropped. A null in the
    # *middle* of a series is dropped too, and shows up as a gap in the checks.
    n_null = int(df["value_mwh"].isna().sum())
    if n_null:
        log.debug("dropping %d null points (not yet published or missing)", n_null)
    df = df.dropna(subset=["value_mwh"])

    df = df[COLUMNS].astype(DTYPES)
    return df.sort_values(["series_id", "ts_utc"], kind="stable").reset_index(drop=True)
