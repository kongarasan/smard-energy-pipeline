"""Data quality checks that fail loudly.

Every check returns a CheckResult; `run_checks` prints a summary table and the
caller exits non-zero if any check failed. Checks run on a DataFrame, so the
same code validates the incoming batch (before it is written) and the whole
fact table (`python -m pipeline check`).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

from .series import SERIES_BY_ID

log = logging.getLogger(__name__)

KEY = ["series_id", "region", "resolution", "ts_utc"]
REQUIRED = KEY + ["value_mwh"]
MAX_EXAMPLES = 5


@dataclass
class CheckResult:
    name: str
    passed: bool
    rows_checked: int
    violations: int
    detail: str = ""
    examples: list[str] = field(default_factory=list)


class DataQualityError(RuntimeError):
    def __init__(self, results: list[CheckResult]):
        self.results = results
        failed = ", ".join(r.name for r in results if not r.passed)
        super().__init__(f"data quality checks failed: {failed}")


def _fmt(td: pd.Timedelta) -> str:
    minutes = int(td / pd.Timedelta(minutes=1))
    return f"{minutes // 60}h" if minutes % 60 == 0 else f"{minutes}min"


# ------------------------------------------------------------------ checks
def check_not_null(df: pd.DataFrame) -> CheckResult:
    """Every key column and the value must be populated."""
    nulls = df[REQUIRED].isna()
    per_col = nulls.sum()
    bad = int(nulls.any(axis=1).sum())
    detail = ", ".join(f"{c}={n}" for c, n in per_col.items() if n) or "no NULLs"
    examples = df[nulls.any(axis=1)].head(MAX_EXAMPLES).to_string(index=False).splitlines() if bad else []
    return CheckResult("not_null_keys", bad == 0, len(df), bad, detail, examples)


def check_unique(df: pd.DataFrame) -> CheckResult:
    """One value per (series, timestamp)."""
    dup_mask = df.duplicated(subset=KEY, keep=False)
    dups = df[dup_mask]
    n_keys = int(dups.drop_duplicates(subset=KEY).shape[0])
    examples = [
        f"series {r.series_id} @ {r.ts_utc.isoformat()}"
        for r in dups.drop_duplicates(subset=KEY).head(MAX_EXAMPLES).itertuples()
    ]
    detail = f"{n_keys} duplicated keys ({len(dups)} rows)" if n_keys else "all keys unique"
    return CheckResult("unique_series_ts", n_keys == 0, len(df), n_keys, detail, examples)


def check_no_gaps(df: pd.DataFrame, interval: pd.Timedelta,
                  anchors: dict[int, pd.Timestamp] | None = None) -> CheckResult:
    """Consecutive timestamps of a series are exactly `interval` apart, never more.

    `anchors` = last timestamp already in the database per series. Including it
    catches a gap *between* the stored data and the new batch, which looking at
    the batch alone would miss.
    """
    anchors = anchors or {}
    gaps = []
    for sid, grp in df.groupby("series_id", sort=True):
        ts = grp["ts_utc"].drop_duplicates().sort_values()
        if sid in anchors:
            ts = pd.concat([pd.Series([anchors[sid]]), ts], ignore_index=True)
        ts = ts.reset_index(drop=True)
        diffs = ts.diff()
        for i in diffs.index[diffs > interval]:
            gaps.append((sid, ts[i - 1], ts[i], diffs[i]))
    examples = [
        f"series {sid}: {a.isoformat()} -> {b.isoformat()} ({_fmt(d)} apart, {int(d / interval) - 1} missing)"
        for sid, a, b, d in gaps[:MAX_EXAMPLES]
    ]
    missing = sum(int(d / interval) - 1 for *_, d in gaps)
    detail = f"{len(gaps)} gaps, {missing} missing intervals" if gaps else f"no gaps > {_fmt(interval)}"
    return CheckResult("no_gaps", not gaps, len(df), len(gaps), detail, examples)


def check_plausible_range(df: pd.DataFrame, interval: pd.Timedelta) -> CheckResult:
    """Average power (MW) within the physical bounds defined per series."""
    hours = interval / pd.Timedelta(hours=1)
    mw = df["value_mwh"] / hours
    lo = df["series_id"].map(lambda s: SERIES_BY_ID[s].min_mw if s in SERIES_BY_ID else float("nan"))
    hi = df["series_id"].map(lambda s: SERIES_BY_ID[s].max_mw if s in SERIES_BY_ID else float("nan"))
    unknown = lo.isna()
    bad_mask = unknown | (mw < lo) | (mw > hi)
    bad = df[bad_mask]
    examples = [
        f"series {r.series_id} @ {r.ts_utc.isoformat()}: {r.value_mwh / hours:,.0f} MW"
        + (" (unknown series)" if r.series_id not in SERIES_BY_ID
           else f" not in [{SERIES_BY_ID[r.series_id].min_mw:,.0f}, {SERIES_BY_ID[r.series_id].max_mw:,.0f}]")
        for r in bad.head(MAX_EXAMPLES).itertuples()
    ]
    detail = f"{len(bad)} out of range" if len(bad) else "all within bounds"
    return CheckResult("plausible_range", bad.empty, len(df), len(bad), detail, examples)


# ------------------------------------------------------------------ runner
def run_checks(df: pd.DataFrame, interval: pd.Timedelta, label: str,
               anchors: dict[int, pd.Timestamp] | None = None) -> list[CheckResult]:
    results = [
        check_not_null(df),
        check_unique(df),
        check_no_gaps(df, interval, anchors),
        check_plausible_range(df, interval),
    ]
    print_summary(results, label)
    if not all(r.passed for r in results):
        raise DataQualityError(results)
    return results


def print_summary(results: list[CheckResult], label: str) -> None:
    headers = ("check", "status", "rows", "violations", "detail")
    table = [
        (r.name, "PASS" if r.passed else "FAIL", f"{r.rows_checked:,}", f"{r.violations:,}", r.detail)
        for r in results
    ]
    widths = [max(len(h), *(len(row[i]) for row in table)) for i, h in enumerate(headers)]
    line = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    fmt = "| " + " | ".join(f"{{:<{w}}}" for w in widths) + " |"

    out = [f"Data quality: {label}", line, fmt.format(*headers), line]
    out += [fmt.format(*row) for row in table]
    out.append(line)
    for r in results:
        if not r.passed and r.examples:
            out.append(f"  {r.name} examples:")
            out += [f"    - {e}" for e in r.examples]
    print("\n".join(out), flush=True)
