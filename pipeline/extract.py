"""Extract: download SMARD chart data with retries and a local raw cache.

How the SMARD API is shaped
---------------------------
SMARD does not paginate with ?page=N. Instead every series is split into
*weekly chunks*, and an index document lists the start timestamp of each chunk:

    GET /app/chart_data/{series}/{region}/index_{resolution}.json
        -> {"timestamps": [1419807600000, 1420412400000, ...]}   (epoch ms, UTC)

    GET /app/chart_data/{series}/{region}/{series}_{region}_{resolution}_{ts}.json
        -> {"meta_data": {...}, "series": [[epoch_ms, value_or_null], ...]}

So "pagination" here means: read the index, pick the chunks that can contain
data newer than what we already have, and fetch them one by one.

Caching
-------
Every raw response is written verbatim to ./data/raw/. A chunk that lies fully
in the past never changes, so it is cached forever. The index and the newest
chunks are still being filled in by SMARD, so their cached copy is only reused
while it is younger than CACHE_TTL_MINUTES.
"""
from __future__ import annotations

import json
import logging
import random
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import requests

from .config import Config

log = logging.getLogger(__name__)

BASE_URL = "https://www.smard.de/app/chart_data"

# The last N chunks of a series may still change (SMARD appends values as they
# are published), so they are treated as "volatile" for caching purposes.
VOLATILE_CHUNKS = 2

# Retry policy for transient failures.
MAX_RETRIES = 5
BACKOFF_BASE_S = 1.0        # 1s, 2s, 4s, 8s, 16s (+ jitter)
BACKOFF_MAX_S = 30.0
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
TIMEOUT_S = (10, 60)        # (connect, read)


class ExtractError(RuntimeError):
    pass


@dataclass
class RawChunk:
    """One weekly chunk as delivered by SMARD, before any cleaning."""
    series_id: int
    chunk_start_ms: int
    points: list            # [[epoch_ms, value_or_None], ...]
    from_cache: bool


class SmardClient:
    def __init__(self, cfg: Config, use_cache: bool = True):
        self.cfg = cfg
        self.use_cache = use_cache
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "smard-pipeline/1.0 (portfolio project)"
        self.stats = {"http_requests": 0, "cache_hits": 0, "retries": 0}

    # ------------------------------------------------------------------ HTTP
    def _get_json(self, url: str) -> dict:
        """GET with exponential backoff + jitter on transient errors."""
        for attempt in range(MAX_RETRIES + 1):
            reason = None
            retry_after = None
            try:
                self.stats["http_requests"] += 1
                resp = self.session.get(url, timeout=TIMEOUT_S)
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code not in RETRYABLE_STATUS:
                    # 4xx other than 429 will not get better by retrying.
                    raise ExtractError(f"HTTP {resp.status_code} for {url}")
                reason = f"HTTP {resp.status_code}"
                retry_after = resp.headers.get("Retry-After")
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason = type(exc).__name__
            except ValueError as exc:  # truncated / invalid JSON body
                reason = f"invalid JSON ({exc})"

            if attempt == MAX_RETRIES:
                raise ExtractError(f"giving up on {url} after {MAX_RETRIES} retries: {reason}")

            delay = min(BACKOFF_MAX_S, BACKOFF_BASE_S * 2 ** attempt)
            delay += random.uniform(0, delay / 2)          # jitter: avoid synchronized retries
            if retry_after and retry_after.isdigit():      # server knows best
                delay = max(delay, float(retry_after))
            self.stats["retries"] += 1
            log.warning("%s on %s, retry %d/%d in %.1fs", reason, url, attempt + 1, MAX_RETRIES, delay)
            time.sleep(delay)
        raise AssertionError("unreachable")

    # ----------------------------------------------------------------- cache
    def _cache_dir(self, series_id: int) -> Path:
        return self.cfg.raw_dir / self.cfg.region / self.cfg.resolution / str(series_id)

    def _cached_or_fetch(self, path: Path, url: str, volatile: bool) -> tuple[dict, bool]:
        if self.use_cache and path.exists():
            age_s = time.time() - path.stat().st_mtime
            if not volatile or age_s < self.cfg.cache_ttl.total_seconds():
                self.stats["cache_hits"] += 1
                return json.loads(path.read_text(encoding="utf-8")), True

        data = self._get_json(url)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data), encoding="utf-8")
        tmp.replace(path)  # atomic: a crash never leaves a half-written cache file
        return data, False

    # ------------------------------------------------------------------- API
    def chunk_index(self, series_id: int) -> list[int]:
        r, res = self.cfg.region, self.cfg.resolution
        url = f"{BASE_URL}/{series_id}/{r}/index_{res}.json"
        data, _ = self._cached_or_fetch(self._cache_dir(series_id) / "index.json", url, volatile=True)
        return sorted(data["timestamps"])

    def chunk(self, series_id: int, chunk_start_ms: int, volatile: bool) -> RawChunk:
        r, res = self.cfg.region, self.cfg.resolution
        url = f"{BASE_URL}/{series_id}/{r}/{series_id}_{r}_{res}_{chunk_start_ms}.json"
        path = self._cache_dir(series_id) / f"chunk_{chunk_start_ms}.json"
        data, hit = self._cached_or_fetch(path, url, volatile=volatile)
        return RawChunk(series_id, chunk_start_ms, data.get("series") or [], hit)


def chunks_needed(index: list[int], since: pd.Timestamp) -> list[int]:
    """Return the chunk start timestamps that may contain points > `since`.

    Chunk i covers [index[i], index[i+1]). It is needed if it ends after `since`.
    The last chunk is open-ended and always needed.
    """
    since_ms = int(since.timestamp() * 1000)
    needed = []
    for i, start in enumerate(index):
        end = index[i + 1] if i + 1 < len(index) else None
        if end is None or end > since_ms:
            needed.append(start)
    return needed


def extract_series(client: SmardClient, series_id: int, since: pd.Timestamp) -> list[RawChunk]:
    """Fetch every chunk of one series that can hold data newer than `since`."""
    index = client.chunk_index(series_id)
    if not index:
        log.warning("series %s: index is empty", series_id)
        return []
    needed = chunks_needed(index, since)
    volatile = set(index[-VOLATILE_CHUNKS:])
    chunks = [client.chunk(series_id, ts, volatile=ts in volatile) for ts in needed]
    log.info(
        "series %s: %d/%d chunks since %s (%d from cache)",
        series_id, len(needed), len(index), since.isoformat(), sum(c.from_cache for c in chunks),
    )
    return chunks
