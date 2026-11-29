"""Catalogue of SMARD series ("filters") this pipeline loads.

Plausibility bounds are in MW (average power over the interval), so the same
bounds work for hourly and quarter-hourly data. They are deliberately generous
-- roughly installed capacity in Germany plus headroom -- so they catch unit
errors, sign flips and garbage, not merely unusual days.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Series:
    series_id: int
    name_de: str
    name_en: str
    category: str       # generation | consumption
    source_group: str   # renewable | conventional | storage | load
    min_mw: float
    max_mw: float


SERIES: list[Series] = [
    # --- Generation (Stromerzeugung) ---
    Series(1223, "Braunkohle", "Lignite", "generation", "conventional", 0, 25_000),
    Series(1224, "Kernenergie", "Nuclear", "generation", "conventional", 0, 25_000),
    Series(1225, "Wind Offshore", "Wind offshore", "generation", "renewable", 0, 15_000),
    Series(1226, "Wasserkraft", "Hydro", "generation", "renewable", 0, 8_000),
    Series(1227, "Sonstige Konventionelle", "Other conventional", "generation", "conventional", 0, 15_000),
    Series(1228, "Sonstige Erneuerbare", "Other renewable", "generation", "renewable", 0, 5_000),
    Series(4066, "Biomasse", "Biomass", "generation", "renewable", 0, 12_000),
    Series(4067, "Wind Onshore", "Wind onshore", "generation", "renewable", 0, 75_000),
    Series(4068, "Photovoltaik", "Solar PV", "generation", "renewable", 0, 120_000),
    Series(4069, "Steinkohle", "Hard coal", "generation", "conventional", 0, 30_000),
    Series(4070, "Pumpspeicher", "Pumped storage (generation)", "generation", "storage", 0, 12_000),
    Series(4071, "Erdgas", "Natural gas", "generation", "conventional", 0, 40_000),
    # --- Consumption (Stromverbrauch) ---
    Series(410, "Gesamt (Netzlast)", "Total load", "consumption", "load", 20_000, 100_000),
    # Residual load = load minus wind & solar; legitimately negative on sunny, windy days.
    Series(4359, "Residuallast", "Residual load", "consumption", "load", -60_000, 100_000),
    Series(4387, "Pumpspeicher", "Pumped storage (consumption)", "consumption", "storage", 0, 12_000),
]

SERIES_BY_ID = {s.series_id: s for s in SERIES}
