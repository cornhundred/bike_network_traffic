"""Proposed new-station locations: high-demand cells far from any station.

Complements :mod:`bike_network_traffic.missing` (bike-lane GAPS, drawn
orange): where a *station* might be missing, not a lane. A cell is a
candidate only when both conditions hold:

1. **Demand** — the cell carries top-percentile observed demand:
   route polylines are resampled every ``sample_m`` and each sample
   contributes its OD pair's ``trips``, so cell demand is a proxy for
   trip-miles through the cell. Only cells at/above
   ``demand_percentile`` of non-zero cell demands qualify.
2. **Station gap** — the nearest existing station is at least
   ``min_station_m`` away.

Candidates are then picked greedily, busiest first, with
``min_separation_m`` between proposed sites, capped at ``max_sites`` —
deliberately selective: a handful of plausible, demand-backed sites
per month, not a scatter of speculative dots. The result is a
proposal, not a siting study: it says nothing about land use, power,
shelter, or operations, and demand here is *observed* trips on
*routed* paths, so places riders cannot reach may be under-counted.

Pure numpy + pyarrow — no network, no new dependencies.
"""

from __future__ import annotations

import numpy as np

_M_PER_DEG_LAT = 110_574.0


def _m_per_deg_lng(lat0: float) -> float:
    return float(_M_PER_DEG_LAT * np.cos(np.radians(lat0)))


def compute_station_gaps(
    routes,
    stations,
    *,
    sample_m: float = 20.0,
    cell_m: float = 100.0,
    min_station_m: float = 400.0,
    min_separation_m: float = 500.0,
    demand_percentile: float = 95.0,
    max_sites: int = 12,
):
    """Find proposed new-station sites from route demand + station sparsity.

    ``routes``: pyarrow table with ``trips`` and ``coords`` (flat
    ``[lng, lat, ...]`` per row) — ``routes.parquet``.
    ``stations``: pyarrow table with ``station_name``, ``lat``, ``lng``
    — ``stations.parquet``.

    Returns ``(table, stats)``: ``table`` has ``lng``, ``lat``,
    ``demand`` (trip-weighted sample count), ``nearest_m`` and
    ``nearest_station``, demand-descending. ``stats`` carries the
    demand threshold and counters for logging.
    """
    import pyarrow as pa

    def _empty():
        return pa.table(
            {
                "lng": pa.array([], type=pa.float64()),
                "lat": pa.array([], type=pa.float64()),
                "demand": pa.array([], type=pa.float64()),
                "nearest_m": pa.array([], type=pa.float64()),
                "nearest_station": pa.array([], type=pa.string()),
            }
        )

    coord_rows = routes.column("coords").to_pylist()
    trips_all = routes.column("trips").to_numpy()
    station_names = stations.column("station_name").to_pylist()
    station_lats = np.asarray(stations.column("lat").to_numpy(), dtype=np.float64)
    station_lngs = np.asarray(stations.column("lng").to_numpy(), dtype=np.float64)
    if not coord_rows or len(station_names) == 0:
        return _empty(), {"threshold": 0.0, "cells": 0, "sites": 0}


    lngs: list[float] = []
    lats: list[float] = []
    for row in coord_rows:
        lngs.extend(row[0::2])
        lats.extend(row[1::2])
    lngs.extend(station_lngs.tolist())
    lats.extend(station_lats.tolist())
    lng_min, lng_max, lat_min, lat_max = min(lngs), max(lngs), min(lats), max(lats)
    lng0, lat0 = (lng_min + lng_max) / 2.0, (lat_min + lat_max) / 2.0
    mlng = _m_per_deg_lng(lat0)

    def to_xy(lng, lat):
        return (np.asarray(lng, dtype=np.float64) - lng0) * mlng, (
            np.asarray(lat, dtype=np.float64) - lat0
        ) * _M_PER_DEG_LAT

    sx, sy = to_xy(station_lngs, station_lats)
    grid_w = max(1, int(np.ceil((lng_max - lng_min) * mlng / cell_m)))
    grid_h = max(1, int(np.ceil((lat_max - lat_min) * _M_PER_DEG_LAT / cell_m)))
    demand = np.zeros((grid_h, grid_w), dtype=np.float64)

    for row, trips in zip(coord_rows, trips_all, strict=True):
        if len(row) < 4 or int(trips) <= 0:
            continue
        xs, ys = to_xy(np.asarray(row[0::2]), np.asarray(row[1::2]))
        seg = np.hypot(np.diff(xs), np.diff(ys))
        cum = np.concatenate([[0.0], np.cumsum(seg)])
        total = float(cum[-1])
        if total <= 0:
            continue
        s = np.arange(0.0, total, sample_m)
        if s.size == 0:
            continue
        px = np.interp(s, cum, xs)
        py = np.interp(s, cum, ys)
        cols = np.clip(np.floor((px - (lng_min - lng0) * mlng) / cell_m).astype(np.int64), 0, grid_w - 1)
        rows = np.clip(np.floor((py - (lat_min - lat0) * _M_PER_DEG_LAT) / cell_m).astype(np.int64), 0, grid_h - 1)
        np.add.at(demand, (rows, cols), float(trips))

    nonzero = demand[demand > 0]
    if nonzero.size == 0:
        return _empty(), {"threshold": 0.0, "cells": 0, "sites": 0}
    threshold = float(np.percentile(nonzero, demand_percentile))

    picked: list[dict] = []
    order = sorted(
        ((float(demand[r, c]), r, c) for r in range(grid_h) for c in range(grid_w) if demand[r, c] >= threshold),
        key=lambda t: -t[0],
    )
    picked_xy: list[tuple[float, float]] = []
    for dem, r, c in order:
        cx = (lng_min - lng0) * mlng + (c + 0.5) * cell_m
        cy = (lat_min - lat0) * _M_PER_DEG_LAT + (r + 0.5) * cell_m
        if any((cx - px) ** 2 + (cy - py) ** 2 < min_separation_m**2 for px, py in picked_xy):
            continue
        d2 = (sx - cx) ** 2 + (sy - cy) ** 2
        nearest = int(np.argmin(d2))
        nearest_m = float(np.sqrt(d2[nearest]))
        if nearest_m < min_station_m:
            continue
        picked.append(
            {
                "lng": float(lng0 + cx / mlng),
                "lat": float(lat0 + cy / _M_PER_DEG_LAT),
                "demand": float(dem),
                "nearest_m": nearest_m,
                "nearest_station": str(station_names[nearest]),
            }
        )
        picked_xy.append((cx, cy))
        if len(picked) >= max_sites:
            break

    table = pa.table(
        {
            "lng": pa.array([p["lng"] for p in picked], type=pa.float64()),
            "lat": pa.array([p["lat"] for p in picked], type=pa.float64()),
            "demand": pa.array([p["demand"] for p in picked], type=pa.float64()),
            "nearest_m": pa.array([p["nearest_m"] for p in picked], type=pa.float64()),
            "nearest_station": pa.array([p["nearest_station"] for p in picked], type=pa.string()),
        }
    )
    return table, {
        "threshold": threshold,
        "cells": int(nonzero.size),
        "sites": len(picked),
    }

