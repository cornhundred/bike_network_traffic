"""Share of trip-miles ridden on bike infrastructure, per month.

For each month's estimated routes (``routes.parquet``: one row per OD pair
with ``trips`` and a ``[lng, lat, ...]`` polyline), resample the polyline
every ``sample_m`` metres and classify each sample by the nearest
infrastructure kind within ``coverage_radius_m`` — the same rasterized
coverage test :mod:`bike_network_traffic.missing` uses for its GAPS layer.
Each sample contributes ``trips`` x (its along-route segment length) trip-
metres, so the result is a trip-weighted share of miles, not a share of
routes or of network length.

Kind precedence when several facilities cover a sample (highest wins):
``protected`` > ``lane`` > ``contraflow`` > ``path`` > ``shared``. Headline
figures: ``any_infra_share`` (protected + lane + contraflow + path; sharrows
do not count) and ``protected_share`` (separated infrastructure only).

Caveat: the infra snapshot is a point-in-time OSM extract (currently one
2026-12 snapshot per city). Applied to an old month, shares measure exposure
to *today's* network, not the network as it then existed — routes are
likewise estimated over today's OSM graph. Treat early-month values as "how
much of this month's demand now runs on protected lanes", not as history,
until a historical infra time series exists.
"""

from __future__ import annotations

import numpy as np

from bike_network_traffic.missing import _M_PER_DEG_LAT, _densify, _m_per_deg_lng

#: Kinds that count as bike infrastructure (sharrows excluded).
ANY_INFRA_KINDS = ("protected", "lane", "contraflow", "path")
#: Classification precedence, highest first.
KIND_PRIORITY = ("protected", "lane", "contraflow", "path", "shared")

_M_PER_MILE = 1609.344


def _empty_stats(coverage_radius_m: float, sample_m: float) -> dict:
    return {
        "total_trip_miles": 0.0,
        "by_kind_miles": {k: 0.0 for k in KIND_PRIORITY},
        "by_kind_share": {k: 0.0 for k in KIND_PRIORITY},
        "any_infra_share": 0.0,
        "protected_share": 0.0,
        "n_routes": 0,
        "coverage_radius_m": coverage_radius_m,
        "sample_m": sample_m,
    }


def compute_infra_coverage(
    routes, infra, *, coverage_radius_m: float = 25.0, sample_m: float = 20.0
):
    """Compute trip-mile shares by infrastructure kind for one month.

    ``routes``: pyarrow table with ``trips`` + ``coords`` (flat
    ``[lng, lat, ...]``) — ``routes.parquet``. ``infra``: pyarrow table with
    ``coords`` + ``kind`` — an infra snapshot. Returns a dict with
    ``total_trip_miles``, ``by_kind_miles``, ``by_kind_share``,
    ``any_infra_share``, ``protected_share``, ``n_routes`` and parameters.
    """
    coord_rows = routes.column("coords").to_pylist()
    trips_all = routes.column("trips").to_numpy()
    infra_rows = infra.column("coords").to_pylist()
    infra_kinds = infra.column("kind").to_pylist()

    lngs: list[float] = []
    lats: list[float] = []
    for row in coord_rows:
        lngs.extend(row[0::2])
        lats.extend(row[1::2])
    for row in infra_rows:
        lngs.extend(row[0::2])
        lats.extend(row[1::2])
    if not lngs:
        return _empty_stats(coverage_radius_m, sample_m)

    lng_min, lng_max = min(lngs), max(lngs)
    lat_min, lat_max = min(lats), max(lats)
    lng0, lat0 = (lng_min + lng_max) / 2.0, (lat_min + lat_max) / 2.0
    mlng = _m_per_deg_lng(lat0)

    def to_xy(row):
        return np.column_stack(
            [
                (np.asarray(row[0::2], dtype=np.float64) - lng0) * mlng,
                (np.asarray(row[1::2], dtype=np.float64) - lat0) * _M_PER_DEG_LAT,
            ]
        )

    cell = float(sample_m)
    pad = coverage_radius_m + cell
    x_lo, x_hi = (lng_min - lng0) * mlng - pad, (lng_max - lng0) * mlng + pad
    y_lo, y_hi = (lat_min - lat0) * _M_PER_DEG_LAT - pad, (lat_max - lat0) * _M_PER_DEG_LAT + pad
    grid_w = max(1, int(np.ceil((x_hi - x_lo) / cell)))
    grid_h = max(1, int(np.ceil((y_hi - y_lo) / cell)))
    grids = {k: np.zeros((grid_h, grid_w), dtype=bool) for k in KIND_PRIORITY}
    r_cells = int(np.ceil(coverage_radius_m / cell))
    disk = [
        (dy, dx)
        for dy in range(-r_cells, r_cells + 1)
        for dx in range(-r_cells, r_cells + 1)
        if dy * dy + dx * dx <= r_cells * r_cells
    ]

    def mark(grid, points_xy):
        cols = np.floor((points_xy[:, 0] - x_lo) / cell).astype(np.int64)
        rows = np.floor((points_xy[:, 1] - y_lo) / cell).astype(np.int64)
        ok = (cols >= 0) & (cols < grid_w) & (rows >= 0) & (rows < grid_h)
        cols, rows = cols[ok], rows[ok]
        for dy, dx in disk:
            rr, cc = rows + dy, cols + dx
            m = (rr >= 0) & (rr < grid_h) & (cc >= 0) & (cc < grid_w)
            grid[rr[m], cc[m]] = True

    for row, kind in zip(infra_rows, infra_kinds, strict=True):
        if kind not in grids:
            continue
        pts = to_xy(row)
        if len(pts) >= 2:
            mark(grids[kind], _densify(pts, 8.0))
        elif len(pts) == 1:
            mark(grids[kind], pts)

    miles_by_kind = {k: 0.0 for k in KIND_PRIORITY}
    total_m = 0.0
    n_routes = 0
    for row, trips in zip(coord_rows, trips_all, strict=True):
        if len(row) < 4 or int(trips) <= 0:
            continue
        pts = to_xy(row)
        if len(pts) < 2:
            continue
        cum = np.concatenate([[0.0], np.cumsum(np.hypot(*np.diff(pts, axis=0).T))])
        total = float(cum[-1])
        if total <= 0:
            continue
        n_routes += 1
        s = np.arange(0.0, total, cell)
        if s.size == 0:
            continue
        xs = np.interp(s, cum, pts[:, 0])
        ys = np.interp(s, cum, pts[:, 1])
        cols = np.clip(np.floor((xs - x_lo) / cell).astype(np.int64), 0, grid_w - 1)
        rows_idx = np.clip(np.floor((ys - y_lo) / cell).astype(np.int64), 0, grid_h - 1)
        seg_w = np.diff(np.concatenate([s, [total]]))
        kind_of = np.full(s.size, "", dtype=object)
        remaining = np.ones(s.size, dtype=bool)
        for kind in KIND_PRIORITY:
            hit = remaining & grids[kind][rows_idx, cols]
            kind_of[hit] = kind
            remaining &= ~hit
        for kind in KIND_PRIORITY:
            m = kind_of == kind
            if m.any():
                miles_by_kind[kind] += float(trips) * float(seg_w[m].sum())
        total_m += float(trips) * total

    total_miles = total_m / _M_PER_MILE
    by_kind_miles = {k: v / _M_PER_MILE for k, v in miles_by_kind.items()}
    by_kind_share = {
        k: (by_kind_miles[k] / total_miles if total_miles > 0 else 0.0) for k in KIND_PRIORITY
    }
    return {
        "total_trip_miles": round(total_miles, 1),
        "by_kind_miles": {k: round(v, 1) for k, v in by_kind_miles.items()},
        "by_kind_share": {k: round(v, 6) for k, v in by_kind_share.items()},
        "any_infra_share": round(sum(by_kind_share[k] for k in ANY_INFRA_KINDS), 6),
        "protected_share": round(by_kind_share["protected"], 6),
        "n_routes": n_routes,
        "coverage_radius_m": coverage_radius_m,
        "sample_m": sample_m,
    }
