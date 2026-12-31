"""Gaps-in-the-bike-lane-network candidate segments.

Computes, for a month, the street runs that carry heavy observed traffic but
have no mapped protected/painted bike facility near them — the widget's
bright-orange "GAPS" layer (orange is the complement of the bike-lane green:
it reads as "where the green should go"), a reproducible proxy for where new
infrastructure would help most (city proposal datasets don't exist uniformly
across cities; OSM coverage does). Hidden by default; the GAPS button shows it.

Coverage means *rideable* bike facilities: the ``protected``, ``lane``,
``contraflow`` and ``path`` kinds of :mod:`bike_network_traffic.infra`.
Shared-lane sharrows do not count — a sharrow is not protection for a
rider in the corridor. Bike-designated walk-only infrastructure (greenways,
rail-trails, NYC's West Side Bike Highway, Cambridge's Linear Park,
Somerville's Green Line Extension paths) *does* count: it is real riding
infrastructure even when it does not parallel the street it serves.

Geometry is equirectangular-projected around the data's center and coverage
is rasterized onto a coarse grid (~``sample_m`` cells), so even NYC-scale
months (hundreds of thousands of OD routes) compute in well under a minute.
Pure numpy + pyarrow — no network, no new dependencies.
"""

from __future__ import annotations

from itertools import pairwise

import numpy as np

#: Infra kinds that count as real bike coverage (protected/painted on-street
#: facilities + bike-designated paths/greenways).
COVERAGE_KINDS = ("protected", "lane", "contraflow", "path")

_M_PER_DEG_LAT = 110_574.0


def _m_per_deg_lng(lat0: float) -> float:
    return float(_M_PER_DEG_LAT * np.cos(np.radians(lat0)))


def _densify(pts: np.ndarray, step: float) -> np.ndarray:
    """Insert points along each segment so nothing longer than `step` slips by."""
    if len(pts) < 2:
        return pts
    out = [pts[0]]
    for p0, p1 in pairwise(pts):
        seg = p1 - p0
        length = float(np.hypot(seg[0], seg[1]))
        n = max(1, int(np.ceil(length / step)))
        t = np.linspace(0.0, 1.0, n + 1)[1:]
        out.append(p0 + seg * t[:, None])
    return np.vstack(out)


def _empty_candidates():
    import pyarrow as pa

    return pa.table(
        {
            "trips": pa.array([], type=pa.int32()),
            "origin": pa.array([], type=pa.string()),
            "destination": pa.array([], type=pa.string()),
            "n_pts": pa.array([], type=pa.int32()),
            "coords": pa.ListArray.from_arrays(
                pa.array([0], type=pa.int64()),
                pa.array([], type=pa.float64()),
            ),
        }
    )


def compute_missing_candidates(
    routes,
    infra,
    *,
    coverage_kinds: tuple[str, ...] = COVERAGE_KINDS,
    coverage_radius_m: float = 25.0,
    sample_m: float = 20.0,
    # Deliberately selective defaults: only the busiest OD pairs, mostly
    # uncovered, with long uncovered runs — a short, realistic list of
    # asks rather than every unprotected block.
    min_route_m: float = 300.0,
    min_uncovered_frac: float = 0.70,
    min_run_m: float = 200.0,
    vol_percentile: float = 95.0,
    min_trips: int = 50,
    max_runs: int = 500,
    dedupe_m: float = 100.0,
):
    """Find high-traffic street runs with no protected/painted bike coverage.

    Parameters
    ----------
    routes
        pyarrow table with ``origin``, ``destination``, ``trips`` and
        ``coords`` columns — exactly the month sidecar's ``routes.parquet``
        schema (``coords`` = flat ``[lng, lat, lng, lat, ...]`` per row).
    infra
        pyarrow table with ``coords`` (flat per way) + ``kind`` columns —
        the infra snapshot's schema.
    coverage_radius_m
        A sample point counts as covered when any coverage-kind way passes
        within this distance.
    sample_m
        Resample spacing along each route polyline (also the grid cell).
    min_uncovered_frac
        Minimum fraction of a route's samples that must be uncovered.
    min_run_m
        Uncovered runs shorter than this are dropped (parking-lane noise).
    vol_percentile
        Only routes with ``trips`` >= this percentile of all routes are
        considered (``min_trips`` floors the threshold).
    dedupe_m
        Greedy cross-OD dedupe radius: a kept run suppresses later (lower-
        trips) runs whose midpoint/ends land within this distance.

    Returns
    -------
    (table, stats)
        ``table`` — pyarrow table ``{trips, origin, destination, n_pts,
        coords}`` (same coords encoding as routes.parquet), trips-descending.
        ``stats`` — dict with scan/threshold/run counters for logging.
    """
    import pyarrow as pa

    trips_all = routes.column("trips").to_numpy()
    threshold = max(float(min_trips), float(np.percentile(trips_all, vol_percentile)))
    sel = np.nonzero(trips_all >= threshold)[0]

    # Bounds from the selected routes + all coverage infra (the grid must
    # span both; a coverage way outside the route bounds is harmless).
    coord_rows = routes.column("coords").to_pylist()
    infra_rows = infra.column("coords").to_pylist()
    infra_kinds = infra.column("kind").to_pylist()
    origins_all = routes.column("origin").to_pylist()
    dests_all = routes.column("destination").to_pylist()

    lngs: list[float] = []
    lats: list[float] = []
    for i in sel:
        row = coord_rows[int(i)]
        lngs.extend(row[0::2])
        lats.extend(row[1::2])
    for row, kind in zip(infra_rows, infra_kinds, strict=True):
        if kind in coverage_kinds:
            lngs.extend(row[0::2])
            lats.extend(row[1::2])
    if not lngs:
        return _empty_candidates(), {"scanned": 0, "threshold": threshold, "runs": 0, "km": 0.0}

    lng_min, lng_max = min(lngs), max(lngs)
    lat_min, lat_max = min(lats), max(lats)
    lng0 = (lng_min + lng_max) / 2.0
    lat0 = (lat_min + lat_max) / 2.0
    mlng = _m_per_deg_lng(lat0)

    def to_xy(row):
        x = (np.asarray(row[0::2], dtype=np.float64) - lng0) * mlng
        y = (np.asarray(row[1::2], dtype=np.float64) - lat0) * _M_PER_DEG_LAT
        return np.column_stack([x, y])

    # ---- Rasterize the coverage grid -------------------------------------
    cell = float(sample_m)
    pad = coverage_radius_m + cell
    x_lo = (lng_min - lng0) * mlng - pad
    x_hi = (lng_max - lng0) * mlng + pad
    y_lo = (lat_min - lat0) * _M_PER_DEG_LAT - pad
    y_hi = (lat_max - lat0) * _M_PER_DEG_LAT + pad
    grid_w = max(1, int(np.ceil((x_hi - x_lo) / cell)))
    grid_h = max(1, int(np.ceil((y_hi - y_lo) / cell)))
    coverage = np.zeros((grid_h, grid_w), dtype=bool)

    r_cells = int(np.ceil(coverage_radius_m / cell))
    disk = [
        (dy, dx)
        for dy in range(-r_cells, r_cells + 1)
        for dx in range(-r_cells, r_cells + 1)
        if dy * dy + dx * dx <= r_cells * r_cells
    ]

    def mark(points_xy: np.ndarray) -> None:
        cols = np.floor((points_xy[:, 0] - x_lo) / cell).astype(np.int64)
        rows = np.floor((points_xy[:, 1] - y_lo) / cell).astype(np.int64)
        ok = (cols >= 0) & (cols < grid_w) & (rows >= 0) & (rows < grid_h)
        cols, rows = cols[ok], rows[ok]
        for dy, dx in disk:
            rr = rows + dy
            cc = cols + dx
            m = (rr >= 0) & (rr < grid_h) & (cc >= 0) & (cc < grid_w)
            coverage[rr[m], cc[m]] = True

    for row, kind in zip(infra_rows, infra_kinds, strict=True):
        if kind not in coverage_kinds:
            continue
        pts = to_xy(row)
        if len(pts) >= 2:
            mark(_densify(pts, 8.0))
        elif len(pts) == 1:
            mark(pts)

    # ---- Scan high-traffic routes for uncovered runs ----------------------
    min_run_cells = max(1, int(np.ceil(min_run_m / cell)))
    candidates: list[dict] = []
    scanned = 0
    for i in sel:
        i = int(i)
        row = coord_rows[i]
        if len(row) < 4:
            continue
        pts = to_xy(row)
        if len(pts) < 2:
            continue
        seg = np.diff(pts, axis=0)
        seg_len = np.hypot(seg[:, 0], seg[:, 1])
        cum = np.concatenate([[0.0], np.cumsum(seg_len)])
        total = float(cum[-1])
        if total < min_route_m:
            continue
        scanned += 1
        s = np.arange(0.0, total, cell)
        if s.size < 2:
            continue
        # Resampled points lie ON the original polyline (linear interpolation
        # along its segments), so a run of them reads as the street itself.
        xs = np.interp(s, cum, pts[:, 0])
        ys = np.interp(s, cum, pts[:, 1])
        cols = np.floor((xs - x_lo) / cell).astype(np.int64)
        rows = np.floor((ys - y_lo) / cell).astype(np.int64)
        np.clip(cols, 0, grid_w - 1, out=cols)
        np.clip(rows, 0, grid_h - 1, out=rows)
        uncovered = ~coverage[rows, cols]
        if uncovered.mean() < min_uncovered_frac:
            continue
        # Contiguous uncovered runs (in sample cells).
        change = np.nonzero(np.diff(uncovered.astype(np.int8)))[0]
        starts = np.concatenate([[0], change + 1])
        ends = np.concatenate([change + 1, [uncovered.size]])
        trips = int(trips_all[i])
        origin = str(origins_all[i])
        destination = str(dests_all[i])
        for a, b in zip(starts, ends, strict=True):
            if not uncovered[a] or (b - a) < min_run_cells:
                continue
            candidates.append(
                {
                    "trips": trips,
                    "origin": origin,
                    "destination": destination,
                    "lng": lng0 + xs[a:b] / mlng,
                    "lat": lat0 + ys[a:b] / _M_PER_DEG_LAT,
                }
            )

    # ---- Greedy dedupe (busiest wins), then cap ----------------------------
    candidates.sort(key=lambda c: -c["trips"])
    buckets: dict[tuple[int, int], list[tuple[float, float]]] = {}
    kept: list[dict] = []
    dedupe_cell = max(1.0, dedupe_m)
    r2 = dedupe_m * dedupe_m

    def anchors_of(cand):
        mid = len(cand["lng"]) // 2
        return [
            (float(cand["lng"][0]), float(cand["lat"][0])),
            (float(cand["lng"][mid]), float(cand["lat"][mid])),
            (float(cand["lng"][-1]), float(cand["lat"][-1])),
        ]

    def cell_of(ax, ay):
        cx = int(np.floor(((ax - lng0) * mlng - x_lo) / dedupe_cell))
        cy = int(np.floor(((ay - lat0) * _M_PER_DEG_LAT - y_lo) / dedupe_cell))
        return cx, cy

    for cand in candidates:
        anchors = anchors_of(cand)
        clash = False
        for ax, ay in anchors:
            cx, cy = cell_of(ax, ay)
            for dy in (-1, 0, 1):
                for dx in (-1, 0, 1):
                    for px, py in buckets.get((cx + dx, cy + dy), ()):
                        ddx = (ax - px) * mlng
                        ddy = (ay - py) * _M_PER_DEG_LAT
                        if ddx * ddx + ddy * ddy <= r2:
                            clash = True
                            break
                    if clash:
                        break
                if clash:
                    break
            if clash:
                break
        if clash:
            continue
        kept.append(cand)
        for ax, ay in anchors:
            buckets.setdefault(cell_of(ax, ay), []).append((ax, ay))
        if len(kept) >= max_runs:
            break

    # ---- Build the output table (routes.parquet coords encoding) ----------
    if not kept:
        return _empty_candidates(), {
            "scanned": scanned,
            "threshold": threshold,
            "runs": 0,
            "km": 0.0,
        }
    trip_arr = np.asarray([c["trips"] for c in kept], dtype=np.int32)
    n_pts = np.asarray([len(c["lng"]) for c in kept], dtype=np.int32)
    flat: list[float] = []
    offsets = [0]
    for c in kept:
        for lng, lat in zip(c["lng"], c["lat"], strict=True):
            flat.append(float(lng))
            flat.append(float(lat))
        offsets.append(len(flat))
    table = pa.table(
        {
            "trips": pa.array(trip_arr),
            "origin": pa.array([c["origin"] for c in kept]),
            "destination": pa.array([c["destination"] for c in kept]),
            "n_pts": pa.array(n_pts),
            "coords": pa.ListArray.from_arrays(
                pa.array(offsets, type=pa.int64()),
                pa.array(flat, type=pa.float64()),
            ),
        }
    )
    km = (
        sum(
            float(np.hypot(np.diff(c["lng"]) * mlng, np.diff(c["lat"]) * _M_PER_DEG_LAT).sum())
            for c in kept
        )
        / 1000.0
    )
    return table, {
        "scanned": scanned,
        "threshold": threshold,
        "runs": len(kept),
        "km": km,
    }
