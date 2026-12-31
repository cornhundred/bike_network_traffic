"""Per-cluster alpha-shape neighborhoods for the bike flow map widget.

Neighborhoods are a single hierarchical cut of the station dendrogram
at 260 clusters (``DEFAULT_NBHD_COUNT``; see
``compute_nbhd_resolutions`` for the full calculation: one celldega
cosine/average clustering pass, ``fcluster`` cut at 260, alpha shapes
at a constant ``FIXED_NBHD_ALPHA_MILES`` radius). Packages the
resulting polygons into a compact, JSON-friendly format that the
``BikeFlowMapWidget`` can render as a layer beneath the stations.

Rings carry geographic coordinates only — the paired UMAP-space coords
(the old Spatial<->UMAP morph support) were removed along with the slider.

Wire format (one dict, sent as a single anywidget traitlet)::

    {
      "levels_miles": [r0, r1, ..., r9],   # 10 floats, log-spaced
      "polygons": [
        {
          "cluster_id": int,                # matches stations[*].cluster_id
          "by_level": [                     # one entry per level
            [                               # polygons for this level
              {
                "geo": [outer_ring, hole1, ...],   # each ring: [[lng,lat], ...]
              },
              ...
            ],
            ...
          ]
        },
        ...
      ]
    }

A "level" is the *inverse alpha radius* in miles; smaller = tighter / more
detailed concave hull, larger = closer to the convex hull. Set with
``BikeFlowMapWidget.alpha_index`` (0..len(levels_miles)-1).
"""

from __future__ import annotations

import math
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import numpy as np
    import pandas as pd

__all__ = [
    "DEFAULT_LEVELS_MILES",
    "DEFAULT_NBHD_COUNT",
    "DEFAULT_NBHD_RESOLUTIONS",
    "FIXED_NBHD_ALPHA_MILES",
    "compute_cluster_alpha_shapes",
    "compute_cluster_color_list",
    "compute_cluster_names",
    "compute_nbhd_resolutions",
]

# Log-spaced from 0.05 mi (~80m, block-scale) to 5 mi (cross-borough).
# 10 levels — coarse-grained enough that the slider feels responsive.
DEFAULT_LEVELS_MILES: tuple[float, ...] = (
    0.05,
    0.084,
    0.140,
    0.236,
    0.395,
    0.663,
    1.114,
    1.870,
    3.140,
    5.0,
)

_MILES_TO_METERS = 1609.344

# The neighborhood definition is a single, granular hierarchical cut:
# the station dendrogram cut at 260 clusters (the finest stop the old
# "NBHD size" slider offered; the slider was dropped, so the widget
# always draws this one). 260 is a cluster *count*, not a size in
# miles — the alpha-shape radius stays constant (FIXED_NBHD_ALPHA_MILES
# below); only the grouping is fine-grained. Callers can still pass an
# explicit ``resolutions`` list to compute_nbhd_resolutions, but the
# default ships exactly one payload, so config.json stays small.
DEFAULT_NBHD_COUNT = 260
DEFAULT_NBHD_RESOLUTIONS: tuple[int, ...] = (DEFAULT_NBHD_COUNT,)

# The alpha-shape radius stays CONSTANT across resolutions (the widget's old
# alpha-level slider was removed; index 6 of DEFAULT_LEVELS_MILES — ~1.1 mi —
# is the default the single-resolution layer has always shipped at). The
# resolution slider changes *how stations group*, never the hull smoothness.
FIXED_NBHD_ALPHA_MILES: float = DEFAULT_LEVELS_MILES[6]

# Alpha shapes at/above this radius converge to the convex hull, so an empty
# alpha shape there is safely replaced by the hull (see
# compute_cluster_alpha_shapes). Below it an empty shape means "no meaningful
# fine-scale boundary" and is left empty rather than faked.
HULL_FALLBACK_MIN_MILES = 0.5


def _local_meters_projector(
    center_lng: float, center_lat: float
) -> tuple[callable, callable, float, float]:
    """Return ``(forward, inverse, mx_per_deg_lng, my_per_deg_lat)`` for a local
    equirectangular projection centered at ``(center_lng, center_lat)``.

    Accurate to ~0.5% over a city-scale extent (~30km), which is plenty for
    visualization-grade alpha shapes. ``forward(lng, lat) -> (x_m, y_m)`` and
    ``inverse(x_m, y_m) -> (lng, lat)``.
    """
    R = 6_371_000.0  # earth mean radius, meters
    cos_lat = math.cos(math.radians(center_lat))
    mx_per_deg_lng = math.radians(1.0) * R * cos_lat
    my_per_deg_lat = math.radians(1.0) * R

    def forward(lng: float, lat: float) -> tuple[float, float]:
        return ((lng - center_lng) * mx_per_deg_lng, (lat - center_lat) * my_per_deg_lat)

    def inverse(x: float, y: float) -> tuple[float, float]:
        return (center_lng + x / mx_per_deg_lng, center_lat + y / my_per_deg_lat)

    return forward, inverse, mx_per_deg_lng, my_per_deg_lat


def _ring_to_compact(ring, lookup, precision: int, inverse=None) -> list:
    """Map projected-meter ring vertices back to geographic coord arrays."""
    geo = []
    for x, y in ring:
        key = (round(float(x), 2), round(float(y), 2))
        info = lookup.get(key)
        if info is None:
            # Vertex didn't come from an input station (e.g. a convex-hull
            # fallback vertex). Inverse-project it back to lng/lat so the ring
            # stays in geographic coordinates rather than meters.
            if inverse is not None:
                lng, lat = inverse(float(x), float(y))
            else:
                lng, lat = float(x), float(y)
        else:
            lng, lat = info
        geo.append([round(lng, precision), round(lat, precision)])
    return geo


def _convex_hull_ring(pts):
    """Andrew monotone-chain convex hull of Nx2 meter coords -> closed ring.

    Returns ``None`` for degenerate inputs (<3 points or all collinear, where
    the hull has no area). Vertices are a subset of the input points, so
    ``_ring_to_compact``'s coord lookup resolves them back to lng/lat.
    """
    points = sorted({(float(x), float(y)) for x, y in pts})
    if len(points) < 3:
        return None

    def cross(o, a, b):
        return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])

    lower: list = []
    for p in points:
        while len(lower) >= 2 and cross(lower[-2], lower[-1], p) <= 0:
            lower.pop()
        lower.append(p)
    upper: list = []
    for p in reversed(points):
        while len(upper) >= 2 and cross(upper[-2], upper[-1], p) <= 0:
            upper.pop()
        upper.append(p)
    ring = lower[:-1] + upper[:-1]
    if len(ring) < 3:  # collinear: zero-area hull
        return None
    ring.append(ring[0])  # close it
    return ring


# Generic tokens that never identify a neighborhood on their own. A gram made
# entirely of these is rejected as a name candidate.
_NAME_STOPWORDS = frozenset(
    """
    station st street at the of and via stop cutoff hub terminal transit
    boston chicago new york city nyc dc mass ave blvd rd dr ln ct pl way
    n s e w nw ne sw se northeast northwest southeast southwest
    north south east west upper lower old new public rack depot parking lot
    garage shared classic electric bcik divvy citi bluebikes
    """.split()
)

# Function words that *dangle* at the edges of an intersection-style name
# ("Tremont St at", "at Minuteman Bikeway"). Only these are trimmed from a
# gram's ends — street-type words (st/ave/blvd) are part of the name's identity
# and are deliberately NOT trimmed, so "Tremont St" survives, not "Tremont".
_NAME_TRIM_WORDS = frozenset(
    """at of the and via a an in on near by for to from de las el la""".split()
)


def _is_valid_name(gram) -> bool:
    """Reject degenerate single-token names (single letters, bare numbers).

    Multi-word grams are always acceptable; a one-word name must be a real
    word (>=3 chars, not all digits) so we never label a neighborhood "T",
    "E", or "34".
    """
    if len(gram) >= 2:
        return True
    tok = gram[0]
    return len(tok) >= 3 and not tok.isdigit()


def _name_is_degenerate(name: str) -> bool:
    """String form of :func:`_is_valid_name` — True for lone letter/number names."""
    toks = str(name).split()
    return len(toks) == 1 and (len(toks[0]) < 3 or toks[0].isdigit())


def _name_segments(raw) -> list[str]:
    """Split a station name into segments on separators like ``&``, ``-``, ``/``.

    Spaces are kept *within* a segment, so "Damen Ave & St Paul Ave" yields
    ["Damen Ave", "St Paul Ave"] and n-grams never span the ``&``.
    """
    return [s.strip() for s in re.split(r"[^A-Za-z0-9 ]+", str(raw)) if s.strip()]


def _cluster_name_from_station_names(station_names) -> str | None:
    """Derive a neighborhood name from a cluster's station names.

    Scores contiguous word n-grams (1-3 words, built *within* each separator-
    delimited segment so they never span an "&"/"-", stopword-only grams
    rejected) by how many of the cluster's stations contain them, with a length
    bonus so "Brooklyn Bridge" beats "Brooklyn" at equal frequency. Returns the
    winning gram in its **original casing** (so ordinals like "133rd St" stay
    correct), or None when no gram appears in >=2 stations.
    """
    grams: dict[tuple[str, ...], int] = {}
    casing: dict[tuple[str, ...], tuple[str, ...]] = {}
    for raw in station_names:
        seen = set()
        for seg in _name_segments(raw):
            orig_words = seg.split()
            words = [w.lower() for w in orig_words]
            for n in (1, 2, 3):
                for i in range(len(words) - n + 1):
                    # Trim leading/trailing *function words* only, so "Tremont
                    # St at" -> "Tremont St" and "at Minuteman Bikeway" ->
                    # "Minuteman Bikeway", while street words (st/ave) survive.
                    lo, hi = i, i + n
                    while lo < hi and words[lo] in _NAME_TRIM_WORDS:
                        lo += 1
                    while hi > lo and words[hi - 1] in _NAME_TRIM_WORDS:
                        hi -= 1
                    if lo >= hi:
                        continue
                    gram = tuple(words[lo:hi])
                    # Reject grams that are entirely generic ("Ave St", "St").
                    if all(w in _NAME_STOPWORDS for w in gram) or gram in seen:
                        continue
                    seen.add(gram)
                    grams[gram] = grams.get(gram, 0) + 1
                    if gram not in casing:
                        casing[gram] = tuple(orig_words[lo:hi])
    # Require the gram to be shared by >=2 stations and not degenerate (a lone
    # letter or number); prefer higher count, then longer (more specific) grams.
    candidates = [(g, c) for g, c in grams.items() if c >= 2 and _is_valid_name(g)]
    if not candidates:
        return None
    best_gram = max(candidates, key=lambda gc: (gc[1] * (1 + 0.75 * (len(gc[0]) - 1)), gc[0]))[0]
    return " ".join(casing[best_gram])


def _first_meaningful_segment(raw) -> str:
    """First segment of a station name that contains a non-stopword token.

    Used for the generic fallback name; preserves original casing.
    """
    segments = _name_segments(raw)
    if not segments:
        return ""
    for seg in segments:
        if any(w not in _NAME_STOPWORDS for w in seg.lower().split()):
            return seg
    return segments[0]


def _ref_names_for_clusters(
    df: pd.DataFrame, refs: list[dict], max_dist_m: float = 2500.0
) -> dict[int, str]:
    """Name clusters from official neighborhood reference points.

    Each station is assigned to the nearest reference neighborhood within
    ``max_dist_m`` (equirectangular meters approximation); a cluster takes
    the reference covering most of its stations (ties -> smaller mean
    distance, then alphabetical for determinism). Returns ``{}`` when no
    refs are given. ``refs`` entries need ``name``/``lat``/``lng`` keys (the
    format produced by ``scripts/fetch_neighborhood_refs.py``).
    """
    import numpy as np

    if not refs:
        return {}
    rlat = np.array([float(r["lat"]) for r in refs])
    rlng = np.array([float(r["lng"]) for r in refs])
    rname = [str(r["name"]) for r in refs]

    slat = df["lat"].to_numpy(float)
    slng = df["lng"].to_numpy(float)
    klat = np.cos(np.radians(slat))[:, None] * 111.320  # deg lng -> km
    dx = (slng[:, None] - rlng[None, :]) * klat
    dy = (slat[:, None] - rlat[None, :]) * 110.574
    dist = np.hypot(dx, dy) * 1000.0  # meters

    nearest = dist.argmin(axis=1)
    nearest_d = dist.min(axis=1)
    within = nearest_d <= max_dist_m

    out: dict[int, str] = {}
    cid_arr = df["cluster_id"].to_numpy()
    for cid in np.unique(cid_arr[within]):
        sel = np.nonzero(within & (cid_arr == cid))[0]
        counts: dict[str, list[float]] = {}
        for idx in sel:
            counts.setdefault(rname[int(nearest[idx])], []).append(float(nearest_d[idx]))
        winner = min(
            counts.items(),
            key=lambda kv: (-len(kv[1]), sum(kv[1]) / len(kv[1]), kv[0]),
        )
        out[int(cid)] = winner[0]
    return out


def compute_cluster_names(
    stations: pd.DataFrame,
    cluster_map: dict[str, int],
    neighborhood_refs: list[dict] | None = None,
) -> dict[int, str]:
    """Human-readable name per cluster.

    Naming cascade, best source first:

    1. **Official reference neighborhoods** (``neighborhood_refs`` — the
       name/lat/lng lists produced by ``scripts/fetch_neighborhood_refs.py``
       from NYC's official NTAs, DC's Neighborhood Clusters, and curated
       Greater Boston / Chicago lists). A cluster takes the reference whose
       point covers most of its stations.
    2. **Station-name n-grams** shared by the cluster's stations (see
       :func:`_cluster_name_from_station_names`) — e.g. "Tremont St".
    3. **Centroid fallback**: the most central station's first meaningful
       segment, skipped when degenerate (lone letter/number).

    Returns ``{cluster_id: name}`` for clusters that earn a name. Names are
    deduplicated: when two clusters derive the same name, the later one
    falls through to the next source so the map never shows two identically-
    labeled neighborhoods. Shipped to the widget as
    ``cluster_polygons["names"]`` and shown on polygon hover.
    """
    import numpy as np

    df = stations[["station_name", "lat", "lng"]].dropna()
    df = df.assign(cluster_id=df["station_name"].astype(str).map(cluster_map).fillna(0).astype(int))
    df = df[df["cluster_id"] > 0]

    ref_names = _ref_names_for_clusters(df, neighborhood_refs or [])

    # Cluster centroid, for the "most central station" fallback name.
    centroids = df.groupby("cluster_id")[["lat", "lng"]].mean()

    names: dict[int, str] = {}
    used: set[str] = set()
    # Process larger clusters first so the most obvious names claim the label.
    for cid, sub in sorted(df.groupby("cluster_id"), key=lambda kv: -len(kv[1])):
        cid = int(cid)
        station_names = [str(s) for s in sub["station_name"]]
        name = ref_names.get(cid)
        if name is None or name in used:
            name = _cluster_name_from_station_names(station_names)
        if name is None or name in used:
            # Fallback: the station closest to the cluster centroid, using its
            # first meaningful segment (original casing preserved).
            c = centroids.loc[cid]
            d = (sub["lat"] - c["lat"]) ** 2 + (sub["lng"] - c["lng"]) ** 2
            closest = str(sub.iloc[int(np.argmin(d.to_numpy()))]["station_name"])
            name = _first_meaningful_segment(closest)
            if not name or name in used or _name_is_degenerate(name):
                continue
        used.add(name)
        names[cid] = name
    return names


def _srgb_to_lab(rgb):
    """sRGB (0-255 per channel) -> CIE L*a*b* (D65), for perceptual distance."""

    def _lin(c):
        c = c / 255.0
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4

    r, g, b = _lin(rgb[0]), _lin(rgb[1]), _lin(rgb[2])
    x = (r * 0.4124564 + g * 0.3575761 + b * 0.1804375) / 0.95047
    y = (r * 0.2126729 + g * 0.7151522 + b * 0.0721750) / 1.0
    z = (r * 0.0193339 + g * 0.1191920 + b * 0.9503041) / 1.08883

    def _f(t):
        return t ** (1.0 / 3.0) if t > 0.008856 else 7.787 * t + 16.0 / 116.0

    fx, fy, fz = _f(x), _f(y), _f(z)
    return [116.0 * fy - 16.0, 500.0 * (fx - fy), 200.0 * (fy - fz)]


def _lab_dist(a, b):
    return ((a[0] - b[0]) ** 2 + (a[1] - b[1]) ** 2 + (a[2] - b[2]) ** 2) ** 0.5


def compute_cluster_color_list(
    stations: pd.DataFrame,
    cluster_map: dict[str, int],
    palette_rgb,
    *,
    adjacency_m: float = 300.0,
):
    """Adjacency-aware per-cluster colors, indexed by ``cluster_id - 1``.

    Returns an ``[r, g, b]`` list of length ``max(cluster_id)`` so the widget's
    ``palette[(id - 1) % len]`` lookup resolves each cluster to *its own* color
    (no wraparound once ``len == max_id``) — the map, station dots, ride dots
    and (via the matching ``cat_colors``) the clustergram all agree.

    Instead of the old geography-blind ``palette[id % 42]`` — which handed
    Boston's Kendall Square (id 41) and South End (id 64) two near-identical
    pinks — clusters whose stations sit within ``adjacency_m`` meters are
    treated as neighboring districts and assigned the most perceptually
    distinct palette pair (CIE L*a*b* distance), so boundaries read clearly.
    A rarity tiebreak spreads colors globally, keeping far-apart districts from
    colliding on look-alike hues too. Larger districts are colored first so the
    neighborhoods you see most get the strongest contrast.

    Falls back to the plain cycling palette when there is nothing clustered.
    """

    pal = [[int(v) for v in c] for c in (palette_rgb or [])]
    df = stations[["station_name", "lat", "lng"]].dropna()
    df = df.assign(cid=df["station_name"].astype(str).map(cluster_map).fillna(0).astype(int))
    df = df[df["cid"] > 0]
    max_cid = int(df["cid"].max()) if len(df) else 0
    if max_cid <= 0 or not pal:
        base = pal or [[0, 0, 0]]
        return [list(base[(c - 1) % len(base)]) for c in range(1, max(max_cid, 1) + 1)]

    # Local equirectangular meter frame for the adjacency threshold.
    clng, clat = float(df["lng"].mean()), float(df["lat"].mean())
    mx = 111320.0 * math.cos(math.radians(clat))
    my = 110540.0
    xs = (df["lng"].to_numpy(dtype=float) - clng) * mx
    ys = (df["lat"].to_numpy(dtype=float) - clat) * my
    cids = df["cid"].to_numpy()

    # Adjacency via a uniform grid: two clusters are neighbors when any of
    # their stations fall within adjacency_m (checked across the 3x3 cells).
    cell = max(1.0, adjacency_m)
    grid: dict = {}
    for i in range(len(xs)):
        key = (math.floor(xs[i] / cell), math.floor(ys[i] / cell))
        grid.setdefault(key, []).append(i)
    adj: dict = {}
    for (gx, gy), idxs in grid.items():
        cand = []
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                cand.extend(grid.get((gx + dx, gy + dy), ()))
        for i in idxs:
            ci = int(cids[i])
            for j in cand:
                if j <= i:
                    continue
                cj = int(cids[j])
                if ci == cj:
                    continue
                if math.hypot(xs[i] - xs[j], ys[i] - ys[j]) <= adjacency_m:
                    adj.setdefault(ci, set()).add(cj)
                    adj.setdefault(cj, set()).add(ci)

    lab = [_srgb_to_lab(c) for c in pal]
    P = len(pal)
    sizes: dict = {}
    for c in cids:
        sizes[int(c)] = sizes.get(int(c), 0) + 1
    # Largest districts first; cid breaks size ties for determinism.
    order = sorted(sizes, key=lambda c: (-sizes[c], c))

    color_of: dict = {}
    usage = [0] * P
    for cid in order:
        nbrs = [color_of[n] for n in adj.get(cid, ()) if n in color_of]
        if not nbrs:
            # No colored neighbor yet: take the least-used color (spread).
            best = min(range(P), key=lambda k: (usage[k], k))
        else:
            # Farthest (in Lab) from every colored neighbor; rarity breaks ties.
            best = max(
                range(P),
                key=lambda k: (
                    min(_lab_dist(lab[k], lab[n]) for n in nbrs),
                    -usage[k],
                ),
            )
        color_of[cid] = best
        usage[best] += 1

    out = []
    for cid in range(1, max_cid + 1):
        if cid in color_of:
            out.append(list(pal[color_of[cid]]))
        else:
            out.append(list(pal[(cid - 1) % P]))
    return out


def compute_cluster_alpha_shapes(
    stations: pd.DataFrame,
    cluster_map: dict[str, int],
    *,
    levels_miles: tuple[float, ...] | None = None,
    min_stations: int = 3,
    coord_precision: int = 5,
) -> dict:
    """Pre-compute alpha-shape neighborhoods for each station cluster.

    Parameters
    ----------
    stations
        DataFrame with at least ``station_name``, ``lat``, ``lng`` columns
        (the canonical schema returned by ``build_stations``).
    cluster_map
        ``{station_name: cluster_id}``. Stations with cluster_id 0 (the
        "unclustered" sentinel) are skipped.
    levels_miles
        Inverse-alpha radii in miles. Defaults to 10 log-spaced levels from
        0.05 mi to 5 mi. The frontend slider exposes one level at a time.
    min_stations
        Skip clusters with fewer points than this (a convex hull needs >=3).
    coord_precision
        Decimal places to round lat/lng to. 5 = ~1m precision, plenty for
        visualization and gives ~3x JSON shrink vs full float64.

    Returns
    -------
    dict
        Compact wire format described in the module docstring. Empty
        ``"polygons"`` list if ``celldega.nbhd.alpha_shape`` is unavailable
        or no cluster has enough points.
    """
    import numpy as np

    try:
        from celldega.nbhd import alpha_shape as _alpha_shape
    except Exception:
        return {"levels_miles": list(levels_miles or DEFAULT_LEVELS_MILES), "polygons": []}

    levels = tuple(float(r) for r in (levels_miles or DEFAULT_LEVELS_MILES))

    # Stations frame -> per-cluster lng/lat arrays + name index.
    df = stations[["station_name", "lat", "lng"]].dropna()
    df = df.assign(cluster_id=df["station_name"].astype(str).map(cluster_map).fillna(0).astype(int))
    df = df[df["cluster_id"] > 0]
    if df.empty:
        return {"levels_miles": list(levels), "polygons": []}

    center_lng = float(df["lng"].mean())
    center_lat = float(df["lat"].mean())
    project, inverse_project, _, _ = _local_meters_projector(center_lng, center_lat)

    # Precompute meter coords once and a lookup from rounded meter coord back
    # to (lng, lat). libpysal's alpha shapes return vertices that are exactly
    # the input points, so this lookup maps ring vertices back to geography.
    df = df.assign(
        x_m=[project(lng, lat)[0] for lng, lat in zip(df["lng"], df["lat"], strict=True)],
        y_m=[project(lng, lat)[1] for lng, lat in zip(df["lng"], df["lat"], strict=True)],
    )

    coord_lookup: dict[tuple[float, float], tuple[float, float]] = {}
    for r in df.itertuples():
        key = (round(float(r.x_m), 2), round(float(r.y_m), 2))
        coord_lookup[key] = (float(r.lng), float(r.lat))

    out_polys: list[dict] = []
    for cid, sub in df.groupby("cluster_id"):
        if len(sub) < min_stations:
            continue
        pts = sub[["x_m", "y_m"]].to_numpy(dtype=np.float64)
        by_level: list[list[dict]] = []
        for r_miles in levels:
            inv_alpha_m = r_miles * _MILES_TO_METERS
            try:
                multi = _alpha_shape(pts, inv_alpha_m)
            except Exception:
                by_level.append([])
                continue
            polys: list[dict] = []
            # MultiPolygon -> iterate Polygon parts -> exterior + interiors
            geoms = list(getattr(multi, "geoms", [])) or ([multi] if not multi.is_empty else [])
            for poly in geoms:
                if poly.is_empty:
                    continue
                rings = [list(poly.exterior.coords)]
                rings += [list(h.coords) for h in poly.interiors]
                geo_rings = []
                for ring in rings:
                    g = _ring_to_compact(ring, coord_lookup, coord_precision, inverse_project)
                    if len(g) >= 3:
                        geo_rings.append(g)
                if geo_rings:
                    polys.append({"geo": geo_rings})
            # Convex-hull fallback: scattered station sets (e.g. Divvy's
            # spread-out Chicago docks) often yield an *empty* alpha shape at
            # fine radii. At/above HULL_FALLBACK_MIN_MILES the alpha shape has
            # converged to the hull anyway, so substituting the hull keeps the
            # neighborhood visible without lying about fine-scale detail.
            if not polys and r_miles >= HULL_FALLBACK_MIN_MILES:
                hull = _convex_hull_ring(pts)
                if hull is not None:
                    g = _ring_to_compact(hull, coord_lookup, coord_precision, inverse_project)
                    if len(g) >= 3:
                        polys.append({"geo": [g]})
            by_level.append(polys)
        if any(by_level):
            out_polys.append({"cluster_id": int(cid), "by_level": by_level})

    return {"levels_miles": list(levels), "polygons": out_polys}


def _col_linkage_from_matrix(mat) -> np.ndarray | None:
    """The clustered Matrix's column linkage (scipy Z form), or None.

    Mirrors ``viz.flat_clusters_from_matrix``'s extraction (col linkage
    first, row fallback) but returns the raw Z so several resolutions can be
    cut from ONE clustering pass.
    """
    import numpy as np

    if mat is None or getattr(mat, "data", None) is None:
        return None
    linkage_bundle = mat.viz.get("linkage") or {}
    for axis in ("col", "row"):
        Z = np.asarray(linkage_bundle.get(axis) or [], dtype=float)
        if Z.size:
            return Z
    return None


def compute_nbhd_resolutions(
    transition_prob: pd.DataFrame,
    stations: pd.DataFrame,
    *,
    resolutions: tuple[int, ...] | None = None,
    neighborhood_refs: list[dict] | None = None,
    alpha_miles: float = FIXED_NBHD_ALPHA_MILES,
    min_stations: int = 3,
) -> list[dict]:
    """Neighborhood polygons at a hierarchical-clustering cut.

    Clusters ``transition_prob`` ONCE with celldega (same parameters as
    ``viz.make_station_clustergram``: cosine distance / average linkage),
    then cuts the column dendrogram at each cluster count in ``resolutions``
    (default :data:`DEFAULT_NBHD_RESOLUTIONS` — a single 260-cluster cut,
    the granular definition the widget always draws) and computes, per
    cut:

    - alpha-shape polygons at the CONSTANT ``alpha_miles`` radius,
    - human-readable names (``compute_cluster_names`` cascade: official
      reference-neighborhood API points first, station-name n-grams second),
    - each cluster's member station names (``members``), so the widget's
      polygon-click selection works even though a cut's cluster ids
      don't match the station dots' primary ``cluster_id``.

    Returns a list of ``cluster_polygons``-shaped payloads —
    ``{n_clusters, levels_miles: [alpha_miles], polygons, names}`` —
    ready for ``BikeFlowMapWidget.nbhd_resolutions``. Empty list when
    celldega is unavailable or the matrix is empty.
    """
    from scipy.cluster.hierarchy import fcluster

    try:
        import celldega as dega
    except Exception:
        return []
    if transition_prob is None or len(transition_prob) == 0:
        return []

    counts = [int(n) for n in (resolutions or DEFAULT_NBHD_RESOLUTIONS)]
    counts = sorted({n for n in counts if n >= 2})
    if not counts:
        return []

    # One clustering pass; every resolution is a cut of the same linkage.
    probe = dega.clust.Matrix(transition_prob)
    probe.cluster(force=True)
    Z = _col_linkage_from_matrix(probe)
    if Z is None or Z.size == 0:
        return []
    col_names = transition_prob.columns.astype(str).tolist()
    if len(Z) + 1 != len(col_names):
        # Linkage doesn't match the matrix (defensive): no resolutions.
        return []

    out: list[dict] = []
    for n_clusters in counts:
        try:
            labels = fcluster(Z, t=n_clusters, criterion="maxclust")
        except Exception:
            continue
        cluster_map = {str(name): int(cid) for name, cid in zip(col_names, labels, strict=True)}
        polygons = compute_cluster_alpha_shapes(
            stations,
            cluster_map,
            levels_miles=(alpha_miles,),
            min_stations=min_stations,
        )
        # Members per cluster (station names) for polygon-click selection.
        members: dict[int, list[str]] = {}
        if stations is not None and len(stations):
            df = stations[["station_name"]].dropna()
            df = df.assign(
                cid=df["station_name"].astype(str).map(cluster_map).fillna(0).astype(int)
            )
            for cid, sub in df[df["cid"] > 0].groupby("cid"):
                members[int(cid)] = [str(s) for s in sub["station_name"]]
        for entry in polygons.get("polygons", []):
            entry["members"] = members.get(int(entry["cluster_id"]), [])
        names = compute_cluster_names(stations, cluster_map, neighborhood_refs)
        out.append(
            {
                "n_clusters": n_clusters,
                "levels_miles": [alpha_miles],
                "polygons": polygons.get("polygons", []),
                "names": names,
            }
        )
    return out
