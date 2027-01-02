"""Estimate street-level routes for bike-share trips and aggregate the flow.

The pipeline is deliberately a quick-and-dirty OD-flows estimator:

1. Build (or load from cache) a bike-friendly OpenStreetMap street network
   for the city via OSMnx (:func:`build_city_graph`).
2. Snap every station to its nearest network node.
3. For each *observed* origin->destination pair in the trip table (at or
   above ``min_trips``), run one single-source Dijkstra from the origin
   node with the destination nodes as ``targets``, so each origin costs a
   single search no matter how many destinations it has.
4. "Paint" each pair's trip count onto every street segment and
   intersection along its path, yielding estimated per-street and
   per-intersection bike traffic (:class:`RouteData`).

Caveats to keep in mind when writing this up: these are *estimates*, not
GPS tracks. Real riders deviate from shortest paths and a single shortest
path per OD pair is the crude version of that; but for ranking which
streets and intersections carry the most bike traffic the estimator is
good enough. "Traffic" here means estimated *bike* volume derived from
station-level trip counts, not per-street vehicle counts.

Usage::

    from bike_network_traffic import get_bike_data, estimate_routes

    ds = get_bike_data("boston", year=2026, month=3, return_trips=True)
    rd = estimate_routes(ds.trips, ds.stations, city="boston")
    rd.top_streets(20)           # busiest streets by bike volume
    rd.top_intersections(20)     # busiest intersections

    flow = make_flow_widget(ds.stations, ds.transition_prob, routes=rd)
"""

from __future__ import annotations

import logging
import pickle
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any

from bike_network_traffic.data import _default_cache_dir, _resolve_city

if TYPE_CHECKING:
    import networkx as nx
    import pandas as pd

__all__ = [
    "RouteData",
    "build_city_graph",
    "estimate_routes",
    "snap_stations",
]

log = logging.getLogger(__name__)

# OSM place queries used by ``build_city_graph``.
# Bay Wheels spans SF + East Bay + San José; a single place query cannot
# cover all of it, so the graph is built for San Francisco (the core of
# the system) and East Bay / San José stations simply fail to snap and
# drop out of routing, as with any out-of-area station.
_CITY_PLACES: dict[str, str] = {
    "boston": "Boston, Massachusetts, USA",
    "nyc": "New York City, New York, USA",
    "montreal": "Montréal, Québec, Canada",
    "philadelphia": "Philadelphia, Pennsylvania, USA",
    "dc": "Washington, District of Columbia, USA",
    "pittsburgh": "Pittsburgh, Pennsylvania, USA",
    "columbus": "Columbus, Ohio, USA",
    "chicago": "Chicago, Illinois, USA",
    "austin": "Austin, Texas, USA",
    "portland": "Portland, Oregon, USA",
    "baywheels": "San Francisco, California, USA",
    "losangeles": "Los Angeles, California, USA",
}

# Bump when the cached-graph pickle format changes; stale caches are rebuilt.
# Bumped to 2 when the bike filter started including explicitly
# bike-designated walk-only ways (West Side Bike Highway / Linear Park /
# Green Line Extension class of infrastructure): cached graphs built under
# version 1 are stale and get rebuilt on next use.
_GRAPH_CACHE_VERSION = 2

# Default routing coverage: OD pairs are kept (busiest-first) until they
# cover this fraction of observed trip volume. 1.0 routes *every* observed
# OD pair so the widget's selection highlights are complete for any pair.
# Pairs that can't be routed at all (destination unreachable in the
# network, endpoint too far from any node to snap) are dropped rather than
# drawn as straight "as the crow flies" lines.
_ROUTE_VOLUME_COVERAGE = 1.0

# Rounding for exported polylines: ~0.1 m precision, keeps payloads small.
_COORD_NDIGITS = 6

# Separator joining origin/destination station names in ``route_by_od`` keys.
# Keep in sync with OD_KEY_SEP in js/bike_flow_map_widget.mjs.
OD_KEY_SEP = "||"

# Simplification tolerances for OD polylines shipped to the widget (degrees;
# 1e-5 deg ~= 1.1 m at US latitudes — invisible at city zoom):
#   _PATH_DEDUPE_DEG — drop consecutive points closer than this (OSM way
#       boundaries repeat endpoints a lot),
#   _PATH_DEV_DEG    — drop a point whose perpendicular distance to the chord
#       between its neighbours is below this (collinear runs collapse).
_PATH_DEDUPE_DEG = 1e-6
_PATH_DEV_DEG = 1e-5


def _simplify_path(
    coords: list, *, dedupe_deg: float = _PATH_DEDUPE_DEG, dev_deg: float = _PATH_DEV_DEG
) -> list:
    """Shrink an OD polyline without visibly changing it.

    Removes duplicate points and points that sit within ``dev_deg`` of the
    chord between their neighbours (single greedy pass, endpoints always
    kept). Raw OSM-derived paths average ~4 KB each; this typically halves
    that, which is what makes shipping *every* routed OD pair fit in the
    embedded widget HTML.
    """
    n = len(coords)
    if n < 3:
        return list(coords)
    out: list = [coords[0]]

    def _close(a, b, c) -> bool:
        # Perpendicular distance of b from segment a-c, plus a duplicate check.
        ax, ay = a
        bx, by = b
        cx, cy = c
        if abs(bx - ax) <= dedupe_deg and abs(by - ay) <= dedupe_deg:
            return True
        dx = cx - ax
        dy = cy - ay
        span = dx * dx + dy * dy
        if span <= 0.0:
            return (bx - ax) * (bx - ax) + (by - ay) * (by - ay) <= dev_deg * dev_deg
        t = ((bx - ax) * dx + (by - ay) * dy) / span
        if t <= 0.0 or t >= 1.0:
            return False
        px = ax + dx * t - bx
        py = ay + dy * t - by
        return px * px + py * py <= dev_deg * dev_deg

    i = 1
    while i < n - 1:
        if _close(out[-1], coords[i], coords[i + 1]):
            i += 1  # skip coords[i]; next iteration re-tests coords[i+1]
        else:
            out.append(coords[i])
            i += 1
    out.append(coords[-1])
    return out


@dataclass
class RouteData:
    """Result of :func:`estimate_routes`.

    Attributes
    ----------
    routes
        One dict per routed OD pair: ``{"origin", "destination",
        "path" (list of [lng, lat] vertices), "trips" (int), "exact"
        (bool)}``. Pairs that can't be routed (unreachable destination,
        unsnappable endpoint) are dropped outright — never emitted as a
        straight "as the crow flies" line. ``exact=False`` marks a routed
        pair whose path crossed at least one edge missing from the graph
        (that hop drawn between its endpoint nodes).
    edge_flow
        ``{(u, v): volume}`` keyed by *undirected* node-id pairs: the
        estimated bike trips crossing each network segment.
    edge_geometry
        ``{(u, v): [[lng, lat], ...]}`` polyline geometry per segment
        (OSM shape points when available, node endpoints otherwise).
    edge_names
        ``{(u, v): street_name}`` for named segments.
    node_flow
        ``{node_id: volume}`` estimated trips passing through each node.
    node_coords
        ``{node_id: (lng, lat)}`` endpoint coordinates for nodes appearing
        in ``node_flow`` (populated by ``estimate_routes``; needed by
        ``to_widget_payload`` since node-id conventions vary).
    street_traffic
        DataFrame ``[street, volume]`` sorted by descending volume: one
        row per named undirected segment (unnamed segments are grouped
        under an empty string).
    intersection_traffic
        DataFrame ``[lat, lng, volume]`` sorted by descending volume.
    """

    routes: list[dict[str, Any]] = field(default_factory=list)
    # ``{origin||destination: route_dict}`` index over ``routes`` (same
    # separator as the widget's ``route_by_od`` keys), so per-OD lookups —
    # e.g. "which street segments does this real ride cross?" — don't need a
    # linear scan. Route dicts carry an ``edges`` list of undirected node-id
    # pairs (the segments the path crosses) alongside ``path``/``trips``.
    by_od: dict[str, dict[str, Any]] = field(default_factory=dict)
    edge_flow: dict[tuple, float] = field(default_factory=dict)
    edge_geometry: dict[tuple, list] = field(default_factory=dict)
    edge_names: dict[tuple, str] = field(default_factory=dict)
    node_flow: dict[Any, float] = field(default_factory=dict)
    node_coords: dict[Any, tuple[float, float]] = field(default_factory=dict)
    street_traffic: pd.DataFrame | None = None
    intersection_traffic: pd.DataFrame | None = None

    def top_streets(self, n: int = 20, *, named_only: bool = True) -> pd.DataFrame:
        """Top ``n`` streets by estimated bike volume (from ``street_traffic``)."""
        import pandas as pd

        df = self.street_traffic
        if df is None or len(df) == 0:
            return pd.DataFrame(columns=["street", "volume"])
        if named_only:
            df = df[df["street"].astype(str).str.strip() != ""]
        return df.head(int(n)).reset_index(drop=True)

    def top_intersections(self, n: int = 20) -> pd.DataFrame:
        """Top ``n`` intersections by estimated bike volume."""
        import pandas as pd

        df = self.intersection_traffic
        if df is None or len(df) == 0:
            return pd.DataFrame(columns=["lat", "lng", "volume"])
        return df.head(int(n)).reset_index(drop=True)

    def segment_names(self, origin: str, destination: str) -> list[str]:
        """Street names along the pre-computed route for one OD pair.

        Looks the pair up in :attr:`by_od` and maps each network segment its
        path crosses to its street name via ``edge_names`` (empty string for
        unnamed segments). Returns ``[]`` for unknown/unroutable pairs — the
        per-ride hook for attributing real rides to the line segments they
        travel (see ``bike_network_traffic.rides.rides_segment_traffic``).
        """
        entry = self.by_od.get(f"{origin}{OD_KEY_SEP}{destination}")
        if not entry:
            return []
        return [self.edge_names.get(key, "") for key in entry.get("edges", [])]

    def street_station_matrix(self, max_streets: int = 500) -> pd.DataFrame | None:
        """Station x outbound-street share matrix (sidecar for a Clustergram).

        Rows are the ``max_streets`` busiest *named* streets and columns the
        busiest ``2 * max_streets`` origin stations; cell ``[street,
        station]`` is the fraction of that station's routed outbound trips
        whose path travels along the street. A trip crossing k named
        streets counts toward k cells (once per street, however many times
        the route crosses it), so column sums average the number of named
        streets per trip (>= 1) instead of summing to 1 — every cell lies
        in [0, 1]. A station whose routes never touch a named street is
        all-zero.

        The wire orientation matches the station clustergram:
        **columns cluster as origins, rows as destinations** — here rows are
        the streets and columns the stations, so celldega's column dendrogram
        groups stations (origins) and the row dendrogram groups streets.

        Returns ``None`` when there are no routes or no named streets.
        """
        import pandas as pd

        if not self.routes:
            return None
        # (street, origin) -> trip count of routes from origin using the
        # street (a route crossing a street twice still counts its trips
        # once for it). Unnamed segments ("") are dropped, matching
        # top_streets(named_only=True). ``out_trips`` is each station's
        # total routed outbound trips — the share denominator.
        accum: dict[tuple[str, str], float] = {}
        out_trips: dict[str, float] = {}
        for r in self.routes:
            trips = float(r.get("trips", 0) or 0)
            if trips <= 0:
                continue
            origin = r.get("origin")
            if origin is None:
                continue
            origin = str(origin)
            out_trips[origin] = out_trips.get(origin, 0.0) + trips
            seen = {name for key in r.get("edges", []) if (name := self.edge_names.get(key, ""))}
            for name in seen:
                accum[(name, origin)] = accum.get((name, origin), 0.0) + trips
        if not accum:
            return None
        # Order + cap: busiest streets first, busiest origins first, so a
        # huge city's sidecar stays bounded. The caps are enforced *here*
        # (not just in the ordering) — otherwise the fill loop below grows
        # the matrix past max_streets via .loc on unseen labels.
        street_totals: dict[str, float] = {}
        for (street, _origin), vol in accum.items():
            street_totals[street] = street_totals.get(street, 0.0) + vol
        street_order = sorted(street_totals, key=lambda s: -street_totals[s])[: int(max_streets)]
        station_order = sorted(out_trips, key=lambda s: -out_trips[s])[: int(max_streets) * 2]
        keep_streets = set(street_order)
        keep_stations = set(station_order)
        idx = pd.Index(street_order, name="street")
        cols = pd.Index(station_order, name="station")
        out = pd.DataFrame(0.0, index=idx, columns=cols)
        for (street, origin), vol in accum.items():
            if street in keep_streets and origin in keep_stations:
                out.at[street, origin] = vol
        # Share of each station's routed outbound trips: cell = (trips from
        # the station whose route uses the street) / (station's total routed
        # outbound trips). A trip crossing k named streets counts toward k
        # cells, so column sums average the number of streets per trip
        # (>= 1), not 1.0 — each cell stays in [0, 1].
        denom = pd.Series(out_trips).reindex(cols)
        return out.div(denom.where(denom > 0.0), axis=1).fillna(0.0)

    def streets_table(self, max_streets: int = 500) -> pd.DataFrame | None:
        """Long table for :meth:`street_station_matrix`: ``[street, station, share]``.

        Rows are sorted by street name, then descending share; the parquet
        export re-orders busiest-street-first so each street forms one
        contiguous row group.
        """
        mat = self.street_station_matrix(max_streets=max_streets)
        if mat is None:
            return None
        long = (
            mat.stack(future_stack=True)
            .rename("share")
            .rename_axis(["street", "station"])
            .reset_index()
        )
        return long.sort_values(["street", "share"], ascending=[True, False]).reset_index(drop=True)

    def to_widget_payload(
        self,
        *,
        max_routes: int | None = None,
        max_edge_segments: int = 30000,
        max_hotspots: int = 3000,
        edge_volume_coverage: float = 0.995,
    ) -> dict[str, Any]:
        """Serialize to the wire format consumed by ``BikeFlowMapWidget``.

        Returns a dict with:
        - ``route_paths``: list of unique polylines (``[[lng, lat], ...]``),
          geometrically simplified (duplicate/collinear points removed,
          ~1 m tolerance) so every routed OD pair fits comfortably,
        - ``route_by_od``: ``{"origin||dest": path_index}`` so the widget
          can highlight the estimated street route for a selected OD pair.
          By default (``max_routes=None``) *every* routed OD pair ships;
          pairs that can't be routed were already dropped by
          :func:`estimate_routes`, so a straight "as the crow flies" line
          is never emitted. Pass an int to cap the busiest-N subset (the
          widget then highlights only covered OD pairs),
        - ``route_edges``: ``[{"path": [...], "volume": float, "street":
          str}, ...]`` for the aggregated street-traffic layer (top segments
          by volume, clipped at ``max_edge_segments`` /
          ``edge_volume_coverage``). ``street`` is the segment's OSM name
          (``""`` when unnamed) — the widget uses it to highlight the
          polyline of a street picked in the station-by-street clustergram.
        - ``route_hotspots``: ``[{"lng", "lat", "volume"}, ...]`` for the
          intersection layer (top ``max_hotspots`` by volume).
        """
        # --- OD polylines, deduplicated by content -------------------------
        # Busiest OD pairs first: a city's OD matrix is heavy-tailed, so if
        # ``max_routes`` caps the set, the busiest pairs are the ones kept.
        routes_by_volume = sorted(self.routes, key=lambda r: -float(r.get("trips", 0)))
        if max_routes is not None:
            routes_by_volume = routes_by_volume[: int(max_routes)]
        route_paths: list[list] = []
        path_index: dict[str, int] = {}
        route_by_od: dict[str, int] = {}
        for r in routes_by_volume:
            path = r.get("path") or []
            if len(path) < 2:
                continue
            simplified = _simplify_path(path)
            pk = repr(simplified)
            idx = path_index.get(pk)
            if idx is None:
                idx = len(route_paths)
                path_index[pk] = idx
                route_paths.append(simplified)
            key = f"{r['origin']}{OD_KEY_SEP}{r['destination']}"
            route_by_od[key] = idx

        # --- Street-traffic segments ---------------------------------------
        # Sorted by volume; clipped both by count and by cumulative coverage
        # so a handful of ultra-busy corridors don't drag 30k dead-end rows
        # into the payload.
        route_edges: list[dict[str, Any]] = []
        seg_items = sorted(self.edge_flow.items(), key=lambda kv: -kv[1])
        total_vol = sum(v for _, v in seg_items) or 1.0
        cum = 0.0
        for key, vol in seg_items:
            if len(route_edges) >= max_edge_segments:
                break
            if cum / total_vol >= edge_volume_coverage and len(route_edges) >= 100:
                break
            geom = self.edge_geometry.get(key)
            if not geom or len(geom) < 2:
                continue
            route_edges.append(
                {
                    "path": geom,
                    "volume": float(vol),
                    "street": str(self.edge_names.get(key, "") or ""),
                }
            )
            cum += float(vol)

        # --- Intersection hotspots ------------------------------------------
        route_hotspots: list[dict[str, float]] = []
        node_items = sorted(self.node_flow.items(), key=lambda kv: -kv[1])
        for node, vol in node_items:
            if len(route_hotspots) >= int(max_hotspots):
                break
            coords = self.node_coords.get(node)
            if coords is None:
                continue
            lng, lat = coords
            route_hotspots.append({"lng": float(lng), "lat": float(lat), "volume": float(vol)})

        return {
            "route_paths": route_paths,
            "route_by_od": route_by_od,
            "route_edges": route_edges,
            "route_hotspots": route_hotspots,
        }


# Highway values excluded from the local-file bike filter, mirroring the
# Overpass-side filter OSMnx sends for ``network_type="bike"`` (see
# ``osmnx._overpass._get_way_filter``).
_BIKE_EXCLUDED_HIGHWAYS = frozenset(
    {
        "abandoned",
        "bus_guideway",
        "construction",
        "corridor",
        "elevator",
        "escalator",
        "footway",
        "motor",
        "no",
        "planned",
        "platform",
        "proposed",
        "raceway",
        "razed",
        "rest_area",
        "services",
        "steps",
    }
)

# Bicycle-allowed tag values that *override* the exclusion set above: a
# walk-only way explicitly tagged for bicycles IS bike infrastructure. This
# is what pulls in e.g. NYC's West Side Bike Highway, Cambridge's Linear
# Park / Minuteman Branch, and Somerville's Green Line Extension paths,
# which are commonly ``highway=footway``/``pedestrian`` +
# ``bicycle=designated``. (OSMnx's Overpass bike filter excludes footway
# unconditionally; the Overpass download path keeps that behavior — the
# override applies to local-extract builds, and the infra-snapshot export
# fetches bicycle=designated ways separately regardless.)
_BICYCLE_ALLOWED_VALUES = frozenset({"designated", "designated_both_ways", "permissive", "yes"})
# Exclusions no bicycle tag can override (physically impassable / not a
# finished way).
_HARD_EXCLUDED_HIGHWAYS = frozenset(
    {
        "abandoned",
        "construction",
        "elevator",
        "escalator",
        "planned",
        "proposed",
        "raceway",
        "razed",
        "steps",
    }
)


def _tag_values(data: dict[str, Any], key: str) -> list[str]:
    """Normalize an edge tag to a list of strings.

    OSMnx may store multi-valued tags (e.g. ``highway: ["footway",
    "residential"]`` for ways whose segments carry different values) as
    lists, so every consumer has to cope with both shapes.
    """
    val = data.get(key)
    if val is None:
        return []
    if isinstance(val, (list, tuple)):
        return [str(v) for v in val if v is not None]
    return [str(val)]


# Overpass way filters for the ``bike`` network download, passed to
# ``ox.graph_from_place(custom_filter=[...])`` as a list (Overpass unions
# the results). The first mirrors OSMnx's built-in bike preset; the second
# adds explicitly bike-designated *walk-only* ways — greenways, rail-trails,
# NYC's West Side Bike Highway, Cambridge's Linear Park / Minuteman Branch,
# Somerville's Green Line Extension paths — which the built-in preset drops
# via its ``footway``/``pedestrian`` highway exclusions. Mirrors the
# ``bicycle=`` override in :func:`_edge_allowed_bike` (local-extract path).
_OVERPASS_BIKE_WAY_FILTER = (
    '["highway"]["area"!~"yes"]["access"!~"private"]'
    '["highway"!~"abandoned|bus_guideway|construction|corridor|elevator|'
    "escalator|footway|motor|no|planned|platform|proposed|raceway|razed|"
    'rest_area|services|steps"]["bicycle"!~"no"]["service"!~"private"]'
)
_OVERPASS_BIKE_DESIGNATED_FILTER = (
    '["highway"]["area"!~"yes"]["access"!~"private"]'
    '["bicycle"~"^(designated|designated_both_ways|permissive|yes)$"]'
    '["highway"!~"abandoned|construction|elevator|escalator|planned|'
    'proposed|raceway|razed|steps"]["service"!~"private"]'
)


def _edge_allowed_bike(data: dict[str, Any]) -> bool:
    """Whether an edge's tags pass the bike-network filter.

    Mirrors the Overpass-side query: the way must have a highway tag that
    is not in the excluded set (a multi-valued ``highway`` passes if any
    of its values does), and must not be tagged ``bicycle=no``,
    ``service=private`` or ``access=private``.

    Override: a way explicitly tagged ``bicycle=designated`` /
    ``designated_both_ways`` / ``permissive`` / ``yes`` is allowed even
    when its highway type is in the excluded set (walk-only infrastructure
    that permits bikes — greenways, rail-trails, the West Side Bike
    Highway), unless the highway is in :data:`_HARD_EXCLUDED_HIGHWAYS`
    (steps/elevators/construction/... — never rideable).
    """
    highways = _tag_values(data, "highway")
    if not highways:
        return False
    bicycle_vals = [v.lower() for v in _tag_values(data, "bicycle")]
    bike_explicit = any(v in _BICYCLE_ALLOWED_VALUES for v in bicycle_vals)
    if bike_explicit and not any(h in _HARD_EXCLUDED_HIGHWAYS for h in highways):
        return True
    if all(h in _BIKE_EXCLUDED_HIGHWAYS for h in highways):
        return False
    if any(v == "no" for v in bicycle_vals):
        return False
    if "private" in _tag_values(data, "service"):
        return False
    if "private" in _tag_values(data, "access"):
        return False
    return True


def _graph_from_local_file(osm_file: str | Path, *, network_type: str) -> nx.MultiDiGraph:
    """Build a graph from a local OSM extract, filtered to ``network_type``.

    Accepts ``.osm`` (OSM XML) or ``.pbf`` inputs. PBF extracts are
    converted to OSM XML with the ``osmium`` CLI (``brew install
    osmium-tool``); the graph is then filtered edge-by-edge to mirror the
    Overpass-side filters OSMnx would normally send, since local files
    bypass that step. Only ``"bike"`` and ``"all"`` are supported.
    """
    import shutil
    import subprocess
    import tempfile

    import osmnx as ox

    src = Path(osm_file).expanduser()
    if not src.exists():
        raise FileNotFoundError(f"OSM extract not found: {src}")

    xml_file: Path = src
    tmpdir: str | None = None
    if src.name.endswith(".pbf"):
        try:
            subprocess.run(["osmium", "--version"], capture_output=True, check=True)
        except (FileNotFoundError, subprocess.CalledProcessError) as e:
            raise RuntimeError(
                f"{src} is a PBF extract, but the 'osmium' CLI was not found on "
                "PATH. Install it with 'brew install osmium-tool' (or pass an "
                ".osm XML file instead)."
            ) from e
        tmpdir = tempfile.mkdtemp(prefix="bike_network_traffic_osm_")
        name = src.name
        if name.endswith(".osm.pbf"):
            name = name[: -len(".pbf")]
        elif name.endswith(".pbf"):
            name = name[: -len(".pbf")] + ".osm"
        xml_file = Path(tmpdir) / name
        subprocess.run(
            ["osmium", "cat", str(src), "-o", str(xml_file)],
            capture_output=True,
            check=True,
        )

    try:
        graph = ox.graph_from_xml(xml_file)
    finally:
        if tmpdir is not None:
            shutil.rmtree(tmpdir, ignore_errors=True)

    if network_type == "all":
        return graph
    if network_type != "bike":
        raise ValueError(
            f"Local-file graphs currently support network_type 'bike' or 'all', "
            f"not {network_type!r}. Use the Overpass download path for other types."
        )
    # Copy the allowed edges into a fresh plain graph rather than using
    # ``edge_subgraph``: networkx >= 3.6 returns a lazy filtered *view*
    # from it, whose internal filter lambdas are not picklable — and
    # ``build_city_graph`` pickles the result.
    import networkx as nx

    filtered = nx.MultiDiGraph()
    filtered.graph.update(graph.graph)
    for n, data in graph.nodes(data=True):
        filtered.add_node(n, **data)
    for u, v, k, data in graph.edges(keys=True, data=True):
        if _edge_allowed_bike(data):
            filtered.add_edge(u, v, key=k, **data)
    # Drop nodes whose edges were all filtered out (isolated leftovers).
    isolated = [n for n in filtered if filtered.degree(n) == 0]
    filtered.remove_nodes_from(isolated)
    return filtered


def build_city_graph(
    city: str,
    *,
    network_type: str = "bike",
    refresh: bool = False,
    progress: bool = False,
    cache_dir: str | Path | None = None,
    osm_file: str | Path | None = None,
) -> nx.MultiDiGraph:
    """Download (or load cached) OSM bike network for ``city`` via OSMnx.

    The graph is pickled under the same cache convention as the trip data
    (``$BIKE_NETWORK_TRAFFIC_CACHE`` or ``~/.cache/bike_network_traffic``,
    per-city subfolder). The first call for a city downloads from the OSM
    Overpass API and can take a few minutes for large cities; later calls
    load from the pickle instantly. Pass ``refresh=True`` to force a
    re-download.

    If the public Overpass API is overloaded or unreachable, pass
    ``osm_file`` with a local OSM extract (``.osm`` XML or ``.osm.pbf``;
    PBF needs the ``osmium`` CLI on PATH) to build the graph offline
    instead. The extract should already be clipped to the city area —
    a state-scale file works but is slow and memory-hungry.

    Requires the ``routes`` extra: ``uv sync --extra routes`` (or
    ``pip install bike_network_traffic[routes]``).
    """
    try:
        import osmnx as ox
    except ImportError as e:  # pragma: no cover - depends on environment
        raise ImportError(
            "build_city_graph requires OSMnx. Install it with: "
            "pip install bike_network_traffic[routes]  (or: uv sync --extra routes)"
        ) from e

    spec = _resolve_city(city)
    place = _CITY_PLACES.get(spec.key)
    if place is None:
        raise ValueError(f"No OSM place query configured for city {spec.key!r}.")

    cache = Path(cache_dir).expanduser() if cache_dir else _default_cache_dir()
    dest = cache / spec.key / f"graph_{network_type}.pkl"

    if dest.exists() and not refresh:
        if progress:
            print(f"Loading cached {spec.key} {network_type} graph from {dest}")
        try:
            with open(dest, "rb") as f:
                blob = pickle.load(f)
        except Exception as e:  # corrupted partial cache; rebuild below
            log.warning("could not read cached graph %s (%s); rebuilding", dest, e)
            blob = None
        if (
            isinstance(blob, dict)
            and blob.get("version") == _GRAPH_CACHE_VERSION
            and blob.get("network_type") == network_type
        ):
            return blob["graph"]
        if progress:
            print("  cached graph is stale (version/network_type mismatch); rebuilding")

    if osm_file is not None:
        if progress:
            print(f"Building {network_type} graph from local extract {osm_file}...")
        graph = _graph_from_local_file(osm_file, network_type=network_type)
    elif network_type == "bike":
        # Custom filter list (OSMnx unions the Overpass queries): the standard
        # bike preset PLUS explicitly bike-designated walk-only ways (greenways,
        # rail-trails, the West Side Bike Highway, ...), which the preset's
        # footway/pedestrian exclusions would otherwise drop.
        if progress:
            print(f"Downloading {network_type} network for {place} (first time only)...")
        graph = ox.graph_from_place(
            place,
            custom_filter=[_OVERPASS_BIKE_WAY_FILTER, _OVERPASS_BIKE_DESIGNATED_FILTER],
        )
    else:
        if progress:
            print(f"Downloading {network_type} network for {place} (first time only)...")
        graph = ox.graph_from_place(place, network_type=network_type)

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    with open(tmp, "wb") as f:
        pickle.dump(
            {
                "version": _GRAPH_CACHE_VERSION,
                "network_type": network_type,
                "osmnx_version": getattr(ox, "__version__", "?"),
                "graph": graph,
            },
            f,
            protocol=pickle.HIGHEST_PROTOCOL,
        )
    tmp.replace(dest)
    if progress:
        print(f"  cached to {dest} ({dest.stat().st_size / 1e6:.1f} MB)")
    return graph


def snap_stations(
    stations: pd.DataFrame,
    graph: nx.MultiDiGraph,
    *,
    max_snap_m: float = 250.0,
) -> dict[str, Any]:
    """Map station name -> nearest graph node id.

    Coordinates come from each node's ``x``/``y`` attributes (set by
    osmnx for both Overpass and local-file graphs). As a fallback, graphs
    whose node ids *are* ``(lng, lat)`` tuples — older osmnx behavior —
    are supported too. Snapping is a plain nearest-neighbour query over
    node coordinates (scipy KD-tree); stations farther than ``max_snap_m``
    from any node are omitted from the result.
    """
    import numpy as np
    from scipy.spatial import cKDTree

    node_ids = list(graph.nodes())
    if not node_ids:
        return {}
    if isinstance(node_ids[0], tuple):
        coords = np.array([[float(n[0]), float(n[1])] for n in node_ids], dtype=float)
    else:
        xs = np.fromiter((graph.nodes[n]["x"] for n in node_ids), dtype=float, count=len(node_ids))
        ys = np.fromiter((graph.nodes[n]["y"] for n in node_ids), dtype=float, count=len(node_ids))
        coords = np.column_stack([xs, ys])

    # Query in approximate meters: scale lng degrees by cos(lat) so KD-tree
    # distances are comparable across axes (1 deg ~ 111.32 km on both axes
    # before the lng correction).
    lat0 = float(np.asarray(stations["lat"], dtype=float).mean())
    cos_lat = max(0.01, float(np.cos(np.radians(lat0))))
    stree = cKDTree(coords * np.array([cos_lat, 1.0]))

    out: dict[str, Any] = {}
    for r in stations.itertuples():
        name = str(r.station_name)
        pt = np.array([[float(r.lng) * cos_lat, float(r.lat)]], dtype=float)
        dist_deg, ix = stree.query(pt, k=1)
        dist_deg = float(np.asarray(dist_deg).reshape(-1)[0])
        ix = int(np.asarray(ix).reshape(-1)[0])
        if dist_deg * 111320.0 <= max_snap_m:
            out[name] = node_ids[ix]
    return out


def estimate_routes(
    trips: pd.DataFrame | None = None,
    stations: pd.DataFrame | None = None,
    *,
    city: str | None = None,
    graph: nx.MultiDiGraph | None = None,
    min_trips: int = 1,
    volume_coverage: float = _ROUTE_VOLUME_COVERAGE,
    max_routes: int | None = None,
    progress: bool = False,
    od_counts: pd.DataFrame | None = None,
    **graph_kwargs: Any,
) -> RouteData:
    """Route observed OD pairs over the city street network.

    The "2-3 step" search: (1) snap both endpoints of every OD pair to
    the nearest network node, (2) one single-source Dijkstra per unique
    origin node (with destinations as ``targets``, so an origin with 50
    destinations still costs one search), (3) paint each pair's trip
    count onto the edges and intersections of its path.

    Parameters
    ----------
    trips
        Normalized trip table from :func:`bike_network_traffic.get_bike_data`
        (needs ``start_station_name`` / ``end_station_name`` columns).
        Optional when ``od_counts`` is given — the year-aggregation path
        sums monthly sidecar OD volumes instead of reading raw trips.
    stations
        Canonical station table (``station_name``, ``lat``, ``lng``).
    city
        City key for :func:`build_city_graph` (required when ``graph`` is None).
    graph
        Pre-built OSMnx graph; skips the download/cache step.
    min_trips
        Only route OD pairs observed at least this many times.
    volume_coverage
        Keep OD pairs (sorted by trip count, descending) until they cover
        this fraction of total ride volume. Defaults to 1.0 (route *every*
        observed pair) so the widget's selection highlights are complete
        for any pair; lower it to prune the long tail. Pairs that can't be
        routed through the network are dropped (never drawn as straight
        lines) regardless of this setting.
    max_routes
        Hard cap on routed OD pairs.
    progress
        Print progress lines.
    od_counts
        Optional pre-aggregated OD demand table — ``origin`` /
        ``destination`` (or ``start_station_name`` / ``end_station_name``)
        plus ``trips`` columns. When given, ``trips`` is not read and
        routing runs over these counts directly (the yearly-aggregation
        path: sum monthly sidecar OD volumes, route the year in one pass
        over the same cached graph).
    **graph_kwargs
        Forwarded to :func:`build_city_graph` when ``graph`` is None.

    Returns
    -------
    RouteData
        Routes + per-street / per-intersection traffic aggregates.
    """
    import pandas as pd

    if graph is None:
        if city is None:
            raise ValueError("Pass either `city` or a pre-built `graph`.")
        graph = build_city_graph(city, progress=progress, **graph_kwargs)

    # --- OD demand table ----------------------------------------------------
    if od_counts is not None:
        counts = od_counts.rename(
            columns={"origin": "start_station_name", "destination": "end_station_name"}
        )
        counts = counts[["start_station_name", "end_station_name", "trips"]].copy()
        counts["trips"] = counts["trips"].astype(int)
    else:
        if trips is None:
            raise ValueError("Pass either `trips` or a pre-aggregated `od_counts` table.")
        valid = trips.dropna(subset=["start_station_name", "end_station_name"])
        counts = (
            valid.groupby(["start_station_name", "end_station_name"], observed=True)
            .size()
            .rename("trips")
            .reset_index()
        )
    counts = counts[counts["start_station_name"] != counts["end_station_name"]]
    counts = counts[counts["trips"] >= min_trips]
    counts = counts.sort_values("trips", ascending=False).reset_index(drop=True)

    total_trips = float(counts["trips"].sum()) or 1.0
    kept: list[dict[str, Any]] = []
    cum = 0.0
    cap = None if max_routes is None else int(max_routes)
    for row in counts.itertuples():
        if cap is not None and len(kept) >= cap:
            break
        if kept and cum / total_trips >= volume_coverage:
            break
        kept.append(
            {
                "origin": str(row.start_station_name),
                "destination": str(row.end_station_name),
                "trips": int(row.trips),
            }
        )
        cum += float(row.trips)
    if progress:
        print(
            f"Routing {len(kept)} OD pairs "
            f"(~{min(1.0, cum / total_trips):.1%} of {int(total_trips)} trips)..."
        )
    # --- Snap stations, group OD pairs by origin node -----------------------
    snap = snap_stations(stations, graph)
    if progress:
        print(f"  snapped {len(snap)}/{len(stations)} stations to the network")

    by_origin_node: dict[Any, list[dict[str, Any]]] = {}
    skipped = 0
    for od in kept:
        o_node = snap.get(od["origin"])
        d_node = snap.get(od["destination"])
        if o_node is None or d_node is None or o_node == d_node:
            skipped += 1
            continue
        by_origin_node.setdefault(o_node, []).append({**od, "_dest_node": d_node})
    if skipped and progress:
        print(f"  skipped {skipped} pairs (unsnappable endpoints / same node)")

    # --- Route + aggregate ----------------------------------------------------
    # Batched multi-source Dijkstra via scipy's C implementation: one call
    # per chunk of origins, predecessors used to reconstruct per-OD paths.
    # (networkx's pure-python single_source_dijkstra has no multi-target
    # support and is far too slow for city-scale graphs.)
    import numpy as np
    from scipy.sparse import csr_matrix
    from scipy.sparse.csgraph import dijkstra as cs_dijkstra

    node_list = list(graph.nodes())
    node_ix = {n: i for i, n in enumerate(node_list)}
    n_nodes = len(node_list)

    # Adjacency (min length per parallel MultiDiGraph edge; duplicate COO
    # entries would otherwise be *summed* by csr conversion).
    edge_w: dict[tuple[int, int], float] = {}
    for u, v, data in graph.edges(data=True):
        key = (node_ix[u], node_ix[v])
        w = float(data.get("length", 1.0))
        if key not in edge_w or w < edge_w[key]:
            edge_w[key] = w
    rows = np.fromiter((k[0] for k in edge_w), dtype=np.int32, count=len(edge_w))
    cols = np.fromiter((k[1] for k in edge_w), dtype=np.int32, count=len(edge_w))
    wts = np.fromiter(edge_w.values(), dtype=np.float64, count=len(edge_w))
    adjacency = csr_matrix((wts, (rows, cols)), shape=(n_nodes, n_nodes))

    def _reconstruct_path(pred_row: np.ndarray, s: int, t: int) -> list[Any] | None:
        """Walk predecessors from t back to s; None if unreachable."""
        if not np.isfinite(pred_row[t]) and pred_row[t] == -9999:
            return None
        path = []
        cur = t
        while cur != s:
            if cur < 0 or cur == -9999:
                return None
            path.append(node_list[cur])
            cur = int(pred_row[cur])
            if len(path) > n_nodes:  # cycle guard; Dijkstra shouldn't produce one
                return None
        path.append(node_list[s])
        path.reverse()
        return path

    rd = RouteData()
    n_unroutable = 0
    origins = sorted(by_origin_node, key=lambda n: str(n))
    chunk_size = 64
    for start in range(0, len(origins), chunk_size):
        chunk = origins[start : start + chunk_size]
        src_ix = np.array([node_ix[o] for o in chunk], dtype=np.int32)
        _, pred = cs_dijkstra(
            adjacency,
            directed=True,
            indices=src_ix,
            return_predecessors=True,
            unweighted=False,
        )
        for ci, o_node in enumerate(chunk):
            if start + ci < len(origins) and ((start + ci) % 200 == 0):
                if progress:
                    print(
                        f"  dijkstra {start + ci + 1}/{len(origins)} origins",
                        end="\r",
                        flush=True,
                    )
            s = int(src_ix[ci])
            for od in by_origin_node[o_node]:
                t = node_ix[od["_dest_node"]]
                node_path = _reconstruct_path(pred[ci], s, t)
                if node_path is None or len(node_path) < 2:
                    # Unroutable pair: the destination isn't reachable from
                    # the origin in the bike network. Drop it — we never draw
                    # a ride "as the crow flies", so it gets no route and
                    # stays out of rd.routes / by_od (and therefore out of
                    # the widget payload and parquet export downstream).
                    n_unroutable += 1
                    continue
                polyline, exact = _path_geometry(graph, node_path)
                # Undirected segment keys crossed by this path, appended as
                # the path is painted below (the entry holds the same list
                # object, so it fills in without re-linking).
                edge_keys: list[tuple] = []
                entry = {
                    "origin": od["origin"],
                    "destination": od["destination"],
                    "path": polyline,
                    "trips": od["trips"],
                    "exact": exact,
                    "edges": edge_keys,
                }
                rd.routes.append(entry)
                rd.by_od[f"{entry['origin']}{OD_KEY_SEP}{entry['destination']}"] = entry
                # Paint volume onto the network edges + intersections along the path.
                for u, v in pairwise(node_path):
                    key = (min(u, v), max(u, v))
                    edge_keys.append(key)
                    rd.edge_flow[key] = rd.edge_flow.get(key, 0.0) + od["trips"]
                    if key not in rd.edge_names:
                        rd.edge_names[key] = _edge_name(graph, u, v)
                    if key not in rd.edge_geometry:
                        seg, _ = _path_geometry(graph, [u, v])
                        rd.edge_geometry[key] = seg
                for n in node_path:
                    rd.node_flow[n] = rd.node_flow.get(n, 0.0) + od["trips"]
    if progress and origins:
        print()

    # --- Aggregate tables --------------------------------------------------------
    if rd.edge_flow:
        rows = [
            {"street": rd.edge_names.get(key, ""), "volume": vol}
            for key, vol in rd.edge_flow.items()
        ]
        rd.street_traffic = (
            pd.DataFrame(rows).sort_values("volume", ascending=False).reset_index(drop=True)
        )
    else:
        rd.street_traffic = pd.DataFrame(columns=["street", "volume"])

    if rd.node_flow:
        rows = []
        for n, vol in rd.node_flow.items():
            lng, lat = _node_xy(graph, n)
            rd.node_coords[n] = (lng, lat)
            rows.append({"lat": lat, "lng": lng, "volume": vol})
        rd.intersection_traffic = (
            pd.DataFrame(rows).sort_values("volume", ascending=False).reset_index(drop=True)
        )
    else:
        rd.intersection_traffic = pd.DataFrame(columns=["lat", "lng", "volume"])

    if progress:
        print(
            f"Done: {len(rd.routes)} routes ({n_unroutable} unroutable pairs "
            f"dropped), {len(rd.edge_flow)} street segments, "
            f"{len(rd.node_flow)} intersections."
        )
    return rd


def _edge_name(graph: nx.MultiDiGraph, u: Any, v: Any) -> str:
    """Street name for the (u, v) edge (first named parallel edge wins)."""
    try:
        edges = graph[u][v]
    except KeyError:
        return ""
    for data in edges.values():
        name = data.get("name")
        if name:
            return str(name)
    return ""


def _node_xy(graph: nx.MultiDiGraph, node: Any) -> tuple[float, float]:
    """Return ``(lng, lat)`` for a graph node under either id convention.

    Overpass-built graphs may carry ``(lng, lat)`` tuple node ids (older
    osmnx behavior); local-file graphs carry integer OSM ids with the
    coordinates in ``x``/``y`` node attributes.
    """
    if isinstance(node, tuple):
        return float(node[0]), float(node[1])
    d = graph.nodes[node]
    return float(d["x"]), float(d["y"])


def _path_geometry(graph: nx.MultiDiGraph, node_path: list[Any]) -> tuple[list[list[float]], bool]:
    """Build the [[lng, lat], ...] polyline for a node path.

    Uses the OSM edge ``geometry`` (a shapely LineString) when present —
    osmnx only attaches that to *simplified* edges. Otherwise each hop is
    drawn as a straight node-to-node segment, which reproduces the street
    geometry for ordinary unsimplified edges (they *are* the segment
    between their endpoints). ``exact`` is False only when an edge is
    genuinely missing from the graph (hop approximated by endpoints).
    """
    path: list[list[float]] = []
    exact = True
    for u, v in pairwise(node_path):
        ux, uy = _node_xy(graph, u)
        vx, vy = _node_xy(graph, v)
        geom = None
        try:
            edges = graph[u][v]
            data = min(edges.values(), key=lambda d: float(d.get("length", 0.0)))
            geom = data.get("geometry")
        except KeyError:
            exact = False
        seg: list[list[float]] | None = None
        if geom is not None:
            coords = [(float(x), float(y)) for x, y in geom.coords]
            # Normalize direction so the segment starts at u.
            du = (coords[0][0] - ux) ** 2 + (coords[0][1] - uy) ** 2
            dv = (coords[-1][0] - vx) ** 2 + (coords[-1][1] - vy) ** 2
            if dv < du:
                coords.reverse()
            seg = [[round(c[0], _COORD_NDIGITS), round(c[1], _COORD_NDIGITS)] for c in coords]
        if seg is None or len(seg) < 2:
            seg = [
                [round(ux, _COORD_NDIGITS), round(uy, _COORD_NDIGITS)],
                [round(vx, _COORD_NDIGITS), round(vy, _COORD_NDIGITS)],
            ]
        if path:
            # Skip the duplicate junction vertex between consecutive segments.
            if len(seg) > 1 and path[-1] == seg[0]:
                path.extend(seg[1:])
            else:
                path.extend(seg)
        else:
            path = seg
    return path, exact
