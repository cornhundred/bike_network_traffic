"""Higher-level helpers that wrap Celldega + the deck.gl flow widget.

These keep the notebooks short by hiding the two-pass clustering trick
(cluster once to read flat labels off the dendrogram, then re-cluster with
those labels in metadata so the dendrogram colorbar matches the map) and
the UMAP-on-the-map embedding.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from bike_network_traffic.nbhd import (
    DEFAULT_LEVELS_MILES,
    compute_cluster_alpha_shapes,
    compute_cluster_color_list,
    compute_cluster_names,
    compute_nbhd_resolutions,
)
from bike_network_traffic.util import (
    DEFAULT_STATION_PALETTE_HEX,
    build_coord_df,
    hex_palette_to_rgb,
)
from bike_network_traffic.widget import BikeFlowMapWidget

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "compute_station_outflow",
    "compute_transition_topk",
    "filter_top_destinations",
    "flat_clusters_from_matrix",
    "link_flow_to_clustergram",
    "make_flow_widget",
    "make_station_clustergram",
]


def compute_station_outflow(
    trips: pd.DataFrame,
    *,
    station_col: str = "start_station_name",
) -> dict[str, int]:
    """Per-station outflow counts (number of trips originating at each station).

    Returned as ``{station_name: int_count}`` and shipped to the JS-side
    ride simulator so the initial ~1000-bike seed and the rebalancing
    teleport target are weighted by *true* trip volume rather than the
    stationary-distribution approximation used when raw trips are
    unavailable.
    """
    if trips is None or len(trips) == 0:
        return {}
    grouped = trips.dropna(subset=[station_col]).groupby(station_col).size()
    return {str(name): int(count) for name, count in grouped.items()}


def compute_transition_topk(
    transition_prob: pd.DataFrame,
    k: int = 50,
    *,
    min_weight: float = 1e-4,
) -> dict[str, list[list]]:
    """Sparse top-K destination distribution per origin station.

    Returned shape is ``{origin_name: [[dest_name, weight], ...]}`` with each
    list sorted by descending weight, truncated at ``k``, and filtered to
    entries with ``weight >= min_weight``. The JS-side ride simulator
    renormalizes the kept entries to a CDF for sampling and uses them as
    the transition kernel of a markov-chain random walk: each "ride" hops
    from station to station, sampling its next destination from the
    current station's distribution. K=50 gives the walk enough variety
    that rides don't get stuck oscillating between two popular endpoints,
    while keeping the wire payload to a few MB before gzip (well within
    what static HTML embeds can carry).
    """
    import numpy as np

    out: dict[str, list[list]] = {}
    if transition_prob is None or len(transition_prob) == 0:
        return out
    # `transition_prob` is column-normalized: rows are destinations,
    # columns are origins, and each *column* sums to 1.0. So for each
    # origin (column j) we collect the top-K destinations (row indices
    # with the largest column-j values).
    dests = transition_prob.index.astype(str).to_numpy()
    arr = transition_prob.to_numpy()
    keep = max(1, int(k))
    for j, origin in enumerate(transition_prob.columns.astype(str)):
        col = arr[:, j]
        if not np.any(col > 0):
            continue
        if col.size > keep:
            top_ix = np.argpartition(col, -keep)[-keep:]
            top_ix = top_ix[np.argsort(-col[top_ix])]
        else:
            top_ix = np.argsort(-col)
        entries = [[str(dests[i]), float(col[i])] for i in top_ix if float(col[i]) >= min_weight]
        if entries:
            out[str(origin)] = entries
    return out


def filter_top_destinations(
    transition_prob: pd.DataFrame,
    k: int,
    *,
    min_weight: float = 0.0,
) -> pd.DataFrame:
    """Sparse copy of ``transition_prob`` keeping the top-K destinations per origin.

    ``transition_prob`` is column-normalized (rows = destinations, cols =
    origins, each column sums to 1.0), so every column is one origin
    station's full destination distribution. Most of that distribution is
    noise: the long tail of rarely-traveled station pairs. Keeping only the
    ``k`` strongest destinations per origin — and zeroing the rest — is the
    main dimensionality/noise knob for the pipeline. Apply the result *before*
    ``make_station_clustergram`` and ``make_flow_widget`` so clustering, flow
    arcs, and the ride simulator all see the same sparsified matrix:

        tp = filter_top_destinations(ds.transition_prob, k=10, min_weight=1e-4)
        _, cgm, cluster_map = make_station_clustergram(tp, n_clusters=100)
        flow = make_flow_widget(ds.stations, tp, cluster_map, trips=ds.trips)

    Surviving entries keep their true origin-conditional probability (no
    renormalization), so a column's remaining mass is the share of that
    origin's trips the filter retains. ``min_weight`` additionally zeros
    survivors below an absolute probability cutoff (same semantics as
    :func:`compute_transition_topk`, whose non-zero selection this function
    matches exactly for equal ``k``/``min_weight``).

    Returns a new DataFrame with identical index/columns; the input is not
    modified. ``k >= n_destinations`` is a no-op apart from ``min_weight``.
    """
    import numpy as np
    import pandas as pd

    if transition_prob is None or len(transition_prob) == 0:
        return transition_prob
    arr = transition_prob.to_numpy(dtype=float)
    n_rows = arr.shape[0]
    keep = min(max(1, int(k)), n_rows)
    out = arr.copy()
    if keep < n_rows:
        # Per-column top-`keep` selection: argpartition on the negated column
        # puts the k largest values in the first k slots (unordered), same
        # tie behavior as compute_transition_topk.
        part = np.argpartition(-arr, kth=keep - 1, axis=0)[:keep]
        mask = np.zeros_like(arr, dtype=bool)
        mask[part, np.arange(arr.shape[1])[None, :]] = True
        out[~mask] = 0.0
    if min_weight > 0:
        out[out < float(min_weight)] = 0.0
    return pd.DataFrame(out, index=transition_prob.index, columns=transition_prob.columns)


def flat_clusters_from_matrix(mat: Any, n_clusters: int = 20) -> dict[str, int]:
    """Cut the dendrogram on a clustered ``celldega.clust.Matrix`` to get flat labels.

    Tries the column linkage first (matches the matrix's own column order in
    the Clustergram), falls back to the row linkage. Returns ``{}`` if no
    linkage was produced (e.g. matrix wasn't clustered yet).
    """
    import numpy as np
    from scipy.cluster.hierarchy import fcluster

    if mat is None or getattr(mat, "data", None) is None:
        return {}
    linkage_bundle = mat.viz.get("linkage") or {}
    for axis in ("col", "row"):
        Z = np.asarray(linkage_bundle.get(axis) or [], dtype=float)
        if Z.size == 0:
            continue
        try:
            labels = fcluster(Z, t=n_clusters, criterion="maxclust")
        except Exception:
            continue
        names = (
            mat.data.columns.astype(str).tolist()
            if axis == "col"
            else mat.data.index.astype(str).tolist()
        )
        if len(labels) != len(names):
            continue
        return {str(a): int(b) for a, b in zip(names, labels, strict=True)}
    return {}


def _station_palette_hex() -> list[str]:
    """Okabe-Ito + Celldega's default categorical palette, joined."""
    try:
        from celldega.clust.constants import _COLOR_PALETTE  # type: ignore[attr-defined]
    except Exception:
        _COLOR_PALETTE = ()
    okabe_ito = (
        "#E69F00",
        "#56B4E9",
        "#009E73",
        "#F0E442",
        "#0072B2",
        "#D55E00",
        "#CC79A7",
    )
    return list(okabe_ito) + list(_COLOR_PALETTE)


def make_station_clustergram(
    transition_prob: pd.DataFrame,
    n_clusters: int = 30,
    *,
    palette: list[str] | None = None,
    stations: pd.DataFrame | None = None,
) -> tuple[Any, Any, dict[str, int]]:
    """Two-pass clustering -> (matrix, Clustergram, cluster_map).

    Parameters
    ----------
    transition_prob
        Destination-probability DataFrame (rows=destinations, cols=origins).
    n_clusters
        Number of flat clusters to cut the column dendrogram into.
    palette
        Hex colors used to color the ``station_cluster`` metadata band; defaults
        to Okabe-Ito + the Celldega categorical palette.
    stations
        Optional station table (``station_name``/``lat``/``lng``). When given,
        the metadata band is colored with the same adjacency-aware per-cluster
        palette ``make_flow_widget`` puts on the map, so a cluster's color
        matches across the clustergram and the map. Without it the band falls
        back to plain ``palette[cid % len]`` cycling.

    Returns
    -------
    (mat, cgm, cluster_map)
        ``mat`` is a clustered ``celldega.clust.Matrix`` with ``station_cluster``
        in row+col metadata, ``cgm`` is the corresponding ``Clustergram``, and
        ``cluster_map`` maps station name -> cluster id (``int``).
    """
    import celldega as dega
    import pandas as pd

    palette = palette if palette is not None else _station_palette_hex()

    probe = dega.clust.Matrix(transition_prob)
    probe.cluster(force=True)
    cluster_map = flat_clusters_from_matrix(probe, n_clusters=n_clusters)

    def _label(name: str) -> str:
        return str(int(cluster_map.get(str(name), 0)))

    meta_row = pd.DataFrame(
        {"station_cluster": [_label(i) for i in transition_prob.index]},
        index=transition_prob.index,
    )
    meta_col = pd.DataFrame(
        {"station_cluster": [_label(i) for i in transition_prob.columns]},
        index=transition_prob.columns,
    )

    mat = dega.clust.Matrix(
        transition_prob,
        meta_row=meta_row,
        meta_col=meta_col,
        row_attr=["station_cluster"],
        col_attr=["station_cluster"],
        # Entity specs so the frontend (and linked widgets) know both axes
        # hold stations, not the default gene/cell-cluster pair.
        row_entity=("station", "name"),
        col_entity=("station", "name"),
    )
    mat.cluster(force=True)

    max_c = int(max(cluster_map.values(), default=0))
    cat_colors: dict[str, str] = {"0": "#b0b4be"}
    # Adjacency-aware band colors when station coords are available, so the
    # clustergram matches the map's neighborhood colors (make_flow_widget
    # computes the identical list from the same stations + cluster_map).
    color_list = (
        compute_cluster_color_list(stations, cluster_map, hex_palette_to_rgb(palette))
        if stations is not None
        else None
    )
    for cid in range(1, max_c + 1):
        if color_list is not None and cid - 1 < len(color_list):
            c = color_list[cid - 1]
            cat_colors[str(cid)] = f"#{int(c[0]):02x}{int(c[1]):02x}{int(c[2]):02x}"
        else:
            cat_colors[str(cid)] = palette[(cid - 1) % len(palette)]
    mat.set_global_cat_colors(cat_colors)
    mat.make_viz()

    cgm = dega.viz.Clustergram(matrix=mat)
    return mat, cgm, cluster_map


def make_stacked_clustergram(
    od_mat: Any,
    streets_mat: Any | None,
    *,
    od_name: str = "Station to station",
    streets_name: str = "Station by street",
    width: int | None = None,
    height: int | None = None,
) -> Any:
    """One Clustergram holding both matrices, switched with a dropdown.

    ``od_mat`` is the clustered station->station destination-probability
    matrix; ``streets_mat`` (optional) is the clustered station x
    outbound-street share matrix (rows=streets, cols=stations). Celldega
    renders the dropdown client-side (``active_matrix`` trait) — no kernel
    needed in exported HTML. Each matrix carries entity specs (station /
    street) so linked widgets can tell a street click from a station click.
    Returns ``None`` when there is nothing to show.

    ``width``/``height`` size the Clustergram's canvas in pixels (Celldega's
    default is 500x500). The demo-page exporter passes pane-filling values
    (see ``export_month_parquet._write_demo_page``); ``None`` keeps the
    Celldega default for standalone/notebook use.
    """
    import celldega as dega

    size: dict[str, int] = {}
    if width is not None:
        size["width"] = int(width)
    if height is not None:
        size["height"] = int(height)
    if streets_mat is None:
        return dega.viz.Clustergram(matrix=od_mat, **size)
    return dega.viz.Clustergram(
        matrix={od_name: od_mat, streets_name: streets_mat},
        **size,
    )


def _finest_nbhd_cluster_map(nbhd_resolutions: list[dict] | None) -> dict[str, int]:
    """Station name -> cluster id for the finest neighborhood cut.

    Rebuilt from the finest payload's per-polygon ``members`` lists —
    the same join the JS uses to color station dots by their 260-cut
    neighborhood. Stations in too-small (<3) clusters have no polygon
    and therefore no entry here; callers fall back to the primary
    ``cluster_map`` for them.
    """
    if not nbhd_resolutions:
        return {}
    finest = max(nbhd_resolutions, key=lambda e: int(e.get("n_clusters") or 0))
    cmap: dict[str, int] = {}
    for poly in finest.get("polygons", []):
        cid = int(poly.get("cluster_id") or 0)
        if cid <= 0:
            continue
        for name in poly.get("members") or []:
            cmap[str(name)] = cid
    return cmap


def make_flow_widget(
    stations: pd.DataFrame,
    transition_prob: pd.DataFrame,
    cluster_map: dict[str, int] | None = None,
    *,
    trips: pd.DataFrame | None = None,
    width: int = 560,
    height: int = 700,
    palette: list[str] | None = None,
    debug: bool = False,
    nbhd_levels_miles: tuple[float, ...] | None = None,
    nbhd_default_index: int = 6,
    nbhd_resolutions: list[dict] | None = None,
    routes: Any = None,
    rides: Any = None,
    parquet_url: str | None = None,
    infra_index: dict | None = None,
    infra_month: str = "",
    infra_base: str = "",
    basemap_url: str | None = None,
    basemap_tile_size: int | None = None,
    basemap_attribution: str | None = None,
    basemap_attribution_url: str | None = None,
    neighborhood_refs: list[dict] | None = None,
) -> BikeFlowMapWidget:
    """Build a :class:`BikeFlowMapWidget` populated from a stations + matrix pair.

    (The old UMAP embedding + ``spatial_mix`` geographic<->embedding morph was
    removed — the map is geographic-only now; the bike-infrastructure layers
    took the morph slider's place in the control panel.)

    ``routes`` optionally accepts a :class:`bike_network_traffic.routes.RouteData`
    (see :func:`bike_network_traffic.routes.estimate_routes`); when provided,
    the map gains street-level route overlays (red traffic polylines whose
    opacity tracks trip volume, intersection hotspots) and selection-driven
    OD route highlights.

    ``rides`` is deprecated / inert: it used to enable the real-ride playback
    player (a month-timeline play bar streaming observed rides along street
    routes). The front-end no longer renders ride dots, so the payload is
    accepted for backwards compatibility but ignored.

    ``parquet_url`` optionally points the widget at a directory of parquet
    sidecars (see :func:`bike_network_traffic.parquet_export.export_month`:
    ``manifest.json`` + ``routes``/``edges``/``hotspots`` parquet). The
    front-end then streams them over HTTP row-group by row-group instead of
    embedding the payload as JSON — the path for NYC-scale months whose
    embedded payloads exceed git's 100 MB per-file limit. The host must serve
    CORS (GitHub Pages does); files at or below 24 MB are fetched in a single
    request, larger ones stream range-by-range. When set, it overrides the
    embedded ``routes`` payload.

    The ``basemap_*`` kwargs optionally point the map at an XYZ tile template
    you have access to (Mapbox, MapTiler, Stadia, a self-hosted tileserver,
    ...) instead of the default public OSM tiles; pair a custom
    ``basemap_url`` with the provider's required ``basemap_attribution`` /
    ``basemap_attribution_url`` strings and ``basemap_tile_size`` if the
    tiles aren't 256px.
    """
    palette = palette if palette is not None else _station_palette_hex()
    cluster_map = cluster_map or {}

    coord_df = build_coord_df(stations)
    coord_df["cluster_id"] = (
        coord_df["station_name"].astype(str).map(cluster_map).fillna(0).astype(int)
    )

    flow = BikeFlowMapWidget(width=width, height=height, debug=debug)
    # Optional basemap override (XYZ template from a provider you have access
    # to; defaults to the public OSM tiles when left as None).
    if basemap_url:
        flow.basemap_url = str(basemap_url)
    if basemap_tile_size:
        flow.basemap_tile_size = int(basemap_tile_size)
    if basemap_attribution:
        flow.basemap_attribution = str(basemap_attribution)
    if basemap_attribution_url:
        flow.basemap_attribution_url = str(basemap_attribution_url)
    # Neighborhood cut first: the station-dot palette is computed from
    # the finest (260-cluster) cut, not the primary clustering, so the
    # JS's palette[(id-1) % len] lookup resolves each drawn neighborhood
    # to its own adjacency-aware color (see _finest_nbhd_cluster_map).
    # Falls back to the primary cluster_map when no cut ships (legacy).
    if nbhd_resolutions is None:
        nbhd_resolutions = compute_nbhd_resolutions(
            transition_prob,
            stations,
            neighborhood_refs=neighborhood_refs,
        )
    color_map = _finest_nbhd_cluster_map(nbhd_resolutions) or (cluster_map or {})
    pal_rgb = hex_palette_to_rgb(palette or list(DEFAULT_STATION_PALETTE_HEX))
    flow.palette_rgb = compute_cluster_color_list(stations, color_map, pal_rgb)
    flow.stations = [
        {
            "name": str(r.station_name),
            "lat": float(r.lat),
            "lng": float(r.lng),
            "station_id": str(r.station_id),
            "cluster_id": int(r.cluster_id),
        }
        for r in coord_df.itertuples()
    ]
    flow.edge_index = {}
    flow.transition_topk = compute_transition_topk(transition_prob)
    # If raw trips were passed through, ship per-station outflow counts.
    # Deprecated / inert: this weighted the removed JS ride simulator; kept
    # for backwards compatibility with existing widget state.
    if trips is not None:
        flow.station_outflow = compute_station_outflow(trips)

    # Street-network route overlays (optional). RouteData is imported lazily
    # only duck-typed via to_widget_payload so viz.py has no hard dependency
    # on the osmnx-backed routes extra.
    if routes is not None:
        flow.routes_payload = routes.to_widget_payload()

    # Real-ride playback table (optional). ``rides=True`` builds it from the
    # trips table and a dict ships as-is; the front-end plays the observed
    # trips back across the month's hours (play/pause + scrubber + speed),
    # each dot following its pre-computed street polyline. See
    # rides.build_rides_payload for the wire format.
    if rides is not None:
        if rides is True:
            if trips is None:
                raise ValueError("rides=True requires the raw trips=... table")
            from bike_network_traffic.rides import build_rides_payload

            rides = build_rides_payload(trips, stations)
        if rides:
            flow.rides_payload = rides

    # Parquet sidecar streaming (optional). When set, the JS side fetches
    # manifest.json + parquet row groups over HTTP and decodes them into the
    # routes_payload observable, so the embedded payload above becomes
    # irrelevant. See parquet_export.py.
    if parquet_url:
        flow.parquet_url = str(parquet_url)

    # Bike-infrastructure snapshot registry (scripts/export_bike_infra.py):
    # embed the index so the JS topbar can offer the month dropdown; the
    # selected month's parquet streams from infra_base (e.g. "../infra/").
    # Defaults to the registry's latest month when none is given.
    if infra_index:
        flow.infra_index = dict(infra_index)
        if not infra_month:
            infra_month = str(infra_index.get("latest") or "")
    if infra_month:
        flow.infra_month = str(infra_month)
    if infra_base:
        flow.infra_base = str(infra_base)

    levels = nbhd_levels_miles or DEFAULT_LEVELS_MILES
    polygons = compute_cluster_alpha_shapes(stations, cluster_map, levels_miles=levels)
    # Human-readable neighborhood names, shown on polygon hover. Keyed by
    # cluster_id to match the polygon wire format; the JS side reads
    # ``cluster_polygons.names``. When ``neighborhood_refs`` is given (the
    # name/lat/lng lists from scripts/fetch_neighborhood_refs.py — official
    # NYC NTAs, DC Neighborhood Clusters, curated Greater Boston/Chicago),
    # those real names win over station-name-derived labels.
    polygons["names"] = compute_cluster_names(stations, cluster_map, neighborhood_refs)
    flow.cluster_polygons = polygons
    flow.alpha_index = max(0, min(int(nbhd_default_index), len(levels) - 1))
    # Neighborhood layer: computed above (for the palette) when not
    # passed in; pass a prebuilt list to override, or ``[]`` to keep
    # the legacy single-resolution layer.
    flow.nbhd_resolutions = list(nbhd_resolutions or [])
    return flow


def link_flow_to_clustergram(flow: BikeFlowMapWidget, cgm: Any) -> None:
    """Wire ``jsdlink``s between the flow map and a Celldega ``Clustergram``.

    Frontend-only links so the pair survives in static HTML (no kernel needed).
    """
    from ipywidgets import jsdlink

    jsdlink((cgm, "click_info"), (flow, "click_info"))
    jsdlink((cgm, "selected_rows"), (flow, "selected_rows"))
    jsdlink((cgm, "selected_cols"), (flow, "selected_cols"))
    jsdlink((cgm, "matrix_slice_result"), (flow, "matrix_axis_slice"))
    jsdlink((flow, "matrix_slice_request_out"), (cgm, "matrix_slice_request"))
    jsdlink((cgm, "row_names"), (flow, "cg_row_names"))
    jsdlink((cgm, "col_names"), (flow, "cg_col_names"))
