from __future__ import annotations

from pathlib import Path

import anywidget
import traitlets

_BUNDLE = Path(__file__).resolve().parent / "bundled" / "widget.js"


class BikeFlowMapWidget(anywidget.AnyWidget):
    """Deck.gl map of bike stations with flows, synced with a Celldega clustergram via traitlets."""

    _esm = _BUNDLE

    stations = traitlets.List(trait=traitlets.Dict(), default_value=[]).tag(sync=True)
    edge_index = traitlets.Dict(default_value={}).tag(sync=True)
    click_info = traitlets.Dict(default_value={}).tag(sync=True)
    selected_rows = traitlets.List(default_value=[]).tag(sync=True)
    selected_cols = traitlets.List(default_value=[]).tag(sync=True)
    width = traitlets.Int(560).tag(sync=True)
    height = traitlets.Int(800).tag(sync=True)
    debug = traitlets.Bool(False).tag(sync=True)
    palette_rgb = traitlets.List(default_value=[]).tag(sync=True)
    matrix_axis_slice = traitlets.Dict(default_value={}).tag(sync=True)
    matrix_slice_request_out = traitlets.Dict(default_value={}).tag(sync=True)
    cg_row_names = traitlets.List(default_value=[]).tag(sync=True)
    cg_col_names = traitlets.List(default_value=[]).tag(sync=True)

    # Per-cluster alpha-shape neighborhoods. See ``nbhd.compute_cluster_alpha_shapes``
    # for the wire format. Empty dict disables the neighborhood layer entirely.
    cluster_polygons = traitlets.Dict(default_value={}).tag(sync=True)
    # Index into ``cluster_polygons["levels_miles"]``. Fixed at the default
    # level (the resolution slider was removed; the alpha radius stays put).
    alpha_index = traitlets.Int(6).tag(sync=True)
    # UI toggles surfaced as buttons in the widget control panel.
    show_neighborhoods = traitlets.Bool(True).tag(sync=True)
    # Stations are shown by default but kept small (see the JS station
    # radii + station_size_mult slider); they stay pickable so a click
    # selects the station's in/out routes.
    show_stations = traitlets.Bool(True).tag(sync=True)
    # Map-only full-page mode: the widget pins itself to the whole browser
    # viewport (fixed positioning) instead of sitting inside its ipywidgets
    # layout box. Set by the sidecar exporter for demo_map_only.html; the
    # quad view uses its own ?quad=1 URL flag instead.
    full_page = traitlets.Bool(False).tag(sync=True)
    # Split-view mode: size the widget's root to its ipywidgets container
    # (100% x 100%) instead of the px ``width``/``height`` traitlets, so the
    # map fills whatever viewport-fraction pane the demo page's CSS grid gives
    # it (the celldega-app linked-panels pattern). Set by the sidecar
    # exporter for the linked demo_widget.html split view.
    fill_parent = traitlets.Bool(False).tag(sync=True)
    # Neighborhood layer: a list of ``cluster_polygons``-shaped payloads
    # (the default is a single granular 260-cluster cut; the JS draws the
    # finest entry when a list is shipped, with no resolution slider).
    # Each entry: ``{n_clusters, levels_miles, polygons, names}`` where
    # every polygon entry may carry ``members`` (the cluster's station
    # names). When non-empty it REPLACES ``cluster_polygons`` as the
    # drawn layer. Built by ``nbhd.compute_nbhd_resolutions``.
    nbhd_resolutions = traitlets.List(default_value=[]).tag(sync=True)
    # Floor for the JS auto-fit landing zoom (fitViewState in the widget JS),
    # computed from the stations' extent. Higher = the map opens closer to
    # street level. Default 10 = city-level view; the Boston sidecar demo
    # pages raise it to 11.5 (~3x closer) so Bluebikes' compact
    # Boston/Cambridge footprint opens with street names legible.
    fit_zoom_min = traitlets.Float(10.0).tag(sync=True)
    # Optional absolute center override for the JS auto-fit landing view
    # (fitViewState). 0.0 = use the station-bounds midpoint. Boston's demo
    # pages set (42.350, -71.078): its bounds stretch to the northern
    # suburbs (lat mid ~42.395), which would land the view north of Roxbury
    # / the South End.
    fit_center_lat = traitlets.Float(0.0).tag(sync=True)
    fit_center_lng = traitlets.Float(0.0).tag(sync=True)
    # Bike-infrastructure snapshot registry (data/<city>/infra/index.json,
    # written by scripts/export_bike_infra.py): {"city": ..., "latest":
    # "YYYY-MM", "snapshots": [{"month", "file", "rows", "bytes", "source"},
    # ...]}. The JS topbar shows an "Infra" month dropdown when snapshots
    # ship with the page; selecting one streams <infra_base><file> (a parquet
    # of gray track-bookend segments framing the red routes). Empty = hidden.
    infra_index = traitlets.Dict(default_value={}).tag(sync=True)
    # Currently selected snapshot month ("YYYY-MM"); the demo-page generator
    # defaults it to the registry's latest. Empty = load nothing.
    infra_month = traitlets.Unicode("").tag(sync=True)
    # Base URL for snapshot parquet files, resolved relative to the sidecar
    # URL (e.g. "../infra/" from the data/<city>/<YYYY-MM>/ demo pages).
    infra_base = traitlets.Unicode("").tag(sync=True)
    # Deprecated / no-op: the *simulated* markov ride swarm (dots drawn from
    # the transition distribution) was removed from the front-end; real-ride
    # playback (``rides_payload`` / ``show_real_rides``) is the only ride
    # layer. Kept so existing widget state and notebooks keep working.
    show_rides = traitlets.Bool(False).tag(sync=True)
    # Street-network route overlays: aggregated street traffic polylines,
    # intersection hotspots, and the OD->polyline lookup used by the
    # selection highlight. Populated via ``routes_payload`` /
    # ``bike_network_traffic.routes.RouteData.to_widget_payload`` (or
    # streamed from parquet sidecars via ``parquet_url``); empty dict keeps
    # the street overlays hidden.
    routes_payload = traitlets.Dict(default_value={}).tag(sync=True)
    show_routes = traitlets.Bool(True).tag(sync=True)
    # Real-ride playback table: the columnar trip timeline for the widget's
    # month player (see ``bike_network_traffic.rides``). Every dot is an
    # *actual observed trip* routed over its pre-computed street polyline;
    # the playback bar (play/pause, hour scrubber, speed) streams them
    # across the month's hours. Populated via ``rides=True`` / a dict here,
    # or streamed from ``rides.parquet`` when ``parquet_url`` is set.
    rides_payload = traitlets.Dict(default_value={}).tag(sync=True)
    # Toggles the real-ride dot layer; the play button in the widget's
    # playback bar flips this (and Python stays the source of truth).
    show_real_rides = traitlets.Bool(False).tag(sync=True)
    # Optional parquet sidecar streaming. When set, the JS side fetches
    # ``<parquet_url>/manifest.json`` plus routes/rides/edges/hotspots
    # parquet over HTTP range requests (see
    # ``bike_network_traffic.parquet_export.export_month`` and
    # ``js/parquet_loader.mjs``) instead of relying on the embedded
    # ``routes_payload`` / ``rides_payload`` JSON — the decode path for
    # NYC-scale months that would otherwise blow past git's 100 MB per-file
    # limit. Point it at a directory served with CORS + ``Accept-Ranges``
    # (GitHub Pages qualifies); decoded row groups land in the same
    # ``routes_payload`` / ``rides_payload`` observables. Empty string keeps
    # the embedded-payload mode.
    parquet_url = traitlets.Unicode("").tag(sync=True)
    # Basemap raster tiles (deck.gl TileLayer XYZ template). The default is the
    # public OSM Standard tile service — fine for light, personal use per OSM's
    # Tile Usage Policy, but not for heavy or commercial traffic. Point this at
    # a provider you have access to (Mapbox, MapTiler, Stadia, Thunderforest,
    # a self-hosted tileserver, ...) and set the matching attribution strings
    # to satisfy the provider's terms:
    #
    #     flow.basemap_url = "https://tiles.stadiamaps.com/tiles/alidade_smooth/{z}/{x}/{y}.png?api_key=KEY"
    #     flow.basemap_attribution = "© Stadia Maps, © OpenStreetMap contributors"
    #     flow.basemap_attribution_url = "https://stamen.com/legal/#attributions"
    basemap_url = traitlets.Unicode("https://tile.openstreetmap.org/{z}/{x}/{y}.png").tag(sync=True)
    # Pixel size the URL template serves (256 for the OSM/MapTiler/Stadia/
    # Mapbox raster endpoints; some providers serve 512px tiles).
    basemap_tile_size = traitlets.Int(256).tag(sync=True)
    basemap_attribution = traitlets.Unicode("© OpenStreetMap contributors").tag(sync=True)
    basemap_attribution_url = traitlets.Unicode("https://www.openstreetmap.org/copyright").tag(
        sync=True
    )
    # Deprecated / no-op: sized the ambient simulated ride swarm; the
    # front-end no longer renders ride dots. Kept for backwards
    # compatibility with existing widget state and notebooks.
    n_rides = traitlets.Int(10000).tag(sync=True)

    # Sparse top-K destination distribution per origin station. Deprecated /
    # no-op for the front-end (it powered the removed ride simulator); kept
    # for backwards compatibility. Format::
    #
    #   {origin_name: [[dest_name, weight], ...]}
    #
    # Weights are raw probabilities (0..1) summed over the kept K
    # destinations; the JS sampler renormalizes to a CDF. See
    # ``viz.compute_transition_topk``.
    transition_topk = traitlets.Dict(default_value={}).tag(sync=True)
    # Per-station total outflow (raw trip counts originating at each
    # station). Deprecated / no-op for the front-end (it weighted the
    # removed ride simulator's seed + rebalance teleports); kept for
    # backwards compatibility. Format: ``{station_name: int_count}``.
    station_outflow = traitlets.Dict(default_value={}).tag(sync=True)
