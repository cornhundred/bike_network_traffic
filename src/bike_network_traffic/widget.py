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
    spatial_mix = traitlets.Float(0.0).tag(sync=True)

    # Per-cluster alpha-shape neighborhoods. See ``nbhd.compute_cluster_alpha_shapes``
    # for the wire format. Empty dict disables the neighborhood layer entirely.
    cluster_polygons = traitlets.Dict(default_value={}).tag(sync=True)
    # Index into ``cluster_polygons["levels_miles"]``. Driven by the resolution slider.
    alpha_index = traitlets.Int(4).tag(sync=True)
    # UI toggles surfaced as buttons in the widget control panel.
    show_neighborhoods = traitlets.Bool(True).tag(sync=True)
    show_stations = traitlets.Bool(True).tag(sync=True)
    # Ambient simulated (markov-chain) ride swarm — off by default so the
    # real-ride player is the primary view; the topbar "Rides" button turns
    # the simulated comparison swarm back on.
    show_rides = traitlets.Bool(False).tag(sync=True)
    # Street-network route overlays: aggregated street traffic polylines,
    # intersection hotspots, and the OD->polyline lookup used by the ride
    # simulator. Populated via ``routes_payload`` /
    # ``bike_network_traffic.routes.RouteData.to_widget_payload``; empty
    # dict keeps the map in straight-line (as-the-crow-flies) mode.
    routes_payload = traitlets.Dict(default_value={}).tag(sync=True)
    show_routes = traitlets.Bool(True).tag(sync=True)
    # Real-ride playback: columnar, timestamped trip table for the widget's
    # month timeline player. Populated via
    # ``bike_network_traffic.rides.build_rides_payload``; an empty dict hides
    # the playback bar. Each ride is a *real observed* trip, so its street
    # polyline already exists in ``routes_payload.route_by_od``.
    rides_payload = traitlets.Dict(default_value={}).tag(sync=True)
    # Toggles the real-ride dot layer (the playback bar's play button turns
    # it on). Independent of ``show_rides`` so real and simulated rides can
    # be compared side by side.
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
    # Number of simultaneously animated bike rides in the ambient
    # (no selection) state. Driven by the topbar "Rides" slider; 1..20000.
    # When the user makes a *narrow* selection (single station or matrix
    # cell), the JS side scales this down to ~10% so the rides don't
    # drown out the in/out lines. *Dendrogram / category* selections
    # scale by selection_size / total_stations, so per-station ride
    # density stays constant whether the cluster is large or small.
    n_rides = traitlets.Int(10000).tag(sync=True)

    # Sparse top-K destination distribution per origin station. The JS-side
    # ride simulator samples from this to animate ~1000 simultaneous bike
    # rides on the map. Format::
    #
    #   {origin_name: [[dest_name, weight], ...]}
    #
    # Weights are raw probabilities (0..1) summed over the kept K
    # destinations; the JS sampler renormalizes to a CDF. See
    # ``viz.compute_transition_topk``.
    transition_topk = traitlets.Dict(default_value={}).tag(sync=True)
    # Per-station total outflow (raw trip counts originating at each
    # station). Used by the JS ride simulator to weight the initial
    # ~1000-bike seed and the rebalancing teleport target so busy
    # departure hubs get proportionally more bikes — matching how
    # bike-share organizations physically redistribute. Empty dict means
    # the JS side will fall back to the chain's stationary distribution.
    # Format: ``{station_name: int_count}``.
    station_outflow = traitlets.Dict(default_value={}).tag(sync=True)
