"""CLI: pre-compute a month's routes + ride timeline into parquet sidecars.

Usage::

    .venv/bin/python scripts/export_month_parquet.py boston 2026 3 \
        --out data/boston/2026-03 [--compression zstd|snappy] \
        [--route-row-group-size 5000] [--volume-coverage 1.0]

Writes ``routes.parquet`` + ``rides.parquet`` + ``edges.parquet`` +
``hotspots.parquet`` + ``manifest.json`` into ``--out``; see
``bike_network_traffic.parquet_export`` for the wire format. Requires the
``export`` extra (pyarrow) and, unless the OSM graph for the city is already
cached, network access (Overpass/Geofabrik + trip data).

Quick local play (serve-the-repo + streaming demo page, hundredfootapp-style
"one command up" but npm-driven — no new dependencies)::

    1. npm --prefix js run serve     # serves the repo root on :8765
    2. .venv/bin/python scripts/export_month_parquet.py boston 2026 3 \
           --out data/boston/2026-03 \
           --parquet-url http://localhost:8765/data/boston/2026-03

       -> writes ``demo_widget.html`` next to the sidecars: same widget, but
          routes/rides/edges/hotspots stream from ``--parquet-url`` over
          HTTP range requests instead of embedding ~68 MB of JSON. Re-running
          with an existing sidecar dir skips the slow route estimation
          (pass ``--force-rerun`` to redo), so this only regenerates the page.
       -> open http://localhost:8765/data/boston/2026-03/demo_widget.html

    Network-free loop (synthetic mini city, no OSM/trip downloads)::

       .venv/bin/python scripts/export_month_parquet.py synth 2026 3 \
           --out /tmp/synth --synthetic --force-rerun \
           --parquet-url http://localhost:8765/tmp/synth
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


def _synthetic_dataset() -> tuple[Any, Any, Any]:
    """Tiny network-free city (4x4 grid graph, 3 stations, 6 rides).

    Mirrors the fixtures in ``tests/test_parquet_export.py`` so the export
    + streaming demo path can be exercised without Overpass or trip data.
    Returns ``(trips, stations, graph)``.
    """
    import networkx as nx
    import pandas as pd

    g = nx.MultiDiGraph()
    nodes = {(i, j): (-71.0 + 0.01 * j, 42.0 + 0.01 * i) for i in range(4) for j in range(4)}
    for (i, j), n in nodes.items():
        for di, dj in [(0, 1), (1, 0), (0, -1), (-1, 0)]:
            if (i + di, j + dj) in nodes:
                g.add_edge(n, nodes[(i + di, j + dj)], length=1.0, name=f"Test St {i}")

    stations = pd.DataFrame(
        [
            {"station_id": 0, "station_name": "A", "lat": 42.00, "lng": -71.00},
            {"station_id": 1, "station_name": "B", "lat": 42.03, "lng": -71.00},
            {"station_id": 2, "station_name": "C", "lat": 42.03, "lng": -70.97},
        ]
    )
    base = pd.Timestamp("2026-03-01 00:37:00")
    rows = []
    for o, d, mins in [
        ("A", "B", 0),
        ("A", "B", 12),
        ("B", "A", 65),
        ("A", "C", 90),
        ("A", "C", 100),
        ("B", "C", 24 * 60 + 5),
    ]:
        start = base + pd.Timedelta(minutes=mins)
        rows.append(
            {
                "start_station_name": o,
                "end_station_name": d,
                "start_time": start,
                "end_time": start + pd.Timedelta(seconds=600),
            }
        )
    return pd.DataFrame(rows), stations, g


def _demo_matrix(stations: pd.DataFrame, trips: pd.DataFrame) -> Any:
    """Station-to-station transition matrix from a trip table.

    Rows = destinations, cols = origins, each column sums to 1.0 — the
    convention ``make_flow_widget`` expects (normally computed upstream by
    ``get_bike_data``; here derived directly so the synthetic path works).
    """
    counts = trips.groupby(["start_station_name", "end_station_name"]).size().unstack(fill_value=0)
    arr = counts.reindex(index=stations["station_name"], columns=stations["station_name"]).fillna(0)
    return (arr / arr.sum(axis=0).replace(0, 1)).astype(float)


_FLOW_CONFIG_TRAITS = (
    "stations",
    "edge_index",
    "palette_rgb",
    "transition_topk",
    "station_outflow",
    "cluster_polygons",
    "nbhd_resolutions",
    "alpha_index",
    "show_neighborhoods",
    "show_stations",
    "fit_zoom_min",
    "fit_center_lat",
    "fit_center_lng",
    "basemap_url",
    "basemap_tile_size",
    "basemap_attribution",
    "basemap_attribution_url",
    "infra_index",
    "infra_month",
    "infra_base",
    "parquet_url",
    "width",
    "height",
    "full_page",
    "fill_parent",
    "show_routes",
    "show_real_rides",
    "debug",
)


def _write_flow_config(out: Path, flow: Any) -> Path:
    """Dump the flow widget's synced traits as ``config.json``.

    The standalone host (``viewer.html``) fetches this instead of embedding
    widget state: a month switch is one JSON fetch + ``applyState()``, with
    the deck.gl instance and Clustergram untouched. The values are exactly
    the traits ``make_flow_widget`` set (JSON-native by construction).
    """
    config = {name: getattr(flow, name, None) for name in _FLOW_CONFIG_TRAITS}
    path = out / "config.json"
    path.write_text(json.dumps(config, separators=(",", ":")), encoding="utf-8")
    return path


def _write_demo_page(
    out: Path,
    sidecar_base: str,
    synthetic: bool = False,
    map_only: bool = False,
    stations: pd.DataFrame | None = None,
    tp: pd.DataFrame | None = None,
    data_base: str = "",
    write_html: bool = True,
) -> Path:
    """Write standalone artifacts (and optionally a demo page) into ``out``.

    Always writes the standalone-viewer artifacts — ``config.json``,
    ``*.h5ad`` and ``cgm/*.zarr`` — which ``viewer.html`` streams from.
    With ``write_html`` (the default, for local dev) it also embeds an
    anywidget demo page streaming the sidecar dir: linked mode
    (``map_only=False``) writes ``demo_widget.html`` (map + station
    clustergram + station x outbound-street clustergram) and map-only mode
    (``map_only=True``) writes ``demo_map_only.html`` (full-page map, no
    clustergram). The committed gallery no longer ships demo pages (the
    standalone viewer replaced them), so the backlog exports pass
    ``write_html=False`` via ``--no-demo-pages``. For real
    (non-synthetic) cities the station table + transition matrix come
    from cached trip data (``get_bike_data``); only routes/rides/edges/
    hotspots are streamed.

    ``stations``/``tp`` override the trip-data fetch with precomputed tables
    (the year-aggregation path: the year's matrix comes from the aggregated
    sidecars, not a month of trips). ``data_base`` is the absolute base URL
    of the processed-dataset repo (e.g. the raw.githubusercontent URL of
    ``bike_network_traffic_data``); when set, the page's ``parquet_url`` and
    infra snapshot base point there instead of at page-relative paths (the
    pages live in the app repo, the dataset in the data repo).
    """
    from bike_network_traffic import get_bike_data, make_station_clustergram
    from bike_network_traffic.embed import save_minimal_html
    from bike_network_traffic.viz import (
        link_flow_to_clustergram,
        make_flow_widget,
        make_stacked_clustergram,
    )

    if synthetic:
        trips, stations, _ = _synthetic_dataset()
        tp = _demo_matrix(stations, trips)
        neighborhood_refs = None
    else:
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        if tp is None or stations is None:
            ds = get_bike_data(
                manifest["city"],
                year=manifest["year"],
                month=manifest["month"],
                return_trips=True,
            )
            trips, stations, tp = ds.trips, ds.stations, ds.transition_prob
        else:
            trips = None
        # Official/curated neighborhood reference points (name/lat/lng) for
        # real neighborhood labels — see scripts/fetch_neighborhood_refs.py.
        # Optional: pages build fine without them (station-name fallback).
        refs_path = (
            Path(__file__).resolve().parents[1]
            / "data"
            / "neighborhood_refs"
            / f"{manifest['city']}.json"
        )
        neighborhood_refs = (
            json.loads(refs_path.read_text(encoding="utf-8")) if refs_path.exists() else None
        )

    # The clustering still runs in map-only mode — make_flow_widget needs
    # cluster_map for station colors/neighborhoods — but the clustergram
    # panes (and the street matrix) are skipped entirely.
    od_mat, _, cluster_map = make_station_clustergram(tp, n_clusters=100, stations=stations)
    flow = make_flow_widget(
        stations,
        tp,
        cluster_map,
        trips=trips,
        height=700,
        parquet_url=sidecar_base.rstrip("/") + "/",
        neighborhood_refs=neighborhood_refs,
    )
    # Boston's footprint (Boston + Cambridge + Somerville stations) is compact
    # enough that the generic auto-fit lands too far out to read streets; open
    # the Boston demo pages ~3x closer (zoom 10 -> 11.5). Other cities keep the
    # default city-level landing view.
    if not synthetic and str(manifest.get("city", "")).lower() == "boston":
        flow.fit_zoom_min = 11.5
        # Boston's station bounds stretch to the northern suburbs (lat mid
        # ~42.395), which lands the generic auto-fit north of the core. Bias
        # the landing center south so Roxbury / South End are in frame.
        flow.fit_center_lat = 42.350
        flow.fit_center_lng = -71.078

    # Bike-infrastructure snapshot registry: embed data/<city>/infra/index.json
    # so the widget draws the latest snapshot's track-style bookends (the
    # month dropdown was removed — the homepage picks the month page). The
    # snapshot parquets stream from the data base (absolute, when the dataset
    # lives in the data repo) or from a page-relative path otherwise.
    if not synthetic:
        city_key = str(manifest.get("city", "")).lower()
        infra_index_path = (
            Path(__file__).resolve().parents[1] / "data" / city_key / "infra" / "index.json"
        )
        if infra_index_path.exists():
            flow.infra_index = json.loads(infra_index_path.read_text(encoding="utf-8"))
            flow.infra_month = str(flow.infra_index.get("latest") or "")
            if data_base:
                flow.infra_base = data_base.rstrip("/") + f"/{city_key}/infra/"
            else:
                # Relative to this page's directory: month dirs sit one level
                # under data/<city>/, year dirs (data/<city>/years/<YYYY>/)
                # two levels under — relpath handles both.
                import os

                rel = Path(os.path.relpath(infra_index_path.parent, out)).as_posix()
                flow.infra_base = rel + "/"

    from ipywidgets import HBox, Layout

    streets_mat = None
    if map_only:
        # Full-page map: the widget takes the whole frame, no clustergram.
        # full_page=True makes the JS pin itself to the whole browser viewport
        # (fixed positioning), escaping the ipywidgets layout box.
        flow.layout = Layout(width="100%", height="820px")
        flow.full_page = True
        demo = out / "demo_map_only.html"
        if write_html:
            # drop_defaults=False is load-bearing: anywidget stores the widget JS in
            # the synced `_esm` trait with the JS text as the trait's *default* value,
            # so ipywidgets' default drop_defaults=True serializes the state without
            # it — the page then loads the AMD loader but no widget JS (blank map).
            save_minimal_html(flow, path=demo, drop_defaults=False)
    else:
        # One Clustergram holding both matrices, switched with a client-side
        # dropdown: station-to-station (default) and station-by-street (when
        # the sidecar dir has a streets.parquet). Entity specs on each matrix
        # let the map tell a street click from a station click.
        streets_mat = _streets_matrix(out)
        if write_html:
            # Size the Clustergram canvas to fill its 55% pane, mirroring
            # celldega-app's render_clustergram measurement (width = pane width
            # minus the ~116px control-panel gutter; height sized so the
            # renderer's height+100 container fills the 100vh pane). A static
            # export can't measure the pane at render time, so this targets a
            # 1440x900 viewport (55% = 792px pane -> 670px canvas; 790 + 100
            # gutter = 890px container); smaller windows scroll the pane
            # (overflow: auto) instead of squashing the canvas. Without this the
            # Celldega default 500x500 canvas sat in the top-left of the pane.
            cgm = make_stacked_clustergram(od_mat, streets_mat, width=670, height=790)
            link_flow_to_clustergram(flow, cgm)

            # Split view, celldega-app style: the page is a full-viewport CSS grid
            # (``.split-view``) with the map pane at ~45% and the clustergram pane
            # at ~55% (min widths keep both readable; see the injected page CSS).
            # The map widget fills its pane (``fill_parent`` — the JS sizes the
            # deck canvas to the pane instead of fixed px); the clustergram pane
            # scrolls when its canvas is wider than the pane. _dom_classes land on
            # the widget views' root divs, which the grid CSS targets. Also keeps
            # the clustergram's background white (celldega draws its plot
            # background as a semi-transparent white deck.gl layer, so it
            # composites over whatever sits behind the canvas — an opaque white
            # container makes it read pure white).
            if cgm is not None:
                cgm._dom_classes = ("clustergram-pane", "cgm-pane")
            flow._dom_classes = ("map-pane",)
            flow.fill_parent = True
            flow.layout = Layout(width="100%", height="100%")
            cgm.layout = Layout(width="100%", height="100%")
            # Embed as one HBox view (map left, clustergram right); the injected
            # CSS turns it into the viewport-filling grid. Passing both widgets as
            # separate top-level views makes ipywidgets stack them in block-level
            # divs (map above clustergram); the linked hover/click interactions
            # only line up when the two panes sit side by side.
            box = HBox(
                [flow, cgm],
                layout=Layout(width="100vw", height="100vh", flex_flow="row nowrap"),
            )
            box._dom_classes = ("split-view",)
            demo = out / "demo_widget.html"
            # drop_defaults=False is load-bearing: anywidget stores the widget JS in
            # the synced `_esm` trait with the JS text as the trait's *default* value,
            # so ipywidgets' default drop_defaults=True serializes the state without
            # it — the page then loads the AMD loader but no widget JS (blank map).
            save_minimal_html(box, path=demo, drop_defaults=False)
        # Without write_html, od_mat/streets_mat above still feed the
        # h5ad/Zarr writes below; only the embedded page is skipped.

    # Archive the clustered matrices as h5ad sidecars (the demo page
    # embeds parquet bytes in widget state; the h5ad is the durable,
    # re-openable record — Matrix.from_clustered_adata restores it
    # without re-clustering). Map-only pages archive just the OD
    # matrix (streets_mat is None there); linked pages archive both.
    from bike_network_traffic.clustergram_store import (
        record_clustergrams_in_manifest,
        save_clustergrams_h5ad,
    )

    written = save_clustergrams_h5ad(out, od_mat=od_mat, streets_mat=streets_mat)
    shapes = {
        kind: (len(mat.data.index), len(mat.data.columns))
        for kind, mat in (("od", od_mat), ("streets", streets_mat))
        if mat is not None and getattr(mat, "data", None) is not None
    }
    record_clustergrams_in_manifest(out / "manifest.json", written, shapes=shapes)

    # Standalone-host artifacts: config.json (synced traits as fetchable
    # JSON) and AnnData Zarr stores (cgm/od.zarr + cgm/streets.zarr — the
    # same format the Celldega gallery hosts its Clustergrams in, read by
    # the standalone celldega.js Clustergram via matrix_from_zarr). Both
    # are HF-only state; failures here must not block the demo page.
    try:
        _write_flow_config(out, flow)
    except Exception as err:  # pragma: no cover - defensive
        print(f"warning: config.json export failed: {err}")
    try:
        from bike_network_traffic.clustergram_store import (
            record_zarr_in_manifest,
            save_clustergrams_zarr,
        )

        zarr_written = save_clustergrams_zarr(out, od_mat=od_mat, streets_mat=streets_mat)
        record_zarr_in_manifest(out / "manifest.json", zarr_written, shapes=shapes)
    except Exception as err:  # pragma: no cover - defensive
        print(f"warning: Zarr export failed: {err}")

    if not write_html:
        # Standalone artifacts only (config.json + h5ad + cgm/*.zarr);
        # no embedded demo page was written.
        return out / "config.json"

    # Prepend a comment explaining how to serve the page (file:// breaks
    # the fetch + tile origins, so the page must be served over http).
    body = demo.read_text(encoding="utf-8")
    # White page background (the preferred look). Making html/body white also
    # takes care of the clustergram: celldega paints its plot background as a
    # semi-transparent white deck.gl layer (alpha ~209/255), so it composites
    # over whatever sits behind the canvas — an opaque white page makes the
    # whole pane read pure white. The .clustergram-pane rules are kept as a
    # belt-and-braces guarantee that the canvas chain is opaque white even if
    # a future container reintroduces a tint.
    page_css = (
        "<style>\n"
        "  html, body { background: #ffffff !important; margin: 0 !important; }\n"
        "  .clustergram-pane,\n"
        "  .clustergram-pane > div,\n"
        "  .clustergram-pane canvas { background: #ffffff !important; }\n"
        # Split view (celldega-app .linked-panels pattern): the embedded HBox
        # becomes a full-viewport grid — map pane ~45%, clustergram pane ~55%,
        # min widths so neither pane collapses below readable on narrow
        # windows (the clustergram pane then scrolls the page instead).
        "  .split-view {\n"
        "    display: grid !important;\n"
        "    grid-template-columns: minmax(420px, 45fr) minmax(560px, 55fr);\n"
        "    width: 100vw !important;\n"
        "    height: 100vh !important;\n"
        "    gap: 0 !important;\n"
        "    align-items: stretch;\n"
        "  }\n"
        "  .split-view > * { min-width: 0; min-height: 0; height: 100% !important; }\n"
        "  .map-pane { overflow: hidden; }\n"
        "  .cgm-pane { overflow: auto; border-left: 1px solid #e3e6ea; }\n"
        "</style>\n"
    )
    body = body.replace("</head>", f"{page_css}</head>", 1)
    demo.write_text(
        f"<!-- Generated by scripts/export_month_parquet.py --parquet-url.\n"
        f"     Streams {sidecar_base} over HTTP range requests. Serve the repo\n"
        f"     (npm --prefix js run serve) and open this page over http, not file://. -->\n"
        f"{body}",
        encoding="utf-8",
    )
    return demo


def _streets_matrix(out: Path) -> Any | None:
    """Clustered station x outbound-street share ``Matrix``, or None.

    Pivots ``streets.parquet`` (long form, ``street``/``station``/``share``)
    into the rows=streets, cols=stations matrix and clusters it, so the
    column dendrogram groups stations (origins) by the streets their trips
    ride and the row dendrogram groups streets by the stations they serve.
    Returns ``None`` when the sidecar has no streets (nothing to show).
    """
    streets_path = out / "streets.parquet"
    if not streets_path.exists():
        return None
    import celldega as dega
    import pandas as pd

    try:
        long = pd.read_parquet(streets_path)
    except Exception:  # pragma: no cover - corrupt/partial sidecar
        return None
    if long.empty:
        return None
    mat_df = long.pivot(index="street", columns="station", values="share").fillna(0.0)
    order = long.groupby("street")["share"].sum().sort_values(ascending=False).index
    mat_df = mat_df.reindex([s for s in order if s in mat_df.index])

    mat = dega.clust.Matrix(
        mat_df,
        # Entity specs so the frontend (and linked widgets) know the row axis
        # holds streets and the column axis stations — the map widget uses
        # the synced `row_entity` trait / click payload to pick the street
        # highlight branch instead of station flow semantics.
        row_entity=("street", "name"),
        col_entity=("station", "name"),
    )
    mat.cluster(force=True)
    mat.make_viz()
    return mat


def main(argv: list[str] | None = None) -> int:
    from bike_network_traffic import get_bike_data
    from bike_network_traffic.parquet_export import export_month
    from bike_network_traffic.rides import build_rides_payload
    from bike_network_traffic.routes import estimate_routes

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "city",
        help="one of: nyc, boston, dc, chicago, baywheels, portland, columbus (or aliases); 'synth' with --synthetic",
    )
    ap.add_argument("year", type=int)
    ap.add_argument("month", type=int)
    ap.add_argument("--out", required=True, type=Path, help="output directory")
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy", "gzip"])
    ap.add_argument("--route-row-group-size", type=int, default=5000)
    ap.add_argument("--volume-coverage", type=float, default=1.0)
    ap.add_argument("--max-routes", type=int, default=None)
    ap.add_argument(
        "--synthetic",
        action="store_true",
        help="network-free synthetic mini dataset (city arg ignored)",
    )
    ap.add_argument(
        "--force-rerun",
        action="store_true",
        help="recompute routes even when sidecars already exist in --out",
    )
    ap.add_argument(
        "--parquet-url",
        default=None,
        help=(
            "also write demo_widget.html streaming --out over this URL "
            "(e.g. http://localhost:8765/data/boston/2026-03)"
        ),
    )
    ap.add_argument(
        "--map-only-page",
        action="store_true",
        help=(
            "with --parquet-url, also write demo_map_only.html (full-page "
            "map, no clustergram) for local dev browsing"
        ),
    )
    ap.add_argument(
        "--no-demo-pages",
        action="store_true",
        help=(
            "write only the standalone artifacts (config.json, *.h5ad, "
            "cgm/*.zarr) and skip the embedded demo HTML pages — the "
            "committed gallery uses viewer.html instead"
        ),
    )
    ap.add_argument(
        "--data-base",
        default="",
        help=(
            "absolute base URL of the processed-dataset repo (e.g. "
            "https://raw.githubusercontent.com/cornhundred/"
            "bike_network_traffic_data/main). The page's bike-infrastructure "
            "snapshot base resolves against it. When set and --parquet-url "
            "is not, parquet_url defaults to <data-base>/<city>/<YYYY-MM>/"
        ),
    )
    args = ap.parse_args(argv)

    if args.data_base and not args.parquet_url and not args.synthetic:
        args.parquet_url = (
            f"{args.data_base.rstrip('/')}/{args.city}/{args.year:04d}-{args.month:02d}"
        )

    t0 = time.time()

    def write_artifacts():
        if not args.parquet_url:
            return
        if args.no_demo_pages:
            _write_demo_page(
                args.out,
                args.parquet_url,
                synthetic=args.synthetic,
                data_base=args.data_base,
                write_html=False,
            )
            print(f"standalone artifacts: {args.out}/config.json + cgm/ (no demo pages)")
            return
        demo = _write_demo_page(
            args.out, args.parquet_url, synthetic=args.synthetic, data_base=args.data_base
        )
        print(f"demo page: {demo} ({demo.stat().st_size / 1e3:.0f} KB)")
        print(f"  open {args.parquet_url.rstrip('/')}/demo_widget.html")
        if args.map_only_page:
            demo_mo = _write_demo_page(
                args.out,
                args.parquet_url,
                synthetic=args.synthetic,
                map_only=True,
                data_base=args.data_base,
            )
            print(f"map-only page: {demo_mo} ({demo_mo.stat().st_size / 1e3:.0f} KB)")

    have_sidecars = (args.out / "manifest.json").exists() and (args.out / "routes.parquet").exists()
    if have_sidecars and not args.force_rerun:
        print(f"[skip] sidecars already exist in {args.out} (--force-rerun to redo)")
        manifest = json.loads((args.out / "manifest.json").read_text(encoding="utf-8"))
        print(
            f"      {manifest['city']} {manifest['year']}-{manifest['month']:02d}: "
            f"{manifest['n_routes']:,} routes, {manifest['n_rides']:,} rides"
        )
        write_artifacts()
        return 0

    if args.synthetic:
        print("[1/4] building synthetic dataset (no network) ...")
        trips, stations, graph = _synthetic_dataset()
        print(f"      {len(trips):,} trips, {len(stations)} stations")
        print("[2/4] building route table ...")
        rd = estimate_routes(trips, stations, graph=graph)
        print(f"      {len(rd.routes):,} OD pairs routed")
        print("[3/4] building ride timeline ...")
        rides = build_rides_payload(trips, stations)
        city = "synth"
    else:
        print(f"[1/4] loading trips for {args.city} {args.year}-{args.month:02d} ...")
        ds = get_bike_data(args.city, year=args.year, month=args.month, return_trips=True)
        if ds.trips is None:  # pragma: no cover - defensive
            print("error: no trips returned", file=sys.stderr)
            return 1
        print(f"      {len(ds.trips):,} trips, {len(ds.stations)} stations")

        print("[2/4] building route table ...")
        rd = estimate_routes(
            ds.trips,
            ds.stations,
            city=args.city,
            volume_coverage=args.volume_coverage,
            max_routes=args.max_routes,
            progress=True,
        )
        print(f"      {len(rd.routes):,} OD pairs routed")

        print("[3/4] building ride timeline ...")
        rides = build_rides_payload(ds.trips, ds.stations)
        city = args.city
        stations = ds.stations

    print("[4/4] writing parquet sidecars ...")
    manifest = export_month(
        rd,
        rides,
        city,
        args.year,
        args.month,
        args.out,
        compression=args.compression,
        route_row_group_size=args.route_row_group_size,
        stations=stations,
        progress=True,
    )
    total = sum(f["bytes"] for f in manifest["files"].values()) / 1e6
    print(f"done: {total:.1f} MB in {args.out} ({time.time() - t0:.0f}s)")

    write_artifacts()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
