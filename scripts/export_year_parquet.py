"""CLI: aggregate a year of monthly sidecars into year-level sidecars + pages.

Usage::

    # Sidecar era (2025+): aggregate the existing month sidecars, re-route
    # the year's OD volumes over the city's cached OSM graph, write
    # data/<city>/years/<YYYY>/ + the demo pages, refresh years.json:
    .venv/bin/python scripts/export_year_parquet.py boston 2025

    # Pre-sidecar years (Bluebikes goes back to 2011): download the year's
    # trip archives and aggregate OD counts from them (heavy: one pass over
    # every month of the year):
    .venv/bin/python scripts/export_year_parquet.py boston 2018 --from-trips

    # Committed pages that stream the dataset from the data repo:
    .venv/bin/python scripts/export_year_parquet.py boston 2025 \
        --data-base https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main

The year sidecar manifest carries ``month=0`` + ``aggregation: "year"`` + the
list of months actually aggregated (partial years are fine). The demo pages
embed the year's station-to-station + station-by-street clustergrams and the
multi-resolution neighborhood layer (NBHD size slider); there is no ride
playback bar (a year has no hour timeline).
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path


def _pages_for(
    out: Path, city: str, year: int, data_base: str, map_only: bool, no_demo_pages: bool = False
) -> None:
    """Write the year's standalone artifacts (and demo pages unless suppressed)."""
    import sys

    import pandas as pd
    import pyarrow.parquet as pq

    from bike_network_traffic.yearly import aggregate_year_od, find_month_dirs, year_transition_prob

    stations = pd.read_parquet(out / "stations.parquet")

    # scripts/ is not a package; the sibling month exporter imports by path.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from export_month_parquet import _write_demo_page

    # Rebuild the year's OD counts for the transition matrix: prefer the
    # month sidecars (the same inputs aggregate_year summed); the --from-
    # trips path writes its own routes.parquet, so fall back to it.
    repo_root = Path(__file__).resolve().parents[1]
    month_dirs = find_month_dirs(city, year, repo_root / "data")
    if month_dirs:
        od_counts = aggregate_year_od(month_dirs)
    else:
        tbl = pq.read_table(out / "routes.parquet", columns=["origin", "destination", "trips"])
        od_counts = tbl.to_pandas()
    tp = year_transition_prob(od_counts, stations)

    sidecar_base = f"{data_base.rstrip('/')}/{city}/years/{year}" if data_base else "."
    if no_demo_pages:
        _write_demo_page(
            out,
            sidecar_base,
            stations=stations,
            tp=tp,
            data_base=data_base,
            write_html=False,
        )
        print(f"year standalone artifacts: {out}/config.json + cgm/ (no demo pages)")
        return
    demo = _write_demo_page(out, sidecar_base, stations=stations, tp=tp, data_base=data_base)
    print(f"year page: {demo} ({demo.stat().st_size / 1e3:.0f} KB)")
    if map_only:
        demo_mo = _write_demo_page(
            out, sidecar_base, stations=stations, tp=tp, data_base=data_base, map_only=True
        )
        print(f"map-only page: {demo_mo} ({demo_mo.stat().st_size / 1e3:.0f} KB)")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("city", help="one of: nyc, boston, dc, chicago (or aliases)")
    ap.add_argument("year", type=int)
    ap.add_argument(
        "--data-root",
        default="data",
        type=Path,
        help="repo data/ root holding the month sidecars (default: data)",
    )
    ap.add_argument(
        "--out",
        default=None,
        type=Path,
        help="output dir (default: <data-root>/<city>/years/<YYYY>)",
    )
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy", "gzip"])
    ap.add_argument(
        "--from-trips",
        action="store_true",
        help=(
            "aggregate from the raw trip archives instead of month sidecars "
            "(pre-sidecar years; downloads every month of the year)"
        ),
    )
    ap.add_argument(
        "--data-base",
        default="",
        help=(
            "absolute base URL of the processed-dataset repo; the year pages' "
            "parquet/infra URLs resolve against it (committed-pages mode)"
        ),
    )
    ap.add_argument(
        "--map-only-page",
        action="store_true",
        help="also write demo_map_only.html (full-page map, no clustergram)",
    )
    ap.add_argument(
        "--no-demo-pages",
        action="store_true",
        help="write only the standalone artifacts (config.json, *.h5ad, cgm/)",
    )
    ap.add_argument(
        "--force-rerun",
        action="store_true",
        help="recompute even when the year sidecars already exist",
    )
    args = ap.parse_args(argv)

    t0 = time.time()
    from bike_network_traffic.yearly import aggregate_year, write_year_registry

    out = args.out or (args.data_root / args.city / "years" / str(args.year))
    have = (out / "manifest.json").exists() and (out / "routes.parquet").exists()
    if have and not args.force_rerun:
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        print(
            f"[skip] year sidecars already exist in {out} "
            f"({manifest.get('n_routes', 0):,} routes; --force-rerun to redo)"
        )
    elif args.from_trips:
        from bike_network_traffic.data import get_bike_data
        from bike_network_traffic.parquet_export import export_month
        from bike_network_traffic.routes import estimate_routes

        print(f"[1/3] downloading {args.city} {args.year} trip archives ...")
        ds = get_bike_data(args.city, year=args.year, month=None, return_trips=True, progress=True)
        trips = ds.trips
        print(f"      {len(trips):,} trips, {len(ds.stations)} stations")
        valid = trips.dropna(subset=["start_station_name", "end_station_name"])
        od_counts = (
            valid.groupby(["start_station_name", "end_station_name"], observed=True)
            .size()
            .rename("trips")
            .reset_index()
            .rename(columns={"start_station_name": "origin", "end_station_name": "destination"})
        )
        print("[2/3] routing the year's OD volumes ...")
        rd = estimate_routes(
            stations=ds.stations, city=args.city, od_counts=od_counts, progress=True
        )
        print("[3/3] writing year sidecars ...")
        months = sorted({int(m) for m in trips["start_time"].dropna().dt.month})
        manifest = export_month(
            rd,
            None,
            args.city,
            args.year,
            0,
            out,
            compression=args.compression,
            stations=ds.stations,
            progress=True,
            manifest_extra={
                "aggregation": "year",
                "months": months,
                "n_trips_year": int(od_counts["trips"].sum()),
            },
        )
    else:
        print(f"aggregating {args.city} {args.year} from month sidecars ...")
        manifest = aggregate_year(
            args.city,
            args.year,
            data_root=args.data_root,
            out_dir=out,
            compression=args.compression,
            progress=True,
        )

    total = sum(f["bytes"] for f in manifest["files"].values()) / 1e6
    print(f"done: {total:.1f} MB in {out} ({time.time() - t0:.0f}s)")

    _pages_for(
        out,
        str(manifest.get("city", args.city)),
        int(args.year),
        args.data_base,
        args.map_only_page,
        args.no_demo_pages,
    )
    registry = write_year_registry(args.data_root, args.city)
    print(f"years registry: {registry}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
