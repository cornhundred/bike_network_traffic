"""CLI: pre-compute a month's routes + ride timeline into parquet sidecars.

Usage::

    .venv/bin/python scripts/export_month_parquet.py boston 2026 3 \
        --out data/boston/2026-03 [--compression zstd|snappy] \
        [--route-row-group-size 5000] [--volume-coverage 1.0]

Writes ``routes.parquet`` + ``rides.parquet`` + ``manifest.json`` into
``--out``; see ``bike_network_traffic.parquet_export`` for the wire format.
Requires the ``export`` extra (pyarrow) and, unless the OSM graph for the
city is already cached, network access (Overpass/Geofabrik + trip data).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    from bike_network_traffic import get_bike_data
    from bike_network_traffic.parquet_export import export_month
    from bike_network_traffic.rides import build_rides_payload
    from bike_network_traffic.routes import estimate_routes

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("city", help="one of: nyc, boston, dc, chicago (or aliases)")
    ap.add_argument("year", type=int)
    ap.add_argument("month", type=int)
    ap.add_argument("--out", required=True, type=Path, help="output directory")
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy", "gzip"])
    ap.add_argument("--route-row-group-size", type=int, default=5000)
    ap.add_argument("--volume-coverage", type=float, default=1.0)
    ap.add_argument("--max-routes", type=int, default=None)
    args = ap.parse_args(argv)

    t0 = time.time()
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

    print("[4/4] writing parquet sidecars ...")
    manifest = export_month(
        rd,
        rides,
        args.city,
        args.year,
        args.month,
        args.out,
        compression=args.compression,
        route_row_group_size=args.route_row_group_size,
        stations=ds.stations,
        progress=True,
    )
    total = sum(f["bytes"] for f in manifest["files"].values()) / 1e6
    print(f"done: {total:.1f} MB in {args.out} ({time.time() - t0:.0f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
