#!/usr/bin/env python
"""Export proposed new-station locations for a month.

Reads ``data/<city>/<YYYY-MM>/routes.parquet`` (the month sidecar) plus
``stations.parquet`` (falling back to ``config.json``'s ``stations``
trait), computes high-demand 100 m cells at least 400 m from any
existing station (see :mod:`bike_network_traffic.station_gaps`),
writes ``station_gaps.parquet`` next to the sidecars, and patches
``manifest.json`` so the widget streams it as orange outline rings
under the GAPS toggle.

    .venv/bin/python scripts/export_station_gaps.py boston 2026 3

Rerun any time the month sidecars change — proposals are derived
data, never hand-edited.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("city")
    ap.add_argument("year", type=int)
    ap.add_argument("month", type=int)
    ap.add_argument(
        "--out",
        type=Path,
        default=None,
        help="output parquet path (default: <month dir>/station_gaps.parquet)",
    )
    ap.add_argument("--min-station-m", type=float, default=400.0)
    ap.add_argument("--min-separation-m", type=float, default=500.0)
    ap.add_argument("--demand-percentile", type=float, default=95.0)
    ap.add_argument("--max-sites", type=int, default=12)
    args = ap.parse_args()

    import pyarrow as pa
    import pyarrow.parquet as pq

    from bike_network_traffic.station_gaps import compute_station_gaps

    repo = Path(__file__).resolve().parents[1]
    month_dir = repo / "data" / args.city / f"{args.year:04d}-{args.month:02d}"
    routes_path = month_dir / "routes.parquet"
    if not routes_path.exists():
        raise SystemExit(
            f"{routes_path} not found — run scripts/export_month_parquet.py for this month first"
        )
    stations_path = month_dir / "stations.parquet"
    if stations_path.exists():
        stations = pq.read_table(
            stations_path, columns=["station_name", "lat", "lng"]
        )
    else:
        config_path = month_dir / "config.json"
        if not config_path.exists():
            raise SystemExit(
                f"neither {stations_path} nor {config_path} found — export the month first"
            )
        cfg = json.loads(config_path.read_text(encoding="utf-8"))
        stations = pa.table(
            {
                "station_name": [str(s.get("name", "")) for s in cfg.get("stations", [])],
                "lat": [float(s.get("lat", 0.0)) for s in cfg.get("stations", [])],
                "lng": [float(s.get("lng", 0.0)) for s in cfg.get("stations", [])],
            }
        )
    routes = pq.read_table(routes_path, columns=["trips", "coords"])
    print(f"reading {routes_path.name} + {len(stations)} stations...")
    table, stats = compute_station_gaps(
        routes,
        stations,
        min_station_m=args.min_station_m,
        min_separation_m=args.min_separation_m,
        demand_percentile=args.demand_percentile,
        max_sites=args.max_sites,
    )
    out_path = args.out or month_dir / "station_gaps.parquet"
    pq.write_table(table, out_path, compression="zstd")

    manifest_path = month_dir / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        files = manifest.setdefault("files", {})
        files["station_gaps.parquet"] = {
            "bytes": out_path.stat().st_size,
            "rows": table.num_rows,
        }
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        print(f"patched {manifest_path.relative_to(repo)}")
    print(
        f"station gaps: {stats['sites']} sites "
        f"(demand >= {stats['threshold']:.0f}, {stats['cells']} cells) "
        f"-> {out_path.relative_to(repo)} ({out_path.stat().st_size / 1e3:.0f} KB)"
    )


if __name__ == "__main__":
    main()
