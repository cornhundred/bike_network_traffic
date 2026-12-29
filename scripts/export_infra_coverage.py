#!/usr/bin/env python
"""Export trip-mile shares on bike infrastructure for a month.

Reads ``data/<city>/<YYYY-MM>/routes.parquet`` plus the city's infra
snapshot (latest, or ``--infra-month``), computes the trip-weighted share
of miles on any bike infrastructure and on protected lanes specifically
(see :mod:`bike_network_traffic.infra_coverage`), writes
``<month dir>/infra_coverage.json`` and merges the month into the per-city
registry ``data/<city>/infra_coverage.json`` (one entry per YYYY-MM, so the
series can be plotted over time).

    .venv/bin/python scripts/export_infra_coverage.py nyc 2026 3
    .venv/bin/python scripts/export_infra_coverage.py nyc 2013 6 --infra-month 2026-12

The shares are relative to the infra snapshot used: with only a current
snapshot available they measure exposure to today's network (see the module
docstring in infra_coverage.py).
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
    ap.add_argument("--infra-month", default=None, help="infra snapshot YYYY-MM (default: latest)")
    ap.add_argument("--coverage-radius-m", type=float, default=25.0)
    ap.add_argument("--sample-m", type=float, default=20.0)
    args = ap.parse_args()

    import pyarrow.parquet as pq

    from bike_network_traffic.infra_coverage import compute_infra_coverage

    repo = Path(__file__).resolve().parents[1]
    month_dir = repo / "data" / args.city / f"{args.year:04d}-{args.month:02d}"
    routes_path = month_dir / "routes.parquet"
    if not routes_path.exists():
        raise SystemExit(f"{routes_path} not found — run scripts/export_month_parquet.py first")

    infra_dir = repo / "data" / args.city / "infra"
    index = json.loads((infra_dir / "index.json").read_text(encoding="utf-8"))
    infra_month = args.infra_month or str(index.get("latest") or "")
    snap = next((s for s in index.get("snapshots", []) if str(s.get("month")) == infra_month), None)
    if snap is None:
        raise SystemExit(f"no infra snapshot for month {infra_month!r} in {infra_dir / 'index.json'}")

    print(f"reading {routes_path.name} + infra {snap['file']} ({snap.get('rows', '?')} ways)...")
    routes = pq.read_table(routes_path, columns=["trips", "coords"])
    infra = pq.read_table(infra_dir / str(snap["file"]), columns=["coords", "kind"])
    stats = compute_infra_coverage(
        routes, infra, coverage_radius_m=args.coverage_radius_m, sample_m=args.sample_m
    )
    record = {
        "city": args.city,
        "year": args.year,
        "month": args.month,
        "infra_month": infra_month,
        **stats,
    }
    out_path = month_dir / "infra_coverage.json"
    out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")

    registry_path = repo / "data" / args.city / "infra_coverage.json"
    registry = {"city": args.city, "months": {}}
    if registry_path.exists():
        try:
            registry = json.loads(registry_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            pass
    registry.setdefault("months", {})[f"{args.year:04d}-{args.month:02d}"] = record
    registry_path.write_text(json.dumps(registry, indent=2) + "\n", encoding="utf-8")

    print(
        f"{args.city} {args.year}-{args.month:02d} (infra {infra_month}): "
        f"{stats['total_trip_miles']:,.0f} trip-miles, "
        f"any-infra {stats['any_infra_share']:.1%}, protected {stats['protected_share']:.1%} "
        f"({stats['n_routes']:,} routes) -> {out_path.relative_to(repo)} + registry"
    )


if __name__ == "__main__":
    main()
