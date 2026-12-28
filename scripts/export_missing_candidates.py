#!/usr/bin/env python
"""Export the "gaps in the bike-lane network" candidate layer for a month.

Reads ``data/<city>/<YYYY-MM>/routes.parquet`` (the month sidecar) plus the
city's infrastructure snapshot (latest, or ``--infra-month``), computes the
high-traffic street runs with no protected/painted bike facility nearby (see
:mod:`bike_network_traffic.missing`), writes ``candidates.parquet`` next to
the sidecars, and patches ``manifest.json`` so the widget streams it as the
bright-orange GAPS layer (off by default; the GAPS button shows it).

    .venv/bin/python scripts/export_missing_candidates.py boston 2026 3
    .venv/bin/python scripts/export_missing_candidates.py nyc 2026 3 --vol-pct 95

Rerun any time the month sidecars or the infra snapshot change — candidates
are derived data, never hand-edited.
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
        "--infra-month",
        default=None,
        help="infra snapshot YYYY-MM (default: the registry's latest)",
    )
    ap.add_argument(
        "--out",
        type=Path,
        default=None,
        help="output parquet path (default: <month dir>/candidates.parquet)",
    )
    ap.add_argument("--vol-pct", type=float, default=90.0, help="route trips percentile cutoff")
    ap.add_argument(
        "--coverage-radius-m", type=float, default=25.0, help="coverage detection radius"
    )
    ap.add_argument(
        "--min-uncovered-frac", type=float, default=0.55, help="min uncovered fraction per route"
    )
    ap.add_argument("--max-runs", type=int, default=2500, help="cap on emitted runs")
    args = ap.parse_args()

    import pyarrow.parquet as pq

    from bike_network_traffic.missing import compute_missing_candidates

    repo = Path(__file__).resolve().parents[1]
    month_dir = repo / "data" / args.city / f"{args.year:04d}-{args.month:02d}"
    routes_path = month_dir / "routes.parquet"
    if not routes_path.exists():
        raise SystemExit(
            f"{routes_path} not found — run scripts/export_month_parquet.py for this month first"
        )

    infra_dir = repo / "data" / args.city / "infra"
    index_path = infra_dir / "index.json"
    if not index_path.exists():
        raise SystemExit(
            f"{index_path} not found — run scripts/export_bike_infra.py for {args.city} first"
        )
    index = json.loads(index_path.read_text(encoding="utf-8"))
    infra_month = args.infra_month or str(index.get("latest") or "")
    snap = next((s for s in index.get("snapshots", []) if str(s.get("month")) == infra_month), None)
    if snap is None:
        raise SystemExit(f"no infra snapshot for month {infra_month!r} in {index_path}")
    infra_path = infra_dir / str(snap["file"])

    print(f"reading {routes_path.name} + infra {snap['file']} ({snap.get('rows', '?')} ways)...")
    routes = pq.read_table(routes_path, columns=["origin", "destination", "trips", "coords"])
    infra = pq.read_table(infra_path, columns=["coords", "kind"])

    table, stats = compute_missing_candidates(
        routes,
        infra,
        coverage_radius_m=args.coverage_radius_m,
        min_uncovered_frac=args.min_uncovered_frac,
        vol_percentile=args.vol_pct,
        max_runs=args.max_runs,
    )

    out_path = args.out or month_dir / "candidates.parquet"
    pq.write_table(table, out_path, compression="zstd")

    # Patch the month manifest so the widget's loader picks the file up
    # (the loader is manifest-driven; no manifest entry = file never fetched).
    manifest_path = month_dir / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        files = manifest.setdefault("files", {})
        files["candidates.parquet"] = {
            "bytes": out_path.stat().st_size,
            "rows": table.num_rows,
        }
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        print(f"patched {manifest_path.relative_to(repo)}")

    print(
        f"candidates: {stats['runs']} runs / {stats['km']:.1f} km "
        f"(scanned {stats['scanned']} routes >= {stats['threshold']:.0f} trips) "
        f"-> {out_path.relative_to(repo)} ({out_path.stat().st_size / 1e3:.0f} KB)"
    )


if __name__ == "__main__":
    main()
