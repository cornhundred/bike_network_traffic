"""CLI: export OSM bike infrastructure into a month's sidecar directory.

Usage::

    .venv/bin/python scripts/export_bike_infra.py \
        --osm-file ~/.cache/bike_network_traffic/boston/boston_metro.osm.pbf \
        --out data/boston/2026-03

Writes ``infra.parquet`` (coords/kind/name per way) next to the month's
routes/edges sidecars and registers it in ``manifest.json`` so the widget's
sidecar loader picks it up and draws the gray bike-infrastructure shadow
layer (see ``bike_network_traffic.infra`` for the tag classification).

``.osm.pbf`` inputs go through the ``osmium`` CLI on PATH (``brew install
osmium-tool``); ``.osm`` XML is parsed directly. Fully offline — no
Overpass queries. Re-running is idempotent (the manifest entry is replaced).

The weekly sidecar automation deliberately does NOT run this: it would add
an OSM-extract dependency to CI. Re-run it by hand when you refresh an OSM
extract (e.g. for the Cambridge bike-lane backlog study).
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

from bike_network_traffic.infra import add_to_manifest, iter_infra_rows, write_infra_parquet

# Way selectors for `osmium tags-filter`: any way carrying one of these keys
# (or bicycle=designated) may be bike infrastructure; classify_bike_infra
# does the actual filtering.
_TAGS_FILTER_SELECTORS = [
    "w/cycleway",
    "w/cycleway:left",
    "w/cycleway:right",
    "w/cycleway:both",
    "w/cycle_street",
    "w/separated",
    "w/highway=cycleway",
    "w/bicycle=designated",
]


def _filter_to_osm_xml(osm_file: Path, dest: Path) -> Path:
    """Run ``osmium tags-filter`` over the extract, returning the XML path."""
    cmd = ["osmium", "tags-filter", str(osm_file), *_TAGS_FILTER_SELECTORS, "-o", str(dest)]
    subprocess.run(cmd, check=True)
    return dest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export OSM bike infrastructure sidecar.")
    parser.add_argument(
        "--osm-file", required=True, type=Path, help="OSM extract (.osm.pbf or .osm XML)"
    )
    parser.add_argument(
        "--out", required=True, type=Path, help="sidecar dir (must contain manifest.json)"
    )
    parser.add_argument(
        "--compression", default="zstd", choices=["zstd", "snappy", "none"], help="parquet codec"
    )
    args = parser.parse_args(argv)

    osm_file: Path = args.osm_file
    out: Path = args.out
    manifest_path = out / "manifest.json"
    if not manifest_path.exists():
        parser.error(f"{manifest_path} not found — run export_month_parquet.py first")
    if not osm_file.exists():
        parser.error(f"OSM file not found: {osm_file}")

    compression = None if args.compression == "none" else args.compression
    with tempfile.TemporaryDirectory() as tmp:
        source = osm_file
        if osm_file.suffix == ".pbf":
            source = _filter_to_osm_xml(osm_file, Path(tmp) / "infra.osm")
        rows = list(iter_infra_rows(source))

    dest = out / "infra.parquet"
    write_infra_parquet(rows, dest, compression=compression)
    add_to_manifest(manifest_path, "infra.parquet", len(rows), dest.stat().st_size)

    counts = Counter(r["kind"] for r in rows)
    named = sum(1 for r in rows if r["name"])
    print(f"wrote {dest} ({dest.stat().st_size / 1e6:.2f} MB, {len(rows):,} ways)")
    for kind in ("protected", "lane", "contraflow", "shared", "path"):
        print(f"  {kind:11s} {counts.get(kind, 0):>7,}")
    print(f"  {named:,} ways carry a street name")
    return 0


if __name__ == "__main__":
    sys.exit(main())
