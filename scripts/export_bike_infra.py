"""CLI: export OSM bike-infrastructure snapshots into a per-city registry.

Usage::

    # From a local OSM extract (offline; .pbf needs the osmium CLI on PATH):
    .venv/bin/python scripts/export_bike_infra.py boston \
        --osm-file ~/.cache/bike_network_traffic/boston/boston_metro.osm.pbf \
        --month 2026-12

    # From the Overpass API (default per-city bbox; raw XML cached ~7 days):
    .venv/bin/python scripts/export_bike_infra.py dc
    .venv/bin/python scripts/export_bike_infra.py nyc --refresh

Writes ``data/<city>/infra/<YYYY-MM>.parquet`` (coords/kind/name per way)
and merges it into ``data/<city>/infra/index.json`` — the snapshot registry
the widget streams from (gray track-style bookends framing the red traffic
routes; see ``bike_network_traffic.infra`` for the tag classification).
Snapshots are small (~1-4 MB, zstd) and are state: upload them to the Hugging
Face dataset with ``scripts/sync_data_repo.py --hf`` — never commit them
(``data/<city>/infra/`` is gitignored). The month defaults to the current UTC
month; re-running replaces that month's entry (idempotent).

Appending a new snapshot per city each month (locally, no CI) is the
forward-log. A true historical *backlog*
needs history-aware OSM data (planet-with-history + ``osmium time-filter``, or
city open-data bike-lane GIS with construction dates); Overpass cannot
time-travel a region cheaply, so snapshots only accumulate going forward.
"""

from __future__ import annotations

import argparse
import hashlib
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from bike_network_traffic.infra import iter_infra_rows, update_registry, write_infra_parquet

# Default Overpass bounding boxes (W,S,E,N) per city — roughly each system's
# service area plus a margin. Override with --bbox.
_CITY_BBOX: dict[str, str] = {
    "boston": "-71.32,42.28,-70.98,42.45",
    "nyc": "-74.05,40.55,-73.85,40.89",
    "dc": "-77.12,38.80,-76.90,38.99",
    "chicago": "-87.80,41.64,-87.52,42.02",
    # Bay Wheels: SF + East Bay + San José corridor (matches the
    # baywheels-data service area; the routing graph is SF-only, but the
    # infra bookends cover every station).
    "baywheels": "-122.55,37.30,-121.75,37.85",
    "portland": "-122.75,45.45,-122.55,45.62",
    "columbus": "-83.15,39.90,-82.85,40.05",
    # Metro Bike Share spans DTLA / Pasadena / Venice / Port of LA.
    "losangeles": "-118.60,33.70,-118.00,34.35",
    "philadelphia": "-75.30,39.85,-74.95,40.10",
    # Phase 2: Montréal island, Pittsburgh, Austin.
    "montreal": "-73.75,45.45,-73.45,45.70",
    "pittsburgh": "-80.05,40.35,-79.85,40.50",
    "austin": "-98.05,30.15,-97.65,30.45",
}

_OVERPASS_URL = "https://overpass-api.de/api/interpreter"

# `out body geom` embeds way geometry inline (<nd lat lon>) — no separate node
# dump, so the response stays small and iter_infra_rows skips node resolution.
_QUERY_TEMPLATE = """[out:xml][timeout:240];
(
  way["cycleway"]({bbox});
  way["cycleway:left"]({bbox});
  way["cycleway:right"]({bbox});
  way["cycleway:both"]({bbox});
  way["cycle_street"]({bbox});
  way["separated"]({bbox});
  way["highway"="cycleway"]({bbox});
  way["bicycle"~"^(designated|designated_both_ways|permissive|yes)$"]({bbox});
  way["construction"="cycleway"]({bbox});
);
out body geom;
"""


def _filter_to_osm_xml(osm_file: Path, dest: Path) -> Path:
    """Run ``osmium tags-filter`` over the extract, returning the XML path."""
    selectors = [
        "w/cycleway",
        "w/cycleway:left",
        "w/cycleway:right",
        "w/cycleway:both",
        "w/cycle_street",
        "w/separated",
        "w/highway=cycleway",
        # Bike-designated walk-only ways (greenways, rail-trails, the West
        # Side Bike Highway, ...). NOTE: osmium tags-filter has NO regex
        # support — `w/key~regex` is treated as a literal key match and
        # silently matches nothing (the old `w/bicycle~^(...)$` selector
        # dropped every bike-designated way from local-extract snapshots,
        # e.g. Cambridge's Alewife Linear Park). Comma-separated exact
        # values are the supported syntax.
        "w/bicycle=designated,designated_both_ways,permissive,yes",
        # Cycleways under construction / conversion (highway=construction +
        # construction=cycleway) — rail-trails mid-conversion like the
        # Alewife Linear Park. classify_bike_infra turns these into `path`.
        "w/construction=cycleway",
    ]
    cmd = ["osmium", "tags-filter", str(osm_file), *selectors, "-o", str(dest)]
    subprocess.run(cmd, check=True)
    return dest


def _fetch_overpass(bbox: str, cache_path: Path, refresh: bool, max_age_days: float = 7.0) -> Path:
    """Fetch cycleway-tagged ways for ``bbox`` from Overpass, caching the XML.

    Retries twice with backoff (the public endpoint is frequently loaded);
    cached responses younger than ``max_age_days`` are reused unless
    ``refresh`` is set.
    """
    if cache_path.exists() and not refresh:
        age_days = (time.time() - cache_path.stat().st_mtime) / 86400
        if age_days <= max_age_days:
            return cache_path
    data = urllib.parse.urlencode({"data": _QUERY_TEMPLATE.format(bbox=bbox)}).encode()
    last_err: Exception | None = None
    for wait in (0, 20, 60):
        if wait:
            time.sleep(wait)
        try:
            req = urllib.request.Request(
                _OVERPASS_URL,
                data=data,
                headers={
                    "User-Agent": (
                        "bike_network_traffic infra snapshot "
                        "(github.com/cornhundred/bike_network_traffic)"
                    )
                },
            )
            with urllib.request.urlopen(req, timeout=300) as resp:
                body = resp.read()
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = cache_path.with_suffix(".part")
            tmp.write_bytes(body)
            tmp.replace(cache_path)
            return cache_path
        except Exception as e:  # retry any transport/Overpass error
            last_err = e
    raise RuntimeError(f"Overpass fetch failed for bbox {bbox}: {last_err}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export an OSM bike-infrastructure snapshot.")
    parser.add_argument("city", choices=sorted(_CITY_BBOX), help="city whose registry to update")
    parser.add_argument(
        "--month", default=None, help="YYYY-MM snapshot label (default: current UTC month)"
    )
    parser.add_argument(
        "--osm-file",
        type=Path,
        default=None,
        help="local OSM extract (.osm.pbf or .osm XML); skips the Overpass fetch",
    )
    parser.add_argument(
        "--bbox", default=None, help="W,S,E,N override for the Overpass query (default: per-city)"
    )
    parser.add_argument(
        "--registry-dir", type=Path, default=None, help="default: data/<city>/infra in the repo"
    )
    parser.add_argument(
        "--compression", default="zstd", choices=["zstd", "snappy", "none"], help="parquet codec"
    )
    parser.add_argument(
        "--refresh", action="store_true", help="force an Overpass re-fetch even if cached"
    )
    parser.add_argument(
        "--allow-empty",
        action="store_true",
        help="write the snapshot even when 0 ways match (default: error out — an empty snapshot would overwrite a good month in the registry)",
    )
    args = parser.parse_args(argv)

    month = args.month or datetime.now(timezone.utc).strftime("%Y-%m")
    if len(month) != 7 or month[4] != "-" or not month[:4].isdigit() or not month[5:].isdigit():
        parser.error("--month must be YYYY-MM")

    registry_dir = args.registry_dir or (
        Path(__file__).resolve().parents[1] / "data" / args.city / "infra"
    )

    source_desc = ""
    with tempfile.TemporaryDirectory() as tmp:
        if args.osm_file:
            if not args.osm_file.exists():
                parser.error(f"OSM file not found: {args.osm_file}")
            source = args.osm_file
            if source.suffix == ".pbf":
                source = _filter_to_osm_xml(source, Path(tmp) / "infra.osm")
            source_desc = f"osm-file:{args.osm_file.name}"
        else:
            bbox = args.bbox or _CITY_BBOX[args.city]
            # Overpass bbox order is (south, west, north, east); the
            # constants and --bbox are the conventional W,S,E,N.
            w, s, e, n = (float(x) for x in bbox.split(","))
            overpass_bbox = f"{s},{w},{n},{e}"
            tag = hashlib.md5(bbox.encode()).hexdigest()[:12]
            cache = (
                Path.home()
                / ".cache"
                / "bike_network_traffic"
                / "infra"
                / args.city
                / f"overpass_{tag}.osm"
            )
            source = _fetch_overpass(overpass_bbox, cache, args.refresh)
            source_desc = f"overpass:{bbox}"
        rows = list(iter_infra_rows(source))

    if not rows and not args.allow_empty:
        parser.error(
            "0 infrastructure ways found — refusing to write an empty snapshot "
            "(check the query/bbox; pass --allow-empty if this is intentional)"
        )

    compression = None if args.compression == "none" else args.compression
    registry_dir.mkdir(parents=True, exist_ok=True)
    dest = registry_dir / f"{month}.parquet"
    write_infra_parquet(rows, dest, compression=compression)
    index = update_registry(
        registry_dir,
        args.city,
        [
            {
                "month": month,
                "file": dest.name,
                "rows": len(rows),
                "bytes": dest.stat().st_size,
                "source": source_desc,
            }
        ],
    )

    counts = Counter(r["kind"] for r in rows)
    print(
        f"wrote {dest} ({dest.stat().st_size / 1e6:.2f} MB, {len(rows):,} ways) from {source_desc}"
    )
    for kind in ("protected", "lane", "contraflow", "shared", "path"):
        print(f"  {kind:11s} {counts.get(kind, 0):>7,}")
    months = ", ".join(s["month"] for s in index["snapshots"])
    print(f"  registry: {registry_dir / 'index.json'} (months: {months}; latest {index['latest']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
