#!/usr/bin/env python
"""CLI: write ``data/<city>/rides.json`` — the per-month metric registry.

The homepage timeline bar chart encodes bar *length* as the number of rides in
each month, and the growth page (``growth.html``) also plots the station count
over time. Those counts live in each month's ``manifest.json`` (``n_rides`` and
the ``stations`` array), but fetching ~140 manifests per page load is far too
many requests, so this script aggregates them into one small registry per
city::

    {"city": "boston",
     "rides": {"2015-01": 7698, ...},
     "stations": {"2015-01": 58, ...},
     "generated_at": "..."}

Manifests are read from the local ``data/`` tree (newer exports) and, when
given, an extra ``--data-repo`` root holding older exports, merged by month.
An existing ``rides.json`` in either root is used as the base so re-runs are
monotonic: counts are added/updated, never dropped. (The dataset's home is
now Hugging Face; this script is a local/CI convenience over whatever
sidecars happen to be on disk.)

Run it after any backfill / new-month export so the homepage timeline picks up
newly-exported months. With no city argument, every city present in either
root is refreshed.

    .venv/bin/python scripts/write_rides_registry.py             # all cities
    .venv/bin/python scripts/write_rides_registry.py nyc boston  # just these
    .venv/bin/python scripts/write_rides_registry.py --data-repo /path/to/repo
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
_MONTH_DIR_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def _month_metrics(root: Path, city: str) -> tuple[dict[str, int], dict[str, int]]:
    """Scan ``<root>/<city>/<YYYY-MM>/manifest.json`` for ride/station counts.

    Returns ``({ym: n_rides}, {ym: len(stations)})``; a month whose manifest
    lacks one of the fields is simply absent from that map.
    """
    rides: dict[str, int] = {}
    stations: dict[str, int] = {}
    city_dir = root / city
    if not city_dir.is_dir():
        return rides, stations
    for d in sorted(city_dir.iterdir()):
        if not d.is_dir() or not _MONTH_DIR_RE.match(d.name):
            continue
        manifest = d / "manifest.json"
        if not manifest.is_file():
            continue
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            continue
        n = data.get("n_rides")
        if isinstance(n, int):
            rides[d.name] = n
        st = data.get("stations")
        if isinstance(st, list):
            stations[d.name] = len(st)
    return rides, stations


def _existing_registry(repo: Path, city: str) -> tuple[dict[str, int], dict[str, int]]:
    """Read a previously-published ``rides.json`` from the data repo (if any)."""
    f = repo / city / "rides.json"
    if not f.is_file():
        return {}, {}
    try:
        data = json.loads(f.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}, {}
    rides = data.get("rides")
    stations = data.get("stations")
    return (
        dict(rides) if isinstance(rides, dict) else {},
        dict(stations) if isinstance(stations, dict) else {},
    )


def write_city_registry(city: str, data_root: Path, repo: Path | None = None) -> dict | None:
    """Merge manifest counts + the existing registry; write ``data/<city>/rides.json``."""
    rides: dict[str, int] = {}
    stations: dict[str, int] = {}
    # Base: the previously-published registry in either root, so re-runs
    # never drop counts (months whose sidecars were reclaimed keep history).
    for root in (repo, data_root):
        if root is None:
            continue
        e_rides, e_stations = _existing_registry(root, city)
        rides.update(e_rides)
        stations.update(e_stations)
    # Extra root first, then local data/ (newest exports win on conflict).
    for root in (repo, data_root):
        if root is None:
            continue
        r, s = _month_metrics(root, city)
        rides.update(r)
        stations.update(s)
    if not rides and not stations:
        return None
    registry = {
        "city": city,
        "rides": {ym: rides[ym] for ym in sorted(rides)},
        "stations": {ym: stations[ym] for ym in sorted(stations)},
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    out_dir = data_root / city
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "rides.json").write_text(
        json.dumps(registry, indent=2) + "\n", encoding="utf-8"
    )
    return registry


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cities", nargs="*", help="city names (default: all in either root)")
    ap.add_argument(
        "--data-repo",
        default=None,
        type=Path,
        help="optional extra root holding older month manifests (e.g. a local staging tree)",
    )
    ap.add_argument(
        "--data-root", default=REPO_ROOT / "data", type=Path, help="app-repo data/ tree"
    )
    args = ap.parse_args()

    # Union of cities seen in either root. A subdirectory counts as a city only
    # if it holds a rides.json or at least one YYYY-MM month dir (skips .git,
    # neighborhood_refs/, infra/, years/, etc.).
    def _is_city(d: Path) -> bool:
        if not d.is_dir() or d.name.startswith("."):
            return False
        if (d / "rides.json").is_file():
            return True
        return any(
            sub.is_dir() and _MONTH_DIR_RE.match(sub.name) for sub in d.iterdir()
        )

    cities: set[str] = set()
    for root in (args.data_root, args.data_repo):
        if root.is_dir():
            cities.update(d.name for d in root.iterdir() if _is_city(d))
    if args.cities:
        cities &= set(args.cities)

    for city in sorted(cities):
        reg = write_city_registry(city, args.data_root, args.data_repo)
        if reg is None:
            print(f"{city}: no month manifests or prior registry — skipped")
            continue
        rides = reg["rides"]
        stations = reg["stations"]
        parts = [f"{city}:"]
        if rides:
            parts.append(
                f"{len(rides)} month(s) {min(rides)}..{max(rides)}, "
                f"total {sum(rides.values()):,} rides"
            )
        if stations:
            parts.append(
                f"{len(stations)} month(s) with station counts "
                f"({min(stations.values())} to {max(stations.values())})"
            )
        print(" ".join(parts))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())