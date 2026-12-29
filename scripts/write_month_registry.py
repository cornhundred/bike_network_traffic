#!/usr/bin/env python
"""CLI: write ``data/<city>/months.json`` — the month registry for the gallery.

Scans ``data/<city>/<YYYY-MM>/`` for every month whose sidecars OR demo page
are present and writes a small JSON registry the homepage dropdowns fetch::

    {"city": "nyc", "months": ["2026-11", "2026-03", ...], "latest": "2026-11"}

A month counts as published when EITHER signal is present:

- ``manifest.json`` (+ ``routes.parquet``) — the full sidecar set is on disk;
- a ``demo_*.html`` page — written only after a successful export, and it
  survives ``scripts/backlog_to_hf.sh``'s sidecar reclaim (which deletes the
  local parquet/manifest once the month is on HF), so reclaimed months stay
  registered instead of silently dropping out of the dropdowns.

Months are sorted newest first; ``latest`` is the first entry. Run it after
any backfill (``scripts/build_backlog.py`` / the weekly GitHub Action) so the
homepage dropdowns pick up newly-exported months. With no city argument, all
cities under ``data/`` are refreshed.

    .venv/bin/python scripts/write_month_registry.py            # all cities
    .venv/bin/python scripts/write_month_registry.py nyc boston # just these
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
_MONTH_DIR_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def write_city_registry(city_dir: Path) -> dict | None:
    """Write ``<city_dir>/months.json`` from the month dirs present; None if none."""
    city = city_dir.name
    months = []
    for d in sorted(city_dir.iterdir()):
        if not d.is_dir() or not _MONTH_DIR_RE.match(d.name):
            continue
        # Published = full sidecars on disk, OR a demo page (the page is
        # written after the sidecars and survives the backlog's reclaim, so
        # months already shipped to HF stay registered).
        sidecars = (d / "manifest.json").exists() and (d / "routes.parquet").exists()
        page = (d / "demo_map_only.html").exists() or (d / "demo_widget.html").exists()
        if not (sidecars or page):
            continue
        months.append(d.name)
    months.sort(reverse=True)
    if not months:
        return None
    registry = {"city": city, "months": months, "latest": months[0]}
    (city_dir / "months.json").write_text(
        json.dumps(registry, indent=2) + "\n", encoding="utf-8"
    )
    return registry


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cities", nargs="*", help="city names under data/ (default: all)")
    args = ap.parse_args()

    data_root = REPO_ROOT / "data"
    city_dirs = sorted(p for p in data_root.iterdir() if p.is_dir())
    if args.cities:
        city_dirs = [p for p in city_dirs if p.name in set(args.cities)]
    for city_dir in city_dirs:
        reg = write_city_registry(city_dir)
        if reg is None:
            print(f"{city_dir.name}: no exported months — skipped")
        else:
            print(f"{city_dir.name}: {len(reg['months'])} month(s), latest {reg['latest']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())