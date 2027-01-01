#!/usr/bin/env python
"""CLI: write ``data/<city>/months.json`` — the month registry for the gallery.

The homepage timeline (``index.html``) and the viewer's auto-advance
(``viewer.html``) fetch this registry to decide which months exist: only
months listed here get a timeline bar / a selection slot. ``rides.json``
only supplies each bar's height, so a truncated ``months.json`` hides
months that are otherwise fully processed.

A month counts as published when ANY signal is present:

- ``manifest.json`` (+ ``routes.parquet``) — the full sidecar set is on disk;
- a ``demo_*.html`` page — written only after a successful export;
- the previous ``months.json`` — the registry is monotonic, so a re-run
  never drops months (see below);
- ``rides.json`` — its keys are months whose manifests were harvested for
  ride/station counts, i.e. months that were exported at some point;
- the HF dataset's ``months.json`` (``--hf-base``, the default) — the
  published registry, for months whose local sidecars were reclaimed.

The previous version scanned only the local tree. After
``scripts/backlog_to_hf.sh`` reclaims a year's local sidecars (they live
on HF), a re-run found only the handful of months still on disk and
*overwrote* a complete registry with a few-month stub — e.g. Bay Wheels
collapsed to 2026 only, Portland to three 2019 months, even though all
106/50 months were on HF. The union above makes re-runs monotonic, the
same way ``scripts/write_rides_registry.py`` already is.

Months are sorted newest first; ``latest`` is the first entry. Run it after
any backfill (``scripts/build_backlog.py`` / ``scripts/backlog_to_hf.sh``)
so the homepage timeline picks up newly-exported months. With no city
argument, all cities under ``data/`` are refreshed.

    .venv/bin/python scripts/write_month_registry.py            # all cities
    .venv/bin/python scripts/write_month_registry.py nyc boston # just these
    .venv/bin/python scripts/write_month_registry.py --no-hf    # local only
"""

from __future__ import annotations

import argparse
import json
import re
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
_MONTH_DIR_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_DEFAULT_HF_BASE = (
    "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
)


def _fetch_json(url: str, *, timeout: float = 30.0) -> dict | None:
    """GET ``url`` and parse JSON; None on any HTTP/network/parse failure."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "bike-network-traffic"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _registry_months(path: Path) -> set[str]:
    """Months listed in an existing ``months.json`` (empty if absent/bad)."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    months = data.get("months") if isinstance(data, dict) else None
    if not isinstance(months, list):
        return set()
    return {m for m in months if isinstance(m, str) and _MONTH_DIR_RE.match(m)}


def _rides_months(path: Path) -> set[str]:
    """Months with ride/station counts in an existing ``rides.json``."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    found: set[str] = set()
    for key in ("rides", "stations"):
        values = data.get(key) if isinstance(data, dict) else None
        if isinstance(values, dict):
            found.update(m for m in values if _MONTH_DIR_RE.match(m))
    return found


def _local_months(city_dir: Path) -> set[str]:
    """Months with sidecars or a demo page on disk under ``city_dir``."""
    found: set[str] = set()
    for d in sorted(city_dir.iterdir()):
        if not d.is_dir() or not _MONTH_DIR_RE.match(d.name):
            continue
        sidecars = (d / "manifest.json").exists() and (d / "routes.parquet").exists()
        page = (d / "demo_map_only.html").exists() or (d / "demo_widget.html").exists()
        if sidecars or page:
            found.add(d.name)
    return found


def write_city_registry(city_dir: Path, hf_base: str | None = None) -> dict | None:
    """Write ``<city_dir>/months.json``; None if no published months found.

    The month set is the union of the local scan, the previous registry,
    ``rides.json``, and (when ``hf_base`` is given) the HF registry, so
    re-runs after a sidecar reclaim never shrink the published list.
    """
    city = city_dir.name
    months = _local_months(city_dir)
    months |= _registry_months(city_dir / "months.json")
    months |= _rides_months(city_dir / "rides.json")
    if hf_base:
        data = _fetch_json(f"{hf_base.rstrip('/')}/{city}/months.json")
        if isinstance(data, dict):
            months |= {
                m for m in data.get("months", []) if isinstance(m, str) and _MONTH_DIR_RE.match(m)
            }
    if not months:
        return None
    ordered = sorted(months, reverse=True)
    registry = {"city": city, "months": ordered, "latest": ordered[0]}
    (city_dir / "months.json").write_text(json.dumps(registry, indent=2) + "\n", encoding="utf-8")
    return registry


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cities", nargs="*", help="city names under data/ (default: all)")
    ap.add_argument(
        "--hf-base",
        default=_DEFAULT_HF_BASE,
        help="HF dataset resolve base for the published months.json (default: %(default)s)",
    )
    ap.add_argument(
        "--no-hf",
        action="store_true",
        help="local signals only (no network fetch)",
    )
    args = ap.parse_args()
    hf_base = None if args.no_hf else args.hf_base

    data_root = REPO_ROOT / "data"
    city_dirs = sorted(p for p in data_root.iterdir() if p.is_dir())
    if args.cities:
        city_dirs = [p for p in city_dirs if p.name in set(args.cities)]
    for city_dir in city_dirs:
        reg = write_city_registry(city_dir, hf_base=hf_base)
        if reg is None:
            print(f"{city_dir.name}: no exported months — skipped")
        else:
            print(f"{city_dir.name}: {len(reg['months'])} month(s), latest {reg['latest']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
