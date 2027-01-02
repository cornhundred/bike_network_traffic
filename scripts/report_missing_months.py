#!/usr/bin/env python
"""Report published months that are not yet on the HF dataset.

For each city, enumerates the months published upstream
(``list_available_months`` — bucket listing, or the quarterly URL tables)
and HEADs ``manifest.json`` + ``config.json`` for each on the HF resolve
endpoint. A month counts as present only when both are 200 — the same
bar ``scripts/backlog_to_hf.sh`` uses, since months exported before the
standalone viewer have a manifest but no ``config.json``.

This is the ``--dry-run`` preview of ``scripts/monthly_update.sh`` (and
the "what's unpublished?" check from the old monthly-update flow):

    .venv/bin/python scripts/report_missing_months.py            # all cities
    .venv/bin/python scripts/report_missing_months.py nyc boston
"""

from __future__ import annotations

import argparse
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable

_DEFAULT_HF_BASE = (
    "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
)
# East to west: east coast, then the Midwest, then the west coast.
_ALL_CITIES = (
    "boston",
    "nyc",
    "montreal",
    "philadelphia",
    "dc",
    "pittsburgh",
    "columbus",
    "chicago",
    "austin",
    "portland",
    "baywheels",
    "losangeles",
)


def _head_status(url: str, *, timeout: float = 20.0) -> int:
    """HTTP status of ``url`` (HEAD, following redirects); 0 on transport error."""
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "bike-network-traffic"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except (urllib.error.URLError, OSError):
        return 0


def find_missing_months(
    city: str,
    published: list[tuple[int, int]],
    hf_base: str,
    head_fn: Callable[[str], int] = _head_status,
) -> list[str]:
    """Published ``YYYY-MM`` strings whose sidecars are incomplete on HF."""
    missing: list[str] = []
    base = hf_base.rstrip("/")
    for year, month in published:
        ym = f"{year:04d}-{month:02d}"
        ok = all(
            head_fn(f"{base}/{city}/{ym}/{name}") == 200
            for name in ("manifest.json", "config.json")
        )
        if not ok:
            missing.append(ym)
        time.sleep(0.05)  # keep HEAD bursts under HF's rate limits
    return missing


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "cities",
        nargs="*",
        default=list(_ALL_CITIES),
        help="city names (default: all nine)",
    )
    ap.add_argument(
        "--hf-base",
        default=_DEFAULT_HF_BASE,
        help="HF dataset resolve base (default: %(default)s)",
    )
    args = ap.parse_args(argv)

    from bike_network_traffic import list_available_months

    for city in args.cities:
        try:
            published = sorted(list_available_months(city))
        except Exception as e:  # bucket listing is the only network step
            print(f"{city}: could not list published months ({e}) — skipped")
            continue
        missing = find_missing_months(city, published, args.hf_base)
        if missing:
            print(f"{city}: {len(missing)} of {len(published)} missing on HF: {', '.join(missing)}")
        else:
            print(f"{city}: complete — all {len(published)} published months on HF")
    return 0


if __name__ == "__main__":
    sys.exit(main())
