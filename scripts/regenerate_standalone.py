#!/usr/bin/env python
"""Regenerate standalone artifacts (config.json + Zarr + h5ad) for months
exported before the standalone viewer existed.

Months published by ``backlog_to_hf.sh`` before ``_write_demo_page`` wrote
``config.json``/``cgm/*.zarr``/``*.h5ad`` have only parquet sidecars, so
``viewer.html`` reports "No config.json for <city> <ym>". This script
repairs a city month-by-month via the exporter's skip path (download
``manifest.json`` + ``routes.parquet`` + ``streets.parquet`` from HF,
re-run clustering, upload the new artifacts) — no re-routing, and local
sidecars are reclaimed afterwards (demo pages are no longer kept: the
standalone viewer replaced them).

    .venv/bin/python scripts/regenerate_standalone.py dc chicago
    .venv/bin/python scripts/regenerate_standalone.py dc --jobs 2 --dry-run

Months whose ``config.json`` already answers 200 on HF are skipped, so
re-runs only repair what's missing. Nothing to commit afterwards: the
artifacts live on HF and the demo pages are deleted locally.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
HF_REPO = "cornhundred/bike_network_traffic_data"
HF_BASE = "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
PY = str(REPO_ROOT / ".venv" / "bin" / "python")
MIN_FREE_GB = 10


def _log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _hf_status(city: str, ym: str, name: str) -> int:
    out = subprocess.run(
        [
            "curl",
            "-s",
            "-L",
            "--max-time",
            "30",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            f"{HF_BASE}/{city}/{ym}/{name}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    try:
        return int(out.stdout.strip())
    except ValueError:
        return 0


def _free_gb() -> float:
    out = subprocess.run(["df", "-g", str(REPO_ROOT)], capture_output=True, text=True)
    try:
        return float(out.stdout.splitlines()[1].split()[3])
    except (IndexError, ValueError):
        return 999.0


def _download(city: str, ym: str, name: str, dest: Path) -> None:
    subprocess.run(
        ["curl", "-sL", "--fail", "-o", str(dest), f"{HF_BASE}/{city}/{ym}/{name}"],
        check=True,
    )


def regenerate_month(city: str, ym: str) -> str:
    """Repair one month; returns a one-line outcome."""
    out = REPO_ROOT / "data" / city / ym
    if _hf_status(city, ym, "config.json") == 200:
        return f"{city} {ym}: already on HF — skip"
    if _free_gb() < MIN_FREE_GB:
        return f"{city} {ym}: SKIPPED — <{MIN_FREE_GB}GB free"
    for name in ("manifest.json", "routes.parquet", "streets.parquet"):
        _download(city, ym, name, out / name)
    year, month = int(ym[:4]), int(ym[5:7])
    subprocess.run(
        [
            PY,
            str(REPO_ROOT / "scripts" / "export_month_parquet.py"),
            city,
            str(year),
            str(month),
            "--out",
            str(out),
            "--data-base",
            HF_BASE,
            "--no-demo-pages",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    upload_month(city, ym, out)
    # Reclaim: sidecars live on HF; demo pages are retired (viewer.html
    # is the only shipped view), so drop them too.
    for name in ("routes.parquet", "streets.parquet", "manifest.json", "config.json"):
        (out / name).unlink(missing_ok=True)
    shutil.rmtree(out / "cgm", ignore_errors=True)
    for f in out.glob("*.h5ad"):
        f.unlink(missing_ok=True)
    for f in out.glob("demo_*.html"):
        f.unlink(missing_ok=True)
    cache = Path.home() / ".cache" / "bike_network_traffic" / city
    for entry in cache.glob(f"{year}{month:02d}-*"):
        shutil.rmtree(entry, ignore_errors=True)
    return f"{city} {ym}: regenerated + uploaded"


def upload_month(city: str, ym: str, out: Path) -> None:
    """Upload config.json + cgm/ + *.h5ad + manifest.json for one month."""
    with tempfile.TemporaryDirectory(prefix=f"hf-stage-{city}-{ym}-") as stage:
        dest = Path(stage) / city / ym
        dest.mkdir(parents=True)
        for name in ("config.json", "manifest.json"):
            shutil.copy2(out / name, dest / name)
        for f in out.glob("*.h5ad"):
            shutil.copy2(f, dest / f.name)
        shutil.copytree(out / "cgm", dest / "cgm")
        subprocess.run(
            [
                "hf",
                "upload",
                HF_REPO,
                stage,
                "--type",
                "dataset",
                "--include",
                f"{city}/{ym}/*",
                "--include",
                f"{city}/{ym}/cgm/**",
            ],
            check=True,
            capture_output=True,
            text=True,
        )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cities", nargs="+", help="city names to repair")
    ap.add_argument("--jobs", type=int, default=3, help="parallel month workers")
    ap.add_argument("--dry-run", action="store_true", help="list months, do nothing")
    args = ap.parse_args(argv)

    jobs: list[tuple[str, str]] = []
    for city in args.cities:
        months = json.loads(
            (REPO_ROOT / "data" / city / "months.json").read_text(encoding="utf-8")
        )["months"]
        jobs.extend((city, ym) for ym in sorted(months))
    if args.dry_run:
        for city, ym in jobs:
            _log(f"DRY-RUN {city} {ym} (config on HF: {_hf_status(city, ym, 'config.json')})")
        return 0

    failed: list[str] = []
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {pool.submit(regenerate_month, city, ym): (city, ym) for city, ym in jobs}
        for fut in futures:
            city, ym = futures[fut]
            try:
                _log(fut.result())
            except Exception as err:  # keep repairing other months
                failed.append(f"{city} {ym}: {err}")
                _log(f"FAILED {city} {ym}: {err}")
    if failed:
        _log(f"DONE with {len(failed)} failure(s):")
        for f in failed:
            _log(f"  {f}")
        return 1
    _log("DONE — all months repaired")
    return 0


if __name__ == "__main__":
    sys.exit(main())
