#!/usr/bin/env python
"""Batch-compute trip-mile shares on bike infrastructure for every month.

The per-month ``export_infra_coverage.py`` needs the month's
``routes.parquet`` on disk; ``backlog_to_hf.sh`` reclaims local sidecars
once a month is published, so most months only exist on Hugging Face.
This batch script fills the gaps: for every month in ``months.json`` that
is missing from (or stale in) the city's ``infra_coverage.json``
registry, it downloads ``routes.parquet`` from the HF dataset, computes
the trip-weighted shares against the city's latest local infra snapshot
(``data/<city>/infra/``), and merges the result into the registry.

    .venv/bin/python scripts/build_infra_coverage.py            # all cities
    .venv/bin/python scripts/build_infra_coverage.py nyc        # one city
    .venv/bin/python scripts/build_infra_coverage.py nyc --no-upload

Shares are relative to the (current) infra snapshot — see the caveat in
:mod:`bike_network_traffic.infra_coverage`. Idempotent: months already in
the registry with the same ``infra_month`` are skipped, so re-runs only
fill gaps (or pick up a newer snapshot). Uploads the registry to HF with
``hf upload`` unless ``--no-upload``.
"""

from __future__ import annotations

import argparse
import json
import tempfile
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
_DEFAULT_HF_BASE = (
    "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
)


def _fetch_json(url: str) -> dict | None:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "bike-network-traffic"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def _load_registry(city: str, data_root: Path, hf_base: str) -> dict:
    path = data_root / city / "infra_coverage.json"
    if path.is_file():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("months"), dict):
                return data
        except json.JSONDecodeError:
            pass
    remote = _fetch_json(f"{hf_base.rstrip('/')}/{city}/infra_coverage.json")
    if isinstance(remote, dict) and isinstance(remote.get("months"), dict):
        return remote
    return {"city": city, "months": {}}


def _load_months(city: str, data_root: Path, hf_base: str) -> list[str]:
    path = data_root / city / "months.json"
    if path.is_file():
        try:
            months = json.loads(path.read_text(encoding="utf-8")).get("months", [])
            if isinstance(months, list) and months:
                return sorted(m for m in months if isinstance(m, str))
        except (json.JSONDecodeError, AttributeError):
            pass
    remote = _fetch_json(f"{hf_base.rstrip('/')}/{city}/months.json")
    if isinstance(remote, dict) and isinstance(remote.get("months"), list):
        return sorted(m for m in remote["months"] if isinstance(m, str))
    return []


def _routes_table(city: str, ym: str, data_root: Path, hf_base: str, tmp: Path):
    """Local routes.parquet if present, else download it from HF."""
    import pyarrow.parquet as pq

    local = data_root / city / ym / "routes.parquet"
    if local.is_file():
        return pq.read_table(local, columns=["trips", "coords"])
    dest = tmp / f"{city}-{ym}-routes.parquet"
    url = f"{hf_base.rstrip('/')}/{city}/{ym}/routes.parquet"
    req = urllib.request.Request(url, headers={"User-Agent": "bike-network-traffic"})
    with urllib.request.urlopen(req, timeout=120) as resp, dest.open("wb") as fh:
        fh.write(resp.read())
    return pq.read_table(dest, columns=["trips", "coords"])


def build_city(city: str, data_root: Path, hf_base: str, infra_month: str | None) -> int:
    import pyarrow.parquet as pq

    from bike_network_traffic.infra_coverage import compute_infra_coverage

    infra_dir = data_root / city / "infra"
    index = json.loads((infra_dir / "index.json").read_text(encoding="utf-8"))
    chosen = infra_month or str(index.get("latest") or "")
    snap = next((s for s in index.get("snapshots", []) if str(s.get("month")) == chosen), None)
    if snap is None:
        raise SystemExit(f"{city}: no infra snapshot for {chosen!r}")
    infra = pq.read_table(infra_dir / str(snap["file"]), columns=["coords", "kind"])
    print(f"{city}: infra {chosen} ({snap.get('rows', '?')} ways)", flush=True)

    registry = _load_registry(city, data_root, hf_base)
    registry.setdefault("months", {})
    months = _load_months(city, data_root, hf_base)
    todo = [ym for ym in months if registry["months"].get(ym, {}).get("infra_month") != chosen]
    print(f"{city}: {len(todo)} month(s) to compute", flush=True)

    reg_path = data_root / city / "infra_coverage.json"
    with tempfile.TemporaryDirectory(prefix=f"infra-cov-{city}-") as tmpdir:
        tmp = Path(tmpdir)
        for ym in todo:
            year, month = int(ym[:4]), int(ym[5:7])
            routes = _routes_table(city, ym, data_root, hf_base, tmp)
            stats = compute_infra_coverage(routes, infra)
            registry["months"][ym] = {
                "city": city,
                "year": year,
                "month": month,
                "infra_month": chosen,
                **stats,
            }
            # Write after each month: a crash mid-batch keeps the progress.
            reg_path.write_text(json.dumps(registry, indent=2) + "\n", encoding="utf-8")
            print(
                f"  {ym}: any-infra {stats['any_infra_share']:.1%}, "
                f"protected {stats['protected_share']:.1%}",
                flush=True,
            )
    return len(todo)


def upload_registry(city: str, data_root: Path) -> None:
    import shutil
    import subprocess

    src = data_root / city / "infra_coverage.json"
    if not src.is_file():
        return
    with tempfile.TemporaryDirectory(prefix=f"hf-stage-{city}-") as stage:
        dest = Path(stage) / city
        dest.mkdir(parents=True)
        shutil.copy2(src, dest / "infra_coverage.json")
        subprocess.run(
            [
                "hf",
                "upload",
                "cornhundred/bike_network_traffic_data",
                stage,
                "--type",
                "dataset",
                "--include",
                f"{city}/infra_coverage.json",
            ],
            check=True,
        )
    print(f"{city}: uploaded infra_coverage.json to HF", flush=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cities", nargs="*", help="city names (default: all under data/)")
    ap.add_argument("--hf-base", default=_DEFAULT_HF_BASE, help="HF dataset resolve base")
    ap.add_argument("--infra-month", default=None, help="infra snapshot YYYY-MM (default: latest)")
    ap.add_argument("--no-upload", action="store_true", help="write local registries only")
    args = ap.parse_args(argv)

    data_root = REPO_ROOT / "data"
    cities = args.cities or sorted(
        d.name for d in data_root.iterdir() if d.is_dir() and (d / "months.json").is_file()
    )
    for city in cities:
        done = build_city(city, data_root, args.hf_base, args.infra_month)
        if done and not args.no_upload:
            upload_registry(city, data_root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
