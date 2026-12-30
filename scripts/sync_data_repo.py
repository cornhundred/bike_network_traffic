"""Stage the processed dataset and upload it to the Hugging Face dataset.

The app repo (bike_network_traffic) keeps the code + generated demo pages;
the processed dataset (parquet sidecars, manifests, registries, infra
snapshots, neighborhood refs) lives on Hugging Face
(``cornhundred/bike_network_traffic_data``) — the GitHub
``bike_network_traffic_data`` repo was retired once parity with HF was
verified (``scripts/check_hf_parity.py``). This script stages app-repo
``data/`` (minus the HTML pages) into an HF-layout tree and uploads it;
``hf upload`` is diff-based, so monthly syncs transfer only new/changed
files. HF has no 100 MB per-file / 2 GiB push limits, so NYC year
``routes.parquet`` files (104-112 MB) upload directly.

Usage::

    .venv/bin/python scripts/sync_data_repo.py --hf          # stage + upload
    .venv/bin/python scripts/sync_data_repo.py --hf --cities boston dc
    .venv/bin/python scripts/sync_data_repo.py --staging /tmp/stage --hf

Requires the ``hf`` CLI authenticated (``hf auth login`` or ``HF_TOKEN``).
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

# Dataset file patterns synced per city/month/year directory. HTML demo
# pages stay in the app repo (generated app artifacts; only the dataset
# needs to live on HF).
_DATASET_GLOBS = ("*.parquet", "*.h5ad", "*.json", "manifest.json", "index.json")
_REGISTRY_FILES = ("months.json", "years.json", "rides.json")


def _copy_one(src: Path, dest: Path) -> bool:
    """Copy one file into the staging tree (HF has no per-file size limit)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
    return True


def _sync_dir(src: Path, dest: Path) -> None:
    """Copy the dataset files of ``src`` into ``dest``.

    Top-level files matching ``_DATASET_GLOBS`` (parquet sidecars, h5ad
    archives, JSON/manifests) plus everything under ``cgm/`` — the
    Clustergram Zarr stores (``cgm/od.zarr``, ``cgm/streets.zarr``) are
    directories of many small files, so they need the recursive walk.
    """
    dest.mkdir(parents=True, exist_ok=True)
    for f in sorted(src.rglob("*")):
        if not f.is_file():
            continue
        rel = f.relative_to(src)
        if rel.parts[0] == "cgm":
            _copy_one(f, dest / rel)
        elif len(rel.parts) == 1 and any(f.match(g) for g in _DATASET_GLOBS):
            _copy_one(f, dest / f.name)


def sync(data_root: Path, staging: Path, cities: list[str] | None = None) -> list[str]:
    """Stage the dataset for each city into ``staging``; return staged paths.

    The staging tree mirrors the HF dataset layout (``<city>/...`` at the
    root), so ``hf upload <staging>`` publishes it verbatim. No git involved.
    """
    staging.mkdir(parents=True, exist_ok=True)
    changed: list[str] = []
    city_dirs = sorted(d for d in data_root.iterdir() if d.is_dir()) if data_root.exists() else []
    selected = [d for d in city_dirs if not cities or d.name in cities]
    for city in selected:
        # Month + year sidecar dirs: <city>/YYYY-MM/ and <city>/years/YYYY/.
        period_dirs: list[Path] = []
        for d in sorted(city.iterdir()):
            if not d.is_dir():
                continue
            name = d.name
            if len(name) == 7 and name[4] == "-" and name[:4].isdigit():
                period_dirs.append(d)
            elif name == "years":
                period_dirs.extend(
                    y for y in sorted(d.iterdir()) if y.is_dir() and y.name.isdigit()
                )
        for d in period_dirs:
            if not (d / "manifest.json").exists():
                continue
            rel = d.relative_to(data_root)
            _sync_dir(d, staging / rel)
            changed.append(str(rel))
        # infra/ snapshots keep index.json + *.parquet (same globs).
        infra = city / "infra"
        if infra.exists():
            _sync_dir(infra, staging / city.name / "infra")
            changed.append(f"{city.name}/infra")
        for reg in _REGISTRY_FILES:
            f = city / reg
            if f.exists() and _copy_one(f, staging / city.name / reg):
                changed.append(f"{city.name}/{reg}")
    # Neighborhood reference points (shared, not per-city).
    refs = data_root / "neighborhood_refs"
    if refs.exists():
        _sync_dir(refs, staging / "neighborhood_refs")
        changed.append("neighborhood_refs")
    return changed


def main(argv: list[str] | None = None) -> int:
    repo_root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-root", default=repo_root / "data", type=Path)
    ap.add_argument(
        "--staging",
        default=None,
        type=Path,
        help="staging tree in HF layout (default: a fresh temp dir, kept only for the upload)",
    )
    ap.add_argument("--cities", nargs="*", default=None, help="subset of cities (default: all)")
    ap.add_argument(
        "--hf",
        action="store_true",
        help="upload the staged tree to the HF dataset (diff-based `hf upload`)",
    )
    ap.add_argument(
        "--hf-repo",
        default="cornhundred/bike_network_traffic_data",
        help="HF dataset repo id (default: cornhundred/bike_network_traffic_data)",
    )
    args = ap.parse_args(argv)

    import tempfile

    staging = args.staging or Path(tempfile.mkdtemp(prefix="hf-stage-"))
    changed = sync(args.data_root, staging, args.cities)
    print(f"staged {len(changed)} dataset entries into {staging}")
    if not args.hf:
        print("staged only — pass --hf to upload to Hugging Face")
        return 0
    if not shutil.which("hf"):
        raise SystemExit(
            "hf CLI not found — install: curl -LsSf https://hf.co/cli/install.sh | bash"
        )
    subprocess.run(
        ["hf", "upload", args.hf_repo, str(staging), "--type", "dataset"],
        check=True,
    )
    print(f"uploaded to https://huggingface.co/datasets/{args.hf_repo}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
