"""Copy the processed dataset from the app repo into the data repo (and push).

The app repo (bike_network_traffic) keeps the code + generated demo pages;
the processed dataset (parquet sidecars, manifests, registries, infra
snapshots, neighborhood refs) lives in the companion repo
``bike_network_traffic_data`` so the app repo stays code-only. This script
is the one-way sync: app repo ``data/`` -> data repo, minus the HTML pages.

Usage::

    .venv/bin/python scripts/sync_data_repo.py            # copy + commit
    .venv/bin/python scripts/sync_data_repo.py --push     # ...and publish
    .venv/bin/python scripts/sync_data_repo.py --cities boston dc
    .venv/bin/python scripts/sync_data_repo.py --hf       # ...and mirror to HF

``--hf`` mirrors the synced tree to the Hugging Face dataset
``cornhundred/bike_network_traffic_data`` (the backlog home — no 2 GiB push
limit). ``hf upload`` is diff-based: it checks every file but transfers only
new/changed ones, so monthly syncs upload just the new months. Requires the
``hf`` CLI authenticated (``hf auth login``).

The data repo checkout must exist with ``origin`` pointed at
github.com/cornhundred/bike_network_traffic_data::

    git clone git@github.com:cornhundred/bike_network_traffic_data.git \
        ../bike_network_traffic_data
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

# Dataset file patterns synced per city/month/year directory. HTML demo
# pages stay in the app repo (generated app artifacts; raw GitHub serves
# them as text/plain — only the dataset needs to live here).
_DATASET_GLOBS = ("*.parquet", "*.json", "manifest.json", "index.json")
_REGISTRY_FILES = ("months.json", "years.json", "rides.json")

# GitHub's pre-receive hook rejects any push containing a file over 100 MB —
# the nyc year routes.parquet sidecars (104-112 MB) hit this and stay HF-only.
# Skip (and warn about) anything above this so a sync never stages a file the
# mirror cannot push. Matches the weekly Action's `find -size +95M` guard.
_MAX_SYNC_BYTES = 95 * 1024 * 1024


def _copy_one(src: Path, dest: Path) -> bool:
    """Copy one file, skipping (with a warning) anything over the size limit."""
    if src.stat().st_size > _MAX_SYNC_BYTES:
        print(f"  skip (over {_MAX_SYNC_BYTES // (1024 * 1024)} MiB, GitHub push limit): {src}")
        return False
    shutil.copy2(src, dest)
    return True


def _sync_dir(src: Path, dest: Path) -> None:
    """Copy the dataset files of ``src`` into ``dest`` (rsync when present)."""
    dest.mkdir(parents=True, exist_ok=True)
    if shutil.which("rsync"):
        cmd = [
            "rsync",
            "-a",
            f"--max-size={_MAX_SYNC_BYTES // (1024 * 1024)}m",
            *[f"--include={g}" for g in _DATASET_GLOBS],
            "--exclude=*",
            f"{src}/",
            f"{dest}/",
        ]
        subprocess.run(cmd, check=True)
        return
    for pattern in _DATASET_GLOBS:
        for f in src.glob(pattern):
            _copy_one(f, dest / f.name)


def sync(data_root: Path, repo: Path, cities: list[str] | None = None) -> list[str]:
    """Copy the dataset for each city into the data repo; return changed paths."""
    if not repo.exists():
        raise SystemExit(
            f"data repo not found at {repo} — clone it first:\n"
            "  git clone git@github.com:cornhundred/bike_network_traffic_data.git "
            f"{repo}"
        )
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
            _sync_dir(d, repo / rel)
            changed.append(str(rel))
        # infra/ snapshots keep index.json + *.parquet (same globs).
        infra = city / "infra"
        if infra.exists():
            _sync_dir(infra, repo / city.name / "infra")
            changed.append(f"{city.name}/infra")
        for reg in _REGISTRY_FILES:
            f = city / reg
            if f.exists() and _copy_one(f, repo / city.name / reg):
                changed.append(f"{city.name}/{reg}")
    # Neighborhood reference points (shared, not per-city).
    refs = data_root / "neighborhood_refs"
    if refs.exists():
        _sync_dir(refs, repo / "neighborhood_refs")
        changed.append("neighborhood_refs")
    return changed


def main(argv: list[str] | None = None) -> int:
    repo_root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-root", default=repo_root / "data", type=Path)
    ap.add_argument(
        "--repo",
        default=repo_root.parent / "bike_network_traffic_data",
        type=Path,
        help="checkout of the bike_network_traffic_data repo",
    )
    ap.add_argument("--cities", nargs="*", default=None, help="subset of cities (default: all)")
    ap.add_argument("--push", action="store_true", help="git push after committing")
    ap.add_argument(
        "--hf",
        action="store_true",
        help=(
            "mirror the synced tree to the HF dataset (diff-based `hf upload`; "
            "runs even when git has nothing new to commit)"
        ),
    )
    ap.add_argument(
        "--hf-repo",
        default="cornhundred/bike_network_traffic_data",
        help="HF dataset repo id (default: cornhundred/bike_network_traffic_data)",
    )
    ap.add_argument("--message", default=None, help="commit message (default: 'data: sync <date>')")
    args = ap.parse_args(argv)

    changed = sync(args.data_root, args.repo, args.cities)
    print(f"synced {len(changed)} dataset entries into {args.repo}")

    if args.hf:
        if not shutil.which("hf"):
            raise SystemExit("hf CLI not found — install: curl -LsSf https://hf.co/cli/install.sh | bash")
        subprocess.run(
            ["hf", "upload", args.hf_repo, str(args.repo), "--type", "dataset"],
            check=True,
        )
        print(f"mirrored to https://huggingface.co/datasets/{args.hf_repo}")

    subprocess.run(["git", "add", "-A"], cwd=args.repo, check=True)
    status = subprocess.run(
        ["git", "status", "--porcelain"], cwd=args.repo, capture_output=True, text=True, check=True
    )
    if not status.stdout.strip():
        print("data repo already up to date — nothing to commit")
        return 0
    from datetime import datetime, timezone

    message = args.message or f"data: sync {datetime.now(timezone.utc).strftime('%Y-%m-%d')}"
    subprocess.run(["git", "commit", "-m", message], cwd=args.repo, check=True)
    print(f"committed: {message}")
    if args.push:
        subprocess.run(["git", "push"], cwd=args.repo, check=True)
        print("pushed to origin")
    else:
        print("not pushed (pass --push to publish — the raw URLs the pages use need it)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
