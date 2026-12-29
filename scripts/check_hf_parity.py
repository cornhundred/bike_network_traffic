#!/usr/bin/env python
"""Verify the HF dataset is a superset of the GitHub data-repo mirror.

Every dataset file present in the ``bike_network_traffic_data`` GitHub
checkout must also be reachable at the same path on the Hugging Face
dataset. Run this before retiring the GitHub repo: a clean run (0 missing)
means nothing is lost by dropping the GitHub mirror.

    .venv/bin/python scripts/check_hf_parity.py
    .venv/bin/python scripts/check_hf_parity.py --root ../bike_network_traffic_data --only-manifests

HEADs follow the HF resolve 302 to the signed CDN URL; each file is one
cheap probe. Exit code 1 if anything is missing or unreachable.
"""

from __future__ import annotations

import argparse
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HF_BASE = "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
_USER_AGENT = "bike_network_traffic/parity-check (+https://github.com/cornhundred/bike_network_traffic)"


def _head(url: str, timeout: float = 30.0, retries: int = 4) -> int:
    """HEAD with backoff on 429s — HF's resolve endpoint rate-limits bursts."""
    import time

    for attempt in range(retries + 1):
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": _USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return int(resp.status)
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < retries:
                time.sleep(2.0 * (2**attempt))
                continue
            return int(e.code)
        except Exception:
            if attempt < retries:
                time.sleep(2.0 * (2**attempt))
                continue
            return 0
    return 429


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[1].parent / "bike_network_traffic_data",
        help="GitHub data-repo checkout to check against HF",
    )
    ap.add_argument("--hf-base", default=HF_BASE)
    ap.add_argument(
        "--only-manifests",
        action="store_true",
        help="check only manifest.json files (fast smoke test)",
    )
    ap.add_argument("--workers", type=int, default=2)
    args = ap.parse_args(argv)

    if not args.root.is_dir():
        print(f"error: data-repo checkout not found at {args.root}", file=sys.stderr)
        return 2

    files = sorted(
        p
        for p in args.root.rglob("*")
        if p.is_file() and ".git" not in p.parts and p.name != ".DS_Store"
    )
    if args.only_manifests:
        files = [p for p in files if p.name == "manifest.json"]
    print(f"checking {len(files)} file(s) under {args.root} against HF...")

    missing: list[str] = []
    unreachable: list[str] = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for rel, status in zip(
            (str(p.relative_to(args.root)) for p in files),
            pool.map(lambda p: _head(f"{args.hf_base.rstrip('/')}/{p.relative_to(args.root)}"), files),
            strict=True,
        ):
            if status == 404:
                missing.append(rel)
            elif status != 200:
                unreachable.append(f"{rel} (HTTP {status})")

    print(f"present on HF: {len(files) - len(missing) - len(unreachable)}/{len(files)}")
    for rel in missing:
        print(f"  MISSING on HF: {rel}")
    for rel in unreachable:
        print(f"  UNREACHABLE: {rel}")
    if missing or unreachable:
        print("PARITY FAILED — do not retire the GitHub repo yet.")
        return 1
    print("PARITY OK — every mirrored file is on HF; safe to retire the GitHub repo.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
