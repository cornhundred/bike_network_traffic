"""CLI: build a *backlog* of monthly parquet sidecars for one city.

Wraps ``scripts/export_month_parquet.py`` in a loop so you can compute several
(or all) published months in one go, idempotently — months whose sidecars
already exist are skipped, so the script is safe to re-run / resume.

This is the local-testing tool for the backlog *and* the building block the
GitHub Actions automation reuses: the workflow calls ``export_month_parquet.py``
for a single newly-published month, and can call this script to backfill.

Selection (pick one):
  --last N        the N most recent published months (e.g. --last 6)
  --from YYYY-MM  every published month from YYYY-MM onward (inclusive)
  --to YYYY-MM    ...with an optional upper bound (inclusive)
  --all           every published month
  --year Y --month M   a single explicit month (no bucket listing needed)

Examples::

    # Backfill the 6 most recent Boston months for a local test:
    .venv/bin/python scripts/build_backlog.py boston --last 6

    # Everything DC published since 2025-01, streaming demo pages at :8765:
    .venv/bin/python scripts/build_backlog.py dc --from 2025-01 \
        --parquet-url-base http://localhost:8765/data --map-only-page

    # One month explicitly (matches export_month_parquet.py):
    .venv/bin/python scripts/build_backlog.py chicago --year 2026 --month 3

Requires the ``routes`` + ``export`` extras and (unless the city's OSM graph is
cached) network access for trip-data downloads + route estimation.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
EXPORT_SCRIPT = REPO_ROOT / "scripts" / "export_month_parquet.py"
# The processed dataset lives in the HF dataset mirror (backlog home; the
# GitHub data repo remains a mirror). Committed pages stream it through
# HF's resolve endpoint (302 -> signed CDN URL, CORS `*` + range requests).
DEFAULT_DATA_BASE = (
    "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
)


def _clean_month_cache(city: str, year: int, month: int) -> None:
    """Drop the month's downloaded trip archives (the sidecars are the
    artifact). Mirrors scripts/backfill_recent.sh: removes
    ``<cache>/<city>/<YYYY><MM>-*`` (zip + ``_extracted`` dir); the OSM graph
    (``graph_bike.pkl``, ``*.osm.pbf``) and ``infra/`` caches are untouched.
    """
    import glob
    import os
    import shutil

    cache_home = os.environ.get(
        "BIKE_NETWORK_TRAFFIC_CACHE",
        str(Path.home() / ".cache" / "bike_network_traffic"),
    )
    city_dir = Path(cache_home) / city
    removed = 0
    for p in sorted(glob.glob(str(city_dir / f"{year}{month:02d}-*"))):
        path = Path(p)
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=True)
        else:
            path.unlink(missing_ok=True)
        removed += 1
    if removed:
        print(f"  [clean-raw] removed {removed} raw trip cache entr(ies) for {city} {year}-{month:02d}")


def _published_months(city: str) -> list[tuple[int, int]]:
    """Published (year, month) tuples for ``city`` (queries the public bucket)."""
    from bike_network_traffic import list_available_months

    return list_available_months(city)


def _select_months(
    city: str,
    *,
    last: int | None,
    from_ym: str | None,
    to_ym: str | None,
    all_months: bool,
    year: int | None,
    month: int | None,
) -> list[tuple[int, int]]:
    """Resolve the selection flags into a sorted list of (year, month)."""
    if year is not None and month is not None:
        return [(year, month)]

    published = _published_months(city)
    if not published:
        raise SystemExit(f"error: no published months found for {city!r}")

    def _parse(ym: str) -> tuple[int, int]:
        y, _, m = ym.partition("-")
        return (int(y), int(m))

    sel = published
    if from_ym:
        lo = _parse(from_ym)
        sel = [ym for ym in sel if ym >= lo]
    if to_ym:
        hi = _parse(to_ym)
        sel = [ym for ym in sel if ym <= hi]
    if last is not None:
        sel = sel[-last:]
    if all_months and from_ym is None and to_ym is None and last is None:
        sel = published
    if not sel:
        raise SystemExit("error: selection matched no published months")
    return sorted(sel)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("city", help="one of: nyc, boston, dc, chicago, baywheels, portland, columbus (or aliases)")
    ap.add_argument("--last", type=int, default=None, metavar="N",
                    help="the N most recent published months")
    ap.add_argument("--from", dest="from_ym", default=None, metavar="YYYY-MM",
                    help="every published month from YYYY-MM onward (inclusive)")
    ap.add_argument("--to", dest="to_ym", default=None, metavar="YYYY-MM",
                    help="upper bound for --from (inclusive)")
    ap.add_argument("--all", action="store_true", help="every published month")
    ap.add_argument("--year", type=int, default=None)
    ap.add_argument("--month", type=int, default=None,
                    help="with --year, export exactly that month")
    ap.add_argument("--data-root", type=Path, default=REPO_ROOT / "data",
                    help="where data/<city>/<YYYY-MM>/ dirs are written (default: repo data/)")
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy", "gzip"])
    ap.add_argument("--parquet-url-base", default=None, metavar="URL",
                    help=("if set, write demo pages streaming <base>/<city>/<YYYY-MM> "
                          "(e.g. http://localhost:8765/data)"))
    ap.add_argument("--pages-relative", action="store_true",
                    help=("write demo pages with parquet_url '.' (relative to the page "
                          "itself) — the committed-pages mode for data/<city>/<YYYY-MM>/ "
                          "dirs served by GitHub Pages; implies --map-only-page. With "
                          "--data-base set (the default), committed pages instead stream "
                          "the dataset from the data repo's raw endpoint."))
    ap.add_argument("--data-base", default=DEFAULT_DATA_BASE, metavar="URL",
                    help=("absolute base URL of the processed-dataset repo the committed "
                          "pages stream from (default: the bike_network_traffic_data raw "
                          "endpoint; pass '' for legacy page-relative sidecars)"))
    ap.add_argument("--map-only-page", action="store_true",
                    help="with --parquet-url-base, also write demo_map_only.html")
    ap.add_argument("--force-rerun", action="store_true",
                    help="recompute months whose sidecars already exist")
    ap.add_argument("--missing-only", action="store_true",
                    help=("restrict to published months whose sidecars are NOT yet "
                          "in --data-root (the mode the scheduled GitHub Action uses "
                          "to pick up newly-published months)"))
    ap.add_argument("--dry-run", action="store_true",
                    help="print the months + commands without running them")
    ap.add_argument("--clean-raw", action="store_true",
                    help=("delete each month's downloaded trip archives (zip + extracted) "
                          "under ~/.cache/bike_network_traffic/<city>/ right after its "
                          "sidecars are written — bounds disk usage on long backlog runs "
                          "(same cleanup scripts/backfill_recent.sh does per month); the "
                          "OSM graph + infra caches are untouched"))
    args = ap.parse_args(argv)

    months = _select_months(
        args.city,
        last=args.last,
        from_ym=args.from_ym,
        to_ym=args.to_ym,
        all_months=args.all,
        year=args.year,
        month=args.month,
    )

    if args.missing_only:
        def _exported(y: int, m: int) -> bool:
            d = args.data_root / args.city / f"{y}-{m:02d}"
            return (d / "manifest.json").exists() and (d / "routes.parquet").exists()

        before = len(months)
        months = [ym for ym in months if not _exported(*ym)]
        print(f"--missing-only: {before - len(months)} already exported, "
              f"{len(months)} to build")
        if not months:
            print("nothing to do — all selected months already exported.")
            return 0

    print(f"backlog for {args.city}: {len(months)} month(s)")
    for y, m in months:
        print(f"  {y}-{m:02d}")

    python = sys.executable
    failures: list[str] = []
    for i, (year, month) in enumerate(months, 1):
        out_dir = args.data_root / args.city / f"{year}-{month:02d}"
        cmd = [
            python, str(EXPORT_SCRIPT), args.city, str(year), str(month),
            "--out", str(out_dir),
            "--compression", args.compression,
        ]
        if args.pages_relative:
            if args.data_base:
                # Committed-pages mode: the dataset lives in the data repo —
                # the exporter derives parquet_url = <data-base>/<city>/<YYYY-MM>/
                # and the infra base from --data-base.
                cmd += ["--data-base", args.data_base, "--map-only-page"]
            else:
                # Legacy: parquet_url "." resolves next to the page itself.
                cmd += ["--parquet-url", ".", "--map-only-page"]
        elif args.parquet_url_base:
            base = args.parquet_url_base.rstrip("/")
            cmd += ["--parquet-url", f"{base}/{args.city}/{year}-{month:02d}"]
            if args.map_only_page:
                cmd += ["--map-only-page"]
        if args.force_rerun:
            cmd += ["--force-rerun"]

        if args.dry_run:
            print(f"\n[dry-run {i}/{len(months)}] {' '.join(cmd)}")
            continue

        print(f"\n===== [{i}/{len(months)}] {args.city} {year}-{month:02d} =====")
        t0 = time.time()
        rc = subprocess.run(cmd).returncode
        status = "ok" if rc == 0 else f"FAILED (rc={rc})"
        print(f"===== {args.city} {year}-{month:02d}: {status} "
              f"({time.time() - t0:.0f}s) =====")
        if rc == 0 and args.clean_raw:
            _clean_month_cache(args.city, year, month)
        if rc != 0:
            failures.append(f"{year}-{month:02d}")

    if args.dry_run:
        return 0
    if failures:
        print(f"\nbacklog finished with {len(failures)} failure(s): {', '.join(failures)}")
        return 1
    print("\nbacklog complete — all months exported.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())