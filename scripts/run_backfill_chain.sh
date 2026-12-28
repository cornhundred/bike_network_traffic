#!/bin/sh
# Launcher for the background backfill chain (kept as a file so the shell
# integration can't kill the job when the launching command returns).
cd "$(dirname "$0")/.." || exit 1
{
  bash scripts/backfill_recent.sh
  echo "=== backfill pass done, re-running 2026-03 on new graph ==="
  for c in nyc dc chicago; do
    .venv/bin/python scripts/export_month_parquet.py "$c" 2026 3 \
      --out "data/$c/2026-03" --force-rerun --parquet-url . --map-only-page \
      && .venv/bin/python scripts/export_missing_candidates.py "$c" 2026 3
  done
  .venv/bin/python scripts/write_month_registry.py
  echo "=== chain complete ==="
} >> /tmp/backfill_chain.log 2>&1