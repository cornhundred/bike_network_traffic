#!/bin/bash
# One-off: export parquet sidecars + demo pages for the remaining cities.
# Chicago uses a single month (2026-03) like the others — the gallery
# notebook's month=None YTD config is what produced the empty page before.
cd /Users/nicolasfernandez/Documents/bike_network_traffic || exit 1
for city in dc chicago nyc; do
  echo "===== $city export starting $(date) ====="
  .venv/bin/python scripts/export_month_parquet.py "$city" 2026 3 \
    --out "data/$city/2026-03" \
    --parquet-url "http://localhost:8765/data/$city/2026-03" \
    --map-only-page
  echo "===== $city export exit=$? $(date) ====="
done
echo ALL_DONE