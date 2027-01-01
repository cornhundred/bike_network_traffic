#!/usr/bin/env bash
# Backfill month sidecars (data/<city>/<YYYY-MM>/) newest-first with a disk
# guard and per-month trip-cache cleanup — for machines where the full
# backlog cannot sit in ~/.cache/bike_network_traffic at once.
#
#   scripts/backfill_recent.sh                 # all cities, 2025-01 -> latest published
#   CITIES="nyc" FROM=2026-01 scripts/backfill_recent.sh
#   MIN_FREE_GB=8 scripts/backfill_recent.sh   # abort below this many GB free
#
# Per month: export sidecars + demo pages (committed-pages mode — the pages
# stream the dataset from the data repo's raw endpoint unless DATA_BASE=''),
# recompute the GAPS candidates, refresh data/<city>/months.json, then
# delete that month's trip-data cache (zip + extracted) to bound disk usage.
# Months whose sidecars already exist are skipped. Failures are logged and
# the loop continues (re-run to retry). Idempotent / resumable.
set -u
cd "$(dirname "$0")/.."
PY=.venv/bin/python
MIN_FREE_GB=${MIN_FREE_GB:-6}
FROM=${FROM:-2025-01}
CITIES=${CITIES:-"boston nyc dc chicago"}
# Committed pages stream the processed dataset from the HF dataset mirror
# (302 -> signed CDN URL, CORS `*` + range requests). Set DATA_BASE='' for
# legacy page-relative sidecars.
DATA_BASE=${DATA_BASE-"https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"}

free_gb() { df -g . | awk 'NR==2 {print $4}'; }

for city in $CITIES; do
  months=$($PY -c "
from bike_network_traffic import list_available_months
frm = tuple(int(p) for p in '${FROM}'.split('-'))
for y, m in sorted(list_available_months('${city}'), reverse=True):
    if (y, m) >= frm:
        print(f'{y:04d}-{m:02d}')
")
  for ymdir in $months; do
    dir="data/${city}/${ymdir}"
    if [ -f "${dir}/manifest.json" ] && [ -f "${dir}/routes.parquet" ]; then
      echo "[skip] ${dir} already exported"
      continue
    fi
    free=$(free_gb)
    if [ "$free" -lt "$MIN_FREE_GB" ]; then
      echo "[stop] only ${free}GB free (< ${MIN_FREE_GB}GB) — aborting; re-run later"
      exit 3
    fi
    y=${ymdir:0:4}
    m=${ymdir:5:2}
    echo "[build] ${city} ${ymdir} (${free}GB free)"
    page_args=(--map-only-page)
    if [ -n "$DATA_BASE" ]; then
      page_args+=(--data-base "$DATA_BASE")
    else
      page_args+=(--parquet-url .)
    fi
    if $PY scripts/export_month_parquet.py "$city" "$y" "$m" \
        --out "$dir" "${page_args[@]}" \
      && $PY scripts/export_missing_candidates.py "$city" "$y" "$m"; then
      echo "[ok] ${city} ${ymdir}"
    else
      echo "[fail] ${city} ${ymdir} — continuing"
    fi
    # Bound disk: drop this month's downloaded trip data (sidecars are the
    # artifact; the OSM graph cache is untouched).
    rm -rf "$HOME/.cache/bike_network_traffic/${city}/$(printf '%s%s' "$y" "$m")-"* 2>/dev/null
    $PY scripts/write_month_registry.py "$city" > /dev/null
  done
done
$PY scripts/write_month_registry.py
echo "[done] backfill pass complete"