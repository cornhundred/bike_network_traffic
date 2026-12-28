#!/bin/sh
# Waits for the backfill chain (scripts/run_backfill_chain.sh) to finish, then
# regenerates demo pages whose embedded widget bundle/base predates the
# current stack (MARKER below: a bundle-internal identifier), refreshes the
# month registries, and commits + pushes the result. Stale-page detection
# keeps this cheap: only pages missing the marker are re-exported (sidecars
# exist -> the skip path just rewrites the pages).
#
#   nohup bash scripts/republish_stale_pages.sh > /tmp/page_sweep.log 2>&1 &
cd "$(dirname "$0")/.." || exit 1
# Pages are stale when they do NOT stream from the HF dataset mirror AND
# carry the current bundle. MARKER is a bundle-internal identifier (the
# stationClusterMapForNbhd helper — resolution-aware ride coloring) that only
# bundles built after the 16-stop-ladder / ride-coloring change contain;
# esbuild does not minify, so it survives in the page text.
MARKER='stationClusterMapForNbhd'
# Committed pages stream the processed dataset from the HF dataset mirror
# (the backlog home — no 2 GiB push limit); set DATA_BASE='' for legacy
# page-relative sidecars, or override to the GitHub raw endpoint.
DATA_BASE=${DATA_BASE-"https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"}

echo "[sweep] waiting for backfill chain to finish..."
while pgrep -f run_backfill_chain.sh > /dev/null 2>&1; do
  sleep 60
done
echo "[sweep] chain finished at $(date -u '+%F %T UTC')"

stale=0
for page in data/*/*/demo_map_only.html; do
  [ -f "$page" ] || continue
  if grep -q "$MARKER" "$page"; then
    continue
  fi
  stale=$((stale + 1))
  dir=$(dirname "$page")
  city=$(basename "$(dirname "$dir")")
  ym=$(basename "$dir")
  y=${ym:0:4}
  m=${ym:5:2}
  echo "[sweep] regenerating stale page: $city $ym"
  if [ -n "$DATA_BASE" ]; then
    .venv/bin/python scripts/export_month_parquet.py "$city" "$y" "$m" \
      --out "$dir" --data-base "$DATA_BASE" --map-only-page || echo "[sweep] FAILED $city $ym"
  else
    .venv/bin/python scripts/export_month_parquet.py "$city" "$y" "$m" \
      --out "$dir" --parquet-url . --map-only-page || echo "[sweep] FAILED $city $ym"
  fi
done
echo "[sweep] stale month pages regenerated: $stale"

# Year pages (data/<city>/years/<YYYY>/) — same marker, same skip-path
# trick: export_year_parquet rewrites the pages even when sidecars exist.
ystale=0
for ypage in data/*/years/*/demo_map_only.html; do
  [ -f "$ypage" ] || continue
  if grep -q "$MARKER" "$ypage"; then
    continue
  fi
  ystale=$((ystale + 1))
  ydir=$(dirname "$ypage")
  city=$(basename "$(dirname "$(dirname "$ydir")")")
  year=$(basename "$ydir")
  echo "[sweep] regenerating stale year page: $city $year"
  if [ -n "$DATA_BASE" ]; then
    .venv/bin/python scripts/export_year_parquet.py "$city" "$year" \
      --data-base "$DATA_BASE" --map-only-page || echo "[sweep] FAILED $city $year"
  else
    .venv/bin/python scripts/export_year_parquet.py "$city" "$year" \
      --map-only-page || echo "[sweep] FAILED $city $year"
  fi
done
echo "[sweep] stale year pages regenerated: $ystale"

.venv/bin/python scripts/write_month_registry.py

git add data/
if git diff --cached --quiet; then
  echo "[sweep] nothing to commit"
else
  git commit -q -m "republish demo pages: stream the dataset from the HF mirror"
  git push origin main 2>&1 | tail -1
  echo "[sweep] committed + pushed"
fi
echo "[sweep] done"