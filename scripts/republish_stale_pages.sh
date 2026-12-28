#!/bin/sh
# Waits for the backfill chain (scripts/run_backfill_chain.sh) to finish, then
# regenerates demo pages whose embedded widget bundle predates the gap-severity
# change (marker: "110 + 145" from makeCandidateLayer), refreshes the month
# registries, and commits + pushes the result. Stale-page detection keeps this
# cheap: only months generated before the bundle rebuild are re-exported
# (sidecars exist -> the skip path just rewrites the pages).
#
#   nohup bash scripts/republish_stale_pages.sh > /tmp/page_sweep.log 2>&1 &
cd "$(dirname "$0")/.." || exit 1
MARKER='110 + 145'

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
  .venv/bin/python scripts/export_month_parquet.py "$city" "$y" "$m" \
    --out "$dir" --parquet-url . --map-only-page || echo "[sweep] FAILED $city $ym"
done
echo "[sweep] stale pages regenerated: $stale"

.venv/bin/python scripts/write_month_registry.py

git add data/
if git diff --cached --quiet; then
  echo "[sweep] nothing to commit"
else
  git commit -q -m "republish demo pages with gap-severity bundle"
  git push origin main 2>&1 | tail -1
  echo "[sweep] committed + pushed"
fi
echo "[sweep] done"