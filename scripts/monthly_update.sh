#!/bin/sh
# Monthly update for all cities: fetch new months, close backlog gaps,
# refresh registries, publish to HF, and redeploy the app.
#
#   npm run update                       # all nine cities, full run
#   npm run update -- --dry-run          # preview: which months are missing on HF?
#   npm run update -- baywheels portland # subset of cities
#   npm run update -- --no-push          # skip the redeploy (git push) step
#   npm run update -- --no-infra         # skip the monthly bike-infra snapshot
#   nohup npm run update > /tmp/monthly_update.log 2>&1 &   # long runs
#
# Steps:
#   1. Monthly bike-infrastructure snapshot per city (Overpass, forward-log;
#      raw XML is cached ~7 days, so re-runs are cheap). New months' GAPS
#      candidates/coverage are computed against it by step 2.
#   2. scripts/backlog_to_hf.sh — exports every published month missing on
#      HF (manifest+config check), year aggregates, GAPS candidates,
#      station-gap proposals, and infra coverage; publishes each month/year
#      and refreshes + publishes the registries; reclaims local sidecars.
#   3. Registries rebuilt from HF manifests (rides.json, then months.json).
#   4. scripts/sync_data_repo.py --hf — uploads infra snapshots + registries
#      (diff-based; backlog_to_hf.sh never publishes infra).
#   5. Redeploy: if HEAD is ahead of origin/main and the tree is clean, run
#      the test suite and `git push` — pages.yml deploys on push. Data-only
#      runs need no push: index.html/growth.html fetch the HF registries
#      live. Dirty trees are never auto-committed.
#
# Idempotent and resumable: months already on HF are skipped, so a
# re-run picks up where a failed run stopped. Requires the repo venv
# (.venv/bin/python with the routes+export extras) and an authenticated
# hf CLI (`hf auth login`). MIN_FREE_GB is passed through to the backlog
# step (default 8).
set -u
cd "$(dirname "$0")/.." || exit 1
PY=.venv/bin/python
ALL_CITIES="boston nyc montreal philadelphia dc pittsburgh columbus chicago austin portland baywheels losangeles"
DRY_RUN=0
PUSH=1
INFRA=1
CITIES=""

log() { echo "[monthly-update $(date -u '+%F %T')] $*"; }

usage() {
  sed -n '2,26p' "$0" | sed 's/^# \{0,1\}//'
  exit 0
}

while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=1 ;;
    --no-push) PUSH=0 ;;
    --no-infra) INFRA=0 ;;
    -h | --help) usage ;;
    --*) log "unknown option: $1"; exit 2 ;;
    *) CITIES="$CITIES $1" ;;
  esac
  shift
done
[ -n "$CITIES" ] || CITIES=$ALL_CITIES
CITIES=$(echo "$CITIES" | tr -s ' ')

if [ ! -x "$PY" ]; then
  log "ERROR: $PY not found — run 'uv sync --extra routes --extra export' first"
  exit 1
fi

if [ "$DRY_RUN" -eq 1 ]; then
  log "dry run: reporting published months missing on HF (no exports, no uploads)"
  exec $PY scripts/report_missing_months.py $CITIES
fi

if ! command -v hf >/dev/null 2>&1; then
  log "ERROR: hf CLI not found — install: curl -LsSf https://hf.co/cli/install.sh | bash"
  exit 1
fi
if ! hf auth whoami >/dev/null 2>&1; then
  log "ERROR: hf CLI is not authenticated — run 'hf auth login' first"
  exit 1
fi

STATUS=0

# ---- 1. Monthly bike-infrastructure snapshots (forward-log) ----
if [ "$INFRA" -eq 1 ]; then
  SNAPSHOT_MONTH=$(date -u +%Y-%m)
  for city in $CITIES; do
    if $PY scripts/export_bike_infra.py "$city" --month "$SNAPSHOT_MONTH" >/dev/null 2>&1; then
      log "infra: $city $SNAPSHOT_MONTH snapshot written"
    else
      log "infra: $city $SNAPSHOT_MONTH FAILED — continuing (months ship without a fresh snapshot)"
    fi
  done
else
  log "infra: skipped (--no-infra)"
fi

# ---- 2. Backlog: export missing months + years, publish, reclaim ----
log "backlog: processing $CITIES (MIN_FREE_GB=${MIN_FREE_GB:-8})"
sh scripts/backlog_to_hf.sh $CITIES
log "backlog pass done (months already on HF were skipped)"

# ---- 3. Registries from HF manifests (rides first: months unions it) ----
$PY scripts/write_rides_registry.py $CITIES >/dev/null 2>&1 \
  || log "WARNING: write_rides_registry failed — continuing with existing rides.json"
$PY scripts/write_month_registry.py $CITIES >/dev/null 2>&1 \
  || log "WARNING: write_month_registry failed — continuing with existing months.json"

# ---- 4. Upload infra snapshots + registries to HF ----
if $PY scripts/sync_data_repo.py --hf --cities $CITIES; then
  log "HF sync complete"
else
  log "ERROR: sync_data_repo.py --hf failed — HF may be missing infra/registries"
  STATUS=1
fi



# ---- 5. Redeploy: push local commits so pages.yml deploys ----
if [ "$PUSH" -eq 0 ]; then
  log "push: skipped (--no-push)"
elif ! command -v git >/dev/null 2>&1 || ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  log "push: not a git checkout — skipping (HF data is already live)"
else
  if git fetch origin main --quiet 2>/dev/null; then
    AHEAD=$(git rev-list --count origin/main..HEAD 2>/dev/null || echo 0)
    if [ -n "$(git status --porcelain)" ]; then
      log "push: working tree has uncommitted changes — commit them yourself, then 'git push'"
    elif [ "$AHEAD" -gt 0 ]; then
      log "push: $AHEAD commit(s) ahead of origin/main — running tests before push"
      if $PY -m pytest tests/ -q >/dev/null 2>&1; then
        if git push origin main; then
          log "pushed — GitHub Pages deploy triggered"
        else
          log "ERROR: git push failed"
          STATUS=1
        fi
      else
        log "ERROR: tests failed — not pushing; fix and push manually"
        STATUS=1
      fi
    else
      log "push: HEAD is up to date — no Pages deploy needed (data lives on HF, fetched live)"
    fi
  else
    log "WARNING: git fetch origin main failed — skipping push (HF data is already live)"
    STATUS=1
  fi
fi

if [ "$STATUS" -eq 0 ]; then
  log "MONTHLY UPDATE COMPLETE: $CITIES"
else
  log "MONTHLY UPDATE FINISHED WITH WARNINGS/FAILURES — see lines above"
fi
exit "$STATUS"
