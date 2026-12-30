#!/bin/sh
# Process the full trip-data backlog for the given cities, oldest month
# first, with HF as the storage home and a flat local disk footprint:
#
#   per month:  export sidecars + demo pages (streaming from HF) ->
#               GAPS candidates -> upload the sidecars to the HF dataset ->
#               delete the month's raw trip cache.
#   per year:   once the year's months are all on HF, aggregate the year
#               (yearly.py, from the local month sidecars), upload the year
#               sidecars, refresh + publish the registries, commit the
#               year's demo pages to the app repo and push, then delete the
#               year's local month sidecars (pages stay; sidecars live on HF).
#
# Resumable and idempotent: a month whose sidecars are already on HF is
# skipped entirely (one curl), so re-running picks up where it stopped.
# Months that fail are logged and skipped; the run continues.
#
# Disk: peak usage is ~one year of sidecars + one month of raw trip data
# (NYC months peak at ~4 GB raw). MIN_FREE_GB (default 8) guards each
# month; below it the month is skipped with a log line rather than filling
# the disk. Raw trip archives are disposable (regenerate from the public
# bucket + cached OSM graph); the sidecars on HF are the artifact.
#
#   nohup sh scripts/backlog_to_hf.sh boston dc chicago nyc > /tmp/backlog.log 2>&1 &
#
# Requires: hf CLI authenticated (hf auth login), the routes+export extras,
# and (first run per city) the cached OSM graph. HF is the only storage home
# — the GitHub bike_network_traffic_data mirror was retired after parity
# verification (scripts/check_hf_parity.py).
set -u
cd "$(dirname "$0")/.." || exit 1
PY=.venv/bin/python
HF_REPO=cornhundred/bike_network_traffic_data
HF_BASE="https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main"
MIN_FREE_GB=${MIN_FREE_GB:-8}
CITIES=${*:-"boston dc chicago nyc"}

log() { echo "[backlog $(date -u '+%F %T')] $*"; }

free_gb() { df -g . | awk 'NR==2 {print $4}'; }

# Is the month's sidecar set already on HF? manifest.json alone is NOT
# enough: months exported before the standalone viewer (config.json +
# cgm/ Zarr stores) have a manifest but no config.json, so the viewer
# reports "No config.json" for them. Require both, or a re-run heals
# those months instead of skipping them as "already on HF".
on_hf() {
  for f in manifest.json config.json; do
    code=$(curl -s --max-time 20 -o /dev/null -w '%{http_code}' -L "$HF_BASE/$1/$f" 2>/dev/null)
    [ "$code" = "200" ] || return 1
  done
  return 0
}

publish() {
  # $1 = path under data/ (a month/year dir like "boston/2015-01" or
  # "boston/years/2015", or a file like "boston/months.json"). Stages it in
  # HF layout (<city>/... at the root) and uploads to the HF dataset.
  # Idempotent: hf upload is diff-based and skips unchanged files.
  rel="$1"
  src="data/$rel"
  if [ ! -e "$src" ]; then
    log "publish: missing $src — skipped"
    return 0
  fi
  stage=$(mktemp -d)
  if [ -d "$src" ]; then
    mkdir -p "$stage/$rel"
    # Top-level sidecars + h5ad archives, plus the cgm/ Zarr stores
    # (directories of many small files — a flat *.parquet/*.json copy
    # silently dropped config.json's siblings: cgm/ and *.h5ad).
    cp -f "$src"/*.parquet "$src"/*.json "$src"/*.h5ad "$stage/$rel"/ 2>/dev/null || true
    if [ -d "$src/cgm" ]; then cp -rf "$src/cgm" "$stage/$rel"/; fi
    inc="$rel/*"
    inc_cgm="$rel/cgm/**"
  else
    mkdir -p "$stage/$(dirname "$rel")"
    cp -f "$src" "$stage/$rel" 2>/dev/null || true
    inc="$rel"
    inc_cgm="$rel"
  fi
  if (cd "$stage" && hf upload "$HF_REPO" . --type dataset --include "$inc" --include "$inc_cgm" -q) >/dev/null 2>&1; then
    log "published: $rel"
  else
    log "hf upload FAILED: $rel (retried on a later run)"
  fi
  rm -rf "$stage"
}

rm_raw_month() {
  # Drop the month's downloaded trip archives (zip + extracted); the OSM
  # graph + infra caches are untouched.
  find "$HOME/.cache/bike_network_traffic/$1" -maxdepth 1 -name "$2-*" \
    -exec rm -rf {} + 2>/dev/null || true
}

for city in $CITIES; do
  log "=== $city ==="
  months=$($PY -c "
from bike_network_traffic import list_available_months
for y, m in list_available_months('$city'):
    print(f'{y:04d}-{m:02d}')
" 2>/dev/null)
  if [ -z "$months" ]; then
    log "no published months for $city — skipping"
    continue
  fi

  years=$(echo "$months" | cut -d- -f1 | sort -un)
  for year in $years; do
    log "--- $city $year ---"
    for ym in $(echo "$months" | grep "^$year-"); do
      m=${ym#*-}
      dir="data/$city/$ym"

      if on_hf "$city/$ym"; then
        log "$ym: already on HF — skip"
        continue
      fi

      free=$(free_gb)
      if [ "$free" -lt "$MIN_FREE_GB" ]; then
        log "$ym: SKIPPED — only ${free}GB free (< ${MIN_FREE_GB}GB guard)"
        continue
      fi

      log "$ym: exporting (${free}GB free)"
      if ! $PY scripts/export_month_parquet.py "$city" "$year" "$m" \
          --out "$dir" --data-base "$HF_BASE" --map-only-page; then
        log "$ym: EXPORT FAILED — continuing"
        rm_raw_month "$city" "${year}${m}"
        continue
      fi
      # GAPS candidates (needs the city's infra snapshot; months exported
      # before a snapshot existed simply ship without the candidates entry —
      # the manifest-driven JS tolerates that).
      if [ -f "data/$city/infra/index.json" ]; then
        $PY scripts/export_missing_candidates.py "$city" "$year" "$m" \
          > /dev/null 2>&1 || log "$ym: candidates failed (non-fatal)"
        $PY scripts/export_infra_coverage.py "$city" "$year" "$m" \
          > /dev/null 2>&1 || log "$ym: infra coverage failed (non-fatal)"
      fi
      rm_raw_month "$city" "${year}${m}"
      publish "$city/$ym"
    done

    # ---- year step: aggregate, publish, then reclaim the month sidecars ----
    ydir="data/$city/years/$year"
    free=$(free_gb)
    # Existing year sidecars may be partial (a month failed on an earlier
    # run), and the local month sidecars for published months were reclaimed
    # then — re-aggregate the whole year from raw trips (annual zip for
    # pre-2024 NYC) whenever the manifest's month list doesn't cover every
    # published month of the year.
    need_reagg=0
    if [ -f "$ydir/manifest.json" ]; then
      expected=$(echo "$months" | grep "^$year-" | cut -d- -f2 | paste -sd, -)
      if ! $PY -c 'import json, sys; man = json.load(open(sys.argv[1])); exp = {int(x) for x in sys.argv[2].split(",") if x}; sys.exit(0 if set(man.get("months", [])) == exp else 1)' "$ydir/manifest.json" "$expected"; then
        need_reagg=1
      fi
    fi
    if [ "$need_reagg" -eq 1 ]; then
      if [ "$free" -ge "$MIN_FREE_GB" ]; then
        log "$year: year sidecars partial — re-aggregating year from trips"
        $PY scripts/export_year_parquet.py "$city" "$year" --from-trips \
          --force-rerun --data-base "$HF_BASE" --map-only-page \
          || log "$year: YEAR RE-AGGREGATION FAILED"
      else
        log "$year: re-aggregation SKIPPED — low disk"
      fi
    elif [ ! -f "$ydir/manifest.json" ]; then
      if [ "$free" -ge "$MIN_FREE_GB" ]; then
        log "$year: aggregating year sidecars"
        $PY scripts/export_year_parquet.py "$city" "$year" \
          --data-base "$HF_BASE" --map-only-page || log "$year: YEAR AGGREGATION FAILED"
      else
        log "$year: aggregation SKIPPED — low disk"
      fi
    else
      log "$year: year sidecars exist — refreshing pages"
      $PY scripts/export_year_parquet.py "$city" "$year" \
        --data-base "$HF_BASE" --map-only-page || true
    fi
    if [ -f "$ydir/manifest.json" ]; then
      publish "$city/years/$year"
    fi

    # The year's annual trip archive (pre-2024 NYC) is no longer needed once
    # every month has been exported; the monthly sidecars are the artifact.
    find "$HOME/.cache/bike_network_traffic/$city" -maxdepth 1 \
      -name "${year}-citibike-tripdata.zip" -o \
      -name "${year}-citibike-tripdata_extracted" \
      -exec rm -rf {} + 2>/dev/null || true

    $PY scripts/write_month_registry.py "$city" > /dev/null 2>&1 || true
    publish "$city/months.json"
    # rides.json (timeline bar lengths + growth charts): --hf-base pulls
    # counts from the just-published HF manifests, so reclaimed local
    # sidecars do not leave pre-2024 months out of the registry.
    $PY scripts/write_rides_registry.py "$city" > /dev/null 2>&1 || true
    if [ -f "data/$city/rides.json" ]; then publish "$city/rides.json"; fi
    if [ -f "data/$city/years.json" ]; then publish "$city/years.json"; fi
    if [ -f "data/$city/infra_coverage.json" ]; then publish "$city/infra_coverage.json"; fi

    # Reclaim: delete this year's local month sidecars (pages stay; the
    # sidecars live on HF). Only for months
    # actually published.
    for ym in $(echo "$months" | grep "^$year-"); do
      dir="data/$city/$ym"
      if on_hf "$city/$ym"; then
        rm -f "$dir"/*.parquet "$dir"/*.h5ad "$dir/manifest.json" "$dir/index.json" "$dir/config.json" 2>/dev/null || true
        rm -rf "$dir/cgm" 2>/dev/null || true
      fi
    done

    git add "data/$city" 2>/dev/null || true
    if ! git diff --cached --quiet; then
      git commit -q -m "data($city): backlog $year pages + year sidecars" || true
      if git push -q origin main 2>/dev/null; then
        log "$city $year: pages committed + pushed"
      else
        log "$city $year: COMMITTED but PUSH FAILED (retry: git push)"
      fi
    else
      log "$city $year: nothing to commit"
    fi
  done
  log "=== $city done ==="
done
log "BACKLOG RUN COMPLETE"