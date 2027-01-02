# AGENTS.md

Guidance for AI coding agents working in this repository. Keep this file
updated when architecture, commands, or conventions change.

## What this is

Bike-share network analysis + interactive visualization. A Python package
(`bike_network_traffic`) builds station transition matrices from Citi Bike /
Bluebikes / Divvy / Capital Bikeshare trip data, clusters them with Celldega
clustergrams, estimates street-level bike routes over the OSM bike network
(OSMnx + Dijkstra over observed OD flows), and renders everything in an
anywidget deck.gl map linked to the clustergram.

## Where state lives (read this first)

- **GitHub (`bike_network_traffic`, this repo) = app logic + deployment
  output only.** Code, `js/`, tests, and the static shell pages
  (`index.html`, `viewer.html`, `growth.html`, `engineering.html`) that
  GitHub Pages serves. The per-month `demo_*.html` pages were dropped
  (Dec 2026): the standalone `viewer.html` streams everything from HF
  (`config.json` + parquet sidecars + `cgm/` Zarr), so the 1,008 embedded
  demo pages (~9.1 GiB of the Pages artifact) are no longer needed or
  committed. The exporter still writes them for local dev
  (`--parquet-url`, gitignored); backlog runs use `--no-demo-pages`.
- **Hugging Face (`cornhundred/bike_network_traffic_data`) = all dataset
  state.** Parquet sidecars, manifests, registries (`months.json`,
  `years.json`, `rides.json`, `infra_coverage.json`), infra snapshots, and
  neighborhood refs. Nothing state-like is tracked in git — `data/**/*.parquet`,
  `data/**/manifest.json`, `data/**/index.json`, and the `data/*/*.json`
  registries are all in `.gitignore`. The former GitHub
  `bike_network_traffic_data` repo was retired after `scripts/check_hf_parity.py`
  confirmed all 2,830 mirrored files on HF (deletion of the empty repo was
  still pending GitHub API auth as of Dec 2026).
- **Raw trip data lives nowhere in this repo** — it is downloaded from the
  public S3 buckets into `~/.cache/bike_network_traffic/` on demand and is
  disposable; the parquet sidecars on HF are the artifact.
- Demo pages cannot live on HF: HF's resolve endpoint serves `.html` as
  `text/plain` (verified Dec 2026), so pages must stay on GitHub Pages.
  CI uploads to HF use `secrets.HF_TOKEN`; `DATA_REPO_TOKEN` is dead.

## Commands (always use the repo venv)

```bash
uv sync --extra routes          # install/refresh deps (routes extra = osmnx + networkx)
uv sync --extra export          # + pyarrow for parquet sidecar export
.venv/bin/python -m pytest tests/ -q        # full test suite (~1s, no network needed)
.venv/bin/ruff check src tests              # lint
.venv/bin/ruff format src tests             # format (line-length 100, per pyproject.toml)
cd js && npm run build                       # rebuild JS bundle -> src/bike_network_traffic/bundled/widget.js
```

Pre-compute a month's routes + ride timeline as parquet sidecars for
range-request streaming from the HF dataset resolve endpoint (CORS `*` +
`Accept-Ranges: bytes`, verified), instead of embedding 60-350 MB JSON
payloads in widget HTMLs:

```bash
.venv/bin/python scripts/export_month_parquet.py boston 2026 3 --out data/boston/2026-03
# -> routes.parquet (busiest OD first, 5k-row groups) + rides.parquet
#    (one row group per day) + manifest.json; ~8 MB for Boston vs ~57 MB JSON
# --parquet-url <base> also writes the standalone artifacts (config.json +
# cgm/*.zarr + *.h5ad) and, unless --no-demo-pages, embedded demo_widget.html
# / demo_map_only.html for local browsing. Backlog runs pass
# --data-base https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main
# --no-demo-pages (build_backlog.py defaults to this) — the committed
# gallery is index.html + viewer.html only. `--parquet-url .` is only for
# local dev against a localhost server. scripts/run_sidecar_exports.sh
# exports dc/chicago/nyc 2026-03 in one chain.
.venv/bin/python -m http.server 8000   # then open /scripts/stream_routes_example.html
```

Bike-infrastructure snapshot registry (the gray track-bookend layer):

```bash
# Current snapshot from a local OSM extract (offline; .pbf needs the osmium
# CLI on PATH), labelled with the extract's month:
.venv/bin/python scripts/export_bike_infra.py boston \
    --osm-file ~/.cache/bike_network_traffic/boston/boston_metro.osm.pbf \
    --month 2026-12
# ...or from the public Overpass API (default per-city bbox; raw XML cached
# ~7 days under ~/.cache/bike_network_traffic/infra/; --refresh forces):
.venv/bin/python scripts/export_bike_infra.py dc    # nyc / chicago / boston too
# -> data/<city>/infra/<YYYY-MM>.parquet (coords/kind/name per OSM way) +
#    index.json registry entry (dedupe by month; a 0-way result errors out
#    instead of clobbering a good month — --allow-empty to override).
# The widget always draws the registry's LATEST snapshot (the topbar month
# dropdown was removed — month selection lives on the homepage now) as
# track-style bookends: two parallel lines offset
# ~10 m either side of each way — PROTECTED ways in full-opacity bike-lane
# green (thickest), painted lanes/contraflow/sharrows/paths in lighter,
# thinner greens — framing the red traffic routes. CAPITAL
# PROTECTED/PAINTED/GAPS text buttons (Celldega clerk-button style) toggle
# the groups — PROTECTED + PAINTED on by default, GAPS (the orange proposal
# layer) off; the Lanes slider scales every alpha. The monthly
# Appending a snapshot per city each month is the forward-log — run
# `export_bike_infra.py` locally (monthly, no CI) and upload with
# `sync_data_repo.py --hf`. A true historical *backlog* needs history-aware
# OSM data (planet-with-history + osmium time-filter) or city open-data
# bike-lane GIS with construction dates; Overpass cannot time-travel.
# 2026-12 snapshots: boston 11.5k / nyc 12.8k / chicago 9.3k / dc 7.8k ways.
# Snapshots are state: upload them to HF (sync_data_repo --hf), never commit
# them — data/<city>/infra/ is gitignored.

# "Gaps in the bike-lane network" candidates (the widget's bright-orange
# GAPS layer — orange is the complement of the bike-lane green): selective
# high-traffic route runs with no protected/painted facility within ~25 m
# (top 5% by trips, >= 300 m routes, >= 70% uncovered, >= 200 m runs,
# 100 m dedupe, cap 500), computed from the month sidecar + infra snapshot:
.venv/bin/python scripts/export_missing_candidates.py boston 2026 3
# -> data/<city>/<YYYY-MM>/candidates.parquet + manifest.json patch (the
#    JS loader is manifest-driven — no entry, no fetch). Rerun when the
#    month's routes or the infra snapshot change. ~2 s for Boston-scale.
# Coverage now counts the `path` kind too (bike-designated walk-only
# infrastructure — West Side Bike Highway / Linear Park / GLX-trail class —
# is real riding infrastructure); sharrows still do not.
# GAPS draws as track-style bookends (offsetPath ±8 m) like PROTECTED/PAINTED.
# Proposed new-station locations (same GAPS toggle, orange outline rings):
# top-5%-demand 100 m cells >= 400 m from any station, greedy 500 m
# separation, cap 12 (station_gaps.py):
.venv/bin/python scripts/export_station_gaps.py boston 2026 3
# -> data/<city>/<YYYY-MM>/station_gaps.parquet + manifest.json patch.
# Criteria for both gap layers are documented in engineering.html §11b;
# neither implies infrastructure causes ridership.

# Backfill many months newest-first with a disk guard + per-month trip-cache
# cleanup (for machines where the backlog cannot sit in the cache at once):
bash scripts/backfill_recent.sh            # CITIES/FROM/MIN_FREE_GB env-tunable
# -> per month: sidecars + demo pages (parquet_url ".") + candidates +
#    data/<city>/months.json refresh; deletes that month's downloaded trip
#    data afterwards; aborts below MIN_FREE_GB (default 6) GB free.
# Raw trip archives are disposable — the parquet sidecars are the artifact
# (regenerate any month from the public bucket + cached OSM graph). Pass
# build_backlog.py --clean-raw for the same per-month deletion, and the
# ~/.cache/bike_network_traffic/<city>/YYYYMM-* entries can always be swept
# by hand (graphs .pbf/graph_bike.pkl + infra/ caches are the expensive
# ones — keep those).

# Process the ENTIRE published backlog (oldest month first) with HF as the
# storage home and a flat local disk footprint:
nohup sh scripts/backlog_to_hf.sh boston dc chicago nyc > /tmp/backlog.log 2>&1 &
# -> per month: export sidecars + demo pages -> GAPS candidates + infra
#    coverage -> upload them to the HF dataset -> delete the month's raw
#    trip cache.
# -> per year: aggregate the year sidecars (from the local month sidecars),
#    upload them, refresh + publish the registries, commit the year's demo
#    pages to the app repo + push, then DELETE the year's local month
#    sidecars (pages stay; sidecars live on HF).
# Resumable/idempotent: a month already on HF is skipped (one curl), so a
# re-run picks up where it stopped. MIN_FREE_GB (default 8) guards each
# month — below it the month is skipped + logged rather than filling the disk.
# Requires: hf CLI authenticated. Pre-2024 NYC months come from annual zips
# (2013-citibike-tripdata.zip etc.) via data.py's annual_patterns fallback;
# list_available_months probes annual zip central directories over HTTP
# Range requests (162 NYC months, 2013-06..2026-11). The annual archive is
# deleted after its year is done.

# Month registry for the homepage dropdown (data/<city>/months.json):
.venv/bin/python scripts/write_month_registry.py [city ...]
# Monotonic union (local sidecars/demo pages + previous registry +
# rides.json keys + HF months.json): a local-only scan collapsed the
# five new cities' registries to a few months after their sidecars were
# reclaimed to HF (Bay Wheels 2026-only, Portland three 2019 months);
# the union restores all 106/50/82/123/138 months. Re-ran + re-uploaded
# via sync_data_repo.py --hf on Jan 1, 2027 — all nine months.json now
# match their rides.json exactly.

# Per-month metric registry (data/<city>/rides.json: n_rides + station counts
# from each month's manifest — drives the homepage timeline bar lengths and
# the growth.html line charts; monotonic, so re-runs never drop months):
.venv/bin/python scripts/write_rides_registry.py [city ...]

# Year-aggregated sidecars + pages (aggregates the year's month sidecar OD
# volumes, re-routes over the same cached graph, writes
# data/<city>/years/<YYYY>/ + demo pages + years.json; partial years OK):
.venv/bin/python scripts/export_year_parquet.py boston 2025 [--no-demo-pages]
# Pre-sidecar years (Bluebikes back to 2011) aggregate from raw trip
# archives instead — heavy, one pass over every month of the year:
.venv/bin/python scripts/export_year_parquet.py boston 2018 --from-trips

# The processed dataset lives on Hugging Face
# (huggingface.co/datasets/cornhundred/bike_network_traffic_data; pages stream
# it through the resolve endpoint — CORS `*` + range requests, verified). The
# GitHub bike_network_traffic_data repo was retired after
# scripts/check_hf_parity.py confirmed all 2,830 mirrored files on HF (0
# missing). Stage app-repo data/ (parquet sidecars, manifests, registries,
# infra, neighborhood refs — NOT the HTML pages) and upload:
.venv/bin/python scripts/sync_data_repo.py --hf [--cities boston dc]
# Verify a local checkout against HF (0 missing = safe to retire it):
.venv/bin/python scripts/check_hf_parity.py
# Uploads are local-only (`hf auth login` once; no CI — see below).
# Trip-mile shares on bike infra / protected lanes per month:
.venv/bin/python scripts/export_infra_coverage.py nyc 2013 6
# -> data/<city>/<YYYY-MM>/infra_coverage.json + data/<city>/infra_coverage.json
#    registry (trip-weighted; vs the current infra snapshot — see
#    infra_coverage.py caveat). backlog_to_hf.sh computes it per month.
```

## Monthly update (local-only — no CI)

GitHub Actions was tried as a candidate for the monthly refresh and dropped
before ever running: the exports are compute-heavy (a month's routing +
year aggregation over a full OSM graph, annual-zip downloads up to 1.6 GB),
which is a poor fit for free-tier runners, and writing to HF from CI needs a
`secrets.HF_TOKEN` plus `hf auth login` plumbing that was never validated.
Everything runs locally on the maintainer's machine (cached OSM graphs,
`hf` CLI already authenticated) instead:

One command does the whole refresh (`scripts/monthly_update.sh`, wired as
`npm run update`): monthly infra snapshots → `backlog_to_hf.sh` (exports
every published month missing on HF, year aggregates, GAPS candidates,
station-gap proposals, infra coverage; publishes + refreshes registries;
reclaims local sidecars) → registries rebuilt from HF manifests →
`sync_data_repo.py --hf` (infra + registries) → if HEAD is ahead of
`origin/main` and the tree is clean, run the test suite and `git push`
(pages.yml deploys). Data-only runs need no push — the site fetches the
HF registries live. Idempotent/resumable; `--no-push` / `--no-infra`
skip those steps, positional args pick a city subset:

```bash
npm run update -- --dry-run            # preview: published months missing on HF
npm run update                         # all nine cities (long; background it)
nohup npm run update > /tmp/monthly_update.log 2>&1 &
npm run update -- columbus --no-push   # one city, data only
```

The pieces remain available individually: `sh scripts/backlog_to_hf.sh
nyc boston dc chicago` (engine, oldest-first, `MIN_FREE_GB`-guarded),
`scripts/export_bike_infra.py <city> --month <YYYY-MM>` +
`scripts/sync_data_repo.py --hf --cities <city>` for an infra-only
refresh, and `scripts/report_missing_months.py` for the dry-run report
behind `--dry-run`. Ad-hoc single month: `build_backlog.py <city>
--year Y --month M --pages-relative` (streams from the HF `--data-base`).

Backfill several months at once with `scripts/build_backlog.py`, which loops
`export_month_parquet.py` and skips months whose sidecars already exist
(idempotent / resumable):

```bash
.venv/bin/python scripts/build_backlog.py boston --last 6        # 6 most recent months
.venv/bin/python scripts/build_backlog.py dc --from 2025-01 --all  # everything since 2025-01
.venv/bin/python scripts/build_backlog.py nyc --missing-only --dry-run  # what's unpublished?
```

Rebuild the static gallery pages (executes `build_widget_htmls.ipynb`, which
runs one embedded notebook per city and exports via nbconvert; ~4 min total
when OSM graphs are cached):

```bash
.venv/bin/jupyter nbconvert --to notebook --execute build_widget_htmls.ipynb
```

View pages locally (required — `file://` breaks the widget/tile origins):

```bash
.venv/bin/python -m http.server 8000   # -> http://localhost:8000
```

Parquet-sidecar demo (streams routes/edges/hotspots over HTTP instead of
embedding JSON; same origin rules). `npm --prefix js run serve` = `python3 -m
http.server 8765 --directory ..` (repo root on :8765):

```bash
npm --prefix js run serve
.venv/bin/python scripts/export_month_parquet.py boston 2026 3 \
    --out data/boston/2026-03 --parquet-url http://localhost:8765/data/boston/2026-03
# sidecars already present -> skips re-export, just writes the standalone
# artifacts (+ demo pages unless --no-demo-pages)
# -> open http://localhost:8765/viewer.html?city=boston&month=2026-03&view=map
```

Headless widget harness (no browser needed): `node js/test_headless_widget.mjs`
builds the widget with a stubbed deck.gl + fake anywidget model, streams a real
sidecar dir over localhost, and prints whether the ride-dot player auto-starts,
seeds, and grows its pool — plus layer-identity checks (fresh rides `data` per
tick, station click hiding the red traffic layer). Run it after touching the
ride player or selection-highlight code.

Note: the demo page must be embedded with `drop_defaults=False`
(`save_minimal_html(..., drop_defaults=False)`): anywidget keeps the widget
JS in the synced `_esm` trait whose *default* is the JS text, so ipywidgets'
default `drop_defaults=True` silently ships a page with no widget JS. Tests
that embed widgets must also clear `ipywidgets.widgets.widget._instances`
between tests (celldega closes superseded Clustergrams, leaving stale
jsdlinks with `comm=None` that crash the embed's registry walk — see
`tests/test_demo_widget.py`).

## Repo map

```
src/bike_network_traffic/
  data.py       get_bike_data(city, year, month) -> BikeData (stations, trips,
                transition_prob); downloads/caches trip data under ~/.cache/bike_network_traffic/
  viz.py        make_station_clustergram, make_flow_widget, link_flow_to_clustergram,
                compute_transition_topk, filter_top_destinations
  routes.py     estimate_routes / build_city_graph / RouteData; OSM bike graph +
                batched Dijkstra over OD flows; to_widget_payload() wire format
  rides.py      build_rides_payload — compact real-ride timeline (t/dur/o/d arrays);
                exported as rides.parquet for offline analysis. The widget's
                animated ride-dot player was removed (dots obscured the street
                overlays when zoomed out); the front-end no longer consumes it
  parquet_export.py  export_month() — routes + rides as row-group-aligned
                parquet sidecars (routes.parquet busiest-first, rides.parquet one
                row group per day, manifest.json) for HTTP streaming
                instead of huge embedded JSON payloads; the widget streams
                routes/edges/hotspots (rides.parquet stays for offline use)
  infra.py        classify OSM ways into bike-infrastructure kinds (protected
                lane / lane / contraflow / shared-sharrow / path) from raw
                cycleway/separated/cycle_street tags — the routed graph loses
                those tags (OSMnx keeps a fixed attribute set), so the
                exporter works from a local OSM extract or Overpass instead.
                Output feeds the data/<city>/infra/ snapshot registry the
                widget streams as track-bookends (route_infra)
  missing.py      compute_missing_candidates — high-traffic route runs with no
                protected/painted facility within ~25 m (the widget's orange
                GAPS layer); pure numpy/pyarrow, sidecar-schema in/out
  infra_coverage.py  compute_infra_coverage — trip-weighted share of month
                trip-miles on any bike infra vs protected lanes (per-kind
                rasterized coverage, 25 m radius / 20 m samples); script
                export_infra_coverage.py writes per-month JSON + registry
  nbhd.py         alpha-shape neighborhood polygons + names + the
                 granular 260-cluster cut (compute_nbhd_resolutions: one
                 celldega clustering pass cut at DEFAULT_NBHD_COUNT=260,
                 constant alpha radius, refs-based names, per-cluster
                 members) — feeds the widget's NBHD layer (no slider)
  clustergram_store.py  clustered-Matrix h5ad persistence: `to_clustered_adata`
                + `write_h5ad` / `from_clustered_adata` (Celldega 0.30 has
                no direct Matrix h5ad writer; plain `to_adata` drops
                clustering state). `_write_demo_page` writes
                `clustergram_od.h5ad` (+ `clustergram_streets.h5ad`) next to
                each sidecar dir and records them in `manifest.json`
                (`clustergrams` + `files`); gitignored, HF via
                `sync_data_repo.py --hf` (`*.h5ad` in its dataset globs).
                The same matrices also export as AnnData Zarr stores
                (`cgm/od.zarr`, `cgm/streets.zarr` via `Matrix.write_zarr` /
                `save_clustergrams_zarr`) for the standalone viewer
  yearly.py       year-level aggregation of the month sidecars — sums the
                 monthly routes.parquet OD volumes into a year demand matrix
                 (partial years fine), re-routes over the same cached graph
                 (estimate_routes od_counts=...), exports year sidecars
                 (manifest month=0 + aggregation="year"), writes years.json
  widget.py     BikeFlowMapWidget (anywidget) + traitlets synced to JS
  bundled/      widget.js — GENERATED by `cd js && npm run build`. Never hand-edit.
js/
  bike_flow_map_widget.mjs   the widget's real source (deck.gl layers, route
                overlays, controls). Edit here, then rebuild the bundle.
  parquet_loader.mjs         sidecar fetch+decode (whole-file fast path <=24 MB,
                row-group range streaming above; routes/edges/hotspots/
                candidates; range reads cache:'no-store' + CDN-URL reuse
                after the 302 — Hugging Face-friendly)
scripts/
  export_month_parquet.py    CLI: city year month -> parquet sidecar dir
  export_year_parquet.py     CLI: city year -> year-aggregated sidecars +
                             demo pages (sidecar OD sums by default;
                             --from-trips for pre-sidecar years) + years.json
  sync_data_repo.py          stage app-repo data/ (dataset files only, no
                             HTML pages) in HF layout and upload with --hf;
                             the GitHub data repo is retired (check_hf_parity.py)
  export_bike_infra.py       OSM extract or Overpass -> data/<city>/infra/
                             <YYYY-MM>.parquet snapshot + index.json registry
  export_missing_candidates.py  month sidecar routes.parquet + infra snapshot
                             -> candidates.parquet + manifest patch (orange
                             GAPS lane layer); rerun when either input changes
  export_station_gaps.py        month sidecar routes.parquet + stations.parquet
                             -> station_gaps.parquet + manifest patch (orange
                             outline rings under the same GAPS toggle)
  export_infra_coverage.py     month sidecar + infra snapshot -> trip-mile
                             shares on any infra / protected lanes
                             (infra_coverage.json + per-city registry)
  backlog_to_hf.sh            oldest-first full-backlog runner: month sidecars
                             + GAPS + infra coverage -> HF, year aggregates,
                             demo pages committed to the app repo only
  check_hf_parity.py          verify every file in a data-repo checkout exists
                             on HF (throttled HEADs with 429 backoff) — the
                             gate for retiring the GitHub data repo
  build_backlog.py           loop export_month_parquet over N/all/missing months
                             (--pages-relative writes committed-pages demo pages;
                             --clean-raw deletes each month's raw trip cache
                             after its sidecars land, bounding disk on long runs)
  backfill_recent.sh         newest-first multi-month backfill with a free-disk
                             guard + per-month trip-cache cleanup (local boxes)
  write_month_registry.py    data/<city>/months.json for the homepage month dropdown
  write_rides_registry.py    data/<city>/rides.json — per-month n_rides + station
                             counts (homepage timeline bars + growth.html charts)
  stream_routes_example.html browser demo: reads routes.parquet over HTTP
                range requests with hyparquet (serve repo, open the page)
tests/          pytest, synthetic data only — tests must never hit the network
(monthly updates are local-only — see "Monthly update" above; the only
 GitHub Actions workflow is the deploy-only `.github/workflows/pages.yml`)
build_widget_htmls.ipynb   regenerates {NYC,Boston,DC,Chicago}_widget.html (local-only
                           widget HTMLs, gitignored; used by scripts/rebuild_city.py)
                           — the per-city demo notebooks (NYC/Boston/DC/Chicago.ipynb)
                           and build_htmls.ipynb were removed Dec 30, 2026: nothing
                           used them (build_widget_htmls generates its own
                           single-cell notebooks; build_htmls was stale pre-routes)
index.html    gallery landing page: CAPITAL text-button city switcher (selected
              = blue) + MAP/CLUSTERGRAM text buttons (map always visible) +
              a top-bar play button, iframing viewer.html once and posting
              load-month / toggle-playback messages (playback state polled
              back as playback-state); city cards link to viewer.html directly;
              served as-is by GitHub Pages (no per-month demo pages anymore)
growth.html   network-growth line charts (stations + rides/month per city;
              log/linear toggle, legend toggles, 5-min refetch) reading the
              same rides.json registries from the HF mirror
  index.html's header + "What is this?" also show the all-city aggregate
  ride total, computed live in `loadGrowth()` by summing every month in
  all four `rides.json` registries (no hardcoded number — new months
  update it automatically; placeholders stay if a fetch fails)
```

## Data flow (Python -> widget)

`get_bike_data` -> `transition_prob` (DataFrame, **rows = destinations,
cols = origins**, each column sums to 1.0) -> `make_station_clustergram` +
`make_flow_widget`. `estimate_routes` -> `RouteData.to_widget_payload()` ->
`routes_payload` traitlet (or the parquet sidecar stream) -> red
street-traffic polylines (opacity ∝ volume) + selection-driven OD route
highlights. Bike infrastructure comes from a *separate* time series, not the
month sidecars: `scripts/export_bike_infra.py` writes `data/<city>/infra/
<YYYY-MM>.parquet` snapshots + an `index.json` registry (the registry is
embedded in the demo pages via the `infra_index`/`infra_month`/`infra_base`
traitlets); the widget draws the registry's latest snapshot (the topbar month
dropdown was removed — month selection lives on the homepage) as track-style
bookends — two parallel lines offset either side of
each OSM way, protected ways in full-opacity thick bike-lane green and
painted kinds in lighter, thinner greens — framing the red network,
independent of the Routes toggle and of selections. The topbar's left column
combines each layer's visibility toggle and opacity into one row: the row
title IS the toggle (Celldega clerk-button style — borderless bold uppercase,
accent blue when on) and the slider beside it scales that layer's alpha
(routes_opacity_mult / station_opacity_mult / nbhd_opacity_mult; the slider
dims+disables while the layer is off). CAPITAL PROTECTED/PAINTED/GAPS text
buttons (same clerk-button style, kind-colored when on) toggle the infra
groups — PROTECTED + PAINTED on by default, GAPS off — and a Lanes slider
scales their opacity. The GAPS layer comes
from `scripts/export_missing_candidates.py`: high-traffic route runs with no
protected/painted facility within ~25 m, written as `candidates.parquet`
into the month sidecar (manifest-driven fetch) and drawn bright orange above
the red network (orange = the complement of the bike-lane green — "where the
green should go"). Appending infra snapshots locally each month is the
forward-log (a real backlog needs history-aware OSM data).
The real-ride playback transport strip (play/pause, bold wall-clock label,
hour scrubber, speed) sits ABOVE the topbar as the first row — 40px, tinted
`#e7edf4` — and appears only when a `rides_payload` ships (quad mode hides
it; the parent page drives playback there). Its height is subtracted from
the canvas in `prepareDeckProps` (`PLAYER_BAR_HEIGHT`).
UI state notes (Dec 2026): the PROTECTED/PAINTED/GAPS buttons AND the MAP /
Lanes row titles are all clerk-button toggles — accent blue `#1f77b4` when
on, gray when off (MAP gates the basemap tiles, Lanes gates the infra
bookends + GAPS layer; `lanes_on` / `basemap_on` are client-side-only
observables). GAPS draws as track-style bookends (`offsetPath` ±8 m) like
the infra kinds, with gap SEVERITY encoded in both stroke width
(1.8–5.0 px) and alpha (110–255), each scaled by sqrt(trips/maxTrips) —
busiest corridor thick + opaque, quiet gap thin + faint. Route traffic
strokes are thicker (1.6–4.8px, max 5).
While a `parquet_url` sidecar streams, a spinner overlay ("Loading network
data…") covers the map until the first routes land (or an error fires) —
NYC-scale months otherwise sit on a grey canvas for seconds. The homepage
(`index.html`) has a Month dropdown fed by `months.json`/`rides.json` fetched
from the HF dataset first, falling back to the local `data/<city>/` tree
(`scripts/write_month_registry.py`, `scripts/write_rides_registry.py`).
The old UMAP embedding + `spatial_mix` geographic↔embedding morph was
removed entirely (scanpy computation, slider, traitlet, JS morph code); the
map is geographic-only and the morph slider's control column now carries the
bike-lane controls. Boston's demo pages also override the auto-fit landing
center (`fit_center_lat`/`fit_center_lng` = 42.350/-71.078) so Roxbury /
the South End are in frame despite the northern-suburb bounds midpoint. The old
simulated markov swarm *and*
the real-ride month player (animated dots along street polylines) were both
removed — the dots obscured the street overlays when zoomed out. `show_rides`
/ `n_rides` / `show_real_rides` are deprecated no-op traitlets kept for
backwards compatibility; `rides_payload` (from `rides=True`) still ships for
offline analysis but is ignored by the front-end.

Dec 2026 (2) — split view, neighborhood cuts, year data, HF as
the sole state home (the 17-stop ladder was replaced by a single
260-cluster cut; see **NBHD (260, no slider)** below):
- **Split view**: the linked demo pages are full-viewport CSS grids
  (`.split-view`, celldega-app `.linked-panels` pattern — map pane ~45%,
  clustergram pane ~55%, `minmax` floors) instead of fixed 560+720px boxes;
  the map widget fills its pane via the `fill_parent` traitlet (JS sizes the
  deck canvas to the pane's client box; window-resize already re-renders).
  The Clustergram is sized to fill its pane at export time
  (`make_stacked_clustergram(..., width=670, height=790)` in
  `export_month_parquet._write_demo_page` — mirroring celldega-app's
  `render_clustergram` measurement: pane width − 116px control gutter,
  height so the renderer's height+100 container fills the viewport; a
  static export can't measure the pane at render time, so it targets a
  1440×900 viewport and smaller windows scroll the pane). Without this the
  Celldega 500×500 default canvas sat in the top-left of the pane.
- **NBHD (260, no slider)**: the NBHD row has only the "NBHD opacity"
  slider (celldega clerk naming). The neighborhood definition is a
  single granular cut: `nbhd.compute_nbhd_resolutions` clusters the
  transition matrix ONCE (celldega Matrix, cosine/average — same params
  as the clustergram) and cuts the column dendrogram at
  `DEFAULT_NBHD_COUNT` = 260 clusters — "260" is a cluster *count*, not
  a size in miles; the alpha-shape radius stays at the CONSTANT
  `FIXED_NBHD_ALPHA_MILES` = DEFAULT_LEVELS_MILES[6] ≈ 1.1 mi, with
  refs-based names and per-cluster `members` (polygon clicks select a
  cut's stations even though their cluster ids don't match the dots'
  primary `cluster_id`). It ships as the `nbhd_resolutions` traitlet
  (one entry); the JS draws the finest entry when a list is shipped,
  so pre-change configs with the old 17-stop ladder still render at
  260 without re-export. `make_flow_widget` computes it by default
  (pass `nbhd_resolutions=[]` for the legacy single layer). Pages
  without it fall back to the primary clustering. Station dots and
  ride dots are colored by the 260 cut (`stationClusterMapForNbhd`
  over the payload's `members`; stations in <3-station clusters
  fall back to the primary `cluster_id`), and `make_flow_widget`
  computes `palette_rgb` from that same 260-cut map via
  `_finest_nbhd_cluster_map` + `compute_cluster_color_list`, so
  polygon, dot, and ride colors agree. The NBHD opacity slider
  is a true 0–1 opacity fraction (default 0.65, fill alpha
  255 × opacity, hover/dim by fixed 215/150 and 55/150 factors).
  Full calculation documented in `engineering.html` §11.
- **Month dropdown removed** from the widget topbar (it sat under the Routes
  row): the widget always draws the registry's latest infra snapshot
  (`infra_month` falls back to the newest registry entry); month selection
  lives on the homepage.
- **Year aggregation**: `bike_network_traffic.yearly` +
  `scripts/export_year_parquet.py` sum the year's month-sidecar OD volumes
  (routes.parquet `trips`), re-route via `estimate_routes(od_counts=...)`
  over the same cached graph (same analysis parameters year over year), and
  export `data/<city>/years/<YYYY>/` sidecars (manifest `month=0`,
  `aggregation="year"`, `months=[...]`; partial years fine; no rides
  timeline) + demo pages + `years.json`. Pre-sidecar years (Bluebikes back
  to 2011) use `--from-trips`. Month sidecars now also carry a tiny
  `stations.parquet` so year builds need no trip-data re-download for
  station coordinates.
- **HF is the sole state home (Dec 2026)**: the processed dataset
  (`huggingface.co/datasets/cornhundred/bike_network_traffic_data`) holds
  month/year sidecars, manifests, registries, infra snapshots, and
  neighborhood refs — everything except the demo pages. The GitHub
  `bike_network_traffic_data` repo was retired after `scripts/check_hf_parity.py`
  confirmed all 2,830 mirrored files on HF (0 missing); its deletion was
  still pending GitHub API auth. Committed pages stream the dataset through
  the HF resolve endpoint
  (`--data-base https://huggingface.co/datasets/cornhundred/bike_network_traffic_data/resolve/main`,
  302 -> signed CDN URL, `Access-Control-Allow-Origin: *`, range reads
  verified). Uploads go through `scripts/sync_data_repo.py --hf` (stages
  `data/` in HF layout into a temp tree, then `hf upload` — diff-based, so
  monthly syncs transfer only new/changed files; no 2 GiB push or 100 MB
  per-file limits, so NYC year `routes.parquet` at 104–112 MB upload
  directly). The JS loader is HF-ready: ranged reads go out with
  `cache: 'no-store'` (Chrome otherwise serializes concurrent ranges of one
  file) and each file's redirect is resolved once to its CDN URL and reused
  (avoids the 3,000-redirects/5-min rate limit) — celldega feedback §6.
  HF serves `.html` as `text/plain`, so demo pages stay on GitHub Pages.
- **NYC backlog to 2013 — DONE (Dec 29, 2026)**: pre-2024 Citi Bike
  published one annual zip per year (`2013-citibike-tripdata.zip` …
  `2023-citibike-tripdata.zip`), not monthly zips. `data.py` handles this
  via `annual_patterns` (monthly first, then the cached annual zip,
  extracting only the requested month's CSV) and `list_available_months`
  probes annual zip central directories over HTTP Range requests — all
  162 NYC months, 2013-06..2026-11, are in `data/nyc/months.json` with
  year sidecars 2013–2026 on HF (verified: every month's manifest +
  years 2013–2026 return 200 on the resolve endpoint; git HEAD carries
  the 2026 pages). Re-running `scripts/backlog_to_hf.sh nyc` is a
  no-op (every month already on HF). Only the standalone `config.json`/
  Zarr artifacts are missing for these months — see the Standalone JS
  section above.
- **Linear Park fix**: `osmium tags-filter` has NO regex support — the old
  `w/bicycle~^(...)$` selector was a literal key match that silently dropped
  every bike-designated way from local-extract infra snapshots, and
  `classify_bike_infra` didn't know `highway=construction` +
  `construction=cycleway` (how most of Cambridge's Alewife Linear Park —
  Mass Ave/Cameron Ave to Russell Field — is tagged). Selectors are now
  comma-exact (`w/bicycle=designated,...,yes` + `w/construction=cycleway`)
  and the classifier maps construction=cycleway (bicycle≠no) to `path`.
  Boston 2026-12 snapshot: 8,490 -> 11,486 ways; the corridor is continuous.
  A regression test (`tests/test_infra.py`) pins both.

## Standalone JS (no widget) — Dec 2026

The homepage no longer embeds Jupyter widgets. `viewer.html` (repo root)
loads the map as a plain JS component and the Clustergram as
`celldega.js` from the npm CDN, so a month switch is a `config.json`
fetch + `applyState()` on the live deck — no iframe reload, no widget
state in HTML:

- `js/bike_flow_map_widget.mjs` is now `createBikeFlowMap(el, options)`
  (named export) with a thin anywidget `render({model, el})` adapter at
  the bottom (`MODEL_STATE_KEYS` bridge). Outbound state goes through
  `options.onStateChange(key, value)`; inbound state is a plain object
  via `applyState(state)`. `syncFromState` must refresh infra **last**
  (after `parquet_url` is set — `resolveInfraUrl` resolves against it).
- `npm run build:standalone` bundles `js/standalone_entry.mjs` ->
  `js/dist/bike-flow-map.js` (committed, Pages-served; `npm run
  build:all` builds both bundles). `js/package.json` is publishable as
  `bike-flow-map@0.1.0` (`npm pack --dry-run` verified) — **not yet
  published** (needs `npm login`); publish with `cd js && npm publish`
  once an npm account exists, then point `viewer.html` at jsDelivr.
- Python writes the standalone sidecars in `_write_demo_page`:
  `config.json` (the synced traits, compact JSON) and AnnData Zarr
  stores (`cgm/od.zarr`, `cgm/streets.zarr` via `Matrix.write_zarr` —
  the same format the Celldega gallery hosts its Clustergrams in;
  `clustergram_store.save_clustergrams_zarr`) alongside the h5ad
  archives. All are HF-only state (`.gitignore`:
  `data/**/config.json`, `data/**/cgm/`; `sync_data_repo.py` walks
  `cgm/` recursively). The widget demo pages still work for notebooks.
  Months exported before the Zarr switch have no standalone artifacts
  on HF at all (the old `backlog_to_hf.sh publish()` copied only
  top-level `*.parquet`/`*.json`, silently dropping `cgm/` and
  `*.h5ad`); regenerate one pages-only with the exporter's skip path
  (download `manifest.json` + `routes.parquet` + `streets.parquet`
  from HF, then `export_month_parquet.py <city> <y> <m> --out
  data/<city>/<YYYY-MM> --data-base <HF_BASE> --no-demo-pages`).
  Only Boston 2026-11 had been regenerated this way as of Dec 29,
  2026 — every other month still needs the pass for the linked view
  (NYC 2026-11 was regenerated + uploaded Dec 30, 2026; DC/Chicago
  months all have config.json, Boston/NYC older months mostly do not).
  `backlog_to_hf.sh`'s `on_hf` now requires `config.json` as well as
  `manifest.json`, so a re-run re-exports manifest-only months instead
  of skipping them. Also Dec 30, 2026: `viewer.html`'s `let cgmBase`
  declaration sat after `</html>` (outside the module script), breaking
  every linked load with a ReferenceError — moved inside the script
  (regression-tested in `tests/test_viewer_html.py`), and `loadMonth`
  gained a stale-load token so rapid city switches cannot apply an
  older load last.
- `viewer.html` links the two components by trait: Clustergram
  `model.on('change:...')` -> `map.applyState({...config, ...linkPatch})`
  (always merge over `currentConfig` — partial state wipes the store);
  map `matrix_slice_request_out` -> `cgm.model.set('matrix_slice_request', ...)`.
  Celldega standalone API: `celldega.clustergram(el, {matrices:
  [{name, url}], width, height})` (pinned `celldega@0.30.0` on
  jsDelivr, matching the Python pin) — `url` loads an AnnData Zarr
  store via `matrix_from_zarr`; the viewer falls back to DegaFiles
  (`{name, base_url, dega_name}`) when a month has no Zarr store.
  Sizing: celldega renders a `(width+100) x (height+100)` root div
  (the +100 `height_margin` holds the dendrogram/label strips), so
  `viewer.html` measures the pane and passes `clientWidth-100` /
  `clientHeight-100` (rebuilding on resize) — a fixed 670x790 canvas
  only fit a 1440x900 viewport and clipped the column dendrogram
  below it.
- `index.html` loads `viewer.html` once and posts
  `{type: 'load-month', city, month, view}` on timeline/city/mode
  changes. The old `quad_view.html` (four synced demo-page iframes) was
  dropped with the demo pages; the JS quad-sync code in
  `bike_flow_map_widget.mjs` is dormant.
- Selections revert both ways: clicking the same label / matrix cell /
  category in the Clustergram again toggles off, and clicking a station,
  a street, an NBHD polygon again, or empty map space clears a
  Clustergram-originated selection too. Clearing empties the link
  inputs themselves (`clearLinkInputs`: click_info / selected_rows /
  selected_cols / matrix_axis_slice, emitted back to the Clustergram —
  `viewer.html` `onMapState` propagates the clears), not just the
  derived focus/highlights: otherwise the next `computeStateFromInputs`
  pass re-derived the old selection from stale inputs and the map
  looked stuck. The empty-map clear is the Deck `onClick` handler
  (object-less clicks only).
- City switches keep the selected month (`pickDefault` keeps `selYM` when
  the new city publishes it) and the ride playhead: the widget's
  `rides_payload` subscription restores `simT` (clamped) + `playing` on a
  payload swap instead of rewinding to `initialPlayheadT`, and the flight
  landing calls `ensureRidesAnimating()` — so the animation keeps going
  through the hop, or restarts at the destination. Cross-city flights use
  deck.gl's `FlyToInterpolator` flight-path again (zoom dip + curved
  path); same-city month switches keep the gentle smoothstep re-fit.
  Playback is driven from `index.html`'s top-bar play button
  (`toggle-playback` / `set-playback` postMessages; the viewer polls
  `map.getPlaybackState()` and reports `playback-state` back, and passes
  `externalPlayButton` so the in-map play button is hidden when embedded).

## Invariants — do not break

- **JS bundle must be committed with its source.** Any edit to
  `js/bike_flow_map_widget.mjs` requires `cd js && npm run build` and
  committing BOTH files. The package ships `bundled/widget.js`; stale bundles
  are the #1 source of "widget ignores my change" bugs.
- **The bike graph filter includes bike-designated walk-only ways.**
  `_edge_allowed_bike` (local-extract builds) and the Overpass
  `custom_filter` list in `build_city_graph` both let `bicycle=designated` /
  `permissive` / `yes` footway/pedestrian ways through (West Side Bike
  Highway, Linear Park, GLX trails); steps/elevators/construction stay
  excluded regardless. `_GRAPH_CACHE_VERSION = 2` — bump it again if the
  filter changes, or stale cached graphs silently keep the old network.
- **`OD_KEY_SEP = "||"`** is defined in both `routes.py` and
  `bike_flow_map_widget.mjs` (route_by_od lookup keys). Change both or neither.
- **Coordinate order is `[lng, lat]`** everywhere in the payload
  (`route_paths`, `route_edges`, stations).
- **`transition_topk` wire shape** is `{origin: [[dest_name, weight], ...]}`
  sorted by descending weight.
- **Widget HTMLs are generated artifacts** — never hand-edit
  `*_widget.html`; rebuild them via `build_widget_htmls.ipynb`. They are also
  **local-only (gitignored)**: the published gallery streams the parquet
  sidecar demo pages instead, and NYC-scale embedded builds (~330 MB) exceed
  GitHub's 100 MB per-file push limit, which once rejected a push of the
  whole repo. Keep them out of git; the sidecar pages under
  `data/<city>/<YYYY-MM>/` are what ships.
- **Traitlet/JS store parity:** new synced Python traitlets on
  `BikeFlowMapWidget` need a matching observable in the JS `createStore()`,
  a read in `syncFromModel()`, and an entry in its `model.on('change:...')`
  list.
- **Tests stay network-free.** Route tests build tiny synthetic graphs; keep
  it that way.

## Gotchas

- **Pages artifact blew past 1 GB (run 52627460655, Dec 2026) — it was
  not the Clustergrams.** Tracked `data/` HTML totaled 12.58 GB uncompressed
  (930 pages); the Clustergram's embedded `export_viz_parquet` payload is
  already zstd parquet bytes and is small. Two embed bugs dominated:
  `embed_minimal_html` with `state=None` serializes ipywidgets' global
  `_instances` registry (every widget ever created in the process — a
  map-only page written second embedded *both* flow widgets), and its
  default `indent=2` pretty-printed state (NYC 2026-03: 18 MB compact ->
  44 MB page). `embed.save_minimal_html` now embeds only the requested
  views + dependencies (`dependency_state`) with `indent=None` (~3x
  smaller pages; synthetic check: both pages embed exactly one flow
  model). Committed pages still carry the old bloat until regenerated
  from existing sidecars: `scripts/build_backlog.py <city> --all
  --pages-relative` (skip path rewrites pages only, no re-routing).
  **Update (Dec 30, 2026):** the standard `upload-pages-artifact`
  workflow uploads fine (2.8 GB compressed) but `deploy-pages` rejected
  the artifact — the 10 GB limit applies to the *extracted* tree, which
  was 11.08 GB uncompressed (no symlinks/hard links in the index, so
  size was the cause). Regenerating the 27 largest NYC months (each
  ~71 MB → ~24 MB) brought the tracked tree to 9.80 GB / 9.12 GiB.
  `pages.yml` now has a pre-upload `du` size check that fails fast if
  the tree creeps back over 10 GiB. Separately, every
  `upload-pages-artifact@v4/v5` run failed at deploy with the same
  message despite being under the limit: v4+ uploads a `.zip` via
  `actions/upload-artifact`, but `deploy-pages` expects the gzip tar
  that `upload-pages-artifact@v3` uploads via the Pages API
  (actions/deploy-pages#389 — pin v3). `pages.yml` therefore uses
  upload-pages-artifact@v3 + deploy-pages@v4 (the known-good pair;
  Node.js 20 warnings from those two are cosmetic, runners force
  Node.js 24) with checkout v7 / configure-pages v6 on Node 24.
- **HF rate-limits resolve bursts.** A plain `HEAD` storm against the
  resolve endpoint hit 429s on ~185/2,830 files in the first parity run;
  `check_hf_parity.py` now uses 2 workers + exponential backoff on 429. If
  HF uploads fail in CI, check `secrets.HF_TOKEN` first — `DATA_REPO_TOKEN`
  is dead and nothing uses it anymore.
- **`.git` history purged of `data/` (Dec 30, 2026).** A `git-filter-repo
  --path data --invert-paths` rewrite in a throwaway clone removed `data/`
  from all ancestors, then the current 1,008 demo pages were re-added as a
  single commit (`27bd2d9`, "data: restore current demo pages") — the HEAD
  tree is byte-identical to pre-purge `bc45dfb` (verified by `ls-tree`
  diff), but the pack went from 5.56 GiB to 1.26 GiB (96 commits), and
  `data/` now appears only in that one
  commit. The pre-purge history survives only in the local bundle
  `/tmp/bike_network_traffic-pre-purge-bc45dfb.bundle` (4.9 GB, verified
  with `git bundle verify`); GitHub may still retain the old objects
  server-side until its gc/support purge. Purging history does **not**
  shrink the Pages artifact — HEAD still carries all 1,008 pages
  (9.12 GiB extracted). Do not hand-delete `data/` pages locally to
  "save disk": Pages serves whatever is committed.

- `estimate_routes(city=...)` downloads from the public Overpass API, which
  is frequently overloaded ("all query workers are busy"). Fallback: pass
  `osm_file=` with a Geofabrik extract. `.osm.pbf` inputs need the `osmium`
  CLI on PATH (`brew install osmium-tool`); pre-converted `.osm` works too.
- OSM graphs cache at `~/.cache/bike_network_traffic/<city>/graph_bike.pkl`.
  Boston/NYC/DC/Chicago graphs are already built on the maintainer's machine.
- `estimate_routes` routes *every* observed OD pair by default
  (`volume_coverage=1.0`, `max_routes=None`) and `to_widget_payload()` ships
  all of them with simplified polylines — full coverage keeps selection
  highlights complete for any station pair. Coverage trades HTML size:
  Boston ~54k ODs → ~66 MB widget HTML (the parquet sidecar path exists
  precisely to avoid that embedding).
- **Some rides never get a street route** (known issue — investigate later):
  `estimate_routes` drops an OD pair when (1) an endpoint won't snap to the
  network, (2) origin and destination snap to the same node, or (3) no path
  exists between them (disconnected graph component). There is no crow-flight
  fallback, so those rides simply never spawn a dot. NYC 2026-03 loses ~8% of
  sampled rides (~12k of 150k) this way. Open question for later: how much is
  snap tolerance / graph connectivity vs. an actual routing bug? Break it down
  by instrumenting the `skipped` counter and the unreachable-pair count in
  `estimate_routes`.
- Basemap defaults to public OSM tiles; `basemap_url` / `basemap_tile_size` /
  `basemap_attribution*` traitlets (and `make_flow_widget` kwargs) point it
  at a provider you have access to.
- Python is 3.11–3.12 only (`requires-python = ">=3.11,<3.13"`).
- **Some months publish as a bare `.csv`, not a zip** (Bluebikes 2026-09 is
  one): `CITIES[*].monthly_patterns` ends with a `.csv` fallback per city and
  `_extract_csvs` passes bare CSVs through, so `list_available_months` and
  `get_bike_data` stay in agreement. If a month fails with "No archive
  found", check the bucket key name first.
- Widget HTML sizes: the embedded `routes_payload` is ~4× the raw JSON, so
  full-coverage builds land in the 60–250 MB range (Boston 66 MB, NYC/DC/
  Chicago bigger). That's expected; serve via `http.server`, not file://.
  NYC-scale months can exceed GitHub's 100 MB per-file git limit — that's
  the main motivation for the parquet sidecar path above.
- Parquet streaming gotchas: browser readers need `hyparquet` (+
  `hyparquet-compressors` for zstd files). The loader fetches files ≤24 MB
  whole (one round-trip — localhost `http.server` ignores Range headers and
  returns 200 + whole file anyway) and streams row groups by range above
  that; test true range streaming against GitHub Pages, not localhost.
  `python -m http.server` is fine for the demo page either way. Sanity-check
  a sidecar dir end-to-end with `node scripts/check_parquet_loader.mjs`
  (prints first-route + full-load timings).
- In this environment, multi-line heredocs via the shell get mangled — write
  patch scripts to a file and run them instead.

## Tier 1 expansion (Dec 2026) — seven cities

`data.py` now carries **baywheels**, **portland** (BIKETOWN), and
**columbus** (CoGo) alongside the original four — verified against live
buckets, not the guide's claims. Bay Wheels is the only live one:
`baywheels-data`, 106 monthly keys 2018-01..2026-11 (no 2020-04; the
2017 annual zip holds a single whole-year CSV and is not
month-addressable). Its 2018-2019 Ford GoBike files use
`start_time`/`end_time` + snake_case `start_station_latitude` (now in
`_LEGACY_RENAME`); 2026-09 is a `lyftbikes` file and 2022-11 a typo'd
`baywheeels` file — both patterns are in the spec. BIKETOWN is a
**pre-Lyft custom schema** (bare `YYYY_MM.csv` in
`biketown-tripdata-public`, 2016-07..2020-08, frozen): `_read_biketown_csv`
maps `StartHub`/`StartDate`+`StartTime` and synthesizes station IDs
from sorted hub names. Post-2020 Portland data is shared only as
aggregated quarterly MDS metrics via PBOT's Ride Report dashboard
(© Ride Report, no public license) — never ingest it; attribution and
the rules for manually added Portland CSVs are in `DATA_SOURCES.md`. CoGo lives in `cogo-sys-data` (2018-02..2025-02;
the system shut down Feb 2025, domain dead) with a pre-2020 Title-Case
schema (`Start Time and Date`, `Stop Station Lat/Long`) handled by
legacy renames. Routing/infra plumbing follows: `_CITY_PLACES` and
`_CITY_BBOX` entries for all three (Bay Wheels graph is SF-only; East
Bay/San José stations drop from routing). Homepage/growth city lists
include all seven; backfill new cities with
`scripts/build_backlog.py <city> --all --pages-relative` (frozen
archives: one pass, then done). Tier 2 Phase 1 (Indego, LA Metro) is
implemented: `quarterly` `_CitySpec`s with exact WordPress upload URLs
in `quarter_urls.py`, station names joined from each city's station
table (`_read_quarterly_csv`), months filtered out of quarter files by
`start_time`. Phase 2 (Austin, POGOH, BIXI) is implemented (Jan 2027):
Socrata SoQL (`austin`), CKAN resource resolution (`pittsburgh`, incl.
the Healthy Ride archive era), and annual zips (`montreal`, URL table
in `bixi_urls.py`) — see `TIER2_EXPANSION_PLAN.md` "Phase 2: done".
All twelve cities are in `npm run update`.

## Deployment

Pushing to `main` publishes the gallery: GitHub Pages serves the repo root at
https://cornhundred.github.io/bike_network_traffic via
`.github/workflows/pages.yml` (Settings → Pages → Source: GitHub Actions).
The workflow uses `upload-pages-artifact@v3` + `deploy-pages@v4` (see the
gotcha above for why v4+ breaks deploy). With the 1,008 per-month demo
pages dropped (Dec 2026), the artifact is just the shell pages + JS
bundles — MBs, not GBs. Commit messages are short lowercase summaries.
Monthly updates still run locally (see "Monthly update" above) and verify
with pytest + ruff before pushing. The GitHub `bike_network_traffic_data`
repo is retired (see "Where state lives") — its deletion was still pending
GitHub API auth as of Dec 2026; do not recreate it or point anything at it.