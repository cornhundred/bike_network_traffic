# Tier 2 Expansion Plan — Adaptable Historical Trip CSVs

Status: **Phase 1 + Phase 2 implemented** (Jan 2027). Tier 1 is
implemented in `data.py` (see "Tier 1 reality check" below); Phase 1
(Los Angeles + Philadelphia) is implemented the same way — see
"Phase 1: done" below. Phase 2 (Austin, POGOH, BIXI) was verified
against live sample files and implemented the same way — see
"Phase 2: done" below. Do not wire a future city in until its Step 0
verification is done against a real sample file.

### Phase 1: done (Dec 2026)

LA Metro Bike Share (`losangeles`) and Indego (`philadelphia`) share one
Revolution BTS schema (verified against real files, LA 2016-Q3/2026-Q1,
Indego 2015-Q2/2026-Q1): quarterly zips with irregular WordPress upload
paths, trip files carrying station *ids* only. Implemented as
`quarterly` `_CitySpec`s with exact URL tables in
`src/bike_network_traffic/quarter_urls.py` (scraped from the data pages;
the page's "2023 Q4" Indego link is mis-pointed at the 2024-q3 file —
the real 2023-q4 zip follows the upload-month pattern and is probed in
the table). Station names come from each city's station-table CSV
(`_read_quarterly_csv` + `_load_station_names`); the staff-only Virtual
Station (id 3000, NaN coords) is dropped. A month request downloads the
quarter once and filters by `start_time` (`_restrict_to_months`).
Published ranges: LA 2016-07..2026-09 (123 months), Indego
2015-04..2026-09 (138 months). License: both data pages share
anonymized data "with the public" and invite re-use/combining; no
formal license or attribution requirement is stated. Raw files stay in
the local cache; HF receives derived aggregates only. Note: the 2026-Q1
files end 2026-03-09 (publication snapshot), so March 2026 is partial.
The uniform <120 s filter from the plan was **not** applied — no city
in the pipeline filters durations, and changing counts for one city
would break cross-city comparability more than the <2 min tail hurts.

## Guiding principle

One normalization funnel, many adapters. Keep `get_bike_data` /
`list_available_months` / the parquet sidecar pipeline untouched where
possible: a Tier 2 city is a new `_CitySpec`-style source description
plus a `normalize_*` function that emits exactly the `_TRIP_COLUMNS`
shape `data.py` already produces (`start_station_id/name/lat/lng`,
`end_*`, `start_time`/`end_time`). If the city needs a station-table
join, that join happens inside its adapter (cached like trip data),
never downstream.

## Normalization rules (apply to every Tier 2 city)

- **Timestamps → UTC.** Keep the source local time as a `local_timezone`
  per city (America/Chicago, America/Toronto, …). Parse to UTC at
  normalization; the sidecar `rides.parquet` timeline is already
  UTC-epoch. Never compare raw local timestamps across coasts.
- **Canonical station table keyed by `(city, station_id)`.** Coordinates
  drift a few meters between months/releases; resolve once per city
  (mode/median lat-lng per id, name from the most recent release) and
  reuse, instead of letting `build_stations` re-average raw trip rows.
  This matters most for cities whose trip files carry no coordinates at
  all (Austin, POGOH) or carry them only in a separate station file
  (BIXI).
- **Membership → binary + raw.** Emit `member_casual` as
  `member`/`casual` (binary) and keep the raw pass name
  (`passholder_type`, `plan_name`, …) in an optional column that
  downstream code ignores. Mapping tables live with each adapter and are
  pinned by tests.
- **Uniform outlier filter: drop trips < 120 s.** Austin already filters
  < 2 min upstream; applying the same floor everywhere keeps ride-count
  and duration metrics comparable. Record the dropped count in the
  export log (not silently).
- **Quarterly files split into months by `start_time`.** Indego / LA
  Metro publish quarterly zips. `list_available_months` should list the
  months *inside* a quarter file (probe the zip's CSV date range or
  split on download); `get_bike_data(city, year, month)` filters to the
  requested month after normalization. Do not duplicate a quarter file
  into three month sidecars without the month filter.
- **Missing endpoint handling.** Trips with a null/blank station id or
  name are dropped from the transition matrix (current behavior) but
  counted; station coordinates come from the join, so a trip with a
  valid id but no embedded coords still counts.

## Sequencing

### Phase 0 — Verify before building (one afternoon, per city)

For each city: fetch one real sample file, record its actual URL
pattern, cadence, schema (headers + a row), timezone, and whether a
station join is needed. The guide that prompted this plan was
directionally right but wrong on details for two of its Tier 1 entries
(see below) — assume the same until proven otherwise. A city graduates
to Phase 1 only with a sample file in hand and a `_read_*` test written
from its real header row.

### Phase 1 — Rename-only cities (Indego, LA Metro)

Easiest wins: quarterly zips that already embed station coordinates and
timestamps. Work is a column-rename map + quarterly→monthly split:

- **Indego (Philadelphia, BCycle)** — `rideindego.com/about/data/`.
  Rename `start_time`/`end_time`, `start_lat`/`start_lon` →
  `start_lng`, `duration`, `plan_duration`, `passholder_type`,
  `bike_type` (dropped or kept raw). Verify station id type (string vs
  int) and whether `start_station` is a name or id.
- **Metro Bike Share (Los Angeles, BCycle)** —
  `bikeshare.metro.net/about/data/`. Same shape as Indego; rename
  `start_station`/`end_station`, `passholder_type`, `bike_type`.
  Confirm whether station ids are embedded or name-only (if name-only,
  follow the BIKETOWN synthetic-id pattern already in `data.py`).

Acceptance: one month from a real quarter file passes `get_bike_data`
with a non-empty station table, column-complete transition matrix, and
0% null `start_time`; a network-free test pins the rename map from the
real header.

### Phase 2: done (Jan 2027)

All three verified against live sample files and implemented as
`_CitySpec`s with dedicated download/reader adapters in `data.py`:

- **Austin** (`austin`): Socrata dataset `tyfh-5r8s` queried per month
  by `checkout_datetime` (CSV export, `$limit=50000`). No end timestamp
  (`end_time = checkout + trip_duration_minutes`); station coordinates
  joined by *name* against CapMetro's `MetroBikeshare_Stations`
  ArcGIS layer (76/80 exact name matches in 2026-01; the trip
  `checkout_kiosk_id` values match no published table, and the Socrata
  kiosk-locations dataset is a stale 2021 snapshot). 151 months,
  2013-12..2026-08; the 2026-06/07 service gap surfaces naturally.
- **POGOH** (`pittsburgh`): CKAN on `data.wprdc.org` — monthly trip
  XLSX (May 2022+) and quarterly Healthy Ride CSVs (2015 Q2-2022 Q2),
  resolved by resource name through `package_show`; coordinates from
  the `station-locations` / `healthyride-stations` datasets (ids are
  era-specific). 140 months, 2015-04..2026-11.
- **BIXI** (`montreal`): annual zips from `bixi.com/en/open-data/`
  (URL table in `bixi_urls.py`). 2014-2021: per-month `OD_YYYY-MM.csv`
  joined to `Stations_YYYY.csv`; 2022+: single annual CSV with embedded
  names/coords and epoch-millisecond timestamps. 94 months,
  2014-04..2026-10.

Smoke-tested live: Austin 2026-01 (76 stations, 22,582 trips),
Pittsburgh 2026-11 (63 stations, 53,249 trips), Montréal 2014-05
(452 stations, 455,261 trips) and 2022-05 (737 stations, 1,278,593
trips — verified against a raw row count of the annual CSV).

### Phase 2 — Station-join cities (Austin, POGOH, BIXI) — original plan

- **Austin MetroBike (BCycle / CapMetro)** — City of Austin Open Data
  Portal (`data.austintexas.gov`) and/or BigQuery
  `bigquery-public-data.austin_bikeshare.bikeshare_trips` (prefer the
  portal CSV path first; BigQuery needs a project and is a separate
  ingestion mode). Adapter: `ended_at = checkout_datetime +
  trip_duration_minutes`; join `checkout_kiosk_id` /
  `return_kiosk_id` against the MetroBike Kiosk Locations dataset for
  name + coordinates; map pass names (Local365, UT Student Membership,
  Walk Up, …) to member/casual. Note the published service gap
  May 24 – Aug 11, 2026: `list_available_months` must surface the gap
  (no phantom months), not paper over it.
- **POGOH (Pittsburgh, PBSC)** — Western Pennsylvania Regional Data
  Center (WPRDC). Verify whether the release embeds coordinates or
  needs the station table join; pin the station id/name columns from a
  sample. Cadence is monthly/quarterly — handle both in the spec.
- **BIXI (Montréal)** — `bixi.com/en/open-data/`. Station codes/names
  paired with a separate station lookup CSV for coordinates. Handle
  timestamps in epoch milliseconds *or* ISO strings (detect per file,
  don't assume). French station names are fine (the pipeline is
  name-keyed); timezone America/Toronto. If the lookup CSV is
  versioned by date, cache it per release date, not per month.

Acceptance: adapter + station join produces the same `_TRIP_COLUMNS`
contract; a test with a fixture station table proves trips with ids but
no embedded coords still land in `stations`/`transition_prob`.


## Tier 1 reality check (why Phase 0 exists)

Verified against live buckets Dec 2026; the guide was wrong in ways that
would have broken naive wiring:

| Guide claim | Reality |
|---|---|
| BIKETOWN: "Monthly/archive CSVs within the Lyft ecosystem" | Pre-Lyft custom schema (`StartHub`, split `StartDate`/`StartTime`, **no station IDs**), bare `YYYY_MM.csv` files, frozen at 2020-08 in `biketown-tripdata-public`. Wired via `_read_biketown_csv` with synthetic name-ranked IDs. |
| CoGo: "Smaller footprint in the Lyft ecosystem" | Real bucket is `cogo-sys-data` (not a `*-tripdata` guess), 2018-02..2025-02, then the system **shut down** (domain dead). Modern months are the Lyft schema; pre-2020 months need the CoGo legacy renames. Frozen archive — no monthly maintenance. |
| Bay Wheels: "*-tripdata.csv.zip" | Mostly true, plus: Ford GoBike legacy schema 2018-2019 (snake_case `start_station_latitude`, `start_time`/`end_time`), a 2026-09 `lyftbikes` file, a typo'd `baywheeels` file (2022-11), **no 2020-04**, and a single-CSV 2017 annual zip that is not month-addressable (monthly coverage starts 2018-01). |

## Out of scope (Tier 3)

Live GBFS-only systems (1,500+ worldwide per the Mobility Database)
publish no historical trip CSVs. Building flow estimates from dock-count
deltas is a different inference problem (polling cadence, odometry,
imputation) and is deliberately **not** planned here. Revisit only if a
specific GBFS city is wanted, as a separate design.

## Done definition for Tier 2

A city is "in" when: (1) Phase 0 sample verified and recorded in the
adapter docstring, (2) network-free tests pin its schema adapter,
(3) one live month of `get_bike_data` smoke-tested (stations,
transition matrix, timestamps), (4) `_CITY_PLACES` + infra bbox added,
(5) `index.html`/`growth.html` entries added, (6) backfill run via
`scripts/build_backlog.py` + registries refreshed, uploaded to HF via
`scripts/sync_data_repo.py --hf`.

