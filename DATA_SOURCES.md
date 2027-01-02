# Data sources & attribution

Where each city's trip data comes from, and what we may / must do with it.
Raw trip archives are disposable cache (`~/.cache/bike_network_traffic/`);
only derived aggregates (OD counts, routes, registries) are published, on
Hugging Face. **Before ingesting any new source, record it here** — if a
source's terms are unclear, do not ingest it until they are confirmed.

| City | Program | Source | Coverage | Operator | License / attribution notes |
|---|---|---|---|---|---|
| `nyc` | Citi Bike | Public S3 bucket (`citibike-tripdata`), monthly zips + annual zips | 2013-06 → present | Lyft | Publicly published trip CSVs; no license statement on the bucket listing. Credit: Citi Bike / Lyft. |
| `boston` | Bluebikes | Public S3 bucket (`bluebikes-tripdata`) | 2015-01 → present | Lyft | Publicly published trip CSVs; no license statement on the bucket listing. Credit: Bluebikes / Lyft. |
| `dc` | Capital Bikeshare | Public S3 bucket (`capitalbikeshare-tripdata`) | 2020-04 → present | District Department of Transportation / operator | Publicly published trip CSVs; no license statement on the bucket listing. Credit: Capital Bikeshare. |
| `chicago` | Divvy | Public S3 bucket (`divvy-tripdata`) | 2020-04 → present | Lyft | Publicly published trip CSVs; no license statement on the bucket listing. Credit: Divvy / Lyft. |
| `baywheels` | Bay Wheels | Public S3 bucket (`baywheels-data`) | 2018-01 → present (no 2020-04) | Lyft | Publicly published trip CSVs; no license statement on the bucket listing. Credit: Bay Wheels / Lyft. |
| `portland` | BIKETOWN | Public S3 bucket (`biketown-tripdata-public`), bare `YYYY_MM.csv` | 2016-07 → 2020-08 only | PBOT (program owner); Lyft from 2020 | **See "Portland" below.** Pre-Lyft archive; post-2020 data is shared only as aggregates via PBOT's Ride Report dashboard — not ingested here. Credit: PBOT / BIKETOWN. |
| `columbus` | CoGo | Public S3 bucket (`cogo-sys-data`) | 2018-02 → 2025-02 (system shut down) | CoGo / operator | Publicly published trip CSVs; no license statement on the bucket listing. Credit: CoGo. |
| `losangeles` | Metro Bike Share | Quarterly zips, WordPress uploads (`bikeshare.metro.net/about/data/`) | 2016-07 → present | Metro / BCycle (Revolution BTS) | Data page shares anonymized data "with the public" and invites re-use/combining; no formal license or attribution requirement stated. Credit: LA Metro Bike Share. |
| `philadelphia` | Indego | Quarterly zips, WordPress uploads (`rideindego.com/about/data/`) | 2015-04 → present | Indego / BCycle (Revolution BTS) | Same as Los Angeles: shared "with the public", re-use invited, no formal license or attribution requirement stated. Credit: Indego. |
| `montreal` | BIXI | Annual zips, `bixi.com/en/open-data/` (`cdn.bixi.com`, see `bixi_urls.py`) | 2014-04 → present | BIXI Montréal | Published as open data; no license statement found on the page. Credit: BIXI Montréal. |
| `pittsburgh` | POGOH / Healthy Ride | CKAN datasets on `data.wprdc.org` (monthly XLSX + quarterly CSVs, station-locations joins) | 2015-04 → present | PBSC (POGOH, ex-Healthy Ride) | WPRDC: "free to use, modify, and share". Credit: Western Pennsylvania Regional Data Center / POGOH. |
| `austin` | MetroBike | Socrata dataset `tyfh-5r8s` (monthly CSV export by `checkout_datetime`), station coords from CapMetro's ArcGIS station layer | 2013-12 → present (no 2026-06/07: service gap) | CapMetro / City of Austin | Dataset attribution: "City of Austin, Texas - data.austintexas.gov". Credit: City of Austin / CapMetro. |

## Portland (BIKETOWN) — how the sharing changed

**What we ingest:** the pre-Lyft archive in `biketown-tripdata-public`
(bare `YYYY_MM.csv` files, `StartHub`/`StartDate` schema, no station IDs).
It stops at **2020-08** and has not been updated since. This is the only
trip-level Portland source with a public, downloadable archive.

**What changed:** BIKETOWN is Portland Bureau of Transportation's (PBOT)
bike-share program, operated by Lyft (sponsored by Nike). After 2020,
trip data stopped being published as CSVs. PBOT's current public data
channel is the **Ride Report micromobility dashboard**
(<https://public.ridereport.com/pdx>), linked from the 2025 BIKETOWN
Snapshot page (<https://www.portland.gov/transportation/bike-share/2025biketownsnapshot>).
That dashboard:

- reports **aggregated, quarterly MDS metrics** (trips, distance, speed by
  vehicle type) from 2020-04 onward — its "Download Data" offers summary
  exports, **not** station-level trip records, so it cannot feed this
  pipeline's transition matrices;
- is shared under data-sharing agreements between PBOT, the operators,
  and Ride Report, and carries a "© Ride Report" footer — **no public
  license and no published attribution terms were found** as of Jan 2027.

**Rules for manually adding Portland CSVs:**

1. Only ingest **trip-level CSVs from a source with a stated public
   license/sharing terms** (e.g. a new public archive). Do not scrape or
   republish Ride Report dashboard downloads — they are aggregates under
   private sharing agreements, not an open dataset.
2. Record the source, coverage, and terms **here and in
   `data.py`'s Portland spec** before wiring it in; never silently extend
   `list_available_months` beyond a verified source.
3. Attribute every Portland month as: *BIKETOWN trip data — Portland
   Bureau of Transportation (PBOT), pre-Lyft BIKETOWN archive
   (`biketown-tripdata-public`); BIKETOWN is operated by Lyft for PBOT.*
4. Post-2020 Portland months stay absent until a licensed trip-level
   source appears — a gap in the timeline is honest; fabricated or
   aggregate-derived months are not.
