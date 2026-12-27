"""Fetch neighborhood reference data -> data/neighborhood_refs/*.json.

Per-city sources (authoritative where one exists):

  nyc      NYC Planning 2020 Neighborhood Tabulation Areas — Socrata
           ``9nt8-h7nd``, the dataset behind the nyc.gov "Neighborhood
           Names" page. ``ntaname`` carries the colloquial names
           ("Greenpoint", "Williamsburg", "Downtown Brooklyn-DUMBO-Boerum
           Hill", ...). Polygons -> area-weighted centroids. Automatic.

  dc       DC Open Data "Neighborhood Clusters" — ArcGIS FeatureServer layer
           behind item ``f6c703ebe2534fc3800609a07bad8f5b``. Geometry is
           per-*cluster*, but ``NBH_NAMES`` lists the real neighborhood names
           inside each cluster ("West End, Foggy Bottom, GWU", ...). We
           harvest the distinct names and geocode them via Nominatim (OSM),
           bounded to the DC bbox.

  chicago  The City of Chicago "Boundaries - Neighborhoods" dataset
           (``bbvz-uum9``) cannot be exported programmatically (Socrata
           returns a truncated body / "Unexportable view type"), so the
           well-known names are curated here and geocoded via Nominatim,
           bounded to the Chicago bbox.

  boston   No single official source covers the colloquial names we want
           (Union Square, Kendall Square, North Cambridge, ...), so the list
           is hand-curated (Greater Boston) and geocoded via Nominatim.

Output per city: ``[{"name": ..., "lat": ..., "lng": ...}, ...]`` — one point
per neighborhood, used at page-build time to name clusters whose stations
fall nearby. Nominatim calls are rate-limited (>=1s apart, per their usage
policy) and the script is resumable: names already present in an existing
output file are skipped.

Run:  .venv/bin/python scripts/fetch_neighborhood_refs.py
"""
from __future__ import annotations

import json
import ssl
import time
import urllib.parse
import urllib.request
from pathlib import Path

CTX = ssl._create_unverified_context()
# Nominatim asks for a descriptive User-Agent identifying the app.
UA = {"User-Agent": "bike-network-traffic/1.0 (neighborhood ref fetcher; "
                    "github.com/cornhundred/bike_network_traffic)"}
OUT = Path(__file__).resolve().parents[1] / "data" / "neighborhood_refs"

# City bounding boxes (lng_min, lat_min, lng_max, lat_max) for Nominatim's
# viewbox — keeps "Union Square" from resolving to Manhattan or San Francisco.
BBOX = {
    "boston": (-71.20, 42.28, -70.98, 42.42),
    "dc": (-77.12, 38.79, -76.90, 39.00),
    "chicago": (-87.90, 41.60, -87.52, 42.00),
}

# Hand-curated lists for cities without an exportable official source.
CURATED = {
    "chicago": [
        "Loop", "River North", "West Loop", "Fulton Market", "South Loop",
        "Printers Row", "Gold Coast", "Streeterville", "Lincoln Park",
        "Lakeview", "Wrigleyville", "Boystown", "Uptown", "Andersonville",
        "Rogers Park", "Edgewater", "North Center", "Roscoe Village",
        "Lincoln Square", "Wicker Park", "Bucktown", "Logan Square",
        "Humboldt Park", "West Town", "Noble Square", "East Village",
        "Pilsen", "Near West Side", "Chinatown", "Bridgeport",
        "McKinley Park", "Bronzeville", "Hyde Park", "Woodlawn",
        "Washington Park", "South Shore", "Austin", "Englewood",
        "Garfield Park",
    ],
    "boston": [
        "Back Bay", "Fenway", "South End", "Leather District",
        "Financial District", "North End", "West End", "Beacon Hill",
        "Charlestown", "East Boston", "Jamaica Plain", "Roslindale",
        "West Roxbury", "Mattapan", "Dorchester", "South Boston",
        "Allston", "Brighton", "Seaport", "Fort Point", "Shawmut",
        "Mission Hill", "Longwood", "Kendall Square", "Central Square",
        "Harvard Square", "Porter Square", "North Cambridge",
        "East Cambridge", "Inman Square", "Union Square", "Davis Square",
        "Teele Square", "Coolidge Corner",
    ],
}

# Suffix appended to curated names so Nominatim resolves them in-city.
CITY_SUFFIX = {
    "chicago": "Chicago, IL",
    "boston": "MA",  # bbox already restricts to Greater Boston
}


def get_json(url: str, timeout=120):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
        return json.loads(r.read())


def centroid_of(ring):
    """Area-weighted centroid of a simple polygon ring [[lng,lat],...]."""
    a = cx = cy = 0.0
    n = len(ring)
    for i in range(n):
        x0, y0 = ring[i]
        x1, y1 = ring[(i + 1) % n]
        cross = x0 * y1 - x1 * y0
        a += cross
        cx += (x0 + x1) * cross
        cy += (y0 + y1) * cross
    if abs(a) < 1e-12:  # degenerate ring: fall back to vertex mean
        xs = [p[0] for p in ring]
        ys = [p[1] for p in ring]
        return sum(xs) / len(xs), sum(ys) / len(ys)
    a *= 0.5
    return cx / (6 * a), cy / (6 * a)


def best_ring(geom):
    """Largest polygon ring of a Polygon/MultiPolygon geometry."""
    if not geom:
        return None
    if geom["type"] == "Polygon":
        rings = geom["coordinates"]
    elif geom["type"] == "MultiPolygon":
        rings = max(geom["coordinates"], key=lambda p: len(p[0]))
    else:
        return None
    return rings[0] if rings and rings[0] else None


def load_existing(city: str) -> dict[str, dict]:
    """Already-fetched refs for `city`, keyed by name (for resumability)."""
    path = OUT / f"{city}.json"
    if not path.exists():
        return {}
    try:
        return {r["name"]: r for r in json.loads(path.read_text())}
    except Exception:
        return {}


def save(city: str, refs: list[dict]) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{city}.json").write_text(json.dumps(refs, indent=1))


# ---------------------------------------------------------------- Nominatim


def geocode(name: str, city: str, sleep_s: float = 1.1):
    """Resolve `name` to {"name","lat","lng} within the city bbox, or None.

    Uses Nominatim's bounded search; accepts any result type that lands
    inside the bbox (OSM tags neighborhoods as neighbourhood/suburb/quarter/
    city_district, but coverage varies).
    """
    lng_min, lat_min, lng_max, lat_max = BBOX[city]
    query = f"{name}, {CITY_SUFFIX[city]}" if city in CITY_SUFFIX else name
    params = {
        "q": query,
        "format": "jsonv2",
        "limit": "1",
        "bounded": "1",
        "viewbox": f"{lng_min},{lat_max},{lng_max},{lat_min}",
    }
    url = "https://nominatim.openstreetmap.org/search?" + urllib.parse.urlencode(params)
    time.sleep(sleep_s)  # Nominatim usage policy: <= 1 request/second
    try:
        results = get_json(url, timeout=30)
    except Exception as e:
        print(f"    [nominatim] {name!r}: ERROR {e}", flush=True)
        return None
    if not results:
        return None
    r = results[0]
    lat, lng = float(r["lat"]), float(r["lon"])
    if not (lng_min <= lng <= lng_max and lat_min <= lat <= lat_max):
        return None
    return {"name": name, "lat": round(lat, 5), "lng": round(lng, 5)}


def geocode_list(city: str, names: list[str]) -> list[dict]:
    existing = load_existing(city)
    refs = list(existing.values())
    todo = [n for n in names if n not in existing]
    print(f"  {city}: {len(existing)} cached, geocoding {len(todo)} names ...", flush=True)
    for i, name in enumerate(todo):
        hit = geocode(name, city)
        if hit:
            refs.append(hit)
            print(f"    ok   {name}", flush=True)
        else:
            print(f"    MISS {name}", flush=True)
        if (i + 1) % 20 == 0:
            save(city, refs)  # checkpoint so a crash keeps progress
    save(city, refs)
    return refs


# ------------------------------------------------------------------- cities


def fetch_nyc():
    """Official 2020 NTAs: polygons -> centroids, no geocoding needed."""
    fc = get_json("https://data.cityofnewyork.us/api/geospatial/9nt8-h7nd"
                  "?method=export&format=GeoJSON")
    refs, seen = [], set()
    for feat in fc.get("features", []):
        props = feat.get("properties") or {}
        name = str(props.get("ntaname") or "").strip()
        if not name or name in seen:
            continue
        ring = best_ring(feat.get("geometry"))
        if not ring or len(ring) < 3:
            continue
        lng, lat = centroid_of(ring)
        seen.add(name)
        refs.append({"name": name, "lat": round(lat, 5), "lng": round(lng, 5)})
    save("nyc", refs)
    print(f"  nyc: {len(refs)} neighborhoods (official NTAs)", flush=True)


def fetch_dc():
    """Official Neighborhood Clusters -> harvest NBH_NAMES -> geocode."""
    fc = get_json(
        "https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/"
        "Administrative_Other_Boundaries_WebMercator/MapServer/17/query"
        "?where=1%3D1&outFields=*&f=geojson")
    names, order = set(), []
    for feat in fc.get("features") or []:
        raw = (feat.get("properties") or {}).get("NBH_NAMES") or ""
        for part in str(raw).split(","):
            n = part.strip()
            if not n or len(n) < 3 or n in names:
                continue
            names.add(n)
            order.append(n)
    print(f"  dc: harvested {len(order)} distinct names from official clusters", flush=True)
    geocode_list("dc", order)


def main():
    fetch_nyc()
    fetch_dc()
    for city in ("chicago", "boston"):
        geocode_list(city, CURATED[city])
    print("done.", flush=True)


if __name__ == "__main__":
    main()