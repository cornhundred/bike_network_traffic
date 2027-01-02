"""Fetch bike-share trip data from public S3 buckets and build Celldega-ready tables.

Nine supported cities publish trip CSVs in public S3 buckets (monthly zips
or bare CSVs, for BIKETOWN) or, for the two Revolution BTS cities
(Los Angeles, Philadelphia), one zipped CSV per quarter from WordPress
uploads. This module wraps that with a tiny API:

>>> from bike_network_traffic import get_bike_data
>>> ds = get_bike_data("nyc", year=2026, month=3)        # one month
>>> ds = get_bike_data("boston", year=2025, month=[6, 7, 8])  # three months
>>> stations, transition_prob = ds.stations, ds.transition_prob

``stations`` is a canonical station table (``station_id``, ``station_name``, ``lat``,
``lng``) and ``transition_prob`` is a destination-probability matrix where columns
are origin stations and rows are destination stations (each column sums to 1.0).
Both can be fed directly to ``celldega.clust.Matrix`` and the
``BikeFlowMapWidget``.
"""

from __future__ import annotations

import logging
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from bike_network_traffic.bixi_urls import BIXI_ANNUAL_URLS
from bike_network_traffic.quarter_urls import (
    INDEGO_QUARTER_URLS,
    INDEGO_STATION_TABLE_URL,
    LA_QUARTER_URLS,
    LA_STATION_TABLE_URL,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "CITIES",
    "BikeData",
    "build_stations",
    "build_transition_prob",
    "get_bike_data",
    "list_available_months",
]

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# City registry
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _CitySpec:
    key: str
    label: str
    bucket_url: str  # listing endpoint, must end with '/'
    monthly_patterns: tuple[str, ...]  # tried in order; first that exists wins
    aliases: tuple[str, ...] = ()
    # Annual archives bundling a whole year's monthly CSVs (pre-2024 Citi
    # Bike: 2013-citibike-tripdata.zip ... 2023-citibike-tripdata.zip).
    # Fallback when no monthly archive exists for (year, month).
    annual_patterns: tuple[str, ...] = ()
    # Quarterly (Revolution BTS) cities publish one zipped CSV per quarter
    # from WordPress uploads with irregular filenames — exact URLs live in
    # ``quarter_urls.py`` — plus a station-table CSV (trip files carry
    # station *ids* only, so names come from the table). Monthly requests
    # download the quarter once and filter by start_time.
    quarterly: bool = False
    quarter_urls: dict[tuple[int, int], str] = field(default_factory=dict)
    station_table_url: str = ""
    # Socrata (City of Austin) cities query one dataset by month via SoQL
    # CSV export; station coordinates come from a kiosk-locations dataset.
    socrata: str = ""
    # CKAN (WPRDC / POGOH) cities resolve monthly/quarterly resources by
    # name through the CKAN API; station coordinates come from a separate
    # station-locations dataset. ``ckan_archive`` / ``ckan_station_archive``
    # hold the predecessor system's datasets (Healthy Ride, 2015-2022).
    ckan_trip: str = ""
    ckan_station: str = ""
    ckan_archive: str = ""
    ckan_station_archive: str = ""
    # Annual-zip cities (BIXI) publish one zip per year; exact URLs live
    # in ``bixi_urls.py`` (the upload path changes each era).
    annual_zip_urls: dict[int, str] = field(default_factory=dict)


CITIES: dict[str, _CitySpec] = {
    "boston": _CitySpec(
        key="boston",
        label="Bluebikes (Boston)",
        bucket_url="https://s3.amazonaws.com/hubway-data/",
        monthly_patterns=(
            "{year}{month:02d}-bluebikes-tripdata.csv.zip",
            "{year}{month:02d}-bluebikes-tripdata.zip",
            "{year}{month:02d}-hubway-tripdata.zip",
            # Bluebikes published 2026-09 as a bare .csv (no zip) — keep the
            # fallback last so zipped months are unaffected.
            "{year}{month:02d}-bluebikes-tripdata.csv",
        ),
        aliases=("bluebikes", "hubway"),
    ),
    "nyc": _CitySpec(
        key="nyc",
        label="Citi Bike (NYC)",
        bucket_url="https://s3.amazonaws.com/tripdata/",
        monthly_patterns=(
            "{year}{month:02d}-citibike-tripdata.csv.zip",
            "{year}{month:02d}-citibike-tripdata.zip",
            # Bare-CSV fallback (last: months with a zip never reach it).
            "{year}{month:02d}-citibike-tripdata.csv",
        ),
        aliases=("citibike", "new_york", "newyork"),
        # Pre-2024 Citi Bike published one annual zip per year holding every
        # month's CSV; monthly zips only start in 2024.
        annual_patterns=("{year}-citibike-tripdata.zip",),
    ),
    # Quarterly Revolution BTS cities. Both data pages share anonymized
    # trip data "with the public" and explicitly invite re-use/combining
    # ("Toss it, flip it, turn it inside out, combine it with your own or
    # someone else's data!"); no formal license or attribution requirement
    # is stated. Raw quarter files stay in the local trip cache only —
    # the HF dataset receives derived aggregates (OD counts, routes).
    "montreal": _CitySpec(
        key="montreal",
        label="BIXI (Montréal)",
        bucket_url="",
        # One zip per year (see bixi_urls.py). 2014-2021: per-month
        # OD_YYYY-MM.csv files joined to a Stations_YYYY.csv lookup;
        # 2022+: a single annual CSV with embedded names/coords and
        # epoch-millisecond timestamps. Monthly requests extract the
        # year's zip once (cached) and filter by start_time.
        monthly_patterns=(),
        aliases=("bixi", "mtl", "bixi_montreal"),
        annual_zip_urls=BIXI_ANNUAL_URLS,
    ),
    "philadelphia": _CitySpec(
        key="philadelphia",
        label="Indego (Philadelphia)",
        bucket_url="",  # quarterly WordPress uploads; see quarter_urls.py
        monthly_patterns=(),
        aliases=("indego", "philly", "phl"),
        quarterly=True,
        quarter_urls=INDEGO_QUARTER_URLS,
        station_table_url=INDEGO_STATION_TABLE_URL,
    ),
    "dc": _CitySpec(
        key="dc",
        label="Capital Bikeshare (DC)",
        bucket_url="https://s3.amazonaws.com/capitalbikeshare-data/",
        monthly_patterns=(
            "{year}{month:02d}-capitalbikeshare-tripdata.zip",
            "{year}{month:02d}-capitalbikeshare-tripdata.csv",
        ),
        aliases=("washington", "capitalbikeshare", "capital_bikeshare"),
    ),
    "pittsburgh": _CitySpec(
        key="pittsburgh",
        label="POGOH (Pittsburgh)",
        bucket_url="",
        # WPRDC (CKAN) datasets: monthly POGOH trip XLSX (May 2022+) and
        # quarterly Healthy Ride trip CSVs (2015 Q2 - 2022 Q2), plus
        # station-locations files for coordinates. Resources are resolved
        # by name through the CKAN API; monthly requests download the
        # month/quarter file once (cached) and filter by start_time.
        monthly_patterns=(),
        aliases=("pogoh", "pgh", "healthyride"),
        ckan_trip="pogoh-trip-data",
        ckan_station="station-locations",
        ckan_archive="healthyride-trip-data",
        ckan_station_archive="healthyride-stations",
    ),
    "columbus": _CitySpec(
        key="columbus",
        label="CoGo (Columbus)",
        bucket_url="https://s3.amazonaws.com/cogo-sys-data/",
        # Monthly zips 2018-02 .. 2025-02; the system shut down in Feb 2025
        # (last published month), so this is a frozen archive too.
        monthly_patterns=(
            "{year}{month:02d}-cogo-tripdata.zip",
            "{year}{month:02d}-cogo-tripdata.csv",
        ),
        aliases=("cogo", "columbus_oh"),
    ),
    # Quarterly Revolution BTS cities. Both data pages share anonymized
    # trip data "with the public" and explicitly invite re-use/combining
    # ("Toss it, flip it, turn it inside out, combine it with your own or
    # someone else's data!"); no formal license or attribution requirement
    # is stated. Raw quarter files stay in the local trip cache only —
    # the HF dataset receives derived aggregates (OD counts, routes).
    "chicago": _CitySpec(
        key="chicago",
        label="Divvy (Chicago)",
        bucket_url="https://divvy-tripdata.s3.amazonaws.com/",
        monthly_patterns=(
            "{year}{month:02d}-divvy-tripdata.zip",
            "{year}{month:02d}-divvy-tripdata.csv",
        ),
        aliases=("divvy",),
    ),
    "austin": _CitySpec(
        key="austin",
        label="MetroBike (Austin)",
        bucket_url="",
        # Socrata dataset tyfh-5r8s (Austin MetroBike Trips): one CSV
        # export per month via SoQL, queried by checkout_datetime.
        # Station coordinates come from the MetroBike Kiosk Locations
        # dataset (qd73-bsdg). Trips < 2 min and staff trips are already
        # excluded upstream; the service gap May 24 - Aug 11, 2026
        # simply has no months.
        monthly_patterns=(),
        aliases=("metrobike", "atx", "capmetro"),
        socrata="tyfh-5r8s",
    ),
    "portland": _CitySpec(
        key="portland",
        label="BIKETOWN (Portland)",
        bucket_url="https://s3.amazonaws.com/biketown-tripdata-public/",
        # Bare CSVs named YYYY_MM.csv (not zips). The archive is frozen:
        # the bucket's last file is 2020_08.csv; trip data has not been
        # published as CSVs since. BIKETOWN is PBOT's program, operated
        # by Lyft; post-2020 data is shared only as aggregated quarterly
        # MDS metrics via PBOT's Ride Report dashboard
        # (public.ridereport.com/pdx, © Ride Report, no public license),
        # so it must NOT be ingested here. Attribution + the rules for
        # any manually added Portland CSVs live in DATA_SOURCES.md.
        monthly_patterns=("{year}_{month:02d}.csv",),
        aliases=("biketown", "pdx"),
    ),
    "baywheels": _CitySpec(
        key="baywheels",
        label="Bay Wheels (SF Bay Area)",
        bucket_url="https://s3.amazonaws.com/baywheels-data/",
        monthly_patterns=(
            "{year}{month:02d}-baywheels-tripdata.csv.zip",
            "{year}{month:02d}-baywheels-tripdata.zip",
            # Pre-rebrand Ford GoBike (2018-01 .. 2019-04) and the one-off
            # 2026-09 lyftbikes file; 2022-11 was published with a typo'd
            # "baywheeels" stem. Bare-CSV fallback last, as elsewhere.
            "{year}{month:02d}-fordgobike-tripdata.csv.zip",
            "{year}{month:02d}-lyftbikes-tripdata.zip",
            "{year}{month:02d}-baywheeels-tripdata.csv.zip",
            "{year}{month:02d}-baywheels-tripdata.csv",
        ),
        aliases=("bay_wheels", "san_francisco", "sf", "fordgobike", "ford_go_bike"),
        # NOTE: 2017 is a single annual CSV inside 2017-fordgobike-
        # tripdata.csv.zip (not month-addressable), so monthly coverage
        # starts 2018-01 and no annual_patterns fallback is wired up.
    ),
    "losangeles": _CitySpec(
        key="losangeles",
        label="Metro Bike Share (Los Angeles)",
        bucket_url="",  # quarterly WordPress uploads; see quarter_urls.py
        monthly_patterns=(),
        aliases=("la", "metro", "metro_bike_share", "los_angeles"),
        quarterly=True,
        quarter_urls=LA_QUARTER_URLS,
        station_table_url=LA_STATION_TABLE_URL,
    ),
}


def _resolve_city(city: str) -> _CitySpec:
    key = city.strip().lower().replace("-", "_")
    if key in CITIES:
        return CITIES[key]
    for spec in CITIES.values():
        if key in spec.aliases:
            return spec
    raise ValueError(
        f"Unknown city {city!r}. Choose one of: {sorted(CITIES)} "
        f"(aliases: {sorted(a for s in CITIES.values() for a in s.aliases)})."
    )


# ---------------------------------------------------------------------------
# S3 listing + download
# ---------------------------------------------------------------------------

_KEY_RE = re.compile(r"<Key>([^<]+)</Key>")
_USER_AGENT = "bike_network_traffic/0.1 (+https://github.com/broadinstitute/celldega)"


def _http_get(url: str, timeout: float = 60.0) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def _list_bucket_keys(bucket_url: str) -> list[str]:
    """List all keys in an S3 bucket via its public ``?list-type=2`` paginated endpoint."""
    keys: list[str] = []
    token: str | None = None
    while True:
        url = bucket_url + "?list-type=2"
        if token is not None:
            url += "&continuation-token=" + urllib.parse.quote(token)
        body = _http_get(url).decode("utf-8", errors="replace")
        keys.extend(_KEY_RE.findall(body))
        truncated = "<IsTruncated>true</IsTruncated>" in body
        if not truncated:
            break
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", body)
        if not m:
            break
        token = m.group(1)
    return keys


# Match e.g. '202603' anywhere in a key (year 2010-2099, month 01-12).
_YYYYMM_RE = re.compile(r"(?<!\d)(20\d{2})(0[1-9]|1[0-2])(?!\d)")
# BIKETOWN's bare CSVs are named 'YYYY_MM.csv' instead (e.g. '2019_03.csv').
_YYYY_MM_RE = re.compile(r"(?<!\d)(20\d{2})_(0[1-9]|1[0-2])(?!\d)")


def _range_get(url: str, byte_range: str, timeout: float = 60.0) -> bytes:
    """GET ``url`` with an HTTP ``Range`` header; require a 206 response."""
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT, "Range": byte_range})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 206:
            raise ValueError(f"{url}: expected 206 for Range {byte_range}, got {resp.status}")
        return resp.read()


def _zip_namelist_via_range(url: str) -> list[str]:
    """List a remote zip's entry names using only two HTTP Range requests.

    Reads the End-Of-Central-Directory record from the file's tail, then the
    central directory itself — never the (up to ~1.6 GB) archive body. This is
    how annual archives are probed for their monthly CSVs without downloading.
    """
    import struct

    tail = _range_get(url, "bytes=-65557")
    idx = tail.rfind(b"PK\x05\x06")
    if idx < 0 or idx + 22 > len(tail):
        raise ValueError(f"{url}: End-Of-Central-Directory record not found")
    cd_size, cd_offset = struct.unpack_from("<II", tail, idx + 12)
    cd = _range_get(url, f"bytes={cd_offset}-{cd_offset + cd_size - 1}")
    names: list[str] = []
    pos = 0
    while pos + 46 <= len(cd) and cd[pos : pos + 4] == b"PK\x01\x02":
        name_len, extra_len, comment_len = struct.unpack_from("<HHH", cd, pos + 28)
        name_start = pos + 46
        names.append(cd[name_start : name_start + name_len].decode("utf-8", errors="replace"))
        pos = name_start + name_len + extra_len + comment_len
    return names


def _annual_months(spec: _CitySpec) -> set[tuple[int, int]]:
    """Months inside ``spec``'s annual archives, probed via Range requests."""
    import datetime

    found: set[tuple[int, int]] = set()
    for year in range(2010, datetime.date.today().year + 1):
        for pattern in spec.annual_patterns:
            url = spec.bucket_url + pattern.format(year=year)
            try:
                for name in _zip_namelist_via_range(url):
                    m = _YYYYMM_RE.search(name.rsplit("/", 1)[-1])
                    if m:
                        found.add((int(m.group(1)), int(m.group(2))))
                break  # first annual pattern that exists wins
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    continue
                raise
            except (ValueError, urllib.error.URLError):
                continue
    return found


def list_available_months(city: str) -> list[tuple[int, int]]:
    """Return a sorted list of ``(year, month)`` tuples present in ``city``'s bucket.

    Monthly archives are found from the bucket listing; months bundled inside
    annual archives (pre-2024 Citi Bike) are found by probing each annual zip's
    central directory over HTTP Range requests. Quarterly cities (LA Metro,
    Indego) expand each quarter key into its three months.
    """
    spec = _resolve_city(city)
    if spec.socrata:
        return _socrata_months(spec)
    if spec.ckan_trip:
        return _ckan_months(spec)
    if spec.annual_zip_urls:
        return _bixi_months(spec)
    if spec.quarterly:
        months: list[tuple[int, int]] = []
        for y, q in sorted(spec.quarter_urls):
            months.extend([(y, 3 * q - 2), (y, 3 * q - 1), (y, 3 * q)])
        return months
    keys = _list_bucket_keys(spec.bucket_url)
    found: set[tuple[int, int]] = set()
    for k in keys:
        # Skip Jersey City "JC-" satellite files in NYC bucket (separate system).
        base = k.split("/")[-1]
        if base.startswith("JC-") or base.startswith("__MACOSX"):
            continue
        m = _YYYYMM_RE.search(base) or _YYYY_MM_RE.search(base)
        if m:
            found.add((int(m.group(1)), int(m.group(2))))
    if spec.annual_patterns:
        found |= _annual_months(spec)
    return sorted(found)


def _default_cache_dir() -> Path:
    env = os.environ.get("BIKE_NETWORK_TRAFFIC_CACHE")
    if env:
        return Path(env).expanduser()
    return Path.home() / ".cache" / "bike_network_traffic"


def _download_with_progress(url: str, dest: Path, *, progress: bool) -> None:
    """Stream ``url`` to ``dest.tmp`` then atomically rename. Skips if dest exists."""
    if dest.exists():
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    with urllib.request.urlopen(req, timeout=300) as resp:
        total = int(resp.headers.get("Content-Length") or 0)
        chunk = 1 << 20  # 1 MiB
        read = 0
        with open(tmp, "wb") as f:
            while True:
                buf = resp.read(chunk)
                if not buf:
                    break
                f.write(buf)
                read += len(buf)
                if progress and total:
                    pct = 100.0 * read / total
                    print(
                        f"  {dest.name}: {read / 1e6:6.1f} / {total / 1e6:6.1f} MB ({pct:5.1f}%)",
                        end="\r",
                        flush=True,
                    )
        if progress and total:
            print()
    tmp.replace(dest)


def _try_download_month(
    spec: _CitySpec, year: int, month: int, cache_dir: Path, *, progress: bool
) -> Path:
    """Try each filename pattern for (year, month); return the cached archive path.

    The archive is normally a zip, but some months are published as a bare
    ``.csv`` (e.g. Bluebikes 2026-09) — :func:`_extract_csvs` handles both.
    """
    last_err: Exception | None = None
    for pattern in spec.monthly_patterns:
        key = pattern.format(year=year, month=month)
        url = spec.bucket_url + key
        dest = cache_dir / spec.key / key
        if dest.exists():
            return dest
        try:
            if progress:
                print(f"Downloading {url}")
            _download_with_progress(url, dest, progress=progress)
            return dest
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code == 404:
                continue
            raise
    raise FileNotFoundError(
        f"No archive found for {spec.label} {year}-{month:02d} "
        f"(tried {[p.format(year=year, month=month) for p in spec.monthly_patterns]}). "
        f"Use list_available_months({spec.key!r}) to see what's published."
    ) from last_err


def _extract_csvs(archive_path: Path) -> list[Path]:
    """Extract any CSVs in ``archive_path`` next to it (cached) and return their paths.

    Bare-``.csv`` archives (months published without a zip, e.g. Bluebikes
    2026-09) are returned as-is — the cached file *is* the CSV. Annual Citi
    Bike archives nest the monthly archives inside the year zip (2020-2023
    bundle one ``YYYYMM-citibike-tripdata.zip`` per month), so nested zips
    are extracted one level deep and their CSVs collected too. CoGo's
    2019-06..08 zips ship the trip CSV with *no* extension (member
    ``201906-cogo-tripdata``); extensionless members whose name contains
    "tripdata" are extracted as ``<name>.csv``.
    """
    if not zipfile.is_zipfile(archive_path):
        if archive_path.suffix.lower() == ".csv":
            return [archive_path]
        raise ValueError(f"trip archive is neither a zip nor a CSV file: {archive_path}")
    zip_path = archive_path
    out_dir = zip_path.with_suffix("")  # drop trailing .zip
    if out_dir.suffix == ".csv":  # ".csv.zip" -> strip the .csv too so each archive owns a folder
        out_dir = out_dir.with_suffix("")
    out_dir = out_dir.parent / (out_dir.name + "_extracted")
    # Re-extract when a previous run left an empty _extracted dir (e.g. the
    # extensionless-CSV months above, which extracted nothing before).
    if not out_dir.exists() or not any(out_dir.glob("*.csv")):
        out_dir.mkdir(parents=True, exist_ok=True)

        def _write_csvs(zf: zipfile.ZipFile, dest_dir: Path) -> list[Path]:
            """Write every CSV in ``zf`` into ``dest_dir``; return nested zip paths."""
            nested: list[Path] = []
            for name in zf.namelist():
                base = os.path.basename(name)
                # Skip MACOSX resource forks and directories.
                if not base or name.startswith("__MACOSX/") or base.startswith("._"):
                    continue
                if name.lower().endswith(".csv"):
                    dest = dest_dir / base
                elif name.lower().endswith(".zip"):
                    nested.append(dest_dir / base)
                    with zf.open(name) as src, open(dest_dir / base, "wb") as dst:
                        dst.write(src.read())
                    continue
                elif "." not in base and "tripdata" in base.lower():
                    # Extensionless trip CSV (CoGo 2019-06..08).
                    dest = dest_dir / (base + ".csv")
                else:
                    continue
                with zf.open(name) as src, open(dest, "wb") as dst:
                    dst.write(src.read())
            return nested

        with zipfile.ZipFile(zip_path) as zf:
            nested = _write_csvs(zf, out_dir)
        for inner in nested:
            if zipfile.is_zipfile(inner):
                with zipfile.ZipFile(inner) as zf:
                    _write_csvs(zf, out_dir)
    return sorted(out_dir.glob("*.csv"))


def _requests_get(url: str, timeout: float = 120.0, *, stream: bool = False):
    """GET via ``requests`` (certifi bundle; urllib fails Socrata TLS locally)."""
    import requests

    resp = requests.get(url, timeout=timeout, headers={"User-Agent": _USER_AGENT}, stream=stream)
    resp.raise_for_status()
    return resp


def _download_url_to(url: str, dest: Path, *, progress: bool) -> None:
    """Stream ``url`` to ``dest`` (skips if present), atomically via .part."""
    if dest.exists():
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with _requests_get(url, timeout=300, stream=True) as resp:
        total = int(resp.headers.get("Content-Length") or 0)
        read = 0
        with open(tmp, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                if not chunk:
                    continue
                f.write(chunk)
                read += len(chunk)
                if progress and total:
                    print(
                        f"  {dest.name}: {read / 1e6:6.1f} / {total / 1e6:6.1f} MB",
                        end="\r",
                        flush=True,
                    )
        if progress:
            print()
    tmp.replace(dest)


def _month_bounds(year: int, month: int) -> tuple[str, str]:
    """ISO bounds for a calendar month (for SoQL ``between`` queries)."""
    import calendar

    return (
        f"{year:04d}-{month:02d}-01T00:00:00",
        f"{year:04d}-{month:02d}-{calendar.monthrange(year, month)[1]:02d}T23:59:59",
    )


def _download_socrata_csvs(
    spec: _CitySpec, year: int, month: int, cache_dir: Path, *, progress: bool
) -> list[Path]:
    """One month's CSV from a Socrata dataset (Austin MetroBike Trips).

    The SoQL ``$where`` on ``checkout_datetime`` returns exactly the
    month's rows (the dataset's ``month``/``year`` columns agree), so no
    post-filter is needed; ``get_bike_data`` still applies
    ``_restrict_to_months`` as a belt-and-braces check.
    """
    import urllib.parse

    lo, hi = _month_bounds(year, month)
    # Socrata defaults to 1000 rows; months run to tens of thousands.
    query = (
        f"$where=checkout_datetime between '{lo}' and '{hi}'&$order=checkout_datetime&$limit=50000"
    )
    encoded = urllib.parse.quote(query, safe="$=&'")
    url = f"https://data.austintexas.gov/resource/{spec.socrata}.csv?{encoded}"
    dest = cache_dir / spec.key / f"{year:04d}-{month:02d}.csv"
    if progress:
        print(f"Downloading {url}")
    _download_url_to(url, dest, progress=progress)
    return [dest]


def _socrata_months(spec: _CitySpec) -> list[tuple[int, int]]:
    """Published months via SoQL distinct (year, month) — gaps surface."""
    url = (
        f"https://data.austintexas.gov/resource/{spec.socrata}.json"
        "?$select=year,month&$group=year,month&$order=year,month&$limit=1000"
    )
    rows = _requests_get(url, timeout=60).json()
    months = []
    for row in rows:
        try:
            months.append((int(row["year"]), int(row["month"])))
        except (KeyError, TypeError, ValueError):
            continue
    return sorted(months)


_CKAN_BASE = "https://data.wprdc.org/api/3/action"


def _ckan_package(dataset_id: str) -> dict:
    """CKAN ``package_show`` for ``dataset_id`` (resources with URLs)."""
    data = _requests_get(f"{_CKAN_BASE}/package_show?id={dataset_id}", timeout=60).json()
    if not data.get("success"):
        raise FileNotFoundError(f"CKAN package {dataset_id!r} not found")
    return data["result"]


def _ckan_resource_by_name(dataset_id: str, wanted: str) -> dict:
    """The resource of ``dataset_id`` whose name contains ``wanted``."""
    for res in _ckan_package(dataset_id)["resources"]:
        if wanted.lower() in res.get("name", "").lower():
            return res
    raise FileNotFoundError(f"no resource named *{wanted}* in CKAN dataset {dataset_id!r}")


def _download_ckan_csvs(
    spec: _CitySpec, year: int, month: int, cache_dir: Path, *, progress: bool
) -> list[Path]:
    """One month's trip file from WPRDC (POGOH monthly XLSX / Healthy Ride CSV).

    Monthly POGOH files are named "POGOH Trip Data - {Month} {Year}";
    Healthy Ride files are quarterly "Healthy Ride Rentals - {Year} Q{n}"
    and cover three months (``get_bike_data`` filters by start_time).
    """
    import calendar

    if year >= 2022 and month >= 5:
        res = _ckan_resource_by_name(spec.ckan_trip, f"{calendar.month_name[month]} {year}")
    else:
        res = _ckan_resource_by_name(spec.ckan_archive, f"{year} Q{(month - 1) // 3 + 1}")
    dest = cache_dir / spec.key / Path(res["url"]).name
    if progress:
        print(f"Downloading {res['url']}")
    _download_url_to(res["url"], dest, progress=progress)
    return [dest]


def _ckan_months(spec: _CitySpec) -> list[tuple[int, int]]:
    """Published months from CKAN resource names (quarters expand to 3)."""
    import calendar

    found: set[tuple[int, int]] = set()
    for pkg_id in (spec.ckan_trip, spec.ckan_archive):
        if not pkg_id:
            continue
        for res in _ckan_package(pkg_id)["resources"]:
            name = res.get("name", "")
            for mon_name in calendar.month_name[1:]:
                if mon_name.lower() in name.lower():
                    y = next((int(t) for t in name.split() if t.isdigit() and len(t) == 4), None)
                    if y:
                        found.add((y, list(calendar.month_name).index(mon_name)))
                    break
            else:
                m = re.search(r"(\d{4})\s+Q([1-4])", name)
                if m:
                    y, q = int(m.group(1)), int(m.group(2))
                    found.update((y, 3 * q - 2 + d) for d in range(3))
    return sorted(found)


def _download_bixi_csvs(
    spec: _CitySpec, year: int, month: int, cache_dir: Path, *, progress: bool
) -> list[Path]:
    """Trip CSV(s) for (year, month) from the year's BIXI zip (cached).

    2014-2021 zips hold per-month ``OD_YYYY-MM.csv`` files; 2022+ hold a
    single annual CSV (``get_bike_data`` filters it by start_time).
    """
    url = spec.annual_zip_urls.get(year)
    if url is None:
        raise FileNotFoundError(
            f"No BIXI annual archive for {year} (published: {sorted(spec.annual_zip_urls)})."
        )
    dest = cache_dir / spec.key / f"{year}.zip"
    if progress:
        print(f"Downloading {url}")
    _download_url_to(url, dest, progress=progress)
    csvs = _extract_csvs(dest)
    if year <= 2021:
        hits = [p for p in csvs if p.name == f"OD_{year:04d}-{month:02d}.csv"]
        if not hits:
            raise FileNotFoundError(f"BIXI {year} zip has no OD_{year:04d}-{month:02d}.csv")
        return hits
    return [p for p in csvs if "Stations" not in p.name] or csvs


def _bixi_months(spec: _CitySpec) -> list[tuple[int, int]]:
    """Published months: legacy years probed via zip namelists; modern
    years from the month list encoded in the filename (else 1-12)."""
    found: set[tuple[int, int]] = set()
    for year, url in sorted(spec.annual_zip_urls.items()):
        if year <= 2021:
            try:
                for name in _zip_namelist_via_range(url):
                    m = re.search(r"OD_(\d{4})-(\d{2})\.csv$", name)
                    if m:
                        found.add((int(m.group(1)), int(m.group(2))))
            except (ValueError, urllib.error.URLError, urllib.error.HTTPError):
                continue
        else:
            tail = url.rsplit("_", 1)[-1].removesuffix(".zip")
            if tail.isdigit() and len(tail) % 2 == 0:
                found.update((year, int(tail[i : i + 2])) for i in range(0, len(tail), 2))
            else:
                found.update((year, m) for m in range(1, 13))
    return sorted(found)


def _download_quarter_csvs(
    spec: _CitySpec, year: int, quarter: int, cache_dir: Path, *, progress: bool
) -> list[Path]:
    """Extract the CSV(s) from a quarterly archive (LA Metro / Indego).

    The quarter's exact URL comes from ``spec.quarter_urls`` (WordPress
    upload paths are irregular — see ``quarter_urls.py``); the zip is
    cached once per quarter under ``<cache>/<city>/quarters/``.
    """
    url = spec.quarter_urls.get((year, quarter))
    if url is None:
        raise FileNotFoundError(
            f"No quarterly archive for {spec.label} {year} Q{quarter} "
            f"(quarters published: {sorted(spec.quarter_urls)})."
        )
    dest = cache_dir / spec.key / "quarters" / f"{year}Q{quarter}.zip"
    if progress:
        print(f"Downloading {url}")
    _download_with_progress(url, dest, progress=progress)
    # Some quarter zips also bundle a station-table CSV (LA 2021-Q1..Q3:
    # metro-bike-share-stations-*.csv, headerless). Keep only trip files —
    # their first line carries a ``start_time`` header.
    csvs = _extract_csvs(dest)
    trips = [p for p in csvs if _looks_like_trip_csv(p)]
    return trips or csvs


def _looks_like_trip_csv(path: Path) -> bool:
    """True when ``path``'s first line is a trip-file header (has start_time)."""
    try:
        with open(path, "rb") as f:
            return b"start_time" in f.readline().lower()
    except OSError:
        return False


def _download_month_csvs(
    spec: _CitySpec, year: int, month: int, cache_dir: Path, *, progress: bool
) -> list[Path]:
    """Return the CSV path(s) for (year, month), downloading as needed.

    Monthly archives first; if none exists and the city publishes annual
    archives (pre-2024 Citi Bike), the annual zip is downloaded once (cached
    for the whole year) and only the CSV(s) named for this month are kept.
    Quarterly cities return the whole quarter's CSV(s); callers filter to
    the requested month by ``start_time`` (see :func:`get_bike_data`).
    """
    if spec.socrata:
        return _download_socrata_csvs(spec, year, month, cache_dir, progress=progress)
    if spec.ckan_trip:
        return _download_ckan_csvs(spec, year, month, cache_dir, progress=progress)
    if spec.annual_zip_urls:
        return _download_bixi_csvs(spec, year, month, cache_dir, progress=progress)
    if spec.quarterly:
        return _download_quarter_csvs(
            spec, year, (month - 1) // 3 + 1, cache_dir, progress=progress
        )
    try:
        archive = _try_download_month(spec, year, month, cache_dir, progress=progress)
        return _extract_csvs(archive)
    except FileNotFoundError:
        if not spec.annual_patterns:
            raise
    last_err: Exception | None = None
    for pattern in spec.annual_patterns:
        key = pattern.format(year=year)
        dest = cache_dir / spec.key / key
        try:
            if progress:
                print(
                    f"Downloading annual archive {spec.bucket_url + key} (contains {year}-{month:02d})"
                )
            _download_with_progress(spec.bucket_url + key, dest, progress=progress)
            hits = [p for p in _extract_csvs(dest) if f"{year}{month:02d}" in p.name]
            if hits:
                return hits
            last_err = FileNotFoundError(
                f"no CSV named for {year}{month:02d} inside annual archive {key}"
            )
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code == 404:
                continue
            raise
    raise FileNotFoundError(
        f"No archive found for {spec.label} {year}-{month:02d} "
        f"(monthly patterns {[p.format(year=year, month=month) for p in spec.monthly_patterns]}"
        f" and annual patterns {[p.format(year=year) for p in spec.annual_patterns]})."
        f" Use list_available_months({spec.key!r}) to see what's published."
    ) from last_err


# ---------------------------------------------------------------------------
# Trip CSV -> normalized DataFrame
# ---------------------------------------------------------------------------

# Columns we always want, post-normalization.
_TRIP_COLUMNS = (
    "start_station_id",
    "start_station_name",
    "start_lat",
    "start_lng",
    "end_station_id",
    "end_station_name",
    "end_lat",
    "end_lng",
)

# Optional timestamp columns, preserved when the source CSVs carry them so
# downstream tools can replay the *actual* timeline of rides (see
# ``bike_network_traffic.rides``). Most vendors ship ``started_at``/
# ``ended_at``; older files used ``starttime``/``stoptime`` (DC),
# ``start_time``/``end_time`` (Bay Wheels 2018-2019), or
# ``Start Time and Date``/``Stop Time and Date`` (CoGo pre-2020).
# Whichever is present is normalized to ``start_time``/``end_time``
# (parsed datetimes).
_TRIP_START_TIME_CANDIDATES = (
    "started_at",
    "start_time",
    "starttime",
    "start time",
    "start time and date",
)
_TRIP_END_TIME_CANDIDATES = (
    "ended_at",
    "end_time",
    "stoptime",
    "end time",
    "stop time",
    "stop time and date",
)

# Map legacy column names (pre-2020 NYC/Boston, pre-2018 DC) onto the modern schema.
# Keys are matched case-insensitively: early Citi Bike CSVs use Title Case
# headers ("Start Station ID", "Start Station Latitude", ...), later ones
# lowercase ("start station id"), and the modern files use snake_case.
_LEGACY_RENAME = {
    "start station id": "start_station_id",
    "start station name": "start_station_name",
    "start station latitude": "start_lat",
    "start station longitude": "start_lng",
    "end station id": "end_station_id",
    "end station name": "end_station_name",
    "end station latitude": "end_lat",
    "end station longitude": "end_lng",
    # Some older Divvy files use these:
    "from_station_id": "start_station_id",
    "from_station_name": "start_station_name",
    "to_station_id": "end_station_id",
    "to_station_name": "end_station_name",
    # Bay Wheels legacy (2018-2019 Ford GoBike): snake_case lat/lng.
    "start_station_latitude": "start_lat",
    "start_station_longitude": "start_lng",
    "end_station_latitude": "end_lat",
    "end_station_longitude": "end_lng",
    # CoGo legacy (pre-2020): Title Case, abbreviated Lat/Long, Stop for end.
    "start station lat": "start_lat",
    "start station long": "start_lng",
    "stop station id": "end_station_id",
    "stop station name": "end_station_name",
    "stop station lat": "end_lat",
    "stop station long": "end_lng",
}
_LEGACY_RENAME_LC = {k.lower(): v for k, v in _LEGACY_RENAME.items()}


def _read_biketown_csv(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize a pre-Lyft BIKETOWN CSV (``StartHub``/``StartDate`` schema).

    BIKETOWN's frozen archive (2016-07 .. 2020-08) predates the Lyft/Motivate
    schema: hubs are named but have no station IDs, and timestamps are split
    into separate date + time columns. Station IDs are synthesized from the
    hub names (sorted, 1-based — stable across months), and date+time are
    merged into ``start_time``/``end_time``. Trips with a blank hub keep a
    NaN name/id, so ``build_stations``/``build_transition_prob`` drop them
    exactly as they drop null-station trips elsewhere. Some months spell
    the coordinate headers ``Start_Latitude`` instead of ``StartLatitude``
    (2019-06..08), so columns are resolved by normalized name.
    """
    import pandas as pd

    def _col(*names: str) -> str:
        want = {n.lower().replace("_", "").replace(" ", "") for n in names}
        for c in df.columns:
            if str(c).lower().replace("_", "").replace(" ", "") in want:
                return c
        raise KeyError(names[0])

    def _combine(date_col: str, time_col: str) -> pd.Series:
        return pd.to_datetime(
            df[date_col].astype(str) + " " + df[time_col].astype(str), errors="coerce"
        )

    out = pd.DataFrame(
        {
            "start_station_name": df[_col("StartHub")],
            "start_lat": pd.to_numeric(df[_col("StartLatitude")], errors="coerce"),
            "start_lng": pd.to_numeric(df[_col("StartLongitude")], errors="coerce"),
            "end_station_name": df[_col("EndHub")],
            "end_lat": pd.to_numeric(df[_col("EndLatitude")], errors="coerce"),
            "end_lng": pd.to_numeric(df[_col("EndLongitude")], errors="coerce"),
            "start_time": _combine(_col("StartDate"), _col("StartTime")),
            "end_time": _combine(_col("EndDate"), _col("EndTime")),
        }
    )
    names = sorted(
        {
            str(n)
            for n in pd.concat([out["start_station_name"], out["end_station_name"]]).dropna()
            if str(n).strip()
        }
    )
    id_map = {name: i + 1 for i, name in enumerate(names)}
    out["start_station_id"] = out["start_station_name"].map(id_map)
    out["end_station_id"] = out["end_station_name"].map(id_map)
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]]


def _parse_station_table(path: Path) -> dict[int, str]:
    """``{station_id: station_name}`` from a Revolution BTS station table.

    LA's table is ``Kiosk ID``/``Kiosk Name`` (with a Windows-1252 byte in
    a region label, so fall back to cp1252); Indego's is
    ``Station_ID``/``Station_Name`` (no coordinates — trip files embed
    them). Only ids + names are needed here.
    """
    import pandas as pd

    try:
        table = pd.read_csv(path, encoding="utf-8", low_memory=False)
    except UnicodeDecodeError:
        table = pd.read_csv(path, encoding="cp1252", low_memory=False)
    cols = {str(c).strip().lower(): c for c in table.columns}
    id_col = cols.get("kiosk id") or cols.get("station_id")
    name_col = cols.get("kiosk name") or cols.get("station_name")
    if id_col is None or name_col is None:
        raise ValueError(f"{path.name}: unrecognized station table columns {list(table.columns)}")
    out: dict[int, str] = {}
    for sid, name in zip(table[id_col], table[name_col], strict=True):
        try:
            out[int(sid)] = str(name)
        except (TypeError, ValueError):
            continue  # NaN id or unparseable row
    return out


def _load_station_names(spec: _CitySpec, cache_dir: Path) -> dict[int, str]:
    """Station id → name map, downloading the station table once (cached)."""
    if not spec.station_table_url:
        return {}
    dest = cache_dir / spec.key / "station_table.csv"
    if not dest.exists():
        _download_with_progress(spec.station_table_url, dest, progress=False)
    return _parse_station_table(dest)


def _read_quarterly_csv(df: pd.DataFrame, station_names: dict[int, str]) -> pd.DataFrame:
    """Normalize a Revolution BTS quarterly CSV (LA Metro / Indego).

    Verified against real files (LA 2016-Q3 and 2026-Q1, Indego 2015-Q2
    and 2026-Q1): one schema throughout — ``trip_id, duration,
    start_time, end_time, start_station[_id], start_lat, start_lon,
    end_station[_id], end_lat, end_lon, bike_id, plan_duration,
    trip_route_category, passholder_type[, bike_type]``. Trip files carry
    station *ids* only; names come from the station table (ids missing
    from it fall back to ``"Station <id>"``). Timestamps are local
    (``M/D/YYYY H:MM``, America/Los_Angeles / America/New_York) and are
    kept as naive wall clock, like every other city here. Trips with a
    NaN endpoint coordinate are dropped: that is the staff-only
    ``Virtual Station`` (id 3000), whose remote check-ins have no
    location and are not station-to-station trips.
    """
    import pandas as pd

    sid_col = "start_station" if "start_station" in df.columns else "start_station_id"
    eid_col = "end_station" if "end_station" in df.columns else "end_station_id"

    def _names(ids: pd.Series) -> pd.Series:
        return ids.map(
            lambda v: (
                station_names.get(int(v), f"Station {int(v)}") if pd.notna(v) else float("nan")
            )
        )

    out = pd.DataFrame(
        {
            "start_station_id": pd.to_numeric(df[sid_col], errors="coerce"),
            "start_station_name": _names(pd.to_numeric(df[sid_col], errors="coerce")),
            "start_lat": pd.to_numeric(df["start_lat"], errors="coerce"),
            "start_lng": pd.to_numeric(df["start_lon"], errors="coerce"),
            "end_station_id": pd.to_numeric(df[eid_col], errors="coerce"),
            "end_station_name": _names(pd.to_numeric(df[eid_col], errors="coerce")),
            "end_lat": pd.to_numeric(df["end_lat"], errors="coerce"),
            "end_lng": pd.to_numeric(df["end_lon"], errors="coerce"),
            # Mixed formats across eras: "1/1/2026 0:00" vs "4/23/15 7:44".
            "start_time": pd.to_datetime(df["start_time"], errors="coerce", format="mixed"),
            "end_time": pd.to_datetime(df["end_time"], errors="coerce", format="mixed"),
        }
    )
    out = out.dropna(subset=["start_lat", "start_lng", "end_lat", "end_lng"])
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]].reset_index(drop=True)


def _restrict_to_months(trips: pd.DataFrame, year: int, months: tuple[int, ...]) -> pd.DataFrame:
    """Keep only trips whose ``start_time`` falls in ``(year, months)``.

    Quarterly files hold three months; ``get_bike_data`` reads the quarter
    once and applies this so a month request never leaks its neighbors.
    """
    if trips.empty or "start_time" not in trips.columns:
        return trips
    mask = (trips["start_time"].dt.year == year) & (trips["start_time"].dt.month.isin(months))
    return trips[mask].reset_index(drop=True)


_POINT_RE = re.compile(r"POINT\s*\(\s*(-?[\d.]+)\s+(-?[\d.]+)\s*\)")
_PAIR_RE = re.compile(r"^\s*(-?[\d.]+)\s*,\s*(-?[\d.]+)\s*$")


def _parse_point_coords(values: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Split station-location strings into ``(lng, lat)`` Series.

    Two shapes occur in CoGo 2018-03..2020-03: WKT ``POINT (lng lat)``
    and a bare ``"lat,lng"`` pair (lat first). Unparseable entries become
    NaN (dropped downstream like any other missing coordinate)."""
    import pandas as pd

    lng = pd.Series(pd.NA, index=values.index, dtype="Float64")
    lat = pd.Series(pd.NA, index=values.index, dtype="Float64")
    for i, v in enumerate(values):
        m = _POINT_RE.search(str(v))
        if m:
            lng.iloc[i] = float(m.group(1))
            lat.iloc[i] = float(m.group(2))
            continue
        m = _PAIR_RE.match(str(v))
        if m:
            lat.iloc[i] = float(m.group(1))
            lng.iloc[i] = float(m.group(2))
    return lng.astype(float), lat.astype(float)


# --- Phase 2 adapters: Austin (Socrata), POGOH (CKAN), BIXI (annual zips) ---


def _load_kiosk_coords(spec: _CitySpec, cache_dir: Path) -> dict[str, tuple[float, float]]:
    """``{kiosk_name_lower: (lat, lng)}`` from CapMetro's station layer.

    The trip CSV's ``checkout_kiosk_id`` values (10001-style) match no
    published station table, and the Socrata kiosk-locations dataset is
    a stale 2021 snapshot with legacy ids/names. CapMetro's current
    ``MetroBikeshare_Stations`` FeatureServer uses the same station
    names as the trip files (76/80 exact matches in 2026-01), so the
    join is by name. Downloaded once (cached as JSON); stations closed
    since the snapshot simply miss the join and drop from the stations
    table (their OD flows still count, like any missing-coord trip).
    """
    import json

    dest = cache_dir / spec.key / "kiosk_locations.json"
    if dest.exists():
        return {str(k): tuple(v) for k, v in json.loads(dest.read_text(encoding="utf-8")).items()}
    base = (
        "https://services6.arcgis.com/RXwE6Rr6OxsElADd/arcgis/rest/services/"
        "MetroBikeshare_Stations_11242025/FeatureServer/0/query"
    )
    out: dict[str, tuple[float, float]] = {}
    offset = 0
    while True:
        url = (
            base + f"?where=1%3D1&outFields=Name,Latitude,Longitude"
            f"&returnGeometry=false&f=json&resultRecordCount=2000&resultOffset={offset}"
        )
        feats = _requests_get(url, timeout=60).json().get("features", [])
        if not feats:
            break
        for feat in feats:
            a = feat["attributes"]
            try:
                out[str(a["Name"]).strip().lower()] = (float(a["Latitude"]), float(a["Longitude"]))
            except (KeyError, TypeError, ValueError):
                continue
        if len(feats) < 2000:
            break
        offset += len(feats)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(out), encoding="utf-8")
    return out


def _read_austin_csv(df: pd.DataFrame, kiosks: dict[str, tuple[float, float]]) -> pd.DataFrame:
    """Normalize an Austin MetroBike Trips CSV (Socrata ``tyfh-5r8s``).

    Verified against real rows (2026-01): ``checkout_datetime`` (ISO,
    naive local America/Chicago), ``checkout_kiosk_id`` / ``return_kiosk_id``
    with embedded names, and ``trip_duration_minutes`` (float) — there is
    no end timestamp, so ``end_time = start + duration``. Coordinates are
    joined by station *name* against CapMetro's station layer (the trip
    ids match no published table). Upstream already drops trips < 2 min
    and staff trips, so no duration filter is applied here.
    """
    import pandas as pd

    def _coords(names: pd.Series) -> tuple[pd.Series, pd.Series]:
        lat = (
            names.astype(str)
            .str.strip()
            .str.lower()
            .map(lambda k: kiosks.get(k, (float("nan"), float("nan")))[0])
        )
        lng = (
            names.astype(str)
            .str.strip()
            .str.lower()
            .map(lambda k: kiosks.get(k, (float("nan"), float("nan")))[1])
        )
        return lat, lng

    start = pd.to_datetime(df["checkout_datetime"], errors="coerce", format="mixed")
    end = start + pd.to_timedelta(
        pd.to_numeric(df["trip_duration_minutes"], errors="coerce"), unit="m"
    )
    start_lat, start_lng = _coords(df["checkout_kiosk"])
    end_lat, end_lng = _coords(df["return_kiosk"])
    out = pd.DataFrame(
        {
            "start_station_id": pd.to_numeric(df["checkout_kiosk_id"], errors="coerce"),
            "start_station_name": df["checkout_kiosk"].astype(str).str.strip(),
            "start_lat": start_lat,
            "start_lng": start_lng,
            "end_station_id": pd.to_numeric(df["return_kiosk_id"], errors="coerce"),
            "end_station_name": df["return_kiosk"].astype(str).str.strip(),
            "end_lat": end_lat,
            "end_lng": end_lng,
            "start_time": start,
            "end_time": end,
        }
    )
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]]


def _load_pittsburgh_station_coords(
    spec: _CitySpec, cache_dir: Path, era: str
) -> dict[int, tuple[float, float]]:
    """``{station_id: (lat, lng)}`` merged from all station snapshots of an era.

    POGOH era: ``station-locations`` XLSX snapshots (``Id, Name, Total
    Docks, Latitude, Longitude``). Healthy Ride era: quarterly CSVs
    (``Station #, Station Name, # of Racks, Latitude, Longitude``).
    Snapshots are merged newest-first; ids are era-specific (POGOH ids
    restart at 1), so the two eras never share a table. Cached as JSON.
    """
    import json

    import pandas as pd

    dest = cache_dir / spec.key / f"station_coords_{era}.json"
    if dest.exists():
        return {int(k): tuple(v) for k, v in json.loads(dest.read_text(encoding="utf-8")).items()}
    dataset_id = spec.ckan_station if era == "pogoh" else spec.ckan_station_archive
    out: dict[int, tuple[float, float]] = {}
    for res in _ckan_package(dataset_id)["resources"]:
        local = cache_dir / spec.key / "stations" / Path(res["url"]).name
        _download_url_to(res["url"], local, progress=False)
        # Dispatch by content, not filename: some CKAN URLs have no
        # extension even though the file is an XLSX (zip magic "PK").
        is_xlsx = local.read_bytes()[:2] == b"PK"
        if is_xlsx:
            table = pd.read_excel(local)
            id_col, lat_col, lng_col = "Id", "Latitude", "Longitude"
        else:
            table = pd.read_csv(local, low_memory=False)
            id_col, lat_col, lng_col = "Station #", "Latitude", "Longitude"
        for sid, lat, lng in zip(table[id_col], table[lat_col], table[lng_col], strict=True):
            try:
                key = int(sid)
            except (TypeError, ValueError):
                continue
            if key not in out and pd.notna(lat) and pd.notna(lng):
                out[key] = (float(lat), float(lng))
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps({str(k): list(v) for k, v in out.items()}), encoding="utf-8")
    return out


def _with_station_coords(
    df: pd.DataFrame,
    *,
    start_ids: pd.Series,
    end_ids: pd.Series,
    start_names: pd.Series,
    end_names: pd.Series,
    start_times: pd.Series,
    end_times: pd.Series,
    coords: dict[int, tuple[float, float]],
) -> pd.DataFrame:
    """Assemble a normalized trip frame, joining coordinates by station id."""
    import pandas as pd

    def _lat_lng(ids: pd.Series) -> tuple[pd.Series, pd.Series]:
        lat = ids.map(
            lambda v: (
                coords.get(int(v), (float("nan"), float("nan")))[0] if pd.notna(v) else float("nan")
            )
        )
        lng = ids.map(
            lambda v: (
                coords.get(int(v), (float("nan"), float("nan")))[1] if pd.notna(v) else float("nan")
            )
        )
        return lat, lng

    start_lat, start_lng = _lat_lng(start_ids)
    end_lat, end_lng = _lat_lng(end_ids)
    out = pd.DataFrame(
        {
            "start_station_id": pd.to_numeric(start_ids, errors="coerce"),
            "start_station_name": start_names,
            "start_lat": start_lat,
            "start_lng": start_lng,
            "end_station_id": pd.to_numeric(end_ids, errors="coerce"),
            "end_station_name": end_names,
            "end_lat": end_lat,
            "end_lng": end_lng,
            "start_time": start_times,
            "end_time": end_times,
        }
    )
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]]


def _read_pogoh_trip(df: pd.DataFrame, coords: dict[int, tuple[float, float]]) -> pd.DataFrame:
    """Normalize a POGOH monthly XLSX (``Closed Status, Duration, Start
    Station Id, Start Date, Start Station Name, End Date, End Station Id,
    End Station Name, Rider Type``). Dates are ``"YYYY-MM-DD HH:MM:SS"``
    strings; coordinates come from the station-locations join. Duration
    is not used — ``End Date`` is the end timestamp."""
    import pandas as pd

    return _with_station_coords(
        df,
        start_ids=pd.to_numeric(df["Start Station Id"], errors="coerce"),
        end_ids=pd.to_numeric(df["End Station Id"], errors="coerce"),
        start_names=df["Start Station Name"],
        end_names=df["End Station Name"],
        start_times=pd.to_datetime(df["Start Date"], errors="coerce", format="mixed"),
        end_times=pd.to_datetime(df["End Date"], errors="coerce", format="mixed"),
        coords=coords,
    )


def _read_healthy_ride_csv(
    df: pd.DataFrame, coords: dict[int, tuple[float, float]]
) -> pd.DataFrame:
    """Normalize a Healthy Ride quarterly CSV (``trip_id, starttime,
    stoptime, bikeid, tripduration, from_station_id, from_station_name,
    to_station_id, to_station_name, usertype``). Times are
    ``"M/D/YYYY H:MM"``; blank station ids (bike not docked) stay NaN
    and drop downstream, like any other missing endpoint."""
    import pandas as pd

    return _with_station_coords(
        df,
        start_ids=pd.to_numeric(df["from_station_id"], errors="coerce"),
        end_ids=pd.to_numeric(df["to_station_id"], errors="coerce"),
        start_names=df["from_station_name"],
        end_names=df["to_station_name"],
        start_times=pd.to_datetime(df["starttime"], errors="coerce", format="mixed"),
        end_times=pd.to_datetime(df["stoptime"], errors="coerce", format="mixed"),
        coords=coords,
    )


def _read_bixi_legacy_csv(path: Path) -> pd.DataFrame:
    """Normalize a 2014-2021 BIXI ``OD_YYYY-MM.csv`` joined to ``Stations_YYYY.csv``.

    ``start_date, start_station_code, end_date, end_station_code,
    duration_sec, is_member`` — codes resolve to names + coordinates
    from the sibling ``Stations_YYYY.csv`` in the same extracted dir.
    """
    import pandas as pd

    df = pd.read_csv(path, low_memory=False)
    stations_path = path.parent / f"Stations_{path.name[3:7]}.csv"
    stations = pd.read_csv(stations_path, low_memory=False)
    by_code = {
        int(code): (str(name), float(lat), float(lng))
        for code, name, lat, lng in zip(
            stations["code"],
            stations["name"],
            stations["latitude"],
            stations["longitude"],
            strict=True,
        )
    }

    def _resolve(codes: pd.Series) -> tuple[pd.Series, pd.Series, pd.Series]:
        names = codes.map(
            lambda v: (
                by_code.get(int(v), ("", float("nan"), float("nan")))[0] if pd.notna(v) else ""
            )
        )
        lat = codes.map(
            lambda v: (
                by_code.get(int(v), ("", float("nan"), float("nan")))[1]
                if pd.notna(v)
                else float("nan")
            )
        )
        lng = codes.map(
            lambda v: (
                by_code.get(int(v), ("", float("nan"), float("nan")))[2]
                if pd.notna(v)
                else float("nan")
            )
        )
        return names, lat, lng

    start_names, start_lat, start_lng = _resolve(
        pd.to_numeric(df["start_station_code"], errors="coerce")
    )
    end_names, end_lat, end_lng = _resolve(pd.to_numeric(df["end_station_code"], errors="coerce"))
    out = pd.DataFrame(
        {
            "start_station_id": pd.to_numeric(df["start_station_code"], errors="coerce"),
            "start_station_name": start_names,
            "start_lat": start_lat,
            "start_lng": start_lng,
            "end_station_id": pd.to_numeric(df["end_station_code"], errors="coerce"),
            "end_station_name": end_names,
            "end_lat": end_lat,
            "end_lng": end_lng,
            "start_time": pd.to_datetime(df["start_date"], errors="coerce", format="mixed"),
            "end_time": pd.to_datetime(df["end_date"], errors="coerce", format="mixed"),
        }
    )
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]]


def _read_bixi_modern_csv(
    path: Path, year: int | None = None, month: int | None = None
) -> pd.DataFrame:
    """Normalize a 2022+ BIXI annual CSV (embedded names/coords, epoch ms).

    ``STARTSTATIONNAME, STARTSTATIONARRONDISSEMENT, STARTSTATIONLATITUDE,
    STARTSTATIONLONGITUDE, END..., STARTTIMEMS, ENDTIMEMS``. Epoch
    milliseconds are UTC; kept as naive UTC wall clock, like every other
    city's timestamps. Rows with a blank end station stay NaN-ended and
    drop downstream. Only the eight columns used are read (annual files
    reach ~1.5 GB); when ``year``/``month`` are given, chunks outside the
    month are skipped during the read (``get_bike_data`` passes them)."""
    import datetime

    import pandas as pd

    usecols = [
        "STARTSTATIONNAME",
        "STARTSTATIONLATITUDE",
        "STARTSTATIONLONGITUDE",
        "ENDSTATIONNAME",
        "ENDSTATIONLATITUDE",
        "ENDSTATIONLONGITUDE",
        "STARTTIMEMS",
        "ENDTIMEMS",
    ]
    if year is not None and month is not None:
        lo = int(datetime.datetime(year, month, 1, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        # Exclusive upper bound: first instant of the next month.
        hi = int(
            datetime.datetime(
                year + (1 if month == 12 else 0),
                1 if month == 12 else month + 1,
                1,
                tzinfo=datetime.timezone.utc,
            ).timestamp()
            * 1000
        )
        frames = []
        for chunk in pd.read_csv(path, usecols=usecols, chunksize=250_000, low_memory=False):
            keep = (chunk["STARTTIMEMS"] >= lo) & (chunk["STARTTIMEMS"] < hi)
            if keep.any():
                frames.append(chunk.loc[keep])
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=usecols)
    else:
        df = pd.read_csv(path, low_memory=False, usecols=usecols)
    # Station ids: synthesize stable ids from station names (sorted,
    # 1-based), mirroring the BIKETOWN pattern — modern files carry
    # names + coordinates but no codes.
    names = sorted(
        {
            str(n)
            for n in pd.concat([df["STARTSTATIONNAME"], df["ENDSTATIONNAME"]]).dropna()
            if str(n).strip()
        }
    )
    id_map = {name: i + 1 for i, name in enumerate(names)}
    out = pd.DataFrame(
        {
            "start_station_id": df["STARTSTATIONNAME"].map(id_map),
            "start_station_name": df["STARTSTATIONNAME"],
            "start_lat": pd.to_numeric(df["STARTSTATIONLATITUDE"], errors="coerce"),
            "start_lng": pd.to_numeric(df["STARTSTATIONLONGITUDE"], errors="coerce"),
            "end_station_id": df["ENDSTATIONNAME"].map(id_map),
            "end_station_name": df["ENDSTATIONNAME"],
            "end_lat": pd.to_numeric(df["ENDSTATIONLATITUDE"], errors="coerce"),
            "end_lng": pd.to_numeric(df["ENDSTATIONLONGITUDE"], errors="coerce"),
            "start_time": pd.to_datetime(df["STARTTIMEMS"], unit="ms", errors="coerce"),
            "end_time": pd.to_datetime(df["ENDTIMEMS"], unit="ms", errors="coerce"),
        }
    )
    return out[[*_TRIP_COLUMNS, "start_time", "end_time"]]


def _read_bixi_csv(path: Path, year: int | None = None, month: int | None = None) -> pd.DataFrame:
    """Dispatch on header: modern (``STARTSTATIONNAME``) vs legacy ``OD_*``."""
    with open(path, "rb") as f:
        first = f.readline().decode("utf-8", "replace")
    if first.upper().startswith("STARTSTATIONNAME"):
        return _read_bixi_modern_csv(path, year=year, month=month)
    return _read_bixi_legacy_csv(path)


def _read_trip_csv(
    path: Path,
    *,
    spec: _CitySpec | None = None,
    cache_dir: Path | None = None,
    year: int | None = None,
    month: int | None = None,
) -> pd.DataFrame:
    import pandas as pd

    if spec is not None and spec.key == "austin":
        return _read_austin_csv(
            pd.read_csv(path, low_memory=False),
            _load_kiosk_coords(spec, cache_dir) if cache_dir else {},
        )
    if spec is not None and spec.key == "pittsburgh":
        if path.suffix.lower() == ".xlsx":
            return _read_pogoh_trip(
                pd.read_excel(path),
                _load_pittsburgh_station_coords(spec, cache_dir, "pogoh") if cache_dir else {},
            )
        return _read_healthy_ride_csv(
            pd.read_csv(path, low_memory=False),
            _load_pittsburgh_station_coords(spec, cache_dir, "healthyride") if cache_dir else {},
        )
    if spec is not None and spec.key == "montreal":
        return _read_bixi_csv(path, year=year, month=month)

    df = pd.read_csv(path, low_memory=False)
    if any(str(c).lower() == "starthub" for c in df.columns):
        return _read_biketown_csv(df)
    lower_cols = {str(c).lower() for c in df.columns}
    if (
        "start_lat" in lower_cols
        and "start_lon" in lower_cols
        and ("start_station" in lower_cols or "start_station_id" in lower_cols)
    ):
        names = _load_station_names(spec, cache_dir) if spec is not None and cache_dir else {}
        return _read_quarterly_csv(df, names)
    df = df.rename(columns={c: _LEGACY_RENAME_LC.get(str(c).lower(), c) for c in df.columns})
    if "start_lat" not in df.columns and "from_station_location" in df.columns:
        # CoGo 2018-03..2020-03 (and a few neighbors): station coordinates
        # ride as location strings (bare "lat,lng" pairs), not lat/lng columns.
        df["start_lng"], df["start_lat"] = _parse_point_coords(df["from_station_location"])
        df["end_lng"], df["end_lat"] = _parse_point_coords(df["to_station_location"])
    missing = [c for c in _TRIP_COLUMNS if c not in df.columns]
    if missing:
        # Older Divvy/NYC files can be missing lat/lng entirely; in that case the
        # caller will need to provide a stations table separately. For the
        # modern API we keep this strict so callers see a useful error.
        raise ValueError(
            f"{path.name}: missing required columns {missing}. Got: {list(df.columns)[:20]}"
        )
    out = df[list(_TRIP_COLUMNS)].copy()
    by_lower = {str(c).lower(): c for c in df.columns}
    for candidates, canonical in (
        (_TRIP_START_TIME_CANDIDATES, "start_time"),
        (_TRIP_END_TIME_CANDIDATES, "end_time"),
    ):
        source = next((by_lower[c.lower()] for c in candidates if c.lower() in by_lower), None)
        if source is not None:
            out[canonical] = pd.to_datetime(df[source], errors="coerce")
    return out


# ---------------------------------------------------------------------------
# Public builders (also exported for users with their own DataFrames)
# ---------------------------------------------------------------------------


def build_stations(trips: pd.DataFrame) -> pd.DataFrame:
    """Canonical ``station_id, station_name, lat, lng`` table from start+end columns."""
    import pandas as pd

    starts = trips[["start_station_id", "start_station_name", "start_lat", "start_lng"]].rename(
        columns={
            "start_station_id": "station_id",
            "start_station_name": "station_name",
            "start_lat": "lat",
            "start_lng": "lng",
        }
    )
    ends = trips[["end_station_id", "end_station_name", "end_lat", "end_lng"]].rename(
        columns={
            "end_station_id": "station_id",
            "end_station_name": "station_name",
            "end_lat": "lat",
            "end_lng": "lng",
        }
    )
    return (
        pd.concat([starts, ends], ignore_index=True)
        .dropna(subset=["station_id", "station_name", "lat", "lng"])
        .groupby(["station_id", "station_name"], as_index=False)[["lat", "lng"]]
        .mean()
        .sort_values("station_name")
        .reset_index(drop=True)
    )


def build_transition_prob(trips: pd.DataFrame) -> pd.DataFrame:
    """Destination-probability matrix; columns are origin stations summing to 1.0.

    Rows are destination stations, columns are origin stations, and each column
    is normalized so it sums to 1. This matches the orientation that the
    notebooks feed into ``celldega.clust.Matrix``.
    """
    import pandas as pd

    valid = trips.dropna(
        subset=[
            "start_station_id",
            "start_station_name",
            "end_station_id",
            "end_station_name",
        ]
    )
    counts = pd.crosstab(
        valid["end_station_name"].astype(str),
        valid["start_station_name"].astype(str),
    )
    col_sums = counts.sum(axis=0).replace(0, pd.NA)
    return counts.div(col_sums, axis=1).fillna(0.0)


# ---------------------------------------------------------------------------
# Top-level API
# ---------------------------------------------------------------------------


@dataclass
class BikeData:
    """Container returned by :func:`get_bike_data`."""

    city: str
    year: int
    months: tuple[int, ...]
    stations: pd.DataFrame
    transition_prob: pd.DataFrame
    trips: pd.DataFrame | None = None  # populated when ``return_trips=True``

    def __iter__(self):  # so callers can do `stations, transition_prob = ds`
        yield self.stations
        yield self.transition_prob


def _coerce_months(month: int | Iterable[int] | None) -> tuple[int, ...]:
    if month is None:
        return tuple(range(1, 13))
    if isinstance(month, int):
        return (month,)
    if isinstance(month, Sequence) or hasattr(month, "__iter__"):
        out = tuple(int(m) for m in month)
        if not out:
            raise ValueError("month iterable was empty")
        return out
    raise TypeError(f"month must be int, iterable of int, or None; got {type(month).__name__}")


def get_bike_data(
    city: str,
    year: int,
    month: int | Iterable[int] | None = None,
    *,
    cache_dir: str | Path | None = None,
    progress: bool = False,
    return_trips: bool = False,
) -> BikeData:
    """Download trip archives and return a Celldega-ready :class:`BikeData`.

    Parameters
    ----------
    city
        One of ``'nyc'``, ``'boston'``, ``'dc'``, ``'chicago'``, ``'baywheels'``,
        ``'portland'``, ``'columbus'``, ``'losangeles'``, ``'philadelphia'``
        (or common aliases like ``'citibike'``, ``'bluebikes'``,
        ``'capitalbikeshare'``, ``'divvy'``, ``'biketown'``, ``'cogo'``,
        ``'la'``, ``'indego'``). Portland (BIKETOWN, 2016-07..2020-08) and
        Columbus (CoGo, 2018-02..2025-02) are frozen archives; Bay Wheels
        runs 2018-01..present (2020-04 was not published). Los Angeles
        (Metro Bike Share, 2016-07..present) and Philadelphia (Indego,
        2015-04..present) publish quarterly zips; a month request reads
        its quarter once and filters by ``start_time``.
    year
        Four-digit year, e.g. ``2026``.
    month
        Single month (``int``), iterable of months (e.g. ``[6, 7, 8]``), or
        ``None`` to download every month of ``year`` that exists in the bucket.
    cache_dir
        Where to store downloaded zips and extracted CSVs. Defaults to
        ``$BIKE_NETWORK_TRAFFIC_CACHE`` or ``~/.cache/bike_network_traffic``.
    progress
        If ``True``, print one line per zip download plus a per-chunk progress
        indicator and a "Reading N CSV file(s)..." line. Off by default so
        notebooks stay quiet; turn it on for long first-time downloads.
    return_trips
        Also attach the raw concatenated trip DataFrame on the returned
        :class:`BikeData`. Off by default since it can be large.

    Returns
    -------
    :class:`BikeData`
        Fields: ``stations`` (DataFrame), ``transition_prob`` (DataFrame),
        plus ``city``, ``year``, ``months``, and optionally ``trips``.
        Iterable as ``stations, transition_prob = get_bike_data(...)``.
    """
    import pandas as pd

    spec = _resolve_city(city)
    months = _coerce_months(month)
    cache = Path(cache_dir).expanduser() if cache_dir else _default_cache_dir()
    cache.mkdir(parents=True, exist_ok=True)

    csv_paths: list[Path] = []
    missing: list[int] = []
    seen_quarters: set[tuple[int, int]] = set()
    for m in months:
        try:
            paths = _download_month_csvs(spec, year, m, cache, progress=progress)
            if spec.quarterly:
                # One quarter file serves three months — read it once.
                q = (year, (m - 1) // 3 + 1)
                if q in seen_quarters:
                    continue
                seen_quarters.add(q)
            csv_paths.extend(paths)
        except FileNotFoundError as e:
            if month is None:
                # Auto-mode: silently skip months that don't exist yet.
                log.info("skipping %s %d-%02d: %s", spec.key, year, m, e)
                missing.append(m)
                continue
            raise

    if not csv_paths:
        raise FileNotFoundError(
            f"No CSV files extracted for {spec.label} {year} months={months}; "
            f"missing={missing}. Bucket: {spec.bucket_url}"
        )

    if progress:
        print(f"Reading {len(csv_paths)} CSV file(s)...")
    trips = pd.concat(
        (
            _read_trip_csv(
                p,
                spec=spec,
                cache_dir=cache,
                year=year,
                month=months[0] if len(months) == 1 else None,
            )
            for p in csv_paths
        ),
        ignore_index=True,
    )
    # Keep only the requested (year, months). Quarterly files hold three
    # months, and some monthly files are cumulative dumps — CoGo's
    # 2018-02 file runs 2013-07..2018-02, so without this filter its
    # 216k rows (mostly pre-2018 history) were exported as one month.
    trips = _restrict_to_months(trips, year, months)

    stations = build_stations(trips)
    transition_prob = build_transition_prob(trips)

    return BikeData(
        city=spec.key,
        year=year,
        months=tuple(m for m in months if m not in missing),
        stations=stations,
        transition_prob=transition_prob,
        trips=trips if return_trips else None,
    )
