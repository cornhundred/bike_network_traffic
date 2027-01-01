"""Network-free tests for the trip-data archive handling (data.py).

Bluebikes published 2026-09 as a bare .csv (no zip), which broke the
download path mid-backfill — these pin both archive shapes without touching
the network.
"""

import zipfile

import pytest

from bike_network_traffic.data import _extract_csvs


def test_extract_csvs_from_zip(tmp_path):
    z = tmp_path / "202608-bluebikes-tripdata.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("202608-bluebikes-tripdata.csv", "a,b\n1,2\n")
        zf.writestr("__MACOSX/junk", "skip me")
    out = _extract_csvs(z)
    assert [p.name for p in out] == ["202608-bluebikes-tripdata.csv"]
    assert out[0].read_text() == "a,b\n1,2\n"


def test_extract_csvs_bare_csv_passthrough(tmp_path):
    c = tmp_path / "202609-bluebikes-tripdata.csv"
    c.write_text("a,b\n1,2\n")
    assert _extract_csvs(c) == [c]


def test_extract_csvs_nested_monthly_zips(tmp_path):
    """Annual Citi Bike zips nest one YYYYMM zip per month (2020-2023)."""
    import io

    inner = io.BytesIO()
    with zipfile.ZipFile(inner, "w") as zf:
        zf.writestr("202001-citibike-tripdata.csv", "a,b\n1,2\n")
    outer = tmp_path / "2020-citibike-tripdata.zip"
    with zipfile.ZipFile(outer, "w") as zf:
        zf.writestr("2020-citibike-tripdata/202001-citibike-tripdata.zip", inner.getvalue())
        zf.writestr("2020-citibike-tripdata/202002-citibike-tripdata.csv", "a,b\n3,4\n")
    out = _extract_csvs(outer)
    assert sorted(p.name for p in out) == [
        "202001-citibike-tripdata.csv",
        "202002-citibike-tripdata.csv",
    ]


def test_extract_csvs_extensionless_cogo_member(tmp_path):
    """CoGo 2019-06..08 zips ship the trip CSV with no extension.

    The extensionless member (plus __MACOSX junk) used to extract
    nothing, so those three months failed every backlog run and stayed
    missing on HF. They must land as ``<name>.csv``.
    """
    z = tmp_path / "201906-cogo-tripdata.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("201906-cogo-tripdata", "a,b\n1,2\n")
        zf.writestr("__MACOSX/._201906-cogo-tripdata", "junk")
    out = _extract_csvs(z)
    assert [p.name for p in out] == ["201906-cogo-tripdata.csv"]
    assert out[0].read_text() == "a,b\n1,2\n"
    # Second call uses the cache (no re-extraction, same result).
    assert _extract_csvs(z) == out


def test_read_trip_csv_title_case_headers(tmp_path):
    """Early Citi Bike CSVs use Title Case headers + Start/Stop Time."""
    from bike_network_traffic.data import _read_trip_csv

    p = tmp_path / "201610-citibike-tripdata_1.csv"
    p.write_text(
        "Trip Duration,Start Time,Stop Time,Start Station ID,Start Station Name,"
        "Start Station Latitude,Start Station Longitude,End Station ID,"
        "End Station Name,End Station Latitude,End Station Longitude,Bike ID\n"
        "600,2016-10-01 00:01:00,2016-10-01 00:11:00,504,1 Ave & E 16 St,"
        "40.732219,-73.981666,2003,1 Ave & E 18 St,40.733812,-73.980544,12345\n"
    )
    df = _read_trip_csv(p)
    assert list(df.columns)[:8] == [
        "start_station_id",
        "start_station_name",
        "start_lat",
        "start_lng",
        "end_station_id",
        "end_station_name",
        "end_lat",
        "end_lng",
    ]
    assert df.loc[0, "start_station_name"] == "1 Ave & E 16 St"
    assert str(df.loc[0, "start_time"]) == "2016-10-01 00:01:00"
    assert str(df.loc[0, "end_time"]) == "2016-10-01 00:11:00"


def test_extract_csvs_rejects_non_archive(tmp_path):
    bad = tmp_path / "thing.bin"
    bad.write_bytes(b"\x00\x01")
    with pytest.raises(ValueError, match="neither a zip nor a CSV"):
        _extract_csvs(bad)


def test_annual_fallback_picks_the_month_csv(tmp_path, monkeypatch):
    """Pre-2024 Citi Bike months live inside an annual zip: _download_month_csvs
    falls back to the annual archive and returns only the requested month."""
    from bike_network_traffic import data as data_mod

    annual = tmp_path / "2013-citibike-tripdata.zip"
    with zipfile.ZipFile(annual, "w") as zf:
        zf.writestr("201305-citibike-tripdata.csv", "a,b\n1,2\n")
        zf.writestr("201306-citibike-tripdata.csv", "a,b\n3,4\n")
        zf.writestr("README.txt", "not a csv")
    cache = tmp_path / "cache"

    def fake_monthly(spec, year, month, cache_dir, *, progress):
        raise FileNotFoundError("no monthly archive")

    def fake_download(url, dest, *, progress):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(annual.read_bytes())

    monkeypatch.setattr(data_mod, "_try_download_month", fake_monthly)
    monkeypatch.setattr(data_mod, "_download_with_progress", fake_download)
    out = data_mod._download_month_csvs(data_mod.CITIES["nyc"], 2013, 5, cache, progress=False)
    assert [p.name for p in out] == ["201305-citibike-tripdata.csv"]


def test_tier1_city_specs():
    """Bay Wheels / BIKETOWN / CoGo registry entries point at the real buckets."""
    from bike_network_traffic.data import CITIES, _resolve_city

    assert CITIES["baywheels"].bucket_url == "https://s3.amazonaws.com/baywheels-data/"
    assert CITIES["baywheels"].monthly_patterns[0] == "{year}{month:02d}-baywheels-tripdata.csv.zip"
    assert "{year}{month:02d}-fordgobike-tripdata.csv.zip" in CITIES["baywheels"].monthly_patterns
    assert CITIES["portland"].bucket_url == "https://s3.amazonaws.com/biketown-tripdata-public/"
    assert CITIES["portland"].monthly_patterns == ("{year}_{month:02d}.csv",)
    assert CITIES["columbus"].bucket_url == "https://s3.amazonaws.com/cogo-sys-data/"
    assert CITIES["columbus"].monthly_patterns[0] == "{year}{month:02d}-cogo-tripdata.zip"
    assert _resolve_city("BIKETOWN").key == "portland"
    assert _resolve_city("cogo").key == "columbus"
    assert _resolve_city("SF").key == "baywheels"
    assert _resolve_city("fordgobike").key == "baywheels"


def test_list_available_months_underscore_keys(monkeypatch):
    """BIKETOWN's YYYY_MM.csv keys parse to (year, month) like YYYYMM keys."""
    from bike_network_traffic import data as data_mod

    monkeypatch.setattr(
        data_mod,
        "_list_bucket_keys",
        lambda url: ["2016_07.csv", "2019_03.csv", "2020_08.csv", "index.html"],
    )
    assert data_mod.list_available_months("portland") == [
        (2016, 7),
        (2019, 3),
        (2020, 8),
    ]


def test_read_trip_csv_baywheels_legacy(tmp_path):
    """2018-2019 Ford GoBike: duration_sec/start_time/start_station_latitude."""
    from bike_network_traffic.data import _read_trip_csv

    p = tmp_path / "201801-fordgobike-tripdata.csv"
    p.write_text(
        "duration_sec,start_time,end_time,start_station_id,start_station_name,"
        "start_station_latitude,start_station_longitude,end_station_id,"
        "end_station_name,end_station_latitude,end_station_longitude,bike_id,"
        "user_type,bike_share_for_all_trip\n"
        "317,2018-01-01 00:01:00,2018-01-01 00:06:17,4,San Salvador St at 9th St,"
        "37.333955,-121.877349,1453,First St at Shoreline,37.331,-122.001,1,Subscriber,Yes\n"
    )
    df = _read_trip_csv(p)
    assert df.loc[0, "start_station_name"] == "San Salvador St at 9th St"
    assert df.loc[0, "start_lat"] == pytest.approx(37.333955)
    assert str(df.loc[0, "start_time"]) == "2018-01-01 00:01:00"
    assert str(df.loc[0, "end_time"]) == "2018-01-01 00:06:17"


def test_read_trip_csv_cogo_legacy(tmp_path):
    """Pre-2020 CoGo: Title Case Start/Stop Station Lat/Long + date columns."""
    from bike_network_traffic.data import _read_trip_csv

    p = tmp_path / "201802-cogo-tripdata.csv"
    p.write_text(
        '"Start Time and Date","Stop Time and Date","Start Station ID",'
        '"Start Station Name","Start Station Lat","Start Station Long",'
        '"Stop Station ID","Stop Station Name","Stop Station Lat",'
        '"Stop Station Long","Bike ID","User Type","Gender","Year of Birth"\n'
        '"2018-02-01 08:00:00","2018-02-01 08:15:00",14,"High St & Broad St",'
        '39.972025,-83.007284,17,"High St & Spring St",39.965866,-83.001502,'
        "14,Subscriber,1,1982\n"
    )
    df = _read_trip_csv(p)
    assert df.loc[0, "start_station_name"] == "High St & Broad St"
    assert df.loc[0, "end_station_name"] == "High St & Spring St"
    assert df.loc[0, "start_lng"] == pytest.approx(-83.007284)
    assert str(df.loc[0, "start_time"]) == "2018-02-01 08:00:00"
    assert str(df.loc[0, "end_time"]) == "2018-02-01 08:15:00"


def test_read_trip_csv_biketown_hubs(tmp_path):
    """Pre-Lyft BIKETOWN: StartHub + split date/time, no station IDs.

    Station IDs are synthesized deterministically from hub names, timestamps
    are merged, and a trip with a blank hub keeps a NaN name/id (dropped by
    build_stations / build_transition_prob downstream).
    """
    from bike_network_traffic.data import _read_trip_csv, build_stations

    p = tmp_path / "2019_03.csv"
    p.write_text(
        "RouteID,PaymentPlan,StartHub,StartLatitude,StartLongitude,StartDate,"
        "StartTime,EndHub,EndLatitude,EndLongitude,EndDate,EndTime,TripType,"
        "BikeID,BikeName,Distance_Miles,Duration,RentalAccessPath,MultipleRental\n"
        "10889392,Casual,N Mississippi at Beech,45.54998583,-122.6756573,"
        "3/1/2019,0:22,SE 29th at Stark,45.51936283,-122.6359928,3/1/2019,"
        "0:48,,6023,0323 BIKETOWN,4.07,0:26:21,mobile,FALSE\n"
        "10889395,Subscriber,,45.4964431,-122.6719006,3/1/2019,0:30,"
        "NE Multnomah at Grand,45.53146071,-122.659741,3/1/2019,1:04,,7313,"
        "0985 DESIGN BIKE,3.61,0:34:18,keypad,FALSE\n"
    )
    df = _read_trip_csv(p)
    assert list(df.columns)[:8] == [
        "start_station_id",
        "start_station_name",
        "start_lat",
        "start_lng",
        "end_station_id",
        "end_station_name",
        "end_lat",
        "end_lng",
    ]
    assert str(df.loc[0, "start_time"]) == "2019-03-01 00:22:00"
    assert str(df.loc[0, "end_time"]) == "2019-03-01 00:48:00"
    # IDs are sorted-name ranks: N Mississippi (1) < NE Multnomah (2) < SE 29th (3)
    assert df.loc[0, "start_station_id"] == 1
    assert df.loc[0, "end_station_id"] == 3
    import pandas as pd

    assert pd.isna(df.loc[1, "start_station_id"])
    stations = build_stations(df)
    assert set(stations["station_name"]) == {
        "N Mississippi at Beech",
        "NE Multnomah at Grand",
        "SE 29th at Stark",
    }


def test_quarterly_city_specs():
    """LA Metro + Indego: quarterly WordPress URLs + station tables, no bucket."""
    from bike_network_traffic.data import CITIES, _resolve_city

    for key, first, last in (
        ("losangeles", (2016, 3), (2026, 3)),
        ("philadelphia", (2015, 2), (2026, 3)),
    ):
        spec = CITIES[key]
        assert spec.quarterly and spec.bucket_url == "" and spec.monthly_patterns == ()
        assert spec.station_table_url.endswith(".csv")
        assert first in spec.quarter_urls and last in spec.quarter_urls
        assert all(
            u.startswith("https://") and u.endswith(".zip") for u in spec.quarter_urls.values()
        )
    assert _resolve_city("LA").key == "losangeles"
    assert _resolve_city("indego").key == "philadelphia"
    # Every quarter between first and last is present (no gaps in the tables).
    for key, first, last in (
        ("losangeles", (2016, 3), (2026, 3)),
        ("philadelphia", (2015, 2), (2026, 3)),
    ):
        expected = {(y, q) for y in range(first[0], last[0] + 1) for q in (1, 2, 3, 4)}
        expected = {k for k in expected if first <= k <= last}
        assert set(CITIES[key].quarter_urls) == expected


def test_list_available_months_quarterly_expands_quarters():
    """Quarter keys expand to their three months (LA 2016-Q3 starts in July)."""
    from bike_network_traffic.data import list_available_months

    months = list_available_months("losangeles")
    assert months[0] == (2016, 7) and months[-1] == (2026, 9)
    assert len(months) == 41 * 3
    assert list_available_months("philadelphia")[0] == (2015, 4)


def test_read_trip_csv_quarterly_station_join(tmp_path):
    """Revolution BTS: ids only in the trip file; names from the station table.

    The Virtual Station (id 3000, NaN coords) is dropped; ids missing from
    the table fall back to "Station <id>".
    """
    from bike_network_traffic.data import CITIES, _read_trip_csv

    cache = tmp_path / "cache"
    (cache / "losangeles").mkdir(parents=True)
    (cache / "losangeles" / "station_table.csv").write_text(
        "Kiosk ID,Kiosk Name,Go Live Date,Region ,Status,Latitude,Longitude\n"
        "3005,7th & Flower,7/7/2016,DTLA,Active,34.0485,-118.258537\n"
        "3014,5th & Main,7/7/2016,DTLA,Active,34.0566101,-118.23721\n"
    )
    p = tmp_path / "metro-trips-2026-q1.csv"
    p.write_text(
        "trip_id,duration,start_time,end_time,start_station,start_lat,start_lon,"
        "end_station,end_lat,end_lon,bike_id,plan_duration,trip_route_category,"
        "passholder_type,bike_type\n"
        "1,5,1/1/2026 0:00,1/1/2026 0:05,3005,34.0485,-118.258537,3014,"
        "34.0566101,-118.23721,1,30,One Way,Monthly Pass,standard\n"
        "2,3,1/1/2026 0:10,1/1/2026 0:13,3005,34.0485,-118.258537,3000,,,"
        "2,30,One Way,Monthly Pass,standard\n"
        "3,4,1/1/2026 0:20,1/1/2026 0:24,9999,34.0,-118.0,3014,34.0566101,"
        "-118.23721,3,30,One Way,Monthly Pass,standard\n"
    )
    df = _read_trip_csv(p, spec=CITIES["losangeles"], cache_dir=cache)
    assert len(df) == 2  # Virtual Station trip dropped
    assert df.loc[0, "start_station_name"] == "7th & Flower"
    assert df.loc[0, "start_lng"] == pytest.approx(-118.258537)
    assert str(df.loc[0, "start_time"]) == "2026-01-01 00:00:00"
    assert df.loc[1, "start_station_name"] == "Station 9999"


def test_restrict_to_months_filters_quarter_to_requested_months():
    """A quarter CSV read for one month keeps only that month's trips."""
    import pandas as pd

    from bike_network_traffic.data import _restrict_to_months

    trips = pd.DataFrame(
        {
            "start_time": pd.to_datetime(
                ["2026-01-15 10:00", "2026-02-15 10:00", "2026-03-15 10:00", "2025-12-31 10:00"]
            )
        }
    )
    out = _restrict_to_months(trips, 2026, (2,))
    assert list(out["start_time"].dt.month) == [2]
    assert len(_restrict_to_months(trips, 2026, (1, 2, 3))) == 3


def test_get_bike_data_filters_cumulative_cogo_first_file(tmp_path, monkeypatch):
    """CoGo's 2018-02 zip is a cumulative dump (2013-07..2018-02).

    A month request must return only that month's trips — without the
    filter, 216k history rows were exported as "2018-02" (181k rides,
    30x any other month, squashing every other timeline bar).
    """
    from bike_network_traffic import data as data_mod

    csv_path = tmp_path / "201802-cogo-tripdata.csv"
    csv_path.write_text(
        '"Start Time and Date","Stop Time and Date","Start Station ID",'
        '"Start Station Name","Start Station Lat","Start Station Long",'
        '"Stop Station ID","Stop Station Name","Stop Station Lat",'
        '"Stop Station Long","Bike ID","User Type","Gender","Year of Birth"\n'
        '"7/28/2013 14:50:53","7/28/2013 15:22:30","30","Parsons Ave & Oak St",'
        '"39.963218","-82.981326","24","High St & 2nd Ave","39.98271","-83.003259",'
        '"287","Customer","0",""\n'
        '"6/1/2017 10:00:00","6/1/2017 10:30:00","30","Parsons Ave & Oak St",'
        '"39.963218","-82.981326","24","High St & 2nd Ave","39.98271","-83.003259",'
        '"287","Customer","0",""\n'
        '"2/15/2018 10:00:00","2/15/2018 10:30:00","30","Parsons Ave & Oak St",'
        '"39.963218","-82.981326","24","High St & 2nd Ave","39.98271","-83.003259",'
        '"287","Customer","0",""\n'
    )
    monkeypatch.setattr(
        data_mod,
        "_download_month_csvs",
        lambda spec, year, m, cache, progress=False: [csv_path],
    )
    ds = data_mod.get_bike_data("columbus", 2018, 2, cache_dir=tmp_path, return_trips=True)
    assert len(ds.trips) == 1
    assert str(ds.trips.iloc[0]["start_time"]) == "2018-02-15 10:00:00"
    assert ds.months == (2,)


def test_read_trip_csv_cogo_point_locations(tmp_path):
    """CoGo 2018-03..2020-03: coords as "lat,lng" pairs, no lat/lng columns."""
    from bike_network_traffic.data import _read_trip_csv

    p = tmp_path / "201905-cogo-tripdata.csv"
    p.write_text(
        "trip_id,start_time,end_time,bikeid,tripduration,from_station_location,"
        "from_station_id,from_station_name,to_station_location,to_station_id,"
        "to_station_name,usertype,gender,birthyear\n"
        "1,2019-05-01 08:00:00,2019-05-01 08:15:00,14,15,"
        '"39.972025,-83.007284",14,High St & Broad St,'
        '"39.965866,-83.001502",17,High St & Spring St,Subscriber,1,1982\n'
    )
    df = _read_trip_csv(p)
    assert df.loc[0, "start_lat"] == pytest.approx(39.972025)
    assert df.loc[0, "start_lng"] == pytest.approx(-83.007284)
    assert df.loc[0, "end_lat"] == pytest.approx(39.965866)
    assert str(df.loc[0, "start_time"]) == "2019-05-01 08:00:00"


def test_read_trip_csv_biketown_underscored_latitude(tmp_path):
    """2019-06..08 BIKETOWN files spell Start_Latitude / End_Longitude."""
    from bike_network_traffic.data import _read_trip_csv

    p = tmp_path / "2019_06.csv"
    p.write_text(
        "RouteID,PaymentPlan,StartHub,Start_Latitude,Start_Longitude,StartDate,"
        "StartTime,EndHub,End_Latitude,End_Longitude,EndDate,EndTime,TripType,"
        "BikeID,BikeName,Distance_Miles_,Duration,RentalAccessPath,MultipleRental\n"
        "11532900,Casual,SW 10th at Harvey Milk,45.52175423,-122.6810794,"
        "6/1/2019,0:00,NW 20th at Burnside,45.52331306,-122.6932633,6/1/2019,"
        "0:09,,6833,0077 BIKETOWN,0.75,0:09:47,mobile,FALSE\n"
    )
    df = _read_trip_csv(p)
    assert df.loc[0, "start_station_name"] == "SW 10th at Harvey Milk"
    assert df.loc[0, "start_lat"] == pytest.approx(45.52175423)
    assert df.loc[0, "end_lng"] == pytest.approx(-122.6932633)
    assert str(df.loc[0, "start_time"]) == "2019-06-01 00:00:00"


def test_looks_like_trip_csv_rejects_station_table(tmp_path):
    """Quarter zips bundling a headerless station CSV must not feed trip parsing."""
    from bike_network_traffic.data import _looks_like_trip_csv

    station = tmp_path / "metro-bike-share-stations-2021-07-01.csv"
    station.write_text("3000,Virtual Station,7/7/2016,N/A,Active\n")
    trip = tmp_path / "metro-trips-2021-q2.csv"
    trip.write_text("trip_id,duration,start_time,end_time,start_station\n")
    assert not _looks_like_trip_csv(station)
    assert _looks_like_trip_csv(trip)


def test_zip_namelist_via_range_against_local_server(tmp_path):
    """_zip_namelist_via_range reads only the central directory (HTTP Range)."""
    import http.server
    import threading

    from bike_network_traffic.data import _zip_namelist_via_range

    z = tmp_path / "annual.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("201307-citibike-tripdata.csv", "x\n1\n")
        zf.writestr("201308-citibike-tripdata.csv", "x\n2\n")

    class Handler(http.server.SimpleHTTPRequestHandler):
        # SimpleHTTPRequestHandler ignores Range; serve it properly here.
        def send_head(self):
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                with open(self.translate_path(self.path), "rb") as fh:
                    data = fh.read()
                spec = rng[6:].split("-", 1)
                start = len(data) - int(spec[1]) if spec[0] == "" else int(spec[0])
                end = len(data) - 1 if spec[1] == "" else int(spec[1])
                body = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                return _Body(body)
            return super().send_head()

        def log_message(self, *args):  # keep test output quiet
            pass

    class _Body:
        def __init__(self, data: bytes):
            self._data = data

        def read(self, *args):
            return self._data

        def close(self):
            pass

    import functools

    server = http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), functools.partial(Handler, directory=str(tmp_path))
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        names = _zip_namelist_via_range(f"http://127.0.0.1:{server.server_address[1]}/annual.zip")
    finally:
        server.shutdown()
    assert names == ["201307-citibike-tripdata.csv", "201308-citibike-tripdata.csv"]
