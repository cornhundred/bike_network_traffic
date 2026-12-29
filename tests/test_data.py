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
