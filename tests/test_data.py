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


def test_extract_csvs_rejects_non_archive(tmp_path):
    bad = tmp_path / "thing.bin"
    bad.write_bytes(b"\x00\x01")
    with pytest.raises(ValueError, match="neither a zip nor a CSV"):
        _extract_csvs(bad)