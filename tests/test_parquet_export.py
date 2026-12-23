"""Tests for the parquet sidecar export (parquet_export.py).

Synthetic data only — no network.
"""

import json

import networkx as nx
import pandas as pd
import pytest

pyarrow = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

from bike_network_traffic.parquet_export import (  # noqa: E402
    SCHEMA_VERSION,
    export_month,
    overlay_tables,
    rides_table,
    routes_table,
    streets_table,
)
from bike_network_traffic.rides import build_rides_payload  # noqa: E402
from bike_network_traffic.routes import RouteData, estimate_routes  # noqa: E402


def _grid_graph() -> nx.MultiDiGraph:
    """4x4 grid graph with osmnx-style ``(lng, lat)`` node ids."""
    g = nx.MultiDiGraph()
    nodes = {}
    for i in range(4):
        for j in range(4):
            nodes[(i, j)] = (-71.0 + 0.01 * j, 42.0 + 0.01 * i)
    for (i, j), n in nodes.items():
        for di, dj in [(0, 1), (1, 0), (0, -1), (-1, 0)]:
            if (i + di, j + dj) in nodes:
                g.add_edge(n, nodes[(i + di, j + dj)], length=1.0, name=f"Test St {i}")
    return g


def _stations() -> pd.DataFrame:
    # Coordinates match grid nodes (0,0), (3,0) and (3,3) so all snap.
    return pd.DataFrame(
        [
            {"station_id": 0, "station_name": "A", "lat": 42.00, "lng": -71.00},
            {"station_id": 1, "station_name": "B", "lat": 42.03, "lng": -71.00},
            {"station_id": 2, "station_name": "C", "lat": 42.03, "lng": -70.97},
        ]
    )


def _trips() -> pd.DataFrame:
    base = pd.Timestamp("2026-03-01 00:37:00")
    rows = []
    # (origin, destination, minutes after base). The last ride lands on the
    # next day so the rides table spans two day-aligned row groups.
    for o, d, mins in [
        ("A", "B", 0),
        ("A", "B", 12),
        ("B", "A", 65),
        ("A", "C", 90),
        ("A", "C", 100),
        ("B", "C", 24 * 60 + 5),
    ]:
        start = base + pd.Timedelta(minutes=mins)
        rows.append(
            {
                "start_station_name": o,
                "end_station_name": d,
                "start_time": start,
                "end_time": start + pd.Timedelta(seconds=600),
            }
        )
    return pd.DataFrame(rows)


def _route_data() -> RouteData:
    return estimate_routes(_trips(), _stations(), graph=_grid_graph())


def _n_routable(rd: RouteData) -> int:
    return len([r for r in rd.routes if len(r.get("path") or []) >= 2])


def test_routes_table_schema_sorting_and_coords() -> None:
    rd = _route_data()
    tbl = routes_table(rd)
    assert tbl.schema.names == ["origin", "destination", "trips", "exact", "n_pts", "coords"]
    assert tbl.num_rows == _n_routable(rd)
    # Busiest OD pairs first (A->B has 2 trips, the others 1).
    trips_col = tbl.column("trips").to_pylist()
    assert trips_col == sorted(trips_col, reverse=True)
    assert trips_col[0] == 2
    # coords round-trip: flattened [lng, lat, ...]; simplification preserves
    # endpoints, so the first vertex must equal the route's first point.
    first_origin = tbl.column("origin")[0].as_py()
    first_path = next(r for r in rd.routes if r["origin"] == first_origin)
    coords = tbl.column("coords")[0].as_py()
    assert len(coords) == 2 * tbl.column("n_pts")[0].as_py()
    assert coords[:2] == list(first_path["path"][0])


def test_routes_table_skips_degenerate_paths() -> None:
    rd = RouteData(
        routes=[
            {"origin": "A", "destination": "B", "path": [[-71.0, 42.0]], "trips": 5, "exact": True},
            {
                "origin": "C",
                "destination": "D",
                "path": [[-71.0, 42.0], [-70.9, 42.1]],
                "trips": 3,
                "exact": False,
            },
        ]
    )
    tbl = routes_table(rd)
    assert tbl.num_rows == 1
    assert tbl.column("origin")[0].as_py() == "C"
    assert tbl.column("exact")[0].as_py() is False


def test_rides_table_day_alignment_and_empty() -> None:
    rides = build_rides_payload(_trips(), _stations())
    tbl = rides_table(rides)
    assert tbl.schema.names == ["day", "t", "dur", "o", "d"]
    assert tbl.num_rows == len(rides["t"])
    days = tbl.column("day").to_pylist()
    assert days == sorted(days)  # day-sorted for row-group alignment
    assert set(days) == {0, 1}  # the 24h+5min ride lands on day 1
    # Empty payload keeps the schema with zero rows.
    empty = rides_table(None)
    assert empty.num_rows == 0
    assert empty.column_names == tbl.column_names


def test_overlay_tables_sorted_and_filtered() -> None:
    rd = RouteData(
        routes=[],
        edge_flow={("a", "b"): 1.0, ("c", "d"): 9.0, ("e", "f"): 5.0},
        edge_geometry={
            ("a", "b"): [[-71.0, 42.0], [-70.9, 42.1]],
            ("c", "d"): [[-71.1, 42.0], [-71.0, 42.1], [-70.9, 42.2]],
            # ("e", "f") deliberately has no geometry -> skipped
        },
        node_flow={7: 2.0, 8: 6.0, 9: 4.0},
        node_coords={7: (-71.0, 42.0), 8: (-71.1, 42.1)},
        # node 9 has no coords -> skipped
    )
    edges, hotspots = overlay_tables(rd)
    # edges: busiest first, geometry-less edge dropped
    assert edges.column("volume").to_pylist() == [9.0, 1.0]
    assert edges.num_rows == 2
    # hotspots: busiest first, coord-less node dropped
    assert hotspots.column("volume").to_pylist() == [6.0, 2.0]
    assert hotspots.column("lng").to_pylist() == [-71.1, -71.0]
    # coords round-trip as flattened [lng, lat, ...]
    coords = edges.column("coords")[0].as_py()
    assert coords == [-71.1, 42.0, -71.0, 42.1, -70.9, 42.2]


def test_export_month_roundtrip(tmp_path) -> None:
    rd = _route_data()
    rides = build_rides_payload(_trips(), _stations())
    out = tmp_path / "data" / "testcity" / "2026-03"
    manifest = export_month(rd, rides, "testcity", 2026, 3, out, compression="snappy")

    assert (out / "routes.parquet").exists()
    assert (out / "rides.parquet").exists()
    assert (out / "edges.parquet").exists()
    assert (out / "hotspots.parquet").exists()
    assert (out / "manifest.json").exists()

    rt = pq.read_table(out / "routes.parquet")
    assert rt.num_rows == manifest["n_routes"] == _n_routable(rd)
    rp = pq.ParquetFile(out / "rides.parquet")
    assert rp.metadata.num_rows == manifest["n_rides"] == len(rides["t"])
    # One row group per calendar day covered by the rides.
    n_days = len({t // 86400 for t in rides["t"]})
    assert rp.metadata.num_row_groups == n_days == 2

    m = json.loads((out / "manifest.json").read_text())
    assert m["schema_version"] == SCHEMA_VERSION
    assert (m["city"], m["year"], m["month"]) == ("testcity", 2026, 3)
    assert m["t0"] == rides["t0"] and m["hours"] == rides["hours"]
    assert "A" in m["stations"]
    assert m["files"]["routes.parquet"]["bytes"] > 0
    assert m["files"]["rides.parquet"]["bytes"] > 0

    # Re-running is idempotent (same layout, no error).
    export_month(rd, rides, "testcity", 2026, 3, out, compression="snappy")
    assert pq.read_table(out / "routes.parquet").num_rows == rt.num_rows


def test_export_month_without_rides(tmp_path) -> None:
    rd = _route_data()
    out = tmp_path / "out"
    manifest = export_month(rd, None, "testcity", 2026, 3, out, compression="snappy")
    assert manifest["t0"] is None and manifest["n_rides"] == 0
    assert manifest["n_routes"] == _n_routable(rd)
    rp = pq.ParquetFile(out / "rides.parquet")
    assert rp.metadata.num_rows == 0


def test_streets_table_and_export(tmp_path) -> None:
    rd = _route_data()
    tbl = streets_table(rd)
    assert tbl is not None
    assert tbl.schema.names == ["street", "station", "share"]
    # Rows are sorted busiest street first; each street forms one contiguous
    # run (the export relies on this to write one row group per street).
    streets = tbl.column("street").to_pylist()
    seen: set[str] = set()
    prev = None
    for s in streets:
        if s != prev:
            assert s not in seen, "street rows not contiguous"
            seen.add(s)
            prev = s
    n_streets = len(set(streets))
    out = tmp_path / "data"
    manifest = export_month(
        rd,
        build_rides_payload(_trips(), _stations()),
        "testcity",
        2026,
        3,
        out,
        compression="snappy",
    )
    assert (out / "streets.parquet").exists()
    assert "streets.parquet" in manifest["files"]
    assert manifest["files"]["streets.parquet"]["rows"] == tbl.num_rows
    st = pq.ParquetFile(out / "streets.parquet")
    assert st.metadata.num_rows == tbl.num_rows
    assert st.metadata.num_row_groups == n_streets
    long = tbl.to_pandas()
    # Shares are fractions of each station's routed outbound trips: zero
    # pairs are dropped, every cell lies in (0, 1], and column sums average
    # the named streets per trip (>= 1 on the fully-named grid) — not 1.0.
    assert (long["share"] > 0).all()
    assert (long["share"] <= 1).all()
    sums = long.groupby("station")["share"].sum()
    assert (sums >= 1.0).all()
    # Round-trip: pivoting the sparse sidecar and filling zeros reproduces
    # the in-memory matrix exactly.
    mat = rd.street_station_matrix()
    wide = long.pivot(index="street", columns="station", values="share").fillna(0.0)
    pd.testing.assert_frame_equal(
        wide.reindex(index=mat.index, columns=mat.columns).fillna(0.0), mat
    )


def test_write_group_aligned_unsorted_runs(tmp_path) -> None:
    # Regression: np.unique(..., return_index=True) reports first occurrences
    # in *sorted-value* order. For contiguous-but-unsorted runs (the streets
    # table is ordered busiest-first, not alphabetically) that scrambles the
    # slices and duplicates rows on write — Boston's first export came out
    # with 443M rows instead of 1.2M. Boundaries must come from value
    # changes, and the round-trip must preserve rows, order, and grouping.
    from bike_network_traffic.parquet_export import _write_group_aligned

    tbl = pyarrow.table(
        {
            "street": ["zulu", "zulu", "alpha", "alpha", "mike"],
            "v": [1, 2, 3, 4, 5],
        }
    )
    path = tmp_path / "g.parquet"
    _write_group_aligned(tbl, path, "snappy", "street")
    back = pq.read_table(path)
    assert back.num_rows == 5
    assert back.column("street").to_pylist() == ["zulu", "zulu", "alpha", "alpha", "mike"]
    assert back.column("v").to_pylist() == [1, 2, 3, 4, 5]
    assert pq.ParquetFile(path).metadata.num_row_groups == 3
