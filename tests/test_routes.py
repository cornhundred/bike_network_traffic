"""Tests for the street-network route estimator (routes.py).

Uses a tiny synthetic grid graph so no network/OSMnx download is needed.
"""

import networkx as nx
import pandas as pd

from bike_network_traffic.routes import (
    OD_KEY_SEP,
    RouteData,
    estimate_routes,
    snap_stations,
)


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
    return pd.DataFrame(
        [
            {"station_id": 0, "station_name": "A", "lat": 42.0, "lng": -71.0},
            {"station_id": 1, "station_name": "B", "lat": 42.03, "lng": -71.0},
        ]
    )


def _trips() -> pd.DataFrame:
    return pd.DataFrame(
        [{"start_station_name": "A", "end_station_name": "B"}] * 5
        + [{"start_station_name": "B", "end_station_name": "A"}] * 3
    )


def test_snap_stations_nearest_node() -> None:
    snap = snap_stations(_stations(), _grid_graph())
    assert set(snap) == {"A", "B"}
    assert snap["A"] == (-71.0, 42.0)
    assert snap["B"] == (-71.0, 42.03)


def test_estimate_routes_paths_and_flow() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    assert len(rd.routes) == 2
    ab = next(r for r in rd.routes if r["origin"] == "A")
    assert ab["trips"] == 5
    # Path follows the grid corridor A -> B (no OSM `geometry` attrs, so
    # vertices are node endpoints; exact=False is expected here).
    assert ab["path"] == [
        [-71.0, 42.0],
        [-71.0, 42.01],
        [-71.0, 42.02],
        [-71.0, 42.03],
    ]
    # Both directions paint the same 3 corridor edges.
    assert sum(rd.edge_flow.values()) == (5 + 3) * 3
    assert len(rd.edge_flow) == 3
    assert sum(rd.node_flow.values()) >= 5 * 4
    # Aggregates are sorted by volume, descending.
    vol = rd.street_traffic["volume"].tolist()
    assert vol == sorted(vol, reverse=True)
    vol = rd.intersection_traffic["volume"].tolist()
    assert vol == sorted(vol, reverse=True)


def test_route_data_top_helpers() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    top_s = rd.top_streets(2)
    assert len(top_s) == 2
    assert set(top_s.columns) == {"street", "volume"}
    top_i = rd.top_intersections(2)
    assert len(top_i) == 2
    assert set(top_i.columns) == {"lat", "lng", "volume"}


def test_to_widget_payload() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    p = rd.to_widget_payload()
    assert set(p) == {"route_paths", "route_by_od", "route_edges", "route_hotspots"}
    assert len(p["route_paths"]) >= 1
    assert set(p["route_by_od"]) == {f"A{OD_KEY_SEP}B", f"B{OD_KEY_SEP}A"}
    assert len(p["route_edges"]) >= 1
    assert all(len(e["path"]) >= 2 for e in p["route_edges"])
    assert len(p["route_hotspots"]) >= 1
    # OD lookup indices point at real paths.
    for idx in p["route_by_od"].values():
        assert 0 <= idx < len(p["route_paths"])


def test_empty_route_data_roundtrip() -> None:
    rd = RouteData()
    p = rd.to_widget_payload()
    assert p == {
        "route_paths": [],
        "route_by_od": {},
        "route_edges": [],
        "route_hotspots": [],
    }
    assert rd.top_streets().empty
    assert rd.top_intersections().empty


def test_estimate_routes_requires_city_or_graph() -> None:
    try:
        estimate_routes(_trips(), _stations())
    except ValueError as e:
        assert "city" in str(e)
    else:
        raise AssertionError("expected ValueError")


def test_route_by_od_index_and_segment_edges() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    key = f"A{OD_KEY_SEP}B"
    assert key in rd.by_od
    entry = rd.by_od[key]
    # The index points at the very same route dict as the routes list.
    assert entry is next(r for r in rd.routes if r["origin"] == "A")
    # Each routed pair records the undirected segments its path crosses.
    assert len(entry["edges"]) == 3
    assert all(k in rd.edge_flow for k in entry["edges"])
    names = rd.segment_names("A", "B")
    assert len(names) == 3
    assert all(str(n).startswith("Test St") for n in names)
    # Fallback (unroutable) pairs are indexed too, with no edges.
    assert rd.segment_names("A", "MISSING") == []