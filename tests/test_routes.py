"""Tests for the street-network route estimator (routes.py).

Uses a tiny synthetic grid graph so no network/OSMnx download is needed.
"""

import networkx as nx
import pandas as pd

from bike_network_traffic.routes import (
    OD_KEY_SEP,
    RouteData,
    _edge_allowed_bike,
    estimate_routes,
    snap_stations,
)


def test_edge_allowed_bike_walk_only_override() -> None:
    """Bike-designated walk-only ways pass the filter; plain footway does not."""
    # Plain footway: excluded (OSMnx bike preset behavior). Note OSMnx's
    # preset does NOT exclude highway=pedestrian, so that stays allowed.
    assert _edge_allowed_bike({"highway": "footway"}) is False
    assert _edge_allowed_bike({"highway": "pedestrian"}) is True
    # ...but explicitly bike-designated footways ARE bike infrastructure
    # (West Side Bike Highway / Linear Park / Green Line Extension class).
    assert _edge_allowed_bike({"highway": "footway", "bicycle": "designated"}) is True
    assert (
        _edge_allowed_bike({"highway": "pedestrian", "bicycle": "designated_both_ways"})
        is True
    )
    assert _edge_allowed_bike({"highway": "footway", "bicycle": "permissive"}) is True
    # Hard exclusions win even with a bicycle tag (never rideable).
    assert _edge_allowed_bike({"highway": "steps", "bicycle": "designated"}) is False
    # bicycle=no still excludes everything.
    assert _edge_allowed_bike({"highway": "residential", "bicycle": "no"}) is False
    # Regular streets unchanged.
    assert _edge_allowed_bike({"highway": "residential"}) is True
    assert _edge_allowed_bike({"highway": "cycleway"}) is True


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
    # vertices are node endpoints; the edges exist in the graph, so
    # exact stays True).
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


def test_unroutable_pairs_dropped_not_crow_flights() -> None:
    """Unreachable destinations are dropped — never a straight-line fallback.

    Station C sits on a disconnected component, so A -> C can never be
    routed through the network. The pair must be absent from rd.routes /
    by_od / the widget payload (it used to ship as a straight "as the crow
    flies" station-to-station line with exact=False).
    """
    g = _grid_graph()
    # Disconnected two-node component far from the grid.
    iso = [(-80.0, 40.0), (-80.01, 40.0)]
    g.add_edge(iso[0], iso[1], length=1.0, name="Isolated St")
    g.add_edge(iso[1], iso[0], length=1.0, name="Isolated St")
    stations = pd.concat(
        [
            _stations(),
            pd.DataFrame(
                [{"station_id": 2, "station_name": "C", "lat": 40.0, "lng": -80.0}]
            ),
        ],
        ignore_index=True,
    )
    trips = pd.DataFrame(
        [{"start_station_name": "A", "end_station_name": "C"}] * 3
        + [{"start_station_name": "A", "end_station_name": "B"}] * 5
    )
    rd = estimate_routes(trips, stations, graph=g)
    # The routable pair survives; the unroutable one is fully dropped.
    assert f"A{OD_KEY_SEP}B" in rd.by_od
    assert f"A{OD_KEY_SEP}C" not in rd.by_od
    assert not any(r["origin"] == "A" and r["destination"] == "C" for r in rd.routes)
    # ... and never reaches the widget payload as a straight line either.
    payload = rd.to_widget_payload()
    assert set(payload["route_by_od"]) == {f"A{OD_KEY_SEP}B"}


def test_route_data_top_helpers() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    top_s = rd.top_streets(2)
    assert len(top_s) == 2
    assert set(top_s.columns) == {"street", "volume"}
    top_i = rd.top_intersections(2)
    assert len(top_i) == 2
    assert set(top_i.columns) == {"lat", "lng", "volume"}


def test_street_station_matrix_and_table() -> None:
    rd = estimate_routes(_trips(), _stations(), graph=_grid_graph())
    mat = rd.street_station_matrix()
    assert mat is not None
    # Rows = named streets, cols = stations (origins).
    assert set(mat.columns) == {"A", "B"}
    assert mat.index.name == "street"
    # Both OD pairs ride the same 3-street corridor (routes carry undirected
    # segment keys, so both directions share a street's name): every
    # outbound trip uses every street -> each cell is a full share (1.0) and
    # column sums average the streets per trip (3.0), not 1.0 — shares are
    # fractions of the station's *outbound trips*.
    assert (mat.values == 1.0).all()
    assert mat.sum(axis=0).tolist() == [3.0, 3.0]

    long = rd.streets_table()
    assert list(long.columns) == ["street", "station", "share"]
    # Long table is the exact flattening of the matrix.
    assert len(long) == mat.size
    wide = long.pivot(index="street", columns="station", values="share")
    pd.testing.assert_frame_equal(wide.reindex(index=mat.index, columns=mat.columns), mat)


def test_street_station_matrix_empty() -> None:
    rd = RouteData()
    assert rd.street_station_matrix() is None
    assert rd.streets_table() is None
    # Routes with no named segments (empty edge_names) also yield None.
    rd2 = RouteData(
        routes=[
            {
                "origin": "A",
                "destination": "B",
                "path": [[-71.0, 42.0], [-70.9, 42.1]],
                "trips": 4,
                "exact": True,
                "edges": [(1, 2)],
            }
        ],
        edge_names={(1, 2): ""},
    )
    assert rd2.street_station_matrix() is None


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
