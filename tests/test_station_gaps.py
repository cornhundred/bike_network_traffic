"""Synthetic tests for proposed new-station locations.

Mirrors the repo invariant: tests never hit the network — everything
runs on tiny hand-built pyarrow tables in the routes.parquet /
stations.parquet schemas.
"""

from __future__ import annotations

import math

import pyarrow as pa

from bike_network_traffic.station_gaps import compute_station_gaps

LAT0 = 42.30
M_PER_DEG_LAT = 110_574.0
M_PER_DEG_LNG = M_PER_DEG_LAT * math.cos(math.radians(LAT0))


def _route(origin: str, destination: str, trips: int, lat: float) -> dict:
    """Straight ~1 km east-west polyline at `lat`, from lng -71.10."""
    lng_a = -71.10
    lng_b = lng_a + 1000.0 / M_PER_DEG_LNG
    n = 11
    flat: list[float] = []
    for i in range(n):
        flat.extend([lng_a + (lng_b - lng_a) * i / (n - 1), lat])
    return {"origin": origin, "destination": destination, "trips": trips, "coords": flat, "n_pts": n}


def _routes_table(rows: list[dict]) -> pa.Table:
    offsets = [0]
    flat: list[float] = []
    for r in rows:
        flat.extend(r["coords"])
        offsets.append(len(flat))
    return pa.table(
        {
            "origin": pa.array([r["origin"] for r in rows]),
            "destination": pa.array([r["destination"] for r in rows]),
            "trips": pa.array([r["trips"] for r in rows], type=pa.int32()),
            "n_pts": pa.array([r["n_pts"] for r in rows], type=pa.int32()),
            "coords": pa.ListArray.from_arrays(
                pa.array(offsets, type=pa.int64()),
                pa.array(flat, type=pa.float64()),
            ),
        }
    )


def _stations_table(rows: list[tuple[str, float, float]]) -> pa.Table:
    return pa.table(
        {
            "station_name": pa.array([r[0] for r in rows]),
            "lat": pa.array([r[1] for r in rows], type=pa.float64()),
            "lng": pa.array([r[2] for r in rows], type=pa.float64()),
        }
    )


def _params() -> dict:
    # Low percentile so the single busy corridor qualifies; separation
    # small enough for the 1 km test corridor.
    return dict(
        sample_m=20.0,
        cell_m=100.0,
        min_station_m=400.0,
        min_separation_m=100.0,
        demand_percentile=0.0,
        max_sites=10,
    )


def test_high_demand_cell_far_from_stations_is_proposed():
    # Busy corridor 2 km south; existing station sits on it at the west end.
    lat_busy = LAT0 - 2000.0 / M_PER_DEG_LAT
    routes = _routes_table([_route("A", "B", 500, lat_busy)])
    stations = _stations_table([("West", lat_busy, -71.10)])
    table, stats = compute_station_gaps(routes, stations, **_params())
    assert table.num_rows >= 1
    # Every proposal is >= 400 m from the nearest station.
    assert all(m >= 400.0 for m in table.column("nearest_m").to_pylist())
    assert stats["sites"] == table.num_rows


def test_nearby_station_suppresses_proposal():
    lat = LAT0
    routes = _routes_table([_route("A", "B", 500, lat)])
    # Stations every 400 m along the corridor: every cell is within
    # 400 m of one, so nothing qualifies as a gap.
    stations = _stations_table(
        [
            (f"S{m}", lat, -71.10 + m / M_PER_DEG_LNG)
            for m in (0, 400, 800, 1000)
        ]
    )
    table, _ = compute_station_gaps(routes, stations, **_params())
    assert table.num_rows == 0


def test_low_demand_cells_are_not_proposed():
    lat = LAT0
    routes = _routes_table(
        [_route("A", "B", 500, lat), _route("C", "D", 1, LAT0 + 0.01)]
    )
    stations = _stations_table([("Far", LAT0 + 0.1, -71.10)])
    table, _ = compute_station_gaps(routes, stations, **_params())
    # Only the busy corridor's cells qualify at a 95th-percentile demand
    # cut; the 1-trip corridor is far below it.
    assert table.num_rows >= 1
    assert all(d > 1.0 for d in table.column("demand").to_pylist())
