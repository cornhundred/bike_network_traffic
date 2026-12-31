"""Synthetic tests for the missing-infrastructure candidate pipeline.

Mirrors the repo invariant: tests never hit the network — everything runs on
tiny hand-built pyarrow tables in the routes.parquet / infra snapshot schemas.
"""

from __future__ import annotations

import math

import pyarrow as pa

from bike_network_traffic.missing import compute_missing_candidates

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
    return {
        "origin": origin,
        "destination": destination,
        "trips": trips,
        "coords": flat,
        "n_pts": n,
    }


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


def _infra_way(kind: str, lat: float) -> dict:
    """Flat [lng,lat,...] way paralleling _route's line at `lat`."""
    lng_a = -71.10
    lng_b = lng_a + 1000.0 / M_PER_DEG_LNG
    flat: list[float] = []
    for i in range(11):
        flat.extend([lng_a + (lng_b - lng_a) * i / 10, lat])
    return {"kind": kind, "coords": flat}


def _infra_table(ways: list[dict]) -> pa.Table:
    return pa.table(
        {
            "coords": pa.array([w["coords"] for w in ways], type=pa.list_(pa.float64())),
            "kind": pa.array([w["kind"] for w in ways]),
        }
    )


def _params() -> dict:
    return dict(
        coverage_radius_m=25.0,
        sample_m=20.0,
        min_route_m=150.0,
        min_uncovered_frac=0.55,
        min_run_m=80.0,
        vol_percentile=0.0,  # threshold falls to the min_trips floor (20)
        min_trips=20,
        max_runs=100,
        dedupe_m=20.0,
    )


def test_uncovered_high_traffic_route_becomes_candidate():
    lat_covered = LAT0
    lat_open = LAT0 - 2000.0 / M_PER_DEG_LAT  # ~2 km south of the infra way
    routes = _routes_table(
        [
            _route("A1", "A2", 500, lat_covered),
            _route("B1", "B2", 400, lat_open),
            _route("C1", "C2", 5, LAT0 + 0.01),  # below the min_trips floor
        ]
    )
    # A protected way ~5 m north of route A: route A is fully covered.
    infra = _infra_table([_infra_way("protected", lat_covered + 5.0 / M_PER_DEG_LAT)])

    table, stats = compute_missing_candidates(routes, infra, **_params())

    assert table.num_rows == 1
    assert table.column("trips").to_pylist() == [400]
    assert table.column("origin").to_pylist() == ["B1"]
    assert table.column("destination").to_pylist() == ["B2"]
    coords = table.column("coords").to_pylist()[0]
    assert len(coords) >= 2 * 40  # ~1 km run sampled at 20 m
    lats = coords[1::2]
    assert all(abs(lat - lat_open) < 1e-9 for lat in lats)
    assert stats["runs"] == 1


def test_coverage_kinds_shared_does_not_count_lane_does():
    lat = LAT0
    routes = _routes_table([_route("A1", "A2", 500, lat)])

    # Sharrows ("shared") are markings, not protection: still a candidate.
    infra_shared = _infra_table([_infra_way("shared", lat + 5.0 / M_PER_DEG_LAT)])
    table, _ = compute_missing_candidates(routes, infra_shared, **_params())
    assert table.num_rows == 1

    # A painted lane on the same corridor counts as coverage: no candidate.
    infra_lane = _infra_table([_infra_way("lane", lat + 5.0 / M_PER_DEG_LAT)])
    table, _ = compute_missing_candidates(routes, infra_lane, **_params())
    assert table.num_rows == 0


def test_path_kind_counts_as_coverage():
    """Bike-designated walk-only infrastructure (greenways, rail-trails,
    the West Side Bike Highway) counts as coverage — it is real riding
    infrastructure even when it does not parallel the street."""
    lat = LAT0
    routes = _routes_table([_route("A1", "A2", 500, lat)])
    infra_path = _infra_table([_infra_way("path", lat + 5.0 / M_PER_DEG_LAT)])
    table, _ = compute_missing_candidates(routes, infra_path, **_params())
    assert table.num_rows == 0


def test_defaults_are_selective():
    # Defaults (not the test params above): only the busiest 5% of OD
    # pairs, mostly-uncovered long runs — a short, realistic ask list.
    import inspect

    from bike_network_traffic.missing import compute_missing_candidates

    sig = inspect.signature(compute_missing_candidates)
    assert sig.parameters["vol_percentile"].default == 95.0
    assert sig.parameters["min_uncovered_frac"].default == 0.70
    assert sig.parameters["min_run_m"].default == 200.0
    assert sig.parameters["min_route_m"].default == 300.0
    assert sig.parameters["max_runs"].default == 500
    assert sig.parameters["dedupe_m"].default == 100.0


def test_low_traffic_and_short_routes_are_ignored():
    # Everything below the volume floor + a stub route: no candidates, empty
    # table with the right schema (the loader/widget treat it as "no layer").
    routes = _routes_table([_route("C1", "C2", 5, LAT0)])
    infra = _infra_table([])
    table, stats = compute_missing_candidates(routes, infra, **_params())
    assert table.num_rows == 0
    assert table.schema.names == ["trips", "origin", "destination", "n_pts", "coords"]
    assert stats["runs"] == 0
