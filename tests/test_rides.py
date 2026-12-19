"""Tests for the real-ride playback tables (rides.py).

Synthetic data only — no network.
"""

import networkx as nx
import pandas as pd
import pytest

from bike_network_traffic.rides import build_rides_payload, rides_segment_traffic
from bike_network_traffic.routes import estimate_routes


def _stations() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"station_id": 0, "station_name": "A", "lat": 42.0, "lng": -71.0},
            {"station_id": 1, "station_name": "B", "lat": 42.03, "lng": -71.0},
            {"station_id": 2, "station_name": "C", "lat": 42.06, "lng": -71.0},
        ]
    )


def _stations_ab() -> pd.DataFrame:
    return _stations().head(2)


def _trips_with_times() -> pd.DataFrame:
    base = pd.Timestamp("2026-03-01 00:37:00")
    rows = []
    # (origin, destination, minutes after base). The last two rows must be
    # dropped: same-station pair and unknown station.
    for o, d, mins in [
        ("A", "B", 0),
        ("A", "B", 12),
        ("B", "A", 65),
        ("A", "C", 90),
        ("A", "A", 30),
        ("A", "GHOST", 45),
    ]:
        start = base + pd.Timedelta(minutes=mins)
        rows.append(
            {
                "start_station_name": o,
                "end_station_name": d,
                "start_time": start,
                "end_time": start + pd.Timedelta(seconds=900),
            }
        )
    return pd.DataFrame(rows)


def test_build_rides_payload_shape_and_filtering() -> None:
    p = build_rides_payload(_trips_with_times(), _stations())
    assert set(p) == {"t0", "hours", "stations", "o", "d", "t", "dur"}
    # Same-station and unknown-station rows dropped.
    assert len(p["o"]) == 4
    names = p["stations"]
    assert names.index("A") == 0
    assert names.index("B") == 1
    # t0 floors the first ride (00:37) to the hour.
    assert p["t0"] == pd.Timestamp("2026-03-01 00:00:00").value // 10**9
    # Sorted by start time; 15-min rides survive the [60, 7200] clamp as-is.
    assert p["t"] == sorted(p["t"])
    assert all(x == 900 for x in p["dur"])
    # Rides span 00:37 .. 02:07 -> three hour buckets.
    assert p["hours"] == 3
    # o/d indices agree with the stations table for the first (A -> B) ride.
    assert p["o"][0] == names.index("A")
    assert p["d"][0] == names.index("B")


def test_build_rides_payload_duration_clamp_and_missing_end() -> None:
    trips = _trips_with_times()
    # First ride "ends" 3 days later (forgotten dock) -> clamped to max_dur.
    trips.loc[0, "end_time"] = trips.loc[0, "start_time"] + pd.Timedelta(days=3)
    p = build_rides_payload(trips, _stations(), max_dur=7200)
    assert p["dur"][0] == 7200
    # No end_time column at all -> every ride falls back to min_dur.
    p2 = build_rides_payload(trips.drop(columns=["end_time"]), _stations(), min_dur=120)
    assert all(x == 120 for x in p2["dur"])


def test_build_rides_payload_sampling_is_deterministic() -> None:
    n = 1000
    trips = pd.DataFrame(
        {
            "start_station_name": ["A"] * (n // 2) + ["B"] * (n // 2),
            "end_station_name": ["B"] * (n // 2) + ["A"] * (n // 2),
            "start_time": pd.Timestamp("2026-03-01")
            + pd.to_timedelta(range(n), unit="m"),
            "end_time": pd.Timestamp("2026-03-01")
            + pd.to_timedelta(range(n), unit="m")
            + pd.Timedelta(minutes=10),
        }
    )
    p1 = build_rides_payload(trips, _stations(), max_rides=100, seed=7)
    p2 = build_rides_payload(trips, _stations(), max_rides=100, seed=7)
    assert len(p1["o"]) == 100
    assert p1 == p2


def test_build_rides_payload_requires_start_time() -> None:
    trips = _trips_with_times().drop(columns=["start_time", "end_time"])
    with pytest.raises(ValueError, match="start_time"):
        build_rides_payload(trips, _stations())


def test_build_rides_payload_empty() -> None:
    assert build_rides_payload(_trips_with_times().iloc[0:0], _stations()) == {}
    # Everything filtered out (all rows same-station):
    t = _trips_with_times()
    t["end_station_name"] = t["start_station_name"]
    assert build_rides_payload(t, _stations()) == {}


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


def test_rides_segment_traffic() -> None:
    # 3 rides in hour 0 (A->B), 2 in hour 1 (A->B) + 3 (B->A). The grid
    # corridor A->B is 3 edges, so every ride contributes 3 segment hits.
    trips = pd.DataFrame(
        [{"start_station_name": "A", "end_station_name": "B"}] * 5
        + [{"start_station_name": "B", "end_station_name": "A"}] * 3
    )
    trips["start_time"] = pd.Timestamp("2026-03-01") + pd.to_timedelta(
        [0, 0, 0, 1, 1, 2, 2, 2], unit="h"
    )
    rd = estimate_routes(trips, _stations_ab(), graph=_grid_graph())
    payload = build_rides_payload(trips, _stations_ab())
    df = rides_segment_traffic(payload, rd)
    assert list(df.columns) == ["hour", "street", "volume"]
    assert int(df["volume"].sum()) == 8 * 3
    assert int(df[df["hour"] == 0]["volume"].sum()) == 3 * 3
    assert int(df[df["hour"] == 1]["volume"].sum()) == 2 * 3
    assert int(df[df["hour"] == 2]["volume"].sum()) == 3 * 3


def test_rides_segment_traffic_empty_inputs() -> None:
    df = rides_segment_traffic({}, None)
    assert df.empty
    assert list(df.columns) == ["hour", "street", "volume"]