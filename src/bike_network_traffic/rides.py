"""Real-ride playback tables for the widget's month timeline.

:func:`build_rides_payload` turns the normalized trip table from
:func:`bike_network_traffic.get_bike_data` — which carries a ``start_time``
column for every supported vendor — into a compact columnar wire format the
JS ride player streams through the month at an adjustable speed. Every ride
references a *real observed* OD pair, and since
:func:`bike_network_traffic.routes.estimate_routes` routes every observed
OD pair over the street network, each real ride has a pre-computed street
polyline to animate along (``routes_payload.route_by_od``).

:func:`rides_segment_traffic` closes the loop for analysis: combined with
the per-OD ``edges`` lists in :attr:`RouteData.by_od`, it attributes every
real ride to the street segments it crosses, yielding hour-by-hour street
traffic derived from the actual trips rather than the OD-count estimate.

Usage::

    from bike_network_traffic import get_bike_data, build_rides_payload, estimate_routes
    from bike_network_traffic.rides import rides_segment_traffic

    ds = get_bike_data("boston", year=2026, month=3, return_trips=True)
    rides = build_rides_payload(ds.trips, ds.stations)   # widget wire format
    rd = estimate_routes(ds.trips, ds.stations, city="boston")
    hourly = rides_segment_traffic(rides, rd)            # hour, street, volume
    hourly[hourly.hour == 8].nlargest(10, "volume")      # 8am's busiest streets
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from bike_network_traffic.routes import OD_KEY_SEP

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["build_rides_payload", "rides_segment_traffic"]


def build_rides_payload(
    trips: pd.DataFrame,
    stations: pd.DataFrame,
    *,
    max_rides: int | None = None,
    seed: int = 0,
    min_dur: float = 60.0,
    max_dur: float = 7200.0,
) -> dict[str, Any]:
    """Build the real-ride playback wire format from a timestamped trip table.

    Parameters
    ----------
    trips
        Normalized trip table from :func:`bike_network_traffic.get_bike_data`
        with a ``start_time`` column (added automatically when the source
        CSVs carry ``started_at``/``starttime``), and optionally ``end_time``.
    stations
        Canonical station table (``station_name`` column).
    max_rides
        Cap on the number of rides shipped. ``None`` keeps every ride; when
        the table is larger, a uniform random sample of ``max_rides`` is
        taken (deterministic under ``seed``), which preserves the hour-of-day
        shape of the timeline while bounding the embedded payload.
    seed
        Sampling seed (only used when ``max_rides`` truncates).
    min_dur, max_dur
        Duration clamp (seconds) applied to each ride's ``ended_at -
        started_at`` so a forgotten dock doesn't hang one dot on screen.
        Missing end times fall back to ``min_dur``.

    Returns
    -------
    dict
        Columnar payload, sorted by start time::

            {
              "t0": int,          # epoch seconds of the timeline start
                                  # (floored to the hour containing the first ride)
              "hours": int,       # number of hour buckets covered
              "stations": [name], # station names, indexed by o/d below
              "o": [int],         # origin station index per ride
              "d": [int],         # destination station index per ride
              "t": [int],         # ride start, seconds since t0
              "dur": [int],       # ride duration, seconds (clamped)
            }

        Rides with the same origin and destination, missing stations, or a
        missing ``start_time`` are dropped; returns ``{}`` when nothing
        survives. Empty payloads keep the widget's playback bar hidden.
    """
    import numpy as np
    import pandas as pd

    if trips is None or len(trips) == 0:
        return {}
    if "start_time" not in trips.columns:
        raise ValueError(
            "build_rides_payload needs a 'start_time' column on trips; "
            "get_bike_data adds it automatically when the source CSVs carry "
            "timestamps (started_at / starttime)."
        )
    df = trips.dropna(subset=["start_station_name", "end_station_name", "start_time"])
    df = df[df["start_station_name"].astype(str) != df["end_station_name"].astype(str)]
    names = stations["station_name"].astype(str).unique()
    name_set = set(names.tolist())
    df = df[
        df["start_station_name"].astype(str).isin(name_set)
        & df["end_station_name"].astype(str).isin(name_set)
    ]
    if len(df) == 0:
        return {}
    if max_rides is not None and len(df) > int(max_rides):
        df = df.sample(n=int(max_rides), random_state=int(seed))

    # Duration from ended_at - started_at when available; clamped so a
    # multi-day "ride" (forgotten dock) doesn't hang one dot on screen.
    if "end_time" in df.columns:
        dur = (df["end_time"] - df["start_time"]).dt.total_seconds()
    else:
        dur = pd.Series(np.zeros(len(df)), index=df.index, dtype=float)
    dur = dur.fillna(0.0).clip(lower=float(min_dur), upper=float(max_dur))
    dur = dur.round().astype("int64")

    # Timeline origin: floor the first ride's start to the hour so the
    # scrubber's hour buckets line up with wall-clock hours.
    t0_ts = pd.Timestamp(df["start_time"].min()).floor("h")
    t0 = int(t0_ts.value // 10**9)
    t = ((df["start_time"] - t0_ts).dt.total_seconds()).fillna(0.0).astype("int64")

    order = np.argsort(t.to_numpy(), kind="stable")
    t_sorted = t.to_numpy()[order]
    hours = int(t_sorted[-1] // 3600) + 1

    index_of = {str(name): i for i, name in enumerate(names)}
    o = df["start_station_name"].astype(str).map(index_of).to_numpy(dtype=np.int64)[order]
    d = df["end_station_name"].astype(str).map(index_of).to_numpy(dtype=np.int64)[order]

    return {
        "t0": t0,
        "hours": hours,
        "stations": [str(n) for n in names],
        "o": o.tolist(),
        "d": d.tolist(),
        "t": t_sorted.tolist(),
        "dur": dur.to_numpy()[order].tolist(),
    }


def rides_segment_traffic(
    rides_payload: dict[str, Any],
    route_data: Any,
) -> pd.DataFrame:
    """Hour-by-hour street-segment volumes from real rides + pre-computed routes.

    Every ride in ``rides_payload`` is attributed to each street segment its
    OD pair's pre-computed route crosses (``route_data.by_od[key]["edges"]``),
    bucketed by the ride's start hour. Returns a tidy DataFrame
    ``[hour, street, volume]`` sorted by hour then descending volume — one
    row per (hour, segment) that carried at least one real ride. Unnamed
    segments carry an empty ``street``; rides whose OD pair couldn't be
    routed (unsnappable endpoints) are skipped.

    This is the analysis payoff of pre-calculating a route for every real
    ride: hour-resolved per-street bike traffic derived from the actual trip
    timeline rather than the aggregated OD-count estimate in
    :attr:`RouteData.street_traffic`.

    Cost is O(total route edges across rides) — comfortable for a month of
    Boston-sized data; for the largest months pass a sampled payload
    (``max_rides=`` in :func:`build_rides_payload`).
    """
    import numpy as np
    import pandas as pd

    empty = pd.DataFrame(columns=["hour", "street", "volume"])
    if not rides_payload or route_data is None or not getattr(route_data, "by_od", None):
        return empty
    names = list(rides_payload.get("stations") or [])
    o = rides_payload.get("o") or []
    d = rides_payload.get("d") or []
    t = rides_payload.get("t") or []
    if not (names and o and d and t) or not (len(o) == len(d) == len(t)):
        return empty

    edge_ids = list(route_data.edge_flow.keys())
    if not edge_ids:
        return empty
    edge_ix = {key: i for i, key in enumerate(edge_ids)}
    n_edges = len(edge_ids)

    # One pass over the rides: collect (start hour, edge ids) for every ride
    # whose OD pair has a pre-computed route.
    ride_hours: list[int] = []
    lens: list[int] = []
    edge_chunks: list[Any] = []
    for i in range(len(o)):
        entry = route_data.by_od.get(f"{names[o[i]]}{OD_KEY_SEP}{names[d[i]]}")
        edges = entry.get("edges") if entry else None
        if not edges:
            continue
        ids = [edge_ix[e] for e in edges if e in edge_ix]
        if not ids:
            continue
        ride_hours.append(int(t[i]) // 3600)
        lens.append(len(ids))
        edge_chunks.append(np.asarray(ids, dtype=np.int64))
    if not edge_chunks:
        return empty

    # Flatten to (hour, edge) hits and bincount the pair space.
    hours_rep = np.repeat(
        np.asarray(ride_hours, dtype=np.int64), np.asarray(lens, dtype=np.int64)
    )
    edges_rep = np.concatenate(edge_chunks)
    vol = np.bincount(hours_rep * n_edges + edges_rep)
    nonzero = np.nonzero(vol)[0]
    df = pd.DataFrame(
        {
            "hour": nonzero // n_edges,
            "street": [route_data.edge_names.get(edge_ids[j], "") for j in nonzero % n_edges],
            "volume": vol[nonzero].astype(int),
        }
    )
    return df.sort_values(["hour", "volume"], ascending=[True, False]).reset_index(drop=True)