"""Row-group-aligned parquet sidecars for the widget's two big payloads.

The widget HTML embeds ``routes_payload`` and ``rides_payload`` as JSON, which
lands in the 60-350 MB range for full-coverage cities (an NYC 2026-03 rebuild
is ~354 MB — past GitHub's 100 MB per-file git limit, so those builds cannot
even be committed). This module writes the same wire data as parquet files
that the front-end streams over HTTP range requests (GitHub Pages serves
``Accept-Ranges: bytes`` + ``Access-Control-Allow-Origin: *``, verified),
fetching only the row groups / columns a given view needs:

- ``routes.parquet`` — one row per routed OD pair, busiest first:
  ``origin``, ``destination``, ``trips``, ``exact``, ``n_pts``, ``coords``
  (flattened ``[lng, lat, lng, lat, ...]`` doubles, simplified like
  ``RouteData.to_widget_payload``). Row groups of ``route_row_group_size``
  ODs; sorted busiest-first so the first row groups carry the dominant
  flow and a viewer can draw before the tail streams in.
- ``rides.parquet`` — one row per real ride, start-time sorted with one row
  group per calendar day (``day``, ``t``, ``dur``, ``o``, ``d``), so the
  month scrubber fetches only the days around the playhead.
- ``manifest.json`` — timeline metadata (``t0``, ``hours``), the station name
  table, counts, compression, file list, and ``schema_version``.

Measured on Boston 2026-03 (zstd): routes 6.3 MB vs 50.7 MB JSON, rides
2.2 MB vs 5.8 MB JSON.

Usage::

    from bike_network_traffic import get_bike_data, estimate_routes
    from bike_network_traffic.rides import build_rides_payload
    from bike_network_traffic.parquet_export import export_month

    ds = get_bike_data("boston", year=2026, month=3, return_trips=True)
    rd = estimate_routes(ds.trips, ds.stations, city="boston")
    rides = build_rides_payload(ds.trips, ds.stations)
    export_month(rd, rides, "boston", 2026, 3, "data/boston/2026-03")
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from bike_network_traffic.routes import OD_KEY_SEP, _simplify_path

if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa

    from bike_network_traffic.routes import RouteData

__all__ = [
    "SCHEMA_VERSION",
    "build_manifest",
    "export_month",
    "overlay_tables",
    "rides_table",
    "routes_table",
    "streets_table",
]

log = logging.getLogger(__name__)

# Bump when the parquet/manifest wire format changes; consumers check this.
SCHEMA_VERSION = 2

DEFAULT_COMPRESSION = "zstd"
# OD rows per routes row group: big enough that one range fetch covers a
# useful slice of the busiest traffic, small enough that the tail streams in.
DEFAULT_ROUTE_ROW_GROUP_SIZE = 5000

_SECONDS_PER_DAY = 86_400


def _require_pyarrow() -> tuple[Any, Any]:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as e:  # pragma: no cover - depends on environment
        raise ImportError(
            "parquet_export requires pyarrow. Install it with: "
            "pip install 'bike_network_traffic[export]'  (or: uv sync --extra export)"
        ) from e
    return pa, pq


def routes_table(rd: RouteData) -> pa.Table:
    """One row per routed OD pair (busiest first), polylines simplified.

    Skips routes whose path has fewer than two vertices (unroutable pairs
    with no station coordinates either), mirroring ``to_widget_payload``.
    ``coords`` is a flat ``list<double>`` of ``[lng, lat, lng, lat, ...]``;
    ``n_pts`` gives the vertex count so a consumer can reshape without
    scanning. Rows are sorted by descending ``trips`` so row-group-aligned
    progressive loading sees the dominant OD flow first.
    """
    import numpy as np

    pa, _ = _require_pyarrow()

    origins: list[str] = []
    destinations: list[str] = []
    trips: list[int] = []
    exacts: list[bool] = []
    n_pts: list[int] = []
    coord_chunks: list[Any] = []
    offsets: list[int] = [0]
    total = 0
    for r in sorted(rd.routes, key=lambda r: -float(r.get("trips", 0))):
        path = r.get("path") or []
        if len(path) < 2:
            continue
        simplified = _simplify_path(path)
        n = len(simplified)
        arr = np.asarray(simplified, dtype=np.float64).ravel()
        coord_chunks.append(arr)
        total += 2 * n
        offsets.append(total)
        origins.append(str(r["origin"]))
        destinations.append(str(r["destination"]))
        trips.append(int(r.get("trips", 0)))
        exacts.append(bool(r.get("exact", True)))
        n_pts.append(n)

    values = np.concatenate(coord_chunks) if coord_chunks else np.empty(0, dtype=np.float64)
    schema = pa.schema(
        [
            ("origin", pa.string()),
            ("destination", pa.string()),
            ("trips", pa.int32()),
            ("exact", pa.bool_()),
            ("n_pts", pa.int32()),
            ("coords", pa.list_(pa.float64())),
        ]
    )
    return pa.Table.from_arrays(
        [
            pa.array(origins, type=pa.string()),
            pa.array(destinations, type=pa.string()),
            pa.array(trips, type=pa.int32()),
            pa.array(exacts, type=pa.bool_()),
            pa.array(n_pts, type=pa.int32()),
            pa.ListArray.from_arrays(
                pa.array(offsets, type=pa.int64()), pa.array(values, type=pa.float64())
            ),
        ],
        schema=schema,
    )


def rides_table(rides: dict[str, Any] | None) -> pa.Table:
    """Columnar real-ride table (``day``, ``t``, ``dur``, ``o``, ``d``).

    ``day`` is ``t // 86400`` (day index since ``t0``'s epoch) and rows come
    back day-sorted so :func:`export_month` can emit one row group per
    calendar day. An empty/missing payload yields a zero-row table with the
    same schema, keeping the file layout uniform.
    """
    import numpy as np

    pa, _ = _require_pyarrow()

    schema = pa.schema(
        [
            ("day", pa.int32()),
            ("t", pa.int32()),
            ("dur", pa.int16()),
            ("o", pa.int32()),
            ("d", pa.int32()),
        ]
    )
    if not rides or not rides.get("t"):
        return pa.table(
            {name: pa.array([], type=schema.field(name).type) for name in schema.names},
            schema=schema,
        )

    t = np.asarray(rides["t"], dtype=np.int64)
    day = (t // _SECONDS_PER_DAY).astype(np.int32)
    order = np.argsort(day, kind="stable")
    # build_rides_payload clamps durations to [60, 7200] s; clip defensively
    # so a hand-built payload can't overflow int16.
    dur = np.clip(np.asarray(rides["dur"], dtype=np.int64), -32768, 32767).astype(np.int16)
    o = np.asarray(rides["o"], dtype=np.int64).astype(np.int32)
    d = np.asarray(rides["d"], dtype=np.int64).astype(np.int32)
    return pa.table(
        {
            "day": pa.array(day[order]),
            "t": pa.array(t[order].astype(np.int32)),
            "dur": pa.array(dur[order]),
            "o": pa.array(o[order]),
            "d": pa.array(d[order]),
        },
        schema=schema,
    )


def overlay_tables(rd: RouteData) -> tuple[pa.Table, pa.Table]:
    """Street-traffic segment + intersection-hotspot tables for the widget.

    Same data ``RouteData.to_widget_payload`` ships as ``route_edges`` /
    ``route_hotspots``, columnarized so overlays stream over range requests
    too:

    - ``edges.parquet``: ``volume`` (double) + ``coords`` (flat
      ``[lng, lat, ...]`` doubles of the simplified segment polyline) +
      ``street`` (the segment's OSM name, ``""`` when unnamed — the widget
      uses it to highlight a street picked in the station-by-street
      clustergram), sorted busiest-corridor first.
    - ``hotspots.parquet``: ``volume``, ``lng``, ``lat``, busiest first.
    """
    import numpy as np

    pa, _ = _require_pyarrow()

    edge_items = sorted((rd.edge_flow or {}).items(), key=lambda kv: -float(kv[1]))
    e_vol: list[float] = []
    e_names: list[str] = []
    e_chunks: list[Any] = []
    e_offsets: list[int] = [0]
    total = 0
    for key, vol in edge_items:
        geom = (rd.edge_geometry or {}).get(key)
        if not geom or len(geom) < 2:
            continue
        arr = np.asarray(geom, dtype=np.float64).ravel()
        e_chunks.append(arr)
        total += arr.size
        e_offsets.append(total)
        e_vol.append(float(vol))
        e_names.append(str((rd.edge_names or {}).get(key, "") or ""))
    edges_values = np.concatenate(e_chunks) if e_chunks else np.empty(0, dtype=np.float64)
    edges = pa.table(
        {
            "volume": pa.array(e_vol, type=pa.float64()),
            "street": pa.array(e_names, type=pa.string()),
            "coords": pa.ListArray.from_arrays(
                pa.array(e_offsets, type=pa.int64()), pa.array(edges_values, type=pa.float64())
            ),
        }
    )

    node_items = sorted((rd.node_flow or {}).items(), key=lambda kv: -float(kv[1]))
    h_lng: list[float] = []
    h_lat: list[float] = []
    h_vol: list[float] = []
    for node, vol in node_items:
        coords = (rd.node_coords or {}).get(node)
        if coords is None:
            continue
        h_lng.append(float(coords[0]))
        h_lat.append(float(coords[1]))
        h_vol.append(float(vol))
    hotspots = pa.table(
        {
            "volume": pa.array(h_vol, type=pa.float64()),
            "lng": pa.array(h_lng, type=pa.float64()),
            "lat": pa.array(h_lat, type=pa.float64()),
        }
    )
    return edges, hotspots


def streets_table(rd: RouteData, max_streets: int = 500) -> pa.Table | None:
    """Station x outbound-street share table (``street``, ``station``, ``share``).

    Long form of ``RouteData.street_station_matrix``: one row per *nonzero*
    (street, station) pair, sorted busiest street first. ``export_month``
    writes **one row group per street** so a consumer can fetch a single
    street's station column (or the busiest streets) without reading the
    whole file. Zero-share pairs are dropped — most stations never send
    trips down most streets, and the clustergram consumer pivots the long
    form and fills zeros itself. Returns ``None`` when the routes have no
    named streets (nothing to export).
    """
    import numpy as np

    long = rd.streets_table(max_streets=max_streets)
    if long is None:
        return None
    long = long[long["share"] > 0.0]
    if long.empty:
        return None
    pa, _ = _require_pyarrow()
    # Re-sort into busiest-street-first order; streets_table sorted by name.
    street_totals = long.groupby("street")["share"].sum().sort_values(ascending=False)
    street_order = {s: i for i, s in enumerate(street_totals.index)}
    order = np.lexsort((-long["share"].to_numpy(), long["street"].map(street_order).to_numpy()))
    return pa.table(
        {
            "street": pa.array(long["street"].to_numpy()[order]),
            "station": pa.array(long["station"].to_numpy()[order]),
            "share": pa.array(long["share"].to_numpy()[order], type=pa.float64()),
        }
    )


def _write_group_aligned(tbl: pa.Table, path: Path, compression: str, group_col: str) -> None:
    """Write ``tbl`` with one row group per contiguous run of ``group_col``.

    Each ``write_table`` call flushes its own row group, so a consumer can
    range-fetch exactly the group(s) it needs (a calendar day of rides, a
    single street's station column). Rows are assumed *grouped* — each
    distinct value forms one contiguous run — but the runs may be in any
    order (the streets table is ordered busiest-first, not by name).
    Boundaries therefore come from value changes, not from
    ``np.unique(..., return_index=True)``: the latter reports first
    occurrences in *sorted-value* order, which scrambles the slices (and
    duplicates rows on write) whenever groups are contiguous but not
    value-sorted.
    """
    import numpy as np

    _, pq = _require_pyarrow()
    if tbl.num_rows == 0:
        pq.write_table(tbl, path, compression=compression)
        return
    groups = tbl.column(group_col).to_numpy(zero_copy_only=False)
    cuts = np.flatnonzero(groups[1:] != groups[:-1]) + 1
    starts = np.concatenate(([0], cuts))
    ends = np.append(starts[1:], len(groups))
    with pq.ParquetWriter(path, tbl.schema, compression=compression) as writer:
        for lo, hi in zip(starts, ends, strict=True):
            writer.write_table(tbl.slice(int(lo), int(hi - lo)))


def _write_rides_day_aligned(tbl: pa.Table, path: Path, compression: str) -> None:
    """Write the rides table with one row group per calendar day."""
    _write_group_aligned(tbl, path, compression, "day")


def build_manifest(
    *,
    city: str,
    year: int,
    month: int,
    rides: dict[str, Any] | None,
    routes_rows: int,
    n_rides: int,
    compression: str,
    route_row_group_size: int,
    files: dict[str, dict[str, Any]],
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Manifest dict tying the sidecar files together (see module docstring)."""
    stations: list[str] = []
    if rides and rides.get("stations"):
        stations = [str(s) for s in rides["stations"]]
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "city": str(city),
        "year": int(year),
        "month": int(month),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "compression": compression,
        "files": files,
        "n_routes": int(routes_rows),
        "n_rides": int(n_rides),
        "t0": (rides or {}).get("t0"),
        "hours": (rides or {}).get("hours"),
        "stations": stations,
        "route_row_group_size": int(route_row_group_size),
        "day_aligned_row_groups": True,
    }
    if extra:
        manifest.update(extra)
    return manifest


def export_month(
    rd: RouteData,
    rides: dict[str, Any] | None,
    city: str,
    year: int,
    month: int,
    out_dir: str | Path,
    *,
    compression: str = DEFAULT_COMPRESSION,
    route_row_group_size: int = DEFAULT_ROUTE_ROW_GROUP_SIZE,
    stations: pd.DataFrame | None = None,
    progress: bool = False,
    manifest_extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Write ``routes``/``rides``/``edges``/``hotspots`` parquet + ``manifest.json``.

    Parameters
    ----------
    rd
        :func:`bike_network_traffic.estimate_routes` result for the month.
    rides
        :func:`bike_network_traffic.rides.build_rides_payload` output (or
        ``None``/``{}`` to ship routes only; the manifest then has
        ``t0=None`` and the widget hides the playback bar).
    city, year, month
        Dataset identity, recorded in the manifest.
    out_dir
        Destination directory (created if missing). Existing files with the
        same names are overwritten — re-running is idempotent.
    compression
        Parquet codec. ``zstd`` (default) is ~30% smaller than ``snappy``
        but browser readers need the ``hyparquet-compressors`` companion;
        ``snappy`` decodes with bare ``hyparquet``.
    route_row_group_size
        OD rows per routes row group (busiest first).
    stations
        Canonical station table; only used for the manifest's station list
        when ``rides`` doesn't carry one.
    progress
        Print a line per file written.

    Returns
    -------
    dict
        The manifest that was written to ``manifest.json``.
    """
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    pa, pq = _require_pyarrow()

    routes_tbl = routes_table(rd)

    # Celldega-style row-group mapping in the parquet footer (key-value
    # metadata): the JS reader can enumerate row groups + the sort order
    # without re-parsing column-chunk sizes. Also embed the od_key_sep so the
    # "||" invariant is discoverable from the file itself.
    kv_meta = {
        "bike_network_traffic": json.dumps(
            {
                "file": "routes.parquet",
                "row_group_rows": [
                    int(min(route_row_group_size, max(0, routes_tbl.num_rows - i)))
                    for i in range(0, routes_tbl.num_rows, int(route_row_group_size))
                ],
                "sort": "trips_desc",
                "od_key_sep": OD_KEY_SEP,
                "schema_version": SCHEMA_VERSION,
            }
        ).encode(),
    }
    routes_tbl = routes_tbl.replace_schema_metadata(
        {**dict(routes_tbl.schema.metadata or {}), **kv_meta}
    )
    routes_path = out / "routes.parquet"
    pq.write_table(
        routes_tbl,
        routes_path,
        compression=compression,
        row_group_size=int(route_row_group_size),
    )
    if progress:
        print(
            f"  routes.parquet: {routes_tbl.num_rows} ODs ({routes_path.stat().st_size / 1e6:.1f} MB)"
        )

    rides_tbl = rides_table(rides)
    rides_path = out / "rides.parquet"
    _write_rides_day_aligned(rides_tbl, rides_path, compression)
    if progress:
        print(
            f"  rides.parquet:  {rides_tbl.num_rows} rides ({rides_path.stat().st_size / 1e6:.1f} MB)"
        )

    edges_tbl, hotspots_tbl = overlay_tables(rd)
    edges_path = out / "edges.parquet"
    pq.write_table(
        edges_tbl,
        edges_path,
        compression=compression,
        row_group_size=int(route_row_group_size),
    )
    hotspots_path = out / "hotspots.parquet"
    pq.write_table(
        hotspots_tbl,
        hotspots_path,
        compression=compression,
        row_group_size=int(route_row_group_size),
    )
    if progress:
        print(
            f"  edges.parquet:  {edges_tbl.num_rows} segments "
            f"({edges_path.stat().st_size / 1e6:.1f} MB)"
        )
        print(
            f"  hotspots.parquet: {hotspots_tbl.num_rows} intersections "
            f"({hotspots_path.stat().st_size / 1e6:.1f} MB)"
        )

    # Station x outbound-street share matrix, long form, one row group per
    # street (busiest first). Optional: no named streets -> skipped entirely.
    if not (rides or {}).get("stations") and stations is not None and len(stations):
        rides = {**(rides or {}), "stations": [str(s) for s in stations["station_name"].unique()]}

    files = {
        "routes.parquet": {
            "rows": int(routes_tbl.num_rows),
            "bytes": int(routes_path.stat().st_size),
        },
        "rides.parquet": {"rows": int(rides_tbl.num_rows), "bytes": int(rides_path.stat().st_size)},
        "edges.parquet": {
            "rows": int(edges_tbl.num_rows),
            "bytes": int(edges_path.stat().st_size),
        },
        "hotspots.parquet": {
            "rows": int(hotspots_tbl.num_rows),
            "bytes": int(hotspots_path.stat().st_size),
        },
    }

    streets_tbl = streets_table(rd)
    if streets_tbl is not None:
        streets_path = out / "streets.parquet"
        _write_group_aligned(streets_tbl, streets_path, compression, "street")
        files["streets.parquet"] = {
            "rows": int(streets_tbl.num_rows),
            "bytes": int(streets_path.stat().st_size),
        }
        if progress:
            print(
                f"  streets.parquet: {streets_tbl.num_rows} (street, station) "
                f"pairs ({streets_path.stat().st_size / 1e6:.1f} MB)"
            )

    # Station table sidecar (name/lat/lng/id): tiny, but it lets year
    # aggregation (scripts/export_year_parquet.py) rebuild widgets and
    # neighborhoods from sidecars alone — no trip-data re-download for
    # station coordinates.
    if stations is not None and len(stations):
        import numpy as np

        st = stations.dropna(subset=["station_name"])
        st_tbl = pa.table(
            {
                "station_id": np.asarray(st.get("station_id", [""] * len(st))).astype(str),
                "station_name": st["station_name"].astype(str).to_numpy(),
                "lat": st["lat"].astype(float).to_numpy(),
                "lng": st["lng"].astype(float).to_numpy(),
            }
        )
        stations_path = out / "stations.parquet"
        pq.write_table(st_tbl, stations_path, compression=compression)
        files["stations.parquet"] = {
            "rows": int(st_tbl.num_rows),
            "bytes": int(stations_path.stat().st_size),
        }
        if progress:
            print(f"  stations.parquet: {st_tbl.num_rows} stations")

    manifest = build_manifest(
        city=city,
        year=year,
        month=month,
        rides=rides,
        routes_rows=int(routes_tbl.num_rows),
        n_rides=int(rides_tbl.num_rows),
        compression=compression,
        route_row_group_size=int(route_row_group_size),
        files=files,
        extra=manifest_extra,
    )
    manifest_path = out / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    if progress:
        print(
            f"  manifest.json:  schema v{SCHEMA_VERSION}, {manifest_path.stat().st_size / 1e3:.0f} KB"
        )
    return manifest
