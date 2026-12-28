"""Year-level aggregation of the monthly parquet sidecars.

The monthly sidecars (``data/<city>/<YYYY-MM>/``) already carry everything a
year needs *except* raw trip timestamps: ``routes.parquet`` holds one row per
observed OD pair with its (routed) trip count, ``streets.parquet`` the
station x outbound-street shares. Summing the monthly OD volumes gives the
year's demand matrix; re-running :func:`bike_network_traffic.routes.
estimate_routes` over it with the city's cached OSM graph produces a full
:class:`~bike_network_traffic.routes.RouteData` for the year under the *same*
analysis parameters as the months — same graph, same filter, same Dijkstra —
so year-over-year clustergrams and neighborhood delineations are comparable.

Partial years are fine: whatever month sidecars exist for the year are
aggregated (a year in progress simply sums fewer months; the manifest records
which). Years before the sidecar era (Bluebikes goes back to 2011) are built
by the ``--from-trips`` path in ``scripts/export_year_parquet.py``, which
downloads the year's trip archives and aggregates OD counts from them.

Station coordinates come from the months' ``stations.parquet`` sidecars when
present; older sidecars predate that file, so the aggregator falls back to
one month of trip data per year (``get_bike_data``) and warns about any OD
endpoint missing from it.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd

log = logging.getLogger(__name__)

__all__ = [
    "aggregate_year",
    "aggregate_year_od",
    "find_month_dirs",
    "stations_from_sidecars",
    "write_year_registry",
    "year_transition_prob",
]


def find_month_dirs(city: str, year: int, data_root: str | Path = "data") -> list[tuple[int, Path]]:
    """Month sidecar dirs for ``city``/``year`` that carry a routes.parquet.

    Returns ``[(month, dir), ...]`` sorted by month. ``infra/`` and other
    non-``YYYY-MM`` directories are skipped.
    """
    root = Path(data_root) / city
    out: list[tuple[int, Path]] = []
    if not root.exists():
        return out
    for d in sorted(root.iterdir()):
        if not d.is_dir():
            continue
        name = d.name
        if len(name) != 7 or name[4] != "-" or not name[:4].isdigit() or not name[5:].isdigit():
            continue
        if int(name[:4]) != year:
            continue
        if (d / "routes.parquet").exists():
            out.append((int(name[5:]), d))
    return sorted(out)


def aggregate_year_od(month_dirs: list[tuple[int, Path]]) -> pd.DataFrame:
    """Sum the monthly sidecars' OD volumes into one year OD table.

    Returns a ``[origin, destination, trips]`` DataFrame (one row per observed
    OD pair of the year). Months whose routes.parquet fails to read are
    skipped with a warning rather than aborting the year.
    """
    import pandas as pd
    import pyarrow.parquet as pq

    frames = []
    for month, d in month_dirs:
        try:
            tbl = pq.read_table(d / "routes.parquet", columns=["origin", "destination", "trips"])
        except Exception as e:  # pragma: no cover - corrupt/partial sidecar
            log.warning("skipping %s routes.parquet: %s", d, e)
            continue
        df = tbl.to_pandas()
        df["month"] = month
        frames.append(df)
    if not frames:
        raise ValueError("no readable month sidecars to aggregate")
    all_rows = pd.concat(frames, ignore_index=True)
    grouped = (
        all_rows.groupby(["origin", "destination"], observed=True)["trips"].sum().reset_index()
    )
    return grouped


def stations_from_sidecars(month_dirs: list[tuple[int, Path]]) -> pd.DataFrame | None:
    """Union of the months' ``stations.parquet`` tables (first month wins)."""
    import pandas as pd
    import pyarrow.parquet as pq

    frames = []
    for _month, d in month_dirs:
        p = d / "stations.parquet"
        if not p.exists():
            continue
        try:
            frames.append(pq.read_table(p).to_pandas())
        except Exception as e:  # pragma: no cover
            log.warning("skipping %s: %s", p, e)
    if not frames:
        return None
    out = pd.concat(frames, ignore_index=True)
    out = out.dropna(subset=["station_name", "lat", "lng"])
    return out.drop_duplicates(subset=["station_name"], keep="first").reset_index(drop=True)


def year_transition_prob(od_counts: pd.DataFrame, stations: pd.DataFrame) -> pd.DataFrame:
    """Year destination-probability matrix from an aggregated OD table.

    Same orientation as ``data.build_transition_prob``: rows = destinations,
    columns = origins, each column sums to 1.0. Columns are restricted to
    stations in ``stations`` (the widget's station table) so clustering and
    the map agree on the station set.
    """
    counts = od_counts.copy()
    counts["trips"] = counts["trips"].astype(float)
    pivot = counts.pivot_table(
        index="destination", columns="origin", values="trips", aggfunc="sum", fill_value=0.0
    )
    keep = [str(s) for s in stations["station_name"].drop_duplicates()]
    pivot = pivot.reindex(index=keep, columns=keep).fillna(0.0)
    col_sums = pivot.sum(axis=0)
    return pivot.div(col_sums.replace(0.0, 1.0), axis=1).fillna(0.0)


def aggregate_year(
    city: str,
    year: int,
    *,
    data_root: str | Path = "data",
    out_dir: str | Path | None = None,
    compression: str = "zstd",
    progress: bool = False,
) -> dict[str, Any]:
    """Build one year's sidecars from the city's month sidecars.

    Aggregates the year's monthly OD volumes, re-routes them over the city's
    cached OSM bike graph (same parameters as the months), and exports the
    year sidecar set (routes/edges/hotspots/streets/stations parquet +
    manifest with ``month=0`` and ``aggregation: "year"``) into
    ``data/<city>/years/<YYYY>/`` (or ``out_dir``). No rides timeline: a year
    has no playback bar (manifest ``t0=None``).

    Raises ``ValueError`` when the year has no month sidecars at all (use the
    ``--from-trips`` path for pre-sidecar years).
    """
    from bike_network_traffic.parquet_export import export_month
    from bike_network_traffic.routes import estimate_routes

    month_dirs = find_month_dirs(city, year, data_root)
    if not month_dirs:
        raise ValueError(
            f"no month sidecars for {city} {year} under {data_root} — "
            "pre-sidecar years need the --from-trips path"
        )
    months = [m for m, _ in month_dirs]
    if progress:
        print(f"aggregating {len(months)} month(s): {months}")

    od_counts = aggregate_year_od(month_dirs)
    stations = stations_from_sidecars(month_dirs)
    if stations is None:
        # Older sidecars predate stations.parquet: pull one month of trip
        # data for the station table (download if not cached).
        from bike_network_traffic.data import get_bike_data

        if progress:
            print(
                f"no stations.parquet in sidecars; loading {city} {year}-{months[0]:02d} trips ..."
            )
        ds = get_bike_data(city, year=year, month=months[0], return_trips=False)
        stations = ds.stations
    if progress:
        print(
            f"year OD matrix: {len(od_counts):,} pairs, "
            f"{int(od_counts['trips'].sum()):,} trips, {len(stations)} stations"
        )

    rd = estimate_routes(
        stations=stations,
        city=city,
        od_counts=od_counts,
        progress=progress,
    )
    dest = Path(out_dir) if out_dir else Path(data_root) / city / "years" / str(year)
    manifest = export_month(
        rd,
        None,
        city,
        year,
        0,  # month=0 marks a year-aggregated sidecar
        dest,
        compression=compression,
        stations=stations,
        progress=progress,
        manifest_extra={
            "aggregation": "year",
            "months": months,
            "n_trips_year": int(od_counts["trips"].sum()),
        },
    )
    if progress:
        print(f"year sidecars: {dest} ({manifest['n_routes']:,} OD routes)")
    return manifest


def write_year_registry(data_root: str | Path, city: str) -> dict[str, Any]:
    """``data/<city>/years.json`` — the year list for the homepage dropdown."""
    root = Path(data_root) / city / "years"
    years: list[int] = []
    if root.exists():
        for d in sorted(root.iterdir()):
            manifest_path = d / "manifest.json"
            if d.is_dir() and manifest_path.exists():
                try:
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except Exception:
                    continue
                if manifest.get("aggregation") == "year":
                    years.append(int(manifest.get("year", d.name)))
    years.sort(reverse=True)
    registry = {"city": city, "years": years}
    out = Path(data_root) / city / "years.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(registry, indent=2) + "\n", encoding="utf-8")
    return registry
