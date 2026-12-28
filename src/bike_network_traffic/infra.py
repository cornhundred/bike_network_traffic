"""OSM bike-infrastructure extraction for the widget's gray shadow layer.

The routed OSM graph (``routes.build_city_graph``) keeps only the fixed
attribute set OSMnx defaults to, so the ``cycleway`` / ``cycle_street`` /
``separated`` tags that distinguish *how* a street serves bikes are gone by
the time it's pickled. This module goes back to the raw OSM data instead:
``scripts/export_bike_infra.py`` runs ``osmium tags-filter`` over a local
extract (``.osm.pbf`` via the osmium CLI, or ``.osm`` XML) and keeps the
ways whose tags mark bike infrastructure, classifying each into:

======================  ==================================================
kind                    OSM tags
======================  ==================================================
``protected``           ``cycleway=track|trace|opposite_track``,
                        ``separated=barrier|fence|chain|obstacle|...``, or
                        ``highway=cycleway`` (the way itself is a dedicated
                        cycleway — Somerville's Community Path, the Alewife
                        Brook Parkway Path, ...)
``lane``                ``cycleway=lane|added`` (painted bike lane)
``contraflow``          ``cycleway=opposite|opposite_lane``
``shared``              ``cycleway=shared|marked`` or
                        ``cycle_street=shared_lane_markings`` (sharrow)
``path``                ``highway=path`` / ``footway`` / ``pedestrian``
                        with ``bicycle=`` ``designated``/``permissive``/
                        ``yes`` (shared / multi-use / bike-designated
                        walk-only paths — greenways, rail-trails, the West
                        Side Bike Highway, the Minuteman Branch, ...), or
                        ``construction=cycleway`` (a dedicated cycleway under
                        construction / conversion — e.g. Cambridge's Alewife
                        Linear Park, an abandoned B&M rail trail tagged
                        ``highway=construction`` + ``construction=cycleway``
                        while the conversion is pending; ``bicycle=no`` vetoes)
======================  ==================================================

Output rows are ``{coords: [lng, lat, ...], kind, name}`` — the same
flattened ``[lng, lat]`` coordinate order as the rest of the wire format —
written as monthly snapshots under ``data/<city>/infra/`` and logged in that
directory's ``index.json`` registry. The widget streams the selected month
through the topbar "Infra" dropdown and draws it as gray track-style
bookends (two parallel offset polylines) framing the red traffic routes:
protected lanes darkest/thickest, sharrows faintest.
"""

from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path
from typing import Any

# Kind precedence when a way carries several cycleway tokens (higher wins):
# the most separated infrastructure labels the whole way.
_KIND_PRIORITY = {"path": 0, "shared": 1, "contraflow": 2, "lane": 3, "protected": 4}

_PROTECTED_SEPARATED = {
    "barrier",
    "fence",
    "chain",
    "obstacle",
    "bollard",
    "cycle_barrier",
    "landing_barrier",
    "flex_barrier",
    "tumbling_barrier",
    "retaining_wall",
}
_PROTECTED_TOKENS = {"track", "trace", "opposite_track", "traffic_island"}
_LANE_TOKENS = {"lane", "added", "separate"}
_CONTRAFLOW_TOKENS = {"opposite", "opposite_lane"}
_SHARED_TOKENS = {"shared", "marked", "shared_lane", "share_busway"}
# ``bicycle=`` values that mark a walk-only way as rideable (mirrors
# ``routes._BICYCLE_ALLOWED_VALUES``): such ways classify as ``path`` even
# when their highway type is footway/pedestrian — greenways, rail-trails,
# NYC's West Side Bike Highway, Cambridge's Linear Park, ...
_BIKE_WAY_VALUES = {"designated", "designated_both_ways", "permissive", "yes"}
# Highway types a ``bicycle=`` designation can turn into a ``path``.
_WALK_HIGHWAYS = {"path", "footway", "pedestrian"}


def classify_bike_infra(tags: dict[str, str]) -> str | None:
    """Classify one OSM way's tags into an infrastructure kind (or None).

    ``tags`` maps raw OSM tag keys to values (``cycleway``, ``separated``,
    ``highway``, ``bicycle``, ``cycle_street``, ...). Returns ``"protected"``,
    ``"lane"``, ``"contraflow"``, ``"shared"``, ``"path"``, or ``None`` when
    the way carries no bike-infrastructure tagging.
    """
    tokens: set[str] = set()
    for key in ("cycleway", "cycleway:left", "cycleway:right", "cycleway:both"):
        value = tags.get(key)
        if value:
            tokens.update(t.strip() for t in re.split(r"[;]", value) if t.strip())

    best: str | None = None

    def consider(kind: str) -> None:
        nonlocal best
        if best is None or _KIND_PRIORITY[kind] > _KIND_PRIORITY[best]:
            best = kind

    separated = (tags.get("separated") or "").strip()
    if separated in _PROTECTED_SEPARATED:
        consider("protected")

    highway = (tags.get("highway") or "").strip()
    if highway == "cycleway":
        # A ``highway=cycleway`` way IS the facility — a dedicated cycleway
        # (Somerville's Community Path, the Alewife Brook Parkway Path, ...).
        # Even unmapped-as-separated (``segregated=no`` is common), it is
        # protected riding infrastructure, not a painted lane or a share.
        consider("protected")
    bicycle = (tags.get("bicycle") or "").strip().lower()
    if highway in _WALK_HIGHWAYS and bicycle in _BIKE_WAY_VALUES:
        consider("path")

    # A ``construction=cycleway`` way IS bike infrastructure — a dedicated
    # cycleway under construction or conversion. Cambridge's Alewife Linear
    # Park (an abandoned B&M rail trail) is tagged this way for most of its
    # length while the conversion is pending, and without this rule the whole
    # corridor silently vanishes from the snapshot. ``bicycle=no`` vetoes.
    if (tags.get("construction") or "").strip() == "cycleway" and bicycle != "no":
        consider("path")

    if (tags.get("cycle_street") or "").strip() == "shared_lane_markings":
        consider("shared")

    for token in tokens:
        if token in _PROTECTED_TOKENS:
            consider("protected")
        elif token in _LANE_TOKENS:
            consider("lane")
        elif token in _CONTRAFLOW_TOKENS:
            consider("contraflow")
        elif token in _SHARED_TOKENS:
            consider("shared")

    return best


def iter_infra_rows(osm_xml: str | Path) -> Iterator[dict[str, Any]]:
    """Yield ``{coords, kind, name}`` rows for the bike-infrastructure ways.

    Parses an OSM XML file with ``iterparse`` — elements are cleared as
    they're consumed, so even a metro-scale extract stays memory-flat. Handles
    both source dialects: classic node-ref XML (``osmium`` output — geometry
    resolved through the ``<node>`` table) and Overpass ``out body geom``
    output (``<nd lat=".." lon="..">`` carries the geometry inline, refs may
    be synthetic/negative). ``coords`` is the way's geometry flattened as
    ``[lng, lat, lng, lat, ...]`` (the wire-format coordinate order); ways
    with unresolvable or duplicate-only geometry are skipped.
    """
    # Node ids referenced by the kept ways only (tags-filter prunes the rest),
    # so this stays small even for a metro extract. Only node/way end events
    # are handled: iterparse also fires end events for the <nd>/<tag> children
    # of a way, and clearing those here would wipe a way's geometry before its
    # own end event lands — the parent way's clear() drops its children.
    coords: dict[int, tuple[float, float]] = {}
    ways: list[tuple[list[tuple[str | None, float | None, float | None]], dict[str, str]]] = []
    for _, elem in ET.iterparse(str(osm_xml), events=("end",)):
        if elem.tag == "node":
            lat = elem.get("lat")
            lon = elem.get("lon")
            if lat is not None and lon is not None:
                coords[int(elem.get("id"))] = (float(lat), float(lon))
            elem.clear()
        elif elem.tag == "way":
            nds: list[tuple[str | None, float | None, float | None]] = []
            for nd in elem.findall("nd"):
                ref = nd.get("ref")
                lat0 = nd.get("lat")
                lon0 = nd.get("lon")
                nds.append(
                    (
                        int(ref) if ref is not None else None,
                        float(lat0) if lat0 is not None else None,
                        float(lon0) if lon0 is not None else None,
                    )
                )
            tags = {t.get("k"): t.get("v", "") for t in elem.findall("tag")}
            ways.append((nds, tags))
            elem.clear()

    for nds, tags in ways:
        kind = classify_bike_infra(tags)
        if kind is None or len(nds) < 2:
            continue
        flat: list[float] = []
        prev = None
        for ref, lat0, lon0 in nds:
            if lat0 is not None and lon0 is not None:
                lat, lng = lat0, lon0  # Overpass inline geometry
            else:
                if ref is None:
                    continue
                point = coords.get(ref)
                if point is None:
                    continue
                lat, lng = point
            # Skip consecutive duplicate positions (repeated nd refs).
            if (lat, lng) == prev:
                continue
            flat.extend([lng, lat])
            prev = (lat, lng)
        if len(flat) >= 4:
            yield {"coords": flat, "kind": kind, "name": tags.get("name") or ""}


def write_infra_parquet(
    rows: list[dict[str, Any]], path: str | Path, compression: str | None = "zstd"
) -> None:
    """Write ``{coords, kind, name}`` rows as a sidecar ``infra.parquet``.

    ``coords`` is a ``list<double>`` column (flat ``[lng, lat, ...]``), the
    same shape the routes/edges sidecars use, so the JS loader's
    ``listParts``/``reshapeCoords`` decode path applies unchanged.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "coords": pa.array([r["coords"] for r in rows], type=pa.list_(pa.float64())),
            "kind": pa.array([r["kind"] for r in rows], type=pa.string()),
            "name": pa.array([r["name"] for r in rows], type=pa.string()),
        }
    )
    pq.write_table(table, str(path), compression=compression)


def update_registry(registry_dir: str | Path, city: str, entries: list[dict[str, Any]]) -> dict:
    """Merge ``entries`` into ``<registry_dir>/index.json`` (dedupe by month).

    The registry is the per-city bike-infrastructure snapshot log:
    ``{"city": ..., "latest": "YYYY-MM", "snapshots": [{month, file, rows,
    bytes, source}, ...]}``, newest month first. Re-exporting a month replaces
    its entry instead of duplicating it, so the monthly forward-log automation
    and manual re-runs are idempotent.
    """
    registry_dir = Path(registry_dir)
    registry_dir.mkdir(parents=True, exist_ok=True)
    index_path = registry_dir / "index.json"
    if index_path.exists():
        index = json.loads(index_path.read_text(encoding="utf-8"))
    else:
        index = {"city": city, "snapshots": []}
    index["city"] = city
    by_month = {
        e["month"]: e for e in index.get("snapshots", []) if isinstance(e, dict) and e.get("month")
    }
    for e in entries:
        by_month[e["month"]] = e
    snapshots = sorted(by_month.values(), key=lambda e: e["month"], reverse=True)
    index["snapshots"] = snapshots
    index["latest"] = snapshots[0]["month"] if snapshots else ""
    index_path.write_text(json.dumps(index, indent=2) + "\n", encoding="utf-8")
    return index
