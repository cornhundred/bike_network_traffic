"""Unit tests for the OSM bike-infrastructure tag classification.

Network-free by construction: ``classify_bike_infra`` is a pure tag
function, the XML parsers run on tiny in-tmp files, and the geometry/parquet
helpers are exercised end-to-end by the sidecar demo pages instead.
"""

import json

from bike_network_traffic.infra import classify_bike_infra, iter_infra_rows, update_registry


def test_protected_cycleway_track():
    assert classify_bike_infra({"cycleway": "track"}) == "protected"


def test_protected_separated_barrier():
    assert classify_bike_infra({"cycleway": "lane", "separated": "barrier"}) == "protected"


def test_lane():
    assert classify_bike_infra({"cycleway": "lane"}) == "lane"


def test_lane_compound_with_buffer():
    assert classify_bike_infra({"cycleway": "lane;buffer"}) == "lane"


def test_protected_wins_over_lane():
    assert classify_bike_infra({"cycleway": "lane;track"}) == "protected"


def test_contraflow():
    assert classify_bike_infra({"cycleway": "opposite_lane"}) == "contraflow"


def test_sharrow_shared():
    assert classify_bike_infra({"cycleway": "shared"}) == "shared"


def test_sharrow_markings_tag():
    assert classify_bike_infra({"cycle_street": "shared_lane_markings"}) == "shared"


def test_dedicated_cycleway_highway_is_protected():
    """``highway=cycleway`` IS the facility (Community Path, Alewife Parkway
    Path class) — dark-green protected, not a light-green shared path."""
    assert classify_bike_infra({"highway": "cycleway"}) == "protected"
    assert (
        classify_bike_infra({"highway": "cycleway", "bicycle": "designated", "segregated": "no"})
        == "protected"
    )


def test_path_designated():
    assert classify_bike_infra({"highway": "path", "bicycle": "designated"}) == "path"


def test_footway_bicycle_designated_is_path():
    """Bike-designated walk-only ways (West Side Bike Highway class) count."""
    assert classify_bike_infra({"highway": "footway", "bicycle": "designated"}) == "path"
    assert (
        classify_bike_infra({"highway": "pedestrian", "bicycle": "designated_both_ways"}) == "path"
    )
    assert classify_bike_infra({"highway": "footway", "bicycle": "permissive"}) == "path"


def test_footway_without_bicycle_tag_is_not_infra():
    assert classify_bike_infra({"highway": "footway"}) is None
    assert classify_bike_infra({"highway": "pedestrian", "bicycle": "no"}) is None


def test_construction_cycleway_is_path():
    """``construction=cycleway`` ways are bike infrastructure under conversion.

    Cambridge's Alewife Linear Park (abandoned B&M rail trail) is tagged
    ``highway=construction`` + ``construction=cycleway`` for most of its
    length; without this rule the whole corridor vanished from snapshots.
    """
    assert (
        classify_bike_infra(
            {
                "highway": "construction",
                "construction": "cycleway",
                "bicycle": "designated",
                "foot": "designated",
            }
        )
        == "path"
    )
    # No bicycle tag at all still counts (the construction tag says it IS a
    # cycleway) — but an explicit bicycle=no vetoes.
    assert classify_bike_infra({"highway": "construction", "construction": "cycleway"}) == "path"
    assert (
        classify_bike_infra(
            {"highway": "construction", "construction": "cycleway", "bicycle": "no"}
        )
        is None
    )
    # Unrelated construction (buildings, roads) is not bike infrastructure.
    assert classify_bike_infra({"highway": "construction", "construction": "residential"}) is None


def test_osmium_selector_uses_no_regex():
    """osmium tags-filter has no regex — `w/key~...` silently matches nothing.

    The local-extract selector list must stick to exact/comma syntax; the old
    `w/bicycle~^(...)$` regex selector dropped every bike-designated way
    (Alewife Linear Park class) from local-file snapshots.
    """
    import importlib.util
    import inspect
    from pathlib import Path

    script = Path(__file__).resolve().parents[1] / "scripts" / "export_bike_infra.py"
    spec = importlib.util.spec_from_file_location("_ebi", script)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    src = inspect.getsource(mod._filter_to_osm_xml)
    # Strip comments, then assert no regex-style selector survives.
    code = "\n".join(line for line in src.splitlines() if not line.strip().startswith("#"))
    assert "~" not in code
    assert "w/bicycle=designated,designated_both_ways,permissive,yes" in code
    assert "w/construction=cycleway" in code
    # The Overpass template does use regex (Overpass supports it) — make sure
    # the construction=cycleway clause is there too.
    assert 'way["construction"="cycleway"]' in mod._QUERY_TEMPLATE


def test_plain_street_is_not_infra():
    assert classify_bike_infra({"highway": "residential"}) is None


def test_side_specific_lane():
    assert classify_bike_infra({"cycleway:left": "lane"}) == "lane"


def test_node_ref_dialect(tmp_path):
    """Classic osmium XML: <nd ref> resolved through the <node> table."""
    xml = tmp_path / "nodes.osm"
    xml.write_text(
        '<?xml version="1.0"?><osm version="0.6">'
        '<node id="1" lat="42.30" lon="-71.10"/>'
        '<node id="2" lat="42.301" lon="-71.101"/>'
        '<way id="10" version="1">'
        '<nd ref="1"/><nd ref="2"/>'
        '<tag k="cycleway" v="track"/>'
        "</way>"
        "</osm>",
        encoding="utf-8",
    )
    rows = list(iter_infra_rows(xml))
    assert rows == [{"coords": [-71.10, 42.30, -71.101, 42.301], "kind": "protected", "name": ""}]


def test_inline_geom_dialect(tmp_path):
    """Overpass ``out body geom``: <nd lat lon> inline, synthetic refs ignored."""
    xml = tmp_path / "geom.osm"
    xml.write_text(
        '<?xml version="1.0"?><osm version="0.6">'
        '<way id="1" version="1">'
        '<nd ref="-1" lat="42.30" lon="-71.10"/>'
        '<nd ref="-2" lat="42.301" lon="-71.101"/>'
        '<tag k="cycleway" v="lane"/><tag k="name" v="Test Lane"/>'
        "</way>"
        "</osm>",
        encoding="utf-8",
    )
    rows = list(iter_infra_rows(xml))
    assert len(rows) == 1
    assert rows[0]["kind"] == "lane"
    assert rows[0]["name"] == "Test Lane"
    assert rows[0]["coords"] == [-71.10, 42.30, -71.101, 42.301]


def test_update_registry_dedupe_and_order(tmp_path):
    reg = tmp_path / "infra"
    e1 = {"month": "2026-12", "file": "2026-12.parquet", "rows": 5, "bytes": 100, "source": "x"}
    idx = update_registry(reg, "boston", [e1])
    assert idx["latest"] == "2026-12"
    e2 = {"month": "2027-01", "file": "2027-01.parquet", "rows": 6, "bytes": 110, "source": "y"}
    idx = update_registry(reg, "boston", [e2])
    assert [s["month"] for s in idx["snapshots"]] == ["2027-01", "2026-12"]
    assert idx["latest"] == "2027-01"
    idx = update_registry(reg, "boston", [dict(e1, rows=9)])
    assert len(idx["snapshots"]) == 2  # same month replaced, not duplicated
    assert idx["snapshots"][1]["rows"] == 9
    on_disk = json.loads((reg / "index.json").read_text(encoding="utf-8"))
    assert on_disk["latest"] == "2027-01"
