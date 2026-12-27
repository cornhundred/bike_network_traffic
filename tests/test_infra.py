"""Unit tests for the OSM bike-infrastructure tag classification.

Network-free by construction: ``classify_bike_infra`` is a pure tag
function, and the geometry/parquet helpers are exercised end-to-end by the
sidecar demo pages instead.
"""

from bike_network_traffic.infra import classify_bike_infra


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


def test_path_cycleway_highway():
    assert classify_bike_infra({"highway": "cycleway"}) == "path"


def test_path_designated():
    assert classify_bike_infra({"highway": "path", "bicycle": "designated"}) == "path"


def test_plain_street_is_not_infra():
    assert classify_bike_infra({"highway": "residential"}) is None


def test_side_specific_lane():
    assert classify_bike_infra({"cycleway:left": "lane"}) == "lane"
