"""Default neighborhood definition: a single granular 260-cluster cut.

"260" is a cluster count (dendrogram cut), not a size in miles — the
alpha-shape radius stays at the constant FIXED_NBHD_ALPHA_MILES. The
NBHD size slider that walked a 17-stop ladder is gone.
"""

from __future__ import annotations

from bike_network_traffic.nbhd import (
    DEFAULT_NBHD_COUNT,
    DEFAULT_NBHD_RESOLUTIONS,
    FIXED_NBHD_ALPHA_MILES,
)


def test_default_nbhd_count_is_260_single_cut():
    assert DEFAULT_NBHD_COUNT == 260
    assert DEFAULT_NBHD_RESOLUTIONS == (260,)


def test_alpha_radius_unchanged_by_granular_cut():
    # The cut changes only the grouping, never the hull smoothness.
    assert FIXED_NBHD_ALPHA_MILES > 0


def test_finest_nbhd_cluster_map_joins_members():
    # The palette join: station name -> 260-cut id, from the finest
    # payload's polygon members (largest n_clusters wins).
    from bike_network_traffic.viz import _finest_nbhd_cluster_map

    payloads = [
        {
            "n_clusters": 10,
            "polygons": [{"cluster_id": 1, "members": ["A", "B"]}],
        },
        {
            "n_clusters": 260,
            "polygons": [
                {"cluster_id": 7, "members": ["A"]},
                {"cluster_id": 9, "members": ["B", "C"]},
                {"cluster_id": 0, "members": ["D"]},  # sentinel: skipped
            ],
        },
    ]
    assert _finest_nbhd_cluster_map(payloads) == {"A": 7, "B": 9, "C": 9}
    assert _finest_nbhd_cluster_map([]) == {}
    assert _finest_nbhd_cluster_map(None) == {}
