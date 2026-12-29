"""Trip-mile infra coverage: synthetic routes + infra, no network."""

import pyarrow as pa

from bike_network_traffic.infra_coverage import compute_infra_coverage


def _routes(rows):
    """rows: [(trips, [(lng, lat), ...]), ...] -> routes.parquet-shaped table."""
    flat, offsets, trips = [], [0], []
    for n_trips, pts in rows:
        trips.append(n_trips)
        for lng, lat in pts:
            flat.extend([lng, lat])
        offsets.append(len(flat))
    return pa.table(
        {
            "trips": pa.array(trips, type=pa.int32()),
            "coords": pa.ListArray.from_arrays(
                pa.array(offsets, type=pa.int64()), pa.array(flat, type=pa.float64())
            ),
        }
    )


def _infra(rows):
    """rows: [(kind, [(lng, lat), ...]), ...] -> infra-shaped table."""
    flat, offsets, kinds = [], [0], []
    for kind, pts in rows:
        kinds.append(kind)
        for lng, lat in pts:
            flat.extend([lng, lat])
        offsets.append(len(flat))
    return pa.table(
        {
            "coords": pa.ListArray.from_arrays(
                pa.array(offsets, type=pa.int64()), pa.array(flat, type=pa.float64())
            ),
            "kind": pa.array(kinds, type=pa.string()),
        }
    )


def test_half_protected_half_lane():
    # One 0.01-deg route east at lat 40 (~850 m): protected along the first
    # half, painted lane along the second half.
    route = [(10, [(-74.00, 40.00), (-73.99, 40.00)])]
    infra = [
        ("protected", [(-74.00, 40.00), (-73.995, 40.00)]),
        ("lane", [(-73.995, 40.00), (-73.99, 40.00)]),
    ]
    stats = compute_infra_coverage(_routes(route), _infra(infra))
    assert stats["n_routes"] == 1
    # ±25 m coverage dilation bleeds each facility past its ends (protected
    # wins ties by priority), so expect ~half each, not exactly 0.5/0.5.
    assert abs(stats["by_kind_share"]["protected"] - 0.5) < 0.08
    assert abs(stats["by_kind_share"]["lane"] - 0.5) < 0.08
    assert stats["any_infra_share"] > 0.98
    assert stats["protected_share"] > 0.45
    assert stats["total_trip_miles"] > 0


def test_no_infra_means_zero_coverage():
    stats = compute_infra_coverage(
        _routes([(5, [(-74.00, 40.00), (-73.99, 40.00)])]),
        _infra([("protected", [(-73.00, 39.00), (-72.99, 39.00)])]),
    )
    assert stats["any_infra_share"] == 0.0
    assert stats["protected_share"] == 0.0


def test_shared_does_not_count_as_any_infra():
    # A sharrow along the whole route: shared share ~1, any-infra 0.
    stats = compute_infra_coverage(
        _routes([(5, [(-74.00, 40.00), (-73.99, 40.00)])]),
        _infra([("shared", [(-74.00, 40.00), (-73.99, 40.00)])]),
    )
    assert stats["by_kind_share"]["shared"] > 0.95
    assert stats["any_infra_share"] == 0.0


def test_trips_weight_the_miles():
    # Two identical-length routes: one busy (100 trips, protected) and one
    # quiet (1 trip, no infra) -> protected share should approach 100/101.
    covered = [(100, [(-74.00, 40.00), (-73.99, 40.00)])]
    bare = [(1, [(-74.50, 40.50), (-74.49, 40.50)])]
    stats = compute_infra_coverage(
        _routes(covered + bare),
        _infra([("protected", [(-74.00, 40.00), (-73.99, 40.00)])]),
    )
    assert stats["protected_share"] > 0.98
