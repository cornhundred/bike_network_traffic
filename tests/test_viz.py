"""Tests for the transition-matrix filter helpers in viz.py (no network)."""

import numpy as np
import pandas as pd
import pytest

from bike_network_traffic import filter_top_destinations
from bike_network_traffic.viz import compute_transition_topk

# rows = destinations d0..d6, cols = origins o0..o3, each column sums to 1.0
# with all-distinct values so top-K selection is unambiguous.
_ARR = np.array(
    [
        [0.50, 0.18, 0.40, 0.03],
        [0.20, 0.60, 0.25, 0.07],
        [0.12, 0.10, 0.15, 0.11],
        [0.08, 0.06, 0.10, 0.16],
        [0.05, 0.03, 0.05, 0.21],
        [0.03, 0.02, 0.03, 0.24],
        [0.02, 0.01, 0.02, 0.18],
    ]
)
_DF = pd.DataFrame(
    _ARR,
    index=[f"d{i}" for i in range(7)],
    columns=[f"o{i}" for i in range(4)],
)


def test_filter_keeps_top_k_per_origin_column() -> None:
    out = filter_top_destinations(_DF, k=2)
    # Expected top-2 destinations per origin column.
    expected = {
        "o0": {"d0", "d1"},
        "o1": {"d1", "d0"},
        "o2": {"d0", "d1"},
        "o3": {"d5", "d4"},
    }
    for col, keep_names in expected.items():
        got = set(out.index[(out[col] > 0).to_numpy()])
        assert got == keep_names, (col, got)


def test_filter_preserves_values_and_does_not_renormalize() -> None:
    out = filter_top_destinations(_DF, k=3)
    # Survivors keep their exact original probability...
    assert out.loc["d0", "o0"] == 0.50
    assert out.loc["d6", "o3"] == pytest.approx(0.18)
    # ...and columns are NOT renormalized: remaining mass <= original.
    assert (out.sum(axis=0) <= _DF.sum(axis=0) + 1e-12).all()
    # o3's top-3 for k=3 are d5+d4+d6 = 0.24+0.21+0.18.
    assert out["o3"].sum() == pytest.approx(0.63)


def test_filter_shape_and_input_untouched() -> None:
    original = _DF.copy(deep=True)
    out = filter_top_destinations(_DF, k=2, min_weight=1e-4)
    assert list(out.index) == list(_DF.index)
    assert list(out.columns) == list(_DF.columns)
    pd.testing.assert_frame_equal(_DF, original)


def test_filter_min_weight_zeros_small_survivors() -> None:
    out = filter_top_destinations(_DF, k=7, min_weight=0.15)
    # k >= n_destinations is a no-op apart from the min_weight cutoff:
    # nothing survives below the cutoff, big entries are untouched.
    vals = out.to_numpy()
    assert vals[(vals > 0) & (vals < 0.15)].size == 0
    assert out.loc["d0", "o0"] == 0.50
    # o3 has four destinations >= 0.15 (0.24, 0.21, 0.18, 0.16); the rest zero.
    assert out.loc["d5", "o3"] == 0.24
    assert out.loc["d3", "o3"] == 0.16  # 0.16 >= 0.15, kept
    assert out.loc["d2", "o3"] == 0.0  # 0.11 < 0.15, zeroed
    assert (out["o3"] > 0).sum() == 4


def test_filter_matches_compute_transition_topk_selection() -> None:
    rng = np.random.default_rng(7)
    arr = rng.random((12, 9))
    arr = arr / arr.sum(axis=0, keepdims=True)
    df = pd.DataFrame(arr, index=[f"d{i}" for i in range(12)], columns=[f"o{i}" for i in range(9)])
    for k in (1, 3, 11):
        for mw in (0.0, 0.02):
            filt = filter_top_destinations(df, k=k, min_weight=mw)
            topk = compute_transition_topk(df, k=k, min_weight=mw)
            filt_pairs = {
                (str(o), str(d)) for o in filt.columns for d in filt.index[(filt[o] > 0).to_numpy()]
            }
            topk_pairs = {(str(o), str(d)) for o, entries in topk.items() for d, _w in entries}
            assert filt_pairs == topk_pairs, (k, mw)


def test_filter_empty_and_degenerate() -> None:
    empty = pd.DataFrame()
    assert filter_top_destinations(empty, k=3) is empty
    one = pd.DataFrame([[1.0]], index=["d0"], columns=["o0"])
    out = filter_top_destinations(one, k=5)
    assert out.loc["d0", "o0"] == 1.0


def _tiny_clustered_matrix() -> object:
    import celldega as dega

    df = pd.DataFrame(np.eye(4) * 0.7 + 0.1, index=list("abcd"), columns=list("abcd"))
    mat = dega.clust.Matrix(df)
    mat.cluster(force=True)
    mat.make_viz()
    return mat


def test_stacked_clustergram_sizes_canvas() -> None:
    """width/height pass through to the Clustergram (demo pages fill the pane)."""
    from bike_network_traffic.viz import make_stacked_clustergram

    cgm = make_stacked_clustergram(_tiny_clustered_matrix(), None, width=670, height=790)
    assert cgm.width == 670
    assert cgm.height == 790


def test_stacked_clustergram_keeps_celldega_default_size() -> None:
    from bike_network_traffic.viz import make_stacked_clustergram

    cgm = make_stacked_clustergram(_tiny_clustered_matrix(), None)
    assert cgm.width == 500
    assert cgm.height == 500
