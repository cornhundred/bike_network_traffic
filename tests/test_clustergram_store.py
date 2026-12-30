"""Clustered-Matrix h5ad persistence (clustergram_store).

Network-free: a small synthetic station transition matrix, clustered with
Celldega exactly like ``make_station_clustergram`` (station_cluster metadata
bands, station entities), then round-tripped through
``to_clustered_adata``/``write_h5ad``/``from_clustered_adata``.
"""

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("celldega")
pytest.importorskip("anndata")

from bike_network_traffic.clustergram_store import (
    load_clustered_matrix_h5ad,
    load_clustered_matrix_zarr,
    save_clustered_matrix_h5ad,
    save_clustered_matrix_zarr,
    save_clustergrams_h5ad,
    save_clustergrams_zarr,
)


def _clustered_matrix():
    import celldega as dega

    rng = np.random.default_rng(7)
    names = [f"S{i}" for i in range(12)]
    arr = rng.random((12, 12))
    arr /= arr.sum(axis=0, keepdims=True)
    df = pd.DataFrame(arr, index=names, columns=names)
    labels = {n: int(i % 3) + 1 for i, n in enumerate(names)}
    meta_row = pd.DataFrame({"station_cluster": [str(labels[n]) for n in names]}, index=names)
    meta_col = pd.DataFrame({"station_cluster": [str(labels[n]) for n in names]}, index=names)
    mat = dega.clust.Matrix(
        df,
        meta_row=meta_row,
        meta_col=meta_col,
        row_attr=["station_cluster"],
        col_attr=["station_cluster"],
        row_entity=("station", "name"),
        col_entity=("station", "name"),
    )
    mat.cluster(force=True)
    mat.make_viz()
    return mat


def test_h5ad_roundtrip_preserves_clustering(tmp_path: Path) -> None:
    mat = _clustered_matrix()
    path = save_clustered_matrix_h5ad(mat, tmp_path / "clustergram_od.h5ad")
    assert path.exists() and path.stat().st_size > 0

    back = load_clustered_matrix_h5ad(path)
    assert back._clustered
    assert np.allclose(back.data.values, mat.data.values)
    assert list(back.data.index) == list(mat.data.index)
    assert list(back.data.columns) == list(mat.data.columns)
    # Linkages restored as saved — no re-clustering happened.
    assert np.allclose(
        np.asarray(back.viz["linkage"]["col"]),
        np.asarray(mat.viz["linkage"]["col"]),
    )
    assert list(back.meta_col["station_cluster"]) == list(mat.meta_col["station_cluster"])


def test_save_requires_clustering(tmp_path: Path) -> None:
    import celldega as dega

    mat = dega.clust.Matrix(
        pd.DataFrame([[0.5, 0.5], [0.5, 0.5]], index=["A", "B"], columns=["A", "B"])
    )
    with pytest.raises(ValueError):
        save_clustered_matrix_h5ad(mat, tmp_path / "unclustered.h5ad")


def test_save_clustergrams_h5ad_skips_none(tmp_path: Path) -> None:
    written = save_clustergrams_h5ad(tmp_path, od_mat=_clustered_matrix(), streets_mat=None)
    assert set(written) == {"od"}
    assert (tmp_path / "clustergram_od.h5ad").exists()
    assert not (tmp_path / "clustergram_streets.h5ad").exists()


@pytest.mark.skipif(importlib.util.find_spec("zarr") is None, reason="zarr not installed")
def test_zarr_roundtrip_preserves_clustering(tmp_path: Path) -> None:
    mat = _clustered_matrix()
    path = save_clustered_matrix_zarr(mat, tmp_path / "cgm" / "od.zarr")
    assert path.is_dir() and (path / "zarr.json").exists()

    back = load_clustered_matrix_zarr(path)
    assert back._clustered
    assert np.allclose(back.data.values, mat.data.values)
    assert list(back.data.index) == list(mat.data.index)
    assert list(back.data.columns) == list(mat.data.columns)
    assert np.allclose(
        np.asarray(back.viz["linkage"]["col"]),
        np.asarray(mat.viz["linkage"]["col"]),
    )


@pytest.mark.skipif(importlib.util.find_spec("zarr") is None, reason="zarr not installed")
def test_save_clustergrams_zarr_skips_none(tmp_path: Path) -> None:
    written = save_clustergrams_zarr(tmp_path, od_mat=_clustered_matrix(), streets_mat=None)
    assert set(written) == {"od"}
    assert (tmp_path / "cgm" / "od.zarr" / "zarr.json").exists()
    assert not (tmp_path / "cgm" / "streets.zarr").exists()
