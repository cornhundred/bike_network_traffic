"""Persist clustered Celldega matrices as ``.h5ad`` + Zarr sidecars.

The demo pages embed the Clustergram's ``export_viz_parquet`` payload in
widget state, but the *source of truth* for a month's clustering should be a
file on disk, not a blob inside an HTML page. Celldega 0.30 has no direct
``Matrix`` h5ad writer; the supported route is::

    mat.to_clustered_adata()            # clustered Matrix -> AnnData
    adata.write_h5ad("clustergram_od.h5ad")
    mat = Matrix.from_clustered_adata(anndata.read_h5ad("clustergram_od.h5ad"))

``to_clustered_adata`` keeps the dendrogram orders, linkages, views,
category colors, metadata, and entities in ``uns["celldega"]``, so
``from_clustered_adata`` restores the Matrix *without re-clustering* and it
can go straight to ``Clustergram(matrix=...)``. (The plain ``to_adata``
drops clustering state — do not use it for this.)

The browser-facing copy is an AnnData Zarr store (``Matrix.write_zarr`` /
``Matrix.read_zarr``, the same format the Celldega gallery uses for its
hosted Clustergrams): ``cgm/od.zarr`` and ``cgm/streets.zarr`` next to the
month/year sidecars, streamed by ``viewer.html`` via the standalone
``celldega.clustergram(..., matrices=[{name, url}])`` loader
(``matrix_from_zarr``). The h5ad files (``clustergram_od.h5ad``,
``clustergram_streets.h5ad``) are the single-file, re-openable archive of
the same clustering. Both are dataset state: gitignored, uploaded to
Hugging Face by ``scripts/sync_data_repo.py --hf`` (``*.h5ad`` + ``cgm/``
in its dataset globs).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

__all__ = [
    "OD_H5AD_NAME",
    "OD_ZARR_NAME",
    "STREETS_H5AD_NAME",
    "STREETS_ZARR_NAME",
    "load_clustered_matrix_h5ad",
    "load_clustered_matrix_zarr",
    "record_clustergrams_in_manifest",
    "record_zarr_in_manifest",
    "save_clustered_matrix_h5ad",
    "save_clustered_matrix_zarr",
    "save_clustergrams_h5ad",
    "save_clustergrams_zarr",
]

OD_H5AD_NAME = "clustergram_od.h5ad"
STREETS_H5AD_NAME = "clustergram_streets.h5ad"
# Browser-facing Zarr stores live under ``cgm/`` (the same prefix the
# standalone celldega.js loader uses for DegaFiles), one store per matrix.
OD_ZARR_NAME = "cgm/od.zarr"
STREETS_ZARR_NAME = "cgm/streets.zarr"


def save_clustered_matrix_h5ad(mat: Any, path: str | Path) -> Path:
    """Write a clustered ``celldega.clust.Matrix`` to ``path`` as h5ad.

    Raises ``ValueError`` (from ``Matrix.to_clustered_adata``) when the
    matrix has not been clustered yet — call ``mat.cluster()`` first.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    mat.to_clustered_adata().write_h5ad(path)
    return path


def load_clustered_matrix_h5ad(path: str | Path) -> Any:
    """Restore a clustered ``celldega.clust.Matrix`` from an h5ad file.

    The returned matrix is clustered (dendrograms/views/colors restored,
    nothing re-computed) and can be passed to ``Clustergram(matrix=...)``
    or ``make_stacked_clustergram`` directly.
    """
    import anndata
    from celldega.clust import Matrix

    return Matrix.from_clustered_adata(anndata.read_h5ad(Path(path)))


def save_clustered_matrix_zarr(mat: Any, path: str | Path) -> Path:
    """Write a clustered ``celldega.clust.Matrix`` to ``path`` as a Zarr store.

    ``path`` should end in ``.zarr`` (a directory, e.g. ``cgm/od.zarr``).
    Raises ``ValueError`` (from ``Matrix.to_clustered_adata``) when the
    matrix has not been clustered yet — call ``mat.cluster()`` first.
    Requires the ``zarr`` package (pulled in by ``celldega``).
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    mat.write_zarr(path)
    return path


def load_clustered_matrix_zarr(path: str | Path) -> Any:
    """Restore a clustered ``celldega.clust.Matrix`` from a Zarr store.

    The returned matrix is clustered (dendrograms/views/colors restored,
    nothing re-computed) and can be passed to ``Clustergram(matrix=...)``
    or ``make_stacked_clustergram`` directly.
    """
    from celldega.clust import Matrix

    return Matrix.read_zarr(Path(path))


def save_clustergrams_zarr(
    out_dir: str | Path,
    *,
    od_mat: Any | None = None,
    streets_mat: Any | None = None,
) -> dict[str, Path]:
    """Write whichever clustered matrices are given as Zarr stores in ``out_dir``.

    Stores land at ``<out_dir>/cgm/od.zarr`` and
    ``<out_dir>/cgm/streets.zarr``. Returns ``{"od": Path(...),
    "streets": Path(...)}`` for the matrices actually written. Matrices
    that are ``None`` are skipped.
    """
    out_dir = Path(out_dir)
    written: dict[str, Path] = {}
    if od_mat is not None:
        written["od"] = save_clustered_matrix_zarr(od_mat, out_dir / OD_ZARR_NAME)
    if streets_mat is not None:
        written["streets"] = save_clustered_matrix_zarr(streets_mat, out_dir / STREETS_ZARR_NAME)
    return written


def save_clustergrams_h5ad(
    out_dir: str | Path,
    *,
    od_mat: Any | None = None,
    streets_mat: Any | None = None,
) -> dict[str, Path]:
    """Write whichever clustered matrices are given into ``out_dir``.

    Returns ``{"od": Path(...), "streets": Path(...)}`` for the matrices
    actually written. Matrices that are ``None`` are skipped.
    """
    out_dir = Path(out_dir)
    written: dict[str, Path] = {}
    if od_mat is not None:
        written["od"] = save_clustered_matrix_h5ad(od_mat, out_dir / OD_H5AD_NAME)
    if streets_mat is not None:
        written["streets"] = save_clustered_matrix_h5ad(streets_mat, out_dir / STREETS_H5AD_NAME)
    return written


def record_clustergrams_in_manifest(
    manifest_path: str | Path,
    written: dict[str, Path],
    *,
    shapes: dict[str, tuple[int, int]] | None = None,
) -> None:
    """Record h5ad sidecars in ``manifest.json`` (best-effort, never fatal).

    Adds a ``clustergrams`` name->filename map and ``files`` entries
    (``rows`` = number of destinations/rows of the matrix, ``bytes`` = file
    size), matching the parquet entries' shape. A missing or unreadable
    manifest is a no-op — the h5ad files themselves are already written.
    """
    manifest_path = Path(manifest_path)
    if not written or not manifest_path.is_file():
        return
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return
    shapes = shapes or {}
    files = manifest.setdefault("files", {})
    name_map = manifest.setdefault("clustergrams", {})
    for kind, path in written.items():
        filename = path.name
        name_map[kind] = filename
        entry = files.setdefault(filename, {})
        entry["bytes"] = path.stat().st_size
        if kind in shapes:
            entry["rows"] = shapes[kind][0]
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def record_zarr_in_manifest(
    manifest_path: str | Path,
    written: dict[str, Path],
    *,
    shapes: dict[str, tuple[int, int]] | None = None,
) -> None:
    """Record Zarr stores in ``manifest.json`` (best-effort, never fatal).

    Adds a ``zarr`` name->relative-path map (e.g. ``{"od": "cgm/od.zarr"}``)
    and ``files`` entries keyed by the store path (``bytes`` = total store
    size, ``rows`` = matrix row count), matching the parquet entries' shape.
    A missing or unreadable manifest is a no-op — the stores themselves are
    already written.
    """
    manifest_path = Path(manifest_path)
    if not written or not manifest_path.is_file():
        return
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return
    shapes = shapes or {}
    files = manifest.setdefault("files", {})
    name_map = manifest.setdefault("zarr", {})
    base = manifest_path.parent
    for kind, path in written.items():
        rel = path.relative_to(base).as_posix() if path.is_relative_to(base) else path.name
        name_map[kind] = rel
        entry = files.setdefault(rel, {})
        entry["bytes"] = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
        if kind in shapes:
            entry["rows"] = shapes[kind][0]
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
