"""Tests for the local demo page (scripts/export_month_parquet.py --parquet-url).

Synthetic data only — no network. Validates the export -> sidecar ->
streaming-demo-page loop that ``npm --prefix js run serve`` makes
testable locally without OSM or trip downloads.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _fresh_ipywidgets_registry():
    """Keep ipywidgets' global widget/link registry clean between tests.

    ipywidgets keeps a strong reference to every widget ever created
    (``widget._instances``), and ``embed_minimal_html`` serializes that whole
    registry when no explicit ``state`` is passed. celldega's ``Clustergram``
    closes the previous instance registered under the same name (we never pass
    one, so they all collide) — ``comm`` becomes ``None`` — but the
    ``jsdlink``s from ``link_flow_to_clustergram`` stay in the registry still
    pointing at the dead widget, so a stale link from an earlier test crashes
    a later embed with ``'NoneType' object has no attribute 'comm_id'``.
    """
    from ipywidgets.widgets import widget as _widget_mod

    _widget_mod._instances.clear()
    yield
    _widget_mod._instances.clear()


def _load_script():
    """Import scripts/export_month_parquet.py by path (it's not a package module)."""
    path = REPO_ROOT / "scripts" / "export_month_parquet.py"
    spec = importlib.util.spec_from_file_location("export_month_parquet", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["export_month_parquet"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_synthetic_export_and_demo_page(tmp_path: Path) -> None:
    mod = _load_script()
    rc = mod.main(
        [
            "synth",
            "2026",
            "3",
            "--out",
            str(tmp_path),
            "--synthetic",
            "--compression",
            "snappy",
            "--parquet-url",
            "http://localhost:8765/synth",
        ]
    )
    assert rc == 0

    # Sidecars + manifest written.
    for name in ("routes.parquet", "rides.parquet", "edges.parquet", "hotspots.parquet"):
        assert (tmp_path / name).exists(), name
    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["city"] == "synth"
    assert manifest["n_routes"] == manifest["files"]["routes.parquet"]["rows"]
    assert manifest["n_rides"] == manifest["files"]["rides.parquet"]["rows"] > 0
    assert manifest["stations"] == ["A", "B", "C"]

    # Demo page written, small, and wired to stream the sidecar dir.
    demo = tmp_path / "demo_widget.html"
    assert demo.exists()
    body = demo.read_text(encoding="utf-8")
    assert demo.stat().st_size < 15_000_000, "demo page should not embed big payloads"
    assert "http://localhost:8765/synth/" in body, "parquet_url missing from page state"
    assert "parquet_url" in body
    # The widget JS must be embedded in the state: anywidget's `_esm` trait
    # defaults to the JS text, so a drop_defaults=True embed silently ships a
    # page with no widget JS at all.
    assert '"_esm"' in body, "widget JS (_esm) missing from embedded state"

    # Standalone-host artifacts: config.json (synced traits, fetchable)
    # and AnnData Zarr stores (cgm/<name>.zarr for the standalone
    # celldega.js Clustergram, loaded via matrix_from_zarr) written
    # next to the sidecars.
    config = json.loads((tmp_path / "config.json").read_text(encoding="utf-8"))
    assert config["parquet_url"] == "http://localhost:8765/synth/"
    assert [s["name"] for s in config["stations"]] == ["A", "B", "C"]
    assert config["transition_topk"]
    for name in ("od", "streets"):
        assert (tmp_path / "cgm" / f"{name}.zarr" / "zarr.json").exists(), f"cgm/{name}.zarr"


def test_existing_sidecars_skip_and_regenerate_demo(tmp_path: Path) -> None:
    mod = _load_script()
    rc = mod.main(["synth", "2026", "3", "--out", str(tmp_path), "--synthetic"])
    assert rc == 0
    routes_mtime = (tmp_path / "routes.parquet").stat().st_mtime_ns

    # Re-run without --force-rerun: skips export, no demo page (no --parquet-url).
    rc = mod.main(["synth", "2026", "3", "--out", str(tmp_path), "--synthetic"])
    assert rc == 0
    assert (tmp_path / "routes.parquet").stat().st_mtime_ns == routes_mtime
    assert not (tmp_path / "demo_widget.html").exists()

    # Re-run with --parquet-url: regenerates just the demo page.
    rc = mod.main(
        [
            "synth",
            "2026",
            "3",
            "--out",
            str(tmp_path),
            "--synthetic",
            "--parquet-url",
            "http://localhost:8765/synth",
        ]
    )
    assert rc == 0
    assert (tmp_path / "demo_widget.html").exists()
    # Routes untouched by the skip path.
    assert (tmp_path / "routes.parquet").stat().st_mtime_ns == routes_mtime
