"""save_minimal_html must embed only the requested views, compactly.

Regression tests for the Pages-artifact blowup: ``embed_minimal_html``
with ``state=None`` serializes ipywidgets' global ``_instances`` registry
(every widget ever created in the process) and pretty-prints with
``indent=2``. ``save_minimal_html`` restricts state to the given views
plus dependencies and writes compact JSON.
"""

import json
import re
from pathlib import Path

import pytest

from bike_network_traffic import BikeFlowMapWidget, save_minimal_html


@pytest.fixture(autouse=True)
def _fresh_registry():
    from ipywidgets.widgets import widget as _widget_mod

    _widget_mod._instances.clear()
    yield
    _widget_mod._instances.clear()


def _state_of(path: Path) -> dict:
    body = path.read_text(encoding="utf-8")
    m = re.search(
        r'<script type="application/vnd.jupyter.widget-state\+json">(.*?)</script>',
        body,
        re.S,
    )
    assert m, "widget-state script missing"
    return json.loads(m.group(1))["state"]


def _marker_widget(marker: str) -> BikeFlowMapWidget:
    w = BikeFlowMapWidget()
    w.stations = [{"name": marker, "lat": 42.0, "lng": -71.0, "station_id": "1", "cluster_id": 1}]
    return w


def test_embed_only_includes_requested_view(tmp_path: Path) -> None:
    _marker_widget("STALE-MARKER")  # created, but must not leak into the embed
    wanted = _marker_widget("WANTED-MARKER")
    out = tmp_path / "page.html"
    save_minimal_html(wanted, path=out, drop_defaults=False)

    body = out.read_text(encoding="utf-8")
    assert "WANTED-MARKER" in body
    assert "STALE-MARKER" not in body
    state = _state_of(out)
    flow_models = [m for m in state.values() if m.get("model_name") == "AnyModel"]
    assert len(flow_models) == 1


def test_embed_is_compact_json(tmp_path: Path) -> None:
    out = tmp_path / "page.html"
    save_minimal_html(_marker_widget("COMPACT"), path=out, drop_defaults=False)
    body = out.read_text(encoding="utf-8")
    m = re.search(
        r'<script type="application/vnd.jupyter.widget-state\+json">(.*?)</script>',
        body,
        re.S,
    )
    assert m
    # indent=2 pretty-printing would put every key on its own line.
    assert '\n    "' not in m.group(1)
    assert '\n  "state"' not in m.group(1)
