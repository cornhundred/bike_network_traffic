"""Tests for growth.html's city order and rank-ordered hover tooltips.

Cities are ordered east to west (east coast, Midwest, west coast);
the hover tooltip ranks cities by the hovered panel's metric value
for the hovered month, highest first.
"""

from __future__ import annotations

import re
from pathlib import Path

GROWTH = Path(__file__).resolve().parents[1] / "growth.html"
EXPECTED_ORDER = [
    "boston",
    "nyc",
    "montreal",
    "philadelphia",
    "dc",
    "pittsburgh",
    "columbus",
    "chicago",
    "austin",
    "portland",
    "baywheels",
    "losangeles",
]


def _script() -> str:
    text = GROWTH.read_text(encoding="utf-8")
    m = re.search(r"<script>(.*?)</script>", text, re.DOTALL)
    assert m, "growth.html must contain a plain <script>"
    return m.group(1)


def test_cities_ordered_east_to_west() -> None:
    ids = re.findall(r"\{ id: '([a-z]+)', name:", _script())
    assert ids == EXPECTED_ORDER


def test_tooltip_ranks_by_hovered_panel_metric() -> None:
    script = _script()
    # The tooltip is rebuilt with the hovered panel's metric and
    # sorts cities by that metric's value, highest first, nulls last.
    assert "function rebuildTip(i, metric)" in script
    assert "rank: metricAt(c.id, metric, ym)" in script
    assert "return b.rank - a.rank || a.idx - b.idx;" in script
    assert "if (a.rank === null) return 1;" in script
    # Hovering a different panel at the same month re-ranks.
    assert "function showHover(i, cx, cy, metric)" in script
    assert "metric !== lastHoverMetric" in script
    assert "rebuildTip(i, metric);" in script
