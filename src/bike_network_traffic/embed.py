from __future__ import annotations

from pathlib import Path
from typing import Any

from ipywidgets.embed import dependency_state, embed_minimal_html


def save_minimal_html(
    *views: Any,
    path: str | Path,
    **kwargs: Any,
) -> None:
    """Write HTML with embedded widget state (ipywidgets ``embed_minimal_html``).

    Map raster tiles expect a normal HTTP origin; open the file via
    ``python -m http.server`` (or similar), not ``file://``.

    Two size guards, both load-bearing for the GitHub Pages artifact
    (930 demo pages, 1 GB Pages limit):

    - ``state`` is restricted to the given views plus their dependencies
      (children, layouts, jsdlinks). ``embed_minimal_html`` with
      ``state=None`` serializes ipywidgets' global ``_instances`` registry —
      *every* widget created in the process, including superseded
      Clustergrams and the flow widget from a previous page export in the
      same run. A map-only page written second therefore embedded both
      flow widgets (~2x).
    - ``indent=None`` writes compact JSON. The ipywidgets default
      ``indent=2`` pretty-prints the state (NYC 2026-03: 18 MB compact
      became a 44 MB page) for no benefit in a generated file.
    """
    views_list = list(views)
    drop_defaults = kwargs.get("drop_defaults", True)
    state = dependency_state(views_list, drop_defaults=drop_defaults)
    embed_minimal_html(
        Path(path),
        views=views_list,
        state=state,
        indent=kwargs.pop("indent", None),
        **kwargs,
    )
