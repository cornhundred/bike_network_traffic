"""Rebuild one city's gallery page (e.g. ``Boston``) from build_widget_htmls.ipynb.

The full notebook rebuilds all four cities (~45 min, and Chicago's month=None
config currently produces an empty-payload page). This driver execs the same
CELL_TEMPLATE/build_one machinery for a single city, so one page can be
refreshed in isolation. Run from the repo root:

    .venv/bin/python scripts/rebuild_city.py Boston
"""
import json
import sys
from pathlib import Path

label = sys.argv[1] if len(sys.argv) > 1 else "Boston"
nb = json.loads(Path("build_widget_htmls.ipynb").read_text(encoding="utf-8"))
# Cell 1: imports + ROOT/TIMEOUT_S/CITIES. Cell 3: CELL_TEMPLATE + build_one +
# the build loop (iterates CITIES, which we filter below).
src1 = "".join(nb["cells"][1]["source"])
src3 = "".join(nb["cells"][3]["source"])
ns: dict = {"__name__": "__main__"}
exec(compile(src1, "build_widget_htmls.cell1", "exec"), ns)
ns["CITIES"] = [c for c in ns["CITIES"] if c["label"].lower() == label.lower()]
if not ns["CITIES"]:
    raise SystemExit(f"no city labeled {label!r} in CITIES: {[c['label'] for c in ns['CITIES']]}")
exec(compile(src3, "build_widget_htmls.cell3", "exec"), ns)
print("results:", {k: (v[0] if isinstance(v, tuple) else v) for k, v in (ns.get("results") or {}).items()})