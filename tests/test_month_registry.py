"""Tests for scripts/write_month_registry.py (the months.json registry).

Regression: the registry used to scan only the local tree, so a re-run
after backlog_to_hf.sh reclaimed a city's month sidecars overwrote a
complete months.json with a few-month stub (Bay Wheels: 2026 only,
Portland: three 2019 months). The registry must now be monotonic —
the previous registry and rides.json keys survive a reclaim.

Synthetic trees only — no network (hf_base is left unset).
"""

import importlib.util
import json
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "write_month_registry.py"
_spec = importlib.util.spec_from_file_location("write_month_registry", _SCRIPT)
wmr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wmr)


def _sidecar_month(city_dir: Path, ym: str) -> None:
    d = city_dir / ym
    d.mkdir(parents=True)
    (d / "manifest.json").write_text("{}", encoding="utf-8")
    (d / "routes.parquet").write_bytes(b"")


def test_local_sidecars_and_demo_pages(tmp_path) -> None:
    city = tmp_path / "baywheels"
    _sidecar_month(city, "2026-11")
    _sidecar_month(city, "2026-10")
    demo = city / "2026-09"
    demo.mkdir()
    (demo / "demo_map_only.html").write_text("<html/>", encoding="utf-8")
    # An empty month dir (reclaimed sidecars) must not count on its own.
    (city / "2026-08").mkdir()
    reg = wmr.write_city_registry(city)
    assert reg == {
        "city": "baywheels",
        "months": ["2026-11", "2026-10", "2026-09"],
        "latest": "2026-11",
    }


def test_reclaimed_months_survive_via_previous_registry_and_rides(tmp_path) -> None:
    # The reclaim scenario: no sidecars or pages on disk at all.
    city = tmp_path / "portland"
    city.mkdir()
    (city / "months.json").write_text(
        json.dumps({"city": "portland", "months": ["2020-08", "2020-07"], "latest": "2020-08"}),
        encoding="utf-8",
    )
    (city / "rides.json").write_text(
        json.dumps(
            {
                "city": "portland",
                "rides": {"2016-07": 100, "2020-08": 50},
                "stations": {"2016-07": 12},
            }
        ),
        encoding="utf-8",
    )
    reg = wmr.write_city_registry(city)
    assert reg is not None
    assert reg["months"] == ["2020-08", "2020-07", "2016-07"]
    assert reg["latest"] == "2020-08"


def test_rides_keys_fill_a_stub_registry(tmp_path) -> None:
    # Bay Wheels as found: months.json held only 2026, rides.json all 106.
    city = tmp_path / "baywheels"
    city.mkdir()
    (city / "months.json").write_text(
        json.dumps({"city": "baywheels", "months": ["2026-11", "2026-10"], "latest": "2026-11"}),
        encoding="utf-8",
    )
    rides = {f"20{y}-{m:02d}": 1 for y in (18, 19) for m in range(1, 13)}
    (city / "rides.json").write_text(
        json.dumps({"city": "baywheels", "rides": rides, "stations": {}}),
        encoding="utf-8",
    )
    reg = wmr.write_city_registry(city)
    assert reg is not None
    assert len(reg["months"]) == 26
    assert reg["months"][0] == "2026-11"
    assert reg["months"][-1] == "2018-01"


def test_no_data_returns_none(tmp_path) -> None:
    city = tmp_path / "nowhere"
    city.mkdir()
    assert wmr.write_city_registry(city) is None
    assert not (city / "months.json").exists()
