"""Tests for scripts/write_rides_registry.py (per-month metric registries).

Synthetic manifest trees only — no network.
"""

import importlib.util
import json
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "write_rides_registry.py"
_spec = importlib.util.spec_from_file_location("write_rides_registry", _SCRIPT)
wrr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wrr)


def _manifest(city_dir: Path, ym: str, n_rides=None, n_stations=None) -> None:
    """Write a synthetic month manifest with the given fields."""
    d = city_dir / ym
    d.mkdir(parents=True)
    data: dict = {}
    if n_rides is not None:
        data["n_rides"] = n_rides
    if n_stations is not None:
        data["stations"] = [f"s{i}" for i in range(n_stations)]
    (d / "manifest.json").write_text(json.dumps(data), encoding="utf-8")


def test_merge_adds_station_counts(tmp_path) -> None:
    repo = tmp_path / "repo"
    local = tmp_path / "local"
    _manifest(repo / "boston", "2015-01", n_rides=7698, n_stations=58)
    _manifest(repo / "boston", "2015-02", n_rides=3914, n_stations=58)
    _manifest(local / "boston", "2015-03", n_rides=100, n_stations=60)  # local wins
    reg = wrr.write_city_registry("boston", local, repo)
    assert reg is not None
    assert reg["rides"] == {"2015-01": 7698, "2015-02": 3914, "2015-03": 100}
    assert reg["stations"] == {"2015-01": 58, "2015-02": 58, "2015-03": 60}
    # The written file round-trips with both maps sorted.
    out = json.loads((local / "boston" / "rides.json").read_text(encoding="utf-8"))
    assert list(out["rides"]) == sorted(out["rides"])
    assert out["stations"]["2015-01"] == 58


def test_existing_registry_is_monotonic_base(tmp_path) -> None:
    repo = tmp_path / "repo"
    local = tmp_path / "local"
    (repo / "boston").mkdir(parents=True)
    # Counts from months whose manifests were reclaimed must survive a re-run.
    (repo / "boston" / "rides.json").write_text(
        json.dumps({"city": "boston", "rides": {"2014-01": 5},
                    "stations": {"2014-01": 7}}),
        encoding="utf-8",
    )
    _manifest(repo / "boston", "2015-01", n_rides=10, n_stations=3)
    reg = wrr.write_city_registry("boston", local, repo)
    assert reg is not None
    assert reg["rides"] == {"2014-01": 5, "2015-01": 10}
    assert reg["stations"] == {"2014-01": 7, "2015-01": 3}


def test_manifest_missing_fields_are_skipped(tmp_path) -> None:
    repo = tmp_path / "repo"
    local = tmp_path / "local"
    _manifest(repo / "boston", "2015-01", n_rides=42)  # no stations array
    reg = wrr.write_city_registry("boston", local, repo)
    assert reg is not None
    assert reg["rides"] == {"2015-01": 42}
    assert reg["stations"] == {}


def test_no_data_returns_none(tmp_path) -> None:
    assert wrr.write_city_registry("boston", tmp_path / "local", tmp_path / "repo") is None