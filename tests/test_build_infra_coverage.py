"""Tests for scripts/build_infra_coverage.py registry/month helpers.

Network-free: only the local-file loading paths are exercised (the HF
fallback is not hit because local files exist).
"""

import importlib.util
import json
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_infra_coverage.py"
_spec = importlib.util.spec_from_file_location("build_infra_coverage", _SCRIPT)
bic = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bic)


def _write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def test_load_registry_and_months_from_local(tmp_path: Path) -> None:
    _write_json(
        tmp_path / "nyc" / "infra_coverage.json",
        {"city": "nyc", "months": {"2024-01": {"infra_month": "2026-12"}}},
    )
    _write_json(tmp_path / "nyc" / "months.json", {"city": "nyc", "months": ["2024-02", "2024-01"]})

    reg = bic._load_registry("nyc", tmp_path, "http://unused.invalid")
    assert reg["months"]["2024-01"]["infra_month"] == "2026-12"
    assert bic._load_months("nyc", tmp_path, "http://unused.invalid") == ["2024-01", "2024-02"]


def test_load_registry_missing_returns_empty(tmp_path: Path) -> None:
    # No local file and an unreachable HF base: empty registry, no raise.
    reg = bic._load_registry("nyc", tmp_path, "http://127.0.0.1:9")
    assert reg == {"city": "nyc", "months": {}}
    assert bic._load_months("nyc", tmp_path, "http://127.0.0.1:9") == []
