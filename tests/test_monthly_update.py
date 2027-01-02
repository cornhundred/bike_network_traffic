"""Tests for the monthly-update entry point and its gap reporter.

The heavy lifting (exports, HF uploads, deploys) lives in the shell
scripts and is exercised manually; here we pin the wiring: the npm
scripts, the script's syntax and stage order, and the gap-reporter's
present/missing rule (manifest + config both 200).
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_UPDATE = ROOT / "scripts" / "monthly_update.sh"
_REPORTER = ROOT / "scripts" / "report_missing_months.py"

_spec = importlib.util.spec_from_file_location("report_missing_months", _REPORTER)
rmm = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rmm)


def test_npm_update_scripts_point_at_monthly_update() -> None:
    pkg = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))
    assert pkg["scripts"]["update"] == "sh scripts/monthly_update.sh"
    assert pkg["scripts"]["update:dry-run"] == "sh scripts/monthly_update.sh --dry-run"
    assert _UPDATE.is_file()
    assert _REPORTER.is_file()


def test_monthly_update_shell_syntax() -> None:
    result = subprocess.run(["sh", "-n", str(_UPDATE)], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr


def test_monthly_update_stages_in_order() -> None:
    # Body only: the header comment also names the stages.
    full_text = _UPDATE.read_text(encoding="utf-8")
    text = full_text[full_text.index("STATUS=0") :]
    stages = [
        "export_bike_infra.py",  # monthly infra snapshot first
        "backlog_to_hf.sh",  # missing months + years, published
        "write_rides_registry.py",  # rides before months (union input)
        "write_month_registry.py",
        "sync_data_repo.py --hf",  # infra + registries upload
        "git push origin main",  # redeploy via pages.yml
    ]
    positions = [text.index(s) for s in stages]
    assert positions == sorted(positions), stages
    # The dry run is a preview only: it must not export or upload.
    assert "--dry-run" in full_text and "report_missing_months.py" in full_text
    # Never auto-commit a dirty tree.
    assert "git status --porcelain" in text
    # All twelve cities by default (Phase 2 included).
    for city in (
        "boston",
        "nyc",
        "dc",
        "chicago",
        "baywheels",
        "portland",
        "columbus",
        "losangeles",
        "philadelphia",
        "montreal",
        "pittsburgh",
        "austin",
    ):
        assert city in full_text.split("ALL_CITIES=")[1].splitlines()[0]


def test_find_missing_months_requires_manifest_and_config() -> None:
    # 2018-01: both 200 (present); 2018-02: config 404 (missing);
    # 2018-03: manifest 404 (missing); 2018-04: transport error (missing).
    statuses = {
        "https://hf.test/boston/2018-01/manifest.json": 200,
        "https://hf.test/boston/2018-01/config.json": 200,
        "https://hf.test/boston/2018-02/manifest.json": 200,
        "https://hf.test/boston/2018-02/config.json": 404,
        "https://hf.test/boston/2018-03/manifest.json": 404,
        "https://hf.test/boston/2018-03/config.json": 200,
        "https://hf.test/boston/2018-04/manifest.json": 0,
        "https://hf.test/boston/2018-04/config.json": 0,
    }
    missing = rmm.find_missing_months(
        "boston",
        [(2018, 1), (2018, 2), (2018, 3), (2018, 4)],
        "https://hf.test/",
        head_fn=statuses.__getitem__,
    )
    assert missing == ["2018-02", "2018-03", "2018-04"]
