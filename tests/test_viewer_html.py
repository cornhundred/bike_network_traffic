"""Regression tests for viewer.html (standalone host).

The linked view once broke for every month: ``let cgmBase = null`` sat
after ``</html>``, outside the module <script>, so ``ensureClustergram``
threw ``ReferenceError: cgmBase is not defined`` and loadMonth reported
"Failed to load" even though the map itself had loaded. These tests pin
the declaration inside the script and the module's syntax.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
from pathlib import Path

VIEWER = Path(__file__).resolve().parents[1] / "viewer.html"


def _module_script() -> str:
    text = VIEWER.read_text(encoding="utf-8")
    m = re.search(
        r'<script type="module">(.*?)</script>', text, re.DOTALL
    )
    assert m, "viewer.html must contain a module <script>"
    return m.group(1)


def test_cgmBase_declared_inside_module_script():
    text = VIEWER.read_text(encoding="utf-8")
    script = _module_script()
    assert script.count("let cgmBase") == 1
    # Exactly one declaration in the whole file, and it is the in-script one.
    assert text.count("let cgmBase") == 1


def test_nothing_after_html_close():
    text = VIEWER.read_text(encoding="utf-8")
    after = text.split("</html>", 1)[1]
    assert after.strip() == "", f"stray content after </html>: {after!r}"


def test_loadMonth_has_stale_load_guard():
    script = _module_script()
    assert "let loadSeq = 0" in script
    assert script.count("seq !== loadSeq") >= 2


def test_module_script_parses():
    if not shutil.which("node"):
        return  # syntax check only where node is available
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "viewer.mjs"
        path.write_text(_module_script(), encoding="utf-8")
        result = subprocess.run(
            ["node", "--check", str(path)], capture_output=True, text=True, timeout=30
        )
    assert result.returncode == 0, result.stderr
