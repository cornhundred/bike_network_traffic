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


def test_loadMonth_only_commits_state_after_config_success():
    # Regression: loadMonth used to assign city/month/view BEFORE fetching
    # config.json. A missing config.json (most Boston/NYC months predate
    # the standalone export) then poisoned the state — the no-op guard
    # swallowed retries and city switches, leaving the previous city's
    # map on screen. The assignment must sit after the !config check,
    # and the guard must compare against the last *successful* load.
    script = _module_script()
    assert "let loadedCity = null" in script
    assert "nextCity === loadedCity" in script
    assert script.index("if (!config)") < script.index("city = nextCity;")
    assert script.index("if (!config)") < script.index(
        "history.replaceState"
    ), "URL must not be rewritten for a load that never happened"


def test_clustergramSize_subtracts_control_panel_height():
    # Regression: celldega stacks a 100px ui_container control panel
    # above its (height + 100) root div. clustergramSize subtracted only
    # the 100px margin, so the pane content overflowed by 100px and the
    # bottom of the Clustergram was cut off (overflow:hidden; measured
    # scrollHeight 1102 vs pane 1000 in headless Chrome).
    script = _module_script()
    assert "const UI_PANEL = 100" in script
    assert "cgmEl.clientHeight - MARGIN - UI_PANEL" in script


def test_playback_postmessage_and_external_play_button():
    # The homepage's top-bar play button drives playback through the
    # viewer; embedded maps hide their own in-map play button.
    script = _module_script()
    assert "externalPlayButton: window.parent !== window" in script
    assert "msg.type === 'toggle-playback'" in script
    assert "map.togglePlayback()" in script
    assert "msg.type === 'set-playback'" in script
    assert "map.setPlaying(Boolean(msg.playing))" in script
    # Playback state is polled back up so the parent's icon stays true.
    assert "map.getPlaybackState()" in script
    assert "type: 'playback-state'" in script
    # Minute progression: posts on minute changes too, carrying t0.
    assert "lastPostedMinute" in script
    assert "t0: state.t0" in script


def test_map_clears_propagate_back_to_clustergram():
    # Map-initiated reverts (click again / empty map) must clear the
    # Clustergram's own highlight, not just the map's derived state.
    script = _module_script()
    assert "key === 'click_info'" in script
    assert "cgm.model.set('selected_rows', [])" in script
    assert "cgm.model.set('selected_cols', [])" in script
    assert "cgm.model.set('matrix_slice_result', {})" in script


def test_standalone_screensaver_advance_only_without_parent():
    # Standalone viewer advances month-to-month itself; embedded it
    # must not, or it would double-advance with index.html.
    script = _module_script()
    assert "async function advanceStandalone()" in script
    assert "autoMonths[(idx + 1) % autoMonths.length]" in script
    assert "if (window.parent === window && state.valid)" in script
    assert "autoAdvanceArmed" in script


def test_restart_playback_forwarded_to_widget():
    script = _module_script()
    assert "msg.type === 'restart-playback'" in script
    assert "map.requestRestartPlayback()" in script


def test_seek_playback_forwarded_to_widget():
    script = _module_script()
    assert "msg.type === 'seek-playback'" in script
    assert "map.seekToHour(Number(msg.hour) || 0)" in script


def test_set_speed_forwarded_to_widget():
    script = _module_script()
    assert "msg.type === 'set-speed'" in script
    assert "map.setSpeed(Number(msg.speed) || 1)" in script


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
