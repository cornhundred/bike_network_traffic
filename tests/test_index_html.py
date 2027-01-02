"""Regression tests for index.html's top control bar.

The city dropdown / view dropdown were replaced by CAPITAL text buttons
(selected = blue, clerk-button style) and the widget's in-map play button
moved up into this bar: the parent posts toggle-playback to the viewer
iframe and mirrors the viewer's playback-state reports.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
from pathlib import Path

INDEX = Path(__file__).resolve().parents[1] / "index.html"


def _script() -> str:
    text = INDEX.read_text(encoding="utf-8")
    m = re.search(r"<script>(.*?)</script>", text, re.DOTALL)
    assert m, "index.html must contain a plain <script>"
    return m.group(1)


def test_no_dropdowns_in_top_bar():
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="city-select"' not in text
    assert 'id="mode-select"' not in text
    # The only <select> left is the compact playback-speed dropdown.
    assert text.count("<select") == 1
    assert 'id="play-speed"' in text


def test_capital_city_and_view_text_buttons():
    text = INDEX.read_text(encoding="utf-8")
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
    ):
        assert 'class="text-btn city-btn' in text and f'data-city="{city}"' in text
    for view in ("map", "linked"):
        assert f'data-view="{view}"' in text
    # Compact city labels so all nine fit inline next to the player
    # (full names live in aria-labels).
    for label in (
        "Bos",
        "NYC",
        "Mtl",
        "Philly",
        "DC",
        "Pgh",
        "Col",
        "Chi",
        "Aus",
        "Pdx",
        "Bay",
        "LA",
    ):
        assert f">{label}</button>" in text
    assert ">New York</button>" not in text
    assert ">Washington, DC</button>" not in text
    assert ">Philadelphia</button>" not in text
    # MAP|CLUST segmented control: divider between the segments, MAP
    # pre-selected (always visible), CLUST off until toggled.
    assert 'class="btn-group view-seg"' in text
    assert '<span class="view-seg-div" aria-hidden="true">|</span>' in text
    assert ">Map</button>" in text and ">Clust</button>" in text
    script = _script()
    # MAP is always blue; only CLUST toggles with the view.
    assert "function markViewSelected()" in script
    assert "var on = isClust ? selView === 'linked' : true;" in script
    assert "selView = selView === 'linked' ? 'map' : 'linked';" in script
    # Uppercase rendering + blue-when-selected, gray otherwise.
    assert "text-transform: uppercase" in text
    assert ".text-btn.sel { color: #1f77b4; }" in text
    assert ".text-btn {" in text and "color: #9aa1a8" in text
    # Exactly one pre-selected city and one pre-selected view (MAP).
    assert text.count('class="text-btn city-btn sel"') == 1
    assert text.count('class="text-btn view-btn sel"') == 1


def test_play_button_lives_in_top_bar():
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="play-btn"' in text
    script = _script()
    assert "{ type: 'toggle-playback' }" in script
    assert "msg.type === 'playback-state'" in script
    assert "pendingPlaybackToggle" in script


def test_open_standalone_link_dropped():
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="open-widget"' not in text
    assert "open standalone" not in text
    assert "openWidget" not in _script()


def test_play_clock_minute_progression():
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="play-clock"' in text
    # Play button + clock are grouped, above the month chart.
    assert text.index('id="play-clock"') < text.index('<div class="timeline">')
    script = _script()
    # Clock ticks every 5 minutes (see test_play_clock_ticks_every_5_minutes).
    assert "fmtPlayClock(msg.t0 + ticked)" in script
    assert "playClock.textContent" in script


def test_city_switch_keeps_month_when_published():
    # The flight keeps the same month: pickDefault only resets when the
    # new city does not publish the selected month.
    script = _script()
    assert "if (selYM && monthSet[selYM]) return;" in script
    assert "loadRegistries(selCity)" in script


def test_fullscreen_button_keeps_selectors_visible():
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="fullscreen-btn"' in text
    assert 'id="embed"' in text
    # Fullscreen targets the whole embed container (city + month
    # selectors above the map), not the iframe alone.
    assert ".embed:fullscreen" in text
    assert ".embed:fullscreen iframe.map-full" in text
    script = _script()
    assert "embedEl.requestFullscreen()" in script
    assert "document.fullscreenElement === embedEl" in script
    assert "document.addEventListener('fullscreenchange'" in script


def test_no_season_color_key_and_icon_fullscreen_in_control_row():
    text = INDEX.read_text(encoding="utf-8")
    # Season color key removed entirely.
    assert 'class="tl-legend"' not in text
    assert 'class="tl-key"' not in text
    assert ".tl-legend" not in text
    # Full-screen button sits in the left control row, next to the
    # view buttons (before the timeline), icon-only.
    assert text.index('id="fullscreen-btn"') < text.index('<div class="timeline">')
    assert text.index('id="fullscreen-btn"') > text.index('data-view="linked"')
    # Icon-only expand arrows (diagonal, feather maximize) in the markup;
    # the words live in the accessible label / tooltip.
    assert 'aria-label="Enter full screen">' in text
    assert 'viewBox="0 0 24 24"' in text
    assert 'stroke="currentColor"' in text
    assert "Full screen</button>" not in text
    script = _script()
    assert "var ICON_EXPAND =" in script
    assert "var ICON_COLLAPSE =" in script
    assert "fullscreenBtn.innerHTML = on ? ICON_COLLAPSE : ICON_EXPAND;" in script


def test_screensaver_advances_to_next_month_and_loops():
    script = _script()
    assert "function advanceToNextMonth()" in script
    # Next published month, wrapping to the first after the last.
    assert "monthsAsc[(idx + 1) % monthsAsc.length]" in script
    # Only a playing month that reached its end advances; a user
    # pause short of the end must not.
    assert "msg.simT >= endT" in script
    # The advance arms a restart, so the next month starts at its
    # first busy hour and plays (not the preserved end-of-month time).
    assert "requestRestartPlayback()" in script


def test_month_click_starts_animation():
    # Clicking a month bar arms a restart: the new month opens at
    # its first busy hour and plays, even if paused or ended.
    script = _script()
    assert "requestRestartPlayback();" in script
    assert "{ type: 'restart-playback' }" in script
    assert "function requestRestartPlayback()" in script


def test_play_clock_is_12_hour_ampm():
    script = _script()
    # 12-hour conversion: midnight/noon wrap to 12, AM before noon.
    assert "var h12 = h24 % 12 || 12;" in script
    assert "(h24 < 12 ? 'AM' : 'PM')" in script
    assert "p2(d.getUTCHours())" not in script
    # Room for the longer "MM-DD H:MM AM/PM" string.
    assert "min-width: 106px" in INDEX.read_text(encoding="utf-8")


def test_play_clock_ticks_every_5_minutes():
    script = _script()
    # Parent clock rounds the playhead to 5-minute boundaries.
    assert "var ticked = Math.floor(msg.simT / 300) * 300;" in script
    assert "playClock.textContent = fmtPlayClock(msg.t0 + ticked);" in script


def test_day_of_week_indicator_beside_play_clock():
    text = INDEX.read_text(encoding="utf-8")
    # Day-of-week element sits in the play group, above the month chart.
    assert 'id="play-dow"' in text
    assert text.index('id="play-dow"') < text.index('id="play-clock"')
    assert text.index('id="play-dow"') < text.index('<div class="timeline">')
    script = _script()
    assert "var PLAY_DOW = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];" in script
    assert "function fmtPlayDow(epochSec)" in script
    assert "playDow.textContent = fmtPlayDow(msg.t0 + ticked);" in script


def test_no_pills_and_what_is_this_is_current():
    text = INDEX.read_text(encoding="utf-8")
    # The little pills at the top of the page are gone.
    assert 'class="pill' not in text
    assert ".pill-row" not in text
    assert ".pill {" not in text
    # Hugging Face storage + monthly uploads are mentioned.
    assert "https://huggingface.co/datasets/cornhundred/bike_network_traffic_data" in text
    assert "uploaded monthly" in text
    # Outdated claims removed: In/Out/Both/Off pill, 0.5-4x, embedded builds.
    assert "In&nbsp;/&nbsp;Out" not in text
    assert "0.5–4×" not in text
    assert "self-contained embedded builds" not in text
    assert "data-total-rides-count" in text  # live-computed total stays
    # Current behavior: inbound/outbound together, month loop, 0.25-4x,
    # Jupyter anywidget + standalone JS embedding.
    assert "inbound" in text and "outbound" in text
    assert "0.25–4×" in text
    assert "Jupyter notebook" in text
    assert "createBikeFlowMap" in text


def test_timeline_scrubber_beside_play_button():
    text = INDEX.read_text(encoding="utf-8")
    # Scrubber lives in the top play group, above the month chart.
    assert 'id="play-scrub"' in text
    assert text.index('id="play-scrub"') < text.index('<div class="timeline">')
    assert 'type="range"' in text
    script = _script()
    assert "var playScrub = document.getElementById('play-scrub');" in script
    assert "{ type: 'seek-playback', hour: Number(playScrub.value) | 0 }" in script
    # Follows the playhead (max = hours - 1) except while dragging.
    assert "playScrub.max = String(msg.hours - 1);" in script
    assert "if (!scrubbing)" in script


def test_no_year_slider_under_month_chart():
    # Manual horizontal scrolling only: no dedicated slider bar
    # (removed for compactness; the native scroller stays).
    text = INDEX.read_text(encoding="utf-8")
    assert 'id="tl-scrub"' not in text
    assert ".tl-slider-bar" not in text
    assert "tlScrub" not in _script()
    assert "updateTlSlider" not in _script()


def test_playback_strip_lives_in_top_bar_with_compact_controls():
    text = INDEX.read_text(encoding="utf-8")
    # Speed dropdown moved up beside the scrubber.
    assert 'id="play-speed"' in text
    assert text.index('id="play-speed"') < text.index('<div class="timeline">')
    for opt in ('value="0.25"', 'value="0.5"', 'value="1"', 'value="2"', 'value="4"'):
        assert opt in text
    # Play/pause is a compact text toggle: ">" paused, "||" playing,
    # blue while playing (no boxed icon button).
    assert 'aria-label="Play or pause the ride animation">&gt;</button>' in text
    assert "#play-btn.playing { color: #1f77b4; }" in text
    script = _script()
    assert "playBtn.textContent = msg.playing ? '||' : '>';" in script
    assert "{ type: 'set-speed', speed: Number(playSpeed.value) || 1 }" in script
    assert "var playSpeed = document.getElementById('play-speed');" in script


def test_script_parses():
    if not shutil.which("node"):
        return  # syntax check only where node is available
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "index.js"
        path.write_text(_script(), encoding="utf-8")
        result = subprocess.run(
            ["node", "--check", str(path)], capture_output=True, text=True, timeout=30
        )
    assert result.returncode == 0, result.stderr


def test_compact_player_and_timeline():
    text = INDEX.read_text(encoding="utf-8")
    script = _script()
    # Player: day-of-week sized to its label (no fixed min-width), scrubber
    # capped well below the old 320px, speed select trimmed.
    dow_block = text[text.index("#play-dow {") : text.index("#play-scrub")]
    assert "min-width" not in dow_block
    assert "max-width: 320px" not in text
    assert "flex: 0 1 130px; min-width: 80px; max-width: 170px;" in text
    assert "height: 24px" in text
    # Timeline: shorter bars (JS BAR_MAX_PX must match .tl-bars height).
    assert "var BAR_MAX_PX = 48;" in script
    assert "height: 48px;" in text
    assert "height: 64px;" not in text
    assert "padding: 10px 12px 2px;" in text


def test_city_cards_switch_in_place_like_top_buttons():
    text = INDEX.read_text(encoding="utf-8")
    # Cards are buttons keyed by data-city, not links to viewer.html.
    assert 'class="city-card' in text
    assert '<a class="city-card"' not in text
    assert 'href="viewer.html?city=' not in text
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
    ):
        assert '<button type="button" class="city-card' in text
        assert f'data-city="{city}" aria-pressed=' in text
    # Exactly one pre-selected card (Boston, the default city).
    assert text.count('class="city-card sel"') == 1
    script = _script()
    # Cards share the top buttons' switch path (month kept when published).
    assert (
        "var cityCards = Array.prototype.slice.call(document.querySelectorAll('.city-card'));"
        in script
    )
    assert "function switchCity(city)" in script
    assert "markSelected(cityCards, 'data-city', selCity);" in script
    assert "cityCards.forEach" in script
    # Clicking a card brings the main view into frame.
    assert "embedEl.scrollIntoView" in script


def test_cities_ordered_east_to_west():
    text = INDEX.read_text(encoding="utf-8")
    expected = [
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
    # Top CAPITAL city buttons.
    top = re.findall(r'class="text-btn city-btn[^"]*" data-city="([a-z]+)"', text)
    assert top == expected
    # City cards grid.
    cards = re.findall(r'class="city-card[^"]*" data-city="([a-z]+)"', text)
    assert cards == expected
    # Growth CITIES array (legend + coverage order follow it).
    ids = re.findall(r"\{ id: '([a-z]+)', name:", _script())
    assert ids == expected


def test_growth_tooltip_ranks_by_metric_value():
    script = _script()
    # The homepage chart tooltip sorts cities by the hovered metric's
    # value for the hovered month, highest first, nulls last.
    assert "function gpTipHtml(ym, metric)" in script
    assert "return b.v - a.v || a.idx - b.idx;" in script
    assert "if (a.v == null) return 1;" in script
