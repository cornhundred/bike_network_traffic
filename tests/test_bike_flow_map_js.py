"""Regression tests pinning the widget JS behaviors behind the
homepage changes: cross-city FlyTo flight-path, playhead preservation
across rides_payload swaps, and the external playback handle.

Source-level assertions, matching tests/test_viewer_html.py — the
headless harness (js/test_headless_widget.mjs) covers runtime behavior
against a real sidecar; these pin that the features survive edits.
"""

from __future__ import annotations

import re
from pathlib import Path

WIDGET = Path(__file__).resolve().parents[1] / "js" / "bike_flow_map_widget.mjs"
DIST = Path(__file__).resolve().parents[1] / "js" / "dist" / "bike-flow-map.js"


def _src() -> str:
    return WIDGET.read_text(encoding="utf-8")


def test_cross_city_flight_uses_flyto_interpolator():
    src = _src()
    assert "FlyToInterpolator" in src
    assert "interpolator.interpolateProps(" in src
    # Wide flights take the interpolator; same-city flights keep the
    # gentle smoothstep glide.
    assert "const interpolator = wide ? new FlyToInterpolator() : null;" in src
    assert "const u = smooth(t);" in src


def test_flight_landing_restarts_ride_loop():
    src = _src()
    landing = src[src.index("initialViewState: { ...target }") :]
    assert "ensureRidesAnimating();" in landing[:600]


def test_rides_payload_swap_preserves_playhead_and_playing():
    src = _src()
    sub = src[src.index("store.rides_payload.subscribe(") :]
    assert "let lastValidRidesPayload = null;" in src
    assert "const hadPrevious = lastValidRidesPayload !== null;" in sub
    # Resume at the previous simT (clamped), not initialPlayheadT.
    assert "Math.min(prevSimT, maxT)" in sub
    assert "realPlayer.playing = wasPlaying;" in sub
    # initialPlayheadT is now first-payload-only.
    first_only = sub[sub.index("} else {") :]
    assert "startT = initialPlayheadT(p);" in first_only


def test_external_playback_handle_and_hidden_in_map_button():
    src = _src()
    # Embedded: the whole in-map player bar stays hidden (guard in the
    # rides_payload subscription); standalone keeps it.
    assert "playerBarVisible = Boolean(valid) && !quadMode && !externalPlayback;" in src
    assert "setPlaying: setPlayerPlaying," in src
    assert "togglePlayback: togglePlayer," in src
    assert "getPlaybackState:" in src
    # The in-map button and the handle share one code path.
    assert "playerPlayBtn.addEventListener('click', togglePlayer);" in src


def test_playback_clock_is_minute_granular():
    src = _src()
    # Clock updates on 5-minute ticks (see test_playback_clock_ticks_every_5_minutes).
    assert "let lastUiTick = -1;" in src
    assert "const tick = Math.floor(realPlayer.simT / 300);" in src
    assert "fmtPlayerTime((Number(p.t0) || 0) + tick * 300)" in src
    # getPlaybackState carries t0 for the parent's clock.
    assert "t0: valid ? Number(p.t0) || 0 : 0," in src


def test_playback_clock_is_12_hour_ampm():
    src = _src()
    # 12-hour conversion: midnight/noon wrap to 12, AM before noon.
    assert "const h12 = h24 % 12 || 12;" in src
    assert "${h24 < 12 ? 'AM' : 'PM'}" in src
    assert "p2(d.getUTCHours())" not in src


def test_playback_clock_ticks_every_5_minutes():
    src = _src()
    # Clock updates on 5-minute boundaries, not every minute.
    assert "let lastUiTick = -1;" in src
    assert "const tick = Math.floor(realPlayer.simT / 300);" in src
    assert "fmtPlayerTime((Number(p.t0) || 0) + tick * 300)" in src
    assert "lastUiMinute" not in src


def test_road_segments_pickable_with_street_tooltip_and_click():
    src = _src()
    # Roads are pickable (hover tooltip + click), with a wide pick radius.
    assert "pickable: true," in src
    assert "pickableRadius: 10" in src
    # Tooltip: street name + estimated rides/month.
    assert "layer.id === 'bike-route-streets'" in src
    assert "rides/month" in src
    # Click selects the street (kind 'street'), toggling off on re-click.
    assert "road click -> street selection" in src
    assert "road click -> clear street selection" in src


def test_station_tooltip_merged_with_cluster_name():
    src = _src()
    # One combined tooltip: station name + cluster *name* (no number).
    assert "Cluster ${cid}" not in src
    assert "stationClusterMapForNbhd(nbhdPayload).get(object.name)" in src
    # The floating nbhd-name tooltip is no longer shown from station hover.
    station_hover = src[src.index("id: 'bike-stations'"):]
    assert "showNbhdTip(cid, info.x, info.y)" not in station_hover.split("onClick")[0]


def test_road_click_filters_rides_by_street():
    src = _src()
    # Street selections filter the ride player to ODs using that street.
    assert "function odKeysUsingStreet(routeGeom, edges, streetName)" in src
    assert "f.streetODs.has(`${from}${OD_KEY_SEP}${to}`)" in src
    assert "return streetODs.size ? { street, streetODs } : null;" in src
    assert "function realRideFilterForSelection(store, routeGeom, edges)" in src
    # Rides ride on top of stations (nbhd < roads < stations < riders),
    # non-pickable so picking falls through.
    assert "return [...nonRides, ...extraLayers];" in src
    assert "const layers = [...cachedNonRidesLayers, ...extraLayers];" in src


def test_focus_neighbors_use_separate_transparent_direction_circles():
    src = _src()
    # No red↔blue blend on focus neighbors anymore.
    assert "flowBlend" not in src
    assert "flowBlendRgb" not in src
    # Separate transparent red (out) / blue (in) circles, sized by the
    # direction's share of rides.
    assert "const directionCircleLayers = [];" in src
    assert "dirLayer('bike-flow-out', out, FLOW_OUT_RGB)" in src
    assert "dirLayer('bike-flow-in', inn, FLOW_IN_RGB)" in src
    assert "getRadius: (d) => (30 + 110 * Math.sqrt(d.w)) * stationSizeMult" in src
    assert "getFillColor: () => [...rgb, 115]" in src
    # Hub/neighbors keep their cluster color under the circles.
    assert "if (n === focus || out.has(n) || inn.has(n)) {" in src
    assert "return clusterFillColor(nbhdId(d), palRgb);" in src


def test_no_black_outlines_on_focus_neighbors():
    src = _src()
    # Focus-station o/d neighbors get no dark-gray outline.
    assert "focus || !isStationEmphasized(d)" in src
    assert "getLineWidth: (d) => (focus || !isStationEmphasized(d) ? 0 : 1.5)" in src


def test_selection_clear_empties_link_inputs():
    # Regression: clearing only the derived focus/highlights let the
    # next computeStateFromInputs pass re-derive the old selection
    # from stale click_info/selected_rows — the map looked stuck.
    src = _src()
    assert "const clearLinkInputs = () => {" in src
    assert "store.click_info.set({});" in src
    assert "store.selected_rows.set([]);" in src
    assert "store.selected_cols.set([]);" in src
    assert "store.matrix_axis_slice.set({});" in src
    assert "emit('selected_rows', []);" in src
    assert "const clearMapSelection = () => {" in src
    # Every toggle-off path in computeStateFromInputs uses it.
    assert src.count("clearLinkInputs();") >= 7  # 6 toggle/clear branches + map handlers
    assert "map empty click -> clear selection" in src
    assert "clearMapSelection();" in src


def test_restart_on_next_payload_starts_month_playing():
    src = _src()
    assert "let restartOnNextPayload = false;" in src
    assert "requestRestartPlayback: () => {" in src
    # Armed restart wins over playhead preservation on payload swap.
    assert "if (restartOnNextPayload) {" in src
    assert "startT = initialPlayheadT(p);" in src
    assert "realPlayer.playing = true;" in src


def test_nbhd_slider_dropped_finest_260_cut_always_drawn():
    src = _src()
    # No resolution slider / index observable any more.
    assert "nbhd_resolution_index" not in src
    assert "nbhdSizeInp" not in src
    assert "nbhdSizeRow" not in src
    # The finest (largest n_clusters) entry always wins.
    assert "let finest = res[0];" in src
    assert "Number(entry && entry.n_clusters) > Number(finest && finest.n_clusters)" in src
    dist = Path(__file__).resolve().parents[1] / "js" / "dist" / "bike-flow-map.js"
    assert "nbhd_resolution_index" not in dist.read_text(encoding="utf-8")


def test_station_dots_colored_by_260_cut_and_nbhd_opacity_max_2():
    src = _src()
    # Station fills use the 260-cut member join, falling back to the
    # primary cluster_id only for stations with no polygon.
    assert "const nbhdClusterMap = stationClusterMapForNbhd(activeNbhdPayload(store));" in src
    assert "const nbhdId = (d) => nbhdClusterMap.get(d.name) ?? d.cluster_id;" in src
    assert "clusterFillColor(nbhdId(d), palRgb)" in src
    # NBHD opacity slider: true 0..1 fraction (default 0.65), idle
    # fill alpha = 255 * opacity, hover/dim by fixed factors.
    assert "nbhd_opacity_mult: Observable(0.65)" in src
    assert "Math.min(1, Number(store.nbhd_opacity_mult.get()) || 0)" in src
    assert "Math.min(255, Math.round(255 * nbhdFade * factor))" in src
    assert "const NBHD_HOVER_FACTOR = 215 / 150;" in src
    assert "const NBHD_DIM_FACTOR = 55 / 150;" in src
    assert "max: 2" not in src


def test_map_row_in_left_column_and_lanes_synced_to_kinds():
    src = _src()
    # Map row sits in the left column, directly under NBHD (the old
    # right column is gone); no colNbhd remains.
    assert "colNbhd" not in src
    assert "colToggles.appendChild(mapRow.row);" in src
    # Lanes is all-caps via the shared row label style.
    assert "text-transform:uppercase;letter-spacing:0.02em;" in src
    # Master <-> subtype sync: Lanes off deactivates all kinds and
    # remembers them; kind on activates Lanes.
    assert "lastLanesKinds" in src
    assert "onToggle: (next) => {" in src
    assert "if (next && !store.lanes_on.get()) store.lanes_on.set(true);" in src


def test_station_gaps_layer_under_gaps_toggle():
    src = _src()
    assert "function makeStationGapLayer(gaps)" in src
    assert "id: 'bike-station-gaps'" in src
    assert "filled: false" in src  # orange outline rings, not filled dots
    assert "store.station_gaps" in src
    assert "if (s.stationGaps) store.station_gaps.set(s.stationGaps);" in src
    loader = (Path(__file__).resolve().parents[1] / "js" / "parquet_loader.mjs").read_text(
        encoding="utf-8"
    )
    assert "loadStationGaps" in loader
    assert 'files["station_gaps.parquet"]' in loader


def test_seek_to_hour_handle_and_hidden_in_map_scrubber():
    src = _src()
    # Shared seek used by the in-map scrubber and the top-bar handle.
    assert "const seekPlayback = (simT) => {" in src
    assert "seekToHour: (hour) => seekPlayback((Number(hour) | 0) * 3600)," in src
    # Embedded (externalPlayButton): the whole in-map player bar
    # hides, scrubber included (playerBarVisible guard).
    assert "playerBarVisible = Boolean(valid) && !quadMode && !externalPlayback;" in src


def test_player_bar_hidden_when_embedded_and_set_speed_handle():
    src = _src()
    # Embedded hosts own the whole playback strip: the in-map bar
    # never shows (playerBarVisible guard), standalone keeps it.
    assert "const externalPlayback = Boolean(options.externalPlayButton);" in src
    assert "playerBarVisible = Boolean(valid) && !quadMode && !externalPlayback;" in src
    # Speed is settable from the top bar via the shared helper.
    assert "const setPlaybackSpeed = (mult) => {" in src
    assert "setSpeed: setPlaybackSpeed," in src


def test_committed_standalone_bundle_contains_new_code():
    # AGENTS.md invariant: the bundle must be committed with its source.
    dist = DIST.read_text(encoding="utf-8")
    assert "FlyToInterpolator" in dist
    assert "getPlaybackState" in dist
