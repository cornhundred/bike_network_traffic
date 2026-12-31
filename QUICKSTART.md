# Quick Start Guide

> **Stale (pre-Dec 2026).** This guide predates the removal of the ride-dot
> player and the move of all dataset state to Hugging Face. For current
> commands, use [AGENTS.md](AGENTS.md) — it is the source of truth. The
> `npm start` / `data/boston/2026-03/` examples below still work for a local
> demo, but the "ride animations" and "Show rides" controls no longer exist.

## TL;DR - Start the visualization

```bash
npm start
```

Your browser will open automatically to http://localhost:8765/viewer.html?city=boston&month=2026-03&view=map

## What You Should See

When the page loads, you should see:

1. **Left panel**: Map with colored station dots and animated ride dots moving along streets
2. **Right panel**: Clustergram heatmap showing station-to-station transitions
3. **Controls**: Sliders and toggles at the top

## If You Don't See Ride Animations

The animated ride dots might not be visible. Here's how to fix it:

### 1. Check the server is running
```bash
# Should show a response
curl http://localhost:8765/data/boston/2026-03/manifest.json
```

### 2. Open browser console
- Press `F12` (or `Cmd+Option+I` on Mac)
- Look for errors in the Console tab
- Check the Network tab for failed requests to `.parquet` files

### 3. Verify controls
- Make sure "Show rides" checkbox is checked (usually on by default)
- Try increasing the "Rides" slider to more dots
- Try toggling "Show routes" on/off

### 4. Restart everything
```bash
# Stop the server (Ctrl+C if running)
# Then restart:
npm start
```

### 5. Check debug info
Open browser console and run:
```javascript
console.log(window.__bikeMapDbg)
```
This shows internal state including spawn attempts and layer information.

## Available Commands

```bash
# Start server and open demo
npm start

# Start server only (no browser)
npm run serve

# Rebuild JavaScript bundle (after editing js/bike_flow_map_widget.mjs)
npm run build

# Test your setup
python3 test_setup.py
```

## File Structure

```
bike_network_traffic/
├── data/boston/2026-03/
│   └── (open viewer.html?city=boston&month=2026-03&view=map in the browser)
│   ├── manifest.json         ← Sidecar metadata
│   ├── routes.parquet        ← Street routes (5.7 MB)
│   ├── rides.parquet         ← Real ride data (2.1 MB)
│   ├── edges.parquet         ← Street edges (2.0 MB)
│   └── hotspots.parquet      ← Busy intersections (661 KB)
├── js/
│   ├── bike_flow_map_widget.mjs  ← Widget source code
│   └── package.json
├── start_dev_server.py       ← Server startup script
├── test_setup.py            ← Setup verification
└── package.json             ← npm scripts
```

## Understanding the Rides

There are **two types of ride animations**:

1. **Simulated rides** (default, ~10,000 dots):
   - Markov chain random walk over the transition graph
   - Animated continuously when "Show rides" is enabled
   - Color-coded by station cluster
   - Controlled by the "Rides" slider

2. **Real rides** (optional, observed trips):
   - Actual historical trips from the dataset
   - Require clicking the play button (▶) in the timeline bar
   - Only appear when "Show real rides" is enabled
   - Follow exact street routes from the data

## Troubleshooting

### "I see the map but no moving dots"

- **Check**: Is "Show rides" enabled?
- **Check**: Are there enough rides? (Try slider → max)
- **Check**: Browser console for JavaScript errors
- **Try**: Refresh the page (Cmd+R or F5)

### "The page won't load"

- **Check**: Is the server running? (`npm start`)
- **Check**: Are you using http:// not file://?
- **Check**: Is port 8765 available? (`lsof -ti:8765`)

### "I want to see a different city"

Export data for that city first:
```bash
.venv/bin/python scripts/export_month_parquet.py <city> <year> <month> \
    --out data/<city>/<year>-<month> \
    --parquet-url http://localhost:8765/data/<city>/<year>-<month>
```

Then navigate to: `http://localhost:8765/viewer.html?city=<city>&month=<year>-<month>&view=map`

### "I made changes to the JavaScript but they're not showing"

```bash
# Rebuild the bundle
npm run build

# Regenerate the widget HTML
.venv/bin/python scripts/export_month_parquet.py boston 2026 3 \
    --out data/boston/2026-03 \
    --parquet-url http://localhost:8765/data/boston/2026-03

# Refresh your browser
```

## If You Still Don't See Rides (diagnostics)

The widget exposes a live state tap at `window.__bikeMapDbg`. Open the
browser console on the demo page and run:

```javascript
window.__bikeMapDbg
```

What each field tells you:

- **`sidecar`** — parquet streaming progress:
  `{loadedRoutes, totalRoutes, rides, edges, done}`.
  - `loadedRoutes` stuck below `totalRoutes` → routes stream stalled.
  - `rides: 0` after routes finish → `rides.parquet` failed to load
    (check `sidecarError`).
  - `done: true` with rides > 0 → data is fine; the problem is rendering.
- **`sidecarError`** — first sidecar load failure (e.g. `manifest.json HTTP
  404` means the server isn't serving `data/boston/2026-03/`). `null` = no
  failure recorded.
- **`lastTick`** — the animation loop's last frame:
  `{simOn, realOn, extra, total, cached}`.
  - `simOn: false` → the simulated swarm is gated off (check the "Rides"
    toggle, or a selection filter is suppressing it).
  - `extra: []` → no ride layers were produced this frame.
  - Absent entirely → the animation loop never started (hard-refresh to
    pick up the fixed bundle; the loop now starts from `buildLayers`).
- **`spawn`** — real-ride spawn counters:
  `{attempts, nullFilter, nullPos, nullPath, spawned}`.
  - `nullPath` dominant → real trips' OD pairs have no street polyline in
    `routes.parquet` (route coverage issue, not a code bug).
  - `nullPos` dominant → trip station names don't match the widget's
    station table.
  - `spawned: 0` with attempts > 0 → see above.
- **`lastRealLayer` / `lastSimLayer`** — last produced layer snapshots
  (pool sizes, first dot position).

Quick checklist when rides are missing:

1. Hard-refresh (Cmd+Shift+R) — the page embeds the widget JS, so a stale
   cache means stale code.
2. `__bikeMapDbg.sidecar.done === true` and `rides > 0`?
3. `__bikeMapDbg.lastTick.simOn === true`?
4. Still nothing? Copy the whole `__bikeMapDbg` object — it pinpoints the
   stage that's failing.

## Performance Tips

- **Fewer rides** = better performance (use slider to reduce)
- **Disable routes** if you don't need street-level paths
- **Close other tabs** to free up browser memory
- **Use Chrome/Edge** for best WebGL performance

## Getting Help

1. Check browser console for errors (F12)
2. Run `python3 test_setup.py` to verify your setup
3. Check the main README.md for more details
4. Look at AGENTS.md for architecture information

---

**Server URL**: http://localhost:8765  
**Boston Demo**: http://localhost:8765/viewer.html?city=boston&month=2026-03&view=map  
**Status Check**: http://localhost:8765/data/boston/2026-03/manifest.json