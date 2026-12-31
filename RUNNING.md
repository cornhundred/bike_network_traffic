# Running the Bike Network Traffic Visualization

> **Stale (pre-Dec 2026).** Superseded by [AGENTS.md](AGENTS.md) — the live
> gallery streams parquet sidecars from the Hugging Face dataset, and the
> ride-dot player described here was removed. Kept for local-dev history only.

## Quick Start

The easiest way to run the visualization locally:

```bash
npm start
```

This will:
1. Start an HTTP server on port 8765
2. Automatically open the Boston demo in your default browser
3. Keep running until you press Ctrl+C

## Manual Start

If you prefer to start the server manually:

```bash
# Option 1: Use the Python script
python3 start_dev_server.py

# Option 2: Use npm (from repo root)
npm run serve

# Option 3: Use npm from js directory
npm --prefix js run serve

# Option 4: Direct Python http.server
python3 -m http.server 8765
```

Then open: http://localhost:8765/viewer.html?city=boston&month=2026-03&view=map

## What You Should See

When the demo loads, you should see:

1. **Map with stations** - Colored dots representing bike stations
2. **Animated ride dots** - ~10,000 small dots moving along the streets (this is the "ride simulation")
3. **Clustergram** - A heatmap showing station-to-station transitions
4. **Controls** - Sliders and toggles for customization

### Troubleshooting: "I don't see the ride animations"

If you're not seeing the animated ride dots:

1. **Check the server is running**: Visit http://localhost:8765/data/boston/2026-03/manifest.json - you should see JSON data
2. **Check browser console**: Press F12 and look for errors (especially CORS or fetch errors)
3. **Verify data files exist**: Run `ls data/boston/2026-03/*.parquet` - you should see 5 parquet files
4. **Toggle rides on**: Look for the "Show rides" checkbox in the control panel and make sure it's checked
5. **Adjust ride count**: Use the "Rides" slider to increase/decrease the number of animated dots
6. **Check network tab**: In browser DevTools (F12 → Network), look for requests to `routes.parquet`, `rides.parquet`, etc.

## Available Demos

- **Boston**: http://localhost:8765/viewer.html?city=boston&month=2026-03&view=map
- **Other cities**: Export them first using the export script (see below)

## Exporting Data for Other Cities

To create a demo for a different city/month:

```bash
.venv/bin/python scripts/export_month_parquet.py <city> <year> <month> \
    --out data/<city>/<year>-<month> \
    --parquet-url http://localhost:8765/data/<city>/<year>-<month>
```

Example:
```bash
.venv/bin/python scripts/export_month_parquet.py nyc 2026 3 \
    --out data/nyc/2026-03 \
    --parquet-url http://localhost:8765/data/nyc/2026-03
```

## Building the JavaScript Bundle

If you make changes to the JavaScript source (`js/bike_flow_map_widget.mjs`):

```bash
npm run build
```

This rebuilds the bundle that gets embedded in the widget HTML files.

## Development Workflow

1. **Start the server**: `npm start`
2. **Make changes to JS**: Edit `js/bike_flow_map_widget.mjs`
3. **Rebuild bundle**: `npm run build`
4. **Regenerate widget HTML**: Run the export script again
5. **Refresh browser**: See your changes

## Ports

- **8765**: Default dev server port (configured in `js/package.json`)

If port 8765 is busy, you can change it in `start_dev_server.py` or use:
```bash
python3 -m http.server <PORT>
```

## Notes

- The server must be running from the repository root (not the `js/` directory)
- The widget uses HTTP range requests to stream parquet files efficiently
- Demo pages must be served over HTTP (not `file://`) due to CORS restrictions
- The ride animations are driven by a Markov chain simulation based on real trip data