# bike_network_traffic

Jupyter anywidget: a deck.gl bike-share flow map linked to Celldega
clustergrams, with optional street-level route estimates (OSM bike network +
Dijkstra over observed station-to-station flows). The published gallery
streams precomputed parquet sidecars (routes, edges, hotspots) from a
Hugging Face dataset instead of embedding megabytes of JSON in each page.

- Live gallery: https://cornhundred.github.io/bike_network_traffic
- Demo: https://github.com/user-attachments/assets/cd4c0c9f-b468-4686-a41f-8dbfce60139e

## Install

```bash
uv sync --extra routes   # the routes extra pulls in osmnx + networkx
```

## Visualize results

**Live in Jupyter** — build the widget for a city and display it in a notebook:

```python
from bike_network_traffic import get_bike_data, estimate_routes, make_flow_widget

ds = get_bike_data("boston", year=2026, month=3, return_trips=True)
rd = estimate_routes(ds.trips, ds.stations, city="boston", progress=True)
flow = make_flow_widget(ds.stations, ds.transition_prob, trips=ds.trips, routes=rd)
flow
```

With `routes=rd` the map renders the estimated *bike traffic* along real
streets: volume-scaled colored street polylines and intersection hotspots,
plus click-driven origin→destination route highlights along the computed
street paths instead of straight lines. The **Routes** button toggles the
overlays; the **Map** slider controls basemap visibility. Tabular summaries:
`rd.top_streets(20)` and `rd.top_intersections(20)`.

**Where the data lives:** raw trip archives are fetched from the public S3
buckets on demand (never stored here); processed sidecars, manifests, and
registries live on Hugging Face
([`cornhundred/bike_network_traffic_data`](https://huggingface.co/datasets/cornhundred/bike_network_traffic_data)),
and this repo holds only the app code and the generated demo pages served by
GitHub Pages. See [AGENTS.md](AGENTS.md) for the full state layout.

By default `estimate_routes` routes *every* observed station-pair and the
widget embeds all of them (with simplified polylines), so route highlights
never draw a hop "as the crow flies" — even rebalance/teleport hops follow
the network. This makes the generated widget HTML large (tens of MB per
city); pass `volume_coverage=0.9` to `estimate_routes` or `max_routes=N` to
`RouteData.to_widget_payload()` if you need smaller pages (uncovered OD
pairs then fall back to resampled hops, never straight lines).

**Sparsifying the transition matrix** — `transition_prob` has rows =
destinations and columns = origins; most of each origin's destination
distribution is a noisy long tail. `filter_top_destinations` keeps only the
top-K destinations per origin station (optionally cutting a minimum
probability), which is the main dimensionality knob for clustering and the
flow map:

```python
from bike_network_traffic import filter_top_destinations

tp = filter_top_destinations(ds.transition_prob, k=10, min_weight=1e-4)
_, cgm, cluster_map = make_station_clustergram(tp, n_clusters=100)
flow = make_flow_widget(ds.stations, tp, cluster_map, trips=ds.trips)
```

Surviving entries keep their true probabilities (no renormalization), so a
column's remaining mass is the share of that origin's trips retained. Apply
the filtered matrix to *both* the clustergram and the widget so everything
stays consistent.

**Coding agents:** see [AGENTS.md](AGENTS.md) for architecture, commands,
invariants, and gotchas.

**Static HTML** — run `build_widget_htmls.ipynb` to regenerate the
`*_widget.html` files (widget state + JS embedded, no kernel needed). Raster
map tiles need a normal HTTP origin, so serve the folder instead of
double-clicking the file:

```bash
python -m http.server 8000
# open http://localhost:8000/Boston_widget.html
```

## Street-network routes & OSM data access

`estimate_routes` builds the street graph via OSMnx. By default it downloads
from the public Overpass API (first run per city, then cached under
`~/.cache/bike_network_traffic/<city>/graph_bike.pkl`). If Overpass is
overloaded — or you prefer your own data — point it at a local OSM extract
(e.g. from Geofabrik):

```python
rd = estimate_routes(
    ds.trips, ds.stations, city="boston",
    osm_file="~/Downloads/massachusetts-latest.osm.pbf",
    # .pbf inputs need the osmium CLI on PATH: brew install osmium-tool
)
```

## Using a basemap you have access to

The basemap defaults to the public OSM Standard tile service
(`tile.openstreetmap.org`), whose Tile Usage Policy reserves it for light,
personal use. For anything heavier — or if you have a paid/self-hosted tile
source — set the `basemap_*` traits (or pass them to `make_flow_widget`):

```python
flow = make_flow_widget(
    ds.stations, ds.transition_prob,
    routes=rd,
    basemap_url="https://tiles.stadiamaps.com/tiles/alidade_smooth/{z}/{x}/{y}.png?api_key=YOUR_KEY",
    basemap_attribution="© Stadia Maps, © OpenStreetMap contributors",
    basemap_attribution_url="https://stamen.com/legal/#attributions",
    basemap_tile_size=256,  # use 512 for providers that serve 512px tiles
)
```

Any XYZ template works: Mapbox raster, MapTiler, Stadia, Thunderforest,
Carto, or a local tileserver
(`http://localhost:8080/styles/osm-bright/{z}/{x}/{y}.png`). Always ship the
provider's required attribution.


