import {
  BitmapLayer,
  Deck,
  LineLayer,
  PathLayer,
  PolygonLayer,
  ScatterplotLayer,
  TileLayer,
} from 'deck.gl';
import { loadParquetSidecar } from './parquet_loader.mjs';

const Observable = (initialValue) => {
  let value = initialValue;
  const subscribers = new Set();
  return {
    get: () => value,
    set: (newValue) => {
      if (value === newValue) return;
      value = newValue;
      subscribers.forEach((fn) => fn(value));
    },
    subscribe: (fn, options = { immediate: true }) => {
      subscribers.add(fn);
      if (options.immediate) fn(value);
      return () => subscribers.delete(fn);
    },
  };
};

const createStore = () => ({
  stations: Observable([]),
  edge_index: Observable({}),
  click_info: Observable({}),
  selected_rows: Observable([]),
  selected_cols: Observable([]),
  width: Observable(560),
  height: Observable(800),
  debug: Observable(false),
  focus: Observable(''),
  highlights: Observable([]),
  edges: Observable([]),
  // What *kind* of selection produced the current focus/highlights/edges.
  // Drives the route-highlight overlay + station emphasis styling:
  //   null            — no selection
  //   'station'       — a single station was clicked (map or row/col label)
  //   'mat_cell'      — a single matrix cell click (one origin → one dest)
  //   'col_dendro'    — selected origins
  //   'row_dendro'    — selected destinations
  //   'cat_value'     — manual category selection (treated like col_dendro)
  //   'nbhd_cluster'  — NBHD polygon click: dendrogram-style selection
  selection_kind: Observable(null),
  deck_check: Observable({ inputs: true, computed: true, layers: true }),
  deck_ready: Observable(false),
  palette_rgb: Observable([]),
  matrix_axis_slice: Observable({}),
  spatial_mix: Observable(0),
  hovered_cluster: Observable(null),
  // Pre-computed alpha-shape neighborhoods keyed by cluster_id, sliced by alpha_index.
  // See nbhd.compute_cluster_alpha_shapes for the wire format.
  cluster_polygons: Observable({ levels_miles: [], polygons: [] }),
  alpha_index: Observable(4),
  show_neighborhoods: Observable(true),
  show_stations: Observable(true),
  // Persistent "pinned" cluster — survives slider changes, cluster-resolution
  // tweaks, mouse leaves. Toggled by clicking an NBHD polygon.
  pinned_cluster: Observable(null),
  // Front-end-only display multipliers driven by topbar sliders. Cosmetic, not
  // synced to Python traitlets — they tweak the visual treatment without
  // changing the semantic state of the map.
  station_size_mult: Observable(1.0),
  // Keep the geographic context present but subdued by default, so the
  // stations, routes, and neighborhoods remain the visual focus.
  basemap_opacity_mult: Observable(0.1),
  nbhd_opacity_mult: Observable(0.4),
  // Street-network route overlays (from routes.RouteData.to_widget_payload
  // or the parquet sidecar stream):
  //   route_paths    — unique [[lng, lat], ...] polylines, one per OD route
  //   route_by_od    — {"origin||dest": pathIndex} lookup (selection highlight)
  //   route_edges    — [{path, volume}] aggregated street-traffic segments
  //   route_hotspots — [{lng, lat, volume}] busy intersections
  // Empty payload = no routes shipped; the street overlays stay hidden.
  routes_payload: Observable({}),
  show_routes: Observable(true),
  // Parquet sidecar streaming (parquet_loader.mjs): when non-empty, the
  // widget fetches manifest.json + routes/edges/hotspots parquet over HTTP
  // instead of relying on the embedded JSON payloads above. Decoded row
  // groups land in the routes_payload observable, so the rest of the widget
  // is unchanged. Set via the Python `parquet_url` traitlet (or
  // make_flow_widget(parquet_url=...)). Empty = embedded mode.
  parquet_url: Observable(''),
  // Basemap raster tiles: XYZ URL template + tile size + attribution, synced
  // from the Python `basemap_*` traitlets so the map can use a street map the
  // user has access to (Mapbox, MapTiler, Stadia, self-hosted tileserver,
  // ...). Defaults = the public OSM Standard tiles.
  basemap_url: Observable('https://tile.openstreetmap.org/{z}/{x}/{y}.png'),
  basemap_tile_size: Observable(256),
  basemap_attribution: Observable('© OpenStreetMap contributors'),
  basemap_attribution_url: Observable('https://www.openstreetmap.org/copyright'),
});

const log = (store, ...args) => {
  if (store.debug.get()) console.log('[bike-map]', ...args);
};

// Map station click: how many neighbors per direction (row + col slices)
// to ask the Clustergram for. The lines stay focused on the dominant
// flows — top-30 keeps the geometry readable instead of devolving into
// spaghetti when a Manhattan hub has hundreds of non-trivial neighbors.
const MAP_STATION_SLICE_TOP_K = 30;
/** Station names belonging to `clusterId` (for NBHD polygon → dendro-style selection). */
function highlightsForNbhdCluster(clusterId, store) {
  const stations = store.stations.get() || [];
  const h = [];
  for (const s of stations) {
    if (Number(s.cluster_id) === Number(clusterId)) {
      const n = String(s.name || '').trim();
      if (n) h.push(n);
    }
  }
  return h;
}

/**
 * Ask the Clustergram for a normal row-axis + col-axis slice (same station on both axes).
 */
function pushRowColMatrixSliceRequest(model, rowIndex, colIndex) {
  if (!model?.set) return;
  const req_id =
    typeof crypto !== 'undefined' && crypto.randomUUID
      ? crypto.randomUUID()
      : `r${Date.now()}-${Math.random().toString(16).slice(2)}`;
  model.set('matrix_slice_request_out', {});
  model.set('matrix_slice_request_out', {
    req_id,
    op: 'row_col',
    row_index: Number(rowIndex),
    col_index: Number(colIndex),
    max_entries: MAP_STATION_SLICE_TOP_K,
  });
  model.save_changes();
}

function findAxisIndex(names, raw) {
  const want = String(raw || '').trim();
  if (!want || !Array.isArray(names)) return -1;
  let i = names.findIndex((x) => String(x).trim() === want);
  if (i >= 0) return i;
  if (want.includes('|')) {
    const rhs = want.split('|', 2)[1].trim();
    i = names.findIndex((x) => String(x).trim() === rhs);
    if (i >= 0) return i;
  }
  return -1;
}

/** Edge lines radiating from one station, from the precomputed index. */
function bucketEdgesFor(idx, name) {
  const bucket = idx[name] || { out: [], in: [] };
  return [
    ...(bucket.out || []).map((e) => ({
      source_name: name,
      target_name: e.name,
      direction: 'out',
      opacity: e.opacity,
      weight: e.w,
      geom_share: e.geom_share,
      trips: e.trips,
      source: e.source,
      target: e.target,
    })),
    ...(bucket.in || []).map((e) => ({
      source_name: e.name,
      target_name: name,
      direction: 'in',
      opacity: e.opacity,
      weight: e.w,
      geom_share: e.geom_share,
      trips: e.trips,
      source: e.source,
      target: e.target,
    })),
  ];
}

const sameList = (a, b) => {
  if (!Array.isArray(a) || !Array.isArray(b)) return false;
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i += 1) if (a[i] !== b[i]) return false;
  return true;
};

const setDerivedState = (store, { focus, highlights, edges, kind }) => {
  const curFocus = store.focus.get() || '';
  const curHighlights = store.highlights.get() || [];
  const curEdges = store.edges.get() || [];
  const curKind = store.selection_kind.get() || null;

  const nextFocus = focus || '';
  const nextHighlights = highlights || [];
  const nextEdges = edges || [];
  // Allow explicit kind=null to mean "clear", and undefined to mean
  // "infer". Inference: focus → 'station', else null. mat_cell and
  // dendro modes always pass kind explicitly.
  const inferredKind = nextFocus ? 'station' : null;
  const nextKind = kind === undefined ? inferredKind : kind;

  let changed = false;
  if (curFocus !== nextFocus) {
    store.focus.set(nextFocus);
    changed = true;
  }
  if (!sameList(curHighlights, nextHighlights)) {
    store.highlights.set(nextHighlights);
    changed = true;
  }
  const curStr = JSON.stringify(curEdges);
  const nextStr = JSON.stringify(nextEdges);
  if (curStr !== nextStr) {
    store.edges.set(nextEdges);
    changed = true;
  }
  if (curKind !== nextKind) {
    store.selection_kind.set(nextKind);
    changed = true;
  }
  return changed;
};

function basemapLayer(opacity = 255, url = '', tileSize = 256) {
  return new TileLayer({
    id: 'bike-basemap',
    data: url || 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
    minZoom: 0,
    maxZoom: 19,
    tileSize: tileSize || 256,
    opacity: opacity / 255,
    renderSubLayers: (props) => {
      if (!props.data || !props.tile) return null;
      let west;
      let south;
      let east;
      let north;
      const bb = props.tile.boundingBox;
      if (bb && bb.length === 2) {
        [[west, south], [east, north]] = bb;
      } else if (props.tile.bbox && 'west' in props.tile.bbox) {
        ({ west, south, east, north } = props.tile.bbox);
      } else {
        return null;
      }
      return new BitmapLayer(props, {
        id: `${props.id}-bitmap`,
        data: [0],
        image: props.data,
        bounds: [west, south, east, north],
      });
    },
  });
}

/** Okabe-Ito (colorblind-safe) first, then Celldega `clust.constants._COLOR_PALETTE` - keep in sync with notebook `STATION_PALETTE_HEX`. */
const STATION_PALETTE_HEX = [
  '#E69F00', '#56B4E9', '#009E73', '#F0E442', '#0072B2', '#D55E00', '#CC79A7',
  '#393b79', '#aec7e8', '#ff7f0e', '#ffbb78', '#98df8a', '#bcbd22', '#404040',
  '#ff9896', '#c5b0d5', '#8c5648', '#1f77b4', '#5254a3', '#FFDB58', '#c49c94',
  '#e377c2', '#7f7f7f', '#2ca02c', '#9467bd', '#dbdb8d', '#17becf', '#637939',
  '#6b6ecf', '#9c9ede', '#d62728', '#8ca252', '#8c6d31', '#bd9e39', '#e7cb94',
  '#843c39', '#ad494a', '#d6616b', '#7b4173', '#a55194', '#ce6dbd', '#de9ed6',
];

function hexToRgb(hex) {
  const h = String(hex).replace('#', '');
  if (h.length !== 6) return [145, 150, 170];
  return [parseInt(h.slice(0, 2), 16), parseInt(h.slice(2, 4), 16), parseInt(h.slice(4, 6), 16)];
}

const DEFAULT_PALETTE_RGB = STATION_PALETTE_HEX.map(hexToRgb);

function resolvePaletteRgb(store) {
  const raw = store.palette_rgb.get();
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((row) => {
      if (Array.isArray(row) && row.length >= 3) {
        return [Number(row[0]), Number(row[1]), Number(row[2])];
      }
      return [145, 150, 170];
    });
  }
  return DEFAULT_PALETTE_RGB;
}

/** cluster_id 0 = unclustered / unknown (matches Clustergram label "0"). */
const CLUSTER_UNKNOWN_RGB = [176, 180, 190];

/** Traffic view: stations with no edge to the focused hub. */
const TRAFFIC_UNCONNECTED_RGBA = [168, 172, 180, 118];

function clusterRgbFromId(clusterId, paletteRgb) {
  const id = Number(clusterId);
  if (!Number.isFinite(id) || id <= 0) return CLUSTER_UNKNOWN_RGB;
  const pal = paletteRgb.length ? paletteRgb : DEFAULT_PALETTE_RGB;
  const c = pal[(id - 1) % pal.length];
  return [c[0], c[1], c[2]];
}

function clusterFillWithAlpha(clusterId, alpha, paletteRgb) {
  const [r, g, b] = clusterRgbFromId(clusterId, paletteRgb);
  return [r, g, b, alpha];
}

function clusterFillColor(clusterId, paletteRgb) {
  return clusterFillWithAlpha(clusterId, 228, paletteRgb);
}

/** Same endpoints as LineLayer getColor: out red, in blue. */
const FLOW_OUT_RGB = [255, 70, 70];
const FLOW_IN_RGB = [70, 150, 255];

function flowBlendRgb(outW, inW) {
  const o = Math.max(0, Number(outW) || 0);
  const i = Math.max(0, Number(inW) || 0);
  const sum = o + i;
  if (sum <= 0) return [145, 150, 170];
  const t = o / sum;
  const lerp = (a, b, x) => Math.round(a + (b - a) * x);
  return [
    lerp(FLOW_IN_RGB[0], FLOW_OUT_RGB[0], t),
    lerp(FLOW_IN_RGB[1], FLOW_OUT_RGB[1], t),
    lerp(FLOW_IN_RGB[2], FLOW_OUT_RGB[2], t),
  ];
}

function flowBlendWithAlpha(outW, inW, alpha) {
  const [r, g, b] = flowBlendRgb(outW, inW);
  return [r, g, b, alpha];
}

// ---------------------------------------------------------------------------
// OD route keys.
// ---------------------------------------------------------------------------

// Must match OD_KEY_SEP in bike_network_traffic/routes.py (and the
// "origin||dest" keys built by js/parquet_loader.mjs).
const OD_KEY_SEP = '||';

// ---------------------------------------------------------------------------
// Street-traffic overlays (route_edges / route_hotspots from the Python
// RouteData payload). Every segment is drawn red; busier corridors get
// higher opacity (sqrt-scaled, so drawn intensity tracks trip volume) and a
// slightly heavier stroke — all widths in pixels and kept thin, so zooming
// out reads as a fine network instead of merged blobs.
// ---------------------------------------------------------------------------

const ROUTE_RED_RGB = [211, 47, 47];

/** Aggregated per-street bike volume as red polylines; opacity = volume. */
function makeRouteTrafficLayer(payload, geoAlpha) {
  const edges = payload && payload.route_edges;
  if (!Array.isArray(edges) || !edges.length) return null;
  const fade = Math.max(0, Math.min(1, geoAlpha));
  if (fade <= 0) return null;
  let vmax = 0;
  for (const e of edges) vmax = Math.max(vmax, Number(e.volume) || 0);
  if (vmax <= 0) return null;
  const invVmax = 1 / vmax;
  return new PathLayer({
    id: 'bike-route-streets',
    data: edges,
    pickable: false,
    widthUnits: 'pixels',
    widthMinPixels: 1,
    widthMaxPixels: 3.5,
    getPath: (d) => d.path,
    // Thin strokes: volume reads through opacity, not width, so dense
    // downtown corridors stay distinguishable when the city is zoomed out.
    getWidth: (d) => 1 + 2.5 * Math.sqrt((Number(d.volume) || 0) * invVmax),
    getColor: (d) => {
      const a = Math.round((36 + 195 * Math.sqrt((Number(d.volume) || 0) * invVmax)) * fade);
      return [ROUTE_RED_RGB[0], ROUTE_RED_RGB[1], ROUTE_RED_RGB[2], a];
    },
  });
}

/**
 * Resolve the current selection into station-name Sets for the route
 * highlight. Selection kinds map to axes as follows:
 *   station      -> focus station is an origin
 *   col_dendro / cat_value / nbhd_cluster -> highlights are origins
 *   row_dendro   -> highlights are destinations
 *   mat_cell     -> highlights are [origin, destination]; `exact` makes the
 *                   highlight match only the single OD route between them
 * Returns { origins, destinations, exact }.
 */
function buildRouteHighlight(kind, focus, highlights) {
  if (!kind) return { origins: null, destinations: null, exact: false, streets: null };
  const hl = (highlights || []).filter(Boolean).map((x) => String(x).trim());
  if (kind === 'street') {
    // Street-matrix selection: highlight the street's own polyline(s)
    // (matched against route_edges[].street), not station OD routes.
    return hl.length ? { origins: null, destinations: null, exact: false, streets: new Set(hl) }
      : { origins: null, destinations: null, exact: false, streets: null };
  }
  if (kind === 'mat_cell') {
    if (hl.length < 2) return { origins: null, destinations: null, exact: false, streets: null };
    return { origins: new Set([hl[0]]), destinations: new Set([hl[1]]), exact: true, streets: null };
  }
  if (kind === 'row_dendro') {
    return hl.length
      ? { origins: null, destinations: new Set(hl), exact: false, streets: null }
      : { origins: null, destinations: null, exact: false, streets: null };
  }
  // station / col_dendro / cat_value / nbhd_cluster: origins.
  if (kind === 'station') {
    const f = String(focus || '').trim();
    return f
      ? { origins: new Set([f]), destinations: null, exact: false, streets: null }
      : { origins: null, destinations: null, exact: false, streets: null };
  }
  return hl.length
    ? { origins: new Set(hl), destinations: null, exact: false, streets: null }
    : { origins: null, destinations: null, exact: false, streets: null };
}

/**
 * OD rows from routes_payload.route_by_od matching `routeHighlight`, each
 * paired with its shared polyline:
 *   exact  -> origin AND destination in the sets (single matrix-cell route)
 *   else   -> origin in origins OR destination in destinations
 * One row per matching OD key.
 */
function computeHighlightRows(payload, routeHighlight) {
  const { origins, destinations, exact, streets } = routeHighlight || {};
  if (streets && streets.size) {
    // Street selection: one row per route_edges segment whose OSM name is
    // in the selection. Sidecars exported before the street-name column
    // simply yield nothing.
    const edgeRows = (payload && payload.route_edges) || [];
    if (!Array.isArray(edgeRows)) return [];
    const rows = [];
    for (const e of edgeRows) {
      const s = String((e && e.street) || '').trim();
      if (!s || !streets.has(s)) continue;
      if (Array.isArray(e.path) && e.path.length > 1) rows.push({ od: s, path: e.path });
    }
    return rows;
  }
  if ((!origins || !origins.size) && (!destinations || !destinations.size)) return [];
  const byOd = payload && payload.route_by_od;
  const paths = payload && payload.route_paths;
  if (!byOd || !Array.isArray(paths)) return [];
  const rows = [];
  for (const [key, idx] of Object.entries(byOd)) {
    const sep = key.indexOf(OD_KEY_SEP);
    if (sep < 0) continue;
    const o = key.slice(0, sep);
    const d = key.slice(sep + OD_KEY_SEP.length);
    const oHit = origins ? origins.has(o) : false;
    const dHit = destinations ? destinations.has(d) : false;
    const hit = exact ? (oHit && dHit) : (oHit || dHit);
    if (!hit) continue;
    const path = paths[idx];
    if (Array.isArray(path) && path.length > 1) rows.push({ od: key, path });
  }
  return rows;
}

/**
 * Selection-driven route highlight: bright amber polylines (dark casing
 * underneath) for every OD route matching the selection. `routeHighlight`
 * is the {origins, destinations, exact} record from buildRouteHighlight.
 * Returns null when nothing matches — the common case.
 */
function makeRouteHighlightLayer(payload, geoAlpha, routeHighlight) {
  const alpha = Math.round(235 * Math.max(0, Math.min(1, geoAlpha)));
  if (alpha <= 0) return null;
  const data = computeHighlightRows(payload, routeHighlight);
  if (!data.length) return null;
  return [
    new PathLayer({
      id: 'bike-route-highlight-casing',
      data,
      pickable: false,
      widthUnits: 'pixels',
      widthMinPixels: 2,
      widthMaxPixels: 12,
      getPath: (d) => d.path,
      getWidth: 6,
      getColor: [13, 17, 23, Math.round(alpha * 0.45)],
    }),
    new PathLayer({
      id: 'bike-route-highlight',
      data,
      pickable: false,
      widthUnits: 'pixels',
      widthMinPixels: 1.5,
      widthMaxPixels: 10,
      getPath: (d) => d.path,
      getWidth: 3.5,
      getColor: [255, 200, 60, alpha],
    }),
  ];
}

/** Busiest-intersection hotspots as volume-scaled red dots. */
function makeRouteHotspotLayer(payload, geoAlpha) {
  const spots = payload && payload.route_hotspots;
  if (!Array.isArray(spots) || !spots.length) return null;
  const fade = Math.max(0, Math.min(1, geoAlpha));
  if (fade <= 0) return null;
  let vmax = 0;
  for (const s of spots) vmax = Math.max(vmax, Number(s.volume) || 0);
  if (vmax <= 0) return null;
  const invVmax = 1 / vmax;
  return new ScatterplotLayer({
    id: 'bike-route-hotspots',
    data: spots,
    pickable: false,
    radiusUnits: 'pixels',
    radiusMinPixels: 1.5,
    radiusMaxPixels: 14,
    getPosition: (d) => [Number(d.lng), Number(d.lat)],
    getRadius: (d) => 2 + 9 * Math.sqrt((Number(d.volume) || 0) * invVmax),
    getFillColor: (d) => {
      const a = Math.round((40 + 175 * Math.sqrt((Number(d.volume) || 0) * invVmax)) * fade);
      return [ROUTE_RED_RGB[0], ROUTE_RED_RGB[1], ROUTE_RED_RGB[2], a];
    },
  });
}

function fitViewState(stations) {
  if (!stations.length) return { longitude: -73.98, latitude: 40.75, zoom: 10.5, pitch: 0, bearing: 0 };
  let minLat = Infinity; let maxLat = -Infinity; let minLng = Infinity; let maxLng = -Infinity;
  for (const s of stations) {
    const lat = Number(s.lat); const lng = Number(s.lng);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) continue;
    minLat = Math.min(minLat, lat); maxLat = Math.max(maxLat, lat);
    minLng = Math.min(minLng, lng); maxLng = Math.max(maxLng, lng);
  }
  const latitude = (minLat + maxLat) / 2;
  const longitude = (minLng + maxLng) / 2;
  const span = Math.max(maxLat - minLat, maxLng - minLng, 0.02);
  const zoom = Math.min(14, Math.max(10, 13 - Math.log2(span * 80)));
  return { latitude, longitude, zoom, pitch: 0, bearing: 0 };
}

function render({ model, el }) {
  const store = createStore();

  // Layout: vertical stack with a thin top toolbar above the deck.gl canvas.
  // Keeping controls *outside* the canvas (rather than overlaid on it) means
  // hovering or dragging the sliders can't drive the map's pointer state, and
  // it mirrors the toolbar pattern used by the Celldega widgets.
  const root = document.createElement('div');
  root.style.cssText =
    'background:#e2e4e8;border-radius:4px;overflow:hidden;display:flex;flex-direction:column;';
  el.appendChild(root);

  // Topbar = three horizontal sections, each a vertical stack of controls.
  //   [ Toggles ]  |  [ Station/Spatial sliders ]  |  [ NBHD sliders ]
  //   NBHD on top     Spatial ↔ UMAP on top         Radius on top
  //   Stations below  Size below                    Map below
  //   Routes below                                       Opacity below
  // Grouping by domain (toggles vs station-related sliders vs nbhd-related
  // sliders) keeps related controls visually adjacent and lets each row
  // share a consistent label width within its column.
  const TOPBAR_ROW_HEIGHT = 20;
  // Buttons are smaller than slider rows — a slider needs vertical room
  // for its thumb, a button doesn't. Toggle column has 3 stacked buttons;
  // the right column's 3 slider rows (Radius / Map / Opacity) set the
  // height. The toggle column distributes its buttons via
  // justify-content: space-between so they spread evenly across the same
  // height.
  const TOGGLE_BUTTON_HEIGHT = 18;
  const TOPBAR_HEIGHT = 72;
  const topbar = document.createElement('div');
  topbar.style.cssText =
    'flex:0 0 auto;height:' + TOPBAR_HEIGHT + 'px;box-sizing:border-box;' +
    'display:flex;flex-direction:row;align-items:stretch;gap:12px;padding:4px 10px;' +
    'background:#f5f6f8;border-bottom:1px solid #d0d3d8;' +
    'font:12px system-ui,sans-serif;color:#333;user-select:none;';
  root.appendChild(topbar);

  // makeColumn: a vertical stack section. `flex` is the CSS flex value so we
  // can keep the toggle column compact (`0 0 auto`) and let the slider
  // columns share remaining width.
  const makeColumn = (flex) => {
    const col = document.createElement('div');
    col.style.cssText =
      'display:flex;flex-direction:column;justify-content:space-between;' +
      'gap:2px;flex:' + flex + ';min-width:0;';
    topbar.appendChild(col);
    return col;
  };

  // Vertical divider between sections.
  const divider = () => {
    const d = document.createElement('div');
    d.style.cssText = 'width:1px;align-self:stretch;background:#d0d3d8;flex:0 0 auto;';
    return d;
  };

  const colToggles = makeColumn('0 0 auto');
  topbar.appendChild(divider());
  const colStation = makeColumn('1 1 0');
  topbar.appendChild(divider());
  const colNbhd = makeColumn('1 1 0');

  const mapHolder = document.createElement('div');
  mapHolder.style.cssText =
    'flex:1 1 auto;position:relative;background:#e2e4e8;transition:background-color 200ms;';
  root.appendChild(mapHolder);

  // Required attribution for the OpenStreetMap Standard tile service.
  const attribution = document.createElement('a');
  attribution.href = 'https://www.openstreetmap.org/copyright';
  attribution.target = '_blank';
  attribution.rel = 'noopener';
  attribution.textContent = '\u00a9 OpenStreetMap contributors';
  attribution.style.cssText =
    'position:absolute;right:4px;bottom:4px;z-index:2;padding:1px 4px;' +
    'border-radius:2px;background:rgba(255,255,255,0.82);color:#333;' +
    'font:10px/14px system-ui,sans-serif;text-decoration:none;';
  mapHolder.appendChild(attribution);

  // Attribution text/href follow the `basemap_attribution*` traitlets so a
  // custom tile provider's required credits are displayed (and an empty
  // attribution hides the badge entirely).
  const applyAttribution = () => {
    const txt = String(store.basemap_attribution.get() || '');
    const href = String(store.basemap_attribution_url.get() || '');
    attribution.textContent = txt;
    attribution.style.display = txt ? '' : 'none';
    if (href) {
      attribution.href = href;
    } else {
      attribution.removeAttribute('href');
    }
  };
  store.basemap_attribution.subscribe(applyAttribution, { immediate: true });
  store.basemap_attribution_url.subscribe(applyAttribution, { immediate: false });

  const styleToggleButton = (btn, on) => {
    btn.style.background = on ? '#1f77b4' : '#fff';
    btn.style.color = on ? '#fff' : '#444';
    btn.style.borderColor = on ? '#1f77b4' : '#ccc';
  };

  // Toggle buttons live in the compact left column, stacked vertically and
  // sharing a fixed width so they read as a small switchboard.
  const TOGGLE_WIDTH = 64;
  const makeToggle = (label, observable, modelKey) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = label;
    btn.style.cssText =
      'width:' + TOGGLE_WIDTH + 'px;height:' + TOGGLE_BUTTON_HEIGHT + 'px;' +
      'padding:0 6px;border:1px solid #ccc;border-radius:3px;' +
      'background:#fff;color:#444;font:11px system-ui,sans-serif;' +
      'line-height:1;cursor:pointer;transition:all 0.18s;box-sizing:border-box;';
    styleToggleButton(btn, observable.get());
    btn.addEventListener('click', () => {
      const next = !observable.get();
      observable.set(next);
      styleToggleButton(btn, next);
      if (modelKey) {
        model.set(modelKey, next);
        model.save_changes();
      }
      scheduleRender();
    });
    observable.subscribe((v) => styleToggleButton(btn, v), { immediate: false });
    return btn;
  };

  colToggles.appendChild(makeToggle('NBHD', store.show_neighborhoods, 'show_neighborhoods'));
  colToggles.appendChild(makeToggle('Stations', store.show_stations, 'show_stations'));
  colToggles.appendChild(makeToggle('Routes', store.show_routes, 'show_routes'));

  // Every slider row uses the same label width and the same fixed
  // input-track width so the bars line up perfectly across columns and
  // visually read as a single switchboard. Label width is sized to the
  // longest label ("Spatial ↔ UMAP"); shorter labels left-align inside.
  const SLIDER_LABEL_W = 88;
  const SLIDER_INPUT_W = 96;

  // makeSliderRow: a horizontal label + range row. No value readout —
  // the slider position itself is the affordance for these cosmetic
  // knobs (Size, Radius, Opacity); the user can see the effect change
  // live without a numeric readout.
  const makeSliderRow = (label) => {
    const row = document.createElement('div');
    row.style.cssText =
      'display:flex;align-items:center;gap:6px;height:' + TOPBAR_ROW_HEIGHT + 'px;min-width:0;';
    const labEl = document.createElement('span');
    labEl.style.cssText =
      'color:#444;font-weight:500;white-space:nowrap;flex:0 0 ' + SLIDER_LABEL_W + 'px;';
    labEl.textContent = label;
    const inp = document.createElement('input');
    inp.type = 'range';
    inp.style.cssText =
      'flex:0 0 ' + SLIDER_INPUT_W + 'px;width:' + SLIDER_INPUT_W + 'px;cursor:pointer;margin:0;';
    row.appendChild(labEl);
    row.appendChild(inp);
    return { row, input: inp, valEl: null };
  };

  // ---- Station column: Spatial ↔ UMAP morph (top), Station size (bottom) ----
  const spatial = makeSliderRow('Spatial \u2194 UMAP');
  spatial.input.min = '0'; spatial.input.max = '1'; spatial.input.step = '0.01'; spatial.input.value = '0';
  const slider = spatial.input; // alias kept for downstream syncFromModel writer
  spatial.input.addEventListener('input', () => {
    const t = parseFloat(spatial.input.value);
    store.spatial_mix.set(t);
    model.set('spatial_mix', t);
    model.save_changes();
  });
  colStation.appendChild(spatial.row);
  store.stations.subscribe((stations) => {
    const hasUmap = stations.some((s) => s.umap_lng != null && s.umap_lat != null);
    spatial.row.style.visibility = hasUmap ? 'visible' : 'hidden';
  }, { immediate: true });

  const sizeRow = makeSliderRow('Size');
  sizeRow.input.min = '0.4'; sizeRow.input.max = '2.5'; sizeRow.input.step = '0.05';
  sizeRow.input.value = String(store.station_size_mult.get());
  sizeRow.input.addEventListener('input', () => {
    store.station_size_mult.set(parseFloat(sizeRow.input.value));
    scheduleRender();
  });
  colStation.appendChild(sizeRow.row);
  store.show_stations.subscribe((on) => {
    sizeRow.row.style.opacity = on ? '1' : '0.4';
    sizeRow.input.disabled = !on;
  }, { immediate: true });

  // ---- Right column: alpha-shape Radius, basemap opacity, NBHD opacity ----
  // Radius slider indexes into cluster_polygons.levels_miles. Hidden when
  // no neighborhoods are precomputed for this city.
  const radiusRow = makeSliderRow('Radius');
  radiusRow.input.min = '0'; radiusRow.input.max = '0'; radiusRow.input.step = '1'; radiusRow.input.value = '0';
  const refreshNbhdSlider = () => {
    const cp = store.cluster_polygons.get() || {};
    const levels = Array.isArray(cp.levels_miles) ? cp.levels_miles : [];
    if (!levels.length) {
      radiusRow.row.style.visibility = 'hidden';
      return;
    }
    radiusRow.row.style.visibility = 'visible';
    radiusRow.input.max = String(levels.length - 1);
    const idx = Math.max(0, Math.min(levels.length - 1, store.alpha_index.get() | 0));
    radiusRow.input.value = String(idx);
  };
  radiusRow.input.addEventListener('input', () => {
    const idx = parseInt(radiusRow.input.value, 10) | 0;
    store.alpha_index.set(idx);
    refreshNbhdSlider();
    model.set('alpha_index', idx);
    model.save_changes();
    scheduleRender();
  });
  colNbhd.appendChild(radiusRow.row);
  store.cluster_polygons.subscribe(refreshNbhdSlider, { immediate: true });
  store.alpha_index.subscribe(refreshNbhdSlider, { immediate: false });
  store.show_neighborhoods.subscribe((on) => {
    radiusRow.row.style.opacity = on ? '1' : '0.4';
    radiusRow.input.disabled = !on;
  }, { immediate: true });

  // Basemap opacity is independent of the neighborhood toggle. Its default of
  // 0.1 makes dense station/route views easier to read while retaining street
  // and water context beneath them.
  const mapRow = makeSliderRow('Map');
  mapRow.input.min = '0'; mapRow.input.max = '1'; mapRow.input.step = '0.05';
  mapRow.input.value = String(store.basemap_opacity_mult.get());
  mapRow.input.addEventListener('input', () => {
    store.basemap_opacity_mult.set(parseFloat(mapRow.input.value));
    scheduleRender();
  });
  colNbhd.appendChild(mapRow.row);

  // Opacity slider: full range 0 → 1 so the user can make NBHDs entirely
  // transparent or fully opaque. Default 0.4 lands on the subtle look that
  // works well as a starting point.
  const opacityRow = makeSliderRow('Opacity');
  opacityRow.input.min = '0'; opacityRow.input.max = '1'; opacityRow.input.step = '0.05';
  opacityRow.input.value = String(store.nbhd_opacity_mult.get());
  opacityRow.input.addEventListener('input', () => {
    store.nbhd_opacity_mult.set(parseFloat(opacityRow.input.value));
    scheduleRender();
  });
  colNbhd.appendChild(opacityRow.row);
  store.show_neighborhoods.subscribe((on) => {
    opacityRow.row.style.opacity = on ? '1' : '0.4';
    opacityRow.input.disabled = !on;
  }, { immediate: true });

  // Map background fades from the basemap-matched grey toward pure white as we
  // morph into UMAP space (where the basemap tiles fade out and a flat white
  // canvas reads cleaner).
  store.spatial_mix.subscribe((mix) => {
    const t = Math.max(0, Math.min(1, Number(mix) || 0));
    const r = Math.round(226 + (255 - 226) * t);
    const g = Math.round(228 + (255 - 228) * t);
    const b = Math.round(232 + (255 - 232) * t);
    mapHolder.style.background = `rgb(${r},${g},${b})`;
  }, { immediate: true });

  mapHolder.addEventListener('mouseleave', () => {
    clearTimeout(hoverTimer);
    if (store.hovered_cluster.get() != null) {
      store.hovered_cluster.set(null);
      scheduleRender();
    }
  });

  let hoverTimer = 0;

  let deck = null;
  let raf = 0;
  let renderVersion = 0;
  let lastActionKey = null;
  let lastActionSeq = -1;
  /**
   * Increments on each `click_info` comm update from the Clustergram (including the null-then-set pair).
   * Used for label/mat/cat toggle detection. Intentionally not tied to `matrix_slice_result` alone so
   * slice-only updates do not spuriously toggle the map off.
   */
  let linkInteractionSeq = 0;
  let linkSnap = { ci: '', rows: '', cols: '', sl: '' };

  const getLinkedWeights = () => {
    const focus = store.focus.get();
    const out = new Map();
    const inn = new Map();
    const edges = store.edges.get() || [];
    if (focus) {
      for (const e of edges) {
        if (e.direction === 'out' && e.source_name === focus) {
          out.set(e.target_name, Number(e.weight) || 0);
        } else if (e.direction === 'in' && e.target_name === focus) {
          inn.set(e.source_name, Number(e.weight) || 0);
        }
      }
      return { out, inn };
    }
    return { out, inn };
  };

  const computeStateFromInputs = () => {
    const info = store.click_info.get() || {};
    const t = String(info.type || '').replace('-', '_');
    const v = info.value || {};
    const idx = store.edge_index.get() || {};
    const seq = linkInteractionSeq;
    log(store, 'compute start', t, 'rows', (store.selected_rows.get()||[]).length, 'cols', (store.selected_cols.get()||[]).length);

    const setState = (focus, highlights, edges) =>
      setDerivedState(store, { focus, highlights, edges });

    // Clustergram / matrix selections should drop a map-only NBHD pin; otherwise
    // the polygon stays visually selected while flows/highlights follow the dendrogram.
    const releasePinnedNbhd = () => {
      if (store.pinned_cluster.get() != null) store.pinned_cluster.set(null);
    };

    const stationFrom = (raw) => {
      const txt = String(raw || '').trim();
      if (idx[txt]) return txt;
      if (txt.includes('|')) {
        const rhs = txt.split('|', 2)[1].trim();
        if (idx[rhs]) return rhs;
      }
      return txt;
    };

    const coordMap = {};
    for (const s of store.stations.get() || []) {
      const k = stationFrom(String(s.name || ''));
      if (k && s.lng != null && s.lat != null) {
        coordMap[k] = [Number(s.lng), Number(s.lat)];
      }
    }
    const acoord = (n) => (n && idx[n]?.coord) || (n ? coordMap[n] : undefined);

    // Entity of the clicked matrix's row axis. Celldega embeds it in every
    // click_info payload (`row_entity` string / `row_entity_full` object)
    // and *mirrors it back* on the Clustergram's synced `row_entity` trait
    // (the matrix's own row entity; `row_entity_full` = row entity spec), so
    // a street click in the station-by-street matrix is tellable from a
    // station click in the station-to-station matrix — even in static HTML.
    const rowEnt = String(
      info.row_entity ||
        v.row_entity ||
        (info.row_entity_full && info.row_entity_full.entity) ||
        (v.row_entity_full && v.row_entity_full.entity) ||
        model.get('row_entity') ||
        '',
    ).toLowerCase();

    // Structural fallback for payloads without entity info: a name that is
    // not a station but matches a street in the streamed route geometry.
    const isStationName = (n) => Boolean(n && (idx[n] || coordMap[n]));
    let streetSet = null;
    const knownStreets = () => {
      if (streetSet) return streetSet;
      streetSet = new Set();
      const edgeRows = (store.routes_payload.get() || {}).route_edges || [];
      for (const e of edgeRows) {
        const s = String((e && e.street) || '').trim();
        if (s) streetSet.add(s);
      }
      return streetSet;
    };
    const isStreetName = (n) => {
      const s = String(n || '').trim();
      return Boolean(s) && !isStationName(s) && knownStreets().has(s);
    };

    // ---- Street-matrix interactions ------------------------------------
    // In the station-by-street matrix the row axis holds streets: a street
    // click / dendrogram cut selects the street's polyline(s) on the map
    // (kind 'street') instead of station flow semantics.
    if (t === 'row_label' && (rowEnt === 'street' || isStreetName(v.name))) {
      releasePinnedNbhd();
      const name = String(v.name || '').trim();
      const actionKey = `street:${name}`;
      if (actionKey === lastActionKey && seq !== lastActionSeq) {
        setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
        lastActionKey = null;
        lastActionSeq = seq;
        log(store, 'street label toggle off', name);
        return;
      }
      setDerivedState(store, { focus: '', highlights: [name], edges: [], kind: 'street' });
      lastActionKey = actionKey;
      lastActionSeq = seq;
      log(store, 'street label', name);
      return;
    }

    if (t === 'row_dendro') {
      const rawNames = [
        ...(Array.isArray(v.selected_names) ? v.selected_names : []),
        ...(store.selected_rows.get() || []),
      ]
        .map((n) => String(n || '').trim())
        .filter(Boolean);
      const uniq = [...new Set(rawNames)];
      const streetish =
        rowEnt === 'street' ||
        (uniq.length > 0 && uniq.every((n) => !isStationName(n)) && uniq.some(isStreetName));
      if (streetish) {
        releasePinnedNbhd();
        if (v.is_unselecting || !uniq.length) {
          setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
          lastActionKey = null;
          lastActionSeq = seq;
          log(store, 'street dendro clear');
          return;
        }
        setDerivedState(store, { focus: '', highlights: uniq, edges: [], kind: 'street' });
        lastActionKey = `street:${uniq.slice().sort().join('|')}`;
        lastActionSeq = seq;
        log(store, 'street dendro', 'names', uniq.length);
        return;
      }
    }

    if (t === 'row_label' || t === 'col_label') {
      releasePinnedNbhd();
      const name = stationFrom(v.name);
      const actionKey = `${t}:${name}`;
      if (actionKey === lastActionKey && seq !== lastActionSeq) {
        setState('', [], []);
        lastActionKey = null;
        lastActionSeq = seq;
        log(store, 'label toggle off', t, name);
        return;
      }
      const sl = store.matrix_axis_slice.get() || {};
      const entries = sl.entries;
      const rowAxis = t === 'row_label' && sl.slice_kind === 'row_axis';
      const colAxis = t === 'col_label' && sl.slice_kind === 'col_axis';
      if (Array.isArray(entries) && (rowAxis || colAxis)) {
        const primary = stationFrom(sl.primary_name);
        if (primary === name && entries.length) {
          const edges = [];
          for (const e of entries) {
            const other = stationFrom(e.counterpart_name);
            const cs = acoord(other);
            const ct = acoord(name);
            if (!other || !cs || !ct) continue;
            const w = Number(e.value) || 0;
            const geom = Math.sqrt(Math.max(0, w));
            if (rowAxis) {
              edges.push({
                source_name: other,
                target_name: name,
                direction: 'in',
                opacity: Math.max(0.15, Math.min(0.98, w * 3)),
                weight: w,
                geom_share: geom,
                source: cs,
                target: ct,
              });
            } else {
              edges.push({
                source_name: name,
                target_name: other,
                direction: 'out',
                opacity: Math.max(0.15, Math.min(0.98, w * 3)),
                weight: w,
                geom_share: geom,
                source: ct,
                target: cs,
              });
            }
          }
          setState(name, name ? [name] : [], edges);
          lastActionKey = actionKey;
          lastActionSeq = seq;
          log(store, 'label+axis_slice', t, name, sl.slice_kind, 'edges', edges.length);
          return;
        }
      }
      const bucket = idx[name] || { out: [], in: [] };
      const edges = [
        ...(bucket.out || []).map((e) => ({
          source_name: name,
          target_name: e.name,
          direction: 'out',
          opacity: e.opacity,
          weight: e.w,
          geom_share: e.geom_share,
          trips: e.trips,
          source: e.source,
          target: e.target,
        })),
        ...(bucket.in || []).map((e) => ({
          source_name: e.name,
          target_name: name,
          direction: 'in',
          opacity: e.opacity,
          weight: e.w,
          geom_share: e.geom_share,
          trips: e.trips,
          source: e.source,
          target: e.target,
        })),
      ];
      setState(name, name ? [name] : [], edges);
      lastActionKey = actionKey;
      lastActionSeq = seq;
      log(store, 'label', t, name, 'edges', edges.length);
      return;
    }

    if (t === 'mat_value') {
      releasePinnedNbhd();
      const row = stationFrom((v.row || {}).name);
      const col = stationFrom((v.col || {}).name);
      const actionKey = `mat:${col}->${row}`;
      if (actionKey === lastActionKey && seq !== lastActionSeq) {
        setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
        lastActionKey = null;
        lastActionSeq = seq;
        log(store, 'mat toggle off', col, row);
        return;
      }
      const p = Number(v.value || 0);
      const src = acoord(col);
      const dst = acoord(row);
      const outEdge = (idx[col]?.out || []).find((e) => e.name === row);
      const g = outEdge != null ? Number(outEdge.geom_share) : NaN;
      const geom = Number.isFinite(g) && g > 0 ? g : Math.sqrt(Math.max(0, p));
      // Streets matrix cell: row is a street, col a station — no OD edge,
      // the "path" is the street's own polyline(s), highlighted via kind.
      const streetish = rowEnt === 'street' || (row && !isStationName(row) && isStreetName(row));
      const edge =
        streetish || !(src && dst)
          ? []
          : [
              {
                source_name: col,
                target_name: row,
                direction: 'direct',
                opacity: Math.max(0.2, Math.min(0.98, p * 3)),
                weight: p,
                geom_share: geom,
                trips: outEdge?.trips,
                source: src,
                target: dst,
              },
            ];
      setDerivedState(store, {
        focus: '',
        highlights: streetish ? [row].filter(Boolean) : [col, row].filter(Boolean),
        edges: edge,
        kind: streetish ? 'street' : 'mat_cell',
      });
      lastActionKey = actionKey;
      lastActionSeq = seq;
      log(store, 'mat', col, '->', row, p, streetish ? '(street)' : '');
      return;
    }

    if (t === 'row_dendro' || t === 'col_dendro') {
      releasePinnedNbhd();
      const hasStation = (n) => Boolean(n && (idx[n] || coordMap[n]));
      const fromClick = (v.selected_names || []).map(stationFrom).filter(hasStation);
      const rows = (store.selected_rows.get() || []).map(stationFrom).filter(hasStation);
      const cols = (store.selected_cols.get() || []).map(stationFrom).filter(hasStation);

      if (v.is_unselecting || (Array.isArray(v.selected_names) && v.selected_names.length === 0 && rows.length === 0 && cols.length === 0)) {
        setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
        lastActionKey = null;
        lastActionSeq = seq;
        log(store, 'dendro clear', t);
        return;
      }

      // Prefer axis traitlets (they represent full live dendrogram selection);
      // click_info.selected_names can be a smaller interim payload.
      const names = t === 'col_dendro'
        ? (cols.length ? cols : (fromClick.length ? fromClick : rows))
        : (rows.length ? rows : (fromClick.length ? fromClick : cols));

      // No actionKey "toggle off" vs linkInteractionSeq here: dendrogram updates can
      // re-send the same selection across frames; toggling off would flicker.
      const actionKey = `${t}:${names.slice().sort().join('|')}`;
      setDerivedState(store, { focus: '', highlights: names, edges: [], kind: t });
      lastActionKey = actionKey;
      lastActionSeq = seq;
      log(store, 'dendro', t, 'names', names.length, 'rows', rows.length, 'cols', cols.length);
      return;
    }

    if (t === 'cat_value') {
      releasePinnedNbhd();
      const axis = v.axis;
      const attrIndex = v.attr_index;
      const catVal = v.value;
      const rawNames = Array.isArray(v.node_names) ? v.node_names : [];
      const names = [...new Set(rawNames.map(stationFrom).filter((n) => idx[n] || coordMap[n]))];
      const actionKey = `cat:${axis}:${attrIndex}:${String(catVal)}`;
      if (actionKey === lastActionKey && seq !== lastActionSeq) {
        setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
        lastActionKey = null;
        lastActionSeq = seq;
        log(store, 'cat toggle off', axis, catVal);
        return;
      }
      setDerivedState(store, { focus: '', highlights: names, edges: [], kind: 'cat_value' });
      lastActionKey = actionKey;
      lastActionSeq = seq;
      log(store, 'cat', axis, 'value', catVal, 'stations', names.length);
      return;
    }

    const slPair = store.matrix_axis_slice.get() || {};
    if (slPair.slice_kind === 'row_col') {
      releasePinnedNbhd();
      const primaryRaw =
        slPair.row_axis?.primary_name ?? slPair.col_axis?.primary_name ?? null;
      if (!primaryRaw) return;
      const focusName = stationFrom(primaryRaw);
      const focusNow = store.focus.get() || '';
      if (focusNow && focusName !== focusNow) {
        log(store, 'row_col slice skip (stale vs map focus)', focusName, focusNow);
        return;
      }
      const incoming = slPair.row_axis?.entries || [];
      const outgoing = slPair.col_axis?.entries || [];
      const edges = [];
      for (const e of incoming) {
        const other = stationFrom(e.counterpart_name);
        const cs = acoord(other);
        const ct = acoord(focusName);
        if (!other || !cs || !ct) continue;
        const w = Number(e.value) || 0;
        const geom = Math.sqrt(Math.max(0, w));
        edges.push({
          source_name: other,
          target_name: focusName,
          direction: 'in',
          opacity: Math.max(0.15, Math.min(0.98, w * 3)),
          weight: w,
          geom_share: geom,
          source: cs,
          target: ct,
        });
      }
      for (const e of outgoing) {
        const other = stationFrom(e.counterpart_name);
        const cs = acoord(focusName);
        const ct = acoord(other);
        if (!other || !cs || !ct) continue;
        const w = Number(e.value) || 0;
        const geom = Math.sqrt(Math.max(0, w));
        edges.push({
          source_name: focusName,
          target_name: other,
          direction: 'out',
          opacity: Math.max(0.15, Math.min(0.98, w * 3)),
          weight: w,
          geom_share: geom,
          source: cs,
          target: ct,
        });
      }
      setState(focusName, focusName ? [focusName] : [], edges);
      lastActionKey = `row_col:${focusName}`;
      lastActionSeq = seq;
      log(store, 'row_col slice', focusName, 'edges', edges.length);
      return;
    }
  };

  // Selection-derived {origins, destinations, exact} record driving the
  // route-highlight overlay (see buildRouteHighlight): a station/dendrogram
  // click fills one side, a matrix cell fills both with exact=true.
  let routeHighlight = { origins: null, destinations: null };
  // Diagnostic tap for browser-side debugging: inspect `window.__bikeMapDbg`
  // in devtools when the sidecar stream misbehaves.
  const __dbg = (globalThis.__bikeMapDbg = globalThis.__bikeMapDbg || {
    // Parquet sidecar streaming progress: {loadedRoutes, totalRoutes, edges,
    // hotspots, done}. sidecarError holds the first load failure, if any. A
    // stalled loadedRoutes or a set sidecarError means the sidecar never
    // fully arrived — the most common cause of "map never lights up".
    sidecar: null,
    sidecarError: null,
  });

  const buildLayers = () => {
    const stations = store.stations.get() || [];
    const focus = store.focus.get();
    const highlightArr = store.highlights.get() || [];
    const highlights = new Set(highlightArr);
    const edges = store.edges.get() || [];
    const selectionKind = store.selection_kind.get();
    // Selection-driven route highlight station sets (recomputed every pass,
    // since this runs on any selection/kind change via scheduleRender).
    routeHighlight = buildRouteHighlight(selectionKind, focus, highlightArr);
    const stationNameSet = new Set(stations.map((d) => d.name));
    const overlap = highlightArr.filter((n) => stationNameSet.has(n));
    log(store, 'buildLayers', {
      focus,
      highlightCount: highlightArr.length,
      overlap: overlap.length,
      sample: overlap.slice(0, 5),
      stations: stations.length,
      edges: edges.length,
      version: renderVersion,
    });
    const hasSel = Boolean(focus) || highlights.size > 0;
    const spatialMix = store.spatial_mix.get();
    const hoveredCluster = store.hovered_cluster.get();
    const pinnedCluster = store.pinned_cluster.get();
    // Set of cluster ids whose neighborhood should be visually emphasized
    // (highlighted polygon + station-dim). Priority:
    //   1. pinned cluster (click-pinned NBHD, persists across renders),
    //   2. direct station / NBHD hover (`hovered_cluster` = single id),
    //   3. active `highlights` selection (cat_value, mat_value cell linking
    //      two stations, dendrogram pick, ...). Multiple clusters can be
    //      active at once when e.g. a matrix cell links two clusters.
    const derivedClusters = new Set();
    if (pinnedCluster != null && pinnedCluster !== 0) {
      derivedClusters.add(pinnedCluster);
    }
    if (hoveredCluster != null && hoveredCluster !== 0) {
      derivedClusters.add(hoveredCluster);
    }
    if (derivedClusters.size === 0 && highlights.size > 0) {
      const stationCluster = new Map();
      for (const s of stations) stationCluster.set(s.name, s.cluster_id);
      for (const n of highlights) {
        const cid = stationCluster.get(n);
        if (cid != null && cid !== 0) derivedClusters.add(cid);
      }
    }
    const hasDerived = derivedClusters.size > 0;
    // Station-dim logic uses a single cluster id. Pin wins when nothing else
    // is hovered/focused, hover trumps pin while the cursor is on the map.
    const stationFocusCluster = hoveredCluster != null
      ? hoveredCluster
      : (pinnedCluster != null ? pinnedCluster : null);
    const posLookup = {};
    let geoSumLng = 0, geoSumLat = 0, umapSumLng = 0, umapSumLat = 0, umapN = 0;
    for (const s of stations) {
      geoSumLng += Number(s.lng); geoSumLat += Number(s.lat);
      if (s.umap_lng != null && s.umap_lat != null) {
        umapSumLng += Number(s.umap_lng); umapSumLat += Number(s.umap_lat); umapN += 1;
      }
    }
    const n = stations.length || 1;
    const geoCenterLng = geoSumLng / n, geoCenterLat = geoSumLat / n;
    const umapCenterLng = umapN ? umapSumLng / umapN : geoCenterLng;
    const umapCenterLat = umapN ? umapSumLat / umapN : geoCenterLat;
    const dLng = geoCenterLng - umapCenterLng, dLat = geoCenterLat - umapCenterLat;
    for (const s of stations) {
      const t = spatialMix;
      const hasUmap = s.umap_lng != null && s.umap_lat != null;
      const uLng = hasUmap ? Number(s.umap_lng) + dLng : Number(s.lng);
      const uLat = hasUmap ? Number(s.umap_lat) + dLat : Number(s.lat);
      const lng = Number(s.lng) * (1 - t) + uLng * t;
      const lat = Number(s.lat) * (1 - t) + uLat * t;
      posLookup[s.name] = [lng, lat];
    }
    const { out, inn } = getLinkedWeights();
    const highlightKey = Array.from(highlights).sort().join('|');
    const outKey = Array.from(out.entries())
      .map(([k, v]) => `${k}:${v}`)
      .sort()
      .join('|');
    const inKey = Array.from(inn.entries())
      .map(([k, v]) => `${k}:${v}`)
      .sort()
      .join('|');
    const styleKey = `${focus}__${highlightKey}__${outKey}__${inKey}__${hasSel}__${spatialMix}__${hoveredCluster}__${pinnedCluster}__${selectionKind || ''}`;

    let peakLinkWeight = 0;
    for (const v of out.values()) peakLinkWeight = Math.max(peakLinkWeight, v);
    for (const v of inn.values()) peakLinkWeight = Math.max(peakLinkWeight, v);

    let hubSumOut = 0;
    let hubSumIn = 0;
    for (const v of out.values()) hubSumOut += Number(v) || 0;
    for (const v of inn.values()) hubSumIn += Number(v) || 0;

    const linkedRadius = (n) => {
      const wo = out.has(n) ? Math.min(1, Math.max(0, out.get(n) || 0)) : 0;
      const wi = inn.has(n) ? Math.min(1, Math.max(0, inn.get(n) || 0)) : 0;
      const w = Math.max(wo, wi);
      return 78 + 96 * Math.sqrt(w);
    };

    const focusHubRadius = () =>
      138 + 38 * Math.sqrt(Math.min(1, peakLinkWeight));

    const palRgb = resolvePaletteRgb(store);

    // ---- Street-network route overlays (routes_payload) ------------------
    // Street geometry is meaningless once the layout morphs toward UMAP,
    // so overlays hide when the spatial_mix slider moves off 0. The
    // overlays light up as soon as *either* piece lands: the street-traffic
    // polylines (edges.parquet) or the OD route tables (routes.parquet,
    // which drive the selection highlight).
    const routesPayload = store.routes_payload.get() || {};
    const hasRoutePaths =
      Array.isArray(routesPayload.route_paths) && routesPayload.route_paths.length > 0;
    const hasRouteEdges =
      Array.isArray(routesPayload.route_edges) && routesPayload.route_edges.length > 0;
    const routesActive =
      Boolean(store.show_routes.get()) &&
      spatialMix < 0.02 &&
      (hasRoutePaths || hasRouteEdges);

    // ---- Alpha-shape neighborhood polygons (rendered below stations) ----
    // We only morph vertices when spatial_mix > 0 to keep the common case fast.
    const cp = store.cluster_polygons.get() || {};
    const showNbhd = store.show_neighborhoods.get();
    const alphaIdx = Math.max(0, Math.min(
      (cp.levels_miles?.length || 1) - 1,
      Number(store.alpha_index.get()) | 0,
    ));
    // polyData: one entry per (cluster, polygon-part). Vertices morph between
    // geo and UMAP space when the spatial slider moves, but we also fade the
    // whole layer toward 0 alpha as we approach UMAP — alpha shapes computed
    // in geographic space don't carry semantic meaning once they're warped
    // into the UMAP layout.
    const polyData = [];
    if (showNbhd && Array.isArray(cp.polygons) && cp.polygons.length) {
      const t = spatialMix;
      const useUmap = t > 0;
      for (const cluster of cp.polygons) {
        const byLevel = cluster.by_level || [];
        const polys = byLevel[alphaIdx] || [];
        for (let pi = 0; pi < polys.length; pi += 1) {
          const p = polys[pi];
          const geoRings = p.geo || [];
          const umapRings = p.umap || [];
          // deck.gl PolygonLayer accepts [outer, hole1, hole2, ...]; each ring [[lng,lat],...]
          let rings;
          if (!useUmap) {
            rings = geoRings;
          } else {
            rings = geoRings.map((ring, ri) => {
              const uring = umapRings[ri] || ring;
              return ring.map(([lng, lat], vi) => {
                const u = uring[vi] || [lng, lat];
                const ulng = Number(u[0]) + dLng;
                const ulat = Number(u[1]) + dLat;
                return [Number(lng) * (1 - t) + ulng * t, Number(lat) * (1 - t) + ulat * t];
              });
            });
          }
          polyData.push({
            cluster_id: cluster.cluster_id,
            poly_id: pi,
            polygon: rings,
          });
        }
      }
    }

    // Stable cache key for `derivedClusters` so deck.gl can detect changes via
    // updateTriggers (Set identity isn't enough — we need a value-based key).
    const derivedKey = [...derivedClusters].sort((a, b) => a - b).join(',');
    const isDerived = (cid) => derivedClusters.has(cid);
    // Linear fade as we morph toward UMAP — geo alpha shapes lose meaning once
    // they're warped, so by spatial_mix=1 the layer is fully invisible. The
    // user-controlled nbhd_opacity_mult (0..1) is folded into the same scalar
    // so the slider acts on both fill and stroke uniformly: 0 = fully
    // transparent, 1 = full opacity, default 0.4 = subtle.
    const nbhdOpacityMult = Math.max(0, Math.min(1, Number(store.nbhd_opacity_mult.get()) || 0));
    const nbhdFade = Math.max(0, 1 - spatialMix) * nbhdOpacityMult;
    // Highlight pushes the *border* (width + alpha) rather than the fill, so
    // selected NBHDs read as outlined regions and the stations inside stay
    // legible. Alpha values are chosen so that at the slider's maximum
    // (nbhdOpacityMult=1.0) the idle fill and hover border both saturate at
    // 255 (fully opaque). At the default 0.4 they sit at ~40% — a usable
    // mid-range. Hover state stays differentiated from idle primarily via
    // line width (3.2px vs 0.8px) once fill saturates.
    const NBHD_FILL_IDLE = 255;
    const NBHD_FILL_HOVER = 255;
    const NBHD_FILL_DIM = 60;
    const NBHD_LINE_IDLE_ALPHA = 200;
    const NBHD_LINE_HOVER_ALPHA = 255;
    const NBHD_LINE_DIM_ALPHA = 80;
    const NBHD_LINE_IDLE_W = 0.8;
    const NBHD_LINE_HOVER_W = 3.2;
    const NBHD_LINE_DIM_W = 0.4;
    // Including alphaIdx in the layer id means a resolution change replaces
    // the layer wholesale instead of streaming new polygon buffers into the
    // existing one. Without this, deck.gl tries to interpolate attribute
    // transitions across mismatched vertex counts and you see a flicker on
    // every slider step.
    const polygons = new PolygonLayer({
      id: `bike-cluster-nbhd-${alphaIdx}`,
      data: polyData,
      visible: showNbhd && polyData.length > 0 && nbhdFade > 0.001,
      // Pick while the layer is meaningfully present: not faded into UMAP
      // and not dialed to (near-)transparent. The opacity threshold is
      // intentionally low so hover still works at the default 0.4.
      pickable: (1 - spatialMix) > 0.5 && nbhdOpacityMult > 0.05,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      getPolygon: (d) => d.polygon,
      getFillColor: (d) => {
        const [r, g, b] = clusterRgbFromId(d.cluster_id, palRgb);
        const a = !hasDerived
          ? NBHD_FILL_IDLE
          : isDerived(d.cluster_id) ? NBHD_FILL_HOVER : NBHD_FILL_DIM;
        return [r, g, b, Math.round(a * nbhdFade)];
      },
      getLineColor: (d) => {
        const [r, g, b] = clusterRgbFromId(d.cluster_id, palRgb);
        const a = !hasDerived
          ? NBHD_LINE_IDLE_ALPHA
          : isDerived(d.cluster_id) ? NBHD_LINE_HOVER_ALPHA : NBHD_LINE_DIM_ALPHA;
        return [r, g, b, Math.round(a * nbhdFade)];
      },
      getLineWidth: (d) => {
        const w = !hasDerived
          ? NBHD_LINE_IDLE_W
          : isDerived(d.cluster_id) ? NBHD_LINE_HOVER_W : NBHD_LINE_DIM_W;
        return w * nbhdFade;
      },
      transitions: {
        getFillColor: 250,
        getLineColor: 250,
        getLineWidth: 250,
      },
      updateTriggers: {
        // alphaIdx is not here — the layer id already changes with it, so
        // deck.gl will instantiate a fresh layer rather than retriggering
        // attribute updates against stale geometry.
        getFillColor: [derivedKey, palRgb, spatialMix, nbhdOpacityMult, renderVersion],
        getLineColor: [derivedKey, palRgb, spatialMix, nbhdOpacityMult, renderVersion],
        getLineWidth: [derivedKey, spatialMix, nbhdOpacityMult, renderVersion],
        getPolygon: [spatialMix, renderVersion],
      },
      onHover: (info) => {
        const cid = info.object ? info.object.cluster_id : null;
        if (store.hovered_cluster.get() !== cid) {
          store.hovered_cluster.set(cid);
          scheduleRender();
        }
      },
      onClick: (info) => {
        if (!info.object) return;
        // NBHD click pins the polygon and selects all stations in that
        // cluster dendrogram-style (mixed outgoing + incoming highlights),
        // not edge_index arrows or single-station red/blue hub styling.
        // Click again to unpin.
        const cid = Number(info.object.cluster_id);
        const current = store.pinned_cluster.get();
        const next = current === cid ? null : cid;
        if (next == null) {
          store.pinned_cluster.set(null);
          if (store.selection_kind.get() === 'nbhd_cluster') {
            setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
            lastActionKey = null;
          }
          scheduleRender();
          log(store, 'nbhd click -> unpin');
          return;
        }
        const hl = highlightsForNbhdCluster(cid, store);
        if (!hl.length) {
          store.pinned_cluster.set(null);
          scheduleRender();
          log(store, 'nbhd click: no stations in cluster', cid);
          return;
        }
        store.pinned_cluster.set(cid);
        const hadSel = Boolean(store.focus.get())
          || (store.highlights.get() || []).length > 0
          || (store.edges.get() || []).length > 0;
        if (hadSel) {
          setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
          lastActionKey = null;
          model.set('click_info', {});
          model.set('matrix_axis_slice', {});
          model.save_changes();
        }
        setDerivedState(store, {
          focus: '',
          highlights: hl,
          edges: [],
          kind: 'nbhd_cluster',
        });
        lastActionKey = null;
        // Drop any lingering row/col axis slice so the next
        // computeStateFromInputs pass doesn't re-apply a stale `row_col`
        // focus and wipe this NBHD selection.
        model.set('matrix_axis_slice', {});
        model.save_changes();
        scheduleRender();
        log(store, 'nbhd click -> pin + dendro-style rides', cid, 'stations', hl.length);
      },
    });

    // Force a new data container each render so style-only updates always propagate
    const pointData = stations.map((d) => d);

    const showStations = store.show_stations.get();
    const stationSizeMult = Math.max(0.05, Number(store.station_size_mult.get()) || 1);
    // Dark-gray outline for emphasized stations (focus hub, focus neighbors,
    // category-highlighted, hover/pin cluster). The outline sits over the
    // fill, so it reads cleanly against any cluster color or basemap shade —
    // the main reason it exists is to make small dots discoverable at low zoom
    // without having to crank the radius.
    const STATION_STROKE = [44, 50, 60];
    const isStationEmphasized = (d) => {
      const n = d.name;
      if (focus) return n === focus || out.has(n) || inn.has(n);
      if (highlights.size > 0) return highlights.has(n);
      if (stationFocusCluster != null) return d.cluster_id === stationFocusCluster;
      return false;
    };
    const points = new ScatterplotLayer({
      id: 'bike-stations',
      data: pointData,
      visible: showStations,
      pickable: showStations,
      radiusUnits: 'meters',
      // Low-ish min-pixel floor so dots still shrink at low zooms;
      // selected/focus stations stay readable via their larger meter radii.
      radiusMinPixels: 1.5 * stationSizeMult,
      radiusMaxPixels: 48 * stationSizeMult,
      stroked: true,
      lineWidthUnits: 'pixels',
      lineWidthMinPixels: 0,
      getPosition: (d) => posLookup[d.name] || [Number(d.lng), Number(d.lat)],
      getRadius: (d) => {
        const n = d.name;
        let r;
        if (focus && n === focus) r = focusHubRadius();
        else if (focus && (out.has(n) || inn.has(n))) r = linkedRadius(n);
        else if (highlights.has(n)) r = 66;
        else r = hasSel ? 50 : 66;
        return r * stationSizeMult;
      },
      getLineColor: (d) =>
        isStationEmphasized(d) ? [...STATION_STROKE, 220] : [0, 0, 0, 0],
      getLineWidth: (d) => (isStationEmphasized(d) ? 1.5 : 0),
      getFillColor: (d) => {
        const n = d.name;
        // Focus / traffic: hub + neighbors use red↔blue blend from out vs in weight (lines still encode direction/width).
        if (focus) {
          if (n === focus) {
            return flowBlendWithAlpha(hubSumOut, hubSumIn, 248);
          }
          if (out.has(n) || inn.has(n)) {
            const wo = out.has(n) ? Math.max(0, out.get(n) || 0) : 0;
            const wi = inn.has(n) ? Math.max(0, inn.get(n) || 0) : 0;
            const w = Math.max(wo, wi);
            const a = Math.round(148 + 102 * Math.sqrt(Math.min(1, w)));
            return flowBlendWithAlpha(wo, wi, a);
          }
          return TRAFFIC_UNCONNECTED_RGBA;
        }
        if (highlights.size > 0) {
          const c = clusterFillColor(d.cluster_id, palRgb);
          if (highlights.has(n)) return [c[0], c[1], c[2], 242];
          return [c[0], c[1], c[2], 36];
        }
        if (stationFocusCluster != null) {
          if (d.cluster_id === stationFocusCluster) return clusterFillWithAlpha(d.cluster_id, 248, palRgb);
          return clusterFillWithAlpha(d.cluster_id, 50, palRgb);
        }
        return clusterFillColor(d.cluster_id, palRgb);
      },
      transitions: {
        getFillColor: 400,
        getRadius: 400,
        getLineColor: 250,
        getLineWidth: 250,
      },
      updateTriggers: {
        getRadius: [styleKey, stationSizeMult, renderVersion],
        getFillColor: [styleKey, renderVersion],
        getLineColor: [styleKey, renderVersion],
        getLineWidth: [styleKey, renderVersion],
        getPosition: [spatialMix, renderVersion],
      },
      onHover: (info) => {
        const cid = info.object ? info.object.cluster_id : null;
        if (store.hovered_cluster.get() !== cid) {
          store.hovered_cluster.set(cid);
          scheduleRender();
        }
      },
      onClick: (info) => {
        if (!info.object) return;
        const n = String(info.object.name || '').trim();
        // Station click always exits NBHD-pin mode — it's a distinct focus
        // gesture. Hover state clears naturally via the render pipeline.
        if (store.pinned_cluster.get() != null) store.pinned_cluster.set(null);
        if (store.focus.get() === n) {
          setDerivedState(store, { focus: '', highlights: [], edges: [] });
          lastActionKey = null;
          model.set('click_info', {});
          model.set('matrix_axis_slice', {});
          model.save_changes();
          scheduleRender();
          log(store, 'map toggle off', n);
          return;
        }
        const rowNames = model.get('cg_row_names') || [];
        const colNames = model.get('cg_col_names') || [];
        const rowIx = findAxisIndex(rowNames, n);
        const colIx = findAxisIndex(colNames, n);
        // Streets-matrix map click: the row axis holds street names, so a
        // name absent from the column axis (stations) is a street —
        // highlight its polyline instead of asking for a missing cell.
        if (rowIx >= 0 && colIx < 0) {
          const name = String(rowNames[rowIx] || '').trim();
          const actionKey = `street:${name}`;
          if (actionKey === lastActionKey && linkInteractionSeq !== lastActionSeq) {
            setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
            lastActionKey = null;
            log(store, 'street toggle off (map)', name);
            return;
          }
          setDerivedState(store, { focus: '', highlights: [name], edges: [], kind: 'street' });
          lastActionKey = actionKey;
          lastActionSeq = linkInteractionSeq;
          log(store, 'street (map)', name);
          scheduleRender();
          return;
        }
        if (rowIx < 0 || colIx < 0) {
          log(store, 'map click: missing matrix axis index', n, 'row', rowIx, 'col', colIx);
          return;
        }
        model.set('click_info', {});
        model.set('matrix_axis_slice', {});
        model.save_changes();
        pushRowColMatrixSliceRequest(model, rowIx, colIx);
        setDerivedState(store, { focus: n, highlights: [n], edges: [] });
        lastActionKey = null;
        scheduleRender();
        log(store, 'map click -> row_col request', n, rowIx, colIx);
      },
    });

    // geom_share in [0,1]; scale like matrix emphasis (stronger than before, pixel units).
    const lineWidthFor = (d) => {
      if (d.direction === 'direct') {
        const g = Number(d.geom_share);
        const x = Number.isFinite(g) ? Math.min(1, Math.max(0, g)) : 0;
        return 4 + 14 * x;
      }
      const g = Number(d.geom_share);
      if (Number.isFinite(g) && g > 0) {
        const x = Math.min(1, g);
        return 4 + 22 * x ** 0.92;
      }
      return 2.5;
    };

    const lines = new LineLayer({
      id: 'bike-flow-lines',
      data: edges,
      widthUnits: 'pixels',
      getSourcePosition: (d) => posLookup[d.source_name] || d.source,
      getTargetPosition: (d) => posLookup[d.target_name] || d.target,
      getWidth: lineWidthFor,
      updateTriggers: {
        getWidth: [styleKey, renderVersion],
        getSourcePosition: [spatialMix, renderVersion],
        getTargetPosition: [spatialMix, renderVersion],
      },
      getColor: (d) => {
        const a = Math.round(Math.max(0, Math.min(1, Number(d.opacity) || 0)) * 255);
        if (d.direction === 'in') return [70, 150, 255, a];
        if (d.direction === 'out') return [255, 70, 70, a];
        // 'direct' = matrix-cell click linking two stations. Use a near-black
        // line so it reads against both the map and the highlighted NBHDs;
        // bump its minimum opacity so even small probabilities stay visible.
        return [24, 28, 36, Math.max(220, a)];
      },
    });

    const basemapOpacity = Math.max(
      0,
      Math.min(1, Number(store.basemap_opacity_mult.get()) || 0),
    );
    // The Map slider controls geographic context at spatial_mix=0; as the
    // layout morphs into UMAP, the basemap still fades out completely.
    const basemapAlpha = Math.round(255 * basemapOpacity * (1 - spatialMix));
    // Street-traffic polylines + intersection hotspots, drawn between the
    // neighborhood polygons and the station-flow lines. Both are null when
    // routes are off or the layout is morphed toward UMAP.
    const routeStreetLayer = routesActive
      ? makeRouteTrafficLayer(routesPayload, 1 - spatialMix)
      : null;
    const routeHotspotLayer = routesActive
      ? makeRouteHotspotLayer(routesPayload, 1 - spatialMix)
      : null;
    // Selection-driven route highlight: amber polylines for every OD route
    // touching the selected station set (tile click = one route, dendrogram
    // click = the full set of routes inside the selection). Highlighting is
    // meaningful only while the geographic layout + routes are visible.
    const highlightLayers = routesActive && spatialMix < 0.5
      ? makeRouteHighlightLayer(routesPayload, 1 - spatialMix, routeHighlight)
      : null;

    return [
      basemapLayer(
        basemapAlpha,
        String(store.basemap_url.get() || ''),
        Number(store.basemap_tile_size.get()) || 256,
      ),
      polygons,
      ...(routeStreetLayer ? [routeStreetLayer] : []),
      ...(routeHotspotLayer ? [routeHotspotLayer] : []),
      ...(highlightLayers || []),
      lines,
      points,
    ];
  };

  let pendingProps = null;

  const prepareDeckProps = () => {
    const stations = store.stations.get() || [];
    const w = Number(store.width.get() || 560);
    const h = Number(store.height.get() || 800);
    root.style.width = `${w}px`;
    root.style.height = `${h}px`;
    // Canvas takes whatever's left after the toolbar; clamp to a sane
    // minimum so very-short widgets still render *something*.
    const canvasH = Math.max(120, h - TOPBAR_HEIGHT);
    mapHolder.style.width = `${w}px`;
    mapHolder.style.height = `${canvasH}px`;

    const props = {
      parent: mapHolder,
      width: w,
      height: canvasH,
      controller: { doubleClickZoom: false },
      layers: buildLayers(),
      getTooltip: ({ object, layer }) => {
        if (!object || layer.id !== 'bike-stations') return null;
        const nm = object.name != null ? String(object.name) : '';
        const cid = object.cluster_id != null ? String(object.cluster_id) : '';
        const clusterLine =
          cid && cid !== '0'
            ? `<br/><span style="color:#666;">Cluster ${cid}</span>`
            : '';
        const html = `<div style="font:12px system-ui,sans-serif;"><b>${nm}</b>${clusterLine}</div>`;
        return {
          html,
          style: {
            backgroundColor: 'rgba(255,255,255,0.94)',
            color: '#1a1d24',
            padding: '6px 10px',
            borderRadius: '4px',
            boxShadow: '0 1px 4px rgba(0,0,0,0.18)',
          },
        };
      },
    };

    if (!deck) {
      deck = new Deck({ ...props, initialViewState: fitViewState(stations) });
      log(store, 'deck init', 'stations', stations.length);
      pendingProps = null;
      return;
    }

    pendingProps = props;
  };

  const applyDeckProps = () => {
    if (deck && pendingProps) {
      deck.setProps(pendingProps);
      if (typeof deck.redraw === 'function') deck.redraw(true);
      log(store, 'deck setProps', {
        layers: pendingProps.layers.length,
        highlights: (store.highlights.get() || []).length,
        edges: (store.edges.get() || []).length,
        version: renderVersion,
      });
      pendingProps = null;
    }
  };

  store.deck_check.subscribe(
    (check) => {
      const ready = Object.values(check).every((v) => v === true);
      if (store.deck_ready.get() !== ready) store.deck_ready.set(ready);
    },
    { immediate: true }
  );

  store.deck_ready.subscribe(
    (ready) => {
      if (!ready) return;
      log(store, 'deck_ready -> apply');
      applyDeckProps();
    },
    { immediate: false }
  );

  const scheduleRender = () => {
    if (raf) return;
    raf = requestAnimationFrame(() => {
      raf = 0;
      renderVersion += 1;
      log(store, 'flush start', { version: renderVersion });
      store.deck_check.set({ inputs: false, computed: false, layers: false });

      // 1) inputs considered synced for this frame
      store.deck_check.set({ ...store.deck_check.get(), inputs: true });

      // 2) derive interaction state
      computeStateFromInputs();
      store.deck_check.set({ ...store.deck_check.get(), computed: true });

      // 3) prepare deck props (or init deck)
      prepareDeckProps();
      store.deck_check.set({ ...store.deck_check.get(), layers: true });

      log(store, 'flush end', store.deck_check.get());
    });
  };

  // subscriptions: any change schedules one render pass
  [
    store.stations,
    store.edge_index,
    store.click_info,
    store.selected_rows,
    store.selected_cols,
    store.width,
    store.height,
    store.palette_rgb,
    store.matrix_axis_slice,
    store.spatial_mix,
    store.cluster_polygons,
    store.alpha_index,
    store.show_neighborhoods,
    store.show_stations,
    store.pinned_cluster,
    store.station_size_mult,
    store.basemap_opacity_mult,
    store.nbhd_opacity_mult,
    store.routes_payload,
    store.show_routes,
    store.selection_kind,
  ].forEach((obs) => obs.subscribe(() => scheduleRender(), { immediate: false }));
  // ---- Parquet sidecar streaming ----------------------------------------
  // When `parquet_url` is set, the widget streams manifest.json +
  // routes/edges/hotspots parquet over HTTP (see parquet_loader.mjs)
  // instead of relying on the embedded JSON payload. Decoded row groups land
  // directly in the routes_payload observable, so every downstream consumer
  // works unchanged. Because routes arrive busiest-first, the dominant flow
  // draws within one fetch and the tail streams in behind it.
  //
  // Renders are coalesced: the loader emits a dozen+ updates while the
  // sidecar streams, and each full buildLayers/deck.setProps pass is the
  // expensive part of the load — one render per 250ms window (plus a
  // trailing render after the last emit) keeps the main thread responsive
  // without starving the progressive "busiest first" reveal.
  const SIDECAR_RENDER_MS = 250;
  let sidecarRenderQueued = false;
  const scheduleSidecarRender = () => {
    if (sidecarRenderQueued) return;
    sidecarRenderQueued = true;
    setTimeout(() => {
      sidecarRenderQueued = false;
      scheduleRender();
    }, SIDECAR_RENDER_MS);
  };
  let parquetCancel = null;
  const restartParquetSidecar = () => {
    if (parquetCancel) {
      parquetCancel();
      parquetCancel = null;
    }
    const url = store.parquet_url.get();
    if (!url) return;
    parquetCancel = loadParquetSidecar(url, {
      onUpdate: (s) => {
        if (s.routes) store.routes_payload.set(s.routes);
        if (s.edges || s.hotspots) {
          const base = store.routes_payload.get() || {};
          store.routes_payload.set({
            ...base,
            ...(s.edges || {}),
            ...(s.hotspots || {}),
          });
        }
        __dbg.sidecar = {
          loadedRoutes: s.loadedRoutes,
          totalRoutes: s.totalRoutes,
          edges: s.edges ? s.edges.route_edges.length : 0,
          hotspots: s.hotspots ? s.hotspots.route_hotspots.length : 0,
          done: s.loadedRoutes >= s.totalRoutes && Boolean(s.edges),
        };
        log(store, 'parquet sidecar update', {
          routes: s.loadedRoutes,
          total: s.totalRoutes,
          edges: s.edges ? s.edges.route_edges.length : 0,
        });
        scheduleSidecarRender();
      },
      onError: (err) => {
        __dbg.sidecarError = String(err);
        log(store, 'parquet sidecar error', String(err));
      },
    });
  };

  const syncFromModel = () => {
    const ci = JSON.stringify(model.get('click_info') || {});
    const rows = JSON.stringify(model.get('selected_rows') || []);
    const cols = JSON.stringify(model.get('selected_cols') || []);
    const sl = JSON.stringify(model.get('matrix_axis_slice') || {});
    if (ci !== linkSnap.ci || rows !== linkSnap.rows || cols !== linkSnap.cols || sl !== linkSnap.sl) {
      linkSnap = { ci, rows, cols, sl };
    }
    log(store, 'syncFromModel start');
    store.stations.set(model.get('stations') || []);
    store.palette_rgb.set(model.get('palette_rgb') || []);
    store.edge_index.set(model.get('edge_index') || {});
    store.click_info.set(model.get('click_info') || {});
    store.selected_rows.set(model.get('selected_rows') || []);
    store.selected_cols.set(model.get('selected_cols') || []);
    store.matrix_axis_slice.set(model.get('matrix_axis_slice') || {});
    store.width.set(model.get('width') || 560);
    store.height.set(model.get('height') || 800);
    store.debug.set(Boolean(model.get('debug')));
    const mixVal = model.get('spatial_mix') || 0;
    store.spatial_mix.set(mixVal);
    slider.value = String(mixVal);
    const cp = model.get('cluster_polygons') || {};
    store.cluster_polygons.set(cp && typeof cp === 'object' ? cp : {});
    const ai = Number(model.get('alpha_index'));
    store.alpha_index.set(Number.isFinite(ai) ? (ai | 0) : 4);
    store.show_neighborhoods.set(Boolean(model.get('show_neighborhoods') ?? true));
    store.show_stations.set(Boolean(model.get('show_stations') ?? true));
    // In sidecar mode the streamed parquet owns routes_payload: the Python
    // traitlet stays empty, and copying it over would wipe the streamed
    // routes on *every* model change (e.g. a clustergram click), killing
    // the route overlays mid-session.
    // (e.g. a clustergram click), killing the overlays mid-session.
    if (!Boolean(store.parquet_url.get())) {
      const rp = model.get('routes_payload') || {};
      store.routes_payload.set(rp && typeof rp === 'object' ? rp : {});
    }
    store.show_routes.set(Boolean(model.get('show_routes') ?? true));
    const pqUrl = String(model.get('parquet_url') || '');
    if (pqUrl !== store.parquet_url.get()) {
      store.parquet_url.set(pqUrl);
      restartParquetSidecar();
    }
    store.basemap_url.set(
      String(model.get('basemap_url') || 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'),
    );
    const bts = Number(model.get('basemap_tile_size'));
    store.basemap_tile_size.set(Number.isFinite(bts) && bts > 0 ? bts | 0 : 256);
    store.basemap_attribution.set(
      String(model.get('basemap_attribution') || '© OpenStreetMap contributors'),
    );
    store.basemap_attribution_url.set(
      String(model.get('basemap_attribution_url') || 'https://www.openstreetmap.org/copyright'),
    );
    log(store, 'syncFromModel done', {
      linkSeq: linkInteractionSeq,
      rows: (store.selected_rows.get() || []).length,
      cols: (store.selected_cols.get() || []).length,
      clickType: (store.click_info.get() || {}).type || null,
    });
    scheduleRender();
  };

  model.on('change:click_info', () => {
    linkInteractionSeq += 1;
    syncFromModel();
  });

  [
    'stations',
    'edge_index',
    'selected_rows',
    'selected_cols',
    'width',
    'height',
    'debug',
    'palette_rgb',
    'matrix_axis_slice',
    'spatial_mix',
    'cluster_polygons',
    'alpha_index',
    'show_neighborhoods',
    'show_stations',
    'routes_payload',
    'show_routes',
    'parquet_url',
    'basemap_url',
    'basemap_tile_size',
    'basemap_attribution',
    'basemap_attribution_url',
  ].forEach((name) => model.on(`change:${name}`, syncFromModel));

  model.on('change:cg_row_names', () => scheduleRender());
  model.on('change:cg_col_names', () => scheduleRender());

  syncFromModel();

  return () => {
    clearTimeout(hoverTimer);
    if (raf) cancelAnimationFrame(raf);
    if (parquetCancel) parquetCancel();
    if (deck) deck.finalize();
  };
}

export default { render };
