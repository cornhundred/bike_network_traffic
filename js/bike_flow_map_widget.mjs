import {
  BitmapLayer,
  Deck,
  FlyToInterpolator,
  PathLayer,
  PolygonLayer,
  ScatterplotLayer,
  TileLayer,
} from 'deck.gl';
import {
  infraTracksFromColumns,
  loadParquetSidecar,
  offsetPath,
  readParquetRows,
} from './parquet_loader.mjs';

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
  // Axis name lists + entities, supplied by the linked Clustergram
  // (widget: cg_row_names/cg_col_names traits; standalone: config.json).
  cg_row_names: Observable([]),
  cg_col_names: Observable([]),
  row_entity: Observable(''),
  col_entity: Observable(''),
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
  hovered_cluster: Observable(null),
  // Pre-computed alpha-shape neighborhoods keyed by cluster_id, sliced by alpha_index.
  // See nbhd.compute_cluster_alpha_shapes for the wire format.
  cluster_polygons: Observable({ levels_miles: [], polygons: [] }),
  alpha_index: Observable(6),
  // Neighborhood layer: cluster_polygons-shaped payloads
  // [{n_clusters, levels_miles, polygons (each entry may carry `members`:
  // the cluster's station names), names}, ...]. The default ships a
  // single granular 260-cluster cut; when non-empty it REPLACES
  // cluster_polygons as the drawn layer (the finest entry wins, there
  // is no resolution slider). Empty = legacy single-resolution behavior.
  nbhd_resolutions: Observable([]),
  show_neighborhoods: Observable(true),
  show_stations: Observable(true),
  // Map-only full-page mode: the widget fills the whole browser viewport
  // (fixed positioning) instead of sitting inside its ipywidgets layout box.
  // Set by the sidecar exporter for demo_map_only.html.
  full_page: Observable(false),
  // Split-view mode: size the widget's root to its ipywidgets container
  // (100% x 100%) instead of the px width/height traitlets, so the map fills
  // whatever viewport-fraction pane the demo page's CSS grid gives it (the
  // celldega-app linked-panels pattern). Set by the sidecar exporter for the
  // linked demo_widget.html split view.
  fill_parent: Observable(false),
  // Floor for the JS auto-fit landing zoom (fitViewState), synced from the
  // Python `fit_zoom_min` traitlet. Default 10 = city-level; Boston's demo
  // pages raise it to ~11.5 for a street-level opening view.
  fit_zoom_min: Observable(10),
  // Optional absolute center override for the auto-fit landing view
  // (fitViewState). 0 = use the station-bounds midpoint. Boston's demo pages
  // set (42.350, -71.078) so Roxbury / the South End are in frame despite
  // the northern suburbs dragging the bounds midpoint to ~42.395.
  fit_center_lat: Observable(0),
  fit_center_lng: Observable(0),
  // Bike-infrastructure snapshot registry (data/<city>/infra/index.json,
  // embedded at page build): {city, latest, snapshots: [{month, file, rows,
  // bytes, source}, ...]}. The topbar "Infra" dropdown lists the months; the
  // selected snapshot streams from <infra_base><file> and draws as gray
  // track-style bookends framing the red routes. Null/empty = no dropdown.
  infra_index: Observable(null),
  infra_month: Observable(''),
  infra_base: Observable(''),
  // Bike-infrastructure display knobs (client-side only, like the other
  // cosmetic multipliers): the Lanes slider scales every kind's alpha
  // (protected is already at full 255 by default), and the three CAPITAL
  // kind-toggle buttons gate the layer groups. Default view: PROTECTED on
  // (thick green), PAINTED on (thin green), GAPS off — the orange layer
  // proposals are opt-in analysis. `gaps` toggles the computed
  // high-traffic-without-infrastructure candidate layer streamed from the
  // month sidecar's candidates.parquet.
  infra_opacity_mult: Observable(1.0),
  infra_show_protected: Observable(true),
  infra_show_painted: Observable(true),
  infra_show_gaps: Observable(false),
  // Client-side visibility toggles for the two rows whose titles are plain
  // labels elsewhere: the Lanes title toggles the infrastructure bookends
  // (gated in buildLayers), the Map title toggles the basemap tiles. Both
  // default on; purely cosmetic, not synced to Python.
  lanes_on: Observable(true),
  basemap_on: Observable(true),
  // [{"path": [[lng,lat],...], "trips": n}, ...] — candidate street runs
  // with no protected/painted bike facility (scripts/export_missing_candidates.py).
  candidates: Observable([]),
  // Proposed new-station locations (scripts/export_station_gaps.py):
  // high-demand 100 m cells >= 400 m from any existing station, drawn
  // as orange outline rings under the GAPS toggle.
  station_gaps: Observable([]),
  // Persistent "pinned" cluster — survives slider changes, cluster-resolution
  // tweaks, mouse leaves. Toggled by clicking an NBHD polygon.
  pinned_cluster: Observable(null),
  // Front-end-only display multipliers driven by topbar sliders. Cosmetic, not
  // synced to Python traitlets — they tweak the visual treatment without
  // changing the semantic state of the map.
  station_size_mult: Observable(1.0),
  // Ride-dot radius multiplier (topbar "Rides" slider, opens at 2x — the
  // default landing size). Purely client-side, like the other cosmetic
  // knobs — it scales REAL_RIDE_DOT_RADIUS_PX without touching the payload
  // or any synced traitlet.
  ride_dot_scale: Observable(2.0),
  // Keep the geographic context present but subdued by default, so the
  // stations, routes, and neighborhoods remain the visual focus.
  basemap_opacity_mult: Observable(0.1),
  nbhd_opacity_mult: Observable(0.65),
  // Per-layer opacity multipliers for the combined toggle+slider rows in the
  // left topbar column (the row title IS the visibility toggle; the slider
  // scales the layer's alpha). routes_opacity_mult scales the red traffic
  // network, station_opacity_mult scales every station fill alpha. Both are
  // client-side cosmetic knobs like the others — default 1.0 = untouched.
  routes_opacity_mult: Observable(1.0),
  station_opacity_mult: Observable(1.0),
  // Street-network route overlays (from routes.RouteData.to_widget_payload
  // or the parquet sidecar stream):
  //   route_paths    — unique [[lng, lat], ...] polylines, one per OD route
  //   route_by_od    — {"origin||dest": pathIndex} lookup (selection highlight)
  //   route_edges    — [{path, volume}] aggregated street-traffic segments
  //   route_hotspots — [{lng, lat, volume}] busy intersections
  //   route_infra    — [{kind, name, left, right}] gray track-bookend
  //                    infrastructure segments (infra snapshot registry)
  // Empty payload = no routes shipped; the street overlays stay hidden.
  routes_payload: Observable({}),
  show_routes: Observable(true),
  // Real-ride playback (rides_payload from Python's rides.build_rides_payload):
  //   {t0, hours, stations, o, d, t, dur} — columnar, start-time-sorted,
  //   `t` in seconds since t0. Every dot is an *actual observed trip* routed
  //   over its pre-computed street polyline; the playback bar (play/pause,
  //   hour scrubber, speed) streams them across the month's hours. (The old
  //   simulated markov swarm — dots drawn from the transition distribution —
  //   was removed; real rides are the only ride layer.)
  // Empty payload hides the playback bar; show_real_rides toggles the dots.
  rides_payload: Observable({}),
  show_real_rides: Observable(false),
  // Per-origin top-K transition probabilities (Python
  // viz.compute_transition_topk): {origin: [[dest, P(dest|origin)], ...]},
  // sorted descending, truncated at k=50. Colors the selection route
  // highlights so a station click shows its strongest *real* routes (with
  // their probability distribution) instead of crow-flies lines. Synced from
  // the `transition_topk` traitlet; empty when the matrix is unavailable.
  transition_topk: Observable({}),
  // Parquet sidecar streaming (parquet_loader.mjs): when non-empty, the
  // widget fetches manifest.json + routes/rides/edges/hotspots parquet over
  // HTTP instead of relying on the embedded JSON payloads above. Decoded row
  // groups land in the routes_payload / rides_payload observables, so the
  // rest of the widget is unchanged. Set via the Python `parquet_url`
  // traitlet (or make_flow_widget(parquet_url=...)). Empty = embedded mode.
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
/** Station names belonging to `clusterId` (for NBHD polygon → dendro-style selection).
 *
 * When the active neighborhood resolution ships explicit `members` (station
 * names per cluster — the multi-resolution payloads do, since their cluster
 * ids don't match the station dots' primary `cluster_id`), those win; the
 * station-scan fallback only applies to the legacy single-resolution layer.
 */
function highlightsForNbhdCluster(clusterId, store, members) {
  if (Array.isArray(members) && members.length) {
    return members.map((n) => String(n)).filter((n) => n.trim());
  }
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

/** The neighborhood payload the NBHD layer draws right now.
 *
 * When the page ships any nbhd_resolutions, the finest entry (largest
 * n_clusters — the 260-cluster cut by default) wins; there is no
 * resolution slider. Otherwise the legacy single-resolution
 * `cluster_polygons`. Returns `{levels_miles, polygons, names, n_clusters?}`.
 */
function activeNbhdPayload(store) {
  const res = store.nbhd_resolutions.get();
  if (Array.isArray(res) && res.length) {
    let finest = res[0];
    for (const entry of res) {
      if (Number(entry && entry.n_clusters) > Number(finest && finest.n_clusters)) {
        finest = entry;
      }
    }
    return finest || res[0];
  }
  return store.cluster_polygons.get() || {};
}

/**
 * station name -> cluster id map for one neighborhood payload, built from
 * the per-cluster `members` lists the Python ladder ships
 * (nbhd.compute_nbhd_resolutions). Empty when the payload carries no
 * members (legacy single-resolution layer) — callers then fall back to the
 * stations' primary `cluster_id`. Used to color real-ride dots by the
 * origin's neighborhood at the active (finest) cut: a station
 * missing from the map is simply not in any polygon cluster at this
 * resolution (too few members / degenerate shape) and reads as the
 * unknown-cluster gray.
 */
function stationClusterMapForNbhd(payload) {
  const map = new Map();
  if (!payload || !Array.isArray(payload.polygons)) return map;
  for (const cluster of payload.polygons) {
    const cid = Number(cluster.cluster_id) | 0;
    if (cid <= 0 || !Array.isArray(cluster.members)) continue;
    for (const name of cluster.members) map.set(String(name), cid);
  }
  return map;
}

/**
 * Ask the Clustergram for a normal row-axis + col-axis slice (same station on both axes).
 */
function pushRowColMatrixSliceRequest(emit, rowIndex, colIndex) {
  if (typeof emit !== 'function') return;
  const req_id =
    typeof crypto !== 'undefined' && crypto.randomUUID
      ? crypto.randomUUID()
      : `r${Date.now()}-${Math.random().toString(16).slice(2)}`;
  emit('matrix_slice_request_out', {});
  emit('matrix_slice_request_out', {
    req_id,
    op: 'row_col',
    row_index: Number(rowIndex),
    col_index: Number(colIndex),
    max_entries: MAP_STATION_SLICE_TOP_K,
  });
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

// Idle station dots sit at ~half opacity so the animated ride dots (the
// moving layer) visually dominate the static context; hover/selection
// emphasis paths below deliberately keep full opacity.
const STATION_IDLE_ALPHA = 114;

function clusterFillColor(clusterId, paletteRgb) {
  return clusterFillWithAlpha(clusterId, STATION_IDLE_ALPHA, paletteRgb);
}

/** Red/blue out-vs-in pair for the separate direction circles drawn over
 * a focused station's neighbors (no blending: each direction gets its
 * own transparent circle, sized by its share of rides). */
const FLOW_OUT_RGB = [255, 70, 70];
const FLOW_IN_RGB = [70, 150, 255];

// ---------------------------------------------------------------------------
// OD route keys.
// ---------------------------------------------------------------------------

// Must match OD_KEY_SEP in bike_network_traffic/routes.py (and the
// "origin||dest" keys built by js/parquet_loader.mjs).
const OD_KEY_SEP = '||';

// ---------------------------------------------------------------------------
// Real-ride playback constants. Dot visibility lifetimes, in real seconds.
// Semi-accurate timing: a dot's on-screen traversal time is proportional to
// its ride's real duration (Python clamps payload durations to [1 min, 2 h])
// — REAL_RIDE_LIFE_S_PER_HOUR on-screen seconds per simulated hour, divided
// by playback speed so pool density stays ~constant across speeds — then
// clamped so short rides stay legible and 2 h rentals don't dominate the
// screen. Within the clamp band the on-screen speed (polyline length /
// lifetime) is therefore proportional to the rider's real average speed. At
// month playback speeds (1 h/s) a 15-minute ride would sweep in ~0.25 s,
// hence the floor. There is no pool cap — every in-flight ride is drawn, so
// on-screen density is the month's true concurrent traffic; the pool is
// self-limiting because dots expire after their lifetime.
// REAL_RIDE_MAX_DUR_SECS bounds the backward scan used to re-seed in-flight
// rides on scrub.
// ---------------------------------------------------------------------------
const REAL_RIDE_LIFE_S_PER_HOUR = 16;
const REAL_RIDE_LIFE_FLOOR_S = 1.5;
const REAL_RIDE_LIFE_MAX_S = 20;
// Global playback-rate scale. The speed selector/parent broadcast a *label*
// (1x, 2x, ...); the effective simulated rate is label * this scale. Set to
// 0.25 so the default "1x" button runs at half the previous default pace (the
// user found the bikes too chaotic and wanted a 2x-slower default to help the
// view scale as the network grows). Because dot lifetimes divide by the same
// effective speed, pool density stays constant while each dot sweeps its
// polyline at the slower speed; the old pace is still reachable via 2x.
const REAL_RIDE_PLAYBACK_SCALE = 0.25;
// No pool cap: every ride that is in flight at the current playhead is spawned
// and drawn, so the on-screen density is the true concurrent traffic of the
// month (NYC peaks at ~49k simultaneous rides — see the scale table in
// engineering.html §12). The pool is self-limiting: dots expire after their
// (duration-proportional, clamped) lifetime, so the live count is bounded by
// the data itself, not by an artificial ceiling. (A future GPU-resident path
// could lift the per-frame CPU cost of aging tens of thousands of dots — see
// engineering.html §14.)
const REAL_RIDE_MAX_DUR_SECS = 7200;
// How many in-flight rides to re-seed when scrubbing to a new playhead. The
// backward scan is bounded by REAL_RIDE_MAX_DUR_SECS (Python clamps durations
// to <= 2 h), so this is only a safety valve against pathological payloads —
// set high enough that real scrubbing never truncates.
const REAL_RIDE_SEED_CAP = 1e9;
// Zoom-gated dot visibility: the dots are meant to be watched at the default
// city-level view, so they reach full strength at/above REAL_RIDE_DOT_ZOOM_IN
// (fitViewState lands large cities at zoom ~10). They fade out only when the
// user zooms well below city level (REAL_RIDE_DOT_ZOOM_OUT), where thousands
// of dots would turn the red street-traffic overlay into mush. Below
// REAL_RIDE_DOT_ZOOM_OUT the layer isn't drawn at all (the pool keeps aging,
// so zooming back in reveals the mid-flight rides).
const REAL_RIDE_DOT_ZOOM_OUT = 8.5;
const REAL_RIDE_DOT_ZOOM_IN = 10.0;
// Base ride-dot radius in pixels. Scaled live by the topbar "Rides" slider
// (a pure client-side store knob, not a synced traitlet) so users can shrink
// the dots to a finer grain or fatten them into a denser swarm.
const REAL_RIDE_DOT_RADIUS_PX = 1.7;
// Rides rebuild at ~30fps instead of every rAF: dot positions derive from
// wall-clock age (bornMs/lifeMs), so skipping alternate frames costs no
// drift — it just halves the per-frame CPU work (pool aging + deck.gl
// accessor re-runs + a forced full redraw) at the slower default speed,
// where dots move slowly enough that 30fps reads as smooth. At 4x label
// speed the same throttle still looks fine; only the layer refreshes less
// often, never the motion model.
const REAL_RIDE_FRAME_INTERVAL_MS = 33;

// ---------------------------------------------------------------------------
// Street-network route geometry for ride playback (routes_payload from
// Python's RouteData). Each unique OD polyline is arc-length parameterized
// once (cumulative distance table) so a ride at progress t is placed with a
// binary search + one lerp. Rides only ever follow street polylines — an OD
// pair without one simply doesn't spawn (no crow-flight fallbacks).
// ---------------------------------------------------------------------------

/**
 * Lateral "keep right" offset for directed route polylines. Shifts every
 * vertex to the right of its local travel direction by `ROUTE_SIDE_OFFSET_M`
 * meters, so opposing OD flows (A->B vs B->A) separate onto opposite sides of
 * a shared street instead of drawing on top of each other — directionality
 * becomes readable at street-level zoom. Computed in a local equirectangular
 * metric frame (meters-per-degree scaled by cos(lat)) and converted back to
 * [lng, lat]; each vertex uses the averaged incoming/outgoing unit direction
 * so the polyline stays connected through corners. Returns the input unchanged
 * when it is too short or the offset is non-positive. Pure (no mutation), so
 * the source payload's route_paths are left intact.
 */
const ROUTE_SIDE_OFFSET_M = 10;

function offsetPathRight(coords, meters) {
  if (!Array.isArray(coords) || coords.length < 2 || !(meters > 0)) return coords;
  const M_PER_DEG = 111320; // meters per degree of latitude (approx, spherical)
  const n = coords.length;
  const out = new Array(n);
  for (let i = 0; i < n; i += 1) {
    const lng = coords[i][0];
    const lat = coords[i][1];
    const cosLat = Math.cos((lat * Math.PI) / 180) || 1;
    // Unit travel direction (east, north), averaged over the adjacent segments.
    let ex = 0;
    let ey = 0;
    if (i > 0) {
      const dx = (lng - coords[i - 1][0]) * M_PER_DEG * cosLat;
      const dy = (lat - coords[i - 1][1]) * M_PER_DEG;
      const len = Math.hypot(dx, dy);
      if (len > 0) {
        ex += dx / len;
        ey += dy / len;
      }
    }
    if (i < n - 1) {
      const dx = (coords[i + 1][0] - lng) * M_PER_DEG * cosLat;
      const dy = (coords[i + 1][1] - lat) * M_PER_DEG;
      const len = Math.hypot(dx, dy);
      if (len > 0) {
        ex += dx / len;
        ey += dy / len;
      }
    }
    const elen = Math.hypot(ex, ey);
    if (elen === 0) {
      out[i] = [lng, lat];
      continue;
    }
    ex /= elen;
    ey /= elen;
    // Right of travel (east, north) is (north, -east) = (ey, -ex); convert the
    // meter offset back to degrees of longitude / latitude.
    out[i] = [
      lng + (meters * ey) / (M_PER_DEG * cosLat),
      lat - (meters * ex) / M_PER_DEG,
    ];
  }
  return out;
}

const routeGeomCache = new WeakMap();

/** Build (and memoize per payload object) the OD -> path geometry lookup.
 *
 * Geometry tables (offset polylines + arc-length `cum` arrays) are built
 * lazily, one OD at a time on first spawn, instead of eagerly for every
 * path up front: NYC ships ~78k OD paths, and offsetting + cumulating all
 * of them in one synchronous burst was the main load-time jank. Spreading
 * the work across spawns (most ODs never spawn in a given session) keeps
 * the first frame fast, and the per-OD cache makes repeat spawns free.
 *
 * The memo is incremental on purpose: the parquet sidecar loader grows
 * ``route_paths`` / ``route_by_od`` **in place** as row groups stream in,
 * so a plain identity cache would go stale — rides would only ever see the
 * first row group until the payload object is replaced. We therefore
 * re-index the (cheap) key->path-index map whenever the path count
 * changes; already-built geometry stays cached.
 */
function routeGeomFor(payload) {
  if (!payload || typeof payload !== 'object') return null;
  const pathsRaw = payload.route_paths;
  const byOdRaw = payload.route_by_od;
  if (!Array.isArray(pathsRaw) || !pathsRaw.length || !byOdRaw || !Object.keys(byOdRaw).length) {
    return null;
  }
  let geom = routeGeomCache.get(payload);
  if (!geom) {
    geom = { pathsRaw, byOdRaw, keyToIdx: new Map(), pathByIdx: new Map(), indexedCount: -1 };
    routeGeomCache.set(payload, geom);
  }
  if (geom.indexedCount !== pathsRaw.length) {
    geom.pathsRaw = pathsRaw;
    geom.byOdRaw = byOdRaw;
    geom.keyToIdx = new Map(Object.entries(byOdRaw));
    geom.indexedCount = pathsRaw.length;
  }
  // Build one OD's arc-length table on demand; null when the index is bad.
  geom.pathFor = (key) => {
    const idx = geom.keyToIdx.get(key);
    if (idx === undefined || idx >= geom.pathsRaw.length) return null;
    let path = geom.pathByIdx.get(idx);
    if (!path) {
      const coords = offsetPathRight(geom.pathsRaw[idx], ROUTE_SIDE_OFFSET_M);
      const cum = [0];
      let total = 0;
      for (let j = 1; j < coords.length; j += 1) {
        const dx = coords[j][0] - coords[j - 1][0];
        const dy = coords[j][1] - coords[j - 1][1];
        total += Math.sqrt(dx * dx + dy * dy);
        cum.push(total);
      }
      path = { coords, cum, total: total || 1e-9 };
      geom.pathByIdx.set(idx, path);
    }
    return path;
  };
  return geom;
}

/** Look up the street polyline for an OD pair; null when none shipped. */
function routeForOd(routeGeom, from, to) {
  if (!routeGeom || !from || !to) return null;
  return routeGeom.pathFor(`${from}${OD_KEY_SEP}${to}`) || null;
}

// ---------------------------------------------------------------------------
// Street-segment ride filtering (road click -> only rides using that street)
// ---------------------------------------------------------------------------

/** Point-to-segment distance in meters (local equirectangular approx). */
function pointSegDistM(px, py, ax, ay, bx, by, cosLat) {
  const vx = (bx - ax) * cosLat;
  const vy = by - ay;
  const wx = (px - ax) * cosLat;
  const wy = py - ay;
  const len2 = vx * vx + vy * vy;
  let t = len2 > 0 ? (wx * vx + wy * vy) / len2 : 0;
  t = Math.max(0, Math.min(1, t));
  const dx = wx - t * vx;
  const dy = wy - t * vy;
  return Math.hypot(dx, dy) * 111320;
}

// Cache of street -> OD-key sets, keyed by routeGeom identity (the
// sidecar loader grows route_paths in place; the geom object itself is
// stable per payload, and its indexedCount guards the key map).
const streetODCache = new WeakMap();

/**
 * OD keys whose estimated street route passes through any segment
 * named `streetName` (within STREET_MATCH_TOL_M of a segment edge).
 * This is what a road-segment click filters the ride player by: only
 * trips whose street route actually uses that street animate.
 */
const STREET_MATCH_TOL_M = 30;
function odKeysUsingStreet(routeGeom, edges, streetName) {
  if (!routeGeom || !Array.isArray(edges) || !streetName) return new Set();
  let byStreet = streetODCache.get(routeGeom);
  if (!byStreet) {
    byStreet = new Map();
    streetODCache.set(routeGeom, byStreet);
  }
  if (byStreet.has(streetName)) return byStreet.get(streetName);
  const segPaths = edges.filter(
    (e) => String((e && e.street) || '').trim() === streetName && Array.isArray(e.path) && e.path.length > 1,
  );
  const result = new Set();
  if (segPaths.length) {
    // Grid-hash segment edges by midpoint so each OD vertex only tests
    // nearby edges (cell ~33 m, covering the tolerance with 3x3 lookup).
    const CELL = 0.0003;
    const grid = new Map();
    for (const sp of segPaths) {
      for (let j = 1; j < sp.length; j += 1) {
        const mx = (sp[j - 1][0] + sp[j][0]) / 2;
        const my = (sp[j - 1][1] + sp[j][1]) / 2;
        const key = `${Math.floor(mx / CELL)},${Math.floor(my / CELL)}`;
        if (!grid.has(key)) grid.set(key, []);
        grid.get(key).push([sp[j - 1], sp[j]]);
      }
    }
    for (const [key, idx] of routeGeom.keyToIdx) {
      const coords = routeGeom.pathsRaw[idx];
      if (!Array.isArray(coords) || coords.length < 2) continue;
      let hit = false;
      for (let vi = 0; vi < coords.length && !hit; vi += 1) {
        const [px, py] = coords[vi];
        const cx = Math.floor(px / CELL);
        const cy = Math.floor(py / CELL);
        const cosLat = Math.cos((py * Math.PI) / 180) || 1;
        for (let gx = cx - 1; gx <= cx + 1 && !hit; gx += 1) {
          for (let gy = cy - 1; gy <= cy + 1 && !hit; gy += 1) {
            for (const [a, b] of grid.get(`${gx},${gy}`) || []) {
              if (pointSegDistM(px, py, a[0], a[1], b[0], b[1], cosLat) <= STREET_MATCH_TOL_M) {
                hit = true;
                break;
              }
            }
          }
        }
      }
      if (hit) result.add(key);
    }
  }
  byStreet.set(streetName, result);
  return result;
}

/** Position at normalized progress t ∈ [0, 1] along an arc-length path. */
function positionAlongPath(path, t) {
  const { coords, cum, total } = path;
  const target = Math.max(0, Math.min(1, t)) * total;
  let lo = 0;
  let hi = cum.length - 1;
  while (lo < hi - 1) {
    const mid = (lo + hi) >> 1;
    if (cum[mid] <= target) lo = mid;
    else hi = mid;
  }
  const segLen = cum[hi] - cum[lo] || 1e-9;
  const f = (target - cum[lo]) / segLen;
  const a = coords[lo];
  const b = coords[hi];
  return [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f];
}

/**
 * Position at progress `t`, resuming from `dot.seg` (the segment the dot
 * was last on) instead of binary-searching from scratch. Dots move
 * monotonically forward along their polyline, so a typical frame advances
 * 0-2 segments — this turns the per-frame O(pool × log n) binary searches
 * into O(pool × segments-per-frame). The backward walk is only a safety
 * net for scrub backdating; `dot.seg` is the `lo` segment of
 * `positionAlongPath`'s search.
 */
function advanceAlongPath(path, t, dot) {
  const { coords, cum, total } = path;
  const target = Math.max(0, Math.min(1, t)) * total;
  let seg = dot.seg || 0;
  if (seg < 0 || seg >= cum.length - 1) seg = 0;
  while (seg < cum.length - 2 && cum[seg + 1] <= target) seg += 1;
  while (seg > 0 && cum[seg] > target) seg -= 1;
  dot.seg = seg;
  const hi = seg + 1;
  const segLen = cum[hi] - cum[seg] || 1e-9;
  const f = (target - cum[seg]) / segLen;
  const a = coords[seg];
  const b = coords[hi];
  return [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f];
}

/** Upper bound index for an ascending array: first index where arr[i] > x. */
function upperBoundSorted(arr, x) {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (arr[mid] <= x) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/**
 * Where to open the playhead for a freshly-loaded rides payload.
 *
 * Some months begin with a near-empty head — a partial first day where the
 * first ~10 simulated hours hold a single ride (Boston 2026-03: ride #1 at
 * t=532s, ride #2 not until t=34989s). Starting playback at t=0 then renders
 * an empty map for the first ~10-20 real seconds, which reads as "rides are
 * broken". This walks the start-time-sorted `t` array in 1-hour windows and
 * returns the start of the first window carrying real traffic, so playback
 * opens on visible dots. Returns 0 when the month is dense from the start (or
 * the payload is too small to judge), so nothing is skipped in that case.
 */
function initialPlayheadT(p) {
  const t = p && p.t;
  if (!Array.isArray(t) || t.length < 2) return 0;
  const HOUR = 3600;
  const DAY = 86400;
  // An order of magnitude above an empty head (0-1 rides/hour) and far below
  // a typical busy hour (hundreds), so it trips only on a genuinely sparse
  // stretch rather than ordinary overnight lows.
  const MIN_RIDES_PER_HOUR = 25;
  // Prefer 06:00 wall clock on the first day whose 06:00-09:00 window
  // carries real traffic, so playback opens on the morning-commute ramp.
  // `t` is seconds since `t0`, and t0 is NOT at midnight (Boston 13:00,
  // Chicago 23:00, ...) — so the wall-clock hour must be anchored against
  // the ABSOLUTE origin p.t0, not the relative t values.
  const t0abs = Math.round(Number(p && p.t0)) || 0;
  const baseDay = Math.floor(t0abs / DAY) * DAY;
  for (let day = 0; day < 12; day++) {
    const sixRel = baseDay + day * DAY + 6 * HOUR - t0abs;
    if (sixRel < 0) continue; // that 6am is before the data starts
    const i = upperBoundSorted(t, sixRel - 1); // first ride at/after 6am
    const j = upperBoundSorted(t, sixRel + 3 * HOUR);
    if (j - i >= MIN_RIDES_PER_HOUR * 3) return sixRel;
  }
  // No qualifying 6am in the first days: fall back to the first window that
  // escapes the sparse head, so playback still opens on visible dots.
  const n = t.length;
  let i = 0;
  while (i < n) {
    const j = upperBoundSorted(t, t[i] + HOUR);
    if (j - i >= MIN_RIDES_PER_HOUR) return t[i];
    i = j;
    if (i >= n) break;
  }
  return 0;
}

/**
 * Wall-clock label for a playback epoch-second. Python builds `t0` from
 * naive vendor timestamps, so formatting as UTC reproduces the original
 * local wall clock, shown in 12-hour AM/PM ("03-08 02:00 PM").
 */
function fmtPlayerTime(epochSec) {
  const d = new Date(epochSec * 1000);
  const p2 = (x) => String(x).padStart(2, '0');
  const h24 = d.getUTCHours();
  const h12 = h24 % 12 || 12;
  return `${p2(d.getUTCMonth() + 1)}-${p2(d.getUTCDate())} ${p2(h12)}:${p2(d.getUTCMinutes())} ${h24 < 12 ? 'AM' : 'PM'}`;
}

/**
 * Selection kinds that select *multiple* stations at once (a neighborhood
 * polygon, a dendrogram branch, or a category band). Per the selection rule,
 * these do NOT draw route polylines — they instead filter the real-ride player
 * to trips touching the set in either direction (inbound or outbound). The
 * single-station ('station') and single-route ('mat_cell') kinds keep their
 * route highlights.
 */
const MULTI_STATION_KINDS = new Set(['col_dendro', 'row_dendro', 'cat_value', 'nbhd_cluster']);
function isMultiStationSelection(kind) {
  return MULTI_STATION_KINDS.has(kind);
}

/**
 * Derive a real-ride origin/destination filter from the current selection.
 *
 * Single station  -> trips starting at it (origins). Single matrix cell -> the
 * exact OD pair. Street -> null (no station set; the street polyline glows).
 * Multi-station (neighborhood / dendrogram / category) -> a `touch` filter:
 * keep trips whose origin OR destination is in the set, so you see both the
 * rides leaving and the rides arriving at that neighborhood. Returns `null`
 * for ambient mode (no selection).
 */
function realRideFilterForSelection(store, routeGeom, edges) {
  const kind = store.selection_kind.get();
  if (!kind) return null;
  const hl = (store.highlights.get() || []).filter(Boolean).map((n) => String(n).trim());
  if (kind === 'station') {
    const focus = String(store.focus.get() || '').trim();
    return focus ? { origins: new Set([focus]), dests: null } : null;
  }
  if (kind === 'street') {
    // Street selection (Clustergram row or road-segment click): only
    // trips whose estimated street route uses this street animate.
    // Falls back to ambient playback when the OD set can't be built.
    const street = hl[0] || '';
    if (!street || !routeGeom || !Array.isArray(edges)) return null;
    const streetODs = odKeysUsingStreet(routeGeom, edges, street);
    return streetODs.size ? { street, streetODs } : null;
  }
  if (isMultiStationSelection(kind)) {
    // Neighborhood / dendrogram / category: filter to trips touching the set
    // in either direction, and suppress the route polylines (see buildLayers).
    return hl.length ? { touch: new Set(hl) } : null;
  }
  if (!hl.length) return null;
  if (kind === 'mat_cell' && hl.length >= 2) {
    // Matrix-cell click: highlights are [origin, dest] — exact OD pair.
    return { origins: new Set([hl[0]]), dests: new Set([hl[1]]) };
  }
  // Fallback for any other single-set kind: selected stations are origins.
  return { origins: new Set(hl), dests: null };
}

/** Stable string signature of a real-ride filter, for change detection. */
function realFilterSig(f) {
  if (!f) return '';
  if (f.streetODs) return `street:${f.street}:${f.streetODs.size}`;
  if (f.touch) return `touch:${Array.from(f.touch).sort().join(',')}`;
  const o = f.origins ? Array.from(f.origins).sort().join(',') : '*';
  const d = f.dests ? Array.from(f.dests).sort().join(',') : '*';
  return `${o}=>${d}`;
}

/** True when the payload has the full rides wire shape (t/o/d/hours). */
function isValidRidesPayload(p) {
  return (
    Boolean(p) &&
    Array.isArray(p.t) && p.t.length > 0 &&
    Array.isArray(p.o) && p.o.length === p.t.length &&
    Array.isArray(p.d) && p.d.length === p.t.length &&
    Number(p.hours) > 0
  );
}

// ---------------------------------------------------------------------------
// Street-traffic overlays (route_edges / route_hotspots from the Python
// RouteData payload). Every segment is drawn red; busier corridors get
// higher opacity (sqrt-scaled, so drawn intensity tracks trip volume) and a
// slightly heavier stroke — all widths in pixels and kept thin, so zooming
// out reads as a fine network instead of merged blobs.
// ---------------------------------------------------------------------------

const ROUTE_RED_RGB = [211, 47, 47];

/** Aggregated per-street bike volume as red polylines; opacity = volume.
 * Pickable so road segments can be hovered (street name + monthly ride
 * count via the Deck getTooltip) and clicked (filters the ride player
 * to trips using that street). */
function makeRouteTrafficLayer(payload, geoAlpha, onClick) {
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
    pickable: true,
    // Thin strokes are hard to hit: widen the pick tolerance so a
    // road segment is a comfortable hover/click target.
    pickableRadius: 10,
    onClick: (info) => {
      if (info.object && typeof onClick === 'function') onClick(info.object);
    },
    widthUnits: 'pixels',
    widthMinPixels: 1,
    widthMaxPixels: 5,
    getPath: (d) => d.path,
    // Thicker strokes than the old 1-3.5px range so the volume-coded red
    // network reads at a glance; volume still differentiates within the range.
    getWidth: (d) => 1.6 + 3.2 * Math.sqrt((Number(d.volume) || 0) * invVmax),
    getColor: (d) => {
      const a = Math.round((36 + 195 * Math.sqrt((Number(d.volume) || 0) * invVmax)) * fade);
      return [ROUTE_RED_RGB[0], ROUTE_RED_RGB[1], ROUTE_RED_RGB[2], a];
    },
  });
}

// ---------------------------------------------------------------------------
// Mapped bike infrastructure (route_infra from the infra snapshot registry):
// drawn as *track-style bookends* — two parallel lines offset to either side
// of each OSM way's centerline (see infraTracksFromColumns), so the corridor
// frames the red traffic routes instead of painting over them.
// PROTECTED (physically separated) draws in bike-lane green at full opacity,
// thickest; PAINTED kinds (painted lanes, contraflow, sharrows, paths) draw
// in lighter, thinner greens — the whole mapped network reads as the "green"
// that the orange GAPS layer proposes extending. The Lanes slider scales every
// alpha; the CAPITAL kind buttons gate the two groups. Kept thin enough that
// the volume-coded red routes stay the primary signal.
// ---------------------------------------------------------------------------

const INFRA_STYLES = {
  protected: { rgb: [34, 150, 63], alpha: 255, width: 2.1 },
  lane: { rgb: [96, 160, 84], alpha: 185, width: 1.4 },
  contraflow: { rgb: [96, 160, 84], alpha: 150, width: 1.2 },
  path: { rgb: [130, 168, 118], alpha: 110, width: 1.3 },
  shared: { rgb: [150, 182, 140], alpha: 85, width: 1.1 },
};

// The two CAPITAL-button groups: everything not physically separated counts
// as "painted" for toggling purposes (sharrows + paths included — they're
// the "marked but not protected" remainder).
const infraGroupOf = (kind) => (kind === 'protected' ? 'protected' : 'painted');

/** Track bookends: two datums per segment, thick green protected / thin green painted. */
function makeInfraLayer(payload, opacityMult, show) {
  const tracks = payload && payload.route_infra;
  if (!Array.isArray(tracks) || !tracks.length) return null;
  const mult = Math.max(0, Number(opacityMult) || 0);
  if (mult <= 0) return null;
  const showProtected = !show || show.protected !== false;
  const showPainted = !show || show.painted !== false;
  const data = [];
  for (const t of tracks) {
    const group = infraGroupOf(t.kind);
    if (group === 'protected' ? !showProtected : !showPainted) continue;
    if (Array.isArray(t.left) && t.left.length >= 2) data.push({ path: t.left, kind: t.kind });
    if (Array.isArray(t.right) && t.right.length >= 2) data.push({ path: t.right, kind: t.kind });
  }
  if (!data.length) return null;
  return new PathLayer({
    id: 'bike-infra',
    data,
    pickable: false,
    widthUnits: 'pixels',
    widthMinPixels: 1,
    widthMaxPixels: 5,
    getPath: (d) => d.path,
    getWidth: (d) => (INFRA_STYLES[d.kind] || INFRA_STYLES.path).width,
    getColor: (d) => {
      const s = INFRA_STYLES[d.kind] || INFRA_STYLES.path;
      return [s.rgb[0], s.rgb[1], s.rgb[2], Math.min(255, Math.round(s.alpha * mult))];
    },
  });
}

/**
 * "Gaps in the bike-lane network" candidates: bright-orange runs of
 * high-traffic street with no protected/painted facility nearby (computed
 * offline by scripts/export_missing_candidates.py, streamed from
 * candidates.parquet). Orange is the complement of the bike-lane green, so
 * the layer reads as "where the green should go". Drawn as *track-style
 * bookends* — the same two-parallel-offset-lines treatment the PROTECTED /
 * PAINTED infrastructure uses (offsetPath at ±GAP_TRACK_OFFSET_M from the
 * street centerline) — so a gap reads as "the corridor the green belongs
 * in" instead of a fat stroke over the traffic. Gap SEVERITY is encoded in
 * both thickness and opacity, each scaled by sqrt(trips / maxTrips): a
 * quiet gap draws thin and faint, the busiest corridor draws thick and
 * fully opaque — so the layer reads as a traffic-weighted proposal map at
 * a glance (same sqrt weighting the red traffic network uses).
 */
const GAP_TRACK_OFFSET_M = 8;
function makeCandidateLayer(cands) {
  if (!Array.isArray(cands) || !cands.length) return null;
  let maxTrips = 1;
  for (const c of cands) maxTrips = Math.max(maxTrips, Number(c.trips) || 1);
  const data = [];
  for (const c of cands) {
    if (!Array.isArray(c.path) || c.path.length < 2) continue;
    const trips = Number(c.trips) || 1;
    const left = offsetPath(c.path, GAP_TRACK_OFFSET_M, +1);
    const right = offsetPath(c.path, GAP_TRACK_OFFSET_M, -1);
    if (left && left.length >= 2) data.push({ path: left, trips });
    if (right && right.length >= 2) data.push({ path: right, trips });
  }
  if (!data.length) return null;
  // Severity weight in [0, 1]: sqrt so mid-traffic gaps stay visible
  // instead of collapsing toward the quiet end of the scale.
  const weight = (d) => Math.sqrt((Number(d.trips) || 1) / maxTrips);
  return new PathLayer({
    id: 'bike-gaps',
    data,
    pickable: false,
    widthUnits: 'pixels',
    widthMinPixels: 1.5,
    widthMaxPixels: 6,
    getPath: (d) => d.path,
    getWidth: (d) => 1.8 + 3.2 * weight(d),
    getColor: (d) => [255, 122, 0, Math.round(110 + 145 * weight(d))],
  });
}

/**
 * Proposed new-station locations: orange outline rings (hollow
 * ScatterplotLayer, same orange as the GAPS lane proposals) at
 * high-demand cells >= 400 m from any existing station, computed
 * offline by scripts/export_station_gaps.py from the month's routed
 * demand. Drawn under the same GAPS toggle as the lane proposals —
 * a proposal, not a siting decision (see engineering notes §11b).
 */
function makeStationGapLayer(gaps) {
  if (!Array.isArray(gaps) || !gaps.length) return null;
  const data = gaps.filter(
    (g) => Number.isFinite(Number(g.lng)) && Number.isFinite(Number(g.lat)),
  );
  if (!data.length) return null;
  return new ScatterplotLayer({
    id: 'bike-station-gaps',
    data,
    pickable: false,
    filled: false,
    stroked: true,
    radiusUnits: 'meters',
    radiusMinPixels: 4,
    radiusMaxPixels: 24,
    getPosition: (d) => [Number(d.lng), Number(d.lat)],
    getRadius: () => 80,
    getLineColor: () => [255, 122, 0, 255],
    getLineWidth: () => 3,
    lineWidthUnits: 'pixels',
    lineWidthMinPixels: 2,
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
      ? { origins: new Set([f]), destinations: null, exact: false, streets: null, focus: f }
      : { origins: null, destinations: null, exact: false, streets: null };
  }
  return hl.length
    ? { origins: new Set(hl), destinations: null, exact: false, streets: null }
    : { origins: null, destinations: null, exact: false, streets: null };
}

// ---------------------------------------------------------------------------
// Transition-probability helpers (wire format from Python
// viz.compute_transition_topk: {origin: [[dest, P(dest|origin)], ...]}).
// ---------------------------------------------------------------------------

/** Max highlight rows drawn for one selection (dendrogram-click safety cap). */
const MAX_HIGHLIGHT_ROWS = 1500;

/** Doppler direction colors for the selection route highlight: outbound rides
 * recede from the selection (redshift -> red), inbound rides approach it
 * (blueshift -> blue). Intensity within each hue tracks ride volume, echoing
 * the always-on red street layer's "more rides = more red". `NEUTRAL` is the
 * fallback for direction-less rows (street-matrix selections, no-prob rows) —
 * black, so the highlight reads clearly against the light basemap. */
const DIR_RGB_OUT = [227, 30, 36];
const DIR_RGB_IN = [0, 122, 255];
const DIR_RGB_NEUTRAL = [0, 0, 0];

/** Memoized origin -> Map(dest -> P) index of transition_topk (per-OD
 * probability lookups for dendrogram-style selections). */
let _topkMapCache = { src: null, map: null };
function topkMap(topk) {
  if (_topkMapCache.src === topk) return _topkMapCache.map;
  const map = new Map();
  for (const [origin, pairs] of Object.entries(topk || {})) {
    const inner = new Map();
    for (const pr of pairs || []) inner.set(String(pr[0]), Number(pr[1]) || 0);
    map.set(origin, inner);
  }
  _topkMapCache = { src: topk, map };
  return map;
}

/** Memoized dest -> [[origin, P], ...] index — the transpose of topkMap, so
 * a station click can also show the real routes flowing *into* it (each
 * colored by P(station | origin) from that origin's distribution). */
let _topkDestCache = { src: null, map: null };
function topkDestIndex(topk) {
  if (_topkDestCache.src === topk) return _topkDestCache.map;
  const map = new Map();
  for (const [origin, pairs] of Object.entries(topk || {})) {
    for (const pr of pairs || []) {
      const dest = String(pr[0]);
      let arr = map.get(dest);
      if (!arr) map.set(dest, (arr = []));
      arr.push([origin, Number(pr[1]) || 0]);
    }
  }
  _topkDestCache = { src: topk, map };
  return map;
}

/** In/out edge list for one station from transition_topk — the map-only
 * equivalent of the Clustergram's row/col slice response (same wire shape
 * getLinkedWeights consumes): outbound = top-K destinations of the focus,
 * inbound = top-K origins whose distribution lists the focus, each capped
 * at MAP_STATION_SLICE_TOP_K and sorted by weight so the cap keeps the
 * strongest flows. */
function topkEdgesForStation(topk, name) {
  const edges = [];
  const cap = (entries) =>
    (entries || [])
      .map((e) => [String(e[0]), Number(e[1]) || 0])
      .sort((a, b) => b[1] - a[1])
      .slice(0, MAP_STATION_SLICE_TOP_K);
  for (const [dest, p] of cap(topk && topk[name])) {
    edges.push({ source_name: name, target_name: dest, direction: 'out', weight: p });
  }
  for (const [origin, p] of cap(topkDestIndex(topk).get(name))) {
    edges.push({ source_name: origin, target_name: name, direction: 'in', weight: p });
  }
  return edges;
}

/**
 * OD rows from routes_payload.route_by_od matching `routeHighlight`, each
 * paired with its shared polyline and (when `topk` provides them) the
 * transition probability of that OD:
 *   station (with transition_topk) -> the station's strongest *real* routes
 *       only: outgoing top-K destinations (topk[focus]) plus the incoming
 *       routes of every origin whose top-K lists the focus, each weighted by
 *       P(dest|origin). This is the station-click filter: real routes with
 *       the clustergram's probability distribution, replacing both the
 *       crow-flies lines and the "every OD touching the station" flood.
 *   dendrogram / category / NBHD (with transition_topk) -> the group's top-K
 *       real routes per station instead of every OD touching the set:
 *       origin sets (col_dendro / cat_value / nbhd_cluster) give the group's
 *       *from* routes, destination sets (row_dendro) give the group's *to*
 *       routes — the direction follows the axis the branch was cut on.
 *   exact  -> origin AND destination in the sets (single matrix-cell route)
 *   else (no topk) -> origin in origins OR destination in destinations;
 *       probability looked up per OD when available, null otherwise.
 * One row per matching OD key.
 */
function computeHighlightRows(payload, routeHighlight, topk) {
  const { origins, destinations, exact, streets, focus } = routeHighlight || {};
  const hasTopk = Boolean(topk) && Object.keys(topk).length > 0;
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
      if (Array.isArray(e.path) && e.path.length > 1) rows.push({ od: s, path: e.path, p: null });
    }
    return rows;
  }
  const byOd = payload && payload.route_by_od;
  const paths = payload && payload.route_paths;
  if (!byOd || !Array.isArray(paths)) return [];

  // Shared row builder for the topk-driven paths: resolve an OD key to its
  // (right-side-offset) polyline, skipping unroutable pairs and duplicates.
  // `dir` tags the Doppler direction: 'out' (red) / 'in' (blue) / null.
  const seenKeys = new Set();
  const addTopkRow = (rows, o, d, w, dir) => {
    const key = `${o}${OD_KEY_SEP}${d}`;
    if (seenKeys.has(key)) return;
    seenKeys.add(key);
    const idx = byOd[key];
    if (idx == null) return; // unroutable OD (see AGENTS.md gotchas)
    const path = offsetPathRight(paths[idx], ROUTE_SIDE_OFFSET_M);
    if (Array.isArray(path) && path.length > 1) rows.push({ od: key, path, p: w, dir });
  };
  // Strongest routes first, so MAX_HIGHLIGHT_ROWS keeps the most probable.
  const byProbDesc = (a, b) => (b.p || 0) - (a.p || 0);

  if (focus && hasTopk) {
    // Station click: the focus station's strongest real routes in BOTH
    // directions at once — outbound (focus -> dest) tagged 'out' (red),
    // inbound (origin -> focus) tagged 'in' (blue). The right-side offset
    // separates the two directions onto opposite sides of each shared street,
    // so no In/Out toggle is needed.
    const outEntries = topk[focus] || [];
    const inEntries = topkDestIndex(topk).get(focus) || [];
    if (outEntries.length || inEntries.length) {
      const rows = [];
      for (const entry of outEntries) {
        addTopkRow(rows, focus, String(entry[0]), Number(entry[1]) || 0, 'out');
      }
      for (const entry of inEntries) {
        addTopkRow(rows, String(entry[0]), focus, Number(entry[1]) || 0, 'in');
      }
      return rows.sort(byProbDesc).slice(0, MAX_HIGHLIGHT_ROWS);
    }
    // Focus missing from topk entirely (sparsified away / no trips): fall
    // through to the set-matching paths below so something still shows.
  }

  if (hasTopk && !exact && ((origins && origins.size) || (destinations && destinations.size))) {
    // Dendrogram / category / NBHD group click: the selected stations form a
    // focus set, and the same Doppler formula as a station click applies —
    // show BOTH directions over the set. Outbound (focus -> x) is tagged
    // 'out' (red); inbound (x -> focus) is tagged 'in' (blue). Each station
    // contributes its strongest routes per direction, not every OD touching
    // the group. (Whether the set came from a column or row dendrogram cut,
    // the in/out picture is the same — the axis no longer gates direction.)
    const focusSet = origins && origins.size ? origins : destinations;
    const rows = [];
    const destIdx = topkDestIndex(topk);
    for (const f of focusSet) {
      for (const entry of topk[f] || []) {
        addTopkRow(rows, f, String(entry[0]), Number(entry[1]) || 0, 'out');
      }
      for (const entry of destIdx.get(f) || []) {
        addTopkRow(rows, String(entry[0]), f, Number(entry[1]) || 0, 'in');
      }
    }
    if (rows.length) return rows.sort(byProbDesc).slice(0, MAX_HIGHLIGHT_ROWS);
    // Group stations absent from topk (sparsified away): fall through.
  }

  if ((!origins || !origins.size) && (!destinations || !destinations.size)) return [];
  const tmap = hasTopk ? topkMap(topk) : null;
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
    const path = offsetPathRight(paths[idx], ROUTE_SIDE_OFFSET_M);
    if (!Array.isArray(path) || path.length < 2) continue;
    let p = null;
    if (tmap) {
      const inner = tmap.get(o);
      if (inner) {
        const pw = inner.get(d);
        if (pw != null) p = pw;
      }
    }
    // Doppler direction tag (fallback path, no transition_topk): a route whose
    // origin is in the selection reads as outbound ('out'), one whose
    // destination is in it as inbound ('in').
    const dir = oHit ? 'out' : dHit ? 'in' : null;
    rows.push({ od: key, path, p, dir });
    if (rows.length >= MAX_HIGHLIGHT_ROWS) break;
  }
  return rows;
}

/**
 * Selection-driven route highlight for the OD rows from computeHighlightRows.
 * Styled to match the always-on red street layer (thin strokes, volume read
 * through opacity rather than width) so a station click reads like the normal
 * routes rather than a heavy overlay. Hue encodes direction — `dir: 'out'` is
 * red (redshift: rides receding from the selection), `'in'` is blue (blueshift:
 * rides approaching it), direction-less rows stay black for contrast. Within each
 * hue, opacity ramps with ride volume (the OD's transition probability,
 * sqrt-scaled against the selection's max) so busier routes read stronger —
 * width stays thin and essentially constant. The right-side offset already
 * separates the two directions onto opposite sides of each street. Returns null
 * when there are no rows — the common case.
 */
function makeRouteHighlightLayers(data, geoAlpha) {
  const alpha = Math.round(235 * Math.max(0, Math.min(1, geoAlpha)));
  if (alpha <= 0 || !data || !data.length) return null;
  let pmax = 0;
  let hasP = false;
  for (const d of data) {
    if (d.p != null) {
      hasP = true;
      if (d.p > pmax) pmax = d.p;
    }
  }
  const inv = pmax > 0 ? 1 / pmax : 0;
  const tFor = (d) =>
    hasP && d.p != null ? Math.sqrt(Math.max(0, Math.min(1, d.p * inv))) : null;
  const dirRgb = (d) =>
    d.dir === 'out' ? DIR_RGB_OUT : d.dir === 'in' ? DIR_RGB_IN : DIR_RGB_NEUTRAL;
  return [
    new PathLayer({
      id: 'bike-route-highlight',
      data,
      pickable: false,
      widthUnits: 'pixels',
      widthMinPixels: 1,
      widthMaxPixels: 4,
      getPath: (d) => d.path,
      // Thin strokes: volume reads through opacity, not width — matching the
      // always-on street layer so a selection looks like the normal routes.
      getWidth: (d) => {
        const t = tFor(d);
        return t == null ? 1.6 : 1.2 + 1.6 * t;
      },
      getColor: (d) => {
        const [r, g, b] = dirRgb(d);
        const t = tFor(d);
        // Opacity carries the volume: faint for rare ODs, near-solid for the
        // selection's strongest routes (sqrt-scaled against the max).
        const a =
          t == null ? Math.round(alpha * 0.7) : Math.round(alpha * (0.25 + 0.75 * t));
        return [r, g, b, a];
      },
    }),
  ];
}

function fitViewState(stations, zoomMin = 10, centerLat = 0, centerLng = 0) {
  if (!stations.length) return { longitude: -73.98, latitude: 40.75, zoom: 10.5, pitch: 0, bearing: 0 };
  let minLat = Infinity; let maxLat = -Infinity; let minLng = Infinity; let maxLng = -Infinity;
  for (const s of stations) {
    const lat = Number(s.lat); const lng = Number(s.lng);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) continue;
    minLat = Math.min(minLat, lat); maxLat = Math.max(maxLat, lat);
    minLng = Math.min(minLng, lng); maxLng = Math.max(maxLng, lng);
  }
  // Absolute center override (synced `fit_center_lat/lng` traitlets, 0 =
  // auto): Boston uses it to pull the landing view south of the bounds
  // midpoint so Roxbury / the South End are in frame.
  const cl = Number(centerLat); const cg = Number(centerLng);
  const latitude = Number.isFinite(cl) && cl !== 0 ? cl : (minLat + maxLat) / 2;
  const longitude = Number.isFinite(cg) && cg !== 0 ? cg : (minLng + maxLng) / 2;
  const span = Math.max(maxLat - minLat, maxLng - minLng, 0.02);
  // Floor comes from the synced `fit_zoom_min` traitlet (default 10 = the
  // old city-level clamp; Boston's demo pages use 11.5 ≈ 3x closer).
  const floor = Math.max(10, Number(zoomMin) || 10);
  const zoom = Math.min(14, Math.max(floor, 13 - Math.log2(span * 80)));
  return { latitude, longitude, zoom, pitch: 0, bearing: 0 };
}

function createBikeFlowMap(el, options = {}) {
  const store = createStore();
  // Outbound state (show_real_rides, click clears, slice requests): the
  // widget adapter forwards these to model.set + save_changes; the
  // standalone host forwards them to the linked Clustergram / its own
  // state. No-op when neither is attached.
  const emit = typeof options.onStateChange === 'function' ? options.onStateChange : () => {};

  // ---- Quad-view sync mode -------------------------------------------------
  // When this widget is loaded inside the synced four-city quad view
  // (quad_view.html) with ?quad=1, it sheds its own chrome and lets the parent
  // page drive the ride clock and zoom over postMessage (see the quad-sync
  // block near the bottom of render()). The normal single-city pages never set
  // this flag, so their behavior is completely unchanged.
  const quadMode =
    typeof window !== 'undefined' &&
    new URLSearchParams(window.location.search).has('quad');
  // Map-only full-page mode (demo_map_only.html): same viewport-filling
  // treatment as quad, but the widget keeps its own topbar + playback bar
  // (it *is* the whole page — there is no parent chrome). Read straight from
  // the model: the flag is static per page, and the DOM-construction block
  // below runs before the first syncFromModel() would populate the store.
  const fullPage = !quadMode && Boolean(options.fullPage ?? false);
  // Shared wall-clock reference for drift-free sync across the quad iframes.
  // While the parent is playing, the playhead is derived from
  // (Date.now() - wallStart) instead of integrating per-frame dt, so all four
  // maps stay locked to one clock with no per-frame messages.
  const quadSync = {
    active: false, // the parent has taken over the clock
    playing: false,
    wallStart: 0, // Date.now() at the start of the current play segment
    simStart: 0, // realPlayer.simT at wallStart
    speed: 1,
    applyingZoom: 0, // guard against zoom-report feedback loops
  };
  let lastReportedZoom = NaN;
  const postToParent = (msg) => {
    try {
      if (window.parent && window.parent !== window) {
        window.parent.postMessage(msg, '*');
      }
    } catch (e) {
      /* not embedded in an iframe — nothing to sync */
    }
  };

  // Layout: vertical stack with a thin top toolbar above the deck.gl canvas.
  // Keeping controls *outside* the canvas (rather than overlaid on it) means
  // hovering or dragging the sliders can't drive the map's pointer state, and
  // it mirrors the toolbar pattern used by the Celldega widgets.
  const root = document.createElement('div');
  root.style.cssText =
    'background:#e2e4e8;border-radius:4px;overflow:hidden;display:flex;flex-direction:column;';
  el.appendChild(root);

  // Topbar = two horizontal sections, each a vertical stack of controls.
  //   [ NBHD / Map / Stations / Routes ]  |  [ Lanes / kind buttons / Rides ]
  // Each layer row combines its visibility toggle and its slider: the row
  // title IS the toggle (Celldega text-button style, accent-colored when on)
  // and the range input beside it scales that layer's alpha (Rides: dot
  // size). Sliders dim+disable while the layer is off. The NBHD row is
  // just the toggle + opacity slider — the neighborhood definition is
  // fixed at the granular 260-cluster cut (no resolution slider), and
  // the Map row (basemap toggle + opacity) sits under it in the place
  // the dropped NBHD SIZE slider used to occupy.
  const TOPBAR_ROW_HEIGHT = 20;
  // Slider rows are 20px (a slider needs vertical room for its thumb). The
  // left column's rows (NBHD / Stations / Routes) and the middle
  // column's 3 rows (Lanes / kind buttons / Rides) set the height; columns
  // distribute their rows via justify-content: space-between.
  const TOGGLE_BUTTON_HEIGHT = 18;
  const TOPBAR_HEIGHT = 90;
  const topbar = document.createElement('div');
  topbar.style.cssText =
    'flex:0 0 auto;height:' + TOPBAR_HEIGHT + 'px;box-sizing:border-box;' +
    'display:flex;flex-direction:row;align-items:stretch;gap:12px;padding:4px 10px;' +
    'background:#f5f6f8;border-bottom:1px solid #d0d3d8;' +
    'font:12px system-ui,sans-serif;color:#333;user-select:none;';
  root.appendChild(topbar);

  if (quadMode || fullPage) {
    // Quad view: no per-widget chrome — the parent page owns the controls and
    // the map should fill its iframe cell edge to edge on a white page.
    // Map-only full-page mode: same viewport fill, but the topbar stays (its
    // toggles/sliders are the only controls on this page).
    if (quadMode) topbar.style.display = 'none';
    root.style.background = '#ffffff';
    // Fill the iframe/viewport. Fixed positioning escapes the ipywidgets
    // layout box so the map is never clipped by the container's fixed height.
    root.style.position = 'fixed';
    root.style.top = '0';
    root.style.left = '0';
    root.style.width = '100vw';
    root.style.height = '100vh';
    root.style.borderRadius = '0';
    document.body.style.margin = '0';
    document.body.style.overflow = 'hidden';
    document.documentElement.style.overflow = 'hidden';
  }

  // ---- Real-ride playback bar ------------------------------------------
  // The transport strip sits ABOVE the control topbar — the first thing the
  // eye lands on — and is deliberately taller and tinted versus the topbar
  // rows so the play timer reads as the page's primary control. Hidden until
  // a rides_payload ships. Layout: [play/pause] [time label] [hour scrubber
  // across the month] [speed]. The scrubber steps by hour ("one hour at a
  // time"); playback defaults to one simulated hour per real second (a full
  // month in ~12 minutes). DOM order is [playerBar, topbar, mapHolder]; its
  // height is subtracted from the canvas in prepareDeckProps.
  const PLAYER_BAR_HEIGHT = 40;
  let playerBarVisible = false;
  const playerBar = document.createElement('div');
  playerBar.style.cssText =
    'flex:0 0 auto;display:none;align-items:center;gap:10px;box-sizing:border-box;' +
    'height:' + PLAYER_BAR_HEIGHT + 'px;padding:0 12px;' +
    'background:#e7edf4;border-bottom:1px solid #c5ccd4;' +
    'font:12px system-ui,sans-serif;color:#333;user-select:none;';
  root.insertBefore(playerBar, topbar);

  const playerPlayBtn = document.createElement('button');
  playerPlayBtn.type = 'button';
  playerPlayBtn.textContent = '\u25b6';
  playerPlayBtn.title = 'Play the month of real rides (1 hour per second)';
  playerPlayBtn.style.cssText =
    'width:30px;height:30px;padding:0;border:1px solid #b6bec8;border-radius:6px;' +
    'background:#fff;color:#1f2937;font:15px system-ui,sans-serif;line-height:1;' +
    'cursor:pointer;box-sizing:border-box;flex:0 0 auto;';
  playerBar.appendChild(playerPlayBtn);
  // Embedded in the homepage (viewer.html under index.html), the parent
  // page owns the whole playback strip (play button, day/clock,
  // timeline scrubber, speed) in its top bar and drives it over
  // postMessage — the in-map player bar stays hidden entirely
  // (playerBarVisible guard in the rides_payload subscription).
  // Standalone viewer.html / notebooks keep the in-map bar.

  const playerTimeEl = document.createElement('span');
  playerTimeEl.style.cssText =
    'flex:0 0 118px;text-align:center;font-size:15px;font-weight:700;' +
    'font-variant-numeric:tabular-nums;white-space:nowrap;color:#1f2937;';
  playerTimeEl.textContent = '--';
  playerBar.appendChild(playerTimeEl);

  const playerScrub = document.createElement('input');
  playerScrub.type = 'range';
  playerScrub.min = '0';
  playerScrub.max = '0';
  playerScrub.value = '0';
  playerScrub.step = '1';
  playerScrub.disabled = true;
  playerScrub.title = 'Scrub through the month, one hour at a time';
  playerScrub.style.cssText = 'flex:1 1 auto;min-width:60px;cursor:pointer;margin:0;';
  playerBar.appendChild(playerScrub);

  const playerSpeedSel = document.createElement('select');
  playerSpeedSel.title = 'Playback speed (1x = one simulated hour per real second)';
  playerSpeedSel.style.cssText =
    'flex:0 0 auto;font:12px system-ui,sans-serif;border:1px solid #b6bec8;' +
    'border-radius:4px;background:#fff;color:#1f2937;cursor:pointer;height:26px;';
  for (const [label, mult] of [
    ['0.25\u00d7', 0.25],
    ['0.5\u00d7', 0.5],
    ['1\u00d7', 1],
    ['2\u00d7', 2],
    ['4\u00d7', 4],
  ]) {
    const opt = document.createElement('option');
    opt.value = String(mult);
    opt.textContent = label;
    playerSpeedSel.appendChild(opt);
  }
  playerSpeedSel.value = '1';
  playerBar.appendChild(playerSpeedSel);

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

  // Loading overlay: shown while the parquet sidecar streams (NYC-scale
  // months take a while to fetch+decode their first row groups), hidden as
  // soon as the first routes land (busiest-first, so the dominant flow is
  // already drawing) or on error. Purely visual — the map keeps rendering
  // progressive updates behind it.
  const loadingOverlay = document.createElement('div');
  loadingOverlay.style.cssText =
    'position:absolute;inset:0;z-index:5;display:none;align-items:center;'
    + 'justify-content:center;flex-direction:column;gap:10px;'
    + 'background:rgba(255,255,255,0.82);font:13px system-ui,sans-serif;color:#445;';
  const loadingSpinner = document.createElement('div');
  loadingSpinner.style.cssText =
    'width:28px;height:28px;border:3px solid #d0d3d8;border-top-color:#1f77b4;'
    + 'border-radius:50%;animation:bike-map-spin 0.9s linear infinite;';
  const loadingLabel = document.createElement('div');
  loadingLabel.textContent = 'Loading network data…';
  loadingOverlay.appendChild(loadingSpinner);
  loadingOverlay.appendChild(loadingLabel);
  mapHolder.appendChild(loadingOverlay);
  // Spinner keyframes (injected once; the widget may be embedded several times
  // per page, so guard on an existing <style> with the same id). Defensive
  // typeof checks: the headless harness stubs `document` minimally.
  if (
    typeof document !== 'undefined'
    && typeof document.getElementById === 'function'
    && document.head
    && !document.getElementById('bike-map-spin-style')
  ) {
    const spinStyle = document.createElement('style');
    spinStyle.id = 'bike-map-spin-style';
    spinStyle.textContent =
      '@keyframes bike-map-spin { to { transform: rotate(360deg); } }';
    document.head.appendChild(spinStyle);
  }
  const setLoading = (on) => {
    loadingOverlay.style.display = on ? 'flex' : 'none';
  };

  // Floating neighborhood-name tooltip, shown when hovering an alpha-shape
  // polygon (or a station, which highlights its cluster). The name comes from
  // ``cluster_polygons.names`` (computed in Python from the cluster's member
  // station names). Positioned in mapHolder pixel space near the cursor.
  const nbhdTip = document.createElement('div');
  nbhdTip.style.cssText =
    'position:absolute;display:none;z-index:3;pointer-events:none;' +
    'padding:3px 8px;border-radius:4px;background:rgba(20,24,31,0.9);color:#fff;' +
    'font:600 12px system-ui,sans-serif;white-space:nowrap;' +
    'box-shadow:0 1px 4px rgba(0,0,0,0.3);';
  mapHolder.appendChild(nbhdTip);

  /** Show the neighborhood name for `cid` near the cursor; hide if unnamed. */
  const showNbhdTip = (cid, x, y) => {
    if (cid == null) {
      nbhdTip.style.display = 'none';
      return;
    }
    const names = activeNbhdPayload(store).names || {};
    const name = names[cid] != null ? names[cid] : names[String(cid)];
    if (!name) {
      nbhdTip.style.display = 'none';
      return;
    }
    nbhdTip.textContent = name;
    nbhdTip.style.display = 'block';
    // Clamp so the label stays inside the map pane.
    const w = mapHolder.clientWidth || 0;
    const h = mapHolder.clientHeight || 0;
    nbhdTip.style.left = Math.max(4, Math.min((x || 0) + 14, w - 130)) + 'px';
    nbhdTip.style.top = Math.max(4, Math.min((y || 0) - 10, h - 30)) + 'px';
  };
  const hideNbhdTip = () => {
    nbhdTip.style.display = 'none';
  };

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

  // (The old In / Out / Both / Off route-direction pill lived here. It was
  // removed: the Doppler highlight now shows inbound (blue) and outbound
  // (red) routes simultaneously, separated by the right-side-of-road offset,
  // so there is nothing left to toggle.)

  // Combined toggle+opacity rows for the left column: the row title IS the
  // visibility toggle (Celldega .clerk-button style — borderless bold
  // uppercase, accent blue when on, gray when off) and the range input
  // beside it scales that layer's opacity multiplier. The slider dims and
  // disables while the layer is off so the pair reads as one control.
  // `opts` overrides the slider range/title for rows whose slider is not a
  // 0-1 opacity (e.g. the Rides dot-size row).
  const TOGGLE_LABEL_W = 64;
  const TOGGLE_SLIDER_W = 80;
  const makeToggleSliderRow = (label, onObs, modelKey, multObs, opts = {}) => {
    const row = document.createElement('div');
    row.style.cssText =
      'display:flex;align-items:center;gap:6px;height:' + TOPBAR_ROW_HEIGHT + 'px;min-width:0;';
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = label;
    btn.style.cssText =
      'flex:0 0 ' + TOGGLE_LABEL_W + 'px;min-width:0;padding:2px 0;background:none;border:none;'
      + 'font-family:inherit;font-weight:bold;text-transform:uppercase;letter-spacing:0.02em;'
      + 'font-size:10px;line-height:1;text-align:left;cursor:pointer;user-select:none;'
      + 'overflow:hidden;white-space:nowrap;transition:color 0.18s;';
    const inp = document.createElement('input');
    inp.type = 'range';
    inp.min = String(opts.min != null ? opts.min : 0);
    inp.max = String(opts.max != null ? opts.max : 1);
    inp.step = String(opts.step != null ? opts.step : 0.05);
    inp.value = String(multObs.get());
    inp.title = opts.sliderTitle || `${label} opacity`;
    inp.style.cssText =
      'flex:0 0 ' + TOGGLE_SLIDER_W + 'px;width:' + TOGGLE_SLIDER_W + 'px;cursor:pointer;margin:0;';
    const syncToggle = (on) => {
      btn.style.color = on ? '#1f77b4' : '#9aa1a8';
      btn.title = `${on ? 'Hide' : 'Show'} ${label.toLowerCase()}`;
      row.style.opacity = on ? '1' : '0.55';
      inp.disabled = !on;
    };
    syncToggle(Boolean(onObs.get()));
    btn.addEventListener('click', () => {
      const next = !onObs.get();
      onObs.set(next);
      if (modelKey) emit(modelKey, next);
      syncToggle(next);
      scheduleRender();
    });
    onObs.subscribe((v) => syncToggle(Boolean(v)), { immediate: false });
    inp.addEventListener('input', () => {
      multObs.set(parseFloat(inp.value));
      scheduleRender();
    });
    row.appendChild(btn);
    row.appendChild(inp);
    return row;
  };

  colToggles.appendChild(
    makeToggleSliderRow(
      'NBHD',
      store.show_neighborhoods,
      'show_neighborhoods',
      store.nbhd_opacity_mult,
      // True opacity scale 0..1 (default 0.65): 0 = transparent,
      // 1 = full opacity.
      { sliderTitle: 'NBHD opacity' },
    ),
  );

  colToggles.appendChild(
    makeToggleSliderRow('Stations', store.show_stations, 'show_stations', store.station_opacity_mult),
  );
  colToggles.appendChild(
    makeToggleSliderRow('Routes', store.show_routes, 'show_routes', store.routes_opacity_mult),
  );

  // (The bike-infrastructure month dropdown that used to sit under these
  // rows was removed: month selection now lives outside the visualization
  // — the homepage picks the month page — so the widget always draws the
  // registry's latest snapshot, chosen by the Python-set 'infra_month'.)

  // Every slider row uses the same label width and the same fixed
  // input-track width so the bars line up perfectly across columns and
  // visually read as a single switchboard. Label width is sized to the
  // longest remaining label ("Lanes"); shorter labels left-align inside.
  const SLIDER_LABEL_W = 48;
  const SLIDER_INPUT_W = 96;

  // makeSliderRow: a horizontal label + range row. No value readout —
  // the slider position itself is the affordance for these cosmetic
  // knobs (Size, Radius, Opacity); the user can see the effect change
  // live without a numeric readout. When `onObs` is given, the label
  // becomes a clickable toggle button (clerk-button style, accent blue
  // when on, gray when off) that flips the layer's visibility exactly
  // like the other rows' titles, and the slider dims+disables while off.
  const makeSliderRow = (label, onObs = null, opts = {}) => {
    const row = document.createElement('div');
    row.style.cssText =
      'display:flex;align-items:center;gap:6px;height:' + TOPBAR_ROW_HEIGHT + 'px;min-width:0;';
    let labEl;
    if (onObs) {
      labEl = document.createElement('button');
      labEl.type = 'button';
      labEl.style.cssText =
        'color:#444;font-weight:bold;text-transform:uppercase;letter-spacing:0.02em;'
        + 'white-space:nowrap;flex:0 0 ' + SLIDER_LABEL_W + 'px;'
        + 'padding:2px 0;background:none;border:none;font-family:inherit;font-size:12px;'
        + 'text-align:left;cursor:pointer;user-select:none;overflow:hidden;'
        + 'white-space:nowrap;transition:color 0.18s;';
    } else {
      labEl = document.createElement('span');
      labEl.style.cssText =
        'color:#444;font-weight:500;white-space:nowrap;flex:0 0 ' + SLIDER_LABEL_W + 'px;';
    }
    labEl.textContent = label;
    const inp = document.createElement('input');
    inp.type = 'range';
    inp.style.cssText =
      'flex:0 0 ' + SLIDER_INPUT_W + 'px;width:' + SLIDER_INPUT_W + 'px;cursor:pointer;margin:0;';
    if (onObs) {
      const syncToggle = (on) => {
        labEl.style.color = on ? '#1f77b4' : '#9aa1a8';
        labEl.title = `${on ? 'Hide' : 'Show'} ${label.toLowerCase()}`;
        row.style.opacity = on ? '1' : '0.55';
        inp.disabled = !on;
      };
      syncToggle(Boolean(onObs.get()));
      labEl.addEventListener('click', () => {
        const next = !onObs.get();
        // opts.onToggle owns the observable write (used by Lanes to
        // cascade to its kind subtypes); default is a plain flip.
        if (opts.onToggle) opts.onToggle(next);
        else onObs.set(next);
        syncToggle(next);
        scheduleRender();
      });
      onObs.subscribe((v) => syncToggle(Boolean(v)), { immediate: false });
    }
    row.appendChild(labEl);
    row.appendChild(inp);
    return { row, input: inp, valEl: null };
  };

  // ---- Map: basemap toggle + opacity, in the left column -------------------
  // Moved here from the old right column (which held only this row) to
  // take the place of the dropped NBHD SIZE slider, directly under NBHD.
  // Basemap opacity is independent of the neighborhood toggle. Its default
  // of 0.1 makes dense station/route views easier to read while retaining
  // street and water context beneath them.
  const mapRow = makeSliderRow('Map', store.basemap_on);
  mapRow.input.min = '0'; mapRow.input.max = '1'; mapRow.input.step = '0.05';
  mapRow.input.value = String(store.basemap_opacity_mult.get());
  mapRow.input.addEventListener('input', () => {
    store.basemap_opacity_mult.set(parseFloat(mapRow.input.value));
    scheduleRender();
  });
  colToggles.appendChild(mapRow.row);

  // ---- Station column: Lanes opacity (top), kind toggles, Rides ----------
  // (The old Spatial↔UMAP morph slider and the station-size slider were
  // removed — the map is geographic-only now and stations stay at the default
  // size; this column carries the bike-infrastructure controls instead.)
  // Lanes is the master switch for the three kind subtypes below:
  // turning it off deactivates PROTECTED / PAINTED / GAPS (remembering
  // their previous states); turning it back on restores them. Turning
  // any kind on activates Lanes as a whole (see makeKindButton).
  let lastLanesKinds = null;
  const lanes = makeSliderRow('Lanes', store.lanes_on, {
    onToggle: (next) => {
      if (!next) {
        lastLanesKinds = {
          protected: store.infra_show_protected.get(),
          painted: store.infra_show_painted.get(),
          gaps: store.infra_show_gaps.get(),
        };
        store.lanes_on.set(false);
        store.infra_show_protected.set(false);
        store.infra_show_painted.set(false);
        store.infra_show_gaps.set(false);
      } else {
        store.lanes_on.set(true);
        const saved = lastLanesKinds || { protected: true, painted: true, gaps: false };
        store.infra_show_protected.set(saved.protected);
        store.infra_show_painted.set(saved.painted);
        store.infra_show_gaps.set(saved.gaps);
      }
    },
  });
  lanes.input.min = '0'; lanes.input.max = '1.5'; lanes.input.step = '0.05';
  lanes.input.value = String(store.infra_opacity_mult.get());
  lanes.input.addEventListener('input', () => {
    store.infra_opacity_mult.set(parseFloat(lanes.input.value));
    scheduleRender();
  });
  colStation.appendChild(lanes.row);

  // CAPITAL-text kind toggles for the three infrastructure groups, styled
  // like Celldega's compact text buttons (.clerk-button): no box, bold
  // uppercase, ACCENT BLUE when ON (same active color as the other row
  // titles), gray when off. PROTECTED / PAINTED gate the streamed
  // snapshot's way kinds; GAPS toggles the computed high-traffic-without-
  // infrastructure proposal layer (orange, off by default — the "where
  // should the green go" analysis is opt-in). Synced with the Lanes
  // master above: clicking a kind on activates Lanes; clicking Lanes
  // off deactivates all three.
  const kindRow = document.createElement('div');
  kindRow.style.cssText =
    'display:flex;gap:10px;align-items:center;height:' + TOPBAR_ROW_HEIGHT + 'px;min-width:0;';
  const makeKindButton = (label, observable) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = label;
    // Celldega .clerk-button base: font-family inherit, bold, uppercase,
    // letter-spacing 0.02em, no background/border, pointer, user-select none.
    btn.style.cssText =
      'flex:0 1 auto;min-width:0;padding:2px 0;background:none;border:none;'
      + 'font-family:inherit;font-weight:bold;text-transform:uppercase;letter-spacing:0.02em;'
      + 'font-size:10px;line-height:1;cursor:pointer;user-select:none;'
      + 'overflow:hidden;white-space:nowrap;transition:color 0.18s,opacity 0.18s;';
    const styleBtn = (on) => {
      btn.style.color = on ? '#1f77b4' : '#9aa1a8';
      btn.style.opacity = on ? '1' : '0.75';
      btn.title = `${on ? 'Hide' : 'Show'} ${label.toLowerCase()}`;
    };
    styleBtn(observable.get());
    btn.addEventListener('click', () => {
      const next = !observable.get();
      observable.set(next);
      // Turning a subtype on activates Lanes as a whole; turning one
      // off leaves the master as it was (Lanes off only comes from
      // the Lanes button itself, which deactivates all subtypes).
      if (next && !store.lanes_on.get()) store.lanes_on.set(true);
      styleBtn(next);
      scheduleRender();
    });
    observable.subscribe((v) => styleBtn(v), { immediate: false });
    return btn;
  };
  kindRow.appendChild(makeKindButton('Protected', store.infra_show_protected));
  kindRow.appendChild(makeKindButton('Painted', store.infra_show_painted));
  kindRow.appendChild(makeKindButton('Gaps', store.infra_show_gaps));
  colStation.appendChild(kindRow);

  // ---- Rides: combined toggle + dot-size row -------------------------------
  // Same pattern as the left column: the CAPITAL title toggles the ride-dot
  // layer (show_real_rides — the synced traitlet the play button also sets,
  // so the two stay in sync), and the slider scales REAL_RIDE_DOT_RADIUS_PX
  // live over 0.3-3 (opens at 2x, the store default). The slider dims and
  // disables while rides are off, exactly like the opacity rows.
  colStation.appendChild(
    makeToggleSliderRow('Rides', store.show_real_rides, 'show_real_rides', store.ride_dot_scale, {
      min: 0.3, max: 3, sliderTitle: 'Ride dot size',
    }),
  );
  // Static basemap-matched grey background (the old UMAP morph faded this
  // toward white; the morph is gone).
  mapHolder.style.background = 'rgb(226,228,232)';

  mapHolder.addEventListener('mouseleave', () => {
    clearTimeout(hoverTimer);
    hideNbhdTip();
    if (store.hovered_cluster.get() != null) {
      store.hovered_cluster.set(null);
      scheduleRender();
    }
  });

  let hoverTimer = 0;

  let deck = null;
  // Fitted center of the last applyState-driven camera placement. The
  // fly-to on city/month switch compares the new fitted center against
  // this (not the live viewState, which the user may have panned away
  // from) so same-city month switches never yank the camera.
  let lastFitCenter = null;
  let flyRaf = 0; // in-flight fly-to animation frame (0 = idle)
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

  // Clear the Clustergram-side link inputs themselves (not just the
  // derived focus/highlights). A map click that reverts a
  // Clustergram-originated selection must empty click_info /
  // selected_rows / selected_cols / matrix_axis_slice, or the next
  // computeStateFromInputs pass re-derives the old selection from the
  // stale inputs and the map looks stuck. Emitting the same clears
  // propagates them back to the Clustergram (jsdlink in Jupyter,
  // viewer.html onMapState in standalone), so its highlight reverts
  // too. Safe to call repeatedly; a fresh Clustergram click re-populates
  // the inputs and bumps linkInteractionSeq.
  const clearLinkInputs = () => {
    store.click_info.set({});
    store.selected_rows.set([]);
    store.selected_cols.set([]);
    store.matrix_axis_slice.set({});
    lastActionKey = null;
    emit('click_info', {});
    emit('selected_rows', []);
    emit('selected_cols', []);
    emit('matrix_axis_slice', {});
  };

  // Clear a selection from the map side: derived state + link inputs.
  const clearMapSelection = () => {
    if (store.pinned_cluster.get() != null) store.pinned_cluster.set(null);
    setDerivedState(store, { focus: '', highlights: [], edges: [], kind: null });
    clearLinkInputs();
  };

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
        store.row_entity.get() ||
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
        lastActionSeq = seq;
        // Empty the link inputs too, or the next render pass re-applies
        // this street from the still-set click_info/selected_rows.
        clearLinkInputs();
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
          lastActionSeq = seq;
          clearLinkInputs();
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
        lastActionSeq = seq;
        // Durable toggle-off: without emptying the link inputs, the
        // next render pass (any slider/hover) re-applies this label.
        clearLinkInputs();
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
        lastActionSeq = seq;
        clearLinkInputs();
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
        lastActionSeq = seq;
        clearLinkInputs();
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
        lastActionSeq = seq;
        clearLinkInputs();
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
    lastStep: null,
    lastRealLayer: null,
    lastTick: null,
    lastBuild: null,
  });

  // ---- Real-ride playback state (closure-scoped) -------------------------
  // `simT` is the playhead in simulated seconds since the payload's t0;
  // `spawnCursor` is the index of the next not-yet-spawned ride (payload
  // `t` is ascending). Dots in `pool` age in real milliseconds so they stay
  // visible at month playback speeds. The tick / spawn / scrub logic lives
  // in the rides-loop section below.
  const realPlayer = {
    playing: false,
    simT: 0,
    speed: REAL_RIDE_PLAYBACK_SCALE,
    lastFrameTs: 0,
    spawnCursor: 0,
    pool: [],
    // Set when the playhead moves (scrub / selection filter) before
    // `realRidesCtx` is active yet; the next buildLayers pass seeds the
    // in-flight rides once the context exists.
    pendingSeed: false,
  };
  let realRidesFrame = 0;
  let lastRealFilterSig = '';
  // True when *we* auto-started playback because a station/neighborhood
  // selection activated the real-ride filter; cleared if the user toggles
  // the play button manually, so clearing the selection can stop the
  // auto-started playback without touching a manual play.
  let realAutoPlayed = false;
  // Set once ambient playback auto-starts on page load (see the realActive
  // block in buildLayers), so it fires a single time and a later manual
  // pause isn't overridden by a re-render.
  let realAutoStartedOnLoad = false;
  let realRidesCtx = {
    active: false,
    payload: null,
    routeGeom: null,
    posLookup: {},
    palRgb: [],
    stationCluster: null,
    // Selection-derived origin/destination station filter (see
    // realRideFilterForSelection); null = ambient, unfiltered playback.
    filter: null,
  };

  // Cache of the most recent non-rides layer stack so the rides rAF can
  // splice in a fresh rides layer without rebuilding everything else
  // (which is what was destroying hover/click interactivity at 60fps).
  let cachedNonRidesLayers = [];

  /** One dot = one *actual observed trip*, routed over its street polyline. */
  const spawnRealRide = (idx, ctx) => {
    const p = ctx.payload;
    const from = p.stations[p.o[idx]];
    const to = p.stations[p.d[idx]];
    // Selection filter (see realRideFilterForSelection): drop trips that
    // don't touch the selection. `touch` keeps trips whose origin OR
    // destination is in the set (neighborhood/dendrogram in+out view); the
    // origins/dests form is the AND-style single-station / exact-OD filter.
    const f = ctx.filter;
    if (f) {
      if (f.streetODs) {
        // Road-segment selection: only trips whose route uses the street.
        if (!f.streetODs.has(`${from}${OD_KEY_SEP}${to}`)) return null;
      } else if (f.touch) {
        if (!f.touch.has(from) && !f.touch.has(to)) return null;
      } else {
        if (f.origins && !f.origins.has(from)) return null;
        if (f.dests && !f.dests.has(to)) return null;
      }
    }
    if (!from || !to || !ctx.posLookup[from] || !ctx.posLookup[to]) return null;
    // No-crow-flight invariant: a ride only spawns when its OD pair has a
    // pre-computed street polyline.
    const path = routeForOd(ctx.routeGeom, from, to);
    if (!path) return null;
    const durSec = Math.max(1, Number(p.dur[idx]) || 60);
    // Semi-accurate speed: on-screen traversal time is proportional to the
    // ride's real duration (dur = ended_at - started_at), divided by
    // playback speed, then clamped for legibility. See the REAL_RIDE_LIFE_*
    // constants above.
    const lifeSec = Math.max(
      REAL_RIDE_LIFE_FLOOR_S,
      Math.min(
        REAL_RIDE_LIFE_MAX_S,
        (REAL_RIDE_LIFE_S_PER_HOUR * (durSec / 3600)) / Math.max(0.1, realPlayer.speed),
      ),
    );
    const cid = ctx.resCluster && ctx.resCluster.size
      ? (ctx.resCluster.get(from) ?? 0) // active NBHD-size resolution; 0 = gray (not in a neighborhood at this resolution)
      : ctx.stationCluster
        ? ctx.stationCluster.get(from)
        : null;
    const color = clusterRgbFromId(cid != null ? cid : 0, ctx.palRgb);
    return {
      path,
      o: from, // origin station name — lets a NBHD-size change recolor the in-flight pool
      bornMs: performance.now(),
      lifeMs: lifeSec * 1000,
      color,
      // Opaque RGBA baked at spawn: the layer reads this statically (no
      // per-frame accessor work); the zoom fade rides on the layer `opacity`
      // uniform instead. `seg` tracks the dot's current polyline segment so
      // aging resumes from there instead of binary-searching each frame.
      rgba: [color[0], color[1], color[2], 255],
      seg: 0,
      position: positionAlongPath(path, 0),
    };
  };

  const clearRealRidePool = () => {
    realPlayer.pool.length = 0;
  };

  // Advance the playhead and spawn the rides that started in the window
  // just passed. Called from the animation tick (and from buildLayers'
  // first-pass layer construction); the lastFrameTs guard makes a second
  // call within the same frame a no-op (dt ~= 0).
  const stepRealRides = (nowMs) => {
    const ctx = realRidesCtx;
    if (!ctx.active) return;
    const p = ctx.payload;
    const endT = (Number(p.hours) | 0) * 3600 - 1;
    if (realPlayer.lastFrameTs > 0 && realPlayer.playing) {
      const prevT = realPlayer.simT;
      let nextT;
      if (quadSync.active && quadSync.playing) {
        // Quad view: derive the playhead from the shared wall clock so all
        // four maps stay in lockstep (no per-frame drift, no re-seed). The
        // parent owns play/pause/loop, so we clamp at the month end but stay
        // "playing" until the parent broadcasts the restart.
        nextT =
          quadSync.simStart +
          ((Date.now() - quadSync.wallStart) / 1000) * 3600 * quadSync.speed;
      } else {
        const dtMs = Math.max(0, Math.min(120, nowMs - realPlayer.lastFrameTs));
        nextT = prevT + (dtMs / 1000) * 3600 * realPlayer.speed;
      }
      if (nextT >= endT) {
        nextT = endT;
        if (!quadSync.active) {
          // Solo mode: stop at the end of the month. Quad mode: the parent
          // controls looping, so leave `playing` set (clamped at endT).
          realPlayer.playing = false;
          stylePlayerPlayBtn();
        }
      }
      realPlayer.simT = nextT;
      // Spawn from the persistent cursor so rides starting at exactly the
      // previous playhead (e.g. t=0 on the first frame) are not skipped. No
      // pool cap: every in-flight ride is spawned (the pool is self-limiting —
      // dots expire after their lifetime).
      const hi = Math.max(realPlayer.spawnCursor, upperBoundSorted(p.t, nextT));
      for (let i = realPlayer.spawnCursor; i < hi; i += 1) {
        const dot = spawnRealRide(i, ctx);
        if (dot) realPlayer.pool.push(dot);
      }
      realPlayer.spawnCursor = hi;
      updatePlayerUi();
      __dbg.lastStep = {
        dtMs: Math.round(nowMs - realPlayer.lastFrameTs),
        prevT: Math.round(prevT),
        nextT: Math.round(nextT),
        cursor: hi,
        pool: realPlayer.pool.length,
        payloadT: p.t.length,
        simPlaying: realPlayer.playing,
      };
    }
    realPlayer.lastFrameTs = nowMs;
  };

  // Re-seed the rides in flight at the current playhead (used on scrub so
  // an hour doesn't render empty). Walks back over the payload's durations,
  // which Python clamps to <= 2 h, and caps the seed count.
  const seedActiveRealRides = () => {
    const ctx = realRidesCtx;
    if (!ctx.active) return;
    const p = ctx.payload;
    const hi = upperBoundSorted(p.t, realPlayer.simT);
    let seeded = 0;
    for (let i = hi - 1; i >= 0 && seeded < REAL_RIDE_SEED_CAP; i -= 1) {
      if (p.t[i] < realPlayer.simT - REAL_RIDE_MAX_DUR_SECS) break;
      const dur = Math.max(1, Number(p.dur[i]) || 60);
      if (realPlayer.simT >= p.t[i] + dur) continue;
      const dot = spawnRealRide(i, ctx);
      if (!dot) continue;
      // Backdate the birth so the dot appears mid-path, where the trip
      // actually is at this playhead.
      dot.bornMs = performance.now() - ((realPlayer.simT - p.t[i]) / dur) * dot.lifeMs;
      realPlayer.pool.push(dot);
      seeded += 1;
    }
  };

  /** Build the real-rides ScatterplotLayer using the cached `realRidesCtx`. */
  const makeRealRidesLayer = () => {
    const ctx = realRidesCtx;
    if (!ctx.active) return null;
    const now = performance.now();
    stepRealRides(now);
    // Age the pool (compacted in place): drop finished dots, advance the
    // rest along their street polyline. Dots keep aging while paused so the
    // scene drains instead of freezing mid-road.
    const pool = realPlayer.pool;
    let w = 0;
    for (let i = 0; i < pool.length; i += 1) {
      const dot = pool[i];
      const u = (now - dot.bornMs) / dot.lifeMs;
      if (u >= 1) continue;
      const pos = advanceAlongPath(dot.path, u, dot);
      dot.position[0] = pos[0];
      dot.position[1] = pos[1];
      pool[w] = dot;
      w += 1;
    }
    pool.length = w;
    realRidesFrame += 1;
    // Zoom-gated visibility (see REAL_RIDE_DOT_ZOOM_*): the rides tick runs
    // every frame, so reading deck.viewState here keeps the fade current
    // without any view-state event plumbing.
    const zoom = deck && deck.viewState ? Number(deck.viewState.zoom) : NaN;
    const zoomFade = Number.isFinite(zoom)
      ? Math.max(
          0,
          Math.min(
            1,
            (zoom - REAL_RIDE_DOT_ZOOM_OUT) / (REAL_RIDE_DOT_ZOOM_IN - REAL_RIDE_DOT_ZOOM_OUT),
          ),
        )
      : 1;
    // The layer stays MOUNTED whenever rides are active — even when zoomed out
    // or the pool is momentarily empty — it is just hidden via `visible`. Two
    // independent writers call deck.setProps with a freshly built rides layer
    // (the render pass via buildLayers, and the animation loop via ridesTick);
    // if this function returned null in either, that writer would strip the
    // 'real-rides' layer from the deck for a frame and the other would re-add
    // it — the flicker where the moving dots blink out on a map hover, or stay
    // absent until the next interaction. A mounted-but-hidden layer (empty
    // data / visible:false) renders nothing yet keeps deck.gl's layer diff
    // stable, so the dots never churn in and out.
    const visible = zoomFade > 0.02 && pool.length > 0;
    __dbg.lastRealLayer = {
      t: Math.round(now),
      pool: pool.length,
      zoomFade: Math.round(zoomFade * 100) / 100,
      visible,
      firstPos: pool[0] ? pool[0].position.map((v) => Math.round(v * 1e4) / 1e4) : null,
    };
    return new ScatterplotLayer({
      id: 'real-rides',
      // Fresh array copy every rebuild — `pool` is mutated in place (dots
      // aged/compacted, positions rewritten), so handing deck.gl the *same*
      // array reference each tick relies entirely on `updateTriggers` to
      // re-read it; a stale GPU buffer there shows up as "no ride dots until
      // the next full render pass (a slider move)". A new reference makes
      // deck.gl always reprocess the current dot set. The copy is O(n)
      // references — negligible next to the per-frame accessor work below.
      data: pool.slice(),
      visible,
      pickable: false,
      radiusUnits: 'pixels',
      radiusMinPixels: 0.6,
      radiusMaxPixels: 6.0,
      // Zoom fade as a layer-level uniform (GPU-side), not per-dot alpha:
      // colors are baked opaque at spawn, so deck.gl never re-runs the
      // getFillColor accessor for the pool's tens of thousands of dots.
      opacity: zoomFade,
      getRadius: () => {
        const m = Number(store.ride_dot_scale.get()) || 1;
        return REAL_RIDE_DOT_RADIUS_PX * m;
      },
      getPosition: (d) => d.position,
      getFillColor: (d) => d.rgba,
      // No dark casing: each dot is a solid fill in its origin station's
      // neighborhood color (assigned at spawn via clusterRgbFromId), so the
      // whole dot reads as the origin's cluster rather than a black-ringed
      // speck on top of the red street lines.
      updateTriggers: {
        getPosition: realRidesFrame,
        getRadius: store.ride_dot_scale.get(),
      },
    });
  };

  const buildLayers = () => {
    const stations = store.stations.get() || [];
    const focus = store.focus.get();
    const highlightArr = store.highlights.get() || [];
    const highlights = new Set(highlightArr);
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
      edges: (store.edges.get() || []).length,
      version: renderVersion,
    });
    const hasSel = Boolean(focus) || highlights.size > 0;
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
    // Geographic-only layout: stations sit at their real lng/lat (the old
    // UMAP morph interpolated toward embedding coordinates — removed with
    // the spatial_mix slider).
    const posLookup = {};
    for (const s of stations) {
      posLookup[s.name] = [Number(s.lng), Number(s.lat)];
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
    const styleKey = `${focus}__${highlightKey}__${outKey}__${inKey}__${hasSel}__${hoveredCluster}__${pinnedCluster}__${selectionKind || ''}`;

    let peakLinkWeight = 0;
    for (const v of out.values()) peakLinkWeight = Math.max(peakLinkWeight, v);
    for (const v of inn.values()) peakLinkWeight = Math.max(peakLinkWeight, v);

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
    // The overlays light up as soon as *either* piece lands: the street-traffic
    // polylines (edges.parquet) or the OD route tables (routes.parquet,
    // which drive the selection highlight).
    const routesPayload = store.routes_payload.get() || {};
    const hasRoutePaths =
      Array.isArray(routesPayload.route_paths) && routesPayload.route_paths.length > 0;
    const hasRouteEdges =
      Array.isArray(routesPayload.route_edges) && routesPayload.route_edges.length > 0;
    const routesActive =
      Boolean(store.show_routes.get()) && (hasRoutePaths || hasRouteEdges);

    // ---- Real-ride playback inputs (rides_payload from Python) ----------
    // Real rides must follow real streets, so playback activates only with
    // OD routes shipped. The playhead itself lives in `realPlayer` and
    // survives re-renders; only this cached input snapshot is rebuilt.
    // NB: `show_real_rides` is deliberately *not* part of this gate — it
    // is the user's play/pause toggle, and requiring it here made the play
    // button a chicken-and-egg dead end (the context it validated against
    // only existed after the button had already been pressed). The rAF
    // loop gates rendering on the toggle instead.
    const ridesP = store.rides_payload.get() || {};
    const odRouteGeom = hasRoutePaths ? routeGeomFor(routesPayload) : null;
    const realActive =
      Boolean(odRouteGeom) && isValidRidesPayload(ridesP);
    if (realActive) {
      const stationCluster = new Map();
      for (const s of stations) stationCluster.set(s.name, Number(s.cluster_id) || 0);
      // Ride-dot colors follow the active (finest, 260-cluster) cut when
      // the page ships one: each dot takes its origin's cluster at that
      // cut (same palette as the polygons, so dots read as belonging to
      // the filled neighborhood they sit in). Empty map -> fall back to
      // the primary
      // clustering (legacy pages).
      const nbhdPayload = activeNbhdPayload(store);
      const resCluster = stationClusterMapForNbhd(nbhdPayload);
      const resKey = `${resCluster.size}:${nbhdPayload && nbhdPayload.n_clusters}|${nbhdPayload && nbhdPayload.polygons && nbhdPayload.polygons.length}`;
      // Selection-derived origin/destination filter: while a station /
      // neighborhood / dendrogram branch is selected, only real trips
      // touching the selection render.
      const selFilter = realRideFilterForSelection(
        store,
        odRouteGeom,
        routesPayload && routesPayload.route_edges,
      );
      realRidesCtx = {
        active: true,
        payload: ridesP,
        routeGeom: odRouteGeom,
        posLookup,
        palRgb,
        stationCluster,
        resCluster,
        filter: selFilter,
      };
      // Active cut changed since the last pass (e.g. a month switch
      // shipped a different payload): recolor the in-flight pool so the
      // moving dots match the polygons now on screen (dots carry their
      // origin station name). New spawns pick the new map up in spawnRealRide.
      if (realPlayer.lastResKey !== undefined && realPlayer.lastResKey !== resKey) {
        for (const dot of realPlayer.pool) {
          const cid = resCluster.size ? (resCluster.get(dot.o) ?? 0) : null;
          const c = clusterRgbFromId(cid != null ? cid : 0, palRgb);
          dot.color = c;
          dot.rgba = [c[0], c[1], c[2], 255];
        }
      }
      realPlayer.lastResKey = resKey;
      const sig = realFilterSig(selFilter);
      // Auto-start ambient playback the first time the rides payload is ready
      // (page load), so the month of real rides animates without a play click.
      // Fires once (realAutoStartedOnLoad); a selection present at load defers
      // to the selection-driven autoplay below, and a later manual pause is
      // respected because the flag blocks any restart.
      if (!quadMode && !realAutoStartedOnLoad && !selFilter) {
        realAutoStartedOnLoad = true;
        if (!realPlayer.playing) {
          realPlayer.playing = true;
          realPlayer.lastFrameTs = 0;
          store.show_real_rides.set(true);
          emit('show_real_rides', true);
        }
        ensureRidesAnimating();
      }
      __dbg.lastBuild = {
        t: Math.round(performance.now()),
        realActive: true,
        showReal: Boolean(store.show_real_rides.get()),
        pool: realPlayer.pool.length,
        cursor: realPlayer.spawnCursor,
        poolT: ridesP.t.length,
        simT: Math.round(realPlayer.simT),
        playing: realPlayer.playing,
      };
      if (sig !== lastRealFilterSig) {
        const wasFiltering = Boolean(lastRealFilterSig);
        lastRealFilterSig = sig;
        // Filter changed: dots in flight may belong to the old selection.
        clearRealRidePool();
        realPlayer.spawnCursor = upperBoundSorted(ridesP.t, realPlayer.simT);
        if (selFilter) {
          // Selection mode: real observed trips only. If playback isn't
          // running, start it so the filtered rides are visible without a
          // second click on the play button.
          if (!realPlayer.playing) {
            const endT = (Number(ridesP.hours) | 0) * 3600 - 1;
            if (realPlayer.simT >= endT) {
              realPlayer.simT = 0;
              realPlayer.spawnCursor = 0;
            }
            realPlayer.playing = true;
            realPlayer.lastFrameTs = 0;
            realAutoPlayed = true;
            store.show_real_rides.set(true);
            emit('show_real_rides', true);
          }
          seedActiveRealRides();
        } else if (realAutoPlayed && wasFiltering) {
          // Selection cleared: stop the auto-started playback (a manual
          // play sets realAutoPlayed = false and is left alone).
          realAutoPlayed = false;
          realPlayer.playing = false;
          store.show_real_rides.set(false);
          emit('show_real_rides', false);
        } else if (realPlayer.playing || realPlayer.simT > 0) {
          seedActiveRealRides();
        }
        stylePlayerPlayBtn();
      }
      if (realPlayer.pendingSeed) {
        // A scrub happened before this context existed (player bar shows as
        // soon as the payload lands); seed the in-flight window now.
        realPlayer.pendingSeed = false;
        clearRealRidePool();
        realPlayer.spawnCursor = upperBoundSorted(ridesP.t, realPlayer.simT);
        seedActiveRealRides();
      }
      // The play button can flip show_real_rides between renders; make
      // sure the animation loop picks the new state up on this pass.
      ensureRidesAnimating();
    } else {
      lastRealFilterSig = '';
      realRidesCtx = {
        active: false,
        payload: null,
        routeGeom: null,
        posLookup: {},
        palRgb: [],
        stationCluster: null,
        filter: null,
      };
    }

    // ---- Alpha-shape neighborhood polygons (rendered below stations) ----
    // The active payload is the finest (260-cluster) cut when
    // nbhd_resolutions ships; with none shipped this is the legacy
    // single-resolution `cluster_polygons` sliced by alpha_index.
    const cp = activeNbhdPayload(store);
    const resList = store.nbhd_resolutions.get();
    const hasRes = Array.isArray(resList) && resList.length > 0;
    // Layer key: the active cut's cluster count (stable, since the
    // definition never changes) so deck.gl replaces the layer wholesale
    // when the payload changes, instead of streaming stale buffers.
    const resKey = hasRes ? Number(cp.n_clusters) || 0 : -1;
    const showNbhd = store.show_neighborhoods.get();
    const alphaIdx = hasRes
      ? 0 // resolution payloads carry a single fixed alpha level
      : Math.max(0, Math.min((cp.levels_miles?.length || 1) - 1, Number(store.alpha_index.get()) | 0));
    // polyData: one entry per (cluster, polygon-part). Rings are geographic
    // only now (the old geo<->UMAP vertex morph went with the spatial_mix
    // slider); the Neighborhood opacity slider scales the fill alpha.
    const polyData = [];
    if (showNbhd && Array.isArray(cp.polygons) && cp.polygons.length) {
      for (const cluster of cp.polygons) {
        const byLevel = cluster.by_level || [];
        const polys = byLevel[alphaIdx] || [];
        for (let pi = 0; pi < polys.length; pi += 1) {
          const p = polys[pi];
          polyData.push({
            cluster_id: cluster.cluster_id,
            poly_id: pi,
            polygon: p.geo || [],
          });
        }
      }
    }

    // Stable cache key for `derivedClusters` so deck.gl can detect changes via
    // updateTriggers (Set identity isn't enough — we need a value-based key).
    const derivedKey = [...derivedClusters].sort((a, b) => a - b).join(',');
    const isDerived = (cid) => derivedClusters.has(cid);
    // The user-controlled Neighborhood opacity slider (nbhd_opacity_mult,
    // 0..1) is the layer's opacity fraction: 0 = fully transparent,
    // 1 = full opacity, default 0.65. (Neighborhoods are filled-only
    // now — the outline/stroke is disabled — so the slider has a
    // single thing to scale.)
    const nbhdOpacityMult = Math.max(0, Math.min(1, Number(store.nbhd_opacity_mult.get()) || 0));
    const nbhdFade = nbhdOpacityMult;
    // Neighborhoods render as FILLED polygons (no outline — the stroke is
    // disabled below), so the fill carries the whole visual. The slider
    // sets the idle fill alpha directly (255 * opacity); hovered/selected
    // fills run brighter and the rest dimmer by fixed factors (the old
    // 215/150 and 55/150 ratios), so selected regions read as filled
    // areas while the stations inside stay legible.
    //
    // IMPORTANT: the opacity slider scales the fill ALPHA only. Alpha alone
    // still takes the fills to fully transparent at slider=0, so the slider
    // keeps full control without any width games.
    const NBHD_HOVER_FACTOR = 215 / 150;
    const NBHD_DIM_FACTOR = 55 / 150;
    // Including alphaIdx in the layer id means a resolution change replaces
    // the layer wholesale instead of streaming new polygon buffers into the
    // existing one. Without this, deck.gl tries to interpolate attribute
    // transitions across mismatched vertex counts and you see a flicker on
    // every slider step.
    const polygons = new PolygonLayer({
      id: `bike-cluster-nbhd-${resKey}-${alphaIdx}`,
      data: polyData,
      visible: showNbhd && polyData.length > 0 && nbhdFade > 0.001,
      // Pick while the layer is meaningfully present: not dialed to
      // (near-)transparent. The opacity threshold is intentionally low so
      // hover still works at low settings.
      pickable: nbhdOpacityMult > 0.05,
      // Filled-only neighborhoods: the stroke is off so no outline reads, and
      // the fill carries the visual. `filled` stays true so the interior is
      // pickable and NBHD polygon clicks keep working.
      stroked: false,
      filled: true,
      lineWidthUnits: 'pixels',
      getPolygon: (d) => d.polygon,
      getFillColor: (d) => {
        const [r, g, b] = clusterRgbFromId(d.cluster_id, palRgb);
        const factor = !hasDerived
          ? 1
          : isDerived(d.cluster_id) ? NBHD_HOVER_FACTOR : NBHD_DIM_FACTOR;
        return [r, g, b, Math.min(255, Math.round(255 * nbhdFade * factor))];
      },
      getLineColor: (d) => {
        // Stroke is disabled (stroked: false), but keep a sane color so any
        // future re-enable doesn't fall back to black.
        const [r, g, b] = clusterRgbFromId(d.cluster_id, palRgb);
        return [r, g, b, 0];
      },
      getLineWidth: () => 0,
      transitions: {
        getFillColor: 250,
        getLineColor: 250,
        getLineWidth: 250,
      },
      updateTriggers: {
        // alphaIdx is not here — the layer id already changes with it, so
        // deck.gl will instantiate a fresh layer rather than retriggering
        // attribute updates against stale geometry.
        getFillColor: [derivedKey, palRgb, nbhdOpacityMult, renderVersion],
        getLineColor: [derivedKey, palRgb, nbhdOpacityMult, renderVersion],
        getLineWidth: [derivedKey, nbhdOpacityMult, renderVersion],
        getPolygon: [renderVersion],
      },
      onHover: (info) => {
        const cid = info.object ? info.object.cluster_id : null;
        if (store.hovered_cluster.get() !== cid) {
          store.hovered_cluster.set(cid);
          scheduleRender();
        }
        if (cid != null) showNbhdTip(cid, info.x, info.y);
        else hideNbhdTip();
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
          // Unpin + clear any Clustergram-originated selection too, so
          // the next compute pass can't resurrect it from stale inputs.
          clearMapSelection();
          scheduleRender();
          log(store, 'nbhd click -> unpin');
          return;
        }
        // Multi-resolution payloads carry each cluster's member station
        // names (`members`) — their cluster ids don't match the station
        // dots' primary cluster_id, so the highlight uses those directly.
        const entry = (cp.polygons || []).find((p) => Number(p.cluster_id) === cid);
        const hl = highlightsForNbhdCluster(cid, store, entry && entry.members);
        if (!hl.length) {
          store.pinned_cluster.set(null);
          scheduleRender();
          log(store, 'nbhd click: no stations in cluster', cid);
          return;
        }
        store.pinned_cluster.set(cid);
        // Drop any lingering Clustergram link inputs (click_info,
        // selected_rows/cols, axis slice) so the next
        // computeStateFromInputs pass can't re-apply a stale selection
        // and wipe this NBHD pin.
        clearLinkInputs();
        setDerivedState(store, {
          focus: '',
          highlights: hl,
          edges: [],
          kind: 'nbhd_cluster',
        });
        scheduleRender();
        log(store, 'nbhd click -> pin + dendro-style rides', cid, 'stations', hl.length);
      },
    });

    // Force a new data container each render so style-only updates always propagate
    const pointData = stations.map((d) => d);

    const showStations = store.show_stations.get();
    const stationSizeMult = Math.max(0.05, Number(store.station_size_mult.get()) || 1);
    // Dark-gray outline for emphasized stations (category-highlighted,
    // hover/pin cluster). Focused-station neighbors get no outline — the
    // red/blue direction circles carry the emphasis instead. The outline
    // sits over the fill, so it reads cleanly against any cluster color or
    // basemap shade — the main reason it exists is to make small dots
    // discoverable at low zoom without having to crank the radius.
    const STATION_STROKE = [44, 50, 60];
    const isStationEmphasized = (d) => {
      const n = d.name;
      if (focus) return n === focus || out.has(n) || inn.has(n);
      if (highlights.size > 0) return highlights.has(n);
      if (stationFocusCluster != null) return d.cluster_id === stationFocusCluster;
      return false;
    };
    // Stations-opacity multiplier (the left topbar's combined Stations
    // toggle+slider row): scales every station fill/stroke alpha. 1.0 =
    // untouched. Applied as a post-process on the RGBA results so the
    // focus/traffic/highlight color logic below stays unchanged.
    const stationOpacityMult = Math.max(
      0, Math.min(1, Number(store.station_opacity_mult.get()) || 0),
    );
    const withStationOpacity = (rgba) => [
      rgba[0], rgba[1], rgba[2],
      Math.round((rgba[3] == null ? 255 : rgba[3]) * stationOpacityMult),
    ];
    // Station dot colors follow the active (finest, 260-cluster)
    // neighborhood cut, so a dot's hue matches the polygon under it
    // and the ride dots spawned from it. Stations in clusters too
    // small to draw a polygon (<3 stations) have no 260-cut member
    // entry and fall back to their primary `cluster_id`.
    const nbhdClusterMap = stationClusterMapForNbhd(activeNbhdPayload(store));
    const nbhdId = (d) => nbhdClusterMap.get(d.name) ?? d.cluster_id;
    const stationFill = (d) => {
      const n = d.name;
      // Focus / traffic: hub + neighbors keep their cluster color (the
      // separate transparent red/blue direction circles carry the
      // in/out split — no red↔blue blend); unconnected stations dim.
      if (focus) {
        if (n === focus || out.has(n) || inn.has(n)) {
          return clusterFillColor(nbhdId(d), palRgb);
        }
        return TRAFFIC_UNCONNECTED_RGBA;
      }
      if (highlights.size > 0) {
        const c = clusterFillColor(nbhdId(d), palRgb);
        if (highlights.has(n)) return [c[0], c[1], c[2], 242];
        return [c[0], c[1], c[2], 36];
      }
      if (stationFocusCluster != null) {
        if (d.cluster_id === stationFocusCluster) return clusterFillWithAlpha(nbhdId(d), 248, palRgb);
        return clusterFillWithAlpha(nbhdId(d), 50, palRgb);
      }
      return clusterFillColor(nbhdId(d), palRgb);
    };
    const points = new ScatterplotLayer({
      id: 'bike-stations',
      data: pointData,
      visible: showStations,
      pickable: showStations,
      radiusUnits: 'meters',
      // Low-ish min-pixel floor so dots still shrink at low zooms;
      // selected/focus stations stay readable via their larger meter radii.
      radiusMinPixels: 1.1 * stationSizeMult,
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
        else if (highlights.has(n)) r = 48;
        // Small idle/selected dots: the neighborhood fills and street routes
        // carry the view; stations are context (and pick targets), not blobs.
        else r = hasSel ? 34 : 44;
        return r * stationSizeMult;
      },
      // No black outlines on the focus station's o/d neighbors: the
      // red/blue direction circles carry the emphasis instead. Other
      // emphasis kinds (highlights, cluster focus) keep the outline.
      getLineColor: (d) =>
        focus || !isStationEmphasized(d)
          ? [0, 0, 0, 0]
          : withStationOpacity([...STATION_STROKE, 220]),
      getLineWidth: (d) => (focus || !isStationEmphasized(d) ? 0 : 1.5),
      getFillColor: (d) => withStationOpacity(stationFill(d)),
      transitions: {
        getFillColor: 400,
        getRadius: 400,
        getLineColor: 250,
        getLineWidth: 250,
      },
      updateTriggers: {
        getRadius: [styleKey, stationSizeMult, renderVersion],
        getFillColor: [styleKey, stationOpacityMult, renderVersion],
        getLineColor: [styleKey, stationOpacityMult, renderVersion],
        getLineWidth: [styleKey, renderVersion],
        getPosition: [renderVersion],
      },
      onHover: (info) => {
        // Hover only updates the cluster highlight; the single station
        // tooltip (name + cluster name) comes from the Deck getTooltip.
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
          // Clicking the focused station again reverts — including any
          // Clustergram-originated selection behind it (clearLinkInputs
          // empties the link inputs so compute can't resurrect it).
          clearMapSelection();
          scheduleRender();
          log(store, 'map toggle off', n);
          return;
        }
        const rowNames = store.cg_row_names.get() || [];
        const colNames = store.cg_col_names.get() || [];
        // Map-only mode (demo_map_only.html): no Clustergram is linked, so
        // the axis lists are empty and a slice request would have no
        // responder. The transition matrix's top-K table still ships
        // (transition_topk), so focus the station directly and synthesize
        // the in/out edges the slice would have returned — same Doppler
        // route highlight + hub/neighbor blending as the linked view.
        if (!rowNames.length && !colNames.length) {
          const edges = topkEdgesForStation(store.transition_topk.get() || {}, n);
          setDerivedState(store, { focus: n, highlights: [n], edges });
          lastActionKey = null;
          scheduleRender();
          log(store, 'map click (map-only) -> station focus', n, 'edges', edges.length);
          return;
        }
        const rowIx = findAxisIndex(rowNames, n);
        const colIx = findAxisIndex(colNames, n);
        // Streets-matrix map click: the row axis holds street names, so a
        // name absent from the column axis (stations) is a street —
        // highlight its polyline instead of asking for a missing cell.
        if (rowIx >= 0 && colIx < 0) {
          const name = String(rowNames[rowIx] || '').trim();
          const actionKey = `street:${name}`;
          if (actionKey === lastActionKey && linkInteractionSeq !== lastActionSeq) {
            clearMapSelection();
            scheduleRender();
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
        // Map takes over: empty the Clustergram link inputs first so
        // a stale dendro/street/label selection can't re-apply over
        // this focus on the next compute pass (the slice result that
        // follows re-populates matrix_axis_slice).
        clearLinkInputs();
        pushRowColMatrixSliceRequest(emit, rowIx, colIx);
        setDerivedState(store, { focus: n, highlights: [n], edges: [] });
        scheduleRender();
        log(store, 'map click -> row_col request', n, rowIx, colIx);
      },
    });

    // Separate transparent red (outgoing) / blue (incoming) circles over
    // each focus neighbor, sized by that direction's share of rides
    // (sqrt-scaled against the strongest link, same normalization as
    // linkedRadius). Drawn above the station dots; non-pickable so
    // station picking still falls through. Only when a station is
    // focused — other selection kinds keep their highlight fills.
    const directionCircleLayers = [];
    if (focus && (out.size || inn.size)) {
      const dirLayer = (id, weights, rgb) => {
        const data = [];
        for (const [name, w] of weights) {
          if (!posLookup[name]) continue;
          data.push({ name, w: Math.max(0, Math.min(1, Number(w) || 0)) });
        }
        if (!data.length) return null;
        return new ScatterplotLayer({
          id,
          data,
          pickable: false,
          radiusUnits: 'meters',
          radiusMinPixels: 0,
          radiusMaxPixels: 48 * stationSizeMult,
          stroked: false,
          getPosition: (d) => posLookup[d.name],
          getRadius: (d) => (30 + 110 * Math.sqrt(d.w)) * stationSizeMult,
          getFillColor: () => [...rgb, 115],
          updateTriggers: {
            getRadius: [styleKey, stationSizeMult, renderVersion],
            getPosition: [renderVersion],
          },
        });
      };
      const outLayer = dirLayer('bike-flow-out', out, FLOW_OUT_RGB);
      const inLayer = dirLayer('bike-flow-in', inn, FLOW_IN_RGB);
      if (outLayer) directionCircleLayers.push(outLayer);
      if (inLayer) directionCircleLayers.push(inLayer);
    }

    const basemapOpacity = Math.max(
      0,
      Math.min(1, Number(store.basemap_opacity_mult.get()) || 0),
    );
    // The Map slider controls geographic context (basemap tile alpha).
    const basemapAlpha = store.basemap_on.get() ? Math.round(255 * basemapOpacity) : 0;
    // Street-traffic polylines, drawn between the neighborhood polygons and
    // the selection highlights. Null when routes are off.
    // (Intersection hotspot dots were removed — they sat
    // on the routes in the same red and read as clutter; the moving ride dots
    // are the wanted signal.)
    // A street or station selection hides the full red traffic network so the
    // selection's own highlight reads cleanly — a street's polyline, a
    // station's Doppler in/out routes. The whole network would otherwise
    // drown the highlight out (same treatment for both selection kinds).
    const selHidesTraffic =
      (selectionKind === 'street' &&
        !!(routeHighlight && routeHighlight.streets && routeHighlight.streets.size)) ||
      (selectionKind === 'station' && Boolean(String(focus || '').trim()));
    const routeStreetLayer = routesActive && !selHidesTraffic
      ? makeRouteTrafficLayer(routesPayload, store.routes_opacity_mult.get(), (edge) => {
          // Road-segment click: select the street (its polyline glows and
          // the ride player filters to trips using it). Clicking the
          // selected street again clears the selection.
          const street = String((edge && edge.street) || '').trim();
          if (!street) return;
          if (
            store.selection_kind.get() === 'street' &&
            (store.highlights.get() || [])[0] === street
          ) {
            clearMapSelection();
            scheduleRender();
            log(store, 'road click -> clear street selection', street);
            return;
          }
          clearLinkInputs();
          setDerivedState(store, { focus: '', highlights: [street], edges: [], kind: 'street' });
          scheduleRender();
          log(store, 'road click -> street selection', street);
        })
      : null;
    // Bike infrastructure: independent of the Routes toggle and of selections
    // (it stays visible while a selection hides the red network — it *is* the
    // geographic framing). Green protected bookends + lighter painted kinds,
    // scaled by the Lanes opacity slider and gated by the kind buttons.
    const infraLayer = store.lanes_on.get()
      ? makeInfraLayer(routesPayload, store.infra_opacity_mult.get(), {
          protected: store.infra_show_protected.get(),
          painted: store.infra_show_painted.get(),
        })
      : null;
    // "Gaps" candidates: bright-orange runs of high-traffic street with no
    // protected/painted infrastructure nearby (computed offline, streamed from
    // the month sidecar's candidates.parquet). Drawn ABOVE the red network so
    // it reads even on the busy corridors it flags; GAPS button toggles it
    // (off by default — the infrastructure framing is the default view).
    const candidateLayer = store.infra_show_gaps.get() && store.lanes_on.get()
      ? makeCandidateLayer(store.candidates.get())
      : null;
    // Proposed new-station locations: same GAPS toggle as the lane
    // proposals, drawn above them as orange outline rings.
    const stationGapLayer = store.infra_show_gaps.get() && store.lanes_on.get()
      ? makeStationGapLayer(store.station_gaps.get())
      : null;
    // Selection rule: a single station or single matrix cell draws its real
    // route(s); a *multi-station* selection (neighborhood polygon, dendrogram
    // branch, category band) instead filters the real-ride player to trips
    // touching the set (see realRideFilterForSelection) and draws no route
    // polylines — the filtered ride dots *are* the in/out traffic view.
    const multiStationSel = isMultiStationSelection(selectionKind);
    const highlightData = routesActive && !multiStationSel
      ? computeHighlightRows(
          routesPayload,
          routeHighlight,
          store.transition_topk.get(),
        )
      : [];
    // Selection-driven route highlight: probability-colored polylines for the
    // selection's real street routes (station click = the station's strongest
    // in/out routes, dendrogram click = the routes inside the selection).
    // This is the *only* selection flow rendering — the straight crow-flies
    // flow lines were removed entirely. Highlighting is meaningful only while
    // routes are visible.
    const highlightLayers = makeRouteHighlightLayers(highlightData, 1);

    // Non-rides layers in render order. We cache this so the rides rAF
    // can append a fresh rides layer without redoing the work above.
    const nonRides = [
      basemapLayer(
        basemapAlpha,
        String(store.basemap_url.get() || ''),
        Number(store.basemap_tile_size.get()) || 256,
      ),
      polygons,
      ...(infraLayer ? [infraLayer] : []),
      ...(routeStreetLayer ? [routeStreetLayer] : []),
      ...(candidateLayer ? [candidateLayer] : []),
      ...(stationGapLayer ? [stationGapLayer] : []),
      ...(highlightLayers || []),
      points,
      ...directionCircleLayers,
    ];
    cachedNonRidesLayers = nonRides;
    const extraLayers = [];
    // Match the animation loop's condition (ridesTick uses
    // `show_real_rides && active`) so the render pass and the loop never
    // disagree about whether the rides layer is present — divergence here is
    // what let one writer strip the layer the other had just added.
    if (store.show_real_rides.get() && realRidesCtx.active) {
      const realLayer = makeRealRidesLayer();
      if (realLayer) extraLayers.push(realLayer);
    }
    // Start (or keep) the rides animation loop as soon as its conditions
    // are met: the show_real_rides / rides_payload subscriptions fire from
    // syncFromModel *before* this first buildLayers pass sets
    // realRidesCtx.active, so without this call the ride layer renders once
    // as static dots and never animates. (ensureRidesAnimating is a no-op
    // when a tick is already pending or nothing is enabled.)
    ensureRidesAnimating();
    if (extraLayers.length) {
      // Rides ride on top of everything (nbhd < roads < stations <
      // riders); they are non-pickable, so station/road picking still
      // falls through to the layers beneath.
      return [...nonRides, ...extraLayers];
    }
    return nonRides;
  };

  let pendingProps = null;

  const prepareDeckProps = () => {
    const stations = store.stations.get() || [];
    // Quad and map-only full-page modes fill the viewport, so size the canvas
    // to the window; split-view mode (fill_parent) fills its ipywidgets pane
    // (the demo page's CSS grid owns the proportions); solo mode uses the
    // synced width/height traitlets.
    const fillsViewport = quadMode || fullPage;
    const fillPane = !fillsViewport && Boolean(store.fill_parent.get());
    let w;
    let h;
    if (fillsViewport) {
      w = window.innerWidth;
      h = window.innerHeight;
    } else if (fillPane) {
      // The host div is sized by the page's layout (percentage/vh); take
      // whatever it gives us, clamped so a collapsed box can't render NaN.
      const host = root.parentElement;
      w = Math.max(320, Math.round((host && host.clientWidth) || Number(store.width.get()) || 560));
      h = Math.max(240, Math.round((host && host.clientHeight) || Number(store.height.get()) || 800));
    } else {
      w = Number(store.width.get() || 560);
      h = Number(store.height.get() || 800);
    }
    root.style.width = fillPane ? '100%' : `${w}px`;
    root.style.height = fillPane ? '100%' : `${h}px`;
    // Canvas takes whatever's left after the toolbar (and the playback bar
    // when a rides_payload ships); clamp to a sane minimum so very-short
    // widgets still render *something*. Quad mode hides both bars, so the
    // canvas takes the full widget height.
    const canvasH = quadMode
      ? h
      : Math.max(
          120,
          h - TOPBAR_HEIGHT - (playerBarVisible ? PLAYER_BAR_HEIGHT : 0),
        );
    mapHolder.style.width = `${w}px`;
    mapHolder.style.height = `${canvasH}px`;

    const props = {
      parent: mapHolder,
      width: w,
      height: canvasH,
      controller: { doubleClickZoom: false },
      // Quad view only: report zoom changes so the parent can rebroadcast them
      // to the other maps (zoom sync, pan stays independent). Guarded against
      // the echo of a zoom command we just applied. Omitted in solo mode.
      ...(quadMode
        ? {
            onViewStateChange: ({ viewState }) => {
              if (Date.now() - quadSync.applyingZoom < 300) return;
              const z = Number(viewState && viewState.zoom);
              if (Number.isFinite(z) && Math.abs(z - lastReportedZoom) > 0.005) {
                lastReportedZoom = z;
                postToParent({ quadEvent: true, type: 'zoom', zoom: z });
              }
            },
          }
        : {}),
      layers: buildLayers(),
      // Clicking empty map space reverts any selection (station, street,
      // dendrogram, category, NBHD pin — including ones made in the
      // Clustergram). Layer onClick handlers fire with an object for
      // station/polygon picks, so only object-less clicks land here.
      onClick: (info) => {
        if (info && info.object) return;
        const hasSelection = Boolean(store.focus.get())
          || (store.highlights.get() || []).length > 0
          || (store.edges.get() || []).length > 0
          || store.pinned_cluster.get() != null;
        if (!hasSelection) return;
        clearMapSelection();
        scheduleRender();
        log(store, 'map empty click -> clear selection');
      },
      getTooltip: ({ object, layer }) => {
        if (!object) return null;
        const tipStyle = {
          backgroundColor: 'rgba(255,255,255,0.94)',
          color: '#1a1d24',
          padding: '6px 10px',
          borderRadius: '4px',
          boxShadow: '0 1px 4px rgba(0,0,0,0.18)',
        };
        if (layer.id === 'bike-route-streets') {
          // Road segment: street name + estimated monthly rides on it.
          const street = String(object.street || '').trim();
          const vol = Math.round(Number(object.volume) || 0);
          const html =
            `<div style="font:12px system-ui,sans-serif;"><b>${street || 'Unnamed street'}</b>` +
            `<br/><span style="color:#666;">≈ ${vol.toLocaleString('en-US')} rides/month</span></div>`;
          return { html, style: tipStyle };
        }
        if (layer.id !== 'bike-stations') return null;
        // One combined tooltip: station (intersection) name + the name
        // of its neighborhood cluster (the floating nbhd-name tooltip
        // that used to overlap this one is gone from station hover).
        const nm = object.name != null ? String(object.name) : '';
        const nbhdPayload = activeNbhdPayload(store);
        const clusterId =
          stationClusterMapForNbhd(nbhdPayload).get(object.name) ?? object.cluster_id;
        const names = (nbhdPayload && nbhdPayload.names) || {};
        const clusterName = names[clusterId] != null ? names[clusterId] : names[String(clusterId)];
        const clusterLine =
          clusterName ? `<br/><span style="color:#666;">${clusterName}</span>` : '';
        const html = `<div style="font:12px system-ui,sans-serif;"><b>${nm}</b>${clusterLine}</div>`;
        return { html, style: tipStyle };
      },
    };

    if (!deck) {
      const initialViewState = fitViewState(
        stations,
        store.fit_zoom_min.get(),
        store.fit_center_lat.get(),
        store.fit_center_lng.get(),
      );
      deck = new Deck({ ...props, initialViewState });
      lastFitCenter = {
        latitude: initialViewState.latitude,
        longitude: initialViewState.longitude,
      };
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

  // Animate the camera to the new station set on a month/city switch.
  // The deck is otherwise uncontrolled, so without this the routes
  // stream in for the new city while the camera stays on the old one.
  // Cross-city hops (Boston -> NYC is ~3 degrees away) get the wide
  // two-phase flight; same-city month switches get a gentle re-fit;
  // negligible shifts (clustergram link pushes) stay put.
  const flyToFit = () => {
    if (!deck || quadMode) return;
    const stations = store.stations.get() || [];
    if (!stations.length) return;
    const target = fitViewState(
      stations,
      store.fit_zoom_min.get(),
      store.fit_center_lat.get(),
      store.fit_center_lng.get(),
    );
    if (!lastFitCenter) {
      lastFitCenter = target;
      return;
    }
    const shift = Math.max(
      Math.abs(target.latitude - lastFitCenter.latitude),
      Math.abs(target.longitude - lastFitCenter.longitude),
    );
    // Cross-city hops get the wide two-phase flight; same-city month
    // switches (bar clicks) get a gentle re-fit to the new month's
    // fitted view so the update visibly plays too, without yanking
    // the camera out to continental zoom. Negligible shifts (e.g.
    // clustergram link pushes with identical stations) stay put.
    if (shift <= 0.02) return;
    const wide = shift > 0.5;
    lastFitCenter = target;
    // Drive the flight ourselves with requestAnimationFrame rather
    // than a single transitionDuration setProps: the flight is visibly
    // smooth and each frame's viewState is explicit. Landing is
    // handled separately below (see the initialViewState note).
    // deck.viewState is flat (the initialViewState) until the first
    // controller event, after which it nests the live state under the
    // view id ('default-view') while the flat keys stay stale. Prefer
    // the nested live state so the flight starts from where the user
    // actually is, not from the initial landing.
    const rawStart = deck.viewState || {};
    const start = rawStart['default-view'] || rawStart;
    const from = {
      longitude: Number(start.longitude),
      latitude: Number(start.latitude),
      zoom: Number(start.zoom),
      bearing: Number(start.bearing || 0),
      pitch: Number(start.pitch || 0),
    };
    if (![from.longitude, from.latitude, from.zoom].every(Number.isFinite)) {
      deck.setProps({ viewState: { ...target } }); // no sane start: jump
      return;
    }
    if (flyRaf) cancelAnimationFrame(flyRaf);
    // Wide (cross-city) flight: back to the deck.gl FlyToInterpolator
    // flight-path — it dips the zoom out and follows a curved path
    // between the cities instead of a straight lat/lng line (the
    // two-phase midpoint glide it replaced read flat). Gentle
    // (same-city) flights keep the straight smoothstep re-fit: a
    // sub-degree hop has no flight path worth dipping for.
    const DURATION = wide ? 2000 : 900;
    const width = mapHolder.clientWidth || 800;
    const height = mapHolder.clientHeight || 600;
    const interpolator = wide ? new FlyToInterpolator() : null;
    const smooth = (x) => x * x * (3 - 2 * x); // smoothstep easing
    const t0 = performance.now();
    const step = (now) => {
      const t = Math.min(1, (now - t0) / DURATION);
      let lat;
      let lng;
      let zoom;
      let bearing = from.bearing + (target.bearing - from.bearing) * t;
      let pitch = from.pitch + (target.pitch - from.pitch) * t;
      if (wide) {
        const vs = interpolator.interpolateProps(
          { ...from, width, height },
          { ...target, width, height },
          t,
        );
        lng = vs.longitude;
        lat = vs.latitude;
        zoom = vs.zoom;
        bearing = vs.bearing || 0;
        pitch = vs.pitch || 0;
      } else {
        const u = smooth(t);
        lat = from.latitude + (target.latitude - from.latitude) * u;
        lng = from.longitude + (target.longitude - from.longitude) * u;
        zoom = from.zoom + (target.zoom - from.zoom) * u;
      }
      deck.setProps({
        viewState: {
          longitude: lng,
          latitude: lat,
          zoom,
          bearing,
          pitch,
        },
      });
      if (t < 1) {
        flyRaf = requestAnimationFrame(step);
      } else {
        flyRaf = 0;
        // Land via initialViewState: Deck.setProps overwrites its
        // internal viewState when initialViewState changes (the only
        // programmatic path that does — manual viewState flights never
        // fire controller events, so the internal state would otherwise
        // stay on the pre-flight city). Releasing viewState then falls
        // back to that internal state, i.e. the landing spot, and
        // pan/zoom resumes from there. A forced redraw gives the
        // TileLayer a fresh update pass at the landing viewport.
        deck.setProps({ initialViewState: { ...target }, viewState: undefined });
        if (typeof deck.redraw === 'function') deck.redraw(true);
        scheduleRender();
        // Arrived: if the ride animation was playing when the flight
        // started, make sure its loop is running at the destination
        // (the rides_payload swap mid-flight can reset it; the
        // subscribe handler restores the playhead, this restarts the
        // loop if it died during the hop).
        ensureRidesAnimating();
      }
    };
    flyRaf = requestAnimationFrame(step);
  };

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
    store.infra_opacity_mult,
    store.candidates,
    store.station_gaps,
    store.cluster_polygons,
    store.nbhd_resolutions,
    store.fill_parent,
    store.alpha_index,
    store.show_neighborhoods,
    store.show_stations,
    store.pinned_cluster,
    store.station_size_mult,
    store.basemap_opacity_mult,
    store.nbhd_opacity_mult,
    store.routes_opacity_mult,
    store.station_opacity_mult,
    store.routes_payload,
    store.show_routes,
    store.rides_payload,
    store.show_real_rides,
    store.selection_kind,
  ].forEach((obs) => obs.subscribe(() => scheduleRender(), { immediate: false }));

  // ---- Real-ride playback animation loop --------------------------------
  // Standalone rAF that only swaps the animated rides layer in; all other
  // layers come from the cached `cachedNonRidesLayers`. This bypasses
  // computeStateFromInputs / prepareDeckProps / deck.redraw entirely
  // each frame, which is what made hover/click feel jammed when rides
  // were on (the main pipeline was being re-run 60×/sec).
  let ridesRaf = 0;
  let lastRidesFrameMs = 0;
  let lastUiTick = -1;
  const updatePlayerUi = () => {
    // Fall back to the store payload: the scrub handler can call this
    // before a render pass has populated realRidesCtx.
    const p = realRidesCtx.payload || store.rides_payload.get();
    if (!isValidRidesPayload(p)) return;
    // The clock ticks every simulated 5 minutes (the scrubber still
    // steps by hour). Skip DOM writes on the frames in between ticks.
    const tick = Math.floor(realPlayer.simT / 300);
    if (tick === lastUiTick) return;
    lastUiTick = tick;
    const hour = Math.max(
      0,
      Math.min((Number(p.hours) | 0) - 1, Math.floor(realPlayer.simT / 3600)),
    );
    if (playerScrub.value !== String(hour)) playerScrub.value = String(hour);
    playerTimeEl.textContent = fmtPlayerTime((Number(p.t0) || 0) + tick * 300);
  };
  const stylePlayerPlayBtn = () => {
    playerPlayBtn.textContent = realPlayer.playing ? '\u23f8' : '\u25b6';
    playerPlayBtn.style.background = realPlayer.playing ? '#1f77b4' : '#fff';
    playerPlayBtn.style.color = realPlayer.playing ? '#fff' : '#444';
    playerPlayBtn.style.borderColor = realPlayer.playing ? '#1f77b4' : '#ccc';
  };
  const ridesTick = () => {
    ridesRaf = 0;
    if (!deck) return;
    const realOn = store.show_real_rides.get() && realRidesCtx.active;
    if (!realOn) return;
    // Throttle to ~30fps (see REAL_RIDE_FRAME_INTERVAL_MS): positions are
    // wall-clock derived, so a skipped frame costs nothing but a coarser
    // update. Keep the loop alive for the next interval.
    const nowMs = performance.now();
    if (nowMs - lastRidesFrameMs < REAL_RIDE_FRAME_INTERVAL_MS) {
      ridesRaf = requestAnimationFrame(ridesTick);
      return;
    }
    lastRidesFrameMs = nowMs;
    // One bad frame must not kill the player loop for the rest of the
    // session: a throw here used to leave ridesRaf at 0 with no restart
    // path until the next full render pass. Log once, keep ticking — the
    // next good frame recovers on its own.
    try {
      const extraLayers = [];
      const realLayer = makeRealRidesLayer();
      if (realLayer) extraLayers.push(realLayer);
      if (extraLayers.length && cachedNonRidesLayers.length) {
        // Rides on top of everything (nbhd < roads < stations < riders);
        // non-pickable, so station/road picking falls through.
        const layers = [...cachedNonRidesLayers, ...extraLayers];
        deck.setProps({ layers });
        // deck.gl's setProps only queues `_nextLayers` — nothing else is
        // guaranteed to flush it to the canvas. Without this forced paint the
        // ride dots never reached the GPU from the tick loop and only appeared
        // after the next slider/full-render pass (applyDeckProps), which pairs
        // setProps with redraw(true). Same proven pattern, one line.
        if (typeof deck.redraw === 'function') deck.redraw(true);
        __dbg.lastTick = {
          t: Math.round(performance.now()),
          realOn,
          extra: extraLayers.map((l) => l.id),
          total: layers.length,
          cached: cachedNonRidesLayers.length,
        };
      } else {
        __dbg.lastTick = {
          t: Math.round(performance.now()),
          realOn,
          extra: extraLayers.length,
          cached: cachedNonRidesLayers.length,
          note: 'no setProps',
        };
      }
    } catch (err) {
      if (!ridesTick.warned) {
        ridesTick.warned = true;
        console.warn('[bike-map] rides tick error (loop continues):', err);
      }
      __dbg.lastTick = { t: Math.round(performance.now()), error: String(err) };
    }
    ridesRaf = requestAnimationFrame(ridesTick);
  };
  const ensureRidesAnimating = () => {
    if (ridesRaf) return;
    const realOn = store.show_real_rides.get() && realRidesCtx.active;
    if (!realOn) return;
    ridesRaf = requestAnimationFrame(ridesTick);
  };
  store.show_real_rides.subscribe(() => ensureRidesAnimating(), { immediate: false });

  // ---- Real-ride player controls ----------------------------------------
  // The playhead advances in simulated seconds while dots age in real ms,
  // so the month plays back at "1 hour per second" by default (~12 min).
  // Shared play/pause entry point: the in-map button and the standalone
  // handle (setPlaying / togglePlayback, driven from the homepage's
  // top-bar play button via viewer.html postMessage) both go through
  // here, so the two never disagree about the playhead.
  const setPlayerPlaying = (next) => {
    // Validate from the store payload (not the render-cached ctx): the
    // player bar appears as soon as the payload lands, which can be before
    // (or between) buildLayers passes.
    const p = realRidesCtx.payload || store.rides_payload.get();
    if (!isValidRidesPayload(p)) return false;
    // Manual control: the user owns playback from here on, so clearing a
    // selection must not auto-stop their playback afterwards.
    realAutoPlayed = false;
    realPlayer.playing = Boolean(next);
    if (realPlayer.playing) {
      // Past the end of the month, restart from the beginning.
      const endT = (Number(p.hours) | 0) * 3600 - 1;
      if (realPlayer.simT >= endT) {
        realPlayer.simT = 0;
        realPlayer.spawnCursor = 0;
        clearRealRidePool();
      }
      realPlayer.lastFrameTs = 0;
      // The dot layer follows the play button; keep the traitlet in sync
      // so Python remains the source of truth.
      store.show_real_rides.set(true);
      emit('show_real_rides', true);
      ensureRidesAnimating();
    }
    // Pausing leaves show_real_rides on: the tick keeps aging the pool
    // so the scene drains instead of freezing mid-road.
    stylePlayerPlayBtn();
    return realPlayer.playing;
  };
  const togglePlayer = () => setPlayerPlaying(!realPlayer.playing);
  playerPlayBtn.addEventListener('click', togglePlayer);
  // Speed label multiplier (0.25/0.5/1/2/4) -> effective simulated rate.
  // Shared by the in-map select and the external handle (top-bar speed).
  const setPlaybackSpeed = (mult) => {
    realPlayer.speed = Math.max(0.1, REAL_RIDE_PLAYBACK_SCALE * (parseFloat(mult) || 1));
    playerSpeedSel.value = String(parseFloat(mult) || 1);
  };
  playerSpeedSel.addEventListener('change', () => {
    setPlaybackSpeed(playerSpeedSel.value);
  });
  // Seek the playhead (simulated seconds since t0), preserving the
  // playing state. Shared by the in-map scrubber and the external
  // handle (index.html's top-bar scrubber via viewer postMessage).
  const seekPlayback = (simT) => {
    const p = realRidesCtx.payload || store.rides_payload.get();
    if (!isValidRidesPayload(p)) return false;
    realPlayer.simT = Math.max(
      0,
      Math.min((Number(p.hours) | 0) * 3600 - 1, Number(simT) || 0),
    );
    realPlayer.lastFrameTs = 0;
    // Dots from the old window are stale; re-seed the rides in flight at
    // the new playhead so the hour doesn't render empty.
    clearRealRidePool();
    realPlayer.spawnCursor = upperBoundSorted(p.t, realPlayer.simT);
    if (realRidesCtx.active) {
      seedActiveRealRides();
    } else {
      // Context not built yet (first render pass pending): seed on the
      // next buildLayers instead of dropping the scrub.
      realPlayer.pendingSeed = true;
    }
    updatePlayerUi();
    return true;
  };
  playerScrub.addEventListener('input', () => {
    seekPlayback((Number(playerScrub.value) | 0) * 3600);
  });
  // Show the playback bar whenever a usable rides_payload ships (Python:
  // make_flow_widget(rides=...) or the parquet sidecar stream). On a
  // city switch the new payload replaces the old one mid-flight: keep
  // the playhead (simT, seconds since the month's t0 — the same time
  // of the month in the new city) and keep playing if it was playing.
  // A month click / screensaver advance instead requests a restart
  // (requestRestartPlayback): the next payload opens at its first
  // busy hour and plays, regardless of the previous playing state.
  // Only the very first payload opens at initialPlayheadT. Subscribed
  // last because its immediate callback invokes ensureRidesAnimating /
  // stylePlayerPlayBtn, declared above.
  let lastValidRidesPayload = null;
  let restartOnNextPayload = false;
  store.rides_payload.subscribe(
    (p) => {
      const valid = isValidRidesPayload(p);
      const hadPrevious = lastValidRidesPayload !== null;
      const wasPlaying = realPlayer.playing;
      const prevSimT = realPlayer.simT;
      // Quad mode and external-playback (embedded) hosts hide the local
      // player bar — the parent page owns the whole playback strip.
      const externalPlayback = Boolean(options.externalPlayButton);
      playerBar.style.display = valid && !quadMode && !externalPlayback ? '' : 'none';
      playerBarVisible = Boolean(valid) && !quadMode && !externalPlayback;
      realPlayer.lastFrameTs = 0;
      clearRealRidePool();
      if (valid) {
        let startT;
        if (restartOnNextPayload) {
          // Month click / screensaver advance: start this month's
          // animation from its first busy hour, playing — even if
          // the previous month was paused or had just ended.
          restartOnNextPayload = false;
          startT = initialPlayheadT(p);
          realPlayer.playing = true;
          store.show_real_rides.set(true);
          emit('show_real_rides', true);
        } else if (hadPrevious) {
          // Same month, new city (or a month switch): resume at the
          // same time of the month, clamped to the new payload's span.
          const maxT = Math.max(0, (Number(p.hours) | 0) - 1) * 3600;
          startT = Math.max(0, Math.min(prevSimT, maxT));
          // Keep the animation going: restore the playing state the
          // new payload's buildLayers pass would otherwise lose, and
          // re-enable the rides layer so the tick resumes at once.
          realPlayer.playing = wasPlaying;
          if (wasPlaying) {
            store.show_real_rides.set(true);
            emit('show_real_rides', true);
          }
        } else {
          // First payload only: open the playhead on the first hour
          // carrying real traffic instead of t=0. Months that begin
          // with a partial, near-empty first day (Boston 2026-03: a
          // single ride in the first ~10 hours) would otherwise render
          // an empty map for the first ~10-20 seconds of playback and
          // read as broken. initialPlayheadT returns 0 for months
          // dense from the start, so nothing is skipped in that case.
          realPlayer.playing = false;
          startT = initialPlayheadT(p);
        }
        realPlayer.simT = startT;
        realPlayer.spawnCursor = upperBoundSorted(p.t, startT);
        // Seed the rides in flight at the new playhead. The render context may
        // not be live yet (the payload can land before the first buildLayers),
        // so buildLayers consumes pendingSeed on its next pass.
        realPlayer.pendingSeed = true;
        playerScrub.max = String(Math.max(0, (Number(p.hours) | 0) - 1));
        playerScrub.value = String(Math.max(0, Math.floor(startT / 3600)));
        playerScrub.disabled = false;
        playerTimeEl.textContent = fmtPlayerTime((Number(p.t0) || 0) + startT);
      } else {
        realPlayer.playing = false;
        realPlayer.simT = 0;
        realPlayer.spawnCursor = 0;
        playerScrub.disabled = true;
        playerTimeEl.textContent = '--';
      }
      lastValidRidesPayload = valid ? p : null;
      stylePlayerPlayBtn();
      ensureRidesAnimating();
    },
    { immediate: true },
  );

  // ---- Quad-view sync (active only when loaded with ?quad=1) --------------
  // The parent page (quad_view.html) drives the ride clock and zoom over
  // postMessage so the four city maps stay in lockstep. Commands: play /
  // pause / seek / speed / zoom. This widget reports 'ready' (timeline length
  // + zoom) once the rides payload lands, and 'zoom' whenever the user zooms
  // (see onViewStateChange above) so the parent can rebroadcast to the others.
  if (quadMode) {
    // Current playhead under the shared clock (falls back to the local value
    // when the parent isn't driving playback).
    const quadCurrentT = () =>
      quadSync.active && quadSync.playing
        ? quadSync.simStart +
          ((Date.now() - quadSync.wallStart) / 1000) * 3600 * quadSync.speed
        : realPlayer.simT;

    // Set the zoom level while keeping this map's own center / pan.
    const applyQuadZoom = (z) => {
      if (!deck || !Number.isFinite(z)) return;
      quadSync.applyingZoom = Date.now();
      const vs = deck.viewState || {};
      deck.setProps({ viewState: { ...vs, zoom: z } });
      // Release the viewState prop shortly after so the zoom is a one-shot
      // change and the deck returns to uncontrolled mode. The rides tick calls
      // setProps({layers}) every frame; if the viewState prop persisted,
      // deck.gl (controlled mode) would re-apply the stale value on every
      // frame and fight the user's pan/zoom. Releasing lets the just-applied
      // zoom become the deck's internal state.
      window.setTimeout(() => {
        if (deck) deck.setProps({ viewState: undefined });
      }, 50);
    };

    window.addEventListener('message', (ev) => {
      const msg = ev.data;
      if (!msg || msg.quad !== true) return;
      const p = realRidesCtx.payload || store.rides_payload.get();
      const valid = isValidRidesPayload(p);
      switch (msg.cmd) {
        case 'play': {
          quadSync.active = true;
          quadSync.playing = true;
          quadSync.speed = Math.max(0.1, Number(msg.speed) || 1);
          quadSync.wallStart = Number(msg.wallStart) || Date.now();
          quadSync.simStart = Number(msg.simStart) || 0;
          realPlayer.speed = quadSync.speed;
          realPlayer.simT = quadSync.simStart;
          realPlayer.playing = true;
          realPlayer.lastFrameTs = 0;
          // Sync the spawn cursor + in-flight pool to the new playhead so a
          // loop restart (or resume) doesn't leave the cursor stranded at the
          // old position — same re-seed the scrub handler does.
          const pp = realRidesCtx.payload || store.rides_payload.get();
          if (isValidRidesPayload(pp)) {
            clearRealRidePool();
            realPlayer.spawnCursor = upperBoundSorted(pp.t, realPlayer.simT);
            if (realRidesCtx.active) seedActiveRealRides();
            else realPlayer.pendingSeed = true;
          }
          // Local observable only — the static iframe has no kernel to sync.
          store.show_real_rides.set(true);
          ensureRidesAnimating();
          stylePlayerPlayBtn();
          break;
        }
        case 'pause': {
          if (quadSync.active && quadSync.playing) {
            realPlayer.simT = quadCurrentT();
          }
          quadSync.playing = false;
          realPlayer.playing = false;
          realPlayer.lastFrameTs = 0;
          stylePlayerPlayBtn();
          break;
        }
        case 'seek': {
          const t = Math.max(0, Number(msg.t) || 0);
          realPlayer.simT = t;
          realPlayer.lastFrameTs = 0;
          if (quadSync.playing) {
            quadSync.wallStart = Date.now();
            quadSync.simStart = t;
          }
          // Re-seed the rides in flight at the new playhead (same as scrub).
          clearRealRidePool();
          if (valid) {
            realPlayer.spawnCursor = upperBoundSorted(p.t, t);
            if (realRidesCtx.active) seedActiveRealRides();
            else realPlayer.pendingSeed = true;
          }
          updatePlayerUi();
          break;
        }
        case 'speed': {
          const v = Math.max(0.1, Number(msg.v) || 1);
          if (quadSync.active && quadSync.playing) {
            // Re-anchor the shared clock at the current playhead so changing
            // speed doesn't make the month jump.
            quadSync.wallStart = Date.now();
            quadSync.simStart = quadCurrentT();
          }
          quadSync.speed = v;
          realPlayer.speed = v;
          break;
        }
        case 'zoom':
          applyQuadZoom(Number(msg.z));
          break;
        default:
          break;
      }
    });

    // Report readiness once the rides payload is usable: the timeline length
    // lets the parent compute the loop point, and the current zoom seeds sync.
    const reportQuadReady = () => {
      const p = realRidesCtx.payload || store.rides_payload.get();
      if (!isValidRidesPayload(p)) return;
      postToParent({
        quadEvent: true,
        type: 'ready',
        hours: Number(p.hours) | 0,
        zoom: deck && deck.viewState ? Number(deck.viewState.zoom) : null,
      });
    };
    store.rides_payload.subscribe(() => reportQuadReady(), { immediate: false });
    // The payload may already be present (synchronous embed) — report now too.
    reportQuadReady();

    // Re-fit the canvas when the iframe is resized (the quad page's window
    // resizing changes each cell's size). deck.gl picks up the new
    // width/height through the next prepareDeckProps pass.
    window.addEventListener('resize', () => scheduleRender());
  }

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
    if (!url) {
      setLoading(false); // embedded mode — nothing to stream
      return;
    }
    // Fresh stream: show the loading overlay until the first routes land
    // (busiest-first, so the dominant flow draws right after) — NYC-scale
    // months otherwise sit on a grey canvas for several seconds.
    setLoading(true);
    parquetCancel = loadParquetSidecar(url, {
      onUpdate: (s) => {
        if (s.routes) {
          // The stream owns the routes slice, but route_infra belongs to the
          // (independent) infra snapshot registry — carrying it across keeps
          // the gray bookends from vanishing on every routes emit that lands
          // after the infra parquet (the flash-then-disappear race).
          const base = store.routes_payload.get() || {};
          const keepInfra = 'route_infra' in base ? { route_infra: base.route_infra } : {};
          store.routes_payload.set({ ...keepInfra, ...s.routes });
          if ((s.loadedRoutes || 0) > 0) setLoading(false);
        }
        if (s.rides) store.rides_payload.set(s.rides);
        if (s.candidates) store.candidates.set(s.candidates);
        if (s.stationGaps) store.station_gaps.set(s.stationGaps);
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
        setLoading(false); // never leave the overlay stuck on a failed load
        log(store, 'parquet sidecar error', String(err));
      },
    });
  };

  // ---- Bike-infrastructure snapshot fetching ------------------------------
  // The registry (infra_index traitlet) ships embedded with the page; the
  // selected month's parquet streams from <infra_base><file>, resolved
  // relative to the sidecar URL when that is absolute (harness/notebook
  // embeds) or the document base otherwise (live pages use parquet_url
  // "./"). Decoded tracks land in routes_payload.route_infra and draw as
  // gray track-style bookends (makeInfraLayer). Month switches swap the
  // layer in place; an empty/invalid registry clears it. Fetches are guarded
  // by the resolved URL so a mid-flight month switch can't land stale data.
  let infraLoadedUrl = null;
  const resolveInfraUrl = () => {
    const idx = store.infra_index.get();
    const month = String(store.infra_month.get() || '');
    const base = String(store.infra_base.get() || '');
    if (!idx || !Array.isArray(idx.snapshots) || !month || !base) return null;
    const snap = idx.snapshots.find((s) => String(s.month) === month);
    if (!snap || !snap.file) return null;
    let pq;
    try {
      pq = new URL(
        String(store.parquet_url.get() || ''),
        typeof document !== 'undefined' ? document.baseURI : undefined,
      );
    } catch {
      return null;
    }
    try {
      return new URL(String(base) + String(snap.file), pq).toString();
    } catch {
      return null;
    }
  };
  const clearInfraPayload = () => {
    const base = store.routes_payload.get() || {};
    if ('route_infra' in base) {
      const rest = { ...base };
      delete rest.route_infra;
      store.routes_payload.set(rest);
    }
  };
  const refreshInfra = async () => {
    const url = resolveInfraUrl();
    if (!url) {
      if (infraLoadedUrl !== null) {
        infraLoadedUrl = null;
        clearInfraPayload();
        scheduleSidecarRender();
      }
      return;
    }
    if (url === infraLoadedUrl) return;
    infraLoadedUrl = url; // in-flight + loaded guard
    try {
      const idx = store.infra_index.get();
      const month = String(store.infra_month.get() || '');
      const snap = idx.snapshots.find((s) => String(s.month) === month) || {};
      const { out } = await readParquetRows(url, Number(snap.bytes) || 0);
      if (resolveInfraUrl() !== url) return; // month changed mid-flight
      const tracks = infraTracksFromColumns(out);
      const base = store.routes_payload.get() || {};
      store.routes_payload.set({ ...base, route_infra: tracks });
      log(store, 'infra snapshot loaded', month, tracks.length);
      scheduleSidecarRender();
    } catch (err) {
      if (infraLoadedUrl === url) infraLoadedUrl = null;
      log(store, 'infra snapshot load failed', String(err));
    }
  };

  const syncFromState = (state) => {
    const s = state || {};
    const ci = JSON.stringify(s.click_info || {});
    const rows = JSON.stringify(s.selected_rows || []);
    const cols = JSON.stringify(s.selected_cols || []);
    const sl = JSON.stringify(s.matrix_axis_slice || {});
    if (ci !== linkSnap.ci) linkInteractionSeq += 1;
    if (ci !== linkSnap.ci || rows !== linkSnap.rows || cols !== linkSnap.cols || sl !== linkSnap.sl) {
      linkSnap = { ci, rows, cols, sl };
    }
    log(store, 'syncFromState start');
    store.stations.set(s.stations || []);
    store.palette_rgb.set(s.palette_rgb || []);
    store.edge_index.set(s.edge_index || {});
    store.click_info.set(s.click_info || {});
    store.selected_rows.set(s.selected_rows || []);
    store.selected_cols.set(s.selected_cols || []);
    store.matrix_axis_slice.set(s.matrix_axis_slice || {});
    store.width.set(s.width || 560);
    store.height.set(s.height || 800);
    store.debug.set(Boolean(s.debug));
    const cp = s.cluster_polygons || {};
    store.cluster_polygons.set(cp && typeof cp === 'object' ? cp : {});
    const nr = s.nbhd_resolutions;
    store.nbhd_resolutions.set(Array.isArray(nr) ? nr : []);
    store.fill_parent.set(Boolean(s.fill_parent ?? false));
    const ai = Number(s.alpha_index);
    store.alpha_index.set(Number.isFinite(ai) ? (ai | 0) : 4);
    store.show_neighborhoods.set(Boolean(s.show_neighborhoods ?? true));
    store.show_stations.set(Boolean(s.show_stations ?? true));
    store.full_page.set(Boolean(s.full_page ?? false));
    const fzm = Number(s.fit_zoom_min);
    store.fit_zoom_min.set(Number.isFinite(fzm) ? fzm : 10);
    const fcl = Number(s.fit_center_lat);
    store.fit_center_lat.set(Number.isFinite(fcl) ? fcl : 0);
    const fcg = Number(s.fit_center_lng);
    store.fit_center_lng.set(Number.isFinite(fcg) ? fcg : 0);
    const prevInfraKey = JSON.stringify([
      store.infra_index.get(),
      store.infra_month.get(),
      store.infra_base.get(),
    ]);
    const ii = s.infra_index;
    store.infra_index.set(ii && typeof ii === 'object' ? ii : null);
    store.infra_month.set(String(s.infra_month || ''));
    // If the page ships no explicit month but does ship a snapshot registry,
    // fall back to the registry's newest snapshot (the month dropdown was
    // removed — month selection lives on the homepage now).
    if (!store.infra_month.get()) {
      const idx = store.infra_index.get();
      const snaps = idx && Array.isArray(idx.snapshots) ? idx.snapshots : [];
      if (snaps.length) {
        const newest = [...snaps]
          .map((s) => String(s.month))
          .sort()
          .pop();
        store.infra_month.set(newest || '');
      }
    }
    store.infra_base.set(String(s.infra_base || ''));
    // In sidecar mode the streamed parquet owns routes_payload /
    // rides_payload: the Python traitlets stay empty, and copying them
    // over would wipe the streamed routes/rides on *every* model change
    // (e.g. a clustergram click), killing the overlays mid-session.
    if (!Boolean(store.parquet_url.get())) {
      const rp = s.routes_payload || {};
      store.routes_payload.set(rp && typeof rp === 'object' ? rp : {});
      const rl = s.rides_payload || {};
      store.rides_payload.set(rl && typeof rl === 'object' ? rl : {});
    }
    store.show_routes.set(Boolean(s.show_routes ?? true));
    store.show_real_rides.set(Boolean(s.show_real_rides ?? false));
    // transition_topk comes from Python in every mode (sidecar or embedded) —
    // unlike routes_payload/rides_payload it is never owned by the sidecar
    // stream, so it syncs unconditionally.
    const tk = s.transition_topk || {};
    store.transition_topk.set(tk && typeof tk === 'object' ? tk : {});
    const pqUrl = String(s.parquet_url || '');
    if (pqUrl !== store.parquet_url.get()) {
      store.parquet_url.set(pqUrl);
      restartParquetSidecar();
    }
    store.basemap_url.set(
      String(s.basemap_url || 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'),
    );
    const bts = Number(s.basemap_tile_size);
    store.basemap_tile_size.set(Number.isFinite(bts) && bts > 0 ? bts | 0 : 256);
    store.basemap_attribution.set(
      String(s.basemap_attribution || '© OpenStreetMap contributors'),
    );
    store.basemap_attribution_url.set(
      String(s.basemap_attribution_url || 'https://www.openstreetmap.org/copyright'),
    );
    // Infra refresh goes last: resolveInfraUrl() resolves the snapshot
    // against parquet_url, which is set above — refreshing mid-sync (before
    // parquet_url lands) resolves against the wrong base and drops the layer.
    if (
      JSON.stringify([store.infra_index.get(), store.infra_month.get(), store.infra_base.get()]) !==
      prevInfraKey
    ) {
      refreshInfra();
    }
    log(store, 'syncFromState done', {
      linkSeq: linkInteractionSeq,
      rows: (store.selected_rows.get() || []).length,
      cols: (store.selected_cols.get() || []).length,
      clickType: (store.click_info.get() || {}).type || null,
    });
    scheduleRender();
    flyToFit();
  };

  if (options.initialState) syncFromState(options.initialState);
  refreshInfra();

  return {
    store,
    applyState: syncFromState,
    // Playback control for hosts that own the play button (index.html's
    // top bar, via viewer.html postMessage). Same code path as the
    // in-map play button; getPlaybackState feeds the parent's icon.
    setPlaying: setPlayerPlaying,
    togglePlayback: togglePlayer,
    // Arm a restart for the next rides_payload swap: the new month
    // opens at its first busy hour and plays. Callers (month-bar
    // click, screensaver advance) arm it immediately before the
    // load-month that brings the new payload, so the flag is live
    // when the swap lands. City switches never arm it — they keep
    // the playhead instead.
    requestRestartPlayback: () => {
      restartOnNextPayload = true;
    },
    // Seek to a simulated hour (0-based, clamped to the payload span),
    // preserving the playing state. The top-bar scrubber's entry point.
    seekToHour: (hour) => seekPlayback((Number(hour) | 0) * 3600),
    // Set playback speed by label multiplier (0.25/0.5/1/2/4). The
    // top-bar speed dropdown's entry point.
    setSpeed: setPlaybackSpeed,
    getPlaybackState: () => {
      const p = realRidesCtx.payload || store.rides_payload.get();
      const valid = isValidRidesPayload(p);
      return {
        playing: Boolean(realPlayer.playing),
        simT: realPlayer.simT,
        // t0 lets the parent's top-bar clock render t0 + simT as a
        // minute-by-minute wall-clock label.
        t0: valid ? Number(p.t0) || 0 : 0,
        hours: valid ? Number(p.hours) || 0 : 0,
        valid,
      };
    },
    finalize: () => {
      clearTimeout(hoverTimer);
      if (raf) cancelAnimationFrame(raf);
      if (flyRaf) cancelAnimationFrame(flyRaf);
      if (ridesRaf) cancelAnimationFrame(ridesRaf);
      if (parquetCancel) parquetCancel();
      if (deck) deck.finalize();
    },
  };
}

// ---- anywidget adapter ---------------------------------------------------
// Notebooks / embedded demo pages: bridge the Jupyter model to the
// standalone component. State flows model -> applyState on every change;
// outbound emit() calls write back through model.set + save_changes.
const MODEL_STATE_KEYS = [
  'stations', 'edge_index', 'click_info', 'selected_rows', 'selected_cols',
  'width', 'height', 'debug', 'palette_rgb', 'matrix_axis_slice',
  'cluster_polygons', 'nbhd_resolutions', 'fill_parent', 'alpha_index',
  'show_neighborhoods', 'show_stations', 'full_page', 'fit_zoom_min',
  'fit_center_lat', 'fit_center_lng', 'routes_payload', 'show_routes',
  'rides_payload', 'show_real_rides', 'transition_topk', 'parquet_url',
  'basemap_url', 'basemap_tile_size', 'basemap_attribution',
  'basemap_attribution_url', 'infra_index', 'infra_month', 'infra_base',
  'cg_row_names', 'cg_col_names',
];

function readModelState(model) {
  const state = {};
  for (const key of MODEL_STATE_KEYS) state[key] = model.get(key);
  return state;
}

function render({ model, el }) {
  const handle = createBikeFlowMap(el, {
    fullPage: Boolean(model.get('full_page')),
    onStateChange: (key, value) => {
      model.set(key, value);
      model.save_changes();
    },
  });
  const sync = () => handle.applyState(readModelState(model));
  for (const key of MODEL_STATE_KEYS) model.on(`change:${key}`, sync);
  sync();
  return () => handle.finalize();
}

export { createBikeFlowMap };
export default { render };
