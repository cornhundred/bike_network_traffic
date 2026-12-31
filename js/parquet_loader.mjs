// Streaming Parquet sidecar loader for the BikeFlowMapWidget.
//
// Large months would make the embedded routes_payload JSON unusable
// (NYC 2026-03: ~354 MB — past GitHub's 100 MB per-file git limit).
// Instead the Python side ships parquet sidecars via
// bike_network_traffic.parquet_export.export_month, and the widget
// fetches what it needs over HTTP:
//
//   <base>/manifest.json   — timeline metadata + file list + sizes
//   <base>/routes.parquet  — OD polylines, busiest first, row-group aligned
//   <base>/rides.parquet   — one row group per calendar day (real-ride player)
//   <base>/edges.parquet   — street-traffic segments (busiest first)
//   <base>/hotspots.parquet— busy intersections
//
// Bike-infrastructure snapshots live OUTSIDE the month sidecars: they're a
// per-city time series (data/<city>/infra/<YYYY-MM>.parquet + index.json),
// fetched by the widget itself from the topbar month dropdown and decoded
// through infraTracksFromColumns() below (track-style bookend geometry).
//
// Fetch strategy: files at or below WHOLE_FILE_BYTES are downloaded once
// and decoded from memory — a single round-trip beats N sequential range
// requests on latency-bound hosts, and hosts like python's http.server
// ignore Range headers entirely (hyparquet then falls back to fetching
// the whole file per slice anyway). Larger files (NYC scale) keep the
// row-group-at-a-time range streaming so the busiest ODs draw before the
// tail arrives. Decoding uses hyparquet (bundled by esbuild) with
// hyparquet-compressors for zstd pages; the decoded shapes match the
// existing wire format (``RouteData.to_widget_payload``) so the rest of
// the widget is unchanged.

import { asyncBufferFromUrl, parquetMetadataAsync, parquetRead } from "hyparquet";
import { compressors } from "hyparquet-compressors";

// zstd pages need the compressors package; snappy/uncompressed decode bare.
const READ_OPTS = { compressors };

// Files up to this size are fetched whole (one round-trip) instead of via
// per-row-group range requests. Boston's sidecars (~6 MB) qualify; NYC-scale
// months (100 MB+) stream row group by row group.
const WHOLE_FILE_BYTES = 24 * 1024 * 1024;

// One buffer per URL, shared across all reads of the same file (metadata +
// every row group). Failures evict the cache entry so a retry re-fetches.
const bufferCache = new Map();

function memoryBuffer(buf) {
  return {
    byteLength: buf.byteLength,
    slice: async (start, end) => buf.slice(start ?? 0, end),
  };
}

// Hugging Face answers every file request with a 302 to a signed CDN URL
// (us.aws.cdn.hf.co, valid ~1 hour) and rate-limits those redirects to
// 3,000 per 5 minutes per IP. Resolve a file's final URL once with a 1-byte
// range GET and reuse the CDN URL for every subsequent read: one less round
// trip per request and almost no redirects. Hosts that don't redirect
// (GitHub raw, localhost) resolve to the original URL, costing one tiny
// probe per file. Signed-URL expiry is handled by the fallback in bufferFor.
const redirectCache = new Map();

function resolveFileUrl(url) {
  let entry = redirectCache.get(url);
  if (!entry) {
    entry = fetch(url, { cache: 'no-store', headers: { Range: 'bytes=0-0' } })
      .then((res) => {
        try {
          res.body?.cancel();
        } catch {
          /* ignore */
        }
        return res.url && res.url !== url ? res.url : url;
      })
      .catch(() => url);
    redirectCache.set(url, entry);
  }
  return entry;
}

async function bufferFor(url, byteLength) {
  const cached = bufferCache.get(url);
  if (cached) return cached;
  const bytes = Number(byteLength) || 0;
  const wholeFile = bytes > 0 && bytes <= WHOLE_FILE_BYTES;
  const open = async (fileUrl) =>
    wholeFile
      ? fetch(fileUrl)
          .then((r) => {
            if (!r.ok) throw new Error(`fetch failed ${r.status}`);
            return r.arrayBuffer();
          })
          .then(memoryBuffer)
      : asyncBufferFromUrl({
          url: fileUrl,
          byteLength: bytes || undefined,
          // Chrome's HTTP cache serializes concurrent Range requests to one
          // URL (they complete one after another). 'no-store' lets the
          // row-group reads of one file run in parallel — on Hugging Face,
          // 24 concurrent 200 kB reads went from 1.8 s to 0.87 s (celldega
          // feedback §6). Hosts that ignore Range headers still fall back to
          // a whole-file fetch inside hyparquet.
          requestInit: { cache: 'no-store' },
        });
  const entry = (async () => {
    const fileUrl = await resolveFileUrl(url);
    try {
      return await open(fileUrl);
    } catch (err) {
      if (fileUrl !== url) {
        // The signed CDN URL may have expired (~1 h); re-resolve through the
        // original URL for a fresh redirect and retry once.
        redirectCache.delete(url);
        return open(url);
      }
      throw err;
    }
  })().catch((err) => {
    bufferCache.delete(url);
    throw err;
  });
  bufferCache.set(url, entry);
  return entry;
}

// Metadata (footer = row-group offsets + schema + key-value metadata) is
// fetched once per URL and reused by every row-group read.
const metadataCache = new Map();

async function metadataFor(url, byteLength) {
  const cached = metadataCache.get(url);
  if (cached) return cached;
  const file = await bufferFor(url, byteLength);
  const metadata = await parquetMetadataAsync(file);
  const entry = { file, metadata };
  metadataCache.set(url, entry);
  return entry;
}

/**
 * Read a contiguous row span from a parquet file behind a URL as columnar
 * arrays keyed by column name.
 *
 * With a URL-backed async buffer, hyparquet turns this into Range requests
 * covering just the requested row groups' columns — the footer (row-group
 * offsets + schema) is fetched once per URL and cached. Internally a single
 * ``rowFormat: 'object'`` read is transposed column-wise, which is what the
 * widget's wire format ({route_paths, route_by_od}) wants.
 */
export async function readParquetRows(url, byteLength, { rowStart = 0, rowEnd, columns } = {}) {
  const { file, metadata } = await metadataFor(url, byteLength);
  // Top-level column names only (metadata.schema is the flattened leaf list,
  // so list columns contribute 'list'/'element' pseudo-entries — dedupe by
  // taking the first path segment of each field).
  const names =
    columns ||
    (metadata.schema || [])
      .map((f) => String(f.name).split(".")[0])
      .filter((n, i, a) => a.indexOf(n) === i)
      .filter((n) => n !== "schema");
  const rows = [];
  await parquetRead({
    file,
    metadata,
    rowStart,
    rowEnd,
    columns,
    rowFormat: "object",
    ...READ_OPTS,
    onComplete: (rs) => {
      for (const r of rs) rows.push(r);
    },
  });
  const out = {};
  for (const name of names) {
    out[name] = rows.map((r) => r[name]);
  }
  // Drop nested-list pseudo-columns ('list'/'element') that the flattened
  // leaf schema surfaces alongside the real top-level columns.
  delete out.list;
  delete out.element;
  return { out, metadata };
}

/**
 * Reshape a flat ``[lng, lat, lng, lat, ...]`` values column + offsets into
 * paths. ``offsets`` index into the flat values array in *numbers* (not
 * points): row ``i`` spans ``values[offsets[i] .. offsets[i + 1] - 1]``.
 * Both the {values, offsets} hyparquet form and the per-row form built by
 * ``listParts`` produce this layout. Pairs are taken as
 * ``[values[k], values[k + 1]]``.
 */
function reshapeCoords(values, offsets, n) {
  const paths = [];
  for (let i = 0; i < n; i += 1) {
    const path = [];
    for (let k = offsets[i]; k + 1 < offsets[i + 1]; k += 2) {
      path.push([values[k], values[k + 1]]);
    }
    paths.push(path);
  }
  return paths;
}

// hyparquet represents nested list columns either as flat {values, offsets}
// or as per-row arrays depending on depth; accept both. Per-row lists carry
// each row's values as a flat array ([lng, lat, lng, lat, ...] for
// coordinates), so they are flattened across rows into one flat numbers
// buffer with offsets marking each row's start — downstream reshapeCoords
// then rebuilds [lng, lat] pairs (leaving rows flat makes positionAlongPath
// / PathLayer reads of coords[i][0] yield NaN and the dots vanish).
function listParts(col) {
  if (!col) return { flat: [], offsets: [0], perRow: false };
  const flatten = (rows) => {
    const flat = [];
    const offs = [0];
    for (const v of rows) {
      if (Array.isArray(v)) {
        for (const x of v) flat.push(x);
      } else if (v != null) {
        flat.push(v);
      }
      offs.push(flat.length);
    }
    return { flat, offsets: offs, perRow: false };
  };
  if (Array.isArray(col)) return flatten(col);
  if (Array.isArray(col.values) && Array.isArray(col.offsets)) {
    return { flat: col.values, offsets: col.offsets, perRow: false };
  }
  const inner = col.list ?? col.element ?? col.values ?? null;
  if (Array.isArray(inner)) return flatten(inner);
  return { flat: [], offsets: [0], perRow: false };
}

/**
 * Build a ``routes_payload``-shaped object ({route_paths, route_by_od}) from
 * decoded routes rows. ``route_by_od`` maps ``"origin||dest"`` -> path index
 * (the OD_KEY_SEP invariant shared with routes.py).
 */
export function routesPayloadFromColumns(cols) {
  const route_paths = [];
  const route_by_od = {};
  const n = cols.origin.length;
  const { flat, offsets, perRow } = listParts(cols.coords);
  for (let i = 0; i < n; i += 1) {
    let path;
    if (perRow) {
      path = flat[i];
    } else {
      path = [];
      for (let k = offsets[i]; k + 1 < offsets[i + 1]; k += 2) {
        path.push([flat[k], flat[k + 1]]);
      }
    }
    if (!Array.isArray(path) || path.length < 2) continue;
    const key = `${cols.origin[i]}||${cols.destination[i]}`;
    if (route_by_od[key] !== undefined) continue;
    route_by_od[key] = route_paths.length;
    route_paths.push(path);
  }
  return { route_paths, route_by_od };
}

/**
 * Progressive sidecar loader.
 *
 * Calls ``onUpdate(state)`` with ever-larger snapshots as pieces arrive:
 *
 * 1. routes row group by row group (busiest first) — the map lights up with
 *    the dominant flow within one fetch;
 * 2. rides (whole file; day-aligned row groups inside, so a future
 *    scrub-ahead can fetch single days the same way) — the real-ride
 *    player's timeline;
 * 3. edges + hotspots — street-traffic overlay, fetched concurrently with
 *    the routes so the corridors appear as soon as their file lands.
 *
 * ``state`` is ``{manifest, routes, edges, hotspots, rides, candidates,
 * totalRoutes, loadedRoutes}``. Returns a cancel function. Never throws:
 * failures go to ``onError`` so a flaky host degrades to "no routes" instead
 * of a dead map.
 */
export function loadParquetSidecar(baseUrl, { onUpdate, onError } = {}) {
  const base = String(baseUrl || "").replace(/\/+$/, "");
  let cancelled = false;
  const state = {
    manifest: null,
    routes: null,
    edges: null,
    hotspots: null,
    rides: null,
    candidates: null,
    stationGaps: null,
    totalRoutes: 0,
    loadedRoutes: 0,
  };
  const emit = () => {
    if (!cancelled && onUpdate) onUpdate({ ...state });
  };

  // routes, row group by row group (busiest first).
  const loadRoutes = async () => {
    const rf = state.manifest.files["routes.parquet"];
    if (!rf || !(Number(rf.bytes) > 0) || !(Number(rf.rows) > 0)) return;
    const rgSize = Number(state.manifest.route_row_group_size) || 5000;
    const total = Number(rf.rows) || 0;
    state.totalRoutes = total;
    const url = `${base}/routes.parquet`;
    let loaded = 0;
    while (loaded < total && !cancelled) {
      const rowEnd = Math.min(loaded + rgSize, total);
      const { out } = await readParquetRows(url, Number(rf.bytes), {
        rowStart: loaded,
        rowEnd,
      });
      if (cancelled) return;
      const batch = routesPayloadFromColumns(out);
      if (!state.routes) state.routes = { route_paths: [], route_by_od: {} };
      const offset = state.routes.route_paths.length;
      for (const [key, idx] of Object.entries(batch.route_by_od)) {
        state.routes.route_by_od[key] = offset + idx;
      }
      state.routes.route_paths.push(...batch.route_paths);
      loaded = rowEnd;
      state.loadedRoutes = loaded;
      emit();
    }
  };

  // Real-ride timeline (whole file; columnar already — decode straight into
  // the wire shape). Day-aligned row groups inside, so a future scrub-ahead
  // can fetch single days the same way routes stream.
  const loadRides = async () => {
    const pf = state.manifest.files["rides.parquet"];
    if (!pf || !(Number(pf.bytes) > 0) || !(Number(pf.rows) > 0)) return;
    const { out } = await readParquetRows(`${base}/rides.parquet`, Number(pf.bytes));
    if (cancelled) return;
    state.rides = {
      t0: state.manifest.t0,
      hours: state.manifest.hours,
      stations: state.manifest.stations || [],
      o: out.o,
      d: out.d,
      t: out.t,
      dur: out.dur,
    };
    emit();
  };

  // Street-traffic segments (whole file; decode straight into the wire shape).
  const loadEdges = async () => {
    const ef = state.manifest.files["edges.parquet"];
    if (!ef || !(Number(ef.bytes) > 0)) return;
    const { out } = await readParquetRows(`${base}/edges.parquet`, Number(ef.bytes));
    if (cancelled) return;
    const { flat, offsets } = listParts(out.coords);
    // Reshape ONCE up front. (Reshaping inside the per-edge loop is O(n^2):
    // 43k edges x a full 43k-path reshape stalled the loader for minutes.)
    const paths = reshapeCoords(flat, offsets, out.volume.length);
    const edges = [];
    for (let i = 0; i < out.volume.length; i += 1) {
      const path = paths[i];
      if (!Array.isArray(path) || path.length < 2) continue;
      edges.push({
        path,
        volume: Number(out.volume[i]) || 0,
        // Optional: sidecars exported before the street-name column
        // simply highlight nothing when a street is picked.
        street: out.street ? String(out.street[i] ?? "") : "",
      });
    }
    state.edges = { route_edges: edges };
    emit();
  };

  // Busy-intersection hotspots (whole file).
  const loadHotspots = async () => {
    const hf = state.manifest.files["hotspots.parquet"];
    if (!hf || !(Number(hf.bytes) > 0)) return;
    const { out } = await readParquetRows(`${base}/hotspots.parquet`, Number(hf.bytes));
    if (cancelled) return;
    const spots = [];
    for (let i = 0; i < out.volume.length; i += 1) {
      spots.push({
        lng: Number(out.lng[i]),
        lat: Number(out.lat[i]),
        volume: Number(out.volume[i]) || 0,
      });
    }
    state.hotspots = { route_hotspots: spots };
    emit();
  };

  // "Missing infrastructure" candidates (whole file; optional — sidecars
  // exported before the candidates pipeline simply lack the manifest entry,
  // and the widget's MISSING layer stays empty). Same coords encoding as
  // routes.parquet: flat [lng, lat, ...] per row + trips weight.
  const loadCandidates = async () => {
    const cf = state.manifest.files["candidates.parquet"];
    if (!cf || !(Number(cf.bytes) > 0)) return;
    const { out } = await readParquetRows(`${base}/candidates.parquet`, Number(cf.bytes));
    if (cancelled) return;
    const { flat, offsets } = listParts(out.coords);
    const paths = reshapeCoords(flat, offsets, out.trips.length);
    const cands = [];
    for (let i = 0; i < out.trips.length; i += 1) {
      const path = paths[i];
      if (!Array.isArray(path) || path.length < 2) continue;
      cands.push({ path, trips: Number(out.trips[i]) || 0 });
    }
    state.candidates = cands;
    emit();
  };

  // Proposed new-station locations (whole file; optional — sidecars
  // exported before the station-gaps pipeline lack the manifest entry).
  const loadStationGaps = async () => {
    const sf = state.manifest.files["station_gaps.parquet"];
    if (!sf || !(Number(sf.bytes) > 0)) return;
    const { out } = await readParquetRows(`${base}/station_gaps.parquet`, Number(sf.bytes));
    if (cancelled) return;
    const gaps = [];
    for (let i = 0; i < out.lng.length; i += 1) {
      gaps.push({
        lng: Number(out.lng[i]) || 0,
        lat: Number(out.lat[i]) || 0,
        demand: Number(out.demand ? out.demand[i] : 0) || 0,
        nearest_m: Number(out.nearest_m ? out.nearest_m[i] : 0) || 0,
        nearest_station: out.nearest_station ? String(out.nearest_station[i] ?? "") : "",
      });
    }
    state.stationGaps = gaps;
    emit();
  };

  (async () => {
    try {
      const manifestResp = await fetch(`${base}/manifest.json`);
      if (!manifestResp.ok) throw new Error(`manifest.json HTTP ${manifestResp.status}`);
      const manifest = await manifestResp.json();
      if (cancelled) return;
      state.manifest = manifest;
      const files = manifest.files || {};
      // Phases run concurrently: each fetch+decode lands as soon as it can,
      // and each emits independently. A failing phase is reported once,
      // after the others settle, so one bad file doesn't hide the rest.
      const tasks = [];
      if (files["routes.parquet"]) tasks.push(loadRoutes());
      if (files["rides.parquet"]) tasks.push(loadRides());
      if (files["edges.parquet"]) tasks.push(loadEdges());
      if (files["hotspots.parquet"]) tasks.push(loadHotspots());
      if (files["candidates.parquet"]) tasks.push(loadCandidates());
      if (files["station_gaps.parquet"]) tasks.push(loadStationGaps());
      const results = await Promise.allSettled(tasks);
      const failed = results.find((r) => r.status === "rejected");
      if (failed) throw failed.reason;
    } catch (err) {
      if (!cancelled && onError) onError(err);
      // eslint-disable-next-line no-console
      console.warn("[bike-map] parquet sidecar load failed:", err);
    }
  })();

  return () => {
    cancelled = true;
  };
}

// ---------------------------------------------------------------------------
// Bike-infrastructure track geometry.
//
// A snapshot's segments are drawn as *track-style bookends*: two parallel
// gray polylines offset to either side of the OSM way's centerline, so the
// corridor reads like train tracks framing the red traffic routes instead of
// a gray line painted on top of them. Offsets are physical (meters, converted
// per-point with the local latitude's lng shrink), so the corridor keeps a
// road-like width at every zoom.
// ---------------------------------------------------------------------------

const M_PER_DEG_LAT = 111320;

/**
 * Offset a [[lng, lat], ...] path sideways by ``offsetM`` meters.
 * ``side`` +1 draws the left of travel, -1 the right. Per-point central-
 * difference direction, one-sided at the ends; degenerate (zero-length)
 * steps carry the previous normal through instead of producing NaNs.
 */
export function offsetPath(path, offsetM, side) {
  const n = path.length;
  if (n < 2) return null;
  const out = [];
  let prevN = null; // last usable unit normal (meters space)
  for (let i = 0; i < n; i += 1) {
    const [lng, lat] = path[i];
    const a = path[Math.max(0, i - 1)];
    const b = path[Math.min(n - 1, i + 1)];
    const k = Math.max(1e-6, Math.cos((lat * Math.PI) / 180)); // lng shrink here
    const dx = (b[0] - a[0]) * k * M_PER_DEG_LAT;
    const dy = (b[1] - a[1]) * M_PER_DEG_LAT;
    const len = Math.hypot(dx, dy);
    if (len < 1e-9) {
      if (!prevN) {
        out.push([lng, lat]);
        continue;
      }
      out.push([
        lng + (side * offsetM * prevN[0]) / (k * M_PER_DEG_LAT),
        lat + (side * offsetM * prevN[1]) / M_PER_DEG_LAT,
      ]);
      continue;
    }
    const nx = -dy / len;
    const ny = dx / len;
    prevN = [nx, ny];
    out.push([
      lng + (side * offsetM * nx) / (k * M_PER_DEG_LAT),
      lat + (side * offsetM * ny) / M_PER_DEG_LAT,
    ]);
  }
  return out;
}

/**
 * Decode infra snapshot columns (``coords``/``kind``/``name``) into track
 * bookends: ``[{kind, name, left, right}, ...]`` with each side a
 * ``[lng, lat]`` polyline offset ``offsetM`` meters from the centerline.
 * Malformed/degenerate segments are skipped.
 */
export function infraTracksFromColumns(cols, { offsetM = 10 } = {}) {
  const { flat, offsets } = listParts(cols.coords);
  const paths = reshapeCoords(flat, offsets, cols.kind.length);
  const tracks = [];
  for (let i = 0; i < cols.kind.length; i += 1) {
    const path = paths[i];
    if (!Array.isArray(path) || path.length < 2) continue;
    const left = offsetPath(path, offsetM, +1);
    const right = offsetPath(path, offsetM, -1);
    if (!left || !right) continue;
    tracks.push({
      kind: String(cols.kind[i] || "path"),
      name: cols.name ? String(cols.name[i] ?? "") : "",
      left,
      right,
    });
  }
  return tracks;
}