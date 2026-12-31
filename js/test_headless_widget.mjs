// Headless harness for BikeFlowMapWidget: stubs deck.gl + DOM + the
// anywidget model, streams the real Boston sidecar over HTTP, and reports
// what the widget actually does on load (auto-start, pool seeding, tick
// spawning, 'real-rides' layer visibility). Diagnostic only — not shipped.
// Usage: node js/test_headless_widget.mjs [relative sidecar dir]
// NYC-scale sidecars need a bigger heap for check 4 (it parses the ~40 MB
// demo page for the real transition_topk and runs a second widget instance):
//   node --max-old-space-size=8192 js/test_headless_widget.mjs ../data/nyc/2026-03
import { build } from 'esbuild';
import { writeFileSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createServer } from 'node:http';

const REL = process.argv[2] || '../data/boston/2026-03';
const SIDECAR_URL = `http://localhost:8768/${REL.replace(/^\.\.\//, '')}/`;

// ---- serve the repo root over http (sidecar fetches) ----------------------
const server = createServer(async (req, res) => {
  try {
    const path = join('..', decodeURI(req.url.split('?')[0]));
    const body = readFileSync(path);
    res.writeHead(200, { 'Content-Length': body.length, 'Accept-Ranges': 'bytes' });
    res.end(body);
  } catch (e) {
    res.writeHead(404);
    res.end(String(e));
  }
});
await new Promise((r) => server.listen(8768, r));

// ---- manifest -> synthetic stations (names must match the payload) -------
const manifest = JSON.parse(readFileSync(join(REL, 'manifest.json'), 'utf8'));
const names = manifest.stations || [];
const hash = (s) => {
  let h = 2166136261;
  for (let i = 0; i < s.length; i += 1) { h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }
  return (h >>> 0) / 4294967295;
};
const stations = names.map((n, i) => ({
  name: n,
  lng: -71.15 + 0.13 * hash(n + 'lng'),
  lat: 42.30 + 0.12 * hash(n + 'lat'),
  cluster_id: (i % 100) + 1,
}));

// ---- infra snapshot registry (optional; not every city has one) ------------
let infraIndex = null;
try {
  infraIndex = JSON.parse(readFileSync(join(REL, '..', 'infra', 'index.json'), 'utf8'));
} catch { /* no registry for this city */ }

// ---- minimal DOM stubs -----------------------------------------------------
const makeEl = (tag) => ({
  tagName: tag,
  style: {},
  children: [],
  appendChild(c) { this.children.push(c); return c; },
  insertBefore(c, ref) {
    const i = this.children.indexOf(ref);
    if (i < 0) this.children.push(c);
    else this.children.splice(i, 0, c);
    return c;
  },
  addEventListener(type, fn) { (this._h = this._h || {})[type] = fn; },
  removeAttribute() {},
  clientWidth: 900,
  clientHeight: 600,
  textContent: '',
  value: '',
  min: '',
  max: '',
  step: '',
  disabled: false,
  type: '',
  title: '',
  href: '',
  target: '',
  rel: '',
});
globalThis.document = {
  createElement: makeEl,
  body: makeEl('body'),
  documentElement: makeEl('html'),
  head: makeEl('head'),
  getElementById: () => null,
};
globalThis.window = {
  location: { search: '' },
  innerWidth: 1280,
  innerHeight: 800,
  parent: null,
  addEventListener: () => {},
};
globalThis.requestAnimationFrame = (cb) => setTimeout(() => cb(performance.now()), 16);
globalThis.cancelAnimationFrame = (id) => clearTimeout(id);

// ---- fake anywidget model ---------------------------------------------------
const makeModel = (initial) => {
  const state = { ...initial };
  const handlers = {};
  return {
    get: (k) => state[k],
    set: (k, v) => {
      const prev = state[k];
      state[k] = v;
      if (!Object.is(prev, v)) (handlers[`change:${k}`] || []).forEach((fn) => fn());
    },
    save_changes: () => {},
    on: (evt, fn) => { (handlers[evt] = handlers[evt] || []).push(fn); },
    _state: state,
  };
};

// ---- build the widget with a stubbed deck.gl -------------------------------
const DECK_STUB = `
export class Deck {
  constructor(props) {
    globalThis.__deckCalls = globalThis.__deckCalls || [];
    globalThis.__deckSeq = (globalThis.__deckSeq || 0) + 1;
    this.deckId = globalThis.__deckSeq;
    globalThis.__deckLastId = this.deckId;
    this.props = props;
    this._viewState = props.initialViewState || { zoom: 10 };
    globalThis.__deckCalls.push({ kind: 'init', deckId: this.deckId, layers: props.layers || [], viewState: this._viewState });
  }
  setProps(p) {
    Object.assign(this.props, p);
    if (p.viewState) this._viewState = { ...this._viewState, ...p.viewState };
    globalThis.__deckCalls.push({ kind: 'setProps', deckId: this.deckId, layers: p.layers || null, viewState: this._viewState });
  }
  redraw() { globalThis.__redraws = (globalThis.__redraws || 0) + 1; }
  finalize() {}
  get viewState() { return this._viewState; }
}
class Layer {
  constructor(props) { Object.assign(this, props); }
  setProps(p) { Object.assign(this, p); }
}
// Linear stand-in for deck.gl's FlyToInterpolator (the headless harness
// never flies — initial load only — but the import must resolve).
export class FlyToInterpolator {
  interpolateProps(from, to, t) {
    return {
      longitude: from.longitude + (to.longitude - from.longitude) * t,
      latitude: from.latitude + (to.latitude - from.latitude) * t,
      zoom: from.zoom + (to.zoom - from.zoom) * t,
      bearing: from.bearing || 0,
      pitch: from.pitch || 0,
    };
  }
}
export const BitmapLayer = Layer;
export const PathLayer = Layer;
export const PolygonLayer = Layer;
export const ScatterplotLayer = Layer;
export const TileLayer = Layer;
`;
writeFileSync('/tmp/deck_stub.mjs', DECK_STUB);
const stubPlugin = {
  name: 'deck-stub',
  setup(b) {
    b.onResolve({ filter: /^deck\.gl$/ }, () => ({ path: '/tmp/deck_stub.mjs' }));
  },
};
const result = await build({
  entryPoints: ['bike_flow_map_widget.mjs'],
  bundle: true,
  format: 'esm',
  write: false,
  platform: 'browser',
  target: 'es2022',
  define: { 'define.amd': 'false' },
  plugins: [stubPlugin],
});
writeFileSync('/tmp/widget_headless.mjs', result.outputFiles[0].text);
const widgetModule = await import('/tmp/widget_headless.mjs');
const render = widgetModule.default.render;

// ---- run --------------------------------------------------------------------
const model = makeModel({
  click_info: {}, selected_rows: [], selected_cols: [], matrix_axis_slice: {},
  stations, palette_rgb: [], edge_index: {},
  width: 560, height: 800, debug: false,
  cluster_polygons: {}, alpha_index: 6,
  show_neighborhoods: true, show_stations: true, full_page: false,
  routes_payload: {}, show_routes: true, rides_payload: {}, show_real_rides: false,
  transition_topk: {}, parquet_url: SIDECAR_URL,
  infra_index: infraIndex,
  infra_month: (infraIndex && infraIndex.latest) || '',
  infra_base: '../infra/',
  basemap_url: '', basemap_tile_size: 256,
  basemap_attribution: '', basemap_attribution_url: '',
  cg_row_names: names, cg_col_names: names,
});
const el = makeEl('div');
render({ model, el });

const sample = (label) => {
  const calls = globalThis.__deckCalls || [];
  const last = calls[calls.length - 1];
  const layers = (last && last.layers) || [];
  const real = layers.find((l) => l.id === 'real-rides');
  const dbg = globalThis.__bikeMapDbg || {};
  let color = null; let radius = null; let pos = null;
  if (real && real.data && real.data.length && real.getFillColor) {
    color = real.getFillColor(real.data[0]);
    radius = real.getRadius ? real.getRadius(real.data[0]) : null;
    pos = real.data[0].position;
  }
  console.log(
    `[${label}] deckCalls=${calls.length} redraws=${globalThis.__redraws || 0} ` +
    `realLayer=${real ? 'yes' : 'NO'} visible=${real ? real.visible : '-'} ` +
    `pool=${real && real.data ? real.data.length : '-'} color=${JSON.stringify(color)} ` +
    `radius=${radius} pos=${JSON.stringify(pos)}`,
  );
  console.log(
    `    show_real_rides=${model.get('show_real_rides')} ` +
    `lastBuild=${JSON.stringify(dbg.lastBuild)} ` +
    `lastRealLayer=${JSON.stringify(dbg.lastRealLayer)}`,
  );
  console.log(
    `    lastTick=${JSON.stringify(dbg.lastTick)} sidecar=${JSON.stringify(dbg.sidecar)} ` +
    `sidecarError=${JSON.stringify(dbg.sidecarError)}`,
  );
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
for (let s = 1; s <= 4; s += 1) {
  await sleep(1000);
  sample(`t=${s}s`);
}

// --- check 1: fresh data array per tick -------------------------------------
const calls = globalThis.__deckCalls || [];
const realCalls = calls.filter((c) => c.layers && c.layers.some((l) => l.id === 'real-rides'));
let freshRefs = 0; let compared = 0;
for (let i = 1; i < realCalls.length; i += 1) {
  const a = realCalls[i - 1].layers.find((l) => l.id === 'real-rides').data;
  const b = realCalls[i].layers.find((l) => l.id === 'real-rides').data;
  compared += 1;
  if (a !== b) freshRefs += 1;
}
console.log(`[check] rides-layer data refs fresh: ${freshRefs}/${compared} consecutive pairs`);

// --- check 2: idle station dots render at reduced alpha ---------------------
// (moving ride dots must dominate the static station context by default)
const lastBefore = calls[calls.length - 1];
{
  const stLayer = (lastBefore.layers || []).find((l) => l.id === 'bike-stations');
  if (stLayer && stLayer.data && stLayer.data.length && stLayer.getFillColor) {
    const idle = stLayer.getFillColor(stLayer.data[0]);
    const idleOk = Array.isArray(idle) && idle[3] <= 140; // ~half of old 228
    console.log(
      `[check] idle station fill alpha=${idle[3]} (expect <=140): ${idleOk ? 'OK' : 'FAIL'}`,
    );
  } else {
    console.log('[check] idle station alpha: could not evaluate (no bike-stations layer)');
  }
}

// --- check 3: station click hides the red traffic layer ---------------------
const hadStreets = (lastBefore.layers || []).some((l) => l.id === 'bike-route-streets');
const stationLayer = (lastBefore.layers || []).find((l) => l.id === 'bike-stations');
if (stationLayer && stationLayer.onClick && names.length) {
  stationLayer.onClick({ object: { name: names[3] } });
  await sleep(600);
  const after = (globalThis.__deckCalls || [])[(globalThis.__deckCalls || []).length - 1];
  const layers = after.layers || [];
  const streets = layers.some((l) => l.id === 'bike-route-streets');
  const highlight = layers.find((l) => l.id === 'bike-route-highlight');
  let hlColor = null;
  if (highlight && highlight.data && highlight.data.length && highlight.getColor) {
    hlColor = highlight.getColor(highlight.data[0]);
  }
  console.log(
    `[check] station click '${names[3]}': streets before=${hadStreets} after=${streets} ` +
    `highlight=${highlight ? `yes rows=${highlight.data.length} color0=${JSON.stringify(hlColor)}` : 'NO'}`,
  );
} else {
  console.log('[check] station click: could not invoke (no bike-stations layer/onClick)');
}

// --- check 4: map-only mode (no Clustergram linked) -------------------------
// demo_map_only.html ships no cg_row_names/cg_col_names, so the station
// onClick must fall back to transition_topk: focus the station, hide the
// red traffic layer, draw Doppler in/out routes, and synthesize the
// hub/neighbor edge weights the Clustergram slice would have returned.
{
  // Pull the real transition_topk out of the generated demo page (the exact
  // widget state the wide-map view loads), falling back to a synthetic one.
  let topk = {};
  try {
    const page = readFileSync(join(REL, 'demo_map_only.html'), 'utf8');
    const tag = '<script type="application/vnd.jupyter.widget-state+json">';
    const i = page.indexOf(tag);
    if (i >= 0) {
      const state = JSON.parse(page.slice(i + tag.length, page.indexOf('</script>', i)));
      for (const m of Object.values(state.state || {})) {
        if (m.state && m.state.transition_topk && Object.keys(m.state.transition_topk).length) {
          topk = m.state.transition_topk;
          break;
        }
      }
    }
  } catch { /* fall through to synthetic */ }
  if (!Object.keys(topk).length) {
    const a = names[0];
    const b = names[1];
    topk = { [a]: [[b, 0.4]], [b]: [[a, 0.3]] };
  }
  // Pick a station that has both outbound and inbound top-K entries so the
  // check exercises both Doppler directions.
  const destCount = {};
  for (const pairs of Object.values(topk)) for (const [d] of pairs) destCount[d] = (destCount[d] || 0) + 1;
  const target = names.find((n) => (topk[n] || []).length && destCount[n]);
  if (!target) {
    console.log('[check] map-only station click: no station with in+out topk; skipped');
  } else {
    // Instance 1's ride loop keeps ticking (and __bikeMapDbg is shared), so
    // isolate instance 2 by its Deck id: wait for its own deck to appear and
    // its sidecar routes to land, then click through *its* station layer.
    const idsBefore = new Set(
      (globalThis.__deckCalls || []).map((c) => c.deckId).filter((x) => x != null),
    );
    const model2 = makeModel({
      click_info: {}, selected_rows: [], selected_cols: [], matrix_axis_slice: {},
      stations, palette_rgb: [], edge_index: {},
      width: 900, height: 600, debug: false,
      cluster_polygons: {}, alpha_index: 6,
      show_neighborhoods: true, show_stations: true, full_page: true,
      routes_payload: {}, show_routes: true, rides_payload: {}, show_real_rides: false,
      transition_topk: topk, parquet_url: SIDECAR_URL,
      basemap_url: '', basemap_tile_size: 256,
      basemap_attribution: '', basemap_attribution_url: '',
      cg_row_names: [], cg_col_names: [],
    });
    render({ model: model2, el: makeEl('div') });
    let deck2Id = null;
    let pre = null;
    for (let i = 0; i < 60; i += 1) {
      await sleep(500);
      const cs = (globalThis.__deckCalls || []).filter((c) => c.layers);
      const mine = cs.filter((c) => c.deckId != null && !idsBefore.has(c.deckId));
      if (mine.length) deck2Id = mine[mine.length - 1].deckId;
      const lastMine = deck2Id == null ? null : mine[mine.length - 1];
      const streetsLayer = lastMine
        && (lastMine.layers || []).find(
          (l) => l.id === 'bike-route-streets' && l.data && l.data.length,
        );
      if (streetsLayer) { pre = lastMine; break; }
    }
    if (!pre) {
      console.log('[check] map-only station click: instance-2 sidecar never lit up; skipped');
    } else {
      const stLayer2 = (pre.layers || []).find((l) => l.id === 'bike-stations');
      const streetsBefore2 = (pre.layers || []).some((l) => l.id === 'bike-route-streets');
      if (stLayer2 && stLayer2.onClick) {
        stLayer2.onClick({ object: { name: target } });
        await sleep(800);
        const cs2 = (globalThis.__deckCalls || []).filter(
          (c) => c.deckId === deck2Id && c.layers,
        );
        const post = cs2[cs2.length - 1];
        const layers = post.layers || [];
        const streets = layers.some((l) => l.id === 'bike-route-streets');
        const hl = layers.find((l) => l.id === 'bike-route-highlight');
        let nOut = 0; let nIn = 0;
        if (hl && hl.data && hl.getColor) {
          for (const row of hl.data) {
            const c = hl.getColor(row);
            if (c[0] > 200 && c[2] < 60) nOut += 1;
            else if (c[2] > 200 && c[0] < 60) nIn += 1;
          }
        }
        const ok = streetsBefore2 && !streets && hl && hl.data && hl.data.length && nOut && nIn;
        console.log(
          `[check] map-only click '${target}': streetsBefore=${streetsBefore2} streetsAfter=${streets} ` +
          `highlight=${hl ? hl.data.length : 'NO'} out=${nOut} in=${nIn} -> ${ok ? 'OK' : 'FAIL'}`,
        );
      } else {
        console.log('[check] map-only station click: could not invoke (no bike-stations layer)');
      }
    }
  }
}

// ---- infra bookend check ---------------------------------------------------
// The infra snapshot fetch is async and independent of the sidecar stream:
// poll until the gray track-bookend layer shows up (2 datums per segment).
// Then assert the FINAL state still carries it: the traffic sidecar keeps
// emitting routes updates while it streams, and a routes emit that clobbers
// route_infra would drop the layer after it first appears (the live
// flash-then-disappear bug) — a history scan alone would miss that.
{
  const findInfra = (calls) => {
    for (let j = calls.length - 1; j >= 0; j -= 1) {
      const l = (calls[j].layers || []).find((x) => x.id === 'bike-infra');
      if (l && l.data && l.data.length) return l;
    }
    return null;
  };
  let infra = null;
  for (let i = 0; i < 20 && !infra; i += 1) {
    await sleep(500);
    infra = findInfra((globalThis.__deckCalls || []).filter((c) => c.layers));
  }
  if (!infraIndex) {
    console.log('[check] infra bookends: no registry for this city; skipped');
  } else if (infra) {
    const c0 = infra.getColor(infra.data[0]);
    // Protected bookends draw bike-lane green; painted kinds draw gray-green.
    const neutral = Math.abs(c0[0] - c0[1]) < 15 && Math.abs(c0[1] - c0[2]) < 15;
    const greenish = c0[1] > c0[0] + 20 && c0[1] > c0[2] + 20;
    const shapeOk = infra.data.every((d) => Array.isArray(d.path) && d.path.length >= 2);
    // Let any in-flight/last sidecar emits + coalesced renders land, then
    // require the most recent deck call to still carry the layer.
    await sleep(2500);
    const finalCalls = (globalThis.__deckCalls || []).filter((c) => c.layers);
    const still = findInfra(finalCalls.slice(Math.max(0, finalCalls.length - 5)));
    const ok = (neutral || greenish) && c0[3] > 0 && shapeOk && Boolean(still);
    console.log(
      `[check] infra bookends: data=${infra.data.length} color=${JSON.stringify(c0)} ` +
      `finalState=${still ? 'present' : 'CLOBBERED'} -> ${ok ? 'OK' : 'FAIL'}`,
    );
  } else {
    console.log('[check] infra bookends: bike-infra layer never appeared -> FAIL');
  }
}

// ---- gaps (orange) candidates check -----------------------------------------
// candidates.parquet is optional (sidecars exported before the pipeline lack
// it -> skipped); when present the widget must stream it from the manifest and
// draw it as bright orange runs. The GAPS layer is OFF by default (the green
// infrastructure framing is the default view): assert it never renders until
// the CAPITAL GAPS text button is clicked.
{
  let hasCandsFile = false;
  try {
    readFileSync(join(REL, 'candidates.parquet'));
    hasCandsFile = true;
  } catch {
    hasCandsFile = false;
  }
  const findGaps = () => {
    const cs = (globalThis.__deckCalls || []).filter((c) => c.layers);
    for (let j = cs.length - 1; j >= 0; j -= 1) {
      const l = (cs[j].layers || []).find((x) => x.id === 'bike-gaps');
      if (l) return l;
    }
    return null;
  };
  // Walk the mounted stub DOM for the GAPS toggle button (createElement('button')
  // with textContent 'Gaps'; click handlers live in _h.click).
  const findGapsButton = (node) => {
    if (!node) return null;
    if (node.tagName === 'button' && node.textContent === 'Gaps') return node;
    for (const c of node.children || []) {
      const hit = findGapsButton(c);
      if (hit) return hit;
    }
    return null;
  };
  if (!hasCandsFile) {
    console.log('[check] gaps candidates: no candidates.parquet for this sidecar; skipped');
  } else {
    // Let the sidecar + infra settle, then verify the default-hidden state.
    await sleep(2000);
    const gapsBefore = findGaps();
    const gapsBtn = findGapsButton(el);
    if (!gapsBtn || !gapsBtn._h || !gapsBtn._h.click) {
      console.log('[check] gaps candidates: GAPS toggle button not found in DOM -> FAIL');
    } else if (gapsBefore) {
      console.log('[check] gaps candidates: layer rendered BEFORE GAPS clicked -> FAIL');
    } else {
      console.log('[check] gaps candidates: default hidden (off by default) -> OK');
      gapsBtn._h.click();
      let gaps = null;
      for (let i = 0; i < 20 && !gaps; i += 1) {
        await sleep(500);
        const l = findGaps();
        if (l && l.data && l.data.length) gaps = l;
      }
      if (!gaps) {
        console.log('[check] gaps candidates: bike-gaps layer never appeared after click -> FAIL');
      } else {
        const c0 = gaps.getColor(gaps.data[0]);
        const orange = c0[0] > 200 && c0[1] > 60 && c0[1] < 190 && c0[2] < 90 && c0[3] > 0;
        const shapeOk = gaps.data.every((d) => Array.isArray(d.path) && d.path.length >= 2);
        // Severity encoding: both width AND alpha must grow with trip
        // volume — busiest gap thick+opaque, quietest thin+faint.
        let severityOk = false;
        if (gaps.data.length >= 2) {
          const sorted = [...gaps.data].sort((a, b) => a.trips - b.trips);
          const lo = sorted[0];
          const hi = sorted[sorted.length - 1];
          const aLo = gaps.getColor(lo)[3];
          const aHi = gaps.getColor(hi)[3];
          const wLo = gaps.getWidth(lo);
          const wHi = gaps.getWidth(hi);
          severityOk = lo.trips < hi.trips
            && aHi > aLo && wHi > wLo
            && aLo >= 0 && aHi <= 255;
        }
        const ok = orange && shapeOk && severityOk;
        console.log(
          `[check] gaps candidates: runs=${gaps.data.length} color=${JSON.stringify(c0)} ` +
          `severity(width+alpha~trips)=${severityOk ? 'OK' : 'FAIL'} -> ${ok ? 'OK' : 'FAIL'}`,
        );
      }
    }
  }
}

server.close();
process.exit(0);