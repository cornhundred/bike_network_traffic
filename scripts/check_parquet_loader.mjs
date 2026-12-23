// Sanity check for the parquet sidecar loader against the local demo server.
// Usage: node scripts/check_parquet_loader.mjs [base_url]
import {
  loadParquetSidecar,
  readParquetRows,
  routesPayloadFromColumns,
} from "../js/parquet_loader.mjs";

const base = process.argv[2] || "http://localhost:8765/data/boston/2026-03/";

const manifest = await (await fetch(`${base}manifest.json`)).json();
console.log("manifest:", manifest.city, manifest.year, manifest.month, "schema", manifest.schema_version);

const rf = manifest.files["routes.parquet"];
const { out } = await readParquetRows(`${base}routes.parquet`, rf.bytes, {
  rowStart: 0,
  rowEnd: Math.min(5000, rf.rows),
});
if (!out.origin) {
  console.log("MISSING origin column; keys:", Object.keys(out));
  process.exit(1);
}
console.log("routes cols:", Object.keys(out), "rows:", out.origin.length);
const p = routesPayloadFromColumns(out);
console.log("paths:", p.route_paths.length, "byOd:", Object.keys(p.route_by_od).length);
const k0 = Object.keys(p.route_by_od)[0];
const idx = p.route_by_od[k0];
console.log("first od:", k0, "-> idx", idx, "path[:2]:", JSON.stringify(p.route_paths[idx].slice(0, 2)));

const ef = manifest.files["edges.parquet"];
const e = await readParquetRows(`${base}edges.parquet`, ef.bytes);
console.log("edges cols:", Object.keys(e.out), "volume len:", e.out.volume.length);

const hf = manifest.files["hotspots.parquet"];
const h = await readParquetRows(`${base}hotspots.parquet`, hf.bytes);
console.log("hotspots cols:", Object.keys(h.out), "lng len:", h.out.lng.length);

// ---- End-to-end: the widget's exact progressive path ---------------------
// loadParquetSidecar must emit monotonic updates ending with the full
// routes cache and the overlay tables. Timings show the fetch+decode cost
// the widget pays before the map lights up.
const t0 = Date.now();
let firstRoutesAt = null;
const snapshots = [];
await new Promise((resolve, reject) => {
  const timer = setTimeout(() => reject(new Error("sidecar load timed out")), 120_000);
  const cancel = loadParquetSidecar(base, {
    onUpdate: (s) => {
      if (firstRoutesAt == null && s.loadedRoutes > 0) firstRoutesAt = Date.now() - t0;
      snapshots.push({
        routes: s.routes ? s.routes.route_paths.length : 0,
        loaded: s.loadedRoutes,
        rides: s.rides ? s.rides.t.length : 0,
        edges: s.edges ? s.edges.route_edges.length : 0,
        hotspots: s.hotspots ? s.hotspots.route_hotspots.length : 0,
      });
      if (
        s.loadedRoutes >= s.totalRoutes &&
        s.rides &&
        s.edges &&
        s.hotspots
      ) {
        clearTimeout(timer);
        cancel();
        resolve();
      }
    },
    onError: (err) => {
      clearTimeout(timer);
      reject(err);
    },
  });
});
const last = snapshots[snapshots.length - 1];
const totalMs = Date.now() - t0;
console.log(
  "sidecar updates:", snapshots.length,
  "final:", JSON.stringify(last),
  `first routes at ${firstRoutesAt}ms, full load in ${totalMs}ms`,
);
if (last.routes !== manifest.n_routes) throw new Error(`routes incomplete: ${last.routes} != ${manifest.n_routes}`);
if (last.rides !== manifest.files["rides.parquet"].rows) throw new Error("rides incomplete");
if (last.edges !== manifest.files["edges.parquet"].rows) throw new Error("edges incomplete");
if (last.hotspots !== manifest.files["hotspots.parquet"].rows) throw new Error("hotspots incomplete");
// Monotonic route progress (busiest-first streaming).
for (let i = 1; i < snapshots.length; i += 1) {
  if (snapshots[i].routes < snapshots[i - 1].routes) throw new Error("non-monotonic routes");
}
console.log("OK");