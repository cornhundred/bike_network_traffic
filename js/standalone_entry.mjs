// Standalone entry point: the map component without anywidget.
//
// Built by `npm run build:standalone` to dist/bike-flow-map.js, served
// from the repo (GitHub Pages) and, once published, from npm/jsDelivr.
// Usage in a plain HTML page:
//
//   import { createBikeFlowMap } from 'bike-flow-map';
//
//   const map = createBikeFlowMap(document.getElementById('map'), {
//     initialState: config,           // the sidecar dir's config.json
//     onStateChange: (key, value) => { /* forward to the Clustergram */ },
//   });
//   map.applyState(newConfig);        // month switch: no reload, deck stays up
//   map.finalize();
//
// The anywidget bundle (bundled/widget.js) is the same component behind a
// Jupyter-model adapter; see bike_flow_map_widget.mjs.
export { createBikeFlowMap } from './bike_flow_map_widget.mjs';
export {
  infraTracksFromColumns,
  loadParquetSidecar,
  offsetPath,
  readParquetRows,
  routesPayloadFromColumns,
} from './parquet_loader.mjs';
