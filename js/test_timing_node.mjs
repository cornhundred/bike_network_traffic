// Timing: how slow is hyparquet decode for the Boston sidecar?
import { createServer } from 'node:http';
import { readFile, stat } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { readParquetRows } from './parquet_loader.mjs';

const ROOT = '..';
const server = createServer(async (req, res) => {
  try {
    const path = join(ROOT, normalize(decodeURI(req.url.split('?')[0])));
    const st = await stat(path);
    const headers = {
      'Content-Type': extname(path) === '.json' ? 'application/json' : 'application/octet-stream',
      'Accept-Ranges': 'bytes',
      'Access-Control-Allow-Origin': '*',
    };
    const range = req.headers.range;
    if (range) {
      const m = /bytes=(\d*)-(\d*)/.exec(range);
      const start = m[1] ? parseInt(m[1], 10) : Math.max(0, st.size - parseInt(m[2], 10));
      const end = m[1] && m[2] ? parseInt(m[2], 10) : st.size - 1;
      res.writeHead(206, { ...headers, 'Content-Range': `bytes ${start}-${end}/${st.size}`, 'Content-Length': end - start + 1 });
      res.end((await readFile(path)).subarray(start, end + 1));
      return;
    }
    res.writeHead(200, { ...headers, 'Content-Length': st.size });
    res.end(await readFile(path));
  } catch (e) {
    res.writeHead(404);
    res.end(String(e));
  }
});
await new Promise((r) => server.listen(8766, r));
const base = 'http://localhost:8766/data/boston/2026-03';

let t = performance.now();
const { out: r1 } = await readParquetRows(`${base}/routes.parquet`, 5996136, { rowStart: 0, rowEnd: 5000 });
console.log(`routes rg0 (5k rows): ${(performance.now() - t).toFixed(0)} ms, paths=${r1.origin.length}`);

t = performance.now();
const { out: rAll } = await readParquetRows(`${base}/routes.parquet`, 5996136);
console.log(`routes ALL (54k rows): ${(performance.now() - t).toFixed(0)} ms`);

t = performance.now();
const { out: rides } = await readParquetRows(`${base}/rides.parquet`, 2178555);
console.log(`rides ALL (246k rows): ${(performance.now() - t).toFixed(0)} ms`);

t = performance.now();
const { out: edges } = await readParquetRows(`${base}/edges.parquet`, 2119738);
console.log(`edges ALL (43k rows): ${(performance.now() - t).toFixed(0)} ms`);

server.close();
process.exit(0);