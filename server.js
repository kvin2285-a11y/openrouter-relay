'use strict';
const http = require('node:http');
const { Readable } = require('node:stream');

const UPSTREAM_HOST = 'openrouter.ai';
const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  handle(req, res).catch((err) => {
    if (!res.headersSent) {
      res.writeHead(502, { 'content-type': 'application/json' });
    }
    try {
      res.end(JSON.stringify({ error: { message: String(err && err.message || err) } }));
    } catch (_) { /* socket already gone */ }
  });
});

async function handle(req, res) {
  const pathname = req.url.split('?')[0];
  if (pathname === '/' || pathname === '/health' || pathname === '/api/v1/health') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('ok');
    return;
  }

  const target = `https://${UPSTREAM_HOST}${req.url}`;

  // Pass through client headers (including Authorization with the user's key),
  // but override Host so the upstream sees a proper openrouter.ai host.
  const headers = {};
  for (const [k, v] of Object.entries(req.headers)) {
    const lk = k.toLowerCase();
    if (lk === 'host' || lk === 'connection' || lk === 'proxy-connection' ||
        lk.startsWith('proxy-') || lk === 'content-length') continue;
    headers[lk] = v;
  }
  headers['host'] = UPSTREAM_HOST;

  const hasBody = req.method !== 'GET' && req.method !== 'HEAD' && req.method !== 'OPTIONS';
  const upstream = await fetch(target, {
    method: req.method,
    headers,
    body: hasBody ? Readable.toWeb(req) : undefined,
    duplex: 'half',
    redirect: 'manual',
  });

  const respHeaders = {};
  for (const [k, v] of upstream.headers.entries()) {
    const lk = k.toLowerCase();
    if (lk === 'transfer-encoding' || lk === 'connection' || lk === 'keep-alive' ||
        lk === 'content-length' || lk === 'content-encoding') { /* recompute */ continue; }
    respHeaders[lk] = v;
  }

  res.writeHead(upstream.status, respHeaders);
  if (upstream.body) {
    const s = Readable.fromWeb(upstream.body);
    s.on('error', () => { try { res.destroy(); } catch (_) {} });
    s.pipe(res).on('error', () => { try { res.destroy(); } catch (_) {} });
  } else {
    res.end();
  }
}

server.listen(PORT, () => {
  console.log(`openrouter-relay listening on :${PORT}`);
});
