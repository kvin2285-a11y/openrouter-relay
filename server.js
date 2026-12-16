'use strict';
const http = require('node:http');
const { Readable } = require('node:stream');

const UPSTREAM_HOST = 'openrouter.ai';
const PORT = process.env.PORT || 10000;
const VERSION = '3';

// Requests are buffered so a throttled free-tier call can be replayed upstream
// instead of surfacing a 429 to the client.
const MAX_BODY_BYTES = 64 * 1024 * 1024;
const RETRY_STATUSES = new Set([429, 500, 502, 503, 504]);
const RETRY_BUDGET_MS = Number(process.env.RETRY_BUDGET_MS || 180000);
const RETRY_MAX_ATTEMPTS = Number(process.env.RETRY_MAX_ATTEMPTS || 40);
const RETRY_BASE_MS = Number(process.env.RETRY_BASE_MS || 3500);
const RETRY_MAX_WAIT_MS = Number(process.env.RETRY_MAX_WAIT_MS || 8000);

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

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
    req.on('aborted', () => reject(new Error('client aborted')));
  });
}

function retryDelayMs(attempt, upstream) {
  const header = Number(upstream.headers.get('retry-after'));
  if (Number.isFinite(header) && header > 0) {
    return Math.min(header * 1000, RETRY_MAX_WAIT_MS);
  }
  const backoff = RETRY_BASE_MS * attempt;
  return Math.min(backoff + Math.floor(Math.random() * 1000), RETRY_MAX_WAIT_MS);
}

async function handle(req, res) {
  const pathname = req.url.split('?')[0];
  if (pathname === '/' || pathname === '/health' || pathname === '/api/v1/health') {
    res.writeHead(200, { 'content-type': 'text/plain', 'cache-control': 'no-store' });
    res.end(`ok ${VERSION}`);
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
  const body = hasBody ? await readBody(req) : undefined;

  let closed = false;
  res.on('close', () => { closed = true; });

  const startedAt = Date.now();
  let upstream;
  for (let attempt = 1; ; attempt += 1) {
    upstream = await fetch(target, {
      method: req.method,
      headers,
      body,
      redirect: 'manual',
    });

    if (!RETRY_STATUSES.has(upstream.status) || attempt >= RETRY_MAX_ATTEMPTS) break;

    const wait = retryDelayMs(attempt, upstream);
    if (closed || Date.now() - startedAt + wait > RETRY_BUDGET_MS) break;

    try { await upstream.body?.cancel(); } catch (_) { /* ignore */ }
    console.log(`retry ${attempt} ${req.method} ${pathname} status=${upstream.status} wait=${wait}ms`);
    await sleep(wait);
    if (closed) {
      res.destroy();
      return;
    }
  }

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
  console.log(`openrouter-relay v${VERSION} listening on :${PORT}`);
});
