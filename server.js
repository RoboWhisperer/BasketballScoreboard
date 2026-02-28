/**
 * ╔══════════════════════════════════════════════════════════════╗
 * ║           SCOREBUG SERVER  —  server.js                     ║
 * ║                                                              ║
 * ║  Serves the HTML files + exposes a REST/SSE API so that      ║
 * ║  external programs (OCR, automation, etc.) can push updates. ║
 * ║                                                              ║
 * ║  Start:  node server.js                                      ║
 * ║  Port:   3000  (change PORT below)                           ║
 * ╚══════════════════════════════════════════════════════════════╝
 *
 * ── REST ENDPOINTS ────────────────────────────────────────────
 *
 *  GET  /api/state           → full current state (JSON)
 *  POST /api/state           → merge-patch game state fields
 *  POST /api/logos           → set homeLogoData / awayLogoData (base64)
 *  POST /api/display         → set display toggle flags
 *  POST /api/reset           → full game reset (keeps display flags)
 *  GET  /api/schema          → returns field names + types (for OCR integration)
 *
 * ── SSE STREAM ────────────────────────────────────────────────
 *
 *  GET  /api/events          → Server-Sent Events stream
 *                              Emits "state" events on every change.
 *                              The overlay and control panel subscribe here
 *                              instead of polling localStorage.
 *
 * ── PERFORMANCE ───────────────────────────────────────────────
 *
 *  • Incoming POST requests are queued and flushed every 1 ms via
 *    setImmediate so rapid OCR sends (1000/s) merge into one broadcast.
 *  • SSE clients receive a single merged diff per flush cycle — no
 *    thundering herd of individual updates.
 *  • Logos are stored separately; omitted from high-frequency diffs
 *    unless they actually changed (they're large).
 *
 * ── CORS ──────────────────────────────────────────────────────
 *
 *  All origins are allowed so your OCR program can POST from any
 *  process on the same machine without browser security blocks.
 */

'use strict';

const http = require('http');
const fs   = require('fs');
const path = require('path');
const PORT = 3000;

// ─────────────────────────────────────────────────────────────
//  In-memory state (authoritative — no file I/O needed)
// ─────────────────────────────────────────────────────────────

const DEFAULT_STATE = {
  homeAbbr: 'HOM', homeName: 'Home Team', homeScore: 0,
  homeColor: '#C8102E', homeTimeouts: 7, homeFouls: 0,
  homeBonus: false, homeDoubleBonus: false,
  awayAbbr: 'AWY', awayName: 'Away Team', awayScore: 0,
  awayColor: '#1D428A', awayTimeouts: 7, awayFouls: 0,
  awayBonus: false, awayDoubleBonus: false,
  quarter: 1, gameClock: '10:00', shotClock: 24,
  clockRunning: false, possession: 'home', period: 'Q1',
};

const DEFAULT_LOGOS = { homeLogoData: null, awayLogoData: null };

const DEFAULT_DISPLAY = {
  showShotClock:  true,
  showTimeouts:   true,
  showFouls:      true,
  showTeamName:   true,
  showTeamLogo:   true,
  showPossession: true,
  showPeriod:     true,
};

// Live copies
let state   = { ...DEFAULT_STATE };
let logos   = { ...DEFAULT_LOGOS };
let display = { ...DEFAULT_DISPLAY };

// ─────────────────────────────────────────────────────────────
//  SSE client registry
// ─────────────────────────────────────────────────────────────

const sseClients = new Set();

function sseWrite(res, eventName, data) {
  try {
    res.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
  } catch (_) { /* client disconnected */ }
}

// Broadcast full state snapshot to all connected SSE clients.
// Logos are included only when logosChanged=true to avoid sending
// megabytes of base64 on every game-clock tick.
function broadcast(logosChanged = false) {
  if (sseClients.size === 0) return;
  const payload = {
    state,
    display,
    ...(logosChanged ? { logos } : {}),
  };
  for (const res of sseClients) {
    sseWrite(res, 'state', payload);
  }
}

// ─────────────────────────────────────────────────────────────
//  Write-queue — merges rapid POSTs into one broadcast per tick
// ─────────────────────────────────────────────────────────────

let pendingState   = null;   // accumulated state patches
let pendingLogos   = null;   // accumulated logo patches
let pendingDisplay = null;   // accumulated display patches
let flushScheduled = false;

function scheduleBroadcast() {
  if (flushScheduled) return;
  flushScheduled = true;
  // setImmediate fires after I/O events — effectively ≤1ms delay
  setImmediate(() => {
    flushScheduled = false;
    const logosChanged = !!pendingLogos;

    if (pendingState)   { Object.assign(state,   pendingState);   pendingState   = null; }
    if (pendingLogos)   { Object.assign(logos,   pendingLogos);   pendingLogos   = null; }
    if (pendingDisplay) { Object.assign(display, pendingDisplay); pendingDisplay = null; }

    broadcast(logosChanged);
  });
}

function queueState(patch)   { pendingState   = Object.assign(pendingState   || {}, patch); scheduleBroadcast(); }
function queueLogos(patch)   { pendingLogos   = Object.assign(pendingLogos   || {}, patch); scheduleBroadcast(); }
function queueDisplay(patch) { pendingDisplay = Object.assign(pendingDisplay || {}, patch); scheduleBroadcast(); }

// ─────────────────────────────────────────────────────────────
//  Field schema (for OCR / automation consumers)
// ─────────────────────────────────────────────────────────────

const SCHEMA = {
  state: {
    homeAbbr:       { type: 'string',  desc: 'Home team abbreviation (max 3 chars)' },
    homeName:       { type: 'string',  desc: 'Home team full name' },
    homeScore:      { type: 'number',  desc: 'Home team score (integer ≥ 0)' },
    homeColor:      { type: 'string',  desc: 'Home team hex color e.g. #C8102E' },
    homeTimeouts:   { type: 'number',  desc: 'Home timeouts remaining (0–7)' },
    homeFouls:      { type: 'number',  desc: 'Home team fouls' },
    homeBonus:      { type: 'boolean', desc: 'Home in bonus (auto-set at 7 fouls)' },
    homeDoubleBonus:{ type: 'boolean', desc: 'Home in double bonus (auto-set at 10 fouls)' },
    awayAbbr:       { type: 'string',  desc: 'Away team abbreviation (max 3 chars)' },
    awayName:       { type: 'string',  desc: 'Away team full name' },
    awayScore:      { type: 'number',  desc: 'Away team score (integer ≥ 0)' },
    awayColor:      { type: 'string',  desc: 'Away team hex color e.g. #1D428A' },
    awayTimeouts:   { type: 'number',  desc: 'Away timeouts remaining (0–7)' },
    awayFouls:      { type: 'number',  desc: 'Away team fouls' },
    awayBonus:      { type: 'boolean', desc: 'Away in bonus' },
    awayDoubleBonus:{ type: 'boolean', desc: 'Away in double bonus' },
    quarter:        { type: 'number',  desc: 'Quarter/period number (1–6)' },
    gameClock:      { type: 'string',  desc: 'Game clock in MM:SS format e.g. 8:42' },
    shotClock:      { type: 'number',  desc: 'Shot clock value (0–24)' },
    clockRunning:   { type: 'boolean', desc: 'Whether game clock is currently running' },
    possession:     { type: 'string',  desc: '"home" | "away" | "none"' },
    period:         { type: 'string',  desc: 'Period label: "Q1"|"Q2"|"Q3"|"Q4"|"OT"|"2OT"' },
  },
  logos: {
    homeLogoData: { type: 'string', desc: 'Home logo as data:image/png;base64,... URI' },
    awayLogoData: { type: 'string', desc: 'Away logo as data:image/png;base64,... URI' },
  },
  display: {
    showShotClock:  { type: 'boolean', desc: 'Show shot clock' },
    showTimeouts:   { type: 'boolean', desc: 'Show timeout pips' },
    showFouls:      { type: 'boolean', desc: 'Show foul count & bonus' },
    showTeamName:   { type: 'boolean', desc: 'Show team name subtitle' },
    showTeamLogo:   { type: 'boolean', desc: 'Show team logo / color swatch' },
    showPossession: { type: 'boolean', desc: 'Show possession indicator' },
    showPeriod:     { type: 'boolean', desc: 'Show period label' },
  },
};

// ─────────────────────────────────────────────────────────────
//  Input validation / coercion helpers
// ─────────────────────────────────────────────────────────────

function coerce(value, type) {
  if (type === 'number')  return typeof value === 'number' ? value : Number(value);
  if (type === 'boolean') {
    if (typeof value === 'boolean') return value;
    if (value === 'true'  || value === 1)  return true;
    if (value === 'false' || value === 0)  return false;
    return Boolean(value);
  }
  return String(value);
}

function validateAndCoerce(body, schemaSection) {
  const out = {};
  const errors = [];
  for (const [key, value] of Object.entries(body)) {
    if (!(key in schemaSection)) {
      errors.push(`Unknown field: "${key}"`);
      continue;
    }
    try {
      out[key] = coerce(value, schemaSection[key].type);
    } catch (e) {
      errors.push(`Invalid value for "${key}": ${e.message}`);
    }
  }
  return { out, errors };
}

// ─────────────────────────────────────────────────────────────
//  HTTP helpers
// ─────────────────────────────────────────────────────────────

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

function json(res, code, data) {
  cors(res);
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(data, null, 2));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', chunk => { raw += chunk; if (raw.length > 20 * 1024 * 1024) reject(new Error('Body too large')); });
    req.on('end', () => {
      try { resolve(JSON.parse(raw || '{}')); }
      catch (e) { reject(new Error('Invalid JSON')); }
    });
    req.on('error', reject);
  });
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js':   'text/javascript',
  '.css':  'text/css',
  '.png':  'image/png',
  '.ico':  'image/x-icon',
};

// ─────────────────────────────────────────────────────────────
//  HTTP server
// ─────────────────────────────────────────────────────────────

const server = http.createServer(async (req, res) => {
  const url    = new URL(req.url, `http://localhost:${PORT}`);
  const method = req.method.toUpperCase();
  const route  = url.pathname;

  // ── CORS pre-flight ──
  if (method === 'OPTIONS') {
    cors(res);
    res.writeHead(204);
    res.end();
    return;
  }

  // ── SSE stream ──
  if (route === '/api/events' && method === 'GET') {
    cors(res);
    res.writeHead(200, {
      'Content-Type':  'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection':    'keep-alive',
      'X-Accel-Buffering': 'no',   // disable nginx buffering if behind proxy
    });
    // Send an initial full snapshot so the client is immediately up-to-date
    sseWrite(res, 'state', { state, logos, display });
    // Keep-alive comment every 15s to prevent proxy timeouts
    const keepAlive = setInterval(() => { try { res.write(': keep-alive\n\n'); } catch(_){} }, 15000);
    sseClients.add(res);
    req.on('close', () => { sseClients.delete(res); clearInterval(keepAlive); });
    return;
  }

  // ── GET /api/state ──
  if (route === '/api/state' && method === 'GET') {
    return json(res, 200, { state, logos, display });
  }

  // ── GET /api/schema ──
  if (route === '/api/schema' && method === 'GET') {
    return json(res, 200, SCHEMA);
  }

  // ── POST /api/state ──
  if (route === '/api/state' && method === 'POST') {
    let body;
    try { body = await readBody(req); }
    catch (e) { return json(res, 400, { error: e.message }); }

    const { out, errors } = validateAndCoerce(body, SCHEMA.state);
    if (errors.length) return json(res, 400, { errors });

    queueState(out);
    return json(res, 200, { ok: true, applied: out });
  }

  // ── POST /api/logos ──
  if (route === '/api/logos' && method === 'POST') {
    let body;
    try { body = await readBody(req); }
    catch (e) { return json(res, 400, { error: e.message }); }

    const { out, errors } = validateAndCoerce(body, SCHEMA.logos);
    if (errors.length) return json(res, 400, { errors });

    queueLogos(out);
    return json(res, 200, { ok: true, applied: Object.keys(out) });
  }

  // ── POST /api/display ──
  if (route === '/api/display' && method === 'POST') {
    let body;
    try { body = await readBody(req); }
    catch (e) { return json(res, 400, { error: e.message }); }

    const { out, errors } = validateAndCoerce(body, SCHEMA.display);
    if (errors.length) return json(res, 400, { errors });

    queueDisplay(out);
    return json(res, 200, { ok: true, applied: out });
  }

  // ── POST /api/reset ──
  if (route === '/api/reset' && method === 'POST') {
    state = { ...DEFAULT_STATE };
    logos = { ...DEFAULT_LOGOS };
    // display flags intentionally preserved
    pendingState   = null;
    pendingLogos   = null;
    broadcast(true);
    return json(res, 200, { ok: true, message: 'Game reset. Display flags preserved.' });
  }

  // ── Static file serving ──
  let filePath = path.join(__dirname, route === '/' ? '/control.html' : route);
  // Security: prevent path traversal
  if (!filePath.startsWith(__dirname)) {
    return json(res, 403, { error: 'Forbidden' });
  }
  const ext  = path.extname(filePath).toLowerCase();
  const mime = MIME[ext] || 'application/octet-stream';
  fs.readFile(filePath, (err, data) => {
    if (err) { return json(res, 404, { error: 'Not found', path: route }); }
    cors(res);
    res.writeHead(200, { 'Content-Type': mime });
    res.end(data);
  });
});

server.listen(PORT, () => {
  console.log('');
  console.log('╔══════════════════════════════════════════════════════════╗');
  console.log('║              🏀  SCOREBUG SERVER  RUNNING                ║');
  console.log('╠══════════════════════════════════════════════════════════╣');
  console.log(`║  Control panel  →  http://localhost:${PORT}/control.html     ║`);
  console.log(`║  Overlay        →  http://localhost:${PORT}/overlay.html     ║`);
  console.log(`║  API state      →  http://localhost:${PORT}/api/state        ║`);
  console.log(`║  API schema     →  http://localhost:${PORT}/api/schema       ║`);
  console.log(`║  SSE stream     →  http://localhost:${PORT}/api/events       ║`);
  console.log('╠══════════════════════════════════════════════════════════╣');
  console.log('║  No npm install needed — uses Node.js built-ins only     ║');
  console.log('╚══════════════════════════════════════════════════════════╝');
  console.log('');
});
