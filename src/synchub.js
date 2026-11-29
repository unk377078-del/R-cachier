'use strict';
const http = require('node:http');
const fs = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');

const COLLECTIONS = ['products', 'customers', 'cashiers', 'expenses'];
const META_SKIP = new Set(['invoices', 'products', 'customers', 'cashiers', 'expenses', 'auditLog', 'invoiceSeq', 'dailySeq']);

let config = null;
let configFile = '';
let server = null;
let streams = new Set();
let lastError = '';

const state = {
  rev: 0,
  collections: { products: new Map(), customers: new Map(), cashiers: new Map(), expenses: new Map() },
  auditLog: [],
  meta: {},
  invoices: new Map(),
  tombstones: { products: [], customers: [], cashiers: [], expenses: [], invoices: [] },
  noSeq: 0,
  daily: new Map() 
};

function defaultDeviceCode() {
  const host = String(os.hostname() || 'POS').replace(/[^A-Za-z0-9]/g, '').toUpperCase();
  return (host.slice(-4) || 'POS') + '-' + Math.random().toString(36).slice(2, 5).toUpperCase();
}

function defaultConfig() {
  return {
    enabled: true,
    role: 'relay',      
    relayUrl: '',       
    deviceCode: defaultDeviceCode(),
    port: 3210,
    bind: '0.0.0.0'      
  };
}

function localToday() {
  const d = new Date();
  return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
}

function lanAddresses() {
  const out = [];
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const info of interfaces[name] || []) {
      if (info.family === 'IPv4' && !info.internal) out.push({ name, address: info.address });
    }
  }
  return out;
}

async function loadConfig(userDataDir) {
  configFile = process.env.KASHOFF_SYNC_CONFIG || path.join(userDataDir, 'sync_config.json');
  try {
    const raw = await fs.readFile(configFile, 'utf8');
    config = Object.assign(defaultConfig(), JSON.parse(raw));
  } catch (error) {
    if (error.code !== 'ENOENT') console.error('sync config read failed:', error);
    config = defaultConfig();
    try { await fs.mkdir(path.dirname(configFile), { recursive: true }); await fs.writeFile(configFile, JSON.stringify(config, null, 2), 'utf8'); } catch (e) { console.error('sync config write failed:', e); }
  }
  if (process.env.KASHOFF_SYNC_ROLE) config.role = process.env.KASHOFF_SYNC_ROLE;
  if (process.env.KASHOFF_SYNC_RELAY) config.relayUrl = process.env.KASHOFF_SYNC_RELAY;
  if (process.env.KASHOFF_SYNC_PORT) config.port = Number(process.env.KASHOFF_SYNC_PORT) || config.port;
  if (process.env.KASHOFF_SYNC_DEVICE) config.deviceCode = process.env.KASHOFF_SYNC_DEVICE;
  if (process.env.KASHOFF_SYNC_BIND) config.bind = process.env.KASHOFF_SYNC_BIND;
  return config;
}

function strip(record) {
  const copy = { ...record };
  delete copy._v;
  delete copy._by;
  return JSON.stringify(copy);
}

function hasData() {
  if (state.invoices.size) return true;
  if (state.auditLog.length) return true;
  if (Object.keys(state.meta).length) return true;
  return COLLECTIONS.some((name) => state.collections[name].size > 0);
}

function snapshotInvoices() { return Array.from(state.invoices.values()); }
function snapshotCollections(only) {
  const out = {};
  for (const name of only || COLLECTIONS) out[name] = Array.from(state.collections[name].values());
  return out;
}

function fullState() {
  return {
    rev: state.rev,
    hasData: hasData(),
    deviceCode: config ? config.deviceCode : '',
    core: { ...snapshotCollections(), auditLog: state.auditLog, ...state.meta },
    invoices: snapshotInvoices()
  };
}

function allocate(dateStr, noCount, dailyCount) {
  const nos = [];
  for (let i = 0; i < Math.max(0, Math.min(500, noCount)); i++) { state.noSeq += 1; nos.push(state.noSeq); }
  const day = String(dateStr || '').slice(0, 10);
  const dailyNos = [];
  if (/^\d{4}-\d{2}-\d{2}$/.test(day)) {
    let last = state.daily.get(day) || 0;
    for (let i = 0; i < Math.max(0, Math.min(500, dailyCount)); i++) { last += 1; dailyNos.push(last); }
    state.daily.set(day, last);
  }
  return { nos, dailyNos, date: day };
}

function mergeAll(payload) {
  const device = String(payload.device || '?').slice(0, 32);
  const core = payload.core && typeof payload.core === 'object' ? payload.core : {};
  const out = { collections: {}, meta: {}, invoices: [], deletedInvoices: [], tombstones: {} };

  for (const name of COLLECTIONS) {
    const list = Array.isArray(core[name]) ? core[name] : [];
    const map = state.collections[name];
    for (const record of list) {
      if (!record || record.id === undefined || record.id === null) continue;
      if (record._deleted) continue;
      const prev = map.get(record.id);
      if (prev && strip(prev) === strip(record)) continue;
      const next = { ...record, _v: (prev ? prev._v || 0 : 0) + 1, _by: device };
      map.set(record.id, next);
      (out.collections[name] = out.collections[name] || []).push(next);
    }
    const deleted = payload.deletedCore && Array.isArray(payload.deletedCore[name]) ? payload.deletedCore[name] : [];
    for (const id of deleted) {
      const prev = map.get(id);
      if (!prev) continue;
      map.delete(id);
      state.tombstones[name].push(id);
      (out.collections[name] = out.collections[name] || []).push({ id, _deleted: true, _v: (prev._v || 0) + 1, _by: device });
      (out.tombstones[name] = out.tombstones[name] || []).push(id);
    }
  }

  if (Array.isArray(core.auditLog)) {
    const seen = new Set(state.auditLog.map((entry) => JSON.stringify(entry)));
    for (const entry of core.auditLog) {
      const key = JSON.stringify(entry);
      if (seen.has(key)) continue;
      seen.add(key);
      state.auditLog.push(entry);
    }
    if (state.auditLog.length > 5000) state.auditLog = state.auditLog.slice(-5000);
  }

  for (const key of Object.keys(core)) {
    if (META_SKIP.has(key)) continue;
    let incoming = core[key];
    if (key === 'settings' && incoming && typeof incoming === 'object') {
      incoming = { ...incoming };
      for (const deviceKey of ['selectedPrinter', 'lastAutoBackupDate', 'lastHourlyBackup']) delete incoming[deviceKey];
    }
    if (JSON.stringify(incoming) === JSON.stringify(state.meta[key])) continue;
    state.meta[key] = incoming;
    out.meta[key] = incoming;
  }

  for (const invoice of Array.isArray(payload.invoices) ? payload.invoices : []) {
    if (!invoice || invoice.no === undefined || invoice.no === null) continue;
    const prev = state.invoices.get(invoice.no);
    if (prev && strip(prev) === strip(invoice)) continue;
    const next = { ...invoice, _v: (prev ? prev._v || 0 : 0) + 1, _by: device };
    state.invoices.set(invoice.no, next);
    out.invoices.push(next);
    if (Number.isFinite(+invoice.no) && +invoice.no > state.noSeq) state.noSeq = Math.floor(+invoice.no);
    const day = String(invoice.date || '').slice(0, 10);
    const dailyNo = Number(invoice.dailyNo);
    if (/^\d{4}-\d{2}-\d{2}$/.test(day) && Number.isFinite(dailyNo) && dailyNo > (state.daily.get(day) || 0)) {
      state.daily.set(day, Math.floor(dailyNo));
    }
  }

  for (const no of Array.isArray(payload.deletedInvoices) ? payload.deletedInvoices : []) {
    if (!state.invoices.has(no)) continue;
    state.invoices.delete(no);
    state.tombstones.invoices.push(no);
    out.deletedInvoices.push(no);
    (out.tombstones.invoices = out.tombstones.invoices || []).push(no);
  }

  const changed = out.invoices.length || out.deletedInvoices.length ||
    Object.keys(out.meta).length || Object.keys(out.collections).length;
  if (changed) {
    state.rev += 1;
    out.rev = state.rev;
    out.type = 'delta';
    out.by = device;
    broadcast(out);
  }
  return out;
}

function broadcast(event) {
  const data = `data: ${JSON.stringify(event)}\n\n`;
  for (const res of streams) {
    try { res.write(data); } catch (error) { streams.delete(res); }
  }
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Max-Age', '86400');
}

function json(res, code, body) {
  cors(res);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(body));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > 80 * 1024 * 1024) { reject(new Error('payload too large')); req.destroy(); return; }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {}); }
      catch (error) { reject(error); }
    });
    req.on('error', reject);
  });
}

async function handle(req, res) {
  const url = new URL(req.url, 'http://localhost');
  if (req.method === 'OPTIONS') { cors(res); res.writeHead(204); res.end(); return; }

  if (url.pathname === '/api/health') {
    const day = String(url.searchParams.get('date') || localToday()).slice(0, 10);
    const validDay = /^\d{4}-\d{2}-\d{2}$/.test(day);
    return json(res, 200, {
      ok: true, role: config.role, deviceCode: config.deviceCode, rev: state.rev,
      invoices: state.invoices.size, hasData: hasData(), error: lastError,
      nextNo: state.noSeq + 1,
      date: day,
      nextDailyNo: validDay ? (state.daily.get(day) || 0) + 1 : null,
      bind: config.bind || '0.0.0.0',
      addresses: lanAddresses()
    });
  }
  if (url.pathname === '/api/state') return json(res, 200, fullState());

  if (url.pathname === '/api/allocate' && req.method === 'POST') {
    const body = await readBody(req).catch(() => ({}));
    return json(res, 200, allocate(body.date, body.noCount, body.dailyCount));
  }

  if (url.pathname === '/api/seed' && req.method === 'POST') {
    const body = await readBody(req).catch(() => null);
    if (!body) return json(res, 400, { ok: false, error: 'bad body' });
    if (!hasData()) {
      mergeAll({ ...body, device: body.device || config.deviceCode });
      return json(res, 200, { ok: true, seeded: true, rev: state.rev });
    }
    const applied = mergeAll({ ...body, device: body.device || config.deviceCode });
    return json(res, 200, { ok: true, seeded: false, rev: state.rev, applied });
  }

  if (url.pathname === '/api/changes' && req.method === 'POST') {
    const body = await readBody(req).catch(() => null);
    if (!body) return json(res, 400, { ok: false, error: 'bad body' });
    const applied = mergeAll(body);
    return json(res, 200, { ok: true, rev: state.rev, applied });
  }

  if (url.pathname === '/api/events') {
    cors(res);
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write(`data: ${JSON.stringify({ type: 'hello', rev: state.rev, deviceCode: config.deviceCode })}\n\n`);
    streams.add(res);
    const keepAlive = setInterval(() => { try { res.write(': ping\n\n'); } catch (error) {  } }, 20000);
    req.on('close', () => { clearInterval(keepAlive); streams.delete(res); });
    return;
  }

  json(res, 404, { ok: false, error: 'not found' });
}

async function startSyncHub(userDataDir) {
  await loadConfig(userDataDir);
  if (!config.enabled) { console.log('sync: disabled by config'); return config; }
  if (config.role !== 'relay') {
    console.log('sync: client mode -> ' + (config.relayUrl || '(no relay configured)'));
    return config;
  }
  return startRelay();
}

async function startRelay() {
  if (!config || !config.enabled || config.role !== 'relay') return config;
  if (server) return config;
  const port = Number(config.port) || 3210;
  const bind = String(config.bind || '0.0.0.0');
  lastError = '';
  server = http.createServer((req, res) => {
    handle(req, res).catch((error) => {
      lastError = error && error.message ? error.message : String(error);
      console.error('sync hub error:', error);
      try { json(res, 500, { ok: false, error: lastError }); } catch (e) {  }
    });
  });
  await new Promise((resolve) => {
    server.once('error', (error) => {
      lastError = error.message;
      console.error(`sync: cannot listen on ${port} — ${error.message}`);
      server = null;
      resolve();
    });
    server.listen(port, bind, () => {
      const addrs = lanAddresses().map((a) => `${a.name}=${a.address}`).join(', ');
      console.log(`sync: relay listening on ${bind}:${port} as ${config.deviceCode} | ${addrs || 'no LAN address'}`);
      resolve();
    });
  });
  return config;
}

function stopSyncHub() {
  if (!server) return;
  try { server.close(); } catch (error) {  }
  for (const res of streams) { try { res.end(); } catch (error) {  } }
  streams.clear();
  server = null;
  console.log('sync: relay stopped');
}

function normalizeRelayUrl(raw, port) {
  let value = String(raw || '').trim();
  if (!value) return '';
  value = value.replace(/^https?:\/\//i, '').replace(/\/+$/, '');
  const hashAt = value.indexOf('#');
  if (hashAt >= 0) value = value.slice(0, hashAt);
  const at = value.indexOf('@');
  if (at >= 0) value = value.slice(at + 1);
  const slash = value.indexOf('/');
  if (slash >= 0) value = value.slice(0, slash);
  let host = value;
  let hostPort = port;
  if (value.startsWith('[')) {
    const end = value.indexOf(']');
    host = value.slice(0, end + 1);
    const rest = value.slice(end + 1);
    if (/^:\d+$/.test(rest)) hostPort = Number(rest.slice(1)) || port;
  } else if ((value.match(/:/g) || []).length === 1) {
    const [name, portText] = value.split(':');
    host = name;
    if (/^\d+$/.test(portText)) hostPort = Number(portText) || port;
  }
  if (!host) return '';
  return 'http://' + host + ':' + hostPort;
}

async function saveConfigFile() {
  try {
    await fs.mkdir(path.dirname(configFile), { recursive: true });
    await fs.writeFile(configFile, JSON.stringify(config, null, 2), 'utf8');
  } catch (error) {
    console.error('sync config write failed:', error);
    lastError = error.message;
  }
}

async function applySyncConfig(patch) {
  const next = Object.assign({}, config || defaultConfig(), patch || {});
  next.enabled = next.enabled !== false;
  next.role = next.role === 'client' ? 'client' : 'relay';
  next.port = Number(next.port) || 3210;
  next.bind = String(next.bind || '0.0.0.0');
  next.relayUrl = normalizeRelayUrl(next.relayUrl, next.port);
  if (next.role === 'client' && !next.relayUrl) {
    return { ok: false, error: 'مفيش IP للسيرفر — اكتب IP الجهاز الأساسي الأول.' };
  }
  if (patch && String(patch.deviceCode || '').trim()) {
    next.deviceCode = String(patch.deviceCode).trim().slice(0, 32);
  }
  config = next;
  await saveConfigFile();
  stopSyncHub();
  if (config.enabled && config.role === 'relay') await startRelay();
  return { ok: !lastError, error: lastError, config: getSyncConfig() };
}

function getSyncConfig() {
  return {
    enabled: !!(config && config.enabled),
    role: config ? config.role : 'relay',
    relayUrl: config ? config.relayUrl : '',
    deviceCode: config ? config.deviceCode : '',
    port: config ? Number(config.port) || 3210 : 3210,
    bind: config ? (config.bind || '0.0.0.0') : '0.0.0.0',
    addresses: lanAddresses(),
    hasData: hasData(),
    configFile,
    listening: !!server,
    error: lastError,
    rev: state.rev,
    invoices: state.invoices.size
  };
}

module.exports = { startSyncHub, stopSyncHub, applySyncConfig, getSyncConfig };
