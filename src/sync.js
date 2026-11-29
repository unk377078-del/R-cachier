'use strict';
(function () {
  const COLLECTIONS = ['products', 'customers', 'cashiers', 'expenses'];
  const state = {
    cfg: null,
    target: '',
    applying: false,
    flushing: false,
    outbox: [],
    peekNo: null,
    peekDailyNo: null,
    es: null,
    known: {},
    ready: false,
    connected: false,
    hubDevice: '',
    status: 'off',
    lastError: '',
    retryTimer: null,
    streamTimer: null
  };
  let flushTimer = null;
  let peekTimer = null;

  function setStatus(next, detail) {
    state.status = next;
    state.lastError = detail || '';
    paintBadge();
  }

  function paintBadge() {
    try {
      const stale = document.getElementById('kashSyncBadge');
      if (stale && stale.parentNode) stale.parentNode.removeChild(stale);
    } catch (error) {  }
  }

  function syncToday() {
    if (typeof window.today === 'function') return window.today();
    const d = new Date();
    return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
  }

  function fullCore() {
    const core = {};
    const db = DB || {};
    for (const key of Object.keys(db)) { if (key !== 'invoices') core[key] = db[key]; }
    return JSON.parse(JSON.stringify(core));
  }

  function fullPayload() {
    return {
      device: state.cfg ? state.cfg.deviceCode : 'unknown',
      core: fullCore(),
      invoices: JSON.parse(JSON.stringify((DB && DB.invoices) || [])),
      deletedInvoices: [],
      deletedCore: {}
    };
  }

  async function get(pathname) {
    const res = await fetch(state.target + pathname, { cache: 'no-store' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    return res.json();
  }

  async function post(pathname, body) {
    const res = await fetch(state.target + pathname, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    return res.json();
  }

  function initKnown() {
    for (const name of COLLECTIONS) {
      const list = Array.isArray(DB && DB[name]) ? DB[name] : [];
      state.known[name] = new Set(list.map((r) => r && r.id).filter((id) => id !== undefined && id !== null));
    }
  }

  function stamp(applied) {
    if (!applied) return;
    try {
      const db = DB;
      if (!db) return;
      if (applied.collections) {
        for (const name of Object.keys(applied.collections)) {
          const list = Array.isArray(db[name]) ? db[name] : [];
          const byId = new Map(list.map((r) => [r.id, r]));
          for (const rec of applied.collections[name]) {
            if (rec._deleted) continue;
            if (byId.has(rec.id)) Object.assign(byId.get(rec.id), { _v: rec._v, _by: rec._by });
          }
        }
      }
      if (Array.isArray(applied.invoices) && Array.isArray(db.invoices)) {
        const byNo = new Map(db.invoices.map((inv) => [inv.no, inv]));
        for (const inv of applied.invoices) {
          const hit = byNo.get(inv.no);
          if (hit) Object.assign(hit, { _v: inv._v, _by: inv._by });
        }
      }
    } catch (error) {  }
  }

  function refreshUI() {
    try {
      if (typeof renderGrid === 'function' && typeof cart !== 'undefined' && Array.isArray(cart)) {
        renderGrid(curCat);
        if (typeof renderCart === 'function') renderCart();
        if (typeof renderTotals === 'function') renderTotals();
      }
    } catch (error) {  }
    try {
      const admin = document.getElementById('screen-admin');
      const visible = admin && admin.classList && (admin.classList.contains('active') || admin.style.display === 'block');
      if (visible && typeof switchTab === 'function' && window.__adminTab) switchTab(window.__adminTab);
    } catch (error) {  }
  }

  function applyDelta(delta) {
    if (!delta) return;
    state.applying = true;
    try {
      const db = DB;
      if (!db) return;
      if (delta.collections) {
        for (const name of Object.keys(delta.collections)) {
          const list = Array.isArray(db[name]) ? db[name] : [];
          const byId = new Map(list.map((r) => [r.id, r]));
          for (const rec of delta.collections[name]) {
            if (!rec || rec.id === undefined || rec.id === null) continue;
            if (rec._deleted) { byId.delete(rec.id); continue; }
            byId.set(rec.id, rec);
          }
          db[name] = Array.from(byId.values());
          if (!state.known[name]) state.known[name] = new Set();
          for (const rec of delta.collections[name]) {
            if (!rec || rec.id === undefined) continue;
            if (rec._deleted) state.known[name].delete(rec.id); else state.known[name].add(rec.id);
          }
        }
      }
      if (delta.meta) {
        const incomingSettings = delta.meta.settings;
        const localSettings = db.settings || {};
        Object.assign(db, delta.meta);
        if (incomingSettings) {
          db.settings = Object.assign({}, incomingSettings, {
            selectedPrinter: localSettings.selectedPrinter || '',
            lastAutoBackupDate: localSettings.lastAutoBackupDate || null,
            lastHourlyBackup: localSettings.lastHourlyBackup || null
          });
        }
      }
      if (Array.isArray(delta.invoices) && delta.invoices.length) {
        if (!Array.isArray(db.invoices)) db.invoices = [];
        const index = new Map(db.invoices.map((inv, i) => [inv.no, i]));
        for (const inv of delta.invoices) {
          const at = index.get(inv.no);
          if (at === undefined) { db.invoices.push(inv); index.set(inv.no, db.invoices.length - 1); }
          else db.invoices[at] = inv;
          if (typeof markInvoiceDirty === 'function') markInvoiceDirty(inv);
        }
      }
      if (Array.isArray(delta.deletedInvoices) && delta.deletedInvoices.length) {
        db.invoices = (db.invoices || []).filter((inv) => !delta.deletedInvoices.includes(inv.no));
        if (typeof markInvoiceDeleted === 'function') {
          for (const no of delta.deletedInvoices) markInvoiceDeleted(no);
        }
      }
      if (typeof save === 'function') save();
      refreshUI();
      refreshPeek();
    } finally {
      state.applying = false;
    }
  }

  function applyState(data) {
    if (!data || !data.hasData) return;
    const core = data.core || {};
    const collections = {};
    for (const name of COLLECTIONS) collections[name] = Array.isArray(core[name]) ? core[name] : [];
    const meta = {};
    for (const key of Object.keys(core)) {
      if (COLLECTIONS.includes(key) || key === 'auditLog' || key === 'invoiceSeq' || key === 'dailySeq') continue;
      meta[key] = core[key];
    }
    if (Array.isArray(core.auditLog)) meta.auditLog = core.auditLog;
    applyDelta({ collections, meta, invoices: Array.isArray(data.invoices) ? data.invoices : [] });
  }

  function addDeletions(payload) {
    const deletedCore = {};
    for (const name of COLLECTIONS) {
      const list = Array.isArray(payload.core[name]) ? payload.core[name] : [];
      const now = new Set(list.map((r) => r && r.id).filter((id) => id !== undefined && id !== null));
      if (!state.known[name]) state.known[name] = new Set();
      const gone = [];
      for (const id of state.known[name]) { if (!now.has(id)) gone.push(id); }
      state.known[name] = now;
      if (gone.length) deletedCore[name] = gone;
    }
    payload.deletedCore = deletedCore;
  }

  function scheduleFlush(delay) {
    if (state.retryTimer) return;
    state.retryTimer = setTimeout(() => { state.retryTimer = null; flush(); }, delay || 2500);
  }

  async function flush() {
    if (state.flushing || !state.ready) return;
    state.flushing = true;
    try {
      while (state.outbox.length) {
        const payload = state.outbox[0];
        try {
          const result = await post('/api/changes', payload);
          state.outbox.shift();
          stamp(result && result.applied);
          if (!state.connected) setStatus('online');
        } catch (error) {
          setStatus('offline', error.message);
          state.flushing = false;
          scheduleFlush(2500);
          return;
        }
      }
      setStatus('online');
    } finally {
      state.flushing = false;
    }
  }

  function push(payload) {
    if (!state.ready || state.applying || !state.cfg || !state.cfg.enabled) return;
    try {
      const copy = {
        device: state.cfg.deviceCode,
        core: payload.core,
        invoices: payload.invoices || [],
        deletedInvoices: payload.deletedNo || [],
        deletedCore: {}
      };
      addDeletions(copy);
      state.outbox.push(copy);
      if (state.outbox.length > 200) state.outbox.splice(0, state.outbox.length - 200);
      flush();
    } catch (error) { console.warn('sync push skipped:', error); }
  }

  function connectStream() {
    if (state.streamTimer) { clearTimeout(state.streamTimer); state.streamTimer = null; }
    if (!state.cfg || !state.cfg.enabled) return;
    try { if (state.es) state.es.close(); } catch (error) {  }
    let es;
    try { es = new EventSource(state.target + '/api/events'); }
    catch (error) { state.streamTimer = setTimeout(connectStream, 3000); return; }
    state.es = es;
    es.onopen = () => { setStatus('online'); state.connected = true; paintBadge(); };
    es.onmessage = (event) => {
      let data;
      try { data = JSON.parse(event.data); } catch (error) { return; }
      if (data.type === 'hello') { state.connected = true; paintBadge(); return; }
      if (data.type === 'delta') { applyDelta(data); }
    };
    es.onerror = () => {
      state.connected = false;
      paintBadge();
      try { es.close(); } catch (error) {  }
      state.es = null;
      state.streamTimer = setTimeout(connectStream, 3000);
    };
  }

  async function allocatePair(date) {
    if (!state.cfg || !state.cfg.enabled) return null;
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 1500);
      const res = await fetch(state.target + '/api/allocate', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ date: date || syncToday(), noCount: 1, dailyCount: 1 }),
        signal: controller.signal
      });
      clearTimeout(timer);
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const result = await res.json();
      if (!result || !Array.isArray(result.nos) || !result.nos.length) throw new Error('empty allocation');
      const pair = { no: result.nos[0], dailyNo: Array.isArray(result.dailyNos) ? result.dailyNos[0] : null };
      refreshPeek();
      return pair;
    } catch (error) {
      setStatus('offline', error.message);
      return null;
    }
  }

  async function refreshPeek() {
    if (!state.cfg || !state.cfg.enabled) return;
    try {
      const health = await get('/api/health?date=' + syncToday());
      if (!health) return;
      if (typeof health.nextNo === 'number') state.peekNo = health.nextNo;
      if (typeof health.nextDailyNo === 'number') state.peekDailyNo = health.nextDailyNo;
      if (!state.cfg.deviceCode && health.deviceCode) state.cfg.deviceCode = health.deviceCode;
    } catch (error) {  }
  }

  async function bootstrap() {
    try {
      const data = await get('/api/state');
      if (!data) throw new Error('no state');
      if (data.deviceCode) state.hubDevice = data.deviceCode;
      paintBadge();
      if (!data.hasData) {
        await post('/api/seed', fullPayload());
        setStatus('online');
      } else {
        applyState(data);
        setStatus('online');
        state.outbox.push(fullPayload());
        flush();
      }
    } catch (error) {
      setStatus('offline', error.message);
      state.streamTimer = setTimeout(bootstrap, 4000);
      return;
    }
    connectStream();
    refreshPeek();
  }

  async function init() {
    if (state.ready) return;
    if (!window.electronAPI || typeof window.electronAPI.syncConfig !== 'function') return;
    let cfg = null;
    try { cfg = await window.electronAPI.syncConfig(); } catch (error) { console.error('sync config unavailable:', error); return; }
    state.cfg = cfg;
    if (!cfg || !cfg.enabled) { paintBadge(); return; }
    const relay = String(cfg.relayUrl || '').replace(/\/+$/, '');
    state.target = relay || ('http://127.0.0.1:' + (cfg.port || 3210));
    initKnown();
    state.ready = true;
    paintBadge();
    await bootstrap();
    if (!flushTimer) flushTimer = setInterval(() => { if (state.outbox.length) flush(); }, 8000);
    if (!peekTimer) peekTimer = setInterval(refreshPeek, 10000);
  }

  function stop() {
    if (state.streamTimer) { clearTimeout(state.streamTimer); state.streamTimer = null; }
    if (state.retryTimer) { clearTimeout(state.retryTimer); state.retryTimer = null; }
    try { if (state.es) state.es.close(); } catch (error) {  }
    state.es = null;
    state.ready = false;
    state.connected = false;
    state.outbox = [];
    state.status = 'off';
    state.lastError = '';
    state.hubDevice = '';
    state.target = '';
    paintBadge();
  }

  async function reload() {
    stop();
    state.cfg = null;
    state.known = {};
    await init();
  }

  window.KashSync = {
    init,
    push,
    isApplying: () => state.applying,
    allocatePair,
    isEnabled: () => !!(state.cfg && state.cfg.enabled),
    peekNo: function () { return state.peekNo; },
    peekDailyNo: function () { return state.peekDailyNo; },
    reload,
    stop,
    status: () => ({ status: state.status, connected: state.connected, hubDevice: state.hubDevice, deviceCode: state.cfg && state.cfg.deviceCode, pending: state.outbox.length, target: state.target, error: state.lastError }),
    forceSync: () => { if (state.cfg && state.cfg.enabled) { bootstrap(); } }
  };
})();
