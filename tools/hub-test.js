// Protocol test for the sync hub: seed, merge, broadcast, allocation.
const os = require('os');
const fs = require('fs');
const path = require('path');

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'kashhub-'));
process.env.KASHOFF_SYNC_PORT = '3311';
process.env.KASHOFF_SYNC_ROLE = 'relay';
process.env.KASHOFF_SYNC_DEVICE = 'TEST-RELAY';

const { startSyncHub, getSyncConfig } = require('../src/synchub');

const base = 'http://127.0.0.1:3311';
const post = (p, body) => fetch(base + p, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }).then((r) => r.json());
const get = (p) => fetch(base + p).then((r) => r.json());

function assert(cond, label) {
  if (!cond) { console.error('FAIL: ' + label); process.exitCode = 1; }
  else console.log('ok: ' + label);
}

(async () => {
  await startSyncHub(dir);
  const cfg = getSyncConfig();
  assert(cfg.listening === true, 'relay listens on port 3311');

  let state = await get('/api/state');
  assert(state.hasData === false, 'starts empty');

  // Device A seeds the shop.
  const seed = {
    device: 'A',
    core: { shopName: 'محل الاختبار', products: [{ id: 1, name: 'فراخ', price: 100, stock: 0 }], customers: [], cashiers: [], expenses: [], settings: { selectedPrinter: 'PRN-A', taxRate: 0 } },
    invoices: [{ no: 1, dailyNo: 1, date: '2026-11-27T10:00:00', net: 100 }],
    deletedInvoices: []
  };
  const seeded = await post('/api/seed', seed);
  assert(seeded.ok && seeded.seeded !== false, 'seed accepted');

  // Subscribe before the next change to verify live push.
  const controller = new AbortController();
  const events = [];
  const stream = await fetch(base + '/api/events', { signal: controller.signal });
  const reader = stream.body.getReader();
  (async () => {
    const decoder = new TextDecoder();
    let buffer = '';
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let at;
        while ((at = buffer.indexOf('\n\n')) >= 0) {
          const chunk = buffer.slice(0, at); buffer = buffer.slice(at + 2);
          const line = chunk.split('\n').find((l) => l.startsWith('data: '));
          if (line) { try { events.push(JSON.parse(line.slice(6))); } catch (e) { /* ignore */ } }
        }
      }
    } catch (e) { /* aborted */ }
  })();

  await new Promise((r) => setTimeout(r, 150));

  // Device B changes a price, adds an invoice and deletes a product.
  const applied = await post('/api/changes', {
    device: 'B',
    core: { shopName: 'محل الاختبار', products: [{ id: 1, name: 'فراخ', price: 120, stock: 0 }, { id: 2, name: 'بط', price: 200, stock: 0 }], customers: [], cashiers: [], expenses: [], settings: { selectedPrinter: 'PRN-B', taxRate: 14 } },
    invoices: [{ no: 2, dailyNo: 2, date: '2026-11-27T11:00:00', net: 120 }],
    deletedInvoices: [],
    deletedCore: {}
  });
  assert(applied.ok && applied.rev > 0, 'changes merged with a new revision');

  state = await get('/api/state');
  assert(state.core.products.length === 2, 'new product reached the shared state');
  assert(state.core.products.find((p) => p.id === 1).price === 120, 'price update applied');
  assert(state.core.products.find((p) => p.id === 1)._v === 2, 'record version bumped');
  assert(state.invoices.length === 2, 'invoice from device B stored');
  assert(state.core.settings.taxRate === 14, 'shop setting synced');
  assert(state.core.settings.selectedPrinter === undefined, 'per-device printer setting is never shared');

  // Deletion by explicit id.
  await post('/api/changes', { device: 'A', core: { products: [{ id: 1, name: 'فراخ', price: 120, stock: 0 }], customers: [], cashiers: [], expenses: [] }, invoices: [], deletedCore: { products: [2] } });
  state = await get('/api/state');
  assert(state.core.products.length === 1, 'explicit deletion applied');

  // Invoice numbering is central: no duplicates across devices.
  const a1 = await post('/api/allocate', { date: '2026-11-27', noCount: 1, dailyCount: 1 });
  const a2 = await post('/api/allocate', { date: '2026-11-27', noCount: 1, dailyCount: 1 });
  assert(a1.nos[0] !== a2.nos[0], 'invoice numbers allocated once each');
  assert(a2.dailyNos[0] === a1.dailyNos[0] + 1, 'daily numbers are sequential');
  assert(a1.dailyNos[0] > 2, 'daily counter resumes after existing invoices');

  // Same content twice must not create a new revision.
  const before = (await get('/api/state')).rev;
  await post('/api/changes', { device: 'A', core: { products: [{ id: 1, name: 'فراخ', price: 120, stock: 0 }], customers: [], cashiers: [], expenses: [] }, invoices: [] });
  const after = (await get('/api/state')).rev;
  assert(before === after, 'idempotent push does not bump revision');

  assert(events.some((e) => e.type === 'delta'), 'live delta broadcast to subscribers');

  controller.abort();
  console.log('hub test done');
  process.exit(process.exitCode || 0);
})().catch((error) => { console.error(error); process.exit(1); });
