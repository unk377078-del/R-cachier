// End-to-end check: two running instances (relay + client) over the real CDP endpoint.
const RELAY = Number(process.env.RELAY_PORT || 9401);
const CLIENT = Number(process.env.CLIENT_PORT || 9402);

async function pageWs(port) {
  const list = await fetch(`http://127.0.0.1:${port}/json`).then((r) => r.json());
  const page = list.find((t) => t.type === 'page' && /index.html$/.test(t.url)) || list.find((t) => t.type === 'page');
  if (!page) throw new Error('no page target on ' + port);
  return page.webSocketDebuggerUrl;
}

function connect(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    let id = 0;
    const pending = new Map();
    ws.onmessage = (event) => {
      const msg = JSON.parse(event.data);
      if (msg.id && pending.has(msg.id)) { pending.get(msg.id)(msg); pending.delete(msg.id); }
    };
    ws.onopen = () => resolve({
      evaluate: (expression) => new Promise((res, rej) => {
        const myId = ++id;
        pending.set(myId, (msg) => {
          if (msg.error) return rej(new Error(JSON.stringify(msg.error)));
          const r = msg.result && msg.result.result;
          if (msg.result && msg.result.exceptionDetails) return rej(new Error(JSON.stringify(msg.result.exceptionDetails.text || msg.result.exceptionDetails)));
          res(r && r.value);
        });
        ws.send(JSON.stringify({ id: myId, method: 'Runtime.evaluate', params: { expression, awaitPromise: true, returnByValue: true } }));
      }),
      close: () => ws.close()
    });
    ws.onerror = (e) => reject(new Error('ws error ' + (e.message || '')));
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let failures = 0;
function check(cond, label, extra) {
  if (cond) console.log('ok: ' + label);
  else { failures++; console.error('FAIL: ' + label + (extra !== undefined ? ' -> ' + JSON.stringify(extra) : '')); }
}

(async () => {
  const relay = await connect(await pageWs(RELAY));
  const client = await connect(await pageWs(CLIENT));

  for (let i = 0; i < 40; i++) {
    const ready = await relay.evaluate("typeof window.KashSync==='object' && DB && Array.isArray(DB.products)");
    if (ready) break;
    await sleep(250);
  }
  await sleep(1500);

  check(await relay.evaluate("(KashSync.status()||{}).connected===true"), 'relay instance is connected to its hub');
  check(await client.evaluate("(KashSync.status()||{}).connected===true"), 'client instance is connected to the relay');
  check((await client.evaluate('(KashSync.status()||{}).target')) === 'http://127.0.0.1:3210', 'client points at the relay URL');

  const before = await client.evaluate('DB.products.length');

  // Product created on the relay must appear on the client within a second.
  await relay.evaluate("(function(){DB.products.push({id:9001,code:'SYNC1',barcode:'',shortcut:'',name:'منتج مزامنة',price:123,type:'weight',cat:'أخرى',unit:'كجم',cost:0,minStock:0,stock:0,active:true,cleanFee:false,cleanFeeAmount:0,shortcutOrder:9001});save();return 'pushed';})()");
  let seen = null;
  for (let i = 0; i < 24; i++) {
    await sleep(250);
    seen = await client.evaluate("DB.products.find(p=>p.id===9001)?.price");
    if (seen === 123) break;
  }
  check(seen === 123, 'relay product reached the client in realtime', seen);
  check((await client.evaluate('DB.products.length')) === before + 1, 'client collection grew by exactly one');

  // A price change on the client must come back to the relay.
  await client.evaluate("(function(){const p=DB.products.find(x=>x.id===9001);p.price=150;save();return p.price;})()");
  let back = null;
  for (let i = 0; i < 24; i++) {
    await sleep(250);
    back = await relay.evaluate("DB.products.find(p=>p.id===9001)?.price");
    if (back === 150) break;
  }
  check(back === 150, 'client change reached the relay', back);

  // Invoice created on the client must reach the relay and stay keyed by its number.
  await client.evaluate("(function(){const inv={no:777001,dailyNo:500,date:localISOStr(new Date()),cashier:'اختبار',cashierId:0,customer:null,items:[],sub:10,extraDisc:0,tax:0,net:10,method:'نقدي',paid:10,change:0};DB.invoices.push(inv);markInvoiceDirty(inv);save();return 'ok';})()");
  let hasInv = false;
  for (let i = 0; i < 24; i++) {
    await sleep(250);
    hasInv = await relay.evaluate("DB.invoices.some(i=>i.no===777001)");
    if (hasInv) break;
  }
  check(hasInv, 'invoice from the client reached the relay');

  // Per-device printer setting must not travel.
  await relay.evaluate("(function(){DB.settings.selectedPrinter='RELAY-PRINTER';save();return 1;})()");
  await sleep(1200);
  const clientPrinter = await client.evaluate("DB.settings.selectedPrinter||''");
  check(clientPrinter !== 'RELAY-PRINTER', 'printer selection stays per device', clientPrinter);

  // Central numbering: both instances get different numbers from the same counter.
  const n1 = await relay.evaluate('(async()=>{const r=await fetch(((KashSync.status()||{}).target||"http://127.0.0.1:3210")+"/api/allocate",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({date:today(),noCount:1,dailyCount:1})}).then(x=>x.json());return r.nos[0];})()');
  const n2 = await client.evaluate('(async()=>{const r=await fetch(((KashSync.status()||{}).target||"")+"/api/allocate",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({date:today(),noCount:1,dailyCount:1})}).then(x=>x.json());return r.nos[0];})()');
  check(n1 !== n2, 'shared invoice counter never hands out the same number twice', { n1, n2 });

  // Cleanup the test product so the shop data stays clean.
  await relay.evaluate("(function(){DB.products=DB.products.filter(p=>p.id!==9001);save();return 1;})()");
  await sleep(800);
  const cleaned = await client.evaluate("DB.products.some(p=>p.id===9001)");
  check(cleaned === false, 'deletion propagated to the client');

  const statusRelay = await relay.evaluate('KashSync.status()');
  const statusClient = await client.evaluate('KashSync.status()');
  console.log('status:', JSON.stringify({ relay: statusRelay, client: statusClient }));

  relay.close(); client.close();
  console.log(failures ? `E2E FAILED (${failures})` : 'E2E PASSED');
  process.exit(failures ? 1 : 0);
})().catch((error) => { console.error('E2E ERROR', error); process.exit(1); });
