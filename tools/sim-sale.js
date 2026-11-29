// Simulates a real sale inside a running instance (printing stubbed out) and prints the invoice numbers.
const port = process.argv[2];

(async () => {
  const list = await fetch(`http://127.0.0.1:${port}/json`).then((r) => r.json());
  const page = list.find((t) => t.type === 'page' && /index\.html$/.test(t.url));
  const ws = new WebSocket(page.webSocketDebuggerUrl);
  const expression = `(async function(){
    window.printInv=function(){return Promise.resolve();};
    session={id:1,name:'اختبار',role:'مدير'};
    cart=[{name:'فراخ',displayName:'فراخ',count:1,type:'weight',qty:1,weight:1.5,price:100,discount:0,isCleanFee:false}];
    curPayMethod='نقدي';
    const before=DB.invoices.length;
    await finalizeSale(150,{sub:150,ed:0,tax:0,net:150});
    await new Promise(r=>setTimeout(r,400));
    const inv=DB.invoices[DB.invoices.length-1];
    return {added:DB.invoices.length-before,dailyNo:inv&&inv.dailyNo,no:inv&&inv.no,peek:peekNextDailyNo(),all:DB.invoices.map(i=>i.dailyNo).sort((a,b)=>a-b)};
  })()`;

  ws.onopen = () => ws.send(JSON.stringify({ id: 1, method: 'Runtime.evaluate', params: { expression, awaitPromise: true, returnByValue: true } }));
  ws.onmessage = (event) => {
    const msg = JSON.parse(event.data);
    if (msg.id !== 1) return;
    if (msg.result && msg.result.exceptionDetails) console.error('EXCEPTION', JSON.stringify(msg.result.exceptionDetails.exception && msg.result.exceptionDetails.exception.description));
    else console.log(JSON.stringify(msg.result.result.value));
    ws.close();
    process.exit(0);
  };
})();
