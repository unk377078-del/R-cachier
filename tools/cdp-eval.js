const port = process.argv[2];
const expression = process.argv.slice(3).join(' ');

(async () => {
  const list = await fetch(`http://127.0.0.1:${port}/json`).then((r) => r.json());
  const page = list.find((t) => t.type === 'page' && /index.html$/.test(t.url)) || list.find((t) => t.type === 'page');
  const ws = new WebSocket(page.webSocketDebuggerUrl);
  ws.onopen = () => {
    ws.send(JSON.stringify({
      id: 1,
      method: 'Runtime.evaluate',
      params: { expression, awaitPromise: true, returnByValue: true }
    }));
  };
  ws.onmessage = (event) => {
    const msg = JSON.parse(event.data);
    if (msg.id !== 1) return;
    if (msg.result && msg.result.exceptionDetails) {
      const d = msg.result.exceptionDetails;
      console.error('EXCEPTION:', d.text, (d.exception && (d.exception.description || d.exception.value)) || '');
    } else {
      console.log(JSON.stringify(msg.result && msg.result.result && msg.result.result.value));
    }
    ws.close();
    process.exit(0);
  };
  ws.onerror = (e) => { console.error('WS ERROR', e.message || e); process.exit(1); };
})();
