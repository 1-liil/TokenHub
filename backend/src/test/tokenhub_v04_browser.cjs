// Local browser check: ephemeral proxy and profile, never use the old Nginx/Redis.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const http = require('node:http');
const { spawn, execFileSync } = require('node:child_process');
const [root, edge] = process.argv.slice(2);
const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'tokenhub-v04-browser-'));
const origin = 'http://127.0.0.1:18884';
const proxy = http.createServer((req, res) => {
  const clean = new URL(req.url, origin).pathname;
  if (clean.startsWith('/api/')) {
    const up = http.request('http://127.0.0.1:18084' + req.url.slice(4),
      { method: req.method, headers: req.headers }, upstream => {
        res.writeHead(upstream.statusCode, upstream.headers); upstream.pipe(res);
      });
    up.on('error', () => { res.writeHead(502); res.end(); });
    req.pipe(up); return;
  }
  const file = path.resolve(root, '.' + clean);
  const ext = { '.html':'text/html; charset=utf-8', '.js':'application/javascript', '.css':'text/css', '.png':'image/png', '.woff':'font/woff', '.ttf':'font/ttf' };
  if (!file.startsWith(path.resolve(root) + path.sep) || !ext[path.extname(file)] || !fs.existsSync(file)) {
    res.writeHead(404); res.end(); return;
  }
  res.setHeader('Content-Type', ext[path.extname(file)]); fs.createReadStream(file).pipe(res);
});
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(check, step = 'unspecified') {
  for (let i = 0; i < 70; i++) {
    try { const value = await check(); if (value) return value; } catch (_) { }
    await sleep(250);
  }
  throw Error('Timed out waiting for browser assertion: ' + step);
}
async function main() {
  await new Promise((resolve,reject) => proxy.once('error',reject).listen(18884,'127.0.0.1',resolve));
  const phone = '19900000984';
  await fetch(origin + '/api/user/code?phone=' + phone, {method:'POST'});
  const code = execFileSync('docker',['exec','tokenhub-dev-redis','redis-cli','GET','login:code:' + phone],{encoding:'utf8'}).trim();
  const token = (await (await fetch(origin+'/api/user/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone,code})})).json()).data;
  assert(token);
  const order = (await (await fetch(origin+'/api/order/list',{headers:{authorization:token}})).json()).data.items[0];
  assert(order && typeof order.orderId === 'string');
  const browser = spawn(edge,['--headless=new','--no-first-run','--remote-debugging-port=0','--user-data-dir='+profile,'about:blank'],{stdio:'ignore'});
  let socket;
  try {
    const port = await until(() => fs.readFileSync(path.join(profile,'DevToolsActivePort'),'utf8').split(/\r?\n/)[0], 'DevTools port');
    const target = await until(async () => (await (await fetch('http://127.0.0.1:'+port+'/json/list')).json()).find(x => x.type === 'page'), 'page target');
    socket = new WebSocket(target.webSocketDebuggerUrl);
    await new Promise((resolve,reject) => { socket.onopen=resolve; socket.onerror=reject; });
    let id=0; const pending = new Map(); const exceptions = [];
    socket.onmessage = ({data}) => { const m=JSON.parse(data); if(m.id && pending.has(m.id)) { const p=pending.get(m.id); pending.delete(m.id); m.error ? p.reject(m.error):p.resolve(m.result); } if(m.method==='Runtime.exceptionThrown') exceptions.push(m.params.exceptionDetails.text); };
    const call=(method,params={})=>new Promise((resolve,reject)=>{pending.set(++id,{resolve,reject});socket.send(JSON.stringify({id,method,params}));});
    const evaluate=async expression => (await call('Runtime.evaluate',{expression,returnByValue:true})).result.value;
    await call('Page.enable'); await call('Runtime.enable');
    const inject = await call('Page.addScriptToEvaluateOnNewDocument',{source:'if(location.origin==='+JSON.stringify(origin)+') sessionStorage.setItem("token",'+JSON.stringify(token)+')'});
    await call('Page.navigate',{url:origin+'/orders.html'});
    await until(() => evaluate('document.querySelector(".el-table__body")?.textContent.includes('+JSON.stringify(order.orderId)+')'), 'order table');
    await call('Page.removeScriptToEvaluateOnNewDocument',{identifier:inject.identifier});
    await evaluate('[...document.querySelectorAll("button")].find(b=>b.textContent.trim()==="详情").click()');
    await until(() => evaluate('document.querySelector(".el-dialog__body")?.textContent.includes('+JSON.stringify(order.orderId)+')'), 'detail dialog');
    assert(await evaluate('document.querySelector(".el-dialog__body").textContent.includes("¥12.50")'));
    await call('Page.navigate',{url:origin+'/package-detail.html?id=900001'});
    await until(() => evaluate('document.body.innerText.includes("¥80.00") && document.body.innerText.includes("Demo inference package")'), 'model detail');
    assert.deepEqual(exceptions, []);
    console.log('browser: exact ID',order.orderId,'shown in table and detail; amount ¥12.50; model price ¥80.00');
  } finally {
    if(socket) socket.close();
    browser.kill();
    await fetch(origin + '/api/user/logout',{method:'POST',headers:{authorization:token}});
  }
}
main().catch(e=>{console.error(e.message);process.exitCode=1;}).finally(()=>proxy.close());
