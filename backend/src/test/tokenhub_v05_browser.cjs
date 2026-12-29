// V0.5 browser integration uses the acceptance fixture, without logging credentials.
const fs=require('node:fs'),path=require('node:path'),os=require('node:os'),http=require('node:http');
const {spawn,execFileSync}=require('node:child_process');
const assert=require('node:assert/strict');
const [root,edge]=process.argv.slice(2);
const origin='http://127.0.0.1:18886';
const tmp=fs.mkdtempSync(path.join(os.tmpdir(),'tokenhub-v05-browser-'));
const proxy=http.createServer((req,res)=>{
  const clean=new URL(req.url,origin).pathname;
  if(clean.startsWith('/api/')) {
    const up=http.request('http://127.0.0.1:18086'+req.url.slice(4),{method:req.method,headers:req.headers},result=>{res.writeHead(result.statusCode,result.headers);result.pipe(res);});
    up.on('error',()=>{res.writeHead(502);res.end();});req.pipe(up);return;
  }
  const file=path.resolve(root,'.'+clean), ext={'.html':'text/html; charset=utf-8','.js':'application/javascript','.css':'text/css','.png':'image/png','.woff':'font/woff','.ttf':'font/ttf'};
  if(!file.startsWith(path.resolve(root)+path.sep)||!ext[path.extname(file)]||!fs.existsSync(file)){res.writeHead(404);res.end();return;}
  res.setHeader('Content-Type',ext[path.extname(file)]);fs.createReadStream(file).pipe(res);
});
async function until(fn,step){for(let i=0;i<70;i++){try{const v=await fn();if(v)return v;}catch(_){}await new Promise(r=>setTimeout(r,250));}throw Error('Timed out: '+step);}
async function inspect(){
  await new Promise((resolve,reject)=>proxy.once('error',reject).listen(18886,'127.0.0.1',resolve));
  const phone='19900000951';
  assert((await(await fetch(origin+'/api/user/code?phone='+phone,{method:'POST'})).json()).success);
  const code=execFileSync('docker',['exec','tokenhub-v05-test-redis','redis-cli','GET','login:code:'+phone],{encoding:'utf8'}).trim();
  const token=(await(await fetch(origin+'/api/user/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone,code})})).json()).data;
  assert(token);
  const order=(await(await fetch(origin+'/api/order/list',{headers:{authorization:token}})).json()).data.items[0];
  assert(order && typeof order.orderId==='string' && order.tokenCount===100000 && order.orderStatus==='UNPAID');
  const browser=spawn(edge,['--headless=new','--no-first-run','--remote-debugging-port=0','--user-data-dir='+tmp,'about:blank'],{stdio:'ignore'});
  let ws;
  try{
    const port=await until(()=>fs.readFileSync(path.join(tmp,'DevToolsActivePort'),'utf8').split(/\r?\n/)[0],'DevTools');
    const tab=await until(async()=>(await(await fetch('http://127.0.0.1:'+port+'/json/list')).json()).find(x=>x.type==='page'),'Page');
    ws=new WebSocket(tab.webSocketDebuggerUrl);
    await new Promise((r,j)=>{ws.onopen=r;ws.onerror=j;});
    let id=0;const pending=new Map(),errors=[];
    ws.onmessage=({data})=>{const m=JSON.parse(data);if(pending.has(m.id)){const p=pending.get(m.id); pending.delete(m.id); m.error?p.reject(m.error):p.resolve(m.result);}if(m.method==='Runtime.exceptionThrown')errors.push(m.params.exceptionDetails.text);};
    const call=(method,params={})=>new Promise((resolve,reject)=>{pending.set(++id,{resolve,reject});ws.send(JSON.stringify({id,method,params}));});
    const evalJs=async expression=>(await call('Runtime.evaluate',{expression,returnByValue:true})).result.value;
    await call('Page.enable');await call('Runtime.enable');
    await call('Page.addScriptToEvaluateOnNewDocument',{source:'if(location.origin==='+JSON.stringify(origin)+') sessionStorage.setItem("token",'+JSON.stringify(token)+')'});
    await call('Page.navigate',{url:origin+'/models.html'});
    await until(()=>evalJs('document.body.innerText.includes("demo-text-v1") && document.body.innerText.includes("Demo Labs")'),'models');
    await call('Page.navigate',{url:origin+'/package-detail.html?id=1'});
    await until(()=>evalJs('document.body.innerText.includes("100,000 Token") && document.body.innerText.includes("V05 acceptance")'),'package and activities');
    await call('Page.navigate',{url:origin+'/orders.html'});
    await until(()=>evalJs('document.querySelector(".el-table__body")?.textContent.includes('+JSON.stringify(order.orderId)+')'),'orders');
    await evalJs('[...document.querySelectorAll("button")].find(b=>b.textContent.trim()==="详情").click()');
    await until(()=>evalJs('document.querySelector(".el-dialog__body")?.textContent.includes('+JSON.stringify(order.orderId)+')'),'order detail');
    assert(await evalJs('document.querySelector(".el-dialog__body").textContent.includes("未支付") && document.querySelector(".el-dialog__body").textContent.includes("100,000")'));
    assert.deepEqual(errors,[]);
    console.log('V0.5 Edge: catalog, activities, exact order ID',order.orderId,', 100000 tokens, UNPAID');
  }finally{if(ws)ws.close();browser.kill();await fetch(origin+'/api/user/logout',{method:'POST',headers:{authorization:token}});}
}
inspect().catch(e=>{console.error(e.message);process.exitCode=1;}).finally(()=>proxy.close());
