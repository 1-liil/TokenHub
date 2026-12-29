// 在已启动的 V0.6 隔离后端验证浏览器结算；只使用本地临时代理和测试 Redis。
// 用法：node tokenhub_v06_browser.cjs <V0.6 前端目录> <msedge.exe 路径>
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { execFileSync, spawn } = require('node:child_process');

const [webRoot, edge] = process.argv.slice(2);
const host = '127.0.0.1';
const origin = `http://${host}:18888`;
const mime = {
  '.html': 'text/html; charset=utf-8', '.js': 'application/javascript', '.css': 'text/css',
  '.png': 'image/png', '.woff': 'font/woff', '.ttf': 'font/ttf'
};
const group = text => text.replace(/\B(?=(\d{3})+$)/g, ',');
const quote = JSON.stringify;
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

async function until(label, test) {
  const deadline = Date.now() + 20000;
  do {
    const value = await test();
    if (value) return value;
    await wait(200);
  } while (Date.now() < deadline);
  throw new Error(`等待超时：${label}`);
}

async function api(route, token, method = 'GET', data) {
  const headers = {};
  if (token) headers.authorization = token;
  if (data) headers['Content-Type'] = 'application/json';
  const response = await fetch(`${origin}/api${route}`, {
    method, headers, body: data && JSON.stringify(data), signal: AbortSignal.timeout(6000), redirect: 'error'
  });
  assert(response.ok, `${method} ${route}：HTTP ${response.status}`);
  const body = await response.json();
  assert(body.success, `${method} ${route}：接口返回失败`);
  return body.data;
}

async function login(phone) {
  await api(`/user/code?phone=${phone}`, null, 'POST');
  const code = execFileSync('docker', ['exec', 'tokenhub-v06-test-redis', 'redis-cli', 'GET', `login:code:${phone}`], {
    encoding: 'utf8', timeout: 6000, stdio: ['ignore', 'pipe', 'ignore']
  }).trim();
  assert(/^\d+$/.test(code), '测试验证码不可用');
  const token = await api('/user/login', null, 'POST', { phone, code });
  assert(typeof token === 'string' && token.length > 0, '测试登录失败');
  return token;
}

async function reserve(admin, buyer, packageId) {
  const now = Math.floor(Date.now() / 1000);
  const activity = await api('/activities', admin, 'POST', {
    packageId, title: 'V06 Edge CDP fixture', priceCents: 1250, stock: 2,
    beginEpoch: now - 60, endEpoch: now + 3600
  });
  await api(`/activities/${activity}/publish`, admin, 'POST');
  const id = await api(`/activities/${activity}/seckill`, buyer, 'POST');
  assert(typeof id === 'string' && /^[1-9]\d*$/.test(id), '订单号必须为无损字符串');
  const order = await until('订单落库', async () => {
    const state = await api(`/order/${id}/status`, buyer);
    assert.notEqual(state.status, 'FAILED', '测试订单落库失败');
    return state.status === 'CREATED' && state.order;
  });
  assert.equal(order.orderId, id);
  assert.equal(order.mockPayEligible, true);
  assert.equal(order.orderStatus, 'UNPAID');
  assert.equal(typeof order.tokenCount, 'string');
  return order;
}

async function main() {
  assert(webRoot && edge, '用法：node tokenhub_v06_browser.cjs <V0.6 前端目录> <msedge.exe 路径>');
  const root = fs.realpathSync(webRoot);
  assert(fs.existsSync(path.join(root, 'orders.html')), '前端目录缺少 orders.html');
  assert(fs.existsSync(edge), '找不到 Edge 可执行文件');
  const browserProfile = fs.mkdtempSync(path.join(os.tmpdir(), 'tokenhub-v06-edge-'));
  let browser, ws, admin, buyer;
  const posts = new Map();
  const proxy = http.createServer((req, res) => {
    if (!req.url || !req.url.startsWith('/') || req.url.startsWith('//')) {
      res.writeHead(400).end();
      return;
    }
    const pathname = new URL(req.url, origin).pathname;
    if (pathname.startsWith('/api/')) {
      if (req.method === 'POST' && /^\/api\/order\/\d+\/mock-pay$/.test(pathname)) {
        posts.set(pathname, (posts.get(pathname) || 0) + 1);
      }
      const upstream = http.request({ hostname: host, port: 18088, path: req.url.slice(4),
        method: req.method, headers: req.headers }, result => {
        res.writeHead(result.statusCode, result.headers);
        result.pipe(res);
      });
      upstream.setTimeout(7000, () => upstream.destroy());
      upstream.on('error', () => res.writeHead(502).end());
      req.pipe(upstream);
      return;
    }
    const file = path.resolve(root, '.' + pathname);
    const type = mime[path.extname(file)];
    if (!file.startsWith(root + path.sep) || !type || !fs.statSync(file, { throwIfNoEntry: false })?.isFile()) {
      res.writeHead(404).end();
      return;
    }
    res.setHeader('Content-Type', type);
    fs.createReadStream(file).pipe(res);
  });
  try {
    await new Promise((resolve, reject) => proxy.once('error', reject).listen(18888, host, resolve));
    buyer = await login('19900000946');
    await api('/account/list', buyer);
    admin = await login('19900000999');
    const second = await reserve(admin, buyer, 2);
    const other = await api(`/order/${second.orderId}/mock-pay`, buyer, 'POST');
    const target = await reserve(admin, buyer, 1);
    const id = target.orderId;
    const payRoute = `/api/order/${id}/mock-pay`;
    const before = await api('/account/list', buyer);

    browser = spawn(edge, ['--headless=new', '--no-first-run', '--remote-debugging-port=0',
      '--user-data-dir=' + browserProfile, 'about:blank'], { stdio: 'ignore' });
    let launchError;
    browser.once('error', err => { launchError = err; });
    const port = await until('Edge DevTools', () => {
      if (launchError) throw launchError;
      assert.equal(browser.exitCode, null, 'Edge 提前退出');
      const file = path.join(browserProfile, 'DevToolsActivePort');
      return fs.existsSync(file) && fs.readFileSync(file, 'utf8').split(/\r?\n/, 1)[0];
    });
    const tab = await until('Edge 页面', async () => {
      const response = await fetch(`http://${host}:${port}/json/list`, { signal: AbortSignal.timeout(3000) });
      return (await response.json()).find(target => target.type === 'page');
    });
    ws = new WebSocket(tab.webSocketDebuggerUrl);
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Edge DevTools WebSocket 超时')), 5000);
      ws.onopen = () => { clearTimeout(timer); resolve(); };
      ws.onerror = () => { clearTimeout(timer); reject(new Error('Edge DevTools WebSocket 连接失败')); };
    });
    const pending = new Map();
    const errors = [];
    let seq = 0;
    ws.onmessage = ({ data }) => {
      const msg = JSON.parse(data);
      if (msg.method === 'Runtime.exceptionThrown') errors.push(msg.params.exceptionDetails.text);
      const callback = pending.get(msg.id);
      if (callback) {
        pending.delete(msg.id);
        clearTimeout(callback.timer);
        if (msg.error) callback.reject(new Error(msg.error.message));
        else callback.resolve(msg.result);
      }
    };
    function call(method, params = {}) {
      const id = ++seq;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => { pending.delete(id); reject(new Error(`${method} 超时`)); }, 5000);
        pending.set(id, { resolve, reject, timer });
        ws.send(JSON.stringify({ id, method, params }));
      });
    }
    async function evaluate(expression) {
      const result = await call('Runtime.evaluate', { expression, returnByValue: true });
      if (result.exceptionDetails) throw new Error(result.exceptionDetails.text);
      return result.result.value;
    }
    const click = (parent, label) => evaluate(`(() => {
      const el = [...(${parent})?.querySelectorAll('button') || []].find(button => button.textContent.trim() === ${quote(label)} && !button.disabled);
      if (!el) return false;
      el.click();
      return true;
    })()`);
    await call('Page.enable');
    await call('Runtime.enable');
    await call('Page.addScriptToEvaluateOnNewDocument', {
      source: `if (location.origin === ${quote(origin)}) sessionStorage.setItem('token', ${quote(buyer)});`
    });
    await call('Page.navigate', { url: origin + '/orders.html' });
    const row = `[...document.querySelectorAll('.el-table__body tr')].find(tr => tr.cells[0]?.textContent.trim() === ${quote(id)})`;
    await until('模拟支付按钮', () => click(row, '模拟支付'));
    const confirmation = 'document.querySelector(".el-message-box")';
    await until('取消模拟支付', () => click(confirmation, '取消'));
    assert.equal(posts.get(payRoute) || 0, 0);
    await until('重新打开确认框', () => click(row, '模拟支付'));
    await until('确认模拟支付', () => click(confirmation, '确认模拟支付'));
    const receipt = 'document.querySelector(\'.th-card[role="status"]\')';
    await until('结算回执和订单状态', () => evaluate(`(${receipt})?.textContent.includes(${quote(id)}) &&
      (${row})?.textContent.includes('已模拟结算') && !(${row})?.textContent.includes('模拟支付')`));
    assert.equal(posts.get(payRoute), 1);
    assert(await evaluate(`(${receipt}).textContent.includes(${quote(group(target.tokenCount))})`));
    assert(await evaluate(`document.querySelector('.th-notice').textContent.includes('未扣除真实资金')`));

    const accounts = await api('/account/list', buyer);
    const selected = accounts.find(account => account.modelId !== other.modelId &&
      BigInt(account.balance) === BigInt(before.find(old => old.modelId === account.modelId)?.balance || '0') + BigInt(target.tokenCount));
    assert(selected, '所选模型的余额未正确增加');
    const secondary = accounts.find(account => account.modelId === other.modelId);
    assert.deepEqual(secondary, before.find(account => account.modelId === other.modelId), '其他模型余额不应改变');
    const history = await api(`/account/transactions?modelId=${selected.modelId}&page=1&size=1`, buyer);
    assert.equal(history.items[0].orderId, id);
    assert.equal(history.items[0].afterBalance, selected.balance);
    assert.equal(history.items[0].delta, target.tokenCount);

    await until('打开结算模型账户', () => click(receipt, '查看额度账户'));
    const transactions = 'document.querySelector(".el-table__body")';
    const balance = 'document.querySelector(".th-stat__value")';
    await until('所选模型余额和流水', () => evaluate(`location.search === ${quote('?modelId=' + selected.modelId)} &&
      (${balance})?.textContent.trim() === ${quote(group(selected.balance))} &&
      (${transactions})?.textContent.includes(${quote(id)}) && (${transactions}).textContent.includes('模拟结算发放')`));
    assert(await evaluate(`!(${transactions}).textContent.includes(${quote(other.orderId)})`));
    await evaluate('document.querySelector(".el-select input").click()');
    await until('选择另一个模型', () => evaluate(`(() => {
      const item = [...document.querySelectorAll('.el-select-dropdown__item')].find(el => el.textContent.trim() === ${quote(secondary.modelName || secondary.modelKey)});
      if (!item) return false;
      item.click();
      return true;
    })()`));
    await until('另一个模型余额和流水独立', () => evaluate(`(${balance})?.textContent.trim() === ${quote(group(secondary.balance))} &&
      (${transactions})?.textContent.includes(${quote(other.orderId)}) && !(${transactions}).textContent.includes(${quote(id)})`));

    const orderList = await api('/order/list?page=1&size=5', buyer);
    await call('Page.navigate', { url: origin + '/index.html' });
    await until('首页账户数、订单数和最近订单', () => evaluate(`(() => {
      const cards = [...document.querySelectorAll('.th-stat')];
      return cards.some(card => card.innerText.includes('模型额度账户') && card.querySelector('.th-stat__value').textContent.trim() === ${quote(String(accounts.length))}) &&
        cards.some(card => card.innerText.includes('累计订单') && card.querySelector('.th-stat__value').textContent.trim() === ${quote(String(orderList.total))}) &&
        (${row})?.textContent.includes('已模拟结算');
    })()`));
    assert.deepEqual(errors, []);
    console.log('V0.6 Edge：模拟支付取消和确认、回执、模型余额隔离、流水和首页统计通过。');
  } finally {
    if (ws) ws.close();
    if (browser && browser.exitCode === null) {
      await new Promise(resolve => {
        const timer = setTimeout(resolve, 3000);
        browser.once('close', () => { clearTimeout(timer); resolve(); });
        browser.kill();
      });
    }
    await Promise.allSettled([admin, buyer].filter(Boolean).map(token => api('/user/logout', token, 'POST')));
    proxy.closeAllConnections();
    proxy.close();
    try { fs.rmSync(browserProfile, { recursive: true, force: true, maxRetries: 3, retryDelay: 150 }); }
    catch (_) { console.warn('未能清理 Edge 临时配置目录：' + browserProfile); }
  }
}

main().catch(err => {
  console.error(err.message);
  process.exitCode = 1;
});
