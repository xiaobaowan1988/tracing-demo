// 用真实浏览器验收前端全链路追踪。需要 playwright、kubectl。约 1 分钟，有失败则退出码为 1
const { chromium } = require('playwright');
const { execFileSync } = require('child_process');
const http = require('http');

const clusterIP = (ns, svc) => execFileSync('kubectl', ['-n', ns, 'get', 'svc', svc, '-o', 'jsonpath={.spec.clusterIP}']).toString();
const GW = clusterIP('apisix', 'apisix-gateway'), OAP = clusterIP('skywalking', 'skywalking-oap');
const HOST = 'app.example.com';
const sleep = ms => new Promise(r => setTimeout(r, ms));
let failed = false;
const check = (name, ok, detail = '') => { if (!ok) failed = true; console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok || !detail ? '' : '  实际：' + detail}`); };

const request = (host, port, path, { method = 'GET', headers = {}, body } = {}) => new Promise((resolve, reject) => {
  const req = http.request({ host, port, path, method, headers }, res => {
    let text = ''; res.on('data', d => text += d); res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, text }));
  });
  req.on('error', reject); req.end(body);
});
const gateway = (path, o = {}) => request(GW, 80, path, { ...o, headers: { Host: HOST, ...o.headers } });

async function spansOf(traceId) {
  const query = `{queryTrace(traceId:"${traceId}"){spans{segmentId spanId parentSpanId refs{parentSegmentId parentSpanId} serviceCode endpointName type peer isError}}}`;
  const r = await request(OAP, 12800, '/graphql', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ query }) });
  return JSON.parse(r.text).data.queryTrace.spans;
}
// 等 trace 里出现指定的服务。上报后可能过几十秒才能查到
async function trace(traceId, services) {
  let spans = [];
  for (let i = 0; i < 50; i++) {
    spans = await spansOf(traceId);
    if (services.every(s => spans.some(x => x.serviceCode === s))) break;
    await sleep(1000);
  }
  return spans;
}
// 从浏览器的 span 开始，沿父子关系能走到的服务
function chain(spans) {
  const seen = new Set(), names = [];
  const visit = s => {
    const key = s.segmentId + s.spanId;
    if (seen.has(key)) return;
    seen.add(key);
    if (!names.includes(s.serviceCode)) names.push(s.serviceCode);
    spans.filter(c => (c.segmentId === s.segmentId && c.parentSpanId === s.spanId) ||
      c.refs.some(r => r.parentSegmentId === s.segmentId && r.parentSpanId === s.spanId)).forEach(visit);
  };
  spans.filter(s => s.serviceCode === 'demo-web').forEach(visit);
  return { names, complete: seen.size === spans.length };
}

(async () => {
  const browser = await chromium.launch({ args: ['--no-proxy-server', `--host-resolver-rules=MAP ${HOST} ${GW}, MAP third.example.net ${GW}`] });
  const page = await browser.newPage();
  const calls = [], reports = [], posts = new Set();
  page.on('request', r => { if (r.method() === 'POST') posts.add(new URL(r.url()).pathname); if (r.url().includes('/v3/segments')) reports.push(r); });
  page.on('response', async r => { const u = new URL(r.url()); if (u.pathname.startsWith('/api/')) calls.push({ path: u.pathname, status: r.status(), sw8: (await r.request().allHeaders()).sw8, id: r.headers()['x-trace-id'] }); });
  const third = [];
  await page.route('http://third.example.net/**', r => { third.push(r.request()); r.fulfill({ status: 200, headers: { 'Access-Control-Allow-Origin': '*' }, body: 'ok' }); });

  const click = async id => {
    const n = calls.length;
    await page.click(id);
    await page.waitForFunction(n => document.querySelector('#log').textContent.split('X-Trace-Id').length > n + 1, n);
    while (calls.length === n) await sleep(20);
    return calls[n];
  };
  const sent = c => Buffer.from(c.sw8.split('-')[1], 'base64').toString();

  await page.goto(`http://${HOST}/app/`);
  const submit = await click('#submit'), query = await click('#query'), missing = await click('#missing');
  const other = await page.evaluate(() => fetch('http://third.example.net/x').then(r => r.status, e => String(e)));
  await page.waitForResponse(r => r.url().includes('/v3/segments'), { timeout: 10000 });

  // 收到响应后马上离开页面，数据要靠 sendBeacon 送出（Playwright 看不到这个请求，所以用 trace 是否完整来判断）
  const leaving = await click('#query');
  await page.goto(`http://${HOST}/`);
  await sleep(500);
  await browser.close();

  console.log('== 正常链路');
  const SERVICES = ['demo-web', 'apisix-public', 'order-service'];
  const found = new Map(await Promise.all([query, submit, leaving, missing].map(async c => [c, await trace(c.id, SERVICES)])));
  for (const [name, c, status] of [
    ['查询订单（XHR）', query, 200],
    ['下单（fetch）', submit, 200],
    ['请求后立刻跳转页面', leaving, 200],
    ['请求不存在的接口', missing, 404],
  ]) {
    check(`${name}：响应的 X-Trace-Id 就是浏览器生成的 TraceID`, c.status === status && c.id === sent(c), `HTTP ${c.status} ${c.id} / ${sent(c)}`);
    const spans = found.get(c), { names, complete } = chain(spans);
    check(`${name}：${names.join(' → ')}，${spans.length} 个 span 全部相连`, SERVICES.every((s, i) => names[i] === s) && complete, JSON.stringify(spans.map(s => [s.serviceCode, s.type, s.endpointName, s.peer])));
    if (c === missing) check('失败的请求在浏览器 span 上标为错误', spans.some(s => s.serviceCode === 'demo-web' && s.isError));
  }
  check('第三方请求不带 sw8，正常返回', other === 200 && third.length === 1 && !third[0].headers().sw8, `${other} ${third.length}`);

  console.log('== 伪造的 sw8');
  const uuid = () => require('crypto').randomUUID();
  const make = (o = {}) => { const f = { trace: uuid(), segment: uuid(), service: 'demo-web', instance: 'v1.0.0', endpoint: '/app/', address: HOST, span: 0, ...o }; const e = s => Buffer.from(s).toString('base64'); return { id: f.trace, sw8: `1-${e(f.trace)}-${e(f.segment)}-${f.span}-${e(f.service)}-${e(f.instance)}-${e(f.endpoint)}-${e(f.address)}` }; };
  const send = (sw8, headers = {}) => gateway('/api/orders/1', { headers: { sw8, ...headers } });
  const good = make(); check('格式正确的放行（对照）', (await send(good.sw8)).headers['x-trace-id'] === good.id);
  for (const [name, o] of [['冒充 order-service', { service: 'order-service' }], ['TraceID 不是 UUID', { trace: 'forged-id' }], ['地址不是当前域名', { address: 'demo-order-service-8081' }], ['页面路径里有脚本', { endpoint: '/<script>alert(1)</script>' }], ['spanId 不为 0', { span: 7 }]]) {
    const f = make(o), id = (await send(f.sw8)).headers['x-trace-id'];
    check(`${name}：被清除`, id && id !== f.id, id);
  }
  const echo = await gateway('/echo', { headers: { sw8: make().sw8, 'sw8-correlation': 'forged', 'sw8-x': 'forged', Upgrade: 'websocket' } });
  check('sw8-correlation、sw8-x 清除；跳过追踪的请求不带 sw8 到后端', echo.status === 200 && echo.text.startsWith('sw8= sw8-correlation= sw8-x= '), echo.text);

  console.log('== 上报接口');
  const segment = (o = {}, span = {}) => JSON.stringify([{ traceId: uuid(), traceSegmentId: uuid(), service: 'demo-web', serviceInstance: 'v1.0.0', spans: [{ operationName: '/app/', startTime: Date.now() - 5, endTime: Date.now(), spanId: 0, parentSpanId: -1, spanLayer: 'Http', spanType: 'Exit', isError: false, componentId: 10001, peer: HOST, tags: [], ...span }], ...o }]);
  const report = body => gateway('/v3/segments', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body }).then(r => r.status);
  check('只上报追踪，没有性能和报错数据', [...posts].sort().join() === '/api/orders,/v3/segments', [...posts].join());
  check('浏览器的定时上报不带 sw8', reports.length >= 1 && reports.every(r => !r.headers().sw8), String(reports.length));
  const status = { ok: await report(segment()), service: await report(segment({ service: 'order-service' })), entry: await report(segment({}, { spanType: 'Entry' })), refs: await report(segment({}, { refs: [{}] })), junk: await report('not json') };
  check('正常数据收下（对照）', status.ok === 200, String(status.ok));
  check('冒充后端服务、Entry span、伪造引用、非 JSON 都返回 400', [status.service, status.entry, status.refs, status.junk].every(s => s === 400), JSON.stringify(status));
  const gql = await gateway('/graphql', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{"query":"{version}"}' });
  const other3 = await gateway('/v3/segment', { method: 'POST', body: '{}' });
  check('OAP 的其他接口从外面访问不到', !/"data"/.test(gql.text) && /demo/.test(other3.text), gql.text.slice(0, 80) + other3.text.slice(0, 80));
  check('上报接口只允许 POST', (await gateway('/v3/segments')).status === 405);
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(2); });
