#!/usr/bin/env python3
"""用 apm-demo 自带的 tracing/verify.py 检查从入口进来的 trace：verify-apm.py [browser|nginx|apisix]

检查规则全部来自 apm-demo，这里只替换请求的发起方式：browser 用真实浏览器点页面，另外两个用普通 HTTP 请求。
需要 APM_DEMO、kubectl，browser 还需要 node 和 playwright。
"""
import importlib.util
import json
import os
import subprocess
import sys
import time
import urllib.request
import uuid

GATEWAYS = {"browser": ("apisix", "apisix-gateway", "app.example.com", ["demo-web", "apisix-public"]),
            "apisix": ("apisix", "apisix-gateway", "app.example.com", ["apisix-public"]),
            "nginx": ("ingress-sw-test", "ingress-sw-test-ingress-nginx-controller", "api-test.example.com",
                      ["ingress-nginx-public"])}
mode = sys.argv[1] if len(sys.argv) > 1 else "browser"
namespace, service, host, entry = GATEWAYS[mode]


def cluster_ip(ns, svc):
    return subprocess.check_output(["kubectl", "-n", ns, "get", "svc", svc, "-o", "jsonpath={.spec.clusterIP}"], text=True)


urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
spec = importlib.util.spec_from_file_location("apm_verify", os.path.join(os.environ["APM_DEMO"], "tracing/verify.py"))
apm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(apm)
apm.OAP = f"http://{cluster_ip('skywalking', 'skywalking-oap')}:12800/graphql"
apm.ORDERS = f"http://{cluster_ip('demo', 'order-service')}:8081/api/orders"      # 只用来准备和清理订单簿
gateway = cluster_ip(namespace, service)


def by_http(body):
    def call(path, data=None):
        request = urllib.request.Request(f"http://{gateway}{path}", data and json.dumps(data).encode(),
                                         {"Host": host, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=20) as response:
            return json.load(response), response.headers["X-Trace-Id"]
    placed, trace_id = call("/api/orders", body)
    return placed, trace_id, call(f"/api/orders/{placed['orderId']}")[1]


def by_browser(body):
    script = """
const { chromium } = require('playwright');
(async () => {
  const [gateway, host, body] = process.argv.slice(1);
  const browser = await chromium.launch({ args: ['--no-proxy-server', `--host-resolver-rules=MAP ${host} ${gateway}`] });
  const page = await browser.newPage();
  await page.goto(`http://${host}/app/`);
  const out = await page.evaluate(async body => {
    const placed = await fetch('/api/orders', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body });
    const order = await placed.json();
    const read = await fetch('/api/orders/' + order.orderId);
    return [order, placed.headers.get('X-Trace-Id'), read.headers.get('X-Trace-Id')];
  }, body);
  await page.waitForTimeout(3000);      // 等 SDK 上报
  console.log(JSON.stringify(out));
  await browser.close();
})();"""
    return json.loads(subprocess.check_output(["node", "-e", script, gateway, host, json.dumps(body)], text=True))


print("下单：")
apm.order("SELL", 10_000, 1)
apm.order("BUY", 10_000, 1, source="STRATEGY")
apm.order("SELL", 15_000, 5)
trigger, trace_id, read_trace_id = (by_browser if mode == "browser" else by_http)(
    {"clientOrderId": str(uuid.uuid4()), "symbol": "BTC-USDT", "side": "BUY", "price": 15_000, "qty": 5, "source": "USER"})
print(f"  {mode} 触发单 -> {trigger['status']}, trades={len(trigger['trades'])}")

result, spans, logs = {}, [], []
deadline = time.time() + 60
while time.time() < deadline:
    spans, logs, read_logs = apm.query_spans(trace_id), apm.query_logs(trace_id), apm.query_logs(read_trace_id)
    seen = [s["serviceCode"] for s in spans]
    result = {**{f"入口 ({name})": name in seen for name in entry},
              **apm.checks(spans), **apm.value_checks(logs, trigger["orderId"]),
              "日志：MySQL 查询返回的行": any("SELECT" in log and "status=FILLED" in log for log in read_logs)}
    if all(result.values()):
        break
    time.sleep(3)
apm.order("BUY", 15_000, 5, source="STRATEGY")      # 吃掉策略挂出的卖单，让订单簿恢复为空

print(f"\ntrace {trace_id}（{len(spans)} spans，{len(logs)} 条日志）：")
result["所有 span 属于同一棵树"] = apm.print_tree(spans) == 1
roots = [s["serviceCode"] for s in spans if s["parentSpanId"] == -1 and not s["refs"]]
result[f"根 span 是 {entry[0]}"] = roots == entry[:1]
print()
for name, ok in result.items():
    print(f"  {'PASS' if ok else 'FAIL'}  {name}")
sys.exit(0 if all(result.values()) else 1)
