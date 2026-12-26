#!/usr/bin/env python3
"""拓扑准确性对账：用 apm-demo 的完整业务，逐条边比较拓扑图里的请求数和真实次数。约 3 分钟

真实次数来自 MySQL 里新增的订单和成交，再按业务代码换算成每个组件的调用次数，不依赖追踪数据。
期间不能有其他流量。需要 kubectl。
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROUNDS, READS, PAGES = 6, 10, 40
WEB = "demo_topology-apm_1-0"      # APISIX 按“命名空间_Ingress 名_规则序号-路径序号”生成的服务名
VIRTUAL = {"mysql:3306", "redis:6379", "kafka:9092", "mongo:27017", "User"}
POOL_SIZE = 10      # 连接池回收旧连接时，每条会多一次 mysql 的 Connection/close

urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))


def kubectl(*args, **kwargs):
    return subprocess.run(["kubectl", *args], check=True, capture_output=True, text=True, **kwargs).stdout


def cluster_ip(namespace, service):
    return kubectl("-n", namespace, "get", "svc", service, "-o", "jsonpath={.spec.clusterIP}")


GATEWAY = cluster_ip("apisix", "apisix-gateway")
OAP = f"http://{cluster_ip('skywalking', 'skywalking-oap')}:12800/graphql"


def call(host, path, body=None):
    request = urllib.request.Request(f"http://{GATEWAY}{path}", body and json.dumps(body).encode(),
                                     {"Host": f"{host}.topo.example.com", "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        return response.read()


def sql(query):
    out = kubectl("-n", "demo", "exec", "deploy/mysql", "--", "sh", "-c",
                  'exec mysql -N -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" -e "$0" 2>/dev/null', query)
    return [int(value) for value in out.split()]


def order(side, price, qty, source="STRATEGY"):
    return json.loads(call("order", "/api/orders", {"clientOrderId": str(uuid.uuid4()), "symbol": "BTC-USDT",
                                                     "side": side, "price": price, "qty": qty, "source": source}))


def play():
    """一轮：拉低均线，再以高价成交触发信号，最后吃掉策略挂出的卖单，让订单簿恢复为空。"""
    sent = 0
    for _ in range(4):
        order("SELL", 10_000, 1)
        order("BUY", 10_000, 1)
        sent += 2
    order("SELL", 15_000, 5)
    trade = order("BUY", 15_000, 5, "USER")["trades"][0]["tradeId"]
    sent += 2
    for _ in range(20):
        if sql(f"SELECT COUNT(*) FROM orders WHERE client_order_id = 'strategy-{trade}'") == [1]:
            order("BUY", 15_000, 5)
            return sent + 1
        time.sleep(0.2)
    sys.exit("策略没有发出信号，订单簿里可能有残留的挂单")


def graphql(query, **variables):
    request = urllib.request.Request(OAP, json.dumps({"query": query, "variables": variables}).encode(),
                                     {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        result = json.load(response)
    if result.get("errors"):
        sys.exit(f"OAP query failed: {result['errors']}")
    return result["data"]


def count(side, source, target, duration):
    entity = {"serviceName": source, "normal": source not in VIRTUAL,
              "destServiceName": target, "destNormal": target not in VIRTUAL}
    result = graphql("query($x:String!,$n:Entity!,$d:Duration!){r:execExpression(expression:$x,entity:$n,duration:$d)"
                     "{error results{values{value}}}}",
                     x=f"service_relation_{side}_cpm", n=entity, d=duration)["r"]
    return sum(int(v["value"]) for r in result["results"] or [] for v in r["values"] if v["value"] is not None)


def minute(seconds=0):
    return time.strftime("%Y-%m-%d %H%M", time.gmtime(time.time() + seconds))


kubectl("apply", "-f", os.path.join(DIR, "deploy/topology-ingress.yaml"))
for host in ("order", "web"):      # 等路由生效
    for _ in range(60):
        try:
            call(host, "/api/orders/0")
        except urllib.error.HTTPError as e:
            # 订单 0 不存在，order-service 返回 JSON 格式的 404；路由没生效时 APISIX 也是 404
            if e.code == 404 and b"error_msg" not in e.read():
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        sys.exit(f"{host} 的路由没有生效")
# 上面 web 的请求经 frontend 转发到 order-service：若原样透传 sw8，OAP 会把 frontend 的地址当成 order-service
play()      # 完整走一遍，让 OAP 先学到各服务的地址
time.sleep(20)
time.sleep(61 - time.time() % 60)      # 对齐到新的一分钟，不把预热流量算进来

start = minute()
before = sql("SELECT COUNT(*) FROM orders; SELECT COUNT(*) FROM trades")
sent = sum(play() for _ in range(ROUNDS))
for _ in range(READS):
    call("order", "/api/orders/1")
for _ in range(PAGES):
    call("web", "/")
time.sleep(3)
orders, trades = (a - b for a, b in zip(sql("SELECT COUNT(*) FROM orders; SELECT COUNT(*) FROM trades"), before))
signals = orders - sent
end = minute()
time.sleep(75)      # 等指标落库
duration = {"start": start, "end": end, "step": "MINUTE"}

# 期望值：（客户端侧，服务端侧），None 表示这一侧没有 agent
expected = {
    ("User", "apisix-public"): (None, sent + READS + PAGES),
    ("apisix-public", "order-service"): (sent + READS, sent + READS),
    ("apisix-public", WEB): (PAGES, None),
    # 每笔委托：插入、提交事务；每笔成交：插入 1 次、更新双方委托 2 次
    ("order-service", "mysql:3306"): (orders * 2 + trades * 3 + READS, None),
    # 每笔委托：幂等检查；每笔成交：更新最新价（本脚本里一笔委托最多成交一次）
    ("order-service", "redis:6379"): (orders + trades, None),
    ("order-service", "matching-engine"): (orders, orders),
    ("order-service", "kafka:9092"): (trades, None),
    ("kafka:9092", "strategy-gateway"): (None, trades),
    ("strategy-gateway", "strategy-engine"): (trades, trades),
    ("strategy-gateway", "mongo:27017"): (trades + signals, None),
    ("strategy-gateway", "redis:6379"): (signals, None),
    ("strategy-gateway", "order-service"): (signals, signals),
}
topology = graphql("query($d:Duration!){t:getGlobalTopology(duration:$d){nodes{id name} calls{source target}}}",
                   d=duration)["t"]
names = {node["id"]: node["name"] for node in topology["nodes"]}
edges = {(names[c["source"]], names[c["target"]]) for c in topology["calls"]}

print(f"真实业务：网关下单 {sent}，策略下单 {signals}，成交 {trades}，查询 {READS}，页面 {PAGES}\n")
failed = False
for (source, target), wanted in expected.items():
    actual = [None if w is None else count(side, source, target, duration)
              for side, w in zip(("client", "server"), wanted)]
    spare = POOL_SIZE if target == "mysql:3306" else 0
    ok = (source, target) in edges and all(w is None or w <= a <= w + spare for a, w in zip(actual, wanted))
    failed |= not ok
    detail = "  ".join(f"{name} {a}/{w}" for name, a, w in zip(("客户端侧", "服务端侧"), actual, wanted) if w is not None)
    print(f"  {'PASS' if ok else 'FAIL'}  {source} -> {target}：{detail}")
extra = sorted(f"{a} -> {b}" for a, b in edges - expected.keys())
print(f"  {'FAIL' if extra else 'PASS'}  没有多余的边" + (f"：{', '.join(extra)}" if extra else ""))
sys.exit(1 if failed or extra else 0)
