#!/usr/bin/env python3
"""order-service 的业务测试，用例按 coverage.py 报告里没走到的代码补齐。只用于测试环境。

  test-order-service.py            正常、异常和并发用例
  test-order-service.py --faults   再加上故障用例：短暂冻结撮合引擎，触发超时和 leader 切换。要在集群节点上用 root 运行

每个用例都核对接口返回和数据库，不只是把代码跑一遍。规则不明确的地方不判对错，列为“待确认”。
用 ETH-USDT 测试，标记为 STRATEGY 以免触发策略下单。
"""
import argparse
import contextlib
import glob
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

NAMESPACE, SYMBOL, PRICE = "demo", "ETH-USDT", 3000
failures, questions = [], []


def kubectl(*arguments):
    return subprocess.run(["kubectl", "-n", NAMESPACE, *arguments], check=True, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout


def http(method, path="", body=None):
    data = None if body is None else body if isinstance(body, bytes) else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=40) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}")


def request(side, qty, price=PRICE, **fields):
    return {"clientOrderId": f"test-{uuid.uuid4()}", "symbol": SYMBOL, "side": side, "price": price, "qty": qty,
            "source": "STRATEGY", **fields}


def place(side, qty, price=PRICE, **fields):
    status, result = http("POST", body=request(side, qty, price, **fields))
    if status != 200:
        raise AssertionError(f"下单失败 {status} {result}")
    return result


def sql(query):
    output = kubectl("exec", "deploy/mysql", "--", "sh", "-c",
                     f'mysql -N -uexchange -pexchange exchange -e "{query}" 2>/dev/null')
    return [line.split("\t") for line in output.splitlines()]


def rows(client_order_id):
    return int(sql(f"SELECT COUNT(*) FROM orders WHERE client_order_id = '{client_order_id}'")[0][0])


def state(order_id):
    """数据库里的 (状态, 剩余数量)。"""
    status, remaining = sql(f"SELECT status, remaining FROM orders WHERE id = {order_id}")[0]
    return status, int(remaining)


def check(name, actual, expected):
    ok = actual == expected
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"（期望 {expected}，实际 {actual}）"))
    if not ok:
        failures.append(name)


def question(text):
    print(f"  待确认  {text}")
    questions.append(text)


def drain():
    """清空这个交易对的订单簿，让用例不受残留挂单影响。直接问引擎，不依赖数据库里的状态。"""
    for side, opposite, price in (("BUY", "SELL", PRICE * 100), ("SELL", "BUY", 1)):
        left = place(side, 1_000_000, price)["remaining"]
        if left:
            # 吃剩的部分挂在最优价上，用同价同量的反向单正好抵消
            place(opposite, left, price)


def tick(trade_id):
    """策略服务收到成交后写进 MongoDB 的行情。"""
    deadline, found = time.time() + 20, ""
    while not found and time.time() < deadline:
        found = kubectl("exec", "deploy/mongo", "--", "mongosh", "--quiet", "strategy", "--eval",
                        f"const t = db.trade_ticks.findOne({{_id: {trade_id}}}); "
                        "if (t) print(t.price + ' ' + t.source)").strip()
    return found


def test_validation():
    print("参数校验：")
    for name, change in {
        "没有 clientOrderId": {"clientOrderId": None}, "没有 side": {"side": None},
        "价格为 0": {"price": 0}, "价格为负": {"price": -1}, "数量为 0": {"qty": 0}, "数量为负": {"qty": -1},
        "交易对不存在": {"symbol": "XXX-USDT"}, "没有交易对": {"symbol": None}, "side 不是 BUY/SELL": {"side": "HOLD"},
    }.items():
        body = {**request("BUY", 1), **change}
        status, _ = http("POST", body=body)
        check(f"{name}：返回 400，不落库", (status, rows(body["clientOrderId"])), (400, 0))
    check("请求不是 JSON：返回 400", http("POST", body=b"{oops")[0], 400)


def test_matching():
    print("撮合结果：")
    maker = place("SELL", 5)
    check("没有对手盘：全部挂单", (maker["status"], maker["remaining"], maker["trades"]), ("NEW", 5, []))
    check("  数据库一致", state(maker["orderId"]), ("NEW", 5))

    taker = place("BUY", 2)
    check("吃掉一部分挂单：主动方全部成交", (taker["status"], taker["remaining"]), ("FILLED", 0))
    check("  成交对手、价格、数量正确", [(t["makerOrderId"], t["price"], t["qty"]) for t in taker["trades"]],
          [(maker["orderId"], PRICE, 2)])
    check("  数据库：主动方全部成交，挂单方部分成交", (state(taker["orderId"]), state(maker["orderId"])),
          (("FILLED", 0), ("PARTIALLY_FILLED", 3)))

    taker = place("BUY", 7)
    check("对手盘不够：部分成交，剩下的挂单", (taker["status"], taker["remaining"]), ("PARTIALLY_FILLED", 4))
    check("  数据库：主动方部分成交，挂单方全部成交", (state(taker["orderId"]), state(maker["orderId"])),
          (("PARTIALLY_FILLED", 4), ("FILLED", 0)))
    check("剩余部分后来被吃完", (place("SELL", 4)["status"], state(taker["orderId"])), ("FILLED", ("FILLED", 0)))

    makers = [place("SELL", 1, PRICE + 2), place("SELL", 1, PRICE + 1), place("SELL", 1, PRICE + 1)]
    taker = place("BUY", 3, PRICE + 5)
    check("跨多个价位：先吃便宜的，同价先到先得，按挂单价成交",
          [(t["makerOrderId"], t["price"]) for t in taker["trades"]],
          [(makers[1]["orderId"], PRICE + 1), (makers[2]["orderId"], PRICE + 1), (makers[0]["orderId"], PRICE + 2)])
    check("  每笔成交都落库", int(sql("SELECT COUNT(*) FROM trades WHERE taker_order_id = "
                                f"{taker['orderId']}")[0][0]), 3)
    check("  Redis 最新价是最后一笔成交价", kubectl("exec", "deploy/redis", "--", "redis-cli", "GET",
                                           f"price:last:{SYMBOL}").strip().strip('"'), str(PRICE + 2))

    check("  成交通过 Kafka 送到策略服务", tick(taker["trades"][-1]["tradeId"]), f"{PRICE + 2} STRATEGY")


def test_query():
    print("查询：")
    order = place("SELL", 1)
    status, found = http("GET", f"/{order['orderId']}")
    check("查到刚下的单", (status, found.get("status"), found.get("price"), found.get("qty")), (200, "NEW", PRICE, 1))
    check("订单不存在：返回 404", http("GET", "/999999999")[0], 404)
    place("BUY", 1)


def test_idempotency():
    print("查重和并发：")
    body = request("SELL", 1)
    first, second = http("POST", body=body), http("POST", body=body)
    check("同一个 clientOrderId 第二次被拒，只有一笔订单", (first[0], second[0], rows(body["clientOrderId"])), (200, 400, 1))
    place("BUY", 1)

    body = request("SELL", 1)
    with ThreadPoolExecutor(10) as pool:
        codes = sorted(pool.map(lambda _: http("POST", body=body)[0], range(10)))
    check("同时提交 10 次，只成功 1 次", (codes, rows(body["clientOrderId"])), ([200] + [400] * 9, 1))
    place("BUY", 1)

    maker = place("SELL", 50)
    with ThreadPoolExecutor(10) as pool:
        takers = list(pool.map(lambda _: place("BUY", 2), range(30)))
    traded = sum(t["qty"] for r in takers for t in r["trades"])
    booked = int(sql(f"SELECT SUM(qty) FROM trades WHERE maker_order_id = {maker['orderId']}")[0][0])
    check("30 笔同时抢 50 个：不多卖，不丢成交", (traded, booked, state(maker["orderId"])), (50, 50, ("FILLED", 0)))
    ids = ",".join(str(r["orderId"]) for r in takers)
    wrong = sql(f"SELECT o.id FROM orders o LEFT JOIN trades t ON o.id IN (t.taker_order_id, t.maker_order_id) "
                f"WHERE o.id IN ({ids}) GROUP BY o.id HAVING MAX(o.qty) - MAX(o.remaining) <> COALESCE(SUM(t.qty), 0)")
    check("  每笔订单：成交量 + 剩余量 = 下单量", wrong, [])
    place("SELL", 10)

    body = request("SELL", 1, clientOrderId=(uuid.uuid4().hex * 3)[:65])
    first, retry = http("POST", body=body)[0], http("POST", body=body)[0]
    if first >= 500:
        question(f"clientOrderId 超过 64 个字符：第一次返回 {first}，重试返回 {retry}（重复），"
                 f"而数据库里有 {rows(body['clientOrderId'])} 笔订单。落库失败后，这个单号还被 Redis 占用 24 小时")


def test_default_source():
    print("默认来源：")
    place("SELL", 1)
    taker = place("BUY", 1, source=None)
    check("没有 source：按 USER 处理", tick(taker["trades"][0]["tradeId"]), f"{PRICE} USER")
    # USER 的成交可能触发策略下单，等它挂出来再清掉
    time.sleep(3)
    drain()


def engine_processes():
    found = {}
    for path in glob.glob("/proc/[0-9]*/root/etc/hostname"):
        pid = path.split("/")[2]
        try:
            with open(path) as host, open(f"/proc/{pid}/cmdline") as command:
                name = host.read().strip()
                if name.startswith("matching-") and name[9:].isdigit() and "/app/app.jar" in command.read():
                    found[name] = int(pid)
        except OSError:
            continue
    if len(found) != 3:
        sys.exit(f"没有找到 3 个撮合引擎进程（{found}），--faults 要在集群节点上用 root 运行")
    return found


@contextlib.contextmanager
def frozen(pids):
    """冻结进程。即使本脚本被杀掉，也会在 60 秒后恢复。"""
    watchdog = subprocess.Popen(["sh", "-c", f"sleep 60; kill -CONT {' '.join(map(str, pids))}"],
                                start_new_session=True)
    try:
        for pid in pids:
            os.kill(pid, signal.SIGSTOP)
        yield
    finally:
        for pid in pids:
            os.kill(pid, signal.SIGCONT)
        os.killpg(watchdog.pid, signal.SIGTERM)
        watchdog.wait()


def wait_until_matching():
    deadline = time.time() + 60
    while time.time() < deadline:
        if http("POST", body=request("SELL", 1, PRICE * 50))[0] == 200:
            return True
    return False


def test_timeout():
    print("撮合超时（冻结全部引擎约 6 秒）：")
    maker, body, before = place("SELL", 3), request("BUY", 3), restarts()
    with frozen(engine_processes().values()):
        started = time.time()
        status, _ = http("POST", body=body)
        elapsed = time.time() - started
    order_id = int(sql(f"SELECT id FROM orders WHERE client_order_id = '{body['clientOrderId']}'")[0][0])
    check("返回 504，在 5 秒左右放弃", (status, 4.5 < elapsed < 8), (504, True))
    check("订单标记为 UNKNOWN，等待对账", state(order_id), ("UNKNOWN", 3))
    check("同一个 clientOrderId 重试会被拒，不会重复下单", http("POST", body=body)[0], 400)
    check("引擎恢复后能继续下单", wait_until_matching(), True)
    # 演示的引擎没有持久卷，三个节点一起重启会丢掉订单簿，成交号也从头开始，之后的结果都不可信
    check("引擎没有重启", restarts(), before)
    # 挂单还在不在，只有引擎知道：再买一笔看能否成交
    probe = place("BUY", 3)
    if probe["status"] == "NEW":
        question(f"超时的订单 {order_id} 实际上在引擎里成交了，吃掉了挂单 {maker['orderId']}；但数据库里它仍是 "
                 f"{state(order_id)}，挂单方是 {state(maker['orderId'])}，成交记录 "
                 f"{sql(f'SELECT COUNT(*) FROM trades WHERE taker_order_id = {order_id}')[0][0]} 笔。代码里没有对账逻辑")
        place("SELL", 3)
    else:
        check("超时的订单没有进入引擎，挂单仍在", probe["trades"][0]["makerOrderId"], maker["orderId"])


def leader():
    """order-service 当前连接的 leader。"""
    logs = kubectl("logs", "deploy/order-service", "-c", "order-service")
    return "matching-" + re.findall(r"leader=(\d)", logs)[-1]


def test_leader_failover():
    print("leader 故障（冻结 leader 约 20 秒）：")
    maker, old, before = place("SELL", 2), leader(), restarts()
    with frozen([engine_processes()[old]]):
        deadline, codes = time.time() + 20, []
        while time.time() < deadline:
            codes.append(http("POST", body=request("BUY", 1, 2))[0])
            time.sleep(0.2)
    check("期间的订单要么成功，要么返回 504，没有别的错误", set(codes) <= {200, 504}, True)
    check("旧 leader 还没恢复，就已经能继续下单", codes[-1], 200)
    check("换了 leader", leader() != old, True)
    print(f"        {old} → {leader()}，{codes.count(504)} 笔超时，{codes.count(200)} 笔成功")
    check("切换后订单簿没有丢：之前的挂单还能成交", [t["makerOrderId"] for t in place("BUY", 2)["trades"]],
          [maker["orderId"]])


    # 停顿超过 10 秒的节点会被 Aeron 终止，由 Kubernetes 重启后重新加入
    deadline = time.time() + 60
    while time.time() < deadline and restarts()[old] == before[old]:
        time.sleep(1)
    kubectl("wait", "--for=condition=Ready", f"pod/{old}", "--timeout=300s")
    check("旧 leader 自动重启并归队，另外两个节点没有重启", restarts(), {**before, old: before[old] + 1})


def restarts():
    pods = json.loads(kubectl("get", "pods", "-l", "app=matching", "-o", "json"))["items"]
    return {p["metadata"]["name"]: p["status"]["containerStatuses"][0]["restartCount"] for p in pods}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--faults", action="store_true")
    arguments = parser.parse_args()
    global BASE
    BASE = f"http://{kubectl('get', 'svc', 'order-service', '-o', 'jsonpath={.spec.clusterIP}')}:8081/api/orders"
    drain()
    tests = [test_validation, test_matching, test_query, test_idempotency, test_default_source]
    for test in tests + ([test_timeout, test_leader_failover] if arguments.faults else []):
        test()
    drain()
    print(f"\n失败 {len(failures)} 项，待确认 {len(questions)} 项")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
