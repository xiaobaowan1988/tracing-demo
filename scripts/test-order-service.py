#!/usr/bin/env python3
"""order-service 的业务测试，用例按 coverage.py 报告里没走到的代码补齐。只用于测试环境。

  test-order-service.py            正常、异常和并发用例
  test-order-service.py --inject   再加上真实环境里很难出现的故障：用 Byteman 在运行中的服务里注入，不改业务代码。
                                   需要先执行 coverage.py on --inject --service order-service。会让 order-service 重启两次
  test-order-service.py --faults   再加上故障用例：短暂让写库失败，冻结撮合引擎来触发超时和 leader 切换。要在集群节点上用 root 运行

全部请求都走集群里的真实调用链，不用模拟对象，故障也在真实的 MySQL、Redis 和引擎上制造。
每个用例都核对接口返回和数据库；带 TraceID 的用例还到 SkyWalking 核对调用链：该经过的都经过，不该经过的没有经过。
规则不明确的地方不判对错，列为“待确认”。
用 ETH-USDT 测试，标记为 STRATEGY 以免触发策略下单。
"""
import argparse
import contextlib
import glob
import importlib.util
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

import coverage

NAMESPACE, SYMBOL, PRICE = "demo", "ETH-USDT", 3000
failures, questions, traces, unpublished = [], [], [], []

# 调用链上的 span
API, PLACE, INSERT = "POST:/api/orders", "OrderService.place", "OrderService.insert"
MATCHING = ["Aeron/NewOrder", "Aeron/matching/NewOrder"]
BOOKED = [API, PLACE, INSERT, "OrderRepository.insert", *MATCHING, "OrderService.decode", "OrderRepository.applyExecution"]
PUBLISHED = ["OrderService.publish", "Kafka/trades/Producer", "Kafka/trades/Consumer/strategy-gateway",
             "TradeListener.onTrade", "MongoDB/MixedBulkWriteOperation", "Aeron/strategy/TradeTick"]


def kubectl(*arguments):
    return subprocess.run(["kubectl", "-n", NAMESPACE, *arguments], check=True, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout


def load_apm_verify():
    """apm-demo 自带的 tracing/verify.py：复用它的请求头和 trace 查询。"""
    spec = importlib.util.spec_from_file_location("apm_verify",
                                                  os.path.join(os.environ["APM_DEMO"], "tracing/verify.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.OAP = f"http://{cluster_ip('skywalking', 'skywalking-oap')}:12800/graphql"
    return module


def cluster_ip(namespace, service):
    return subprocess.check_output(["kubectl", "-n", namespace, "get", "svc", service,
                                    "-o", "jsonpath={.spec.clusterIP}"], text=True)


def expect_trace(name, passed, skipped=(), failed=()):
    """登记一条要核对的 trace，返回它的 TraceID。passed 必须有，skipped 必须没有，failed 必须有而且标记为出错。"""
    traces.append((name, str(uuid.uuid4()), set(passed) | set(failed), set(skipped), set(failed)))
    return traces[-1][1]


def http(method, path="", body=None, trace=None):
    data = None if body is None else body if isinstance(body, bytes) else json.dumps(body).encode()
    headers = {"Content-Type": "application/json", **(APM.sw8(trace) if trace else {})}
    request = urllib.request.Request(BASE + path, data, headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=40) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}")


def request(side, qty, price=PRICE, **fields):
    return {"clientOrderId": f"test-{uuid.uuid4()}", "symbol": SYMBOL, "side": side, "price": price, "qty": qty,
            "source": "STRATEGY", **fields}


def place(side, qty, price=PRICE, trace=None, **fields):
    status, result = http("POST", body=request(side, qty, price, **fields), trace=trace)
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
        # 之前中断的运行可能留下不止一笔大单，一直吃到有剩余为止
        while not (left := place(side, 1_000_000, price)["remaining"]):
            pass
        # 吃剩的部分挂在最优价上，用同价同量的反向单正好抵消
        place(opposite, left, price)


def tick(trade_id, timeout=20):
    """策略服务收到成交后写进 MongoDB 的行情。"""
    deadline, found = time.time() + timeout, ""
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
        "clientOrderId 超过 64 个字符": {"clientOrderId": (uuid.uuid4().hex * 3)[:65]},
        "交易对不存在": {"symbol": "XXX-USDT"}, "没有交易对": {"symbol": None}, "side 不是 BUY/SELL": {"side": "HOLD"},
        "source 超过 64 个字符": {"source": "x" * 65},
    }.items():
        body = {**request("BUY", 1), **change}
        trace = expect_trace(name, [API], [INSERT, *MATCHING])
        status, _ = http("POST", body=body, trace=trace)
        check(f"{name}：返回 400，不落库", (status, rows(body["clientOrderId"])), (400, 0))
    check("请求不是 JSON：返回 400", http("POST", body=b"{oops")[0], 400)


def test_matching():
    print("撮合结果：")
    maker = place("SELL", 5, trace=expect_trace("没有对手盘", BOOKED, PUBLISHED))
    check("没有对手盘：全部挂单", (maker["status"], maker["remaining"], maker["trades"]), ("NEW", 5, []))
    check("  数据库一致", state(maker["orderId"]), ("NEW", 5))

    taker = place("BUY", 2, trace=expect_trace("成交", BOOKED + PUBLISHED))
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
    reading = ["GET:/api/orders/{id}", "OrderService.get", "OrderRepository.find"]
    status, found = http("GET", f"/{order['orderId']}", trace=expect_trace("查询订单", reading))
    check("查到刚下的单", (status, found.get("status"), found.get("price"), found.get("qty")), (200, "NEW", PRICE, 1))
    check("订单不存在：返回 404", http("GET", "/999999999", trace=expect_trace("查询不存在的订单", reading))[0], 404)
    place("BUY", 1)


def test_idempotency():
    print("查重和并发：")
    body = request("SELL", 1)
    first = http("POST", body=body)
    second = http("POST", body=body, trace=expect_trace("重复下单", [API, PLACE, "Lettuce/SET"], [INSERT, *MATCHING]))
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

    body = request("SELL", 1)
    http("POST", body=body)
    kubectl("exec", "deploy/redis", "--", "redis-cli", "DEL", f"order:client-id:{body['clientOrderId']}")
    check("Redis 的查重记录丢失后重复下单：仍返回 400，只有一笔订单",
          (http("POST", body=body, trace=expect_trace("查重记录丢失后重复下单", [API, PLACE],
                                                      [*MATCHING, "Lettuce/DEL"], ["OrderRepository.insert"]))[0],
           rows(body["clientOrderId"])), (400, 1))
    place("BUY", 1)


def test_insert_failure():
    print("写库失败（暂时把 orders 表改名）：")
    body = request("SELL", 1)
    with orders_table_missing():
        failed = http("POST", body=body, trace=expect_trace(
            "写库失败", [API, "Lettuce/DEL"], MATCHING, [PLACE, INSERT, "OrderRepository.insert"]))[0]
    check("写库失败返回 500", failed, 500)
    check("恢复后用同一个单号重试成功", (http("POST", body=body)[0], rows(body["clientOrderId"])), (200, 1))
    place("BUY", 1)


    print("写库失败，同时 Redis 也删不掉单号（暂时禁用 DEL）：")
    body = request("SELL", 1)
    with orders_table_missing(), redis_delete_denied():
        failed = http("POST", body=body, trace=expect_trace(
            "写库和释放单号都失败", [API], MATCHING, [PLACE, INSERT, "OrderRepository.insert", "Lettuce/DEL"]))[0]
    check("返回 500，不进入撮合", failed, 500)
    check("单号没能释放，重试被当作重复拒绝，不会多下单", (http("POST", body=body)[0], rows(body["clientOrderId"])), (400, 0))


@contextlib.contextmanager
def orders_table_missing():
    sql("RENAME TABLE orders TO orders_renamed_by_test")
    try:
        yield
    finally:
        sql("RENAME TABLE orders_renamed_by_test TO orders")


@contextlib.contextmanager
def redis_delete_denied():
    kubectl("exec", "deploy/redis", "--", "redis-cli", "ACL", "SETUSER", "default", "-del")
    try:
        yield
    finally:
        kubectl("exec", "deploy/redis", "--", "redis-cli", "ACL", "SETUSER", "default", "+@all")


def test_default_source():
    print("默认来源：")
    place("SELL", 1)
    taker = place("BUY", 1, source=None)
    check("没有 source：按 USER 处理", tick(taker["trades"][0]["tradeId"]), f"{PRICE} USER")
    check("  数据库也记为 USER", source_of(taker["orderId"]), "USER")
    check("source 原样存进数据库", source_of(place("BUY", 1, 1, source="x" * 64)["orderId"]), "x" * 64)
    # 价格偏离均价 1% 以上时，USER 的成交会触发策略下单。等它挂出来再清掉，否则会抢走后面用例的挂单
    follow_up = f"SELECT status FROM orders WHERE client_order_id = 'strategy-{taker['trades'][0]['tradeId']}'"
    wait_for(lambda: sql(follow_up), 30)
    time.sleep(1)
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
            with contextlib.suppress(ProcessLookupError):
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
        status, _ = http("POST", body=body, trace=expect_trace(
            "撮合超时", [API, "OrderRepository.insert", *MATCHING, "OrderRepository.markUnknown"],
            ["OrderRepository.applyExecution", *PUBLISHED], [PLACE]))
        elapsed = time.time() - started
    order_id = int(sql(f"SELECT id FROM orders WHERE client_order_id = '{body['clientOrderId']}'")[0][0])
    check("返回 504，在 5 秒左右放弃", (status, 4.5 < elapsed < 8), (504, True))
    check("订单标记为 UNKNOWN，等待对账", state(order_id), ("UNKNOWN", 3))
    check("同一个 clientOrderId 重试会被拒，不会重复下单", http("POST", body=body)[0], 400)
    check("引擎恢复后能继续下单", wait_until_matching(), True)
    # 只冻结 6 秒，不应该触发 Aeron 终止节点
    check("引擎没有重启", restarts(), before)
    # 挂单还在不在，只有引擎知道：再买一笔看能否成交
    probe = place("BUY", 3)
    if probe["status"] == "NEW":
        # 引擎里已经成交，数据库还不知道，要靠 reconciler 补上
        wait_for(lambda: state(order_id) == state(maker["orderId"]) == ("FILLED", 0), 40)
        check("订单其实在引擎里成交了，对账程序补上了成交，双方都改成 FILLED",
              (state(order_id), state(maker["orderId"]),
               sql(f"SELECT maker_order_id, qty FROM trades WHERE taker_order_id = {order_id}")),
              (("FILLED", 0), ("FILLED", 0), [[str(maker["orderId"]), "3"]]))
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


def restarts(app="matching"):
    pods = json.loads(kubectl("get", "pods", "-l", f"app={app}", "-o", "json"))["items"]
    return {p["metadata"]["name"]: p["status"]["containerStatuses"][0]["restartCount"] for p in pods}


def rule(name, location, action, condition="TRUE", bind=""):
    return f"RULE {name}\n{location}\n{bind}IF {condition}\nDO {action}\nENDRULE\n"


GATEWAY = "CLASS com.example.apm.common.ClusterGateway\n"


def exhausted():
    """Aeron 的发送位置用完：发送方法第一次返回 MAX_POSITION_EXCEEDED，消息没有发出。"""
    once = uuid.uuid4()
    return "".join(rule(f"exhausted {name}", f"CLASS io.aeron.{name}\nMETHOD offer(org.agrona.DirectBuffer, int, int, "
                        "org.agrona.DirectBuffer, int, int, io.aeron.ReservedValueSupplier)\nAT ENTRY",
                        "RETURN -5L", f'flag("{once}")') for name in ("ConcurrentPublication", "ExclusivePublication"))


def test_serialization_failure():
    print("成交消息转 JSON 失败：")
    maker, body = place("SELL", 1), request("BUY", 1)
    with coverage.injected("order-service", rule(
            "json", "CLASS com.fasterxml.jackson.databind.ObjectMapper\nMETHOD writeValueAsString\nAT ENTRY",
            'THROW new com.fasterxml.jackson.databind.JsonMappingException("injected")')):
        status, result = http("POST", body=body, trace=expect_trace(
            "转 JSON 失败", BOOKED, [n for n in PUBLISHED if n != "OrderService.publish"],
            [PLACE, "OrderService.publish"]))
    order_id = order_id_of(body)
    check("返回 504 和订单号：结果未确认，不能说失败", (status, result.get("orderId")), (504, order_id))
    check("数据库里的成交是完整的，状态没有被改成 UNKNOWN", (state(order_id), state(maker["orderId"]), trades_of(order_id)),
          (("FILLED", 0), ("FILLED", 0), 1))
    trade_id = sql(f"SELECT id FROM trades WHERE taker_order_id = {order_id}")[0][0]
    check("这时策略服务收不到这笔成交", tick(trade_id, 5), "")
    unpublished.append((trade_id, time.time()))


def check_republished():
    """没发到 Kafka 的成交要等 4 分钟才补发，所以放在最后核对。"""
    print("没发出去的成交消息，由对账程序补发：")
    for trade_id, since in unpublished:
        check(f"成交 {trade_id} 最后送到了策略服务", tick(trade_id, max(10, since + 300 - time.time())),
              f"{PRICE} STRATEGY")
        check("  有补发记录", sql(f"SELECT COUNT(*) FROM reconciler_repairs WHERE type = 'message' AND target_id = {trade_id}"),
              [["1"]])


@contextlib.contextmanager
def unknown_rejected():
    """让 MySQL 拒绝把订单改成 UNKNOWN。"""
    sql("ALTER TABLE orders ADD CONSTRAINT rejected_by_test CHECK (status <> 'UNKNOWN')")
    try:
        yield
    finally:
        sql("ALTER TABLE orders DROP CONSTRAINT rejected_by_test")


def test_call_failures():
    # 在请求发出之前就让它失败，否则引擎的回报可能先到
    fail = '$future.completeExceptionally(new RuntimeException("injected"))'
    for name, location, action, database, recorded in (
            ("等待撮合时线程被中断", "java.util.concurrent.CompletableFuture.get", "Thread.currentThread().interrupt()",
             contextlib.nullcontext, "UNKNOWN"),
            ("撮合调用异常结束", "java.util.Queue.add", fail, contextlib.nullcontext, "UNKNOWN"),
            ("撮合调用异常结束，状态也没能更新", "java.util.Queue.add", fail, unknown_rejected, "NEW")):
        print(f"{name}：")
        body = request("BUY", 1)
        with database(), coverage.injected("order-service", rule(
                "call", GATEWAY + f"METHOD call\nAT INVOKE {location}", action)):
            status, result = http("POST", body=body, trace=expect_trace(
                name, [API, "OrderRepository.insert"], ["OrderRepository.applyExecution", *PUBLISHED], [PLACE]))
            order_id = order_id_of(body)
            check(f"返回 504 和订单号，数据库里是 {recorded}", (status, result.get("orderId"), state(order_id)),
                  (504, order_id, (recorded, 1)))
        check("之后的请求不受影响", http("GET", f"/{order_id}")[0], 200)
        wait_for(lambda: state(order_id)[0] == "NEW", 40)
        check("对账程序查明它挂在引擎里，改成 NEW", state(order_id), ("NEW", 1))
        probe = place("SELL", 1)
        check("  确实还在，之后正常成交", ([x["makerOrderId"] for x in probe["trades"]], state(order_id)),
              ([order_id], ("FILLED", 0)))


def test_interrupted_while_connected():
    print("连接正常时，网关线程被中断：")
    before = connections()
    with coverage.injected("order-service", rule(
            "interrupt", GATEWAY + "METHOD sendNext\nAT EXIT", "Thread.currentThread().interrupt()",
            f'flag("{uuid.uuid4()}")')):
        wait_for(lambda: "gateway thread was interrupted, ignored" in service_log(), 20)
        check("中断被忽略", "gateway thread was interrupted, ignored" in service_log(), True)
    maker = place("SELL", 1)
    check("没有断开，订单正常成交", (connections() - before, [t["makerOrderId"] for t in place("BUY", 1)["trades"]]),
          (0, [maker["orderId"]]))


def test_publication_exhausted():
    print("Aeron 发送位置用完：")
    maker, before = place("SELL", 1), connections()
    with coverage.injected("order-service", exhausted()):
        taker = place("BUY", 1, trace=expect_trace("发送位置用完", BOOKED + PUBLISHED))
    check("连接断开并重连了一次", connections() - before, 1)
    check("重连后把同一个请求发出去，只成交一次",
          ([t["makerOrderId"] for t in taker["trades"]], trades_of(taker["orderId"])), ([maker["orderId"]], 1))


def test_session_closed():
    print("与引擎集群的会话被关闭：")
    maker, before = place("SELL", 1), connections()
    # run() 是一直在执行的循环，注入对它不起作用，要选循环里每轮调用的方法
    with coverage.injected("order-service", rule(
            "closed", GATEWAY + "METHOD sendNext\nAT EXIT", "$1.close()", f'$! == 0 AND flag("{uuid.uuid4()}")')):
        wait_for(lambda: connections() > before, 20)
        check("会话确实断开过，并自动重连了一次", connections() - before, 1)
        taker = place("BUY", 1)
    check("订单正常成交", [t["makerOrderId"] for t in taker["trades"]], [maker["orderId"]])


def connections():
    return service_log().count("connected to cluster")


def service_log():
    return kubectl("logs", "deploy/order-service", "-c", "order-service")


def stop_and_restart(extra_rules="", before_stop=lambda: None):
    """给 order-service 发停止信号，等它停机并重新启动。停机时 JaCoCo 的端口已经关闭，在 close() 结束时把数据写到文件。"""
    before, (pod,) = restarts("order-service"), coverage.running_pods("order-service")
    saved = f"{coverage.SAVED}/shutdown-{uuid.uuid4().hex}.exec"
    save = rule("save", GATEWAY + "METHOD close\nAT EXIT",
                "out.write(org.jacoco.agent.rt.RT.getAgent().getExecutionData(false))",
                bind=f'BIND out:java.io.FileOutputStream = new java.io.FileOutputStream("{saved}")\n')
    try:
        with coverage.injected("order-service", save + extra_rules):
            before_stop()
            kubectl("exec", pod, "-c", "order-service", "--", "sh", "-c", "kill -TERM 1")
            wait_for(lambda: restarts("order-service") != before, 60)
            wait_for(reachable, 120)
    except RuntimeError:
        # 进程已经重启，规则随之消失，卸载时会报没有这些规则
        if restarts("order-service") == before:
            raise
    check("收到停止信号后退出并重启", restarts("order-service"), {n: c + 1 for n, c in before.items()})
    check("停机时的覆盖率已保存", kubectl("exec", pod, "-c", "order-service", "--", "ls", saved).strip(), saved)


def test_shutdown():
    print("正常停机重启：")
    maker = place("SELL", 1)
    stop_and_restart()
    check("重启后能继续下单，之前的挂单还能成交", [t["makerOrderId"] for t in place("BUY", 1)["trades"]], [maker["orderId"]])


def test_interrupted_reconnect():
    print("重连等待时线程被中断，然后停机重启：")

    def probe():
        before = connections()
        status = http("POST", body=request("SELL", 1, PRICE * 50))[0]
        check("自动重连，同一笔订单在 5 秒内完成，不用重启", (status, connections() - before), (200, 1))
        check("中断确实发生过", "interrupted while waiting to reconnect" in service_log(), True)
    interrupt = rule("interrupt", GATEWAY + "METHOD sleep\nAT INVOKE java.lang.Thread.sleep",
                     "Thread.currentThread().interrupt()", f'flag("{uuid.uuid4()}")')
    stop_and_restart(interrupt + exhausted(), probe)
    check("重启后恢复正常", wait_until_matching(), True)


def wait_for(condition, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline and not condition():
        time.sleep(1)


def reachable():
    try:
        return http("GET", "/999999999")[0] == 404
    except OSError:
        return False


def order_id_of(body):
    return int(sql(f"SELECT id FROM orders WHERE client_order_id = '{body['clientOrderId']}'")[0][0])


def source_of(order_id):
    return sql(f"SELECT source FROM orders WHERE id = {order_id}")[0][0]


def trades_of(order_id):
    return int(sql(f"SELECT COUNT(*) FROM trades WHERE taker_order_id = {order_id}")[0][0])


def check_traces():
    print("调用链（SkyWalking）：")
    deadline = time.time() + 60
    for name, trace_id, passed, skipped, failed in traces:
        while True:
            spans = APM.query_spans(trace_id)
            names = {span["endpointName"] for span in spans}
            errors = {span["endpointName"] for span in spans if span["isError"]}
            if passed <= names and failed <= errors or time.time() > deadline:
                break
            time.sleep(1)
        check(f"{name}  {trace_id}",
              {"缺少": sorted(passed - names), "不该有": sorted(skipped & names), "没有标记出错": sorted(failed - errors)},
              {"缺少": [], "不该有": [], "没有标记出错": []})


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--inject", action="store_true")
    arguments = parser.parse_args()
    global BASE, APM
    BASE, APM = f"http://{cluster_ip(NAMESPACE, 'order-service')}:8081/api/orders", load_apm_verify()
    # 被终止时也要执行 finally，把 MySQL、Redis 和引擎恢复
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    drain()
    tests = [test_validation, test_matching, test_query, test_idempotency, test_default_source]
    if arguments.inject:
        tests += [test_serialization_failure, test_call_failures, test_publication_exhausted,
                  test_session_closed, test_interrupted_while_connected]
    if arguments.faults:
        tests += [test_insert_failure, test_timeout, test_leader_failover]
    if arguments.inject:
        tests += [test_shutdown, test_interrupted_reconnect]
    for test in tests:
        test()
    drain()
    check_traces()
    if unpublished:
        check_republished()
    print(f"\n失败 {len(failures)} 项，待确认 {len(questions)} 项")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
