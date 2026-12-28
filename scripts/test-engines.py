#!/usr/bin/env python3
"""strategy-gateway、strategy-engine、matching-engine 的业务测试，用例按 coverage.py 报告里没走到的代码补齐。
只用于测试环境，在集群节点上用 root 运行，期间不能正常下单。需要先执行 coverage.py on --inject。

  test-engines.py              全部用例
  test-engines.py 名字 ...      只跑这些用例，名字见 TESTS

全部从真实下单开始，走集群里的完整调用链，不用模拟对象。难以出现的故障用 Byteman 在运行中的服务里注入，不改业务代码。
需要 deploy/demo.yaml 里的存活检查。引擎的快照和停机用 Aeron 自带的 ClusterTool 触发，与生产上的运维操作相同。
会让两个引擎和 strategy-gateway 重启。用 ETH-USDT 测试。
"""
import contextlib
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import coverage

spec = importlib.util.spec_from_file_location(
    "orders", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
PRICE, SYMBOL, check = t.PRICE, t.SYMBOL, t.check

ON_TRADE, PLACE_ORDER, TICK = "TradeListener.onTrade", "TradeListener.placeOrder", "Aeron/strategy/TradeTick"
ENGINE = "CLASS com.example.apm.common.AbstractEngine\n"


# ---------- 操作 ----------

def trade(price, qty=1, source=None, trace=None):
    """以 price 成交一笔，返回成交号。source 为空就是普通用户的订单，会触发策略。"""
    t.place("SELL", qty, price)
    result = t.place("BUY", qty, price, source=source, trace=trace)
    if [x["price"] for x in result["trades"]] != [price]:
        raise AssertionError(f"没有按预期成交：{result}")
    return result["trades"][0]["tradeId"]


def settle(timeout=60):
    """策略服务按顺序逐条消费：后面这一笔到了，说明之前的都处理完了。"""
    marker = trade(PRICE, source="STRATEGY")
    if not t.tick(marker, timeout):
        raise AssertionError(f"策略服务 {timeout} 秒没有处理到成交 {marker}")


def strategy_order(trade_id, timeout=0):
    """策略因为这笔成交下的订单：(方向, 价格, 数量, 来源)。"""
    query = f"SELECT side, price, qty, source FROM orders WHERE client_order_id = 'strategy-{trade_id}'"
    if timeout:
        t.wait_for(lambda: t.sql(query), timeout)
    return [tuple(row) for row in t.sql(query)]


def cancel_out(trade_id):
    """策略的订单会挂在簿上，用反向单抵消，以免影响后面的用例。"""
    for side, price, qty, _ in strategy_order(trade_id):
        t.place("BUY" if side == "SELL" else "SELL", int(qty), int(price))


def signals():
    return int(t.kubectl("exec", "deploy/redis", "--", "redis-cli", "GET", f"strategy:signals:{SYMBOL}").strip().strip('"') or 0)


def mongo(expression):
    return t.kubectl("exec", "deploy/mongo", "--", "mongosh", "--quiet", "strategy", "--eval",
                     f"print(JSON.stringify({expression}))").strip()


def gateway_log():
    return t.kubectl("logs", "deploy/strategy-gateway", "-c", "strategy-gateway")


def send_to_kafka(message):
    subprocess.run(["kubectl", "-n", t.NAMESPACE, "exec", "-i", "deploy/kafka", "--",
                    "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic", "trades"],
                   input=message + "\n", text=True, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def dead_letters():
    """处理不了的消息。主题是第一次用到时才创建的。"""
    output = subprocess.run(["kubectl", "-n", t.NAMESPACE, "exec", "deploy/kafka", "--",
                             "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
                             "--topic", "trades-dlt", "--from-beginning", "--timeout-ms", "8000"],
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout
    return output.splitlines()


def tick_message(trade_id, **extra):
    """这笔成交当时的 Kafka 消息。"""
    document = json.loads(mongo(f"(d => {{ delete d._id; for (const k in d) if (typeof d[k] === 'object' && d[k] !== null) "
                                f"d[k] = Number(d[k]); return d; }})(db.trade_ticks.findOne({{_id: {trade_id}}}))"))
    return json.dumps({**document, **extra})


# ---------- 均线 ----------

def truncated(value, divisor):
    return abs(value) // divisor * (1 if value >= 0 else -1)


class Average:
    """按成交记录推算引擎里的均线。引擎不对外提供这个值，只能通过是否触发来验证。"""

    def __init__(self):
        """先抬到很高，再用足够多的 PRICE 拉回来。整数运算下一定停在 PRICE + 7。"""
        trade(1_000_000, source="STRATEGY")
        with ThreadPoolExecutor(10) as pool:
            list(pool.map(lambda _: t.place("SELL", 1), range(100)))
        trades = t.place("BUY", 100)["trades"]
        check("一笔订单吃掉 100 笔挂单，100 笔成交都返回", len(trades), 100)
        self.last, self.value = trades[-1]["tradeId"], PRICE + 7
        settle()

    def now(self):
        for trade_id, price in t.sql("SELECT t.id, t.price FROM trades t JOIN orders o ON o.id = t.taker_order_id "
                                     f"WHERE t.id > {self.last} AND o.symbol = '{SYMBOL}' ORDER BY t.id"):
            self.value += truncated(int(price) - self.value, 8)
            self.last = int(trade_id)
        return self.value

    def threshold(self):
        """刚好触发的最小偏离。"""
        return -(-self.now() // 100)


def check_threshold(name, average):
    """偏离差 1 就不触发，刚好 1% 就触发：均线错一点都会不符合。"""
    offset = average.threshold()
    quiet = trade(average.now() + offset - 1)
    settle()
    offset, price = average.threshold(), average.now()
    loud = trade(price + offset, 2)
    check(name, (strategy_order(quiet), strategy_order(loud, 30)),
          ([], [("SELL", str(price + offset), "2", "STRATEGY")]))
    cancel_out(loud)


# ---------- strategy-gateway 和 strategy-engine ----------

def test_signals():
    print("策略信号：")
    average = Average()
    check_threshold("比均线高 1% 才触发，下的是卖单，差一点就不触发", average)

    settle()
    before, offset, price = signals(), average.threshold(), average.now()
    trace = t.expect_trace("触发策略下单", t.PUBLISHED + [PLACE_ORDER, "MongoDB/MixedBulkWriteOperation"])
    down = trade(price - offset, 3, trace=trace)
    check("比均线低 1%：下买单，价格和数量与成交相同", strategy_order(down, 30),
          [("BUY", str(price - offset), "3", "STRATEGY")])
    settle()
    check("  MongoDB 记下信号，Redis 计数加 1", (json.loads(mongo(f"db.signals.countDocuments({{_id: {down}}})")), signals() - before),
          (1, 1))
    cancel_out(down)
    settle()

    own = trade(average.now() * 2, source="STRATEGY", trace=t.expect_trace("策略自己的成交", t.PUBLISHED, [PLACE_ORDER]))
    settle()
    check("策略自己的成交，价格偏离再大也不触发，不会自激", strategy_order(own), [])


def test_kafka_messages():
    print("Kafka 消息异常（向真实的 topic 发消息）：")
    average = Average()
    first = trade(average.now() + 2 * average.threshold())
    check("对照：这笔成交触发了策略", len(strategy_order(first, 30)), 1)
    settle()

    before = signals()
    send_to_kafka(tick_message(first, replayed=True))
    settle()
    check("补发的消息：只存行情，不下单", (len(strategy_order(first)), signals() - before,
                                "replayed\":true" in mongo(f"db.trade_ticks.findOne({{_id: {first}}})")), (1, 0, True))

    message = json.loads(tick_message(first))
    message.pop("replayed")
    before = signals()
    send_to_kafka(json.dumps(message))
    settle()
    check("同一笔成交重复送到：不会重复下单，也不重复计数", (len(strategy_order(first)), signals() - before), (1, 0))
    check_threshold("  也不会重复计入均线", average)

    dead = dead_letters()
    broken = json.dumps({**message, "tradeId": message["tradeId"] + 10_000_000, "symbol": "XXX-USDT"})
    send_to_kafka("{oops")
    send_to_kafka(broken)
    settle()
    check("不是 JSON、交易对不存在的消息：马上转到 trades-dlt，不影响后面的", dead_letters()[len(dead):], ["{oops", broken])

    dead = dead_letters()
    # 引擎会发出价格为 0 的信号，订单服务按参数不对拒绝
    refused = json.dumps({**message, "tradeId": message["tradeId"] + 20_000_000, "price": 0})
    send_to_kafka(refused)
    settle()
    check("订单服务认为参数不对：重试没有用，马上转到 trades-dlt，不堵住后面的", dead_letters()[len(dead):], [refused])
    cancel_out(first)
    settle()


def signal_while(average, fault, seconds):
    """触发一个信号，在策略服务要下单的那一刻才制造故障：成交本身要先正常写进数据库。返回 (成交号, 期间计数增加)。"""
    before, price = signals(), average.now() + 2 * average.threshold()
    t.place("SELL", 1, price)
    with coverage.injected("strategy-gateway", t.rule(
            "wait", "CLASS com.example.apm.common.ClusterGateway\nMETHOD call\nAT EXIT", "Thread.sleep(2000L)",
            f'flag("{uuid.uuid4()}")')):
        source = t.place("BUY", 1, price, source=None)["trades"][0]["tradeId"]
        with fault():
            time.sleep(seconds)
    strategy_order(source, 60)
    settle()
    return source, signals() - before


def test_order_rejected():
    average = Average()
    print("策略下单时，订单服务写库失败约 10 秒（暂时把 orders 表改名）：")
    source, counted = signal_while(average, t.orders_table_missing, 15)
    check("隔一会儿重试，恢复后补下，只有一笔订单，只计数一次", (len(strategy_order(source)), counted), (1, 1))
    cancel_out(source)
    settle()
    check_threshold("  重试没有让均线算错", average)
    settle()

    print("策略下单时，订单已落库，但撮合超时（冻结全部撮合引擎）：")
    before = gateway_log().count("was already accepted")
    engines = t.engine_processes().values()
    # 2 秒后下单，再等 5 秒超时。冻结满 10 秒引擎就会被 Aeron 终止
    source, counted = signal_while(average, lambda: t.frozen(engines), 8)
    check("返回 504 和订单号：当作已下单，不再重试", (gateway_log().count("was already accepted") - before,
                                      len(strategy_order(source)), counted), (1, 1, 1))
    t.wait_for(lambda: t.sql(f"SELECT status FROM orders WHERE client_order_id = 'strategy-{source}'") == [["NEW"]], 40)
    check("  对账程序随后更正了状态", t.sql(f"SELECT status FROM orders WHERE client_order_id = 'strategy-{source}'"), [["NEW"]])
    cancel_out(source)
    settle()

    print("同上，但返回的 504 里没有订单号（例如来自中间的代理）：")
    before = gateway_log().count("duplicate clientOrderId")
    with coverage.injected("order-service", t.rule(
            "no order id", "CLASS org.springframework.http.ProblemDetail\nMETHOD setProperty\nAT ENTRY", "RETURN")):
        source, counted = signal_while(average, lambda: t.frozen(engines), 8)
    check("不能确定有没有下单，所以重试，被当作重复拒绝后结束，只有一笔订单",
          (gateway_log().count("duplicate clientOrderId") - before, len(strategy_order(source)), counted), (1, 1, 1))
    cancel_out(source)


def test_strategy_timeout():
    print("策略引擎超时（冻结约 6 秒）：")
    average, before = Average(), t.restarts("strategy")
    pid = strategy_process()
    with t.frozen([pid]):
        loud = trade(average.now() + 2 * average.threshold())
        time.sleep(6)
    check("超时后重试成功，只下了一笔订单", len(strategy_order(loud, 40)), 1)
    check("引擎没有重启", t.restarts("strategy"), before)
    cancel_out(loud)
    settle()
    # 超时的那次请求已经发出，引擎恢复后照样处理，加上重试共两次
    check_threshold("同一笔成交只算一次均线", average)


def strategy_process():
    for pid in filter(str.isdigit, os.listdir("/proc")):
        with contextlib.suppress(OSError):
            with open(f"/proc/{pid}/root/etc/hostname") as host, open(f"/proc/{pid}/cmdline") as command:
                if host.read().strip() == "strategy-0" and "/app/app.jar" in command.read():
                    return int(pid)
    sys.exit("没有找到 strategy-0 的进程，要在集群节点上用 root 运行")


def test_egress():
    print("策略引擎的回报发不出去：")
    offer = "CLASS io.aeron.cluster.service.ContainerClientSession\nMETHOD offer(org.agrona.DirectBuffer, int, int)\nAT ENTRY"
    average = Average()
    for name, limit, log in (("第一次背压，重试后送到", 1, 0), ("连续失败 100 次：放弃这条回报，不拖住引擎", 100, 1)):
        before, key = strategy_log().count("dropped"), uuid.uuid4()
        with coverage.injected("strategy-engine", t.rule("egress", offer, "RETURN -2L",
                                                         f'incrementCounter("{key}") <= {limit}')):
            loud = trade(average.now() + 2 * average.threshold())
            orders = strategy_order(loud, 40)
        check(name, (strategy_log().count("dropped") - before, len(orders)), (log, 1))
        settle()
        cancel_out(loud)
        settle()
        average = Average() if limit == 1 else average


def test_unknown_type():
    print("引擎收到不认识的消息类型：")
    average = Average()
    with coverage.injected("strategy-gateway", t.rule(
            "type", "CLASS com.example.apm.common.Protocol\nMETHOD putHeader\nAT ENTRY", "$2 = 99", f'flag("{uuid.uuid4()}")')):
        loud = trade(average.now() + 2 * average.threshold())
        orders = strategy_order(loud, 40)
    check("被忽略，网关超时后重试成功", len(orders), 1)
    settle()
    cancel_out(loud)
    settle()
    # 只有重试的那一次改变了均线
    check_threshold("忽略的消息没有影响均线", average)


def test_timer():
    print("引擎的定时器（业务没有使用）：")
    average, key = Average(), uuid.uuid4()
    with coverage.injected("strategy-engine",
                           t.rule("schedule", ENGINE + "METHOD send\nAT ENTRY", "$0.cluster.scheduleTimer(1L, $0.cluster.time())",
                                  f'flag("{key}")') +
                           t.rule("timer", ENGINE + "METHOD onTimerEvent\nAT ENTRY", 'traceln("timer fired")')):
        before = strategy_log().count("timer fired")
        trade(PRICE, source="STRATEGY")
        t.wait_for(lambda: strategy_log().count("timer fired") > before, 15)
        check("定时器触发", strategy_log().count("timer fired") - before, 1)
    settle()
    check_threshold("状态不受影响", average)


def strategy_log():
    return t.kubectl("logs", "strategy-0")


# ---------- 快照与恢复 ----------

def cluster_tool(pod, action):
    result = subprocess.run(
        ["kubectl", "-n", t.NAMESPACE, "exec", pod, "--", "env", "-u", "JAVA_TOOL_OPTIONS", "java",
         "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
         "-Dloader.main=io.aeron.cluster.ClusterTool", "-cp", "/app/app.jar",
         "org.springframework.boot.loader.launch.PropertiesLauncher", "/app/cluster-data/cluster", action],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return result.stdout


def snapshots(pod):
    return cluster_tool(pod, "recording-log").count("SNAPSHOT")


def wait_restarted(app, before):
    t.wait_for(lambda: all(count > before[name] for name, count in t.restarts(app).items()), 60)
    t.kubectl("wait", "--for=condition=Ready", "pod", "-l", f"app={app}", "--timeout=120s")
    return {name: count - before[name] for name, count in t.restarts(app).items()}


def fault_on_next_snapshot(result):
    """快照写到 Archive 时，第一次返回 result。只影响状态机线程，不影响共识模块写日志。"""
    armed, once = uuid.uuid4(), uuid.uuid4()
    return (t.rule("arm", ENGINE + "METHOD onTakeSnapshot\nAT ENTRY", f'flag("{armed}")') +
            t.rule("fail", "CLASS io.aeron.ExclusivePublication\nMETHOD offer(org.agrona.DirectBuffer, int, int, "
                   "io.aeron.ReservedValueSupplier)\nAT ENTRY", f"RETURN {result}L",
                   f'flagged("{armed}") AND Thread.currentThread().getName().startsWith("clustered-service") AND flag("{once}")'))


def test_strategy_snapshot():
    print("策略引擎：快照、停机、恢复：")
    average, count, before = Average(), snapshots("strategy-0"), t.restarts("strategy")
    with coverage.injected("strategy-engine", fault_on_next_snapshot(-2)):
        output = cluster_tool("strategy-0", "snapshot")
        t.wait_for(lambda: snapshots("strategy-0") > count, 20)
    check("写快照时遇到背压，重试后完成", snapshots("strategy-0") > count, True)
    check_threshold("打快照不影响均线", average)
    settle()
    average.now()
    print("  " + cluster_tool("strategy-0", "shutdown").strip().splitlines()[-1])
    check("按运维命令停机，自动重启一次", wait_restarted("strategy", before), {"strategy-0": 1})
    settle(120)
    check_threshold("从快照恢复后，均线与停机前完全一致", average)


def test_snapshot_failures():
    average, before, count = Average(), t.restarts("strategy"), snapshots("strategy-0")
    for reason, result in (("Archive 关闭", -4), ("写到了上限", -5)):
        print(f"写快照失败（{reason}）：")
        error = f"snapshot publication failed: {result}"
        logged = strategy_log().count(error)
        with coverage.injected("strategy-engine", fault_on_next_snapshot(result)):
            cluster_tool("strategy-0", "snapshot")
            t.wait_for(lambda: strategy_log().count(error) > logged, 30)
        settle()
        check("记录了错误，没有留下写了一半的快照，引擎没有重启",
              (strategy_log().count(error) - logged, snapshots("strategy-0") - count, t.restarts("strategy")), (1, 0, before))
        check_threshold("继续服务，均线正确", average)
    cluster_tool("strategy-0", "snapshot")
    t.wait_for(lambda: snapshots("strategy-0") > count, 30)
    check("之后再打快照能成功", snapshots("strategy-0") > count, True)


def test_load_failure():
    print("启动时快照没读完，连接就断了：")
    average, before = Average(), t.restarts("strategy")
    settle()
    average.now()
    t.kubectl("exec", "strategy-0", "--", "touch", coverage.FAIL_LOAD)
    cluster_tool("strategy-0", "shutdown")
    check("停机后重启", wait_restarted("strategy", before), {"strategy-0": 1})
    t.wait_for(lambda: "snapshot image closed before end of stream" in strategy_log(), 60)
    check("发现快照不完整，报错，没有带着读了一半的状态运行", "failed to start service=0" in strategy_log() and
          "role changed" not in strategy_log(), True)
    t.wait_for(lambda: t.restarts("strategy")["strategy-0"] >= before["strategy-0"] + 2, 150)
    check("工作线程退出后进程还在，存活检查发现没有心跳，自动重启", t.restarts("strategy"),
          {"strategy-0": before["strategy-0"] + 2})
    t.kubectl("wait", "--for=condition=Ready", "pod/strategy-0", "--timeout=120s")
    settle(180)
    check_threshold("再次重启后读到完整的快照，均线正确", average)


def test_matching_snapshot():
    print("撮合引擎：快照、停机、恢复：")
    # 两边都有挂单，同价有先后，还有一笔吃了一部分
    asks = [t.place("SELL", 5, PRICE + 10), t.place("SELL", 2, PRICE + 10), t.place("SELL", 1, PRICE + 11)]
    bids = [t.place("BUY", 4, PRICE - 10), t.place("BUY", 2, PRICE - 11)]
    last = t.place("BUY", 3, PRICE + 10)["trades"][0]["tradeId"]
    leader, before = t.leader(), t.restarts()
    count = {pod: snapshots(pod) for pod in before}
    print("  " + cluster_tool(leader, "shutdown").strip().splitlines()[-1])
    check("三个节点都停机并自动重启一次", wait_restarted("matching", before), {pod: 1 for pod in before})
    check("恢复后能继续下单", t.wait_until_matching(), True)
    check("三个节点都写了快照", {pod: snapshots(pod) > count[pod] for pod in before}, {pod: True for pod in before})
    sold = t.place("BUY", 5, PRICE + 11)
    check("卖单还在：先后顺序、部分成交后的剩余数量都没变",
          [(x["makerOrderId"], x["price"], x["qty"]) for x in sold["trades"]],
          [(asks[0]["orderId"], PRICE + 10, 2), (asks[1]["orderId"], PRICE + 10, 2), (asks[2]["orderId"], PRICE + 11, 1)])
    bought = t.place("SELL", 6, PRICE - 11)
    check("买单还在", [(x["makerOrderId"], x["price"], x["qty"]) for x in bought["trades"]],
          [(bids[0]["orderId"], PRICE - 10, 4), (bids[1]["orderId"], PRICE - 11, 2)])
    check("成交号接着停机前的往下编", [x["tradeId"] for x in sold["trades"] + bought["trades"]], list(range(last + 1, last + 6)))


TESTS = {name[5:]: function for name, function in list(globals().items()) if name.startswith("test_")}


def main():
    names = sys.argv[1:] or list(TESTS)
    unknown = [n for n in names if n not in TESTS]
    if unknown:
        sys.exit(f"没有这些用例：{unknown}，可选：{list(TESTS)}")
    t.BASE, t.APM = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders", t.load_apm_verify()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    # 引擎刚重启时，选主和重连要二十秒左右
    if not t.wait_until_matching():
        sys.exit("撮合引擎没有恢复，不能下单")
    t.drain()
    for name in names:
        started = time.time()
        TESTS[name]()
        print(f"        用时 {time.time() - started:.0f} 秒")
    t.drain()
    t.check_traces()
    print(f"\n失败 {len(t.failures)} 项，待确认 {len(t.questions)} 项")
    sys.exit(bool(t.failures))


if __name__ == "__main__":
    main()
