#!/usr/bin/env python3
"""对账程序和持久卷的集群测试。只用于测试环境，在集群节点上用 root 运行，约 14 分钟，期间不能正常下单。
加参数 kafka 只跑 Kafka 补发的部分，约 6 分钟。

先关掉补写（REPAIR=false），制造真实的不一致，核对是否一项不多、一项不少地报告出来；再打开补写，核对修好的结果，
以及不该写的时候没有写。结束后恢复成 deploy/demo.yaml 里的设置。
需要环境变量 APM_DEMO。下单、冻结引擎等操作来自 test-order-service.py。
"""
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

spec = importlib.util.spec_from_file_location(
    "orders", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
PRICE, check = t.PRICE, t.check


def report():
    # 刚重启时端口还没有打开
    for remaining_tries in range(30, -1, -1):
        try:
            with urllib.request.urlopen(f"http://{t.cluster_ip(t.NAMESPACE, 'reconciler')}:8083/",
                                        timeout=10) as response:
                return json.load(response)
        except urllib.error.URLError:
            if not remaining_tries:
                raise
            time.sleep(1)


def differences(result=None):
    return {(d["type"], d["id"]): d for d in (result or report()).get("differences", [])}


def settle(seconds=14):
    """等订单稳定（10 秒）并被连续核对两次，再等到所有内容都核对过。"""
    time.sleep(seconds)
    t.wait_for(lambda: (r := report())["caughtUp"] and not r["error"], 60)
    return report()


def new_differences(baseline, timeout, expected):
    """新增的差异。等到数量够了，再多等几秒看有没有多报。"""
    t.wait_for(lambda: len(differences().keys() - baseline) >= expected, timeout)
    time.sleep(3)
    return {k: d for k, d in differences().items() if k not in baseline}


def remaining(order):
    return order and (order["status"], order["remaining"])


def test_clean(baseline):
    print("正常下单：")
    before = report()
    maker = t.place("SELL", 50)
    with ThreadPoolExecutor(10) as pool:
        takers = list(pool.map(lambda _: t.place("BUY", 2), range(30)))
    t.place("SELL", 10)
    after = settle()
    trades = sum(len(r["trades"]) for r in takers) + 5
    check("没有误报", differences(after).keys() - baseline, set())
    check("32 笔订单和全部成交都核对过", (after["tradesMatched"] - before["tradesMatched"], after["ordersPending"],
                                 after["tradesPending"]), (trades, before["ordersPending"], before["tradesPending"]))
    return maker


def test_timeout(baseline):
    print("撮合超时（冻结全部引擎约 6 秒）：")
    maker, filled, resting = t.place("SELL", 3), t.request("BUY", 3), t.request("SELL", 1, PRICE * 50)
    with t.frozen(t.engine_processes().values()), ThreadPoolExecutor(2) as pool:
        codes = list(pool.map(lambda body: t.http("POST", body=body)[0], (filled, resting)))
    check("两笔都返回 504", codes, [504, 504])
    taker_id, resting_id, maker_id = t.order_id_of(filled), t.order_id_of(resting), maker["orderId"]
    found = new_differences(baseline, 40, 4)
    trade = next((d for (kind, _), d in found.items() if kind == "trade"), None)
    check("查出 4 处差异，不多不少", {k for k in found if k[0] == "order"} | {k[0] for k in found if k[0] == "trade"},
          {("order", taker_id), ("order", maker_id), ("order", resting_id), "trade"})
    check("  缺的成交：双方、价格、数量正确", trade and trade["actual"] is None and
          [trade["expected"][k] for k in ("takerOrderId", "makerOrderId", "price", "qty")], [taker_id, maker_id, PRICE, 3])
    for name, order_id, expected, actual in (("主动方", taker_id, ("FILLED", 0), ("UNKNOWN", 3)),
                                             ("挂单方", maker_id, ("FILLED", 0), ("NEW", 3)),
                                             ("没成交的超时单", resting_id, ("NEW", 1), ("UNKNOWN", 1))):
        d = found.get(("order", order_id), {})
        check(f"  {name}：应该是 {expected}，数据库是 {actual}", (remaining(d.get("expected")), remaining(d.get("actual"))),
              (expected, actual))
    return trade, taker_id, maker_id, resting_id


def test_restart(baseline):
    print("引擎、MySQL 和对账程序全部重启：")
    maker, before = t.place("SELL", 2), settle()
    top_order, top_trade = (int(t.sql(f"SELECT MAX(id) FROM {table}")[0][0]) for table in ("orders", "trades"))
    # 核对过的内容不会再查，重启后才会从头核对一遍
    t.sql(f"UPDATE trades SET qty = qty + 1 WHERE id = {top_trade}")
    lost = [t.request("BUY", 1, 1)]
    # 先冻结再强制删除，冻结期间的订单一定不会进入日志
    with t.frozen(t.engine_processes().values()):
        check("引擎停机时下单：返回 504", t.http("POST", body=lost[0])[0], 504)
        t.kubectl("delete", "pod", "matching-0", "matching-1", "matching-2", "--force", "--grace-period=0")
        time.sleep(3)
    for app in ("mysql", "reconciler"):
        t.kubectl("delete", "pod", "-l", f"app={app}", "--force", "--grace-period=0")
    for app in ("matching", "mysql", "reconciler"):
        t.kubectl("wait", "--for=condition=Ready", "pod", "-l", f"app={app}", "--timeout=180s")

    def recovered():
        body = t.request("SELL", 1, PRICE * 50)
        status = t.http("POST", body=body)[0]
        if status == 504:
            lost.append(body)
        return status == 200
    t.wait_for(recovered, 90)
    taker = t.place("BUY", 2)
    check("订单簿还在：重启前的挂单能成交", [x["makerOrderId"] for x in taker["trades"]], [maker["orderId"]])
    check("订单号、成交号接着往后排", (taker["orderId"] > top_order, taker["trades"][0]["tradeId"]),
          (True, before["lastTradeId"] + 1))
    lost_ids = {t.order_id_of(body) for body in lost}
    found = new_differences(baseline, 90, 1 + len(lost))
    check("从头重放后，之前的差异都还在", baseline - differences().keys(), set())
    check("查出数量被改过的那笔成交", [d["actual"]["qty"] - d["expected"]["qty"] for k, d in found.items()
                             if k == ("trade", top_trade)], [1])
    check(f"查出引擎从没收到的 {len(lost)} 笔订单，没有别的差异", {k: d["expected"] for k, d in found.items() if k[0] == "order"},
          {("order", i): None for i in lost_ids})
    check("  总数一致", len(found), 1 + len(lost))
    return top_trade, lost_ids


def set_repair(enabled, replicas=1):
    t.kubectl("set", "env", "deployment/reconciler", f"REPAIR={str(enabled).lower()}")
    t.kubectl("scale", "deployment/reconciler", f"--replicas={replicas}")
    t.kubectl("rollout", "status", "deployment/reconciler", "--timeout=120s")
    t.wait_for(lambda: sum(line.count("Running") for line in t.kubectl(
        "get", "pods", "-l", "app=reconciler", "--no-headers").splitlines()) == replicas, 60)


def snapshot():
    """两张业务表的全部内容。"""
    return t.sql("SELECT * FROM orders ORDER BY id"), t.sql("SELECT * FROM trades ORDER BY id")


def repairs(after=0):
    return [tuple(row) for row in t.sql(f"SELECT type, target_id FROM reconciler_repairs "
                                     f"WHERE id > {after} AND type <> 'message' ORDER BY id")]


def last_repair():
    return int(t.sql("SELECT COALESCE(MAX(id), 0) FROM reconciler_repairs")[0][0])


def trade_of(taker_id):
    return t.sql(f"SELECT maker_order_id, price, qty FROM trades WHERE taker_order_id = {taker_id} ORDER BY id")


def balanced():
    """每笔订单：下单量 - 剩余量 = 成交量之和。返回不符合的订单。"""
    return t.sql("SELECT o.id FROM orders o LEFT JOIN (SELECT taker_order_id AS id, qty FROM trades UNION ALL "
                 "SELECT maker_order_id, qty FROM trades) x ON x.id = o.id GROUP BY o.id "
                 "HAVING MAX(o.qty) - MAX(o.remaining) <> COALESCE(SUM(x.qty), 0)")


def test_halt(changed_trade):
    print("打开补写，但有一笔成交的数量被人改过：")
    before = snapshot()
    set_repair(True)
    t.wait_for(lambda: report().get("repair") == "halted", 60)
    time.sleep(5)
    check("停止写入，并说明原因", (report()["repair"], f"id={changed_trade}," in (report()["haltedBecause"] or "")),
          ("halted", True))
    check("业务数据一个字都没有动", snapshot() == before, True)


def test_repair(timed_out, changed_trade, lost_ids):
    print("把那笔成交改回来，其余的由对账程序自动补：")
    trade, taker_id, maker_id, resting_id = timed_out
    t.sql(f"UPDATE trades SET qty = qty - 1 WHERE id = {changed_trade}")
    t.wait_for(lambda: report().get("repair") == "on" and not differences(), 90)
    check("差异全部消失", differences(), {})
    check("丢失的成交补上了，双方都是全部成交", (trade_of(taker_id), t.state(taker_id), t.state(maker_id)),
          ([[str(maker_id), str(PRICE), "3"]], ("FILLED", 0), ("FILLED", 0)))
    check("  记录的是真实的成交时间，不是补写的时间", t.sql(
        f"SELECT ABS(TIMESTAMPDIFF(SECOND, o.created_at, x.created_at)) <= 10 FROM trades x JOIN orders o "
        f"ON o.id = x.taker_order_id WHERE x.id = {trade['id']}")[0][0], "1")
    check("没成交的超时单改回 NEW", t.state(resting_id), ("NEW", 1))
    check("引擎没收到的改成 REJECTED", {t.state(i) for i in lost_ids}, {("REJECTED", 1)})
    check("每次修改都有记录", {("trade", str(trade["id"])), ("order", str(resting_id)),
                       *(("order", str(i)) for i in lost_ids)} <= set(repairs()), True)
    check("所有订单：成交量 + 剩余量 = 下单量", balanced(), [])


def test_wrong_status():
    print("订单被误标成 REJECTED，其实在引擎里：")
    order = t.place("SELL", 1, PRICE * 50)
    t.sql(f"UPDATE orders SET status = 'REJECTED' WHERE id = {order['orderId']}")
    t.wait_for(lambda: t.state(order["orderId"])[0] == "NEW", 40)
    check("自动改回 NEW", t.state(order["orderId"]), ("NEW", 1))


def test_crash():
    """trades 表改名，让引擎成交后的写库真的失败，造成一批丢失的成交；补写到一半时强制杀掉对账程序。"""
    print("20 笔成交没有写进数据库，两个对账程序一起补，中途被杀，MySQL 也重启：")
    mark, maker = last_repair(), t.place("SELL", 40)
    bodies = [t.request("BUY", 2) for _ in range(20)]
    t.sql("RENAME TABLE trades TO trades_renamed_by_test")
    try:
        codes = {t.http("POST", body=body)[0] for body in bodies}
        t.kubectl("delete", "pod", "-l", "app=mysql", "--force", "--grace-period=0")
        t.kubectl("wait", "--for=condition=Ready", "pod", "-l", "app=mysql", "--timeout=180s")
        t.kubectl("scale", "deployment/reconciler", "--replicas=2")
        t.kubectl("rollout", "status", "deployment/reconciler", "--timeout=120s")
        ids = [t.order_id_of(body) for body in bodies]
        # 锁住中间的一笔订单，让补写停在半路
        with ThreadPoolExecutor(1) as pool:
            lock = pool.submit(t.sql, f"START TRANSACTION; SELECT id FROM orders WHERE id = {ids[10]} FOR UPDATE; "
                                      "SELECT SLEEP(20); ROLLBACK")
            time.sleep(2)
            t.sql("RENAME TABLE trades_renamed_by_test TO trades")
            t.wait_for(lambda: len(repairs(mark)) >= 10, 15)
            half = len(repairs(mark))
            t.kubectl("delete", "pod", "-l", "app=reconciler", "--force", "--grace-period=0")
            lock.result()
    finally:
        if t.sql("SHOW TABLES LIKE 'trades_renamed_by_test'"):
            t.sql("RENAME TABLE trades_renamed_by_test TO trades")
    check("下单全部返回 504，其实都成交了", codes, {504})
    check("被杀时刚好补了一半", half, 10)
    t.kubectl("rollout", "status", "deployment/reconciler", "--timeout=120s")
    t.wait_for(lambda: len(repairs(mark)) >= 20 and not differences(), 90)
    time.sleep(5)
    check("20 笔都补上，每笔只补一次", sorted(n for n in repairs(mark) if n[0] == "trade"), sorted(set(repairs(mark))))
    check("  数量", len(repairs(mark)), 20)
    check("每笔订单恰好成交一次，挂单方全部成交", ([trade_of(i) for i in ids], t.state(maker["orderId"])),
          ([[[str(maker["orderId"]), str(PRICE), "2"]]] * 20, ("FILLED", 0)))
    check("所有订单：成交量 + 剩余量 = 下单量", balanced(), [])
    t.kubectl("scale", "deployment/reconciler", "--replicas=1")
    return [int(row[0]) for row in t.sql(f"SELECT id FROM trades WHERE maker_order_id = {maker['orderId']}")]


def test_replaced_log():
    print("引擎日志不是原来那份（改掉记录的日志标识来模拟）：")
    # 有一笔订单正等着被判为“引擎没收到”，这时绝不能改
    name = f"test-{uuid.uuid4()}"
    t.sql("INSERT INTO orders (client_order_id, symbol, side, price, qty, remaining, status, created_at) VALUES "
          f"('{name}', '{t.SYMBOL}', 'BUY', 1, 1, 1, 'NEW', NOW() - INTERVAL 1 DAY)")
    t.sql("UPDATE reconciler_progress SET log_id = log_id + 1")
    order_id = t.order_id_of({"clientOrderId": name})
    try:
        t.kubectl("rollout", "restart", "deployment/reconciler")
        t.kubectl("rollout", "status", "deployment/reconciler", "--timeout=120s")
        t.wait_for(lambda: ("order", order_id) in differences(), 60)
        time.sleep(5)
        check("停止写入，订单没有被改", (report()["repair"], t.state(order_id)), ("halted", ("NEW", 1)))
    finally:
        t.sql("UPDATE reconciler_progress SET log_id = log_id - 1")
    t.wait_for(lambda: t.state(order_id)[0] == "REJECTED", 20)
    check("恢复后继续处理", t.state(order_id), ("REJECTED", 1))


def messages():
    """Kafka 里现有的全部成交消息，按成交号分组。"""
    def tool(name, *arguments):
        return t.kubectl("exec", "deploy/kafka", "--", f"/opt/kafka/bin/{name}.sh", "--bootstrap-server",
                         "localhost:9092", "--topic", "trades", *arguments).splitlines()

    found = {}
    for partition, end in (line.split(":")[1:] for line in tool("kafka-get-offsets")):
        lines = tool("kafka-console-consumer", "--partition", partition, "--offset", "earliest",
                     "--max-messages", end, "--timeout-ms", "30000") if int(end) else []
        # 没读全就不能说“没有”
        if len(lines) != int(end):
            raise AssertionError(f"Kafka 分区 {partition} 有 {end} 条，只读到 {len(lines)} 条")
        for message in map(json.loads, lines):
            found.setdefault(message["tradeId"], []).append(message)
    return found


def stored(trade_ids):
    """策略服务存下来的行情里，标记为补发的成交号。"""
    output = t.kubectl("exec", "deploy/mongo", "--", "mongosh", "--quiet", "strategy", "--eval",
                       f"db.trade_ticks.find({{_id: {{$in: {list(trade_ids)}}}, replayed: true}}).forEach(d => print(Number(d._id)))")
    return {int(line) for line in output.split()}


def signals(trade_ids):
    """策略服务根据这些成交下的单。"""
    names = ", ".join(f"'strategy-{i}'" for i in trade_ids)
    return t.sql(f"SELECT client_order_id FROM orders WHERE client_order_id IN ({names})")


def unconfirmed(latest):
    """到 latest 为止，对账程序还没有在 Kafka 里确认的成交。"""
    up_to = int(t.sql("SELECT up_to_trade_id FROM reconciler_published")[0][0])
    return {int(row[0]) for row in t.sql("SELECT trade_id FROM reconciler_unpublished")} | set(range(up_to + 1, latest + 1))


def test_kafka(crashed):
    """crashed 是之前的用例里没有写进数据库的成交，它们也没有发到 Kafka。"""
    print("Kafka 停机 2 分多钟，数据也被清空：")
    t.drain()
    early = None
    if not crashed:
        # 先有一笔没发出去的，再正常成交几笔：后面这些虽然发过了，也不能因为前面缺一笔而重发
        t.place("SELL", 1)
        body = t.request("BUY", 1)
        with t.frozen(t.engine_processes().values()):
            t.http("POST", body=body)
        t.wait_for(lambda: t.state(t.order_id_of(body)) == ("FILLED", 0), 40)
        early = int(t.sql(f"SELECT id FROM trades WHERE taker_order_id = {t.order_id_of(body)}")[0][0])
    t.place("SELL", 1)
    control = t.place("BUY", 1, source=None)["trades"][0]["tradeId"]
    t.wait_for(lambda: signals([control]), 30)
    check("对照：正常送到的成交会触发策略下单", len(signals([control])), 1)
    time.sleep(1)
    t.drain()
    # 对账程序没来得及看到的消息，清空后无法知道发没发过，会补发。所以要先等它确认
    latest = int(t.sql("SELECT MAX(id) FROM trades")[0][0])
    unsent = {early} if early else set(crashed)
    t.wait_for(lambda: unconfirmed(latest) <= unsent, 60)
    check("Kafka 停机前，已发出的都确认过，只差没发出去的", unconfirmed(latest) - unsent, set())
    t.place("SELL", 22)
    t.kubectl("scale", "deployment/kafka", "--replicas=0")
    try:
        t.kubectl("wait", "--for=delete", "pod", "-l", "app=kafka", "--timeout=60s")
        # 停机后才取：停机前的最后几秒里还可能补发
        waiting = unconfirmed(latest)
        with ThreadPoolExecutor(10) as pool:
            takers = list(pool.map(lambda i: t.place("BUY", 1, source=None if i % 2 else "STRATEGY"), range(20)))
        started = time.time()
        lost = {r["trades"][0]["tradeId"]: "USER" if i % 2 else "STRATEGY" for i, r in enumerate(takers)}
        check("20 笔订单都正常返回：用户不知道消息没发出去", len(lost), 20)
        # 这一笔同时丢了数据库和 Kafka
        body = t.request("BUY", 1, source=None)
        with t.frozen(t.engine_processes().values()):
            check("再加一笔撮合超时的：返回 504", t.http("POST", body=body)[0], 504)
        timed_out = t.order_id_of(body)
        t.wait_for(lambda: t.state(timed_out) == ("FILLED", 0), 40)
        check("Kafka 停机不影响补写 MySQL", (t.state(timed_out), bool(report()["kafka"]["error"])),
              (("FILLED", 0), True))
        lost[int(t.sql(f"SELECT id FROM trades WHERE taker_order_id = {timed_out}")[0][0])] = "USER"
        if early:
            lost[early] = "STRATEGY"
        # order-service 重试 120 秒后放弃，这时消息才真的丢了
        time.sleep(max(0, started + 130 - time.time()))
    finally:
        t.kubectl("scale", "deployment/kafka", "--replicas=1")
        t.kubectl("rollout", "status", "deployment/kafka", "--timeout=120s")
    normal = t.place("BUY", 1)["trades"][0]["tradeId"]
    if crashed:
        def audited():
            return {int(r[0]) for r in t.sql("SELECT target_id FROM reconciler_repairs WHERE type = 'message'")}
        t.wait_for(lambda: set(crashed) <= audited(), 60)
        # 停机前就补发了的，消息已经跟着清空，只有当时还没发的才会在新的主题里
        check(f"之前没写进数据库的 {len(crashed)} 笔也补发了，每笔都有记录",
              (set(crashed) - audited(), waiting - messages().keys()), (set(), set()))
    set_repair(False)
    t.wait_for(lambda: len(report().get("kafka", {}).get("missing", [])) == len(lost), 200)
    time.sleep(3)
    check(f"只报告时：查出全部 {len(lost)} 笔，不多不少", {m["id"] for m in report()["kafka"]["missing"]}, lost.keys())
    found = messages()
    check("  没有发送", found.keys() & lost.keys(), set())
    before = len(found)

    print("两个对账程序一起补发，刚发出、还没记录就被杀：")
    lock = subprocess.Popen(["kubectl", "-n", t.NAMESPACE, "exec", "deploy/mysql", "--", "mysql", "-uexchange",
                             "-pexchange", "exchange", "-e", "LOCK TABLES reconciler_repairs READ; SELECT SLEEP(120)"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)
    # 记录表锁住了，对账程序发完消息会停在写记录这一步
    set_repair(True, 2)
    t.wait_for(lambda: len(messages()) >= before + len(lost), 80)
    recorded = t.sql(f"SELECT COUNT(*) FROM reconciler_repairs WHERE type = 'message' AND target_id IN ({', '.join(map(str, lost))})")
    check("消息已经发出，记录还没写", (recorded, lock.poll()), ([["0"]], None))
    t.kubectl("delete", "pod", "-l", "app=reconciler", "--force", "--grace-period=0")
    lock.wait()
    t.kubectl("rollout", "status", "deployment/reconciler", "--timeout=120s")
    t.wait_for(lambda: report().get("caughtUp") and not report()["kafka"]["missing"], 60)
    time.sleep(10)
    found = messages()
    check(f"{len(lost)} 笔都补上，每笔只发一次", {i: len(found.get(i, [])) for i in lost}, dict.fromkeys(lost, 1))
    check("  带补发标记，来源正确", {i: (found[i][0].get("replayed"), found[i][0]["source"]) for i in lost if i in found},
          {i: (True, source) for i, source in lost.items()})
    check("正常送到的没有重复发送", (len(found[normal]), "replayed" in found[normal][0]), (1, False))
    check("Kafka 数据被清空后，以前发过的没有再发", control in found, False)
    t.wait_for(lambda: stored(lost) == lost.keys(), 30)
    check("策略服务存下了补发的行情", stored(lost), lost.keys())
    check("  没有据此下单", signals(lost), [])
    t.kubectl("scale", "deployment/reconciler", "--replicas=1")


def main():
    t.BASE = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders"
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    print("清理之前留下的差异：")
    set_repair(True)
    t.drain()
    t.wait_for(lambda: report().get("caughtUp") and not differences(), 100)
    check("开始前没有差异", differences(settle()), {})
    try:
        if sys.argv[1:] == ["kafka"]:
            test_kafka([])
        else:
            set_repair(False)
            t.wait_for(lambda: report().get("caughtUp"), 60)
            test_clean(set())
            timed_out = test_timeout(set())
            changed_trade, lost_ids = test_restart(differences().keys())
            test_halt(changed_trade)
            test_repair(timed_out, changed_trade, lost_ids)
            test_wrong_status()
            crashed = test_crash()
            test_replaced_log()
            test_kafka([timed_out[0]["id"], *crashed])
    finally:
        set_repair(True)
    t.drain()
    check("最后再核对一遍", differences(settle()), {})
    print(f"\n失败 {len(t.failures)} 项")
    sys.exit(bool(t.failures))


if __name__ == "__main__":
    main()
