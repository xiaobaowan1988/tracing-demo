#!/usr/bin/env python3
"""对账程序和持久卷的集群测试。只用于测试环境，在集群节点上用 root 运行，约 4 分钟，期间不能正常下单。

制造真实的不一致，核对对账程序是否一项不多、一项不少地报告出来；最后按报告修好数据，差异应该消失。
需要环境变量 APM_DEMO。下单、冻结引擎等操作来自 test-order-service.py。
"""
import importlib.util
import json
import os
import signal
import sys
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

spec = importlib.util.spec_from_file_location(
    "orders", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
PRICE, check = t.PRICE, t.check


def report():
    with urllib.request.urlopen(f"http://{t.cluster_ip(t.NAMESPACE, 'reconciler')}:8083/", timeout=10) as response:
        return json.load(response)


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


def test_repair(baseline, timed_out, changed_trade, lost_ids):
    print("按报告修好数据：")
    trade, taker_id, maker_id, resting_id = timed_out
    e = trade["expected"]
    fill = "UPDATE orders SET remaining = remaining - {qty}, status = IF(remaining = 0, 'FILLED', 'PARTIALLY_FILLED') WHERE id = "
    t.sql("START TRANSACTION; INSERT INTO trades (id, symbol, taker_order_id, maker_order_id, price, qty) VALUES "
          f"({e['id']}, '{e['symbol']}', {taker_id}, {maker_id}, {e['price']}, {e['qty']}); "
          f"{fill.format(qty=e['qty'])}{maker_id}; {fill.format(qty=e['qty'])}{taker_id}; "
          f"UPDATE orders SET status = 'NEW' WHERE id = {resting_id} AND status = 'UNKNOWN'; "
          f"UPDATE trades SET qty = qty - 1 WHERE id = {changed_trade}; "
          f"DELETE FROM orders WHERE id IN ({', '.join(map(str, lost_ids))}); COMMIT")
    t.wait_for(lambda: differences().keys() == baseline, 30)
    check("差异全部消失", differences().keys() - baseline, set())


def main():
    t.BASE = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders"
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    t.drain()
    baseline = differences(settle()).keys()
    if baseline:
        print(f"开始前已有 {len(baseline)} 处差异，下面只看新增的")
    test_clean(baseline)
    timed_out = test_timeout(baseline)
    test_repair(baseline, timed_out, *test_restart(differences().keys()))
    t.drain()
    check("最后再核对一遍", differences(settle()).keys() - baseline, set())
    print(f"\n失败 {len(t.failures)} 项")
    sys.exit(bool(t.failures))


if __name__ == "__main__":
    main()
