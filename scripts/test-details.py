#!/usr/bin/env python3
"""核对业务方法的“执行过程”（SW_PLUGIN_BUSINESS_DETAIL_PACKAGES）与实际走的分支一致。

每种走法都用真实请求触发，再从 OAP 查出 trace，检查每条语句、判断结果和变量值。只用于测试环境，在集群节点上用
root 运行，会用 ETH-USDT 下单。不注入故障，也不重启任何服务。加 --show 打印完整内容。
"""
import importlib.util
import json
import os
import subprocess
import sys
import time
import uuid

spec = importlib.util.spec_from_file_location(
    "orders", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
PRICE = t.PRICE
expected = []


def expect(name, trace, method, contains, absent=(), classes=frozenset()):
    """这条 trace 里要有一个 method 的 span，它的 detail 依次包含 contains，没有 absent，经过的类包括 classes。"""
    expected.append((name, trace, method, contains, absent, classes))


def new_trace():
    return str(uuid.uuid4())


def redeliver(message, trace):
    """把一条消息再发一次，与 Kafka 重复投递相同。请求头里带上 trace，才能查到这次消费。"""
    header = t.APM.sw8(trace)["sw8"]
    subprocess.run(["kubectl", "-n", t.NAMESPACE, "exec", "-i", "deploy/kafka", "--",
                    "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "localhost:9092",
                    "--topic", "trades", "--property", "parse.headers=true"],
                   input=f"sw8:{header}\t{json.dumps(message)}\n", text=True, check=True, stdout=subprocess.DEVNULL)


def details(trace, method):
    """[(执行过程, 经过的类)]"""
    tags = [{tag["key"]: tag["value"] for tag in span["tags"]} for span in t.APM.query_spans(trace)
            if span["endpointName"] == method]
    return [(tag["detail"], set(tag["classes"].splitlines())) for tag in tags if "detail" in tag]


def matches(detail, contains, absent, classes):
    text, passed = detail
    position = 0
    for part in contains:
        found = text.find(part, position)
        if found < 0:
            return False
        position = found + len(part)
    return classes <= passed and not any(part in text for part in absent)


def place_orders():
    trace = new_trace()
    t.place("SELL", 2, trace=trace)
    expect("挂单：没有成交，不更新最新价也不发 Kafka", trace, "OrderService.place",
           ["if (!Boolean.TRUE.equals(first)) {   → 否", "if (!result.trades().isEmpty()) {   → 否", "return result;"],
           ["price:last:", "publish("])
    expect("挂单：循环一次也没有执行", trace, "OrderService.decode",
           ["count = 0", "i = 0   → 否", "→ status = NEW   → 依次判断：否、否"], ["int offset"])
    expect("Controller 没有业务 span，写在入口 span 里", trace, t.API,
           ["OrderController.place(request=OrderRequest[", "OrderService.place   （见它自己的 span）"])
    expect("下单校验：每个方法都打印类名", trace, "OrderService.place",
           ["OrderController.OrderRequest.symbol()   → 返回 ETH-USDT", "Symbols.idOf(name=ETH-USDT)   → 返回 2",
            "if (index < 0) {   → 否", "ClusterGateway.call(", "OrderService.place 里的 lambda(",
            "Protocol.NewOrder.encode(", "Protocol.putHeader(", "Side.code()   → 返回 1"])
    names = "order.OrderService order.OrderController$OrderRequest common.Symbols common.ClusterGateway " \
            "common.Protocol$NewOrder common.Protocol common.Side order.OrderController$OrderResult"
    expect("经过的类都有完整类名", trace, "OrderService.place", [], (), {f"com.example.apm.{n}" for n in names.split()})

    t.place("SELL", 1, PRICE + 1)
    trace = new_trace()
    result = t.place("BUY", 5, PRICE + 1, trace=trace, source="USER")
    trades = result["trades"]
    expect("吃单：两笔成交", trace, "OrderService.place",
           [f"→ orderId = {result['orderId']}\n", "if (!result.trades().isEmpty()) {   → 是", "price:last:", "publish("])
    expect("吃单：循环两次，变量每次都对", trace, "OrderService.decode",
           ["remaining = 2", "count = 2", "i = 0   → 是", "offset = 32", "i = 1   → 是", "offset = 64", "i = 2   → 否",
            "→ status = PARTIALLY_FILLED"])
    expect("吃单：增强 for 的变量", trace, "OrderRepository.applyExecution",
           [f"→ trade = Trade[tradeId={trades[0]['tradeId']},", "→ 是", f"→ trade = Trade[tradeId={trades[1]['tradeId']},",
            "→ 是", "for (Trade trade : result.trades()) {   → 否"])
    expect("策略：没有信号以外的分支", trace, "TradeListener.onTrade",
           [f"tradeId = {trades[0]['tradeId']}", 'asBoolean()) {   → 否', "if (qty > 0) {   → 是", "placeOrder("],
           ["was replayed"])
    return trades[0]


def rejected_orders():
    body = t.request("SELL", 1, PRICE * 2)
    t.http("POST", body=body)
    trace = new_trace()
    t.check("重复下单被拒绝", t.http("POST", body=body, trace=trace)[0], 400)
    expect("重复下单：停在抛异常的那一行", trace, "OrderService.place",
           ["→ first = false", "if (!Boolean.TRUE.equals(first)) {   → 是", "throw duplicate();",
            "OrderService.duplicate   （见它自己的 span）"], ["long orderId"])

    t.kubectl("exec", "deploy/redis", "--", "redis-cli", "DEL", "order:client-id:" + body["clientOrderId"])
    trace = new_trace()
    t.check("Redis 记录丢失时仍被数据库拦住", t.http("POST", body=body, trace=trace)[0], 400)
    expect("Redis 记录丢失：显示走进了哪个 catch", trace, "OrderService.insert",
           ["return repository.insert(request);", "} catch (DuplicateKeyException e) {   → e = ", "Duplicate entry",
            "throw duplicate();"], ["redis.delete"])


def redelivered_trades(trade):
    message = {"tradeId": trade["tradeId"], "symbol": t.SYMBOL, "price": trade["price"], "qty": trade["qty"],
               "source": "USER"}
    trace = new_trace()
    redeliver({**message, "replayed": True}, trace)
    expect("补发的成交：只存不下单", trace, "TradeListener.onTrade",
           ["asBoolean()) {   → 是", "was replayed", "return;"], ["strategy.call", "ClusterGateway"])
    trace = new_trace()
    redeliver(message, trace)
    expect("重复投递：信号已记录，订单已接受", trace, "TradeListener.placeOrder",
           ["} catch (DuplicateKeyException e) {   → e = ", "is already recorded", "} catch (HttpStatusCodeException e) {",
            "if (!accepted(e)) {   → 否", "was already accepted"], ["throw e;", "increment"])
    expect("重复投递：为什么算已接受", trace, "TradeListener.accepted", ["→ body = ", "duplicate clientOrderId", "→ 依次判断：否、是、是"])


def verify():
    deadline, pending = time.time() + 60, list(expected)
    while pending and time.time() < deadline:
        time.sleep(2)
        pending = [e for e in pending if not any(matches(d, *e[3:]) for d in details(e[1], e[2]))]
    for case in expected:
        name, trace, method = case[:3]
        t.check(name, case not in pending, True)
        if case in pending or "--show" in sys.argv:
            for text, _ in details(trace, method):
                print("\n".join(f"      {line}" for line in [f"[{method}]", *text.splitlines()]))


def main():
    t.BASE = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders"
    t.APM = t.load_apm_verify()
    t.wait_until_matching()
    t.drain()
    trade = place_orders()
    # 等第一次投递处理完，后面的才是重复投递
    t.check("策略收到了成交", bool(t.tick(trade["tradeId"])), True)
    time.sleep(3)
    rejected_orders()
    redelivered_trades(trade)
    verify()
    t.drain()
    sys.exit(1 if t.failures else 0)


if __name__ == "__main__":
    main()
