#!/usr/bin/env python3
"""核对“执行过程”与实际走的分支一致：业务方法的（SW_PLUGIN_BUSINESS_DETAIL_PACKAGES）和两个引擎的（TAILER_REPLAY_ENGINE）。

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
spec = importlib.util.spec_from_file_location(
    "engines", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-engines.py"))
e = importlib.util.module_from_spec(spec)
spec.loader.exec_module(e)
e.t, e.check = t, t.check
spec = importlib.util.spec_from_file_location(
    "compare", os.path.join(os.path.dirname(os.path.abspath(__file__)), "compare-details.py"))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)
PRICE = t.PRICE
MATCHING, STRATEGY = "Aeron/matching/NewOrder", "Aeron/strategy/TradeTick"
EMPTY, LEVEL, QUEUE = "while (remaining > 0 && levels.hasNext()) {", "levelPrice > price : levelPrice < price) {", \
    "while (remaining > 0 && !queue.isEmpty()) {"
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


def matching_engine():
    """下单、挂单、成交都是真实的；引擎内部的过程由旁路重放日志得到，引擎没有任何改动。"""
    t.drain()
    first = t.place("SELL", 1, trace=(trace := new_trace()))
    expect("撮合：对手盘是空的，直接挂单", trace, MATCHING,
           ["MatchingEngine.process(", f"→ orderId = {first['orderId']}", "OrderBook.match(", "side=SELL", f"{EMPTY}   → 依次判断：是、否",
            "if (remaining > 0) {   → 是", f"OrderBook.rest(orderId={first['orderId']}, side=SELL, price={PRICE}, qty=1)",
            "side == Side.BUY ? bids : asks", "→ 否", "return remaining;", "AbstractEngine.send("],
           ["onTrade", LEVEL], {f"com.example.apm.{n}" for n in (
               "matching.MatchingEngine", "matching.OrderBook", "matching.OrderBook$Resting", "common.AbstractEngine",
               "common.Protocol", "common.Protocol$ExecutionReport", "common.Side")})
    second = t.place("SELL", 5)
    taker = t.place("BUY", 3, trace=(trace := new_trace()))
    trades = taker["trades"]
    expect("撮合：同价先到先成交，第一笔吃完，第二笔吃一部分", trace, MATCHING,
           [f"queue = [Resting{{orderId={first['orderId']}, qty=1}}, Resting{{orderId={second['orderId']}, qty=5}}]",
            f"→ maker = Resting{{orderId={first['orderId']}, qty=1}}", "traded = 1", "→ qty = 0", "→ remaining = 2",
            f"tradeId={trades[0]['tradeId']}, makerOrderId={first['orderId']}", "if (maker.qty == 0) {   → 是", "queue.pollFirst();",
            f"{QUEUE}   → 依次判断：是、是", f"→ maker = Resting{{orderId={second['orderId']}, qty=5}}", "traded = 2", "→ qty = 3",
            "→ remaining = 0", f"tradeId={trades[1]['tradeId']}, makerOrderId={second['orderId']}", "if (maker.qty == 0) {   → 否",
            f"{QUEUE}   → 否", "if (queue.isEmpty()) {   → 否", f"{EMPTY}   → 否", "if (remaining > 0) {   → 否"],
           ["OrderBook.rest(", "levels.remove"])
    t.place("BUY", 2, PRICE - 1, trace=(trace := new_trace()))
    expect("撮合：买价低于最优卖价，不成交", trace, MATCHING,
           [f"levelPrice = {PRICE}", f"{LEVEL}   → 依次判断：是、是", "OrderBook.rest(", "side=BUY"], ["ArrayDeque<Resting> queue", "onTrade"])
    t.place("BUY", 1, PRICE - 2)
    t.place("SELL", 3, PRICE - 2, trace=(trace := new_trace()))
    expect("撮合：卖单连吃两档，从高价到低价", trace, MATCHING,
           [f"levelPrice = {PRICE - 1}", f"{LEVEL}   → 依次判断：否、否", "traded = 2", "if (queue.isEmpty()) {   → 是", "levels.remove();",
            f"{EMPTY}   → 依次判断：是、是", f"levelPrice = {PRICE - 2}", "traded = 1", "levels.remove();", "if (remaining > 0) {   → 否"],
           ["OrderBook.rest("])
    t.place("BUY", 1, PRICE - 3)
    t.place("SELL", 1, PRICE - 2, trace=(trace := new_trace()))
    expect("撮合：卖价高于最优买价，不成交", trace, MATCHING, [f"{LEVEL}   → 依次判断：否、是", "OrderBook.rest("], ["onTrade"])
    t.drain()


def strategy_engine():
    average = e.Average()
    quiet = e.trade(average.now(), trace=(trace := new_trace()))
    expect("策略：偏离不到 1%，不触发", trace, STRATEGY,
           [f"→ tradeId = {quiet}\n", "if (result == null) {   → 是", "StrategyEngine.evaluate(", "→ fromStrategy = false   → 否", "→ ema = ",
            "→ deviation = ", "→ triggered = false   → 依次判断：是、否", "→ qty = 0   → 否", "StrategyEngine.remember("])
    e.settle()
    ema = average.now()
    price = ema + 2 * average.threshold()
    loud = e.trade(price, 2, trace=(trace := new_trace()))
    expect("策略：涨过 1%，触发卖出", trace, STRATEGY,
           [f"→ price = {price}\n", f"→ ema = {ema}\n", f"→ deviation = {price - ema}\n", "→ triggered = true   → 依次判断：是、是",
            "→ qty = 2   → 是", "deviation > 0 ? Side.SELL : Side.BUY", "→ 是", "side=SELL"])
    t.check("  策略真的下了单", e.strategy_order(loud, 30), [("SELL", str(price), "2", "STRATEGY")])
    e.settle()
    e.cancel_out(loud)
    e.settle()
    ema = average.now()
    price = ema - 2 * average.threshold()
    down = e.trade(price, 3, trace=(trace := new_trace()))
    expect("策略：跌过 1%，触发买入", trace, STRATEGY,
           [f"→ ema = {ema}\n", f"→ deviation = {price - ema}\n", "→ triggered = true", "→ qty = 3   → 是", "side=BUY"])
    t.check("  策略真的下了单", e.strategy_order(down, 30), [("BUY", str(price), "3", "STRATEGY")])
    e.settle()
    e.cancel_out(down)
    e.settle()
    e.trade(average.now() * 2, source="STRATEGY", trace=(trace := new_trace()))
    expect("策略：自己的成交，偏离再大也不触发", trace, STRATEGY, ["→ fromStrategy = true   → 是", "→ triggered = false   → 否"])
    message = json.loads(e.tick_message(loud))
    message.pop("replayed", None)
    redeliver(message, trace := new_trace())
    expect("策略：同一笔成交重复送到，不重新计算", trace, STRATEGY,
           ["→ result = Result[side=SELL", "if (result == null) {   → 否", "Protocol.Signal.encode("], ["StrategyEngine.evaluate(", "remember("])
    # 去重只记最近 1000 笔，重启后不久可能还没记满
    for _ in range(11):
        e.trade(PRICE, source="STRATEGY", trace=(trace := new_trace()))
        e.settle()
        t.wait_for(lambda: details(trace, STRATEGY), 30)
        if any("REMEMBERED_TRADES) {   → 是" in text for text, _ in details(trace, STRATEGY)):
            break
        e.Average()
    expect("策略：记满 1000 笔，淘汰最早的", trace, STRATEGY, ["REMEMBERED_TRADES) {   → 是", "→ oldest = ", "oldest.next();", "oldest.remove();"])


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
    count, different = compare.replies([{**span, "traceId": trace} for trace in {case[1] for case in expected}
                                        for span in t.APM.query_spans(trace)])
    t.check(f"引擎重放得到的回报与真实回报一致（{count} 条）", (different, count > 10), ([], True))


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
    matching_engine()
    strategy_engine()
    verify()
    t.drain()
    sys.exit(1 if t.failures else 0)


if __name__ == "__main__":
    main()
