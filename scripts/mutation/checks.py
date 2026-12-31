"""每条规则怎么核对、怎么改坏。由 verify-rules.py 使用。

核对只看外部能看到的结果（接口返回、MySQL、Redis、MongoDB、Kafka、服务日志），不看 span 的 rules 标签，所以与规则的文字互相独立。
改坏方式写成 (改之前, 改之后)，只能改这条规则自己的语句。AUTO 是把规则的 if 条件分别固定成“是”和“否”。
有的改动从外部看不出区别（等价改动），在后面写上原因。
"""
import contextlib
import json
import re
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from environment import NAMESPACE, clear, coverage, frozen, restart_app, t

P, SYMBOL = t.PRICE, t.SYMBOL
RULES = {}
AUTO = "AUTO"


def rule(one, *mutants, restart=False):
    """restart：改的代码只在启动时执行。"""
    def register(check):
        RULES.setdefault(one, []).append((check, mutants, restart))
        return check
    return register


def same(what, actual, expected):
    if actual != expected:
        raise AssertionError(f"{what}：应该是 {expected}，实际 {actual}")


def until(what, get, expected, timeout=25):
    deadline = time.time() + timeout
    while (actual := get()) != expected and time.time() < deadline:
        time.sleep(0.3)
    same(what, actual, expected)


def order(side, qty, price=P, source="STRATEGY", **fields):
    status, result = t.http("POST", body=t.request(side, qty, price, source=source, **fields))
    same("下单返回", (status, result.get("detail")), (200, None))
    return result


def fills(result):
    return [(x["makerOrderId"], x["price"], x["qty"]) for x in result["trades"]]


def post(body):
    status, result = t.http("POST", body=body)
    return status, result


def saved(client_order_id):
    return t.sql("SELECT id, side, price, qty, remaining, status, source FROM orders "
                 f"WHERE client_order_id = '{client_order_id}'")


def redis(*command):
    return t.kubectl("exec", "deploy/redis", "--", "redis-cli", "--raw", *command).strip()


def mongo(expression):
    return json.loads(t.kubectl("exec", "deploy/mongo", "--", "mongosh", "--quiet", "strategy", "--eval",
                                f"print(EJSON.stringify({expression}))").strip() or "null")


def tick(trade_id):
    return mongo(f"db.trade_ticks.find({{_id: {trade_id}}}).toArray().map(d => [Number(d.price), Number(d.qty), d.symbol, d.source])")


def log(app, kind="deploy"):
    # 要全部：一次报错的堆栈就有上百行，只取末尾会漏掉前面的，也没法比较前后的次数
    return t.kubectl("logs", f"{kind}/{app}")


def send(*messages):
    """直接发 Kafka 消息，与重复投递、对账补发相同。"""
    text = "".join((m if isinstance(m, str) else json.dumps(m)) + "\n" for m in messages)
    subprocess.run(["kubectl", "-n", NAMESPACE, "exec", "-i", "deploy/kafka", "--", "/opt/kafka/bin/kafka-console-producer.sh",
                    "--bootstrap-server", "localhost:9092", "--topic", "trades"], input=text, text=True, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def consume(topic, *options):
    """主题里从头开始的全部消息。"""
    return subprocess.run(["kubectl", "-n", NAMESPACE, "exec", "deploy/kafka", "--", "/opt/kafka/bin/kafka-console-consumer.sh",
                           "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning", "--timeout-ms", "5000",
                           *options], text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout


def dead_letters():
    return consume("trades-dlt")


def injected(app, location, action, condition="TRUE"):
    service = {"matching": "matching-engine", "strategy": "strategy-engine"}.get(app, app)
    return coverage.injected(service, t.rule(f"r{uuid.uuid4().hex}", location, action, condition))


# ---------- 撮合 ----------

@rule("M1", ("side == Side.BUY ? asks : bids", "side == Side.BUY ? bids : asks"),
      ("(side == Side.BUY ? asks : bids).entrySet()", "(side == Side.BUY ? asks : bids).descendingMap().entrySet()"),
      ("new TreeMap<>(Comparator.reverseOrder())", "new TreeMap<>()"))
def best_price_first():
    high, low = order("SELL", 1, P + 1), order("SELL", 1, P)
    same("先吃最低的卖价", fills(order("BUY", 1, P + 1)), [(low["orderId"], P, 1)])
    same("再吃高的", fills(order("BUY", 1, P + 1)), [(high["orderId"], P + 1, 1)])
    low, high = order("BUY", 1, P - 3), order("BUY", 1, P - 2)
    same("先吃最高的买价", fills(order("SELL", 1, P - 3)), [(high["orderId"], P - 2, 1)])
    same("再吃低的", fills(order("SELL", 1, P - 3)), [(low["orderId"], P - 3, 1)])


@rule("M2", ("while (remaining > 0 && levels.hasNext()) {", "while (remaining == qty && levels.hasNext()) {"),
      ("while (remaining > 0 && levels.hasNext()) {", "while (levels.hasNext()) {", "没有剩余时，继续看下一档也不会成交"))
@rule("M22", ("encodeResult(reply, remaining, tradeCount)", "encodeResult(reply, remaining, 0)"),
      ("encodeResult(reply, remaining, tradeCount)", "encodeResult(reply, 0, tradeCount)"))
@rule("M21", ("in.getLong(offset + NewOrder.QTY)", "in.getLong(offset + NewOrder.QTY) + 1"),
      ("nextTradeId++", "nextTradeId"))
@rule("C21", ("send(session, process(buffer, offset, reply));", "process(buffer, offset, reply);"))
def sweeps_levels():
    a, b = order("SELL", 1, P), order("SELL", 1, P + 1)
    taker = order("BUY", 3, P + 1)
    same("连吃两档", (fills(taker), taker["remaining"]), ([(a["orderId"], P, 1), (b["orderId"], P + 1, 1)], 1))
    first, second = (x["tradeId"] for x in taker["trades"])
    same("成交号连续", second - first, 1)


@rule("M3", ("levelPrice > price : levelPrice < price", "false : false"), ("levelPrice > price : levelPrice < price", "true : true"),
      ("levelPrice > price", "levelPrice >= price"))
def stops_at_limit():
    maker = order("SELL", 1, P + 1)
    same("买价低于卖价，不成交", fills(order("BUY", 1, P)), [])
    same("价格相等就成交", fills(order("BUY", 1, P + 1)), [(maker["orderId"], P + 1, 1)])
    # 前面那笔 BUY 还挂在 P
    same("卖价高于买价，不成交", fills(order("SELL", 1, P + 2)), [])
    same("价格相等就成交", len(fills(order("SELL", 1, P))), 1)


@rule("M4", ("queue.peekFirst()", "queue.peekLast()"))
@rule("M10", (".addLast(", ".addFirst("), ("side == Side.BUY ? bids : asks", "side == Side.BUY ? asks : bids"))
def first_in_first_out():
    for side, opposite in (("SELL", "BUY"), ("BUY", "SELL")):
        first, second = order(side, 1), order(side, 1)
        same(f"{side} 同价，先挂的先成交", [fills(order(opposite, 1)), fills(order(opposite, 1))],
             [[(first["orderId"], P, 1)], [(second["orderId"], P, 1)]])


@rule("M5", ("Math.min(remaining, maker.qty)", "maker.qty"), ("Math.min(remaining, maker.qty)", "remaining"))
@rule("M6", ("listener.onTrade(maker.orderId, levelPrice, traded)", "listener.onTrade(maker.orderId, price, traded)"),
      ("maker.qty -= traded;", ";"), ("remaining -= traded;", ";"))
def trades_smaller_quantity_at_maker_price():
    maker = order("SELL", 5)
    taker = order("BUY", 2, P + 5)
    same("数量取较小的，价格按挂单方", (fills(taker), taker["remaining"]), ([(maker["orderId"], P, 2)], 0))
    taker = order("BUY", 4, P + 5)
    same("挂单方只剩 3", (fills(taker), taker["remaining"]), ([(maker["orderId"], P, 3)], 1))


@rule("M7", AUTO)
def removes_filled_maker():
    first, second = order("SELL", 1), order("SELL", 1)
    order("BUY", 1)
    same("吃完的不会再成交", fills(order("BUY", 1)), [(second["orderId"], P, 1)])
    partial = order("SELL", 3)
    order("BUY", 1)
    same("没吃完的还在", fills(order("BUY", 1)), [(partial["orderId"], P, 1)])


@rule("M8", (AUTO, "true"), (AUTO, "false", "空的一档会被跳过，只是多占一点内存"))
def keeps_level_with_orders():
    maker = order("SELL", 5)
    order("BUY", 2)
    same("这一档没吃完，还能成交", fills(order("BUY", 2)), [(maker["orderId"], P, 2)])


@rule("M9", AUTO)
def rests_remaining():
    maker = order("BUY", 3)
    same("没有成交的挂单，之后能成交", fills(order("SELL", 3)), [(maker["orderId"], P, 3)])
    order("SELL", 1)
    order("BUY", 1)
    same("全部成交的不挂单", fills(order("SELL", 1)), [])


@rule("M20", ("computeIfAbsent(symbolId,", "computeIfAbsent(0,"))
def books_are_separate():
    order("SELL", 1)
    same("其他交易对的挂单不会成交", fills(order("BUY", 1, symbol="BTC-USDT")), [])


# ---------- 引擎公共部分 ----------

@rule("C20", AUTO)
def ignores_unknown_messages():
    with injected("order-service", "CLASS com.example.apm.common.Protocol\nMETHOD putHeader\nAT ENTRY", "$2 = 99",
                  f'flag("{uuid.uuid4()}")'):
        same("引擎不认识，等到超时", t.http("POST", body=t.request("BUY", 1))[0], 504)
    same("没有被执行，订单簿里没有它", fills(order("SELL", 1)), [])


OFFER = "CLASS io.aeron.cluster.service.ContainerClientSession\nMETHOD offer(org.agrona.DirectBuffer, int, int)\nAT ENTRY"


@rule("C22", AUTO, ("EGRESS_ATTEMPTS = 100", "EGRESS_ATTEMPTS = 40"), ("EGRESS_ATTEMPTS = 100", "EGRESS_ATTEMPTS = 100000"))
def gives_up_sending_after_100_attempts():
    dropped = lambda: log("matching", "sts").count("dropped")
    for failing, expected, given_up in ((60, 200, 0), (100, 504, 1)):
        before = dropped()
        with injected("matching", OFFER, "RETURN -2L", f'incrementCounter("{uuid.uuid4()}") <= {failing}'):
            same(f"连续失败 {failing} 次", t.http("POST", body=t.request("BUY", 1))[0], expected)
        time.sleep(0.5)
        same(f"连续失败 {failing} 次，记录放弃", dropped() - before, given_up)
    same("之后的请求正常", t.http("POST", body=t.request("BUY", 1))[0], 200)


# ---------- 引擎网关 ----------

@rule("C1", AUTO)
def rejects_unknown_symbols():
    status, result = post({**t.request("BUY", 1), "symbol": "DOGE-USDT"})
    same("不支持的交易对", (status, result.get("detail")), (400, "unknown symbol: DOGE-USDT"))
    order("BUY", 1)
    order("BUY", 1, symbol="BTC-USDT")


@rule("C10", ("future.get(timeoutMs, TimeUnit.MILLISECONDS)", "future.get(timeoutMs * 2, TimeUnit.MILLISECONDS)"))
@rule("O9", ("HttpStatus.GATEWAY_TIMEOUT", "HttpStatus.INTERNAL_SERVER_ERROR"),
      ('problem.setProperty("orderId", e.orderId());', ";"))
@rule("O21", ("insert(request, clientIdKey);", "System.nanoTime() / 1000;"))
@rule("O27", ("throw new OrderUnconfirmedException(orderId, e);", "throw new IllegalStateException(e);"))
@rule("O28", ("repository.markUnknown(orderId);", ";"))
def unanswered_order_is_unconfirmed():
    body = t.request("BUY", 1)
    with frozen("matching"):
        start = time.time()
        status, result = post(body)
        elapsed = time.time() - start
    row = saved(body["clientOrderId"])
    same("订单已经落库", len(row), 1)
    same("返回 504 和订单号", (status, result.get("orderId")), (504, int(row[0][0])))
    same("等待约 5 秒", 4.5 < elapsed < 7.5, True)
    same("状态", row[0][5], "UNKNOWN")


CALL = "CLASS com.example.apm.common.ClusterGateway\nMETHOD call\nAT INVOKE "


@rule("C11", ('throw new IllegalStateException("interrupted while waiting for cluster", e);',
              "return new UnsafeBuffer(new byte[64]);"))
def interrupted_wait_fails():
    body = t.request("BUY", 1)
    with injected("order-service", CALL + "java.util.concurrent.CompletableFuture.get", "Thread.currentThread().interrupt()",
                  f'flag("{uuid.uuid4()}")'):
        status, _ = post(body)
    same("等待被中断：结果未知", (status, saved(body["clientOrderId"])[0][5]), (504, "UNKNOWN"))


@rule("C12", ("throw new IllegalStateException(e.getCause());", "return new UnsafeBuffer(new byte[64]);"))
def failed_call_fails():
    body = t.request("BUY", 1)
    with injected("order-service", CALL + "java.util.Queue.add",
                  '$future.completeExceptionally(new RuntimeException("injected"))', f'flag("{uuid.uuid4()}")'):
        status, _ = post(body)
    same("调用失败：结果未知", (status, saved(body["clientOrderId"])[0][5]), (504, "UNKNOWN"))


SEND = ("CLASS io.aeron.cluster.client.AeronCluster\nMETHOD offer(org.agrona.DirectBuffer, int, int)\nAT ENTRY", "RETURN -2L")


@rule("C13", AUTO)
def expired_request_is_not_sent():
    maker = order("SELL", 1)
    with injected("order-service", *SEND):
        same("一直发不出去：超时", post(t.request("BUY", 1))[0], 504)
    time.sleep(0.5)
    same("超时的没有再发出去，挂单还在", fills(order("BUY", 1)), [(maker["orderId"], P, 1)])


@rule("C14", AUTO)
def retries_until_sent():
    with injected("order-service", *SEND, f'incrementCounter("{uuid.uuid4()}") <= 20'):
        maker = order("SELL", 1)
    same("只执行了一次", (fills(order("BUY", 1)), fills(order("BUY", 1))), ([(maker["orderId"], P, 1)], []))


@rule("C15", AUTO)
def late_reply_is_dropped():
    before = log("order-service").count("connection lost")
    with frozen("matching"):
        same("超时", post(t.request("BUY", 1))[0], 504)
    time.sleep(1.5)
    same("迟到的结果没有影响连接", log("order-service").count("connection lost") - before, 0)
    order("BUY", 1)


# ---------- 下单 ----------

@rule("O1", ('source == null ? "USER" : source', '"USER"'), ('source == null ? "USER" : source', "source"))
def default_source():
    for given, stored in ((None, "USER"), ("ROBOT", "ROBOT")):
        body = t.request("BUY", 1, 1, source=given)
        post(body)
        same(f"传 {given}", [r[6] for r in saved(body["clientOrderId"])], [stored])


REQUIRED = "clientOrderId, symbol, side, positive price and qty are required"


@rule("O2", AUTO, ("request.clientOrderId() == null ||", ""), ("request.symbol() == null ||", ""), ("request.side() == null", "false"),
      ("request.price() <= 0", "request.price() < 0"), ("request.qty() <= 0", "request.qty() < 0"))
@rule("O7", ("HttpStatus.BAD_REQUEST", "HttpStatus.INTERNAL_SERVER_ERROR"))
def required_fields():
    for field, value in (("clientOrderId", None), ("symbol", None), ("side", None), ("price", 0), ("price", -1), ("qty", 0), ("qty", -1)):
        status, result = post({**t.request("BUY", 1), field: value})
        same(f"{field}={value}", (status, result.get("detail")), (400, REQUIRED))
    order("BUY", 1, 1)


@rule("O3", AUTO, ("> MAX_CLIENT_ORDER_ID_LENGTH", ">= MAX_CLIENT_ORDER_ID_LENGTH"))
def client_order_id_length():
    head = uuid.uuid4().hex
    order("BUY", 1, 1, clientOrderId=head + "x" * 32)
    status, result = post({**t.request("BUY", 1, 1), "clientOrderId": head + "y" * 33})
    same("65 个字符", (status, result.get("detail")), (400, "clientOrderId must not exceed 64 characters"))


@rule("O4", AUTO, ("> MAX_SOURCE_LENGTH", ">= MAX_SOURCE_LENGTH"))
def source_length():
    order("BUY", 1, 1, source="x" * 64)
    status, result = post(t.request("BUY", 1, 1, source="x" * 65))
    same("65 个字符", (status, result.get("detail")), (400, "source must not exceed 64 characters"))


@rule("O5", ("return orders.place(request);", "return null;"))
@rule("O33", ("return repository.insert(request);", "return repository.insert(request) + 1;"))
@rule("O50", ("longValue()", "longValue() + 1"), ("statement.setLong(6, request.qty());", "statement.setLong(6, 0);"),
      ("?, 'NEW', ?)", "?, 'OPEN', ?)"))
@rule("O6", ("return orders.get(id);", "return orders.get(id - 1);"))
@rule("O35", ("return repository.find(id);", "return repository.find(id - 1);"))
@rule("O56", ('WHERE id = ?", id', 'WHERE id = ? - 1", id'))
def new_order_is_stored():
    order("BUY", 1, 1)
    body = t.request("BUY", 7, 2)
    status, result = post(body)
    row, = saved(body["clientOrderId"])
    same("落库的内容", row[1:], ["BUY", "2", "7", "7", "NEW", "STRATEGY"])
    same("返回", (status, result), (200, {"orderId": int(row[0]), "status": "NEW", "remaining": 7, "trades": []}))
    status, found = t.http("GET", f"/{row[0]}")
    same("按订单号查询", (status, found.get("id"), found.get("client_order_id")), (200, int(row[0]), body["clientOrderId"]))


@rule("O8", ("HttpStatus.NOT_FOUND", "HttpStatus.BAD_REQUEST"))
def missing_order():
    same("不存在的订单", t.http("GET", "/999999999")[0], 404)


@rule("O20", AUTO, ("Duration.ofHours(24)", "Duration.ofHours(12)"))
@rule("O34", ('"duplicate clientOrderId"', '"already placed"'))
def duplicate_is_rejected():
    body = t.request("BUY", 1, 1)
    same("第一次", post(body)[0], 200)
    status, result = post(body)
    same("第二次", (status, result.get("detail"), len(saved(body["clientOrderId"]))), (400, "duplicate clientOrderId", 1))
    # 数据库里的唯一索引也会拦（O30），把它排除掉，单看 Redis 这一道
    t.sql(f"UPDATE orders SET client_order_id = '{uuid.uuid4()}' WHERE client_order_id = '{body['clientOrderId']}'")
    status, result = post(body)
    same("只有 Redis 里有记录", (status, result.get("detail")), (400, "duplicate clientOrderId"))
    seconds = int(redis("TTL", "order:client-id:" + body["clientOrderId"]))
    same("记录保留 24 小时", 24 * 3600 - 60 < seconds <= 24 * 3600, True)


@rule("O30", ("throw duplicate(); #2", "throw e;"))
def database_stops_duplicates():
    body = t.request("BUY", 1, 1)
    post(body)
    redis("DEL", "order:client-id:" + body["clientOrderId"])
    status, result = post(body)
    same("Redis 记录丢失", (status, result.get("detail")), (400, "duplicate clientOrderId"))


@rule("O31", ("redis.delete(clientIdKey);", ";"))
def failed_insert_releases_id():
    body = t.request("BUY", 1, 1)
    with t.orders_table_missing():
        same("落库失败", post(body)[0], 500)
    same("可以用同一个单号重试", post(body)[0], 200)


@rule("O32", ("e.addSuppressed(releaseFailure);", "throw releaseFailure;"))
def reports_insert_failure():
    body = t.request("BUY", 1, 1)
    with t.orders_table_missing(), t.redis_delete_denied():
        same("落库和释放都失败", post(body)[0], 500)
    root = [line for line in log("order-service").splitlines() if "Servlet.service()" in line][-1]
    same("报告的是落库失败，而不是 Redis", ("BadSqlGrammar" in root, "Redis" in root), (True, False))


@rule("O22", ("request.price(), request.qty()", "request.price() + 1, request.qty()"),
      ("request.side(), request.price()", "com.example.apm.common.Side.BUY, request.price()"))
@rule("O23", ("repository.applyExecution(result, request.symbol());", ";"))
@rule("O36", ('remaining == 0 ? "FILLED"', 'false ? "FILLED"'), ("remaining < qty", "remaining <= qty"),
      ("remaining < qty", "remaining > qty"))
@rule("O52", ("trade.price(), trade.qty()", "trade.qty(), trade.price()"))
@rule("O53", ("jdbc.update(FILL, trade.qty(), trade.makerOrderId());", ";"),
      ("remaining = remaining - ?", "remaining = ?"), ("'PARTIALLY_FILLED'", "'FILLED'"))
@rule("O54", ("jdbc.update(FILL, trade.qty(), result.orderId());", ";"))
def execution_is_stored():
    maker = order("SELL", 5)
    same("没有成交", maker["status"], "NEW")
    taker = order("BUY", 2)
    same("吃单方全部成交", (fills(taker), taker["status"]), ([(maker["orderId"], P, 2)], "FILLED"))
    same("双方在数据库里的状态", (t.state(maker["orderId"]), t.state(taker["orderId"])), (("PARTIALLY_FILLED", 3), ("FILLED", 0)))
    same("成交记录", t.sql(f"SELECT symbol, taker_order_id, maker_order_id, price, qty FROM trades WHERE id = {taker['trades'][0]['tradeId']}"),
         [[SYMBOL, str(taker["orderId"]), str(maker["orderId"]), str(P), "2"]])
    taker = order("BUY", 4)
    same("吃单方部分成交", (taker["status"], t.state(taker["orderId"]), t.state(maker["orderId"])),
         ("PARTIALLY_FILLED", ("PARTIALLY_FILLED", 1), ("FILLED", 0)))


@rule("O24", AUTO)
@rule("O25", ("getLast()", "getFirst()"))
@rule("O26", ("result.trades().forEach(", "result.trades().stream().limit(1).forEach("))
def trades_are_announced():
    redis("DEL", f"price:last:{SYMBOL}")
    order("SELL", 1, P)
    same("没有成交，不更新最新价", redis("EXISTS", f"price:last:{SYMBOL}"), "0")
    order("SELL", 1, P + 1)
    trades = order("BUY", 2, P + 1)["trades"]
    same("最新价是最后一笔的", redis("GET", f"price:last:{SYMBOL}"), str(P + 1))
    for x in trades:
        until(f"成交 {x['tradeId']} 发到了策略服务", lambda: tick(x["tradeId"]), [[x["price"], 1, SYMBOL, "STRATEGY"]], 12)


@rule("O29", ("cause.addSuppressed(e);", "throw e;"))
def failure_to_mark_is_tolerated():
    body = t.request("BUY", 1)
    # 之前的核对留下的，有它们就加不上约束
    t.sql("UPDATE orders SET status = 'NEW' WHERE status = 'UNKNOWN'")
    with t.unknown_rejected(), frozen("matching"):
        status, _ = post(body)
        row, = saved(body["clientOrderId"])
    same("仍然返回 504，订单留在 NEW", (status, row[5]), (504, "NEW"))


@rule("O55", ("AND status = 'NEW'", ""))
def filled_order_is_not_overwritten():
    body = t.request("BUY", 2)
    with ThreadPoolExecutor(1) as pool, frozen("matching"):
        waiting = pool.submit(post, body)
        time.sleep(2)
        # 与对手方的请求写入的内容相同
        t.sql("UPDATE orders SET remaining = 1, status = 'PARTIALLY_FILLED' "
              f"WHERE client_order_id = '{body['clientOrderId']}'")
        same("超时", waiting.result()[0], 504)
    same("没有改成 UNKNOWN", saved(body["clientOrderId"])[0][5], "PARTIALLY_FILLED")


@rule("O51", ("for (Trade trade : result.trades()) {", "for (Trade trade : result.trades().subList(0, 1)) {"))
@rule("O51", ("@Transactional public", "public"), restart=True)
def trades_are_all_or_nothing():
    order("SELL", 1)
    order("SELL", 1)
    ids = [x["tradeId"] for x in order("BUY", 2)["trades"]]
    count = lambda *wanted: int(t.sql(f"SELECT COUNT(*) FROM trades WHERE id IN ({','.join(map(str, wanted))}) AND symbol = '{SYMBOL}'")[0][0])
    same("两笔都写入", count(*ids), 2)
    # 占住下一次第二笔成交的编号，让它写不进去
    t.sql(f"INSERT INTO trades (id, symbol, taker_order_id, maker_order_id, price, qty) VALUES ({ids[-1] + 2}, 'blocked', 1, 1, 1, 1)")
    order("SELL", 1)
    order("SELL", 1)
    same("第二笔写不进去", post(t.request("BUY", 2))[0], 504)
    same("第一笔也没有写入", count(ids[-1] + 1), 0)


@rule("O37", ("kafka.send(TRADES_TOPIC, request.symbol(), json", "kafka.send(TRADES_TOPIC, null, json"),
      ('event.put("price", trade.price());', 'event.put("price", trade.qty());'))
def trade_message():
    order("SELL", 2)
    trade_id = order("BUY", 2)["trades"][0]["tradeId"]
    messages = consume("trades", "--property", "print.key=true")
    found = [line.split("\t") for line in messages.splitlines() if f'"tradeId":{trade_id},' in line]
    same("消息的 key 和内容", [(key, json.loads(value)) for key, value in found],
         [(SYMBOL, {"tradeId": trade_id, "symbol": SYMBOL, "price": P, "qty": 2, "source": "STRATEGY"})])


# ---------- 策略 ----------

class Ema:
    """按规则的文字另写一份：均线每次靠近偏离的 1/8，向零取整；偏离达到 1% 触发。"""
    def __init__(self):
        """等之前的成交都处理完，再把引擎清空。"""
        self.value = P
        try:
            self.settle(10)
        except AssertionError:
            # 之前改坏的代码让它停在重试等待里
            restart_app("strategy-gateway")
            self.settle(60)
        time.sleep(0.5)
        clear("strategy")
        self.value = None

    def trade(self, price, qty=1, source="STRATEGY"):
        """真实成交一笔，返回成交号。"""
        self.value = price if self.value is None else self.value
        gap = price - self.value
        self.value += abs(gap) // 8 * (1 if gap > 0 else -1)
        order("SELL", qty, price)
        trades = order("BUY", qty, price, source)["trades"]
        same("成交", [(x["price"], x["qty"]) for x in trades], [(price, qty)])
        return trades[0]["tradeId"]

    def threshold(self):
        return -(-self.value // 100)

    def settle(self, timeout=60):
        """逐条消费，而且先存行情再送去引擎，所以第二笔存下来了，说明第一笔和之前的都处理完了。价格等于均线，不改变均线。"""
        self.trade(self.value)
        marker = self.trade(self.value)
        until("策略服务处理完", lambda: len(tick(marker)), 1, timeout)


def placed(trade_id):
    return [tuple(r[1:4]) + (r[6],) for r in saved(f"strategy-{trade_id}")]


def triggers(ema, price, qty):
    side = "SELL" if price > ema.value else "BUY"
    trade_id = ema.trade(price, qty, "USER")
    until(f"成交价 {price} 触发策略", lambda: placed(trade_id), [(side, str(price), str(qty), "STRATEGY")], 12)
    until("策略服务收到下单结果", lambda: f"signal from trade {trade_id} " in log("strategy-gateway"), True, 8)
    clear("matching")       # 策略的订单挂在簿上，会影响后面的成交
    return trade_id


def quiet(ema, price, source="USER"):
    trade_id = ema.trade(price, 1, source)
    ema.settle()
    same(f"成交价 {price} 不触发", placed(trade_id), [])
    return trade_id


@rule("S2", ("price - ema", "ema - price"), ("getOrDefault(symbolId, price)", "getOrDefault(symbolId, 1L)"))
@rule("S3", ("deviation / EMA_WEIGHT", "deviation / 7"), ("ema + deviation / EMA_WEIGHT", "ema"))
@rule("S4", ("Math.abs(deviation) * THRESHOLD_DIVISOR >= ema", "Math.abs(deviation) * THRESHOLD_DIVISOR > ema"),
      ("* THRESHOLD_DIVISOR", "* 90"), ("* THRESHOLD_DIVISOR", "* 110"), ("!fromStrategy &&", ""), ("Math.abs(deviation)", "deviation"))
@rule("S5", ("triggered ? in.getLong(offset + TradeTick.QTY) : 0", "in.getLong(offset + TradeTick.QTY)"),
      ("triggered ? in.getLong(offset + TradeTick.QTY) : 0", "0"), ("in.getLong(offset + TradeTick.QTY) : 0", "1 : 0"))
@rule("S6", ("deviation > 0 ? Side.SELL : Side.BUY", "Side.SELL"), ("deviation > 0 ? Side.SELL : Side.BUY", "Side.BUY"),
      ("Side.BUY, price, qty", "Side.BUY, ema, qty"))
@rule("S7", ("result.side, result.price, result.qty", "result.side, result.price, 0"),
      ("result.side, result.price, result.qty", "result.side, result.qty, result.qty"))
@rule("G3", ('trade.get("qty").asLong()', "1"), ('STRATEGY.equals(trade.get("source").asText())', "false"))
def average_and_threshold():
    ema = Ema()
    quiet(ema, 100_000)
    triggers(ema, 101_000, 1)                       # 正好 1%
    quiet(ema, 108_000, "STRATEGY")                 # 策略自己的成交，偏离再大也不触发
    quiet(ema, ema.value + ema.threshold() - 1)     # 差 1
    triggers(ema, ema.value + ema.threshold(), 2)
    triggers(ema, ema.value - ema.threshold(), 3)


@rule("S1", AUTO)
def repeated_trade_is_counted_once():
    ema = Ema()
    quiet(ema, 100_000)
    trade_id = quiet(ema, 120_000, "STRATEGY")
    send(*[{"tradeId": trade_id, "symbol": SYMBOL, "price": 120_000, "qty": 1, "source": "STRATEGY"}] * 10)
    quiet(ema, ema.value + 100)
    triggers(ema, ema.value + ema.threshold(), 1)


@rule("S8", AUTO, ("REMEMBERED_TRADES = 1_000", "REMEMBERED_TRADES = 990"), ("REMEMBERED_TRADES = 1_000", "REMEMBERED_TRADES = 1_010"))
def remembers_last_1000_trades():
    """用编号不冲突的消息凑满 1000 笔。忘记以后再收到会重新计算，均线抬高 12%，下一笔就会触发。"""
    Ema()       # 从空的状态开始
    base = int(time.time() * 1000) * 1000
    message = lambda i, price, source="STRATEGY": {"tradeId": base + i, "symbol": SYMBOL, "price": price, "qty": 1, "source": source}
    # 第 0 笔之后有 998 笔，加上它是 999 笔；均线先被抬高，再被拉回来，停在 100007
    send(message(-1, 100_000), message(0, 200_000), *(message(i, 100_000) for i in range(1, 999)))
    send(message(0, 200_000), message(999, 100_000, "USER"))
    until("处理完", lambda: len(tick(base + 999)), 1, 60)
    time.sleep(1)
    same("还记得，不触发", placed(base + 999), [])
    send(message(1000, 100_000), message(0, 200_000), message(1001, 100_000, "USER"))
    until("已经忘记，重新计算，触发", lambda: placed(base + 1001), [("BUY", "100000", "1", "STRATEGY")], 30)


# ---------- 策略服务 ----------

def loud(ema=None):
    ema = ema or Ema()
    if ema.value is None:
        quiet(ema, 100_000)
    return ema, triggers(ema, ema.value + 2 * ema.threshold(), 2)


def message_of(trade_id):
    (price, qty, symbol, source), = tick(trade_id)
    return {"tradeId": trade_id, "symbol": symbol, "price": price, "qty": qty, "source": source}


@rule("G1", ('parse(message).append("_id", tradeId)', 'parse(message).append("_id", tradeId + 1_000_000_000L)'),
      ('mongo.save(Document.parse(message).append("_id", tradeId), "trade_ticks");',
       'mongo.insert(Document.parse(message).append("_id", new org.bson.types.ObjectId()).append("t", tradeId), "trade_ticks");'))
@rule("G4", AUTO)
@rule("G5", ('"strategy-" + tradeId', '"strategy-" + System.nanoTime()'), ('order.put("side", side.name());', 'order.put("side", "SELL");'),
      ('order.put("qty", qty);', 'order.put("qty", 1);'))
@rule("G6", ('increment("strategy:signals:" + symbol)', 'increment("strategy:signals:" + symbol, 2)'),
      ('redis.opsForValue().increment("strategy:signals:" + symbol);', ";"))
@rule("G8", ("orders.post().uri(", 'tradeId > 0 ? "" : orders.post().uri('))
@rule("G9", (AUTO, "true"))
@rule("G10", ('|| e.getStatusCode() == HttpStatus.BAD_REQUEST && body.contains("duplicate clientOrderId")', ""))
def signal_becomes_one_order():
    count = lambda: int(redis("GET", f"strategy:signals:{SYMBOL}") or 0)
    recorded = lambda one: mongo(f"db.signals.find({{_id: {one}}}).toArray().map(d => [d.side, Number(d.price), Number(d.qty)])")
    ema = Ema()
    still = quiet(ema, 100_000)
    same("没有信号，不记录", recorded(still), [])
    before = count()
    _, trade_id = loud(ema)
    price = message_of(trade_id)["price"]
    same("行情只有一份", tick(trade_id), [[price, 2, SYMBOL, "USER"]])
    same("信号和计数", (recorded(trade_id), count() - before), ([["SELL", price, 2]], 1))
    down = ema.value - 2 * ema.threshold()
    down_id = triggers(ema, down, 1)
    same("买入信号", recorded(down_id), [["BUY", down, 1]])
    # 重复投递：不重复计数，不重复下单，也不算失败
    accepted = f"signal from trade {trade_id} was already accepted"
    seen = log("strategy-gateway").count(accepted)
    send(message_of(trade_id))
    until("重复的当作已接受", lambda: log("strategy-gateway").count(accepted) - seen, 1, 10)
    ema.settle()
    same("行情、计数、订单都没有变多", (len(tick(trade_id)), count() - before, len(placed(trade_id))), (1, 2, 1))


@rule("G2", AUTO)
def replayed_trade_is_only_stored():
    ema, _ = loud()
    ema.settle()
    fake = int(time.time() * 1000)
    send({"tradeId": fake, "symbol": SYMBOL, "price": ema.value * 2, "qty": 1, "source": "USER", "replayed": True})
    until("存成行情", lambda: len(tick(fake)), 1)
    ema.settle()
    same("不下单", placed(fake), [])


@rule("G7", ('LOG.info("signal from trade {} is already recorded, not counted again", tradeId);', "return;"))
def recorded_signal_is_still_placed():
    ema = Ema()
    quiet(ema, 100_000)
    ema.settle()
    upcoming = int(t.sql("SELECT MAX(id) FROM trades")[0][0]) + 1
    mongo(f"db.signals.insertOne({{_id: NumberLong('{upcoming}')}})")
    before = redis("GET", f"strategy:signals:{SYMBOL}")
    same("成交号", triggers(ema, ema.value + 2 * ema.threshold(), 1), upcoming)
    same("不再计数", redis("GET", f"strategy:signals:{SYMBOL}"), before)


def signal(price_of=lambda ema: ema.value + 2 * ema.threshold()):
    """准备一条一定会触发的成交消息，先不发。编号不与真实成交冲突。"""
    ema = Ema()
    quiet(ema, 100_000)
    return {"tradeId": int(time.time() * 1000), "symbol": SYMBOL, "price": price_of(ema), "qty": 1, "source": "USER"}


@rule("G9", (AUTO, "false"), ("throw e;", 'LOG.warn("ignored");'))
def failed_placement_is_retried():
    message = signal()
    with t.orders_table_missing():
        send(message)
        time.sleep(3)
    until("恢复后补下", lambda: len(placed(message["tradeId"])), 1, 20)


@rule("G10", ('e.getStatusCode() == HttpStatus.GATEWAY_TIMEOUT && body.contains("\\"orderId\\"")', "false"))
def unconfirmed_placement_is_accepted():
    message = signal()
    line = f"signal from trade {message['tradeId']} was already accepted: "
    with injected("order-service", *SEND):      # 订单落库了，但一直送不到撮合引擎
        send(message)
        until("结果未确认也算已接受", lambda: [x.split(line)[1].count('"orderId"') for x in log("strategy-gateway").splitlines() if line in x], [1], 20)


@rule("G10", ('&& body.contains("duplicate clientOrderId")', ""))
@rule("G31", ("deadLetters.accept(record, e);", ";"))
def rejected_placement_goes_to_dead_letters():
    message = signal(lambda ema: -5)
    send(message)
    until("订单参数不对：转到死信", lambda: str(message["tradeId"]) in dead_letters(), True, 12)


@rule("G32", ("handler.addNotRetryableExceptions(", "if (LOG == null) handler.addNotRetryableExceptions("), restart=True)
def broken_message_does_not_block():
    ema = Ema()
    quiet(ema, 100_000)
    broken = f"broken {uuid.uuid4()}"
    send(broken)
    start = time.time()
    ema.settle()
    same("后面的成交马上处理", time.time() - start < 8, True)
    same("坏消息转到死信", broken in dead_letters(), True)


def attempts(since):
    """订单服务因为 orders 表不存在而失败的时刻。"""
    lines = [x for x in log("order-service").splitlines() if "Servlet.service()" in x and "BadSqlGrammar" in x]
    times = [sum(float(v) * k for v, k in zip(re.match(r"(\d+):(\d+):([\d.]+)", x).groups(), (3600, 60, 1))) for x in lines]
    return times[since:]


def retries(done, timeout):
    """订单服务一直写不进库，直到 done(次数, 是否放弃了)。返回每次尝试的时刻。"""
    message, before = signal(), len(attempts(0))
    deadline = time.time() + timeout
    with t.orders_table_missing():
        send(message)
        while time.time() < deadline:
            gave_up = "giving up on" in log("strategy-gateway")
            if done(len(attempts(before)), gave_up):
                break
            time.sleep(1)
        times = attempts(before)
    if gave_up:
        until("放弃后转到死信", lambda: str(message["tradeId"]) in dead_letters(), True, 30)
    return times


@rule("G30", ("FIRST_INTERVAL_MS = 1_000", "FIRST_INTERVAL_MS = 3_000"), ("FIRST_INTERVAL_MS, 2)", "FIRST_INTERVAL_MS, 1)"),
      ("MAX_INTERVAL_MS = 30_000", "MAX_INTERVAL_MS = 60_000"), restart=True)
def retry_intervals():
    times = retries(lambda count, _: count == 7, 95)
    same("重试间隔", [int(b - a) for a, b in zip(times, times[1:])], [1, 2, 4, 8, 16, 30])


@rule("G30", ("GIVE_UP_AFTER_MS = 300_000", "GIVE_UP_AFTER_MS = 60_000"), restart=True)
def gives_up_after_five_minutes():
    restart_app("strategy-gateway")     # 清掉之前的日志
    times = retries(lambda _, gave_up: gave_up, 345)
    lasted = round(times[-1] - times[0])
    same(f"约 5 分钟后放弃（持续了 {lasted} 秒）", 270 < lasted < 335, True)
