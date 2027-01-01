#!/usr/bin/env python3
"""核对伪代码与 Java 版的 order-service 是否一样。只用于测试环境，在集群节点上用 root 运行。

  verify-pseudocode.py            两边各发一遍同样的请求，比对返回、数据库、Redis、Kafka
  verify-pseudocode.py --mutate   再逐处改坏，比对必须失败。改坏伪代码，说明伪代码没有多余的话；改坏 Java，说明 Java 做的事伪代码没有漏掉
      --only 文字                 只改说明里有这些文字的
      --keep                      结束后保留环境

两套独立的环境，数据库、Redis、Kafka、撮合引擎都是真的：一套跑 Java 版，一套由 Go 写的解释器运行伪代码。
需要 kubectl，APM_DEMO，先执行过 mvn package 和 pseudocode/build.sh。
"""
import argparse
import collections
import contextlib
import glob
import http.client
import importlib.util
import json
import os
import random
import re
import socket
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(os.path.dirname(HERE), ".work", "pseudocode")
SOURCES = os.path.join(os.environ["APM_DEMO"], "pseudocode")
SIDES = {"java": "spec-java", "go": "spec-go"}
SYMBOL, OTHER, PATH = "ETH-USDT", "BTC-USDT", "/api/orders"
# 有意不同的请求和原因。这里的必须真的不同，否则也算失败
TWICE, HALF = "所有字段之后又写一遍 price", "单号里有半个表情符号，存成什么"
DELIBERATE = {
    TWICE: "Java 版报 500，写在别处的重复字段却取最后一个；伪代码版一律取最后一个",
    HALF: "Java 版存成问号，伪代码版存成 U+FFFD",
    f"GET {PATH}/abc": "提示里去掉 Java 的说法 For input string",
    f"GET {PATH}/99999999999999999999": "同上",
    f"GET {PATH}/0x1": "Spring 接受十六进制的订单号，没有人会这样用",
}


# ---------- 一边的环境 ----------

class Side:
    def __init__(self, name):
        self.name = name
        os.environ["RULES_NAMESPACE"] = SIDES[name]
        sys.path[:0] = [os.path.join(WORK, "deps"), os.path.join(HERE, "mutation")]
        import environment
        self.env = environment
        original = environment.manifest
        environment.manifest = lambda: manifest(original(), name)

    def up(self):
        self.env.up()
        self.connect()

    def connect(self):
        import kafka
        import pymysql
        import redis
        ip = lambda service: self.env.t.cluster_ip(SIDES[self.name], service)
        self.address = ip("order-service")
        self.env.t.BASE = f"http://{self.address}:8081{PATH}"
        self.db = pymysql.connect(host=ip("mysql"), user="exchange", password="exchange", database="exchange", autocommit=True)
        self.redis = redis.Redis(host=ip("redis"), decode_responses=True)
        # Kafka 告诉客户端的地址是 kafka:9092，集群外不认识这个名字
        broker, resolve = ip("kafka"), socket.getaddrinfo
        socket.getaddrinfo = lambda host, *args, **kw: resolve(broker if host == "kafka" else host, *args, **kw)
        self.topic = kafka.TopicPartition("trades", 0)
        self.consumer = kafka.KafkaConsumer(bootstrap_servers="kafka:9092", enable_auto_commit=False, consumer_timeout_ms=100)
        self.consumer.assign([self.topic])
        self.pod = self.env.run("kubectl", "-n", SIDES[self.name], "get", "pods", "-l", "app=order-service", "-o",
                                "jsonpath={.items[0].status.podIP}")

    def program(self, spec, contract):
        """给解释器换上另一份伪代码，返回语法或名称上的错误。"""
        status, body = self.request("PUT", "/program", json.dumps({"spec": spec, "contract": contract}), host=self.pod, port=8082)[::2]
        return None if status == 200 else body

    def lines(self):
        return self.request("GET", "/lines", host=self.pod, port=8082)[2]

    def request(self, method, path, body=None, kind="application/json", host=None, port=8081):
        connection = http.client.HTTPConnection(host or self.address, port, timeout=40)
        connection.request(method, path, body.encode() if isinstance(body, str) else body, {"Content-Type": kind} if kind else {})
        response = connection.getresponse()
        data = response.read().decode()
        connection.close()
        with contextlib.suppress(ValueError):
            data = json.loads(data)
        return response.status, response.getheader("Content-Type"), data

    def sql(self, query, *args):
        with self.db.cursor() as cursor:
            cursor.execute(query, args)
            return [list(row) for row in cursor.fetchall()]

    def reset(self):
        """两边都从同样的空状态开始。成交号接着用，所以记下起点，之后只看相对的编号。"""
        for table in ("orders", "trades"):
            self.sql(f"TRUNCATE {table}")
        self.redis.flushall()
        self.env.clear("matching")
        self.start = self.consumer.end_offsets([self.topic])[self.topic]
        self.post(order("SELL", 1, 1))
        self.base = self.post(order("BUY", 1, 1))[2]["trades"][0]["tradeId"]
        for table in ("orders", "trades"):
            self.sql(f"TRUNCATE {table}")
        self.redis.flushall()
        # 这一笔的消息也要等到，否则会算进后面的结果
        self.start = self.settled(1)

    def settled(self, expected):
        """两边都不等 Kafka 的结果，所以在这里等消息到齐，再看有没有多出来的。返回最后的位置。"""
        position = lambda: self.consumer.end_offsets([self.topic])[self.topic]
        deadline = time.time() + 3
        while position() < self.start + expected and time.time() < deadline:
            time.sleep(0.02)
        end = None
        while end != (end := position()):
            time.sleep(0.2)
        return end

    def post(self, body):
        return self.request("POST", PATH, body if isinstance(body, str) else json.dumps(body))

    def seen(self, answer):
        """去掉每次都不同的：时间；成交号换成相对的。"""
        status, kind, body = answer
        if isinstance(body, dict):
            body = {k: re.sub(r"\d", "9", v) if k in ("timestamp", "created_at") else v for k, v in body.items()}
            # 字段顺序也比
            body = [[k, [[[a, b - self.base if a == "tradeId" else b] for a, b in t.items()] for t in v] if k == "trades" else v]
                    for k, v in body.items()]
        return [status, kind, body]

    def stored(self, kafka=False):
        found = {"orders": self.sql("SELECT id, client_order_id, symbol, side, price, qty, remaining, status, source FROM orders ORDER BY id"),
                 "trades": self.sql("SELECT id - %s, symbol, taker_order_id, maker_order_id, price, qty FROM trades ORDER BY id", self.base),
                 "redis": sorted([key, self.redis.get(key), round(self.redis.ttl(key) / 300)] for key in self.redis.keys())}
        if kafka:
            end = self.settled(len(found["trades"]))
            self.consumer.seek(self.topic, self.start)
            messages = []
            while self.consumer.position(self.topic) < end:
                messages += [m for batch in self.consumer.poll(1000).values() for m in batch]
            # 字节也要一样，所以只换掉成交号
            found["kafka"] = [[m.key and m.key.decode(), int(re.search(rb'"tradeId":(\d+)', m.value)[1]) - self.base,
                               re.sub(r'"tradeId":\d+', '"tradeId":#', m.value.decode())] for m in messages]
        return found


def manifest(text, side):
    """伪代码那边把 order-service 换成解释器，再加一个容器转发撮合消息。

    两边都不启动策略服务：它看到用户的成交会自己下单，什么时候下不一定，会影响后面的比对。
    """
    import yaml
    items = list(yaml.safe_load_all(text))
    for item in items:
        if item["kind"] in ("Deployment", "StatefulSet") and item["metadata"]["name"] in ("strategy", "strategy-gateway", "mongo"):
            item["spec"]["replicas"] = 0
        if side == "go" and item["kind"] == "Deployment" and item["metadata"]["name"] == "order-service":
            pod = item["spec"]["template"]["spec"]
            java = pod["containers"][0]
            java.update(name="matching-bridge", image="demo/pseudocode:v1")
            java.pop("readinessProbe")
            java["command"] = ["java", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens",
                               "java.base/sun.nio.ch=ALL-UNNAMED", "-cp", "/app/bridge:/app/lib/*", "MatchingBridge"]
            pod["containers"].insert(0, {
                "name": "order-service", "image": "demo/pseudocode:v1", "imagePullPolicy": "Never",
                "command": ["/app/runner", "/app/order-service.spec", "/app/order-service.contract.yaml"],
                "env": [{"name": "DB", "value": "exchange:exchange@tcp(mysql:3306)/exchange"}, {"name": "REDIS", "value": "redis:6379"},
                        {"name": "KAFKA", "value": "kafka:9092"}, {"name": "ADMIN", "value": ":8082"}],
                "readinessProbe": {"tcpSocket": {"port": 8081}, "periodSeconds": 2}})
    return yaml.safe_dump_all(items, allow_unicode=True)


# ---------- 请求 ----------

numbers = random.Random()


def order(side, qty, price=3000, symbol=SYMBOL, **fields):
    return {"clientOrderId": "t-" + numbers.randbytes(12).hex(), "symbol": symbol, "side": side, "price": price, "qty": qty,
            "source": "STRATEGY", **fields}


def sends(s, *bodies):
    return [[label(b), s.seen(s.post(b))] for b in bodies]


def label(body):
    return body if isinstance(body, str) else json.dumps(body, ensure_ascii=False)


def scenario_basic(s):
    """挂单、部分成交、全部成交、连吃几档，再逐个查询。"""
    found = sends(s, order("SELL", 5), order("BUY", 2, 3005), order("BUY", 4, 3005), order("SELL", 1, 3006), order("SELL", 1, 3005),
                  order("SELL", 1, 3005), order("BUY", 5, 3006), order("BUY", 1, 10, OTHER), order("SELL", 3, 9, OTHER))
    return found + [[f"GET {i}", s.seen(s.request("GET", f"{PATH}/{i}"))] for i in range(1, 12)] + [s.stored(kafka=True)]


def scenario_fields(s):
    """字段缺失、越界、类型不对、大小写。"""
    found = sends(s, *({**order("BUY", 1, 1), k: v} for k, v in (
        ("clientOrderId", None), ("symbol", None), ("side", None), ("price", None), ("qty", None), ("source", None),
        ("price", 0), ("price", -1), ("qty", 0), ("qty", -1), ("clientOrderId", ""), ("source", ""), ("symbol", ""),
        ("clientOrderId", "x" * 64), ("clientOrderId", "x" * 65), ("source", "y" * 64), ("source", "y" * 65),
        ("symbol", "eth-usdt"), ("symbol", "DOGE-USDT"), ("symbol", "<a&b>"), ("side", "buy"), ("side", ""), ("side", "HOLD"), ("extra", 1),
        ("price", 2**63 - 1), ("price", 2**63), ("price", -2**63 - 1))))
    for name in order("BUY", 1, 1):
        found += sends(s, {k: v for k, v in order("BUY", 1, 1).items() if k != name})
    return found + [s.stored()]


def scenario_types(s):
    """类型不符的 JSON：数字写成文字、小数、布尔、序号。"""
    return sends(s, *({**order("BUY", 1, 1), k: v} for k, v in (
        ("price", 1.9), ("price", 0.5), ("price", -0.5), ("price", 1e3), ("price", 1e30), ("price", "3"), ("price", " 3 "), ("price", ""),
        ("price", "x"), ("price", "1.9"), ("price", True), ("price", [1]), ("price", {}), ("qty", 2.7),
        ("side", 0), ("side", "0"), ("side", 2), ("side", "2"), ("side", True),
        ("clientOrderId", 12345), ("clientOrderId", True), ("clientOrderId", 1.5), ("clientOrderId", [1]), ("clientOrderId", {"a": 1}),
        ("source", 7), ("symbol", 1)))) + [s.stored()]


GOOD = '{"clientOrderId": "%s", "symbol": "ETH-USDT", "side": "BUY", "price": 1, "qty": 1, "source": "STRATEGY"}'


def scenario_http(s):
    """不合法的 HTTP 请求。"""
    sends(s, order("SELL", 1))
    found = [[f"GET {p}" if m == "GET" else f"{m} {p} {b} {k}", s.seen(s.request(m, p, b, k))] for m, p, b, k in (
        ("GET", PATH + "/99999", None, None), ("GET", PATH + "/0x1", None, None), ("GET", PATH + "/1", None, None), ("GET", PATH + "/abc", None, None), ("GET", PATH + "/-1", None, None),
        ("GET", PATH + "/99999999999999999999", None, None), ("GET", PATH, None, None), ("DELETE", PATH + "/1", None, None),
        ("GET", "/nope", None, None), ("POST", PATH, "{bad", "application/json"), ("POST", PATH, "", "application/json"),
        ("POST", PATH, "[]", "application/json"), ("POST", PATH, "null", "application/json"), ("POST", PATH, "{}", "application/json"),
        ("POST", PATH, "{}", "text/plain"), ("POST", PATH, "{}", None),
        ("POST", PATH, GOOD % "h-1" + " trailing", "application/json"), ("POST", PATH, GOOD % "h-2", "application/json; charset=utf-8"),
        ("POST", PATH, GOOD % "h-4", "APPLICATION/JSON"),
        ("POST", PATH, (GOOD % "h-5")[:-2], "application/json"), ("POST", PATH, '{"price": 7, ' + (GOOD % "h-3")[1:], "application/json"),
        ("POST", PATH, (GOOD % "h-6?").encode().replace(b"?", b"\xff"), "application/json"))]
    found.append(s.stored())
    # 有意不同的放在最后，不影响前面
    s.request("POST", PATH, GOOD % "h-\\ud800")
    return found + [[HALF, s.sql("SELECT HEX(client_order_id) FROM orders ORDER BY id DESC LIMIT 1")],
                    [TWICE, s.seen(s.request("POST", PATH, (GOOD % "h-7")[:-1] + ', "price": 7}'))]]


def scenario_unicode(s):
    """长度按什么算，单号怎样才算相同。"""
    face, mixed = "\U0001F600", "Ab" + numbers.randbytes(8).hex()
    return sends(s, *({**order("BUY", 1, 1), k: v} for k, v in (
        ("clientOrderId", face * 32), ("clientOrderId", face * 33), ("source", face * 32), ("source", face * 33), ("clientOrderId", "注" * 64),
        ("clientOrderId", "注" * 65), ("clientOrderId", mixed), ("clientOrderId", mixed.lower()), ("clientOrderId", mixed + " "),
        ("clientOrderId", "é" + mixed), ("clientOrderId", "e" + mixed), ("clientOrderId", "a\n\"b\"\\"), ("source", "<&>\u2028")))) + [s.stored()]


def scenario_duplicate(s):
    """重复的单号；Redis 的记录丢了，由数据库拦住。"""
    body = order("SELL", 1)
    found = sends(s, body, body, {**body, "price": 1})
    s.redis.delete("order:client-id:" + body["clientOrderId"])
    found += sends(s, body, body)
    s.sql("UPDATE orders SET client_order_id = 'renamed' WHERE client_order_id = %s", body["clientOrderId"])
    return found + sends(s, body) + [s.stored()]


def scenario_random(s):
    """随机下单 300 笔，价格集中，成交很多。"""
    bodies = [order(numbers.choice(("BUY", "SELL")), numbers.randint(1, 9), numbers.randint(95, 105), numbers.choice((SYMBOL, OTHER)))
              for _ in range(300)]
    return sends(s, *bodies) + [s.stored(kafka=True)]


def scenario_large(s):
    """接近 64 位上限。"""
    top = 2**63 - 1
    return sends(s, order("SELL", top, top), order("BUY", 1, top), order("BUY", top, top)) + [s.stored()]


def scenario_concurrent(s):
    """同一个单号同时来 20 次；60 笔同时下单。谁先谁后不定，所以比总数。"""
    body = order("SELL", 1)
    with ThreadPoolExecutor(20) as pool:
        same = sorted(a[0] for a in pool.map(s.post, [body] * 20))
        s.post(order("SELL", 60, 2999))
        answers = list(pool.map(s.post, [order("BUY", 1, 2999) for _ in range(60)]))
    maker = s.sql("SELECT remaining, status FROM orders WHERE qty = 60")
    return [same, sorted((a[0], a[2].get("status", "")) for a in answers), maker,
            s.sql("SELECT status, COUNT(*), CAST(SUM(remaining) AS SIGNED) FROM orders GROUP BY status ORDER BY status"),
            s.sql("SELECT COUNT(*), CAST(SUM(qty) AS SIGNED), COUNT(DISTINCT taker_order_id) FROM trades")]


@contextlib.contextmanager
def denied(s, *rules):
    """限制 Redis 的权限。连接是已经登录的，改了马上生效。"""
    s.redis.execute_command("ACL", "SETUSER", "default", *rules)
    try:
        yield
    finally:
        s.redis.execute_command("ACL", "SETUSER", "default", "+@all", "allkeys")


@contextlib.contextmanager
def without_orders(s):
    s.sql("RENAME TABLE orders TO orders_hidden")
    try:
        yield
    finally:
        s.sql("RENAME TABLE orders_hidden TO orders")


def scenario_storage_failures(s):
    """Redis、写库失败。"""
    body, other, third = order("SELL", 1), order("SELL", 1), order("SELL", 1)
    with denied(s, "-set"):
        found = sends(s, body)
    with without_orders(s):
        found += sends(s, body) + [s.seen(s.request("GET", f"{PATH}/1"))]
        with denied(s, "-del"):
            found += sends(s, other)
    # 前一个单号已经释放，后一个没有
    found += sends(s, body, other, third)
    with denied(s, "resetkeys", "~order:client-id:*"):
        found += sends(s, order("BUY", 1))      # 成交已经入库，最新价写不进去
    return found + [s.stored(kafka=True)]


def scenario_rollback(s):
    """第二笔成交写不进去，第一笔也不能留下。"""
    found = sends(s, order("SELL", 1), order("SELL", 1))
    s.sql("INSERT INTO trades (id, symbol, taker_order_id, maker_order_id, price, qty) VALUES (%s, 'taken', 0, 0, 1, 1)", s.base + 2)
    return found + sends(s, order("BUY", 2)) + [s.stored(kafka=True)]


def timed(s, body):
    start = time.time()
    answer = s.seen(s.post(body))
    return [answer, round(time.time() - start)]


def scenario_timeout(s):
    """撮合不回应。等待期间，对手方的请求已经写入了一部分成交。"""
    plain, partly = order("BUY", 1, 1), order("BUY", 2, 1)
    with ThreadPoolExecutor(2) as pool, s.env.frozen("matching"):
        first, second = pool.submit(timed, s, plain), pool.submit(timed, s, partly)
        time.sleep(2)
        s.sql("UPDATE orders SET remaining = 1, status = 'PARTIALLY_FILLED' WHERE client_order_id = %s", partly["clientOrderId"])
        answers = [first.result(), second.result()]
        # 同时到的两个请求，谁的订单号在前不定
        for a in answers:
            a[0][2] = [[k, v if k != "orderId" else "#"] for k, v in a[0][2]]
        states = s.sql("SELECT qty, remaining, status FROM orders ORDER BY qty")
    time.sleep(0.5)
    return [answers, states]


def scenario_cannot_mark(s):
    """结果未知，而且连标记都失败。"""
    s.sql("ALTER TABLE orders ADD CONSTRAINT rejected_by_test CHECK (status <> 'UNKNOWN')")
    try:
        with s.env.frozen("matching"):
            answer = timed(s, order("BUY", 1, 1))
            return [answer, s.stored()]
    finally:
        s.sql("ALTER TABLE orders DROP CONSTRAINT rejected_by_test")
        time.sleep(0.5)


SCENARIOS = {name[9:]: value for name, value in globals().items() if name.startswith("scenario_")}


def observe(s, name):
    numbers.seed(name)          # 两边的请求完全相同
    s.reset()
    return json.loads(json.dumps(SCENARIOS[name](s)))


def differences(expected, actual, where=""):
    if type(expected) is type(actual) and isinstance(expected, dict) and expected.keys() == actual.keys():
        return [d for k in expected for d in differences(expected[k], actual[k], f"{where}.{k}")]
    if isinstance(expected, list) and isinstance(actual, list) and len(expected) == len(actual):
        # [请求, 返回]：把请求写在位置里
        if len(expected) == 2 and isinstance(expected[0], str) and expected[0] == actual[0] and isinstance(expected[1], list):
            expected, actual, where = expected[1], actual[1], expected[0]
            if where in DELIBERATE:
                return [] if expected != actual else [f"{where}\n      写明了有意不同，实际相同"]
            return [] if expected == actual else [difference(where, expected, actual)]
        return [d for i, (a, b) in enumerate(zip(expected, actual)) for d in differences(a, b, f"{where}[{i}]")]
    return [] if expected == actual else [difference(where, expected, actual)]


def difference(where, expected, actual):
    return "\n      ".join([where, *(f"{side} {json.dumps(x, ensure_ascii=False)[:300]}" for side, x in (("Java  ", expected), ("伪代码", actual)))])


# ---------- 改坏 ----------

def read_sources():
    return [open(f"{SOURCES}/order-service.{x}", encoding="utf-8").read() for x in ("spec", "contract.yaml")]


def mutants(spec):
    """(行号, 说明, 改过的伪代码)。每条语句删掉一次，每个条件反过来一次，每个运算符和常量换一次。"""
    lines = spec.split("\n")
    depth = lambda i: len(lines[i]) - len(lines[i].lstrip())
    code = lambda i: lines[i].split("#")[0].strip()
    for i in range(len(lines)):
        text = code(i)
        if not text or text.startswith(("operation", "else reject", "const")):
            continue
        end = i + 1
        while end < len(lines) and (not code(end) or depth(end) > depth(i)):
            end += 1
        cut = lines[:i] + lines[end:]
        if not text.startswith(("on ", "else")):
            # 整块只有这一句时，删掉就成了空块，换成 ignore
            yield i + 1, f"删掉：{text}", "\n".join(cut)
            yield i + 1, f"换成 ignore：{text}", "\n".join(lines[:i] + [" " * depth(i) + "ignore"] + lines[end:])
        if text in ("atomic", "try"):
            # 去掉这一层，里面的照做
            inner = [x[2:] for x in lines[i + 1:end]]
            after = end
            while text == "try" and after < len(lines) and depth(after) == depth(i) and code(after).startswith("on "):
                after += 1
                while after < len(lines) and (not code(after) or depth(after) > depth(i)):
                    after += 1
            yield i + 1, f"去掉 {text} 这一层", "\n".join(lines[:i] + inner + lines[after:])
        if text.startswith("on "):
            yield i + 1, f"删掉：{text}", "\n".join(cut)
    swaps = {" == ": " != ", " <= ": " < ", " > ": " >= ", " < ": " <= ", " and ": " or ", " - ": " + ", "last(": "first(",
             " 64\n": " 63\n", ', status: "NEW" } set': " } set", " 24 hours": " 12 hours", "5 seconds": "3 seconds", " > 0": " > 1", " == 0": " == 1", "BUY | SELL": "SELL | BUY",
             'default "USER"': 'default "OTHER"', " invalid ": " notFound ", " unconfirmed ": " invalid ", "trade.price": "trade.qty",
             "remaining: qty": "remaining: price", "makerOrderId: trade.makerOrderId": "makerOrderId: orderId",
             "takerOrderId: orderId": "takerOrderId: trade.makerOrderId", "key symbol": "key source", "[symbol]": "[source]",
             "price, qty }": "price: qty, qty: price }", '"NEW"': '"OPEN"', '"FILLED"': '"DONE"', '"PARTIALLY_FILLED"': '"PART"',
             '"UNKNOWN"': '"LOST"', '"ETH-USDT"]': '"ETH-USDT", "DOGE-USDT"]', '["BTC-USDT", ': "["}
    for old, new in swaps.items():
        for m in re.finditer(re.escape(old), spec):
            number = spec.count("\n", 0, m.start()) + 1
            if "#" not in lines[number - 1][:m.start() - spec.rfind("\n", 0, m.start())]:
                yield number, f"{old.strip()} → {new.strip()}：{code(number - 1)[:90]}", spec[:m.start()] + new + spec[m.end():]
    for m in re.finditer(r'else reject \w+ "(.*?)"|reject \w+ "(.*?)"', spec):
        at = m.end() - 1
        yield spec.count("\n", 0, m.start()) + 1, f"改提示文字：{m[0][-60:]}", spec[:at] + "!" + spec[at:]


def contract_mutants(contract):
    """契约里的每个值改一次，每个列表项去掉一次。"""
    for m in re.finditer(r"(: |\[|, )([^\s{}\[\],:\"#][^{}\[\],:\"#\n]*|\"[^\"]*\")(?=[\s,}\]]|$)", contract):
        line = contract.count("\n", 0, m.start(2)) + 1
        if "#" in contract.split("\n")[line - 1]:
            continue
        value = m[2].rstrip()
        new = str(int(value) + 1) if value.isdigit() else value[:-1] + 'x"' if value.endswith('"') else value + "x"
        yield line, f"契约 {value} → {new}", contract[:m.start(2)] + new + contract[m.start(2) + len(value):]


JAVA = ("OrderController", "OrderService", "OrderRepository", "OrderUnconfirmedException")
# 不属于业务，伪代码里没有写：日志、排错信息、线程中断
TECHNICAL = re.compile(r"LOG\b|addSuppressed|[iI]nterrupt|super\(")


def java_mutants():
    """(类名, 行号, 说明, 改过的源代码, 要不要重启)。每条语句删掉一次，每个判断固定成是和否，每个文字和数字改一次，加上规则验证用的改法。"""
    from checks import AUTO, RULES
    loader = importlib.util.spec_from_file_location("verify_rules", f"{HERE}/verify-rules.py")
    rules = importlib.util.module_from_spec(loader)
    loader.loader.exec_module(rules)
    import environment
    texts = {name: open(environment.source_of(name), encoding="utf-8").read() for name in JAVA}
    for name, rule in rules.load_rules().items():
        if rule.source in texts:
            for _, declared, restart in RULES[name]:
                for line, old, new, _, text in rules.mutations(rule, declared, texts[rule.source]):
                    yield rule.source, line, f"{old} → {new}", text, restart
    for name, text in texts.items():
        body = text.index("{", text.index(f"class {name}"))
        for kind, pattern in (("语句", r"(?m)^ {8,}(?:throw |[a-z][\w.]*(?:\([^;{}]*\)|\.)[\w.]*\()[^;{}]*;"), ("判断", r"(?m)^ *if \((.*(?:\n.*)?)\) \{$"),
                              ("文字", r'"(?:[^"\\\n]|\\.)*"'), ("数字", r"(?<![\w.])\d+(?![\w.])")):
            for m in re.finditer(pattern, text):
                line = text.count("\n", 0, m.start()) + 1
                comment = re.match(r"\s*(//|\*|/\*)", text[text.rfind("\n", 0, m.start()) + 1:])
                if m.start() < body or comment:
                    continue
                short = " ".join(m[0].split())
                if kind == "判断":
                    for value in ("true", "false"):
                        yield name, line, f"{short} → {value}", text[:m.start(1)] + value + text[m.end(1):], False
                else:
                    new = {"语句": ";", "文字": m[0][:-1] + 'x"', "数字": str(int(m[0]) + 1) if kind == "数字" else ""}[kind]
                    yield name, line, f"{short} → {new}", text[:m.start()] + new + text[m.end():], "@" in text[text.rfind("\n", 0, m.start()):m.start()]


def source_line(name, line):
    import environment
    return open(environment.source_of(name), encoding="utf-8").read().split("\n")[line - 1]


# 用请求比对不到的，写明为什么
EQUIVALENT = {
    "OrderService:140 ": "消息转成 JSON 失败只有注入故障才会发生，用请求比对不到",
}


def observed(s, expected, names=()):
    """发现不同的那组请求，没有时为空。"""
    for name in names or sorted(expected, key=ORDER.index):
        try:
            if differences(expected[name], observe(s, name)):
                return name
        except (KeyError, IndexError, TypeError, ValueError):
            return name     # 返回的内容不完整，没法继续
    return ""


# 快的先跑，大部分第一两组就能发现
ORDER = ("basic", "fields", "duplicate", "storage_failures", "rollback", "unicode", "types", "http", "large", "concurrent", "timeout",
         "cannot_mark", "random")


class Tally:
    def __init__(self, side):
        self.side, self.counts, self.missed = side, collections.Counter(), []

    def add(self, what, result, found=""):
        if not result:
            reason = next((r for k, r in EQUIVALENT.items() if k in what), None)
            result = "比对不到，原因已写明" if reason else "没有发现"
            found = reason or ""
            if not reason:
                self.missed.append(what)
        self.counts[result] += 1
        print(f"  [{self.side}] {result}{f'（{found}）' if found else ''}  {what}", flush=True)

    def finish(self):
        print(f"改坏{'伪代码和契约' if self.side == 'go' else ' Java'} {sum(self.counts.values())} 处："
              + "，".join(f"{k} {v}" for k, v in self.counts.items()) + "".join(f"\n    没有发现：{x}" for x in self.missed), flush=True)
        return self.missed


def restored(s, expected, found):
    """恢复以后，同一组请求必须又一样，这样才说明刚才的不同是改坏引起的。"""
    if found and observed(s, expected, [found]):
        sys.exit(f"恢复以后 {found} 仍然不同，结果不可信")


def mutate_go(s, expected, only):
    spec, contract = read_sources()
    tally = Tally("go")
    everything = [(*m[:2], (m[2], contract)) for m in mutants(spec)] + [(*m[:2], (spec, m[2])) for m in contract_mutants(contract)]
    for line, what, changed in everything:
        what = f"{line} 行 {what}"
        if changed == (spec, contract) or only not in what:
            continue
        if problem := s.program(*changed):
            tally.add(what, "启动检查发现", str(problem).strip())
        else:
            found = observed(s, expected)
            s.program(spec, contract)
            tally.add(what, found and "比对发现", found)
            restored(s, expected, found)
    return tally.finish()


def mutate_java(s, expected, only):
    tally = Tally("java")
    seen, kept = set(), {}
    for name, line, what, text, restart in java_mutants():
        what = f"{name}:{line} {what}"
        if text in seen or only not in what:
            continue
        seen.add(text)
        if TECHNICAL.search(what + source_line(name, line)):
            tally.add(what, "不属于业务，没有改")
        else:
            kept[str(len(kept))] = (name, text, what, restart)
    with contextlib.suppress(RuntimeError):
        # 有的改动编译不过，不影响其他的
        s.env.compile_all({key: (name, text) for key, (name, text, *_) in kept.items()})
    for key, (_, _, what, restart) in kept.items():
        classes = s.env.compiled(key)
        if not classes:
            tally.add(what, "编译不通过")
            continue
        before = s.env.originals(classes)
        try:
            s.env.load("order-service", classes, restart)
            found = observed(s, expected)
        finally:
            s.env.load("order-service", before, restart)
        tally.add(what, found and "比对发现", found)
        restored(s, expected, found)
    return tally.finish()


# ---------- 主程序 ----------

def worker(side, task, names):
    s = Side(side)
    if task == "up":
        return s.up()
    if task == "down":
        return s.env.down()
    s.connect()
    if side == "go" and (problem := s.program(*read_sources())):
        sys.exit(f"伪代码有错：{problem}")
    if task == "mutate":
        # 一边改坏，另一边的结果不变，用来对照
        with open(f"{WORK}/{'java' if side == 'go' else 'go'}.json", encoding="utf-8") as file:
            expected = json.load(file)
        sys.exit(1 if (mutate_go if side == "go" else mutate_java)(s, expected, names[0]) else 0)
    found = {}
    for name in names:
        start = time.time()
        found[name] = observe(s, name)
        print(f"  {side} {name} {time.time() - start:.1f} 秒", file=sys.stderr)
    with open(f"{WORK}/{side}.json", "w", encoding="utf-8") as file:
        json.dump(found, file, ensure_ascii=False, indent=1)
    if side == "go":
        lines = s.lines()
        with open(f"{WORK}/lines.json", "w") as file:
            json.dump(lines, file)


def both(task, names=(), check=True):
    running = [subprocess.Popen([sys.executable, os.path.abspath(__file__), "--worker", side, task, *names]) for side in SIDES]
    codes = [p.wait() for p in running]
    if check and any(codes):
        sys.exit(f"{task} 失败")
    return codes


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenarios", nargs="*", help=f"只跑这些：{' '.join(SCENARIOS)}")
    parser.add_argument("--mutate", action="store_true")
    parser.add_argument("--only", default="", help=argparse.SUPPRESS)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--worker", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.worker:
        return worker(options.worker[0], options.worker[1], options.worker[2:])
    names = options.scenarios or list(SCENARIOS)
    if not os.path.isdir(f"{WORK}/deps"):
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--target", f"{WORK}/deps", "PyMySQL", "cryptography", "redis", "kafka-python"], check=True)
    both("up")
    both("run", names)
    java, go = (json.load(open(f"{WORK}/{side}.json", encoding="utf-8")) for side in SIDES)
    failed = 0
    for name in names:
        found = differences(java[name], go[name])
        failed += bool(found)
        print(f"{'FAIL' if found else 'PASS'}  {name}：{(SCENARIOS[name].__doc__ or '').strip()}" + "".join(f"\n    {d}" for d in found))
    lines = json.load(open(f"{WORK}/lines.json"))
    unused = [n for n in lines["all"] if str(n) not in lines["ran"]]
    print(f"伪代码 {len(lines['all'])} 行语句，执行过 {len(lines['all']) - len(unused)} 行" + (f"，没有执行：{unused}" if unused else ""))
    if options.mutate and not failed:
        failed += sum(both("mutate", [options.only], check=False))
    if not options.keep:
        both("down")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
