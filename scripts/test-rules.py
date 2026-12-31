#!/usr/bin/env python3
"""核对 span 的 rules 标签：用到了哪些业务规则、用什么数、结论是什么。

  test-rules.py                          用真实订单触发，与接口返回和数据库里的结果比对
  test-rules.py --triggered 开始 [结束]   统计这段时间的真实 trace 里，哪些规则、哪种结论从来没有出现过

时间是 date +%s 的输出。只用于测试环境，在集群节点上用 root 运行，会用 ETH-USDT 下单，不注入故障也不重启服务。
"""
import glob
import importlib.util
import os
import random
import re
import sys
import time
import uuid

spec = importlib.util.spec_from_file_location(
    "details", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-details.py"))
d = importlib.util.module_from_spec(spec)
spec.loader.exec_module(d)
t, e, PRICE = d.t, d.e, d.PRICE
PLACE, SUBMIT = "OrderService.place", t.API


def rules_of(trace, method, timeout=40):
    """这条 trace 里 method 的 rules，去掉规则名称：[(编号, 结论)]。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for span in t.APM.query_spans(trace):
            tags = {tag["key"]: tag["value"] for tag in span["tags"]}
            if span["endpointName"] == method and "rules" in tags:
                return [(line.split()[1], line.split("：", 1)[1]) for line in tags["rules"].splitlines()]
        time.sleep(1)
    return []


def check_rules(name, trace, method, wanted):
    """wanted 里的都要出现，先后一致，中间不能多出同一编号的。"""
    ids = {rule for rule, _ in wanted}
    t.check(name, [line for line in rules_of(trace, method) if line[0] in ids], wanted)


def new():
    return str(uuid.uuid4())


def matching():
    first, second, third = t.place("SELL", 1), t.place("SELL", 1), t.place("SELL", 5, PRICE + 1)
    taker = t.place("BUY", 4, PRICE + 1, trace=(trace := new()))
    t.check("真实成交", [(x["makerOrderId"], x["price"], x["qty"]) for x in taker["trades"]],
            [(first["orderId"], PRICE, 1), (second["orderId"], PRICE, 1), (third["orderId"], PRICE + 1, 2)])
    order = lambda x, qty: f"轮到最早的挂单 Resting{{orderId={x['orderId']}, qty={qty}}}"
    check_rules("撮合：价格优先、时间优先、按挂单价成交，每一步的数都对", trace, d.MATCHING, [
        ("M1", "买单，从卖盘最低价开始吃"), ("M2", "继续，还剩 4"),
        ("M3", f"可以成交。对手价 {PRICE}，限价 {PRICE + 1}"),
        ("M4", order(first, 1)), ("M5", "成交 1"),
        ("M6", f"成交价 {PRICE}，数量 1，挂单方剩余 0，吃单方剩余 3"), ("M7", "挂单吃完了，移出"),
        ("M4", order(second, 1)), ("M5", "成交 1"),
        ("M6", f"成交价 {PRICE}，数量 1，挂单方剩余 0，吃单方剩余 2"), ("M7", "挂单吃完了，移出"),
        ("M8", "这一档已吃空，删除"), ("M2", "继续，还剩 2"),
        ("M3", f"可以成交。对手价 {PRICE + 1}，限价 {PRICE + 1}"),
        ("M4", order(third, 5)), ("M5", "成交 2"),
        ("M6", f"成交价 {PRICE + 1}，数量 2，挂单方剩余 3，吃单方剩余 0"),
        ("M7", "挂单还剩 3，留在原来的位置，不损失时间优先"), ("M8", "这一档还有挂单，保留"),
        ("M2", "停止，还剩 0"), ("M9", "全部成交，不挂单"),
        ("M21", f"订单 {taker['orderId']} 撮合完成，剩余 0"), ("M22", "共 3 笔成交，剩余 0")])
    check_rules("下单：有成交", trace, PLACE, [
        ("O21", f"订单已落库，订单号 {taker['orderId']}"), ("O22", "收到撮合结果"),
        ("O24", "有成交，更新最新价并发消息"), ("O25", f"更新 {t.SYMBOL} 的最新价"), ("O26", "逐笔发送")])
    check_rules("下单：订单状态", trace, "OrderService.decode", [("O36", "下单 4，剩余 0，状态 FILLED")])
    check_rules("下单：每笔成交扣减双方", trace, "OrderRepository.applyExecution", [
        line for x in taker["trades"] for line in (
            ("O53", f"挂单方订单 {x['makerOrderId']} 减少 {x['qty']}"), ("O54", f"吃单方订单 {taker['orderId']} 减少 {x['qty']}"))])
    low = t.place("BUY", 2, PRICE - 1, trace=(trace := new()))
    check_rules("撮合：价格不符，挂单", trace, d.MATCHING, [
        ("M3", f"停止。对手价 {PRICE + 1} 超出了限价 {PRICE - 1}"), ("M9", f"剩余 2 按限价 {PRICE - 1} 挂单"),
        ("M10", f"挂到买盘，订单 {low['orderId']}，价格 {PRICE - 1}，数量 2"), ("M22", "共 0 笔成交，剩余 2")])
    check_rules("下单：没有成交", trace, PLACE, [("O24", "没有成交，不更新最新价也不发消息")])
    t.drain()


def random_orders(count=30):
    """规则里写的成交，逐笔与接口返回的一致；订单剩余与数据库一致。"""
    placed = []
    for _ in range(count):
        side, qty = random.choice(("BUY", "SELL")), random.randint(1, 6)
        placed.append((trace := new(), qty, t.place(side, qty, PRICE + random.randint(-2, 2), trace=trace)))
    wrong, trades = [], 0
    for trace, qty, result in placed:
        lines = rules_of(trace, d.MATCHING)
        said = [tuple(map(int, re.match(r"成交价 (\d+)，数量 (\d+)", text).groups())) for rule, text in lines if rule == "M6"]
        real = [(x["price"], x["qty"]) for x in result["trades"]]
        trades += len(real)
        rested = [text for rule, text in lines if rule == "M9"]
        expected = f"剩余 {result['remaining']} 按限价" if result["remaining"] else "全部成交"
        if said != real or not rested or not rested[0].startswith(expected):
            wrong.append((trace, said, real, rested))
    t.check(f"随机 {count} 笔订单、{trades} 笔成交，规则里写的与接口返回的一致", (wrong, trades > 0), ([], True))
    t.drain()


def rejected():
    trace = new()
    body = t.request("SELL", 0)
    status, _ = t.http("POST", body=body, trace=trace)
    lines = rules_of(trace, SUBMIT)
    t.check("数量为 0：拒绝", (status, [line[0] for line in lines], lines[1][1].startswith("参数不对，拒绝：") if len(lines) > 1 else lines),
            (400, ["O1", "O2", "O7"], True))
    body = t.request("SELL", 1, PRICE * 2)
    del body["source"]
    t.check("没有传来源", t.http("POST", body=body, trace=(trace := new()))[0], 200)
    check_rules("没有传来源：按普通用户处理", trace, SUBMIT, [("O1", "没有传，按 USER 处理")])
    t.check("重复下单", t.http("POST", body=body, trace=(trace := new()))[0], 400)
    check_rules("重复下单：拦在 Redis，不落库也不撮合", trace, PLACE,
                [("O20", "Redis 里已经有这个单号，拒绝")])
    t.check("  后面的规则没有执行", [r for r, _ in rules_of(trace, PLACE) if r in ("O21", "O22", "O24")], [])
    body = {**t.request("SELL", 1), "symbol": "DOGE-USDT"}
    t.check("不支持的交易对", t.http("POST", body=body, trace=(trace := new()))[0], 400)
    check_rules("不支持的交易对", trace, PLACE, [("C1", "不支持 DOGE-USDT，拒绝")])
    t.check("  后面的规则没有执行", [r for r, _ in rules_of(trace, PLACE)], ["C1"])
    t.check("查询不存在的订单", t.http("GET", "/999999999", trace=(trace := new()))[0], 404)
    lines = rules_of(trace, "OrderRepository.find") + rules_of(trace, "GET:/api/orders/{id}")
    t.check("  没有查到，不能说查到了", [line for line in lines if line[0] in ("O56", "O8")],
            [("O56", "没有完成，抛出了异常"), ("O8", "返回 404")])
    t.drain()


def strategy():
    average = e.Average()
    ema = average.now()
    price = ema + 2 * average.threshold()
    trade = e.trade(price, 2, trace=(trace := new()))
    deviation = price - ema
    after = ema + e.truncated(deviation, 8)
    check_rules("策略：每一步的数都对", trace, d.STRATEGY, [
        ("S1", f"第一次收到成交 {trade}，开始计算"), ("S2", f"成交价 {price}，均线 {ema}，偏离 {deviation}"),
        ("S3", f"均线从 {ema} 更新为 {after}"),
        ("S4", f"触发。偏离 {deviation}，均线 {ema}，比较 {deviation * 100} ≥ {ema}"),
        ("S5", "下单数量 2"), ("S6", f"高于均线，方向为卖，价格 {price}"),
        ("S7", f"Result[side=SELL, price={price}, qty=2]")])
    t.check("  策略真的按这个下了单", e.strategy_order(trade, 30), [("SELL", str(price), "2", "STRATEGY")])
    check_rules("策略服务：有信号，下单", trace, "TradeListener.onTrade",
                [("G2", "是实时成交，继续"), ("G4", "有信号，数量 2，下单")])
    e.settle()
    e.cancel_out(trade)
    e.settle()
    e.trade(average.now() * 2, source="STRATEGY", trace=(trace := new()))
    lines = dict(rules_of(trace, d.STRATEGY))
    t.check("策略：自己的成交不触发", (lines.get("S4", "").endswith("来自策略：true"), lines.get("S5")),
            (True, "没有触发，数量为 0，网关不会下单"))
    check_rules("策略服务：没有信号，不下单", trace, "TradeListener.onTrade", [("G4", "没有信号，不下单")])
    e.settle()


def triggered(start, end):
    """规则文件里的每种结论，与真实 trace 里的 rules 对照。"""
    pattern = os.path.join(os.environ["APM_DEMO"], "tracing/business-source/src/main/resources/**/*.rules")
    wanted, names = {}, {}
    for path in glob.glob(pattern, recursive=True):
        rule = None
        for line in open(path, encoding="utf-8"):
            header = re.match(r"\[(\S+?)(?: (\S+))?\] ?(.*)", line)
            result = re.match(r"(是|否|显示)：(.*)", line)
            if header:
                rule = header[2]
                names[rule] = f"{header[1]} {rule} {header[3]}"
                if rule:
                    wanted[rule] = {}
            elif rule and result:
                text = re.sub(r"\\\{[^{}]+\\\}", "(.*)", re.escape(result[2]))
                wanted[rule][result[1]] = (re.compile(text, re.S), result[2])
    ids = {s["name"]: s["id"] for s in d.compare.query(d.compare.SERVICE)["services"]}
    for service in d.compare.SERVICES:
        d.compare.recorded(ids[service], start, end)
    seen, count, unknown = set(), {}, []
    for span in d.compare.SPANS.values():
        for tag in span["tags"]:
            if tag["key"] == "rules":
                for line in tag["value"].splitlines():
                    parts = line.split(" ", 2)
                    if len(parts) < 3 or parts[1] not in wanted:
                        unknown.append(line)
                        continue
                    rule, text = parts[1], line.split("：", 1)[1]
                    count[rule] = count.get(rule, 0) + 1
                    found = {k: match for k, (regex, _) in wanted[rule].items() if (match := regex.fullmatch(text))}
                    seen |= {(rule, k) for k in found}
                    # 取不到值时插件写成问号
                    if not found and text != "没有完成，抛出了异常" and "走法与上面的相同" not in text and not text.endswith("...") \
                            or any("?" in match.groups() for match in found.values()):
                        unknown.append(line)
    total = sum(len(results) for results in wanted.values())
    print(f"{len(d.compare.SPANS)} 个 span，规则和动作共 {len(wanted)} 个、{total} 种结论，出现过 {len(count)} 个、{len(seen)} 种")
    print("\n从来没有出现过：")
    for rule, results in wanted.items():
        if not results:
            print(f"  {names[rule]}：没有在请求里执行的语句（启动时的配置）")
        for key, (_, text) in results.items():
            if (rule, key) not in seen:
                print(f"  {names[rule]} → {text}")
    print(f"\n看不懂的 {len(unknown)} 行", *sorted(set(unknown))[:10], sep="\n  ")


def main():
    t.APM = d.compare.t.APM = t.load_apm_verify()
    if "--triggered" in sys.argv:
        times = [int(a) for a in sys.argv[sys.argv.index("--triggered") + 1:]]
        return triggered(times[0], times[1] if len(times) > 1 else int(time.time()))
    t.BASE = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders"
    t.wait_until_matching()
    t.drain()
    matching()
    random_orders()
    rejected()
    strategy()
    sys.exit(1 if t.failures else 0)


if __name__ == "__main__":
    main()
