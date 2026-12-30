#!/usr/bin/env python3
"""旁路重放引擎日志（TAILER_REPLAY_ENGINE）时遇到故障，之后的执行过程和回报仍然正确。

重放必须从日志开头起一条不多、一条不少，否则订单簿就错了，所以重点核对故障之后重放得到的回报。
只用于测试环境，在集群节点上用 root 运行，用 ETH-USDT 下单。会重建旁路程序和 strategy-0，并短暂冻结 OAP。
"""
import importlib.util
import os
import sys
import time
import uuid


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(os.path.dirname(os.path.abspath(__file__)), file))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


d = load("details", "test-details.py")
t, e, compare = d.t, d.e, d.compare


def orders(count):
    """交替挂单和吃单，成交结果取决于之前的全部订单。返回每笔的 trace。"""
    traces = []
    for i in range(count):
        t.place("SELL" if i % 3 else "BUY", i % 4 + 1, t.PRICE + i % 2, trace=(trace := str(uuid.uuid4())))
        traces.append(trace)
    return traces


def replayed(traces, endpoint=d.MATCHING, timeout=90):
    """等引擎的 span 到齐，返回 (每条 trace 的引擎 span 数, 与真实回报不一致的)。"""
    def spans():
        return [{**span, "traceId": trace} for trace in traces for span in t.APM.query_spans(trace)]

    def counts():
        return [sum(s["traceId"] == trace and s["endpointName"] == endpoint
                    and any(tag["key"] == "detail" and "onSessionMessage" in tag["value"] for tag in s["tags"]) for s in found)
                for trace in traces]
    deadline = time.time() + timeout
    while not all(counts() if (found := spans()) else [0]) and time.time() < deadline:
        time.sleep(2)
    return counts(), compare.replies(found)[1]


def pid_of(pod, command):
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/root/etc/hostname") as host, open(f"/proc/{pid}/cmdline") as line:
                if host.read().strip() == pod and command in line.read():
                    return int(pid)
        except OSError:
            pass
    sys.exit(f"没有找到 {pod} 的进程，要在集群节点上用 root 运行")


def tailer_log(name):
    return t.kubectl("logs", f"deploy/{name}-tailer")


def test_tailer_restart():
    print("旁路程序停机期间照常下单，之后重建：")
    before = orders(6)
    t.check("对照：停机前", replayed(before), ([1] * 6, []))
    t.kubectl("scale", "deploy/matching-tailer", "--replicas=0")
    try:
        t.kubectl("wait", "--for=delete", "pod", "-l", "app=matching-tailer", "--timeout=60s")
        during = orders(9)
    finally:
        t.kubectl("scale", "deploy/matching-tailer", "--replicas=1")
    t.kubectl("rollout", "status", "deploy/matching-tailer", "--timeout=120s")
    t.check("停机期间的订单补上了，每笔一个 span，回报与真实的一致", replayed(during), ([1] * 9, []))
    t.check("停机前的没有重复上报", replayed(before), ([1] * 6, []))
    t.check("从断点继续，没有从头上报", "no checkpoint" in tailer_log("matching"), False)


def test_oap_frozen():
    print("SkyWalking 卡住约 15 秒（冻结 OAP 进程）：")
    pod = [p for p in t.kubectl("-n", "skywalking", "get", "pods", "-o", "name").split() if "oap" in p][0].split("/")[1]
    before = tailer_log("matching").count("report failed")
    with t.frozen([pid_of(pod, "java")]):
        during = orders(9)
        time.sleep(14)
    counts, different = replayed(during)
    t.check("上报失败过", tailer_log("matching").count("report failed") > before, True)
    # 超时的请求可能已经送到，所以允许重复上报；引擎绝不能重复执行
    t.check("恢复后补上，回报与真实的一致", (all(counts), different), (True, []))
    t.check("之后的也一致", replayed(orders(6)), ([1] * 6, []))


def test_log_replaced():
    print("策略引擎换了一份日志（它没有持久卷，删掉 Pod 日志就没了）：")
    e.settle()
    t.kubectl("delete", "pod", "strategy-0")
    t.kubectl("wait", "--for=condition=Ready", "pod/strategy-0", "--timeout=120s")
    # 新引擎没有均线，第一笔成交价就是均线；如果旁路程序还留着旧状态，这里会触发
    price = t.PRICE * 3
    trade = e.trade(price, trace=(trace := str(uuid.uuid4())))
    t.check("策略收到了成交", bool(t.tick(trade, 120)), True)
    t.check("从新日志的开头重放，回报与真实的一致", replayed([trace], d.STRATEGY), ([1], []))
    text = " ".join(detail for detail, _ in d.details(trace, d.STRATEGY))
    t.check("新引擎的状态是空的", (f"→ ema = {price}\n" in text, "deviation = 0" in text), (True, True))
    t.check("旁路程序发现了", "was replaced" in tailer_log("strategy"), True)


def main():
    t.BASE = f"http://{t.cluster_ip(t.NAMESPACE, 'order-service')}:8081/api/orders"
    t.APM = t.load_apm_verify()
    t.wait_until_matching()
    t.drain()
    for test in (test_tailer_restart, test_oap_frozen, test_log_replaced):
        if len(sys.argv) < 2 or test.__name__[5:] in sys.argv[1:]:
            # 前一个场景会留下挂单
            t.drain()
            test()
    t.drain()
    sys.exit(1 if t.failures else 0)


if __name__ == "__main__":
    main()
