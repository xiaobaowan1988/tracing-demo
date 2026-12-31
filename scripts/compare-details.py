#!/usr/bin/env python3
"""核对“执行过程”有没有漏：JaCoCo 认定执行过的每条语句、每个判断结果，在 trace 里都要找得到。

  coverage.py on；coverage.py report --reset；记下时间；跑测试；coverage.py report；然后
  compare-details.py 开始时间 [结束时间]      时间是 date +%s 的输出

JaCoCo 统计整个进程，trace 只包含请求。没有 trace 的后台线程和启停过程会列在最后，要人工确认它们确实不属于任何请求。
"""
import importlib.util
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from collections import defaultdict

import coverage

spec = importlib.util.spec_from_file_location(
    "orders", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
SERVICES = ("order-service", "strategy-gateway", "matching-engine", "strategy-engine")
TRACES = """query ($c: TraceQueryCondition) { data: queryTraces(condition: $c) { traces { spans {
  traceId segmentId spanId tags { key value } } } } }"""
# 所有取到的 span，用来比对回报
SPANS = {}
SERVICE = """query { services: listServices(layer: "GENERAL") { id name } }"""
DECLARATION = re.compile(r"(@.* )?((public|protected|private|static|final|abstract|sealed|non-sealed) )*"
                         r"(class|record|enum|interface) \w.*")
STEP = re.compile(r"( *)(\d+)  (.*)")


def statements(lines):
    """与插件的 Source 相同的划分：行号 -> (语句第一行, 语句)。"""
    result, start, text = {}, 1, ""
    pending = []
    for number, line in enumerate(lines, 1):
        line = re.sub(r'(^|\s+)//[^"]*$', "", line.strip())
        comment = line.startswith(("/*", "*"))
        start = number if not text else start
        pending.append(number)
        text += "" if comment else (" " if text else "") + line
        header = re.match(r"(} )?(else )?(if|for|while) ?\(", text) and text.count("(") == text.count(")")
        if comment or not line or line[-1] in "{};:" or header:
            result.update({n: (start, text) for n in pending})
            pending, text = [], ""
    return result


def query(text, variables=None):
    return t.APM.post(t.APM.OAP, {"query": text, "variables": variables or {}})["data"]


def recorded(service_id, start, end):
    """trace 里记录到的：{(类文件, 语句第一行): {判断结果的序列}}，以及 span 数。"""
    spans = {}
    for minute in range(start // 60, end // 60 + 1):
        window = time.strftime("%Y-%m-%d %H%M", time.gmtime(minute * 60))
        for page in range(1, 100):
            found = query(TRACES, {"c": {"serviceId": service_id, "traceState": "ALL", "queryOrder": "BY_START_TIME",
                                         "queryDuration": {"start": window, "end": window, "step": "MINUTE"},
                                         "paging": {"pageNum": page, "pageSize": 20}}})["data"]["traces"]
            spans.update({(s["segmentId"], s["spanId"]): s for trace in found for s in trace["spans"]})
            if len(found) < 20:
                break
    seen, truncated = defaultdict(set), 0
    SPANS.update(spans)
    for span in spans.values():
        for tag in span["tags"]:
            if tag["key"] == "detail":
                truncated += "后面的省略）" in tag["value"]
                parse(tag["value"], seen)
    return seen, len({s["traceId"] for s in spans.values()}), truncated


def replies(spans):
    """引擎的执行过程是旁路重放得到的，与业务服务真正收到的回报比对：(比对了几条, [不一致的])。

    同一次请求可能因为超时重试过，所以只要求每个收到的回报都能在重放结果里找到。
    """
    traces = defaultdict(lambda: (set(), set(), set()))
    for span in spans:
        tags = {tag["key"]: tag["value"] for tag in span["tags"]}
        reports, signals, replayed = traces[span["traceId"]]
        if "order.report" in tags:
            reports.add(tags["order.report"])
        if "reply" in tags:
            replayed.add(tags["reply"])
        # 策略服务没有把回报整条写进 span，从它的执行过程里取
        signals.update(re.findall(r"long qty = reply\.getLong\(Signal\.QTY\);   → qty = (\d+)", tags.get("detail", "")))
        for side, price, qty in re.findall(r"placeOrder\(tradeId=\d+, symbol=\S+, side=(\w+), price=(\d+), qty=(\d+)",
                                           tags.get("detail", "")):
            signals.add(f"side={side}, price={price}, qty={qty}")
    count, wrong = 0, []
    for trace, (reports, signals, replayed) in traces.items():
        count += len(reports) + len(signals)
        quantities = [r for r in replayed if r.startswith("Signal{")]
        wrong += [f"{trace} {report}" for report in reports - replayed]
        wrong += [f"{trace} 信号 {signal}" for signal in signals
                  if not any(r.endswith(f"qty={signal}}}" if signal.isdigit() else signal + "}") for r in quantities)]
    return count, wrong


def parse(detail, seen):
    owners = []  # [(缩进, 类文件)]
    for line in detail.splitlines():
        step = STEP.fullmatch(line)
        indent = len(line) - len(line.lstrip())
        if step:
            while owners and owners[-1][0] >= indent:
                owners.pop()
            if owners:
                verdict = re.search(r"   → (?:依次判断：)?([是否](?:、[是否])*)(?:   （.*）)?$", line)
                seen[owners[-1][1], int(step[2])].add(verdict[1].replace("、", "") if verdict else "")
        else:
            while owners and owners[-1][0] >= indent:
                owners.pop()
            owner = re.match(r"(?:new )?(\w+)[.( ]", line.strip())
            if owner:
                owners.append((indent, owner[1]))


def condition(statement):
    """取出 if、while、return 里的条件，拆成 && 和 || 的树；叶子是 (第几个条件,)。"""
    match = re.fullmatch(r"(?:\} )?(?:else )?(?:if|while) ?\((.*)\).*|return (.*);", statement)
    if not match:
        return None
    leaves = []

    def tree(text):
        text = text.strip()
        for operator in ("||", "&&"):
            parts, depth, quoted, begin = [], 0, False, 0
            for i, c in enumerate(text):
                quoted ^= c == '"' and text[i - 1] != "\\"
                depth += 0 if quoted else (c == "(") - (c == ")")
                if not quoted and depth == 0 and text.startswith(operator, i):
                    parts.append(text[begin:i])
                    begin = i + 2
            if parts:
                return operator, [tree(part) for part in (*parts, text[begin:])]
        if text.startswith("(") and text.endswith(")") and re.search(r"&&|\|\|", text):
            return tree(text[1:-1])
        leaves.append(text)
        return (len(leaves),)
    return tree(match[1] or match[2])


def evaluate(node, results, outcomes):
    """按短路规则走一遍，把依次得到的结果归到各个条件。"""
    if len(node) == 1:
        result = next(results)
        outcomes.add((node[0], result))
        return result == "是"
    for part in node[1]:
        if evaluate(part, results, outcomes) == (node[0] == "||"):
            return node[0] == "||"
    return node[0] == "&&"


def outcomes_of(statement, verdicts):
    tree, outcomes = condition(statement), set()
    try:
        for sequence in verdicts:
            if sequence:
                results = iter(sequence)
                evaluate(tree, results, outcomes)
                if next(results, None):
                    raise ValueError
        return outcomes
    except (TypeError, ValueError, StopIteration):
        if " ? " in statement:
            # 三元运算后面判断的是哪个条件，取决于前面的结果
            return {(sequence[:i], v) for sequence in verdicts for i, v in enumerate(sequence)}
        # 不是单纯的条件，如 for：按先后次序区分
        return {(i, v) for sequence in verdicts for i, v in enumerate(sequence)}


def main():
    start = int(sys.argv[1])
    end = int(sys.argv[2]) if len(sys.argv) > 2 else int(time.time())
    t.APM = t.load_apm_verify()
    ids = {s["name"]: s["id"] for s in query(SERVICE)["services"]}
    seen = defaultdict(set)
    for service in SERVICES:
        found, count, truncated = recorded(ids[service], start, end)
        print(f"{service}：{count} 条 trace，{truncated} 个 span 的执行过程因为太长被截断")
        for key, verdicts in found.items():
            seen[key] |= verdicts
    missing, wrong, matched, branches = [], [], 0, 0
    for name in (*SERVICES, "common"):
        for package in ET.parse(os.path.join(coverage.WORK, name, "report.xml")).getroot().iter("package"):
            for file in package.findall("sourcefile"):
                type_name = file.get("name")[:-5]
                path = next((p for p in (os.path.join(os.environ["APM_DEMO"], m, "src/main/java", package.get("name"),
                                                      file.get("name")) for m in ("common", *SERVICES))
                             if os.path.exists(p)), None)
                lines = statements(open(path, encoding="utf-8").read().splitlines()) if path else {}
                covered = defaultdict(int)
                for line in file.findall("line"):
                    if line.get("ci") != "0" and int(line.get("nr")) in lines:
                        covered[lines[int(line.get("nr"))]] += int(line.get("cb"))
                for (first, text), count in sorted(covered.items()):
                    if text == "}" or DECLARATION.fullmatch(text):
                        continue
                    verdicts = seen.get((type_name, first))
                    if verdicts is None:
                        missing.append(f"{type_name}:{first}  {text[:110]}")
                        continue
                    matched += 1
                    outcomes = outcomes_of(text, verdicts)
                    branches += min(count, len(outcomes))
                    if len(outcomes) < count and not text.startswith("try"):
                        wrong.append(f"{type_name}:{first}  JaCoCo 走过 {count} 个分支，trace 里 {len(outcomes)} 种结果 "
                                     f"{sorted(verdicts)}  {text[:90]}")
    compared, different = replies(SPANS.values())
    print(f"\n引擎回报：重放与真实的比对了 {compared} 条，不一致 {len(different)} 条", *different[:20], sep="\n  ")
    print(f"\n语句：JaCoCo 执行过 {matched + len(missing)} 条，trace 里有 {matched} 条\n分支：trace 里核对上 {branches} 个")
    print("\n分支对不上的语句：", *(wrong or ["无"]), sep="\n  ")
    print("\ntrace 里没有的语句：", *(missing or ["无"]), sep="\n  ")
    sys.exit(bool(wrong or missing or different))


if __name__ == "__main__":
    main()
