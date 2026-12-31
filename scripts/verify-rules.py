#!/usr/bin/env python3
"""自动验证业务规则：规则写的，代码真的这么做吗。不需要人确认。只用于测试环境，在集群节点上用 root 运行。

  verify-rules.py                 验证全部规则，把结果写进 apm-demo
  verify-rules.py M3 O20 ...      只验证这些
  verify-rules.py --changed       只验证没有验证过的，以及上次验证之后规则或代码改过的
      --check-only                只核对，不改坏代码，也不写结果
      --lanes 2                   同时跑几条泳道，各用一个命名空间。4 核的机器 2 条，再多 CPU 会占满，影响计时
      --keep                      结束后保留环境，下次不用重新部署

在单独的命名空间里部署整套真实服务，每条规则：
  1. 用真实下单核对结果。核对写在 mutation/checks.py，只看接口返回、数据库、Kafka 等外部结果，不用规则的文字和标签
  2. 逐处改坏这条规则的代码，在运行中的服务里换上，再核对一次，必须失败
  3. 恢复原来的代码，必须又通过。这样才能说明第 2 步的失败是改坏的代码引起的
不改源代码。需要 kubectl、javac，以及环境变量 APM_DEMO（要先执行过 mvn package）。
"""
import argparse
import collections
import glob
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "mutation"))
RESULTS = os.path.join(os.environ["APM_DEMO"], "tracing/business-rules.verified")
RULE_FILES = os.path.join(os.environ["APM_DEMO"], "tracing/business-source/src/main/resources/business-source")
Rule = collections.namedtuple("Rule", "source triggers others fingerprint")


def load_rules():
    rules = {}
    for path in sorted(glob.glob(f"{RULE_FILES}/**/*.rules", recursive=True)):
        source = os.path.basename(path)[:-6]
        for block in re.split(r"\n(?=\[)", open(path, encoding="utf-8").read()):
            head = re.match(r"\[(?:规则|动作) (\w+)\]", block)
            if head:
                lines = [x.strip() for x in block.splitlines() if x.strip()]
                # 只改原因、依据、疑问，不用重新验证。BusinessRulesTest 用同样的方法计算
                kept = [x for x in lines if not re.match("(原因|依据|疑问)：|#", x)]
                rules[head[1]] = Rule(source, [x[2:] for x in lines if x.startswith("> ")], [x[2:] for x in lines if x.startswith("- ")],
                                      hashlib.sha256("\n".join(kept).encode()).hexdigest()[:12])
    return rules


# ---------- 改坏 ----------

def squeeze(text):
    return re.sub(r"\s+", "", text)


def locate(text, wanted):
    """忽略空白和换行，找 wanted 在源代码里的位置。有几处时用“ #n”指定第几处。"""
    wanted, _, number = wanted.partition(" #")
    found = [m.span() for m in re.finditer(r"\s*".join(map(re.escape, squeeze(wanted))), text)]
    if not found or len(found) > 1 and not number:
        raise ValueError(f"“{wanted}”在源代码里有 {len(found)} 处")
    return found[int(number or 1) - 1]


def mutations(rule, declared, text):
    """返回 [(行号, 改之前, 改之后, 等价的原因, 改过的源代码)]。"""
    from checks import AUTO
    result = []
    for one in declared:
        for item in [(AUTO, "true"), (AUTO, "false")] if one == AUTO else [one]:
            old, new, reason = (*item, None)[:3]
            if old == AUTO:
                trigger, = rule.triggers
                start, end = locate(text, trigger)
                statement = text[start:end]
                old, new = statement, re.sub(r"\(.*\)(\s*\{)$", lambda m: f"({item[1]}){m[1]}", statement, flags=re.S)
                if new == statement:
                    raise ValueError(f"不是 if 语句：{trigger}")
            else:
                start, end = locate(text, old)
                statements = [squeeze(x.split(" #")[0]) for x in rule.triggers + rule.others]
                if not any(squeeze(old.split(" #")[0]) in x for x in statements):
                    raise ValueError(f"改的不是这条规则的代码：{old}")
            line = text.count("\n", 0, start) + 1
            result.append((line, " ".join(old.split(" #")[0].split()), " ".join(new.split()), reason, text[:start] + new + text[end:]))
    return result


# ---------- 验证 ----------

def attempt(check):
    """返回核对失败的原因，通过时为空。环境本身出错不算核对失败，直接抛出。"""
    import environment
    environment.clear("matching")
    try:
        check()
    except AssertionError as failure:
        return " ".join(str(failure).split())
    except (ValueError, TypeError, KeyError, IndexError, AttributeError) as failure:
        # 返回的内容缺了东西，核对没法继续。连不上、命令失败不在这里，那是环境的问题
        return f"返回的内容不对（{type(failure).__name__}: {failure}）"
    return ""


def verify(name, rule, note, check_only):
    import environment
    from checks import RULES
    evidence, problems = [], []
    text = open(environment.source_of(rule.source), encoding="utf-8").read()
    for number, (check, declared, restart) in enumerate(RULES[name]):
        failure = attempt(check)
        if failure:
            problems.append(f"{check.__name__} 没有改坏时就不通过：{failure}")
            note(f"FAIL  {name} {problems[-1]}")
            continue
        for index, (line, old, new, reason, _) in enumerate([] if check_only else mutations(rule, declared, text)):
            classes = environment.compiled(f"{name}-{number}-{index}")
            apps = environment.apps_using(rule.source)
            before = environment.originals(classes)
            what = f"{rule.source}:{line} `{old}` → `{new}`"
            try:
                for app in apps:
                    environment.load(app, classes, restart)
                failure = attempt(check)
            finally:
                for app in apps:
                    environment.load(app, before, restart)
            environment.connect()
            again = attempt(check)
            if again:
                problems.append(f"{what} 恢复以后仍不通过：{again}")
            elif bool(failure) == bool(reason):
                problems.append(f"{what} " + (f"以为是等价改动，却报错：{failure}" if reason else "没有被发现"))
            else:
                evidence.append(f"{what}：" + (f"结果不变，因为{reason}" if reason else failure))
                note(f"  ok  {name} {evidence[-1]}")
                continue
            note(f"FAIL  {name} {problems[-1]}")
    return evidence, problems


RESULT = "\0"     # 子进程输出里，这样开头的行是结果


def lane(check_only):
    """在自己的命名空间里，逐条验证从标准输入收到的规则。"""
    import environment
    rules = load_rules()
    environment.up()
    print(RESULT, flush=True)
    for name in map(str.strip, sys.stdin):
        started = time.time()
        try:
            evidence, problems = verify(name, rules[name], lambda text: print(text, flush=True), check_only)
        except Exception:
            evidence, problems = [], ["出错：" + traceback.format_exc()[-1500:]]
            print(f"FAIL  {name} {problems[0]}", flush=True)
        print(f"{'FAIL' if problems else 'PASS'}  {name}（{time.time() - started:.0f} 秒）", flush=True)
        print(RESULT + json.dumps([name, evidence, problems]), flush=True)


def drive(index, waiting, done, options):
    """启动一条泳道，谁先做完就领下一条规则。"""
    import environment
    env = {**os.environ, "RULES_NAMESPACE": f"rules-{index}"}
    process = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--lane", *(["--check-only"] if options.check_only else [])],
                               env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    for line in process.stdout:
        if not line.startswith(RESULT):
            print(f"[{index}] {line}", end="", flush=True)
            continue
        if line[1:].strip():
            name, *result = json.loads(line[1:])
            done[name] = result
        if not waiting:
            break
        process.stdin.write(waiting.pop(0) + "\n")
        process.stdin.flush()
    process.stdin.close()
    process.wait()
    if not options.keep:
        subprocess.run([sys.executable, "-c", "import environment; environment.down()"], check=True, stdout=subprocess.DEVNULL,
                       cwd=os.path.dirname(environment.__file__), env=env)


def read_results():
    if not os.path.exists(RESULTS):
        return {}
    return {x.split("\t")[0]: x.rstrip("\n").split("\t") for x in open(RESULTS, encoding="utf-8") if not x.startswith("#")}


def write_results(results, rules):
    with open(RESULTS, "w", encoding="utf-8") as file:
        file.write("# 由 tracing-demo 的 scripts/verify-rules.py 生成，不要手工修改。规则或它的代码改了，指纹对不上，验证就作废\n"
                   "# 编号、指纹、改坏的地方和核对报的错（一处一列）\n")
        for name in rules:
            if name in results:
                file.write("\t".join(results[name]) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("names", nargs="*")
    parser.add_argument("--changed", action="store_true")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("--lanes", type=int, default=2)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--lane", action="store_true", help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.lane:
        return lane(options.check_only)
    from checks import RULES
    rules, results = load_rules(), read_results()
    if missing := set(rules) - set(RULES):
        sys.exit(f"这些规则没有写怎么验证：{sorted(missing)}")
    names = options.names or [n for n in rules if not options.changed or results.get(n, ["", ""])[1] != rules[n].fingerprint]
    # 先编译全部改动，写错的不用等部署
    import environment
    sources = {}
    for name in names:
        source = rules[name].source
        for number, (_, declared, _) in enumerate(RULES[name]):
            try:
                found = mutations(rules[name], declared, open(environment.source_of(source), encoding="utf-8").read())
            except ValueError as error:
                sys.exit(f"{name}：{error}")
            sources.update({f"{name}-{number}-{index}": (source, x[-1]) for index, x in enumerate(found)})
    environment.compile_all(sources)
    # 时间长的先做，最后不用等
    waiting = sorted(names, key=lambda n: ("G30", "S8").index(n) if n in ("G30", "S8") else 2 if n[0] in "GS" else 3)
    done = {}
    with ThreadPoolExecutor(options.lanes) as pool:
        for job in [pool.submit(drive, index, waiting, done, options) for index in range(1, options.lanes + 1)]:
            job.result()
    failed = []
    for name in names:
        evidence, problems = done.get(name, ([], ["没有执行到"]))
        if problems:
            failed.append(name)
            results.pop(name, None)
        else:
            results[name] = [name, rules[name].fingerprint, *(x.replace("\t", " ") for x in evidence)]
    if not options.check_only:
        write_results(results, rules)
    print(f"\n验证了 {len(names)} 条，通过 {len(names) - len(failed)} 条"
          + ("" if options.check_only else f"，改坏 {sum(len(results[n]) - 2 for n in names if n in results)} 处"))
    if failed:
        sys.exit("没有通过：" + " ".join(failed))


if __name__ == "__main__":
    main()
