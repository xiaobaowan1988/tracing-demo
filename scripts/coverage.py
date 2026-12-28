#!/usr/bin/env python3
"""统计业务代码的分支：总共多少、走过多少、哪些行没执行过。只用于测试环境。

  coverage.py on [--inject]       给业务服务和引擎挂上 JaCoCo（会重启一次）；--inject 再挂上 Byteman，供测试脚本注入故障
  coverage.py report [--reset]    随时导出报告，不重启；--reset 导出后清零，用来单独统计下一个场景
  coverage.py off                 卸下 JaCoCo（会重启一次）
  coverage.py engine [节点]       撮合引擎：在临时 Pod 里重放它收到过的全部输入来统计，不碰引擎进程

需要 kubectl、java，以及环境变量 APM_DEMO（用来显示源代码；engine 还需要先执行 mvn -f tracing package）。
JaCoCo 默认从 Maven 中央仓库下载，可以用 MAVEN_REPO 改成内部仓库。
"""
import argparse
import contextlib
import glob
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor

NAMESPACE = "demo"
# 名字 -> 工作负载。容器名、app 标签与工作负载同名；引擎没有挂 SkyWalking agent
SERVICES = {"order-service": "deployment/order-service", "strategy-gateway": "deployment/strategy-gateway",
            "matching-engine": "statefulset/matching", "strategy-engine": "statefulset/strategy"}
ENGINES = {"matching-engine": "com.example.apm.matching.MatchingEngine",
           "strategy-engine": "com.example.apm.strategy.StrategyEngine"}
MAVEN = os.environ.get("MAVEN_REPO", "https://repo1.maven.org/maven2").rstrip("/")
JARS = {
    "org/jacoco/org.jacoco.agent/0.8.16/org.jacoco.agent-0.8.16-runtime.jar":
        "37ae2f374ad77e85c59c6e5b46565226c3ac3cb460ac19de0bcb844ac2f43e33",
    "org/jacoco/org.jacoco.cli/0.8.16/org.jacoco.cli-0.8.16-nodeps.jar":
        "1f2a806225623fbd9f53d1ee0e42a6975323de0adebe01c12fc464ed147d756a",
    "org/jboss/byteman/byteman/4.0.24/byteman-4.0.24.jar":
        "d3a5299e42ce0775243818e739ccadfdb24922d11656ca9037f3673055369350",
    "org/jboss/byteman/byteman-submit/4.0.24/byteman-submit-4.0.24.jar":
        "ff2f39ae108069021be2da7f9833be8a847591857811dcf79571a4748196a884",
}
JACOCO_AGENT, JACOCO_CLI, BYTEMAN, BYTEMAN_SUBMIT = JARS
WORK = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".work", "coverage")
# 自研插件和解码类也在这个包下，由 SkyWalking agent 加载，不属于业务
FILTER = "includes=com.example.apm.*,excludes=com.example.apm.valuelog.*:com.example.apm.decoder.*"
PORT = 6300
# 只监听 localhost：tcpserver 没有认证，能连上的人都可以读取和清空数据。导出时走 kubectl port-forward
JACOCO = f"-javaagent:/jacoco/jacocoagent.jar=output=tcpserver,address=127.0.0.1,port={PORT},{FILTER}"
# 能连上这个端口就能改写进程里的任何代码，所以同样只监听 localhost，而且只用于测试环境
INJECT_PORT = 9091
INJECT = f"-javaagent:/byteman/byteman.jar=listener:true,address:127.0.0.1,port:{INJECT_PORT}"
# 停机时 JaCoCo 的端口已经关闭，由测试脚本把那时的数据写到这里
SAVED = "/coverage"
FAIL_LOAD = f"{SAVED}/fail-load"
SKYWALKING = "-javaagent:/skywalking/agent/skywalking-agent.jar"


def run(*command, **options):
    return subprocess.run(command, check=True, text=True, **options)


def kubectl(*arguments):
    return run("kubectl", "-n", NAMESPACE, *arguments, stdout=subprocess.PIPE).stdout


def jar(location):
    name = os.path.basename(location)
    path = os.path.join(WORK, name)
    if not os.path.exists(path):
        os.makedirs(WORK, exist_ok=True)
        with urllib.request.urlopen(f"{MAVEN}/{location}", timeout=60) as response:
            content = response.read()
        if hashlib.sha256(content).hexdigest() != JARS[location]:
            sys.exit(f"{name} 校验和不一致")
        with open(path, "wb") as file:
            file.write(content)
    return path


def app_of(service):
    return SERVICES[service].split("/")[1]


def patch(service, spec):
    kubectl("patch", SERVICES[service], "--type=strategic", "-p", json.dumps({"spec": {"template": {"spec": spec}}}))


def save_rule(name, location, prefix):
    """执行到 location 时，把当时的覆盖率写成文件。"""
    return (f"RULE {name}\n{location}\n"
            f'BIND out:java.io.FileOutputStream = new java.io.FileOutputStream("{SAVED}/{prefix}-" + System.nanoTime() + ".exec")\n'
            "IF TRUE\nDO out.write(org.jacoco.agent.rt.RT.getAgent().getExecutionData(false)); out.close()\nENDRULE\n")


def startup_rules():
    """这些方法在启动时就执行了，运行中再注入来不及，所以随 JVM 启动加载。"""
    save = "".join(save_rule(f"{name} {at}", f"CLASS {main}\nMETHOD main\nAT {at}", "exit")
                   for name, main in ENGINES.items() for at in ("EXIT", "EXCEPTION EXIT"))
    # 收到停止信号时，JVM 不等 main 返回就会退出，上面的来不及写，所以在 barrier 放行之前先存一次
    save += save_rule("stopping", "CLASS org.agrona.concurrent.ShutdownSignalBarrier\nMETHOD close\nAT ENTRY", "stop")
    # 平时不起作用。测试脚本建了 FAIL_LOAD 文件后，下一次启动读快照时会像连接中断一样，只生效一次
    start = "CLASS com.example.apm.common.AbstractEngine\nMETHOD onStart\n"
    return save + (
        f'RULE arm\n{start}AT ENTRY\nBIND file:java.io.File = new java.io.File("{FAIL_LOAD}")\n'
        f'IF file.delete()\nDO flag("load")\nENDRULE\n'
        f'RULE nothing read\n{start}AFTER WRITE $fragments\nIF flagged("load")\nDO $fragments = 0\nENDRULE\n'
        f'RULE closed\n{start}AFTER INVOKE io.aeron.Image.isClosed\nIF flagged("load")\nDO $! = true\nENDRULE\n')


def wait(services):
    for service in services:
        run("kubectl", "-n", NAMESPACE, "rollout", "status", SERVICES[service], "--timeout=300s")


def restart_tailer(services):
    """策略引擎没有持久卷，换了 Pod 日志就从头开始。旁路程序不会发现，会一直等日志超过它上次读到的位置，期间没有引擎的 span。"""
    if "strategy-engine" in services:
        kubectl("rollout", "restart", "deployment/strategy-tailer")


def config_map(name, files):
    config = kubectl("create", "configmap", name, *(f"--from-file={k}={v}" for k, v in files.items()),
                     "--dry-run=client", "-o", "json")
    run("kubectl", "-n", NAMESPACE, "apply", "--server-side", "--force-conflicts", "-f", "-", input=config,
        stdout=subprocess.DEVNULL)


def on(services, inject):
    config_map("jacoco", {"jacocoagent.jar": jar(JACOCO_AGENT)})
    if inject:
        script = os.path.join(WORK, "startup.btm")
        with open(script, "w", encoding="utf-8") as file:
            file.write(startup_rules())
        config_map("byteman", {"byteman.jar": jar(BYTEMAN), "startup.btm": script})
    for service in services:
        engine = service in ENGINES
        options = JACOCO if engine else f"{JACOCO} {SKYWALKING}"
        mounts = [{"name": "jacoco", "mountPath": "/jacoco", "readOnly": True}]
        volumes = [{"name": "jacoco", "configMap": {"name": "jacoco"}}]
        if inject:
            options += f" {INJECT}" + (",script:/byteman/startup.btm" if engine else "")
            mounts += [{"name": "byteman", "mountPath": "/byteman", "readOnly": True},
                       {"name": "coverage", "mountPath": SAVED}]
            volumes += [{"name": "byteman", "configMap": {"name": "byteman"}}, {"name": "coverage", "emptyDir": {}}]
        if service == "strategy-engine":
            # 它没有持久卷，容器一重启数据就没了，测不了从快照恢复
            mounts.append({"name": "engine-data", "mountPath": "/app/cluster-data"})
            volumes.append({"name": "engine-data", "emptyDir": {}})
        patch(service, {"containers": [{"name": app_of(service), "volumeMounts": mounts,
                                        "env": [{"name": "JAVA_TOOL_OPTIONS", "value": options}]}],
                        "volumes": volumes})
    wait(services)
    restart_tailer(services)


def off(services):
    for service in services:
        paths, volumes = ["/jacoco", "/byteman", SAVED], ["jacoco", "byteman", "coverage"]
        if service == "strategy-engine":
            paths.append("/app/cluster-data")
            volumes.append("engine-data")
        patch(service, {
            "containers": [{
                "name": app_of(service),
                "env": [{"name": "JAVA_TOOL_OPTIONS", "$patch": "delete"}],
                "volumeMounts": [{"mountPath": p, "$patch": "delete"} for p in paths]}],
            "volumes": [{"name": n, "$patch": "delete"} for n in volumes]})
    wait(services)
    restart_tailer(services)
    if set(services) == set(SERVICES):
        kubectl("delete", "configmap", "jacoco", "byteman", "--ignore-not-found")


def running_pods(service):
    pods = json.loads(kubectl("get", "pods", "-l", f"app={app_of(service)}", "-o", "json"))["items"]
    return [p["metadata"]["name"] for p in pods
            if p["status"]["phase"] == "Running" and "deletionTimestamp" not in p["metadata"]]


@contextlib.contextmanager
def forwarded(pod, remote):
    """把 Pod 里只监听 localhost 的端口转发到本机。"""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    forward = subprocess.Popen(["kubectl", "-n", NAMESPACE, "port-forward", f"pod/{pod}", f"{port}:{remote}"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        if "Forwarding" not in forward.stdout.readline():
            sys.exit(f"连不上 {pod}，先执行 coverage.py on")
        yield str(port)
    finally:
        forward.terminate()
        forward.wait()


def dump(pod, target, reset):
    with forwarded(pod, PORT) as port:
        result = subprocess.run(["java", "-jar", jar(JACOCO_CLI), "dump", "--address", "127.0.0.1", "--port", port,
                                 "--destfile", target, *(["--reset"] if reset else [])], capture_output=True, text=True)
    if result.returncode:
        sys.exit(f"从 {pod} 导出失败，是否执行过 coverage.py on？\n{result.stderr[-500:]}")


@contextlib.contextmanager
def injected(service, rules, pod=None):
    """在运行中的服务里临时加载 Byteman 规则，结束后卸载。只改内存，不改源代码和 jar。"""
    # 可能嵌套使用，每次用不同的文件
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".btm", dir=WORK, delete=False) as file:
        file.write(rules)
    path = file.name
    if pod is None:
        pod, = running_pods(service)

    def submit(*action):
        with forwarded(pod, INJECT_PORT) as port:
            result = subprocess.run(["java", "-cp", jar(BYTEMAN_SUBMIT), "org.jboss.byteman.agent.submit.Submit",
                                     "-h", "127.0.0.1", "-p", port, *action],
                                    capture_output=True, text=True)
        if result.returncode or "threw" in result.stdout or "ERROR" in result.stdout:
            raise RuntimeError(f"注入失败，是否执行过 coverage.py on --inject？\n{result.stdout}{result.stderr[-500:]}")
        return result.stdout
    submit("-l", path)
    try:
        # 规则写错时提交并不报错，要查加载后的状态
        if submit("-l").count("Transformed in:") < rules.count("ENDRULE"):
            raise RuntimeError(f"有规则没有生效：\n{submit('-l')}")
        yield
    finally:
        try:
            submit("-u", path)
        finally:
            os.remove(path)


def unpack(app_jar, own, common):
    """取出业务自己的类和公共模块。必须来自正在运行的那个 jar：JaCoCo 按字节码的校验和匹配，重新编译的可能对不上。"""
    with zipfile.ZipFile(app_jar) as archive:
        for name in archive.namelist():
            if name.startswith("BOOT-INF/classes/com/example/apm/") and name.endswith(".class"):
                archive.extract(name, own)
            elif common and name.startswith("BOOT-INF/lib/common-"):
                with archive.open(name) as file, zipfile.ZipFile(file) as module:
                    module.extractall(common, [n for n in module.namelist() if n.endswith(".class")])


def print_report(name, executions, classes):
    """生成 HTML 报告，并输出分支汇总和没走全的行。"""
    directory = os.path.join(WORK, name)
    xml = os.path.join(directory, "report.xml")
    sources = [p for p in (os.path.join(os.environ.get("APM_DEMO", ""), m, "src/main/java") for m in
                           ("common", *SERVICES)) if os.path.isdir(p)]
    result = run("java", "-jar", jar(JACOCO_CLI), "report", *executions, "--classfiles", classes,
                 *(a for s in sources for a in ("--sourcefiles", s)), "--name", name, "--xml", xml,
                 "--html", os.path.join(directory, "html"), capture_output=True)
    if "does not match" in result.stdout + result.stderr:
        sys.exit(f"类文件与运行中的不一致，覆盖率不可信：\n{result.stdout}{result.stderr}")

    rows, partial, unexecuted = [], [], []
    for package in ET.parse(xml).getroot().iter("package"):
        for file in package.findall("sourcefile"):
            count = next((c for c in file.findall("counter") if c.get("type") == "BRANCH"), None)
            if count is not None:
                missed, covered = int(count.get("missed")), int(count.get("covered"))
                rows.append((file.get("name"), missed + covered, covered, missed))
            source = next((p for p in (os.path.join(s, package.get("name"), file.get("name")) for s in sources)
                           if os.path.exists(p)), None)
            text = open(source, encoding="utf-8").read().splitlines() if source else []
            previous_red = False
            for line in file.findall("line"):
                number = int(line.get("nr"))
                code = text[number - 1].strip() if number <= len(text) else ""
                red = line.get("ci") == "0"
                if red and previous_red:
                    unexecuted[-1][2] = number
                elif red:
                    unexecuted.append([file.get("name"), number, number, code])
                elif int(line.get("mb")):
                    partial.append((file.get("name"), number, int(line.get("mb")), code))
                previous_red = red
    print(f"\n{name}\n  {'总分支':>4} {'已走':>4} {'未走':>4}")
    for file, total, covered, missed in sorted(rows, key=lambda r: -r[3]):
        print(f"  {total:7} {covered:6} {missed:6}  {file}")
    total, covered = sum(r[1] for r in rows), sum(r[2] for r in rows)
    print(f"  {total:7} {covered:6} {total - covered:6}  合计" + (f"，走过 {covered / total:.0%}" if total else ""))
    if partial:
        print("  执行过，但分支没走全的行：")
        for file, number, missed, code in partial:
            print(f"    {file}:{number}  还差 {missed} 个分支  {code}")
    if unexecuted:
        # catch 不算分支，只看分支数会漏掉它们
        print("  从未执行的行：")
        for file, first, last, code in unexecuted:
            print(f"    {file}:{first}{'' if first == last else f'-{last}'}  {code}")
    print(f"  逐行报告：{os.path.join(directory, 'html', 'index.html')}")


def fresh(name):
    directory = os.path.join(WORK, name)
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory)
    return directory


def collect(service, reset):
    """导出一个服务的数据，返回 (数据文件, 它自己的类, 公共模块的类)。"""
    directory, app = fresh(service), app_of(service)
    pods = running_pods(service)
    if not pods:
        sys.exit(f"{service} 没有运行中的 Pod")
    executions = []
    for pod in pods:
        executions.append(os.path.join(directory, f"{pod}.exec"))
        dump(pod, executions[-1], reset)
        for path in kubectl("exec", pod, "-c", app, "--", "sh", "-c", f"ls {SAVED}/*.exec 2>/dev/null; true").split():
            executions.append(os.path.join(directory, f"{pod}-{os.path.basename(path)}"))
            copy_out(pod, path, executions[-1], app)
            if reset:
                kubectl("exec", pod, "-c", app, "--", "rm", path)
    app_jar, own, common = (os.path.join(directory, n) for n in ("app.jar", "classes", "common"))
    copy_out(pods[0], "/app/app.jar", app_jar, app)
    unpack(app_jar, own, common)
    return executions, own, common


def report(services, reset):
    everything = []
    with ThreadPoolExecutor() as pool:
        collected = list(pool.map(lambda service: collect(service, reset), services))
    for service, (executions, own, _) in zip(services, collected):
        print_report(service, executions, own)
        everything += executions
    # 公共模块分别在几个服务里运行，合起来看才知道有没有走全
    fresh("common")
    print_report("common", everything, collected[0][2])


def copy_in(pod, source, target):
    with open(source, "rb") as file:
        subprocess.run(["kubectl", "-n", NAMESPACE, "exec", "-i", pod, "--", "sh", "-c", f"cat > {target}"],
                       stdin=file, check=True)


def copy_out(pod, source, target, container):
    with open(target, "wb") as file:
        subprocess.run(["kubectl", "-n", NAMESPACE, "exec", pod, "-c", container, "--", "cat", source],
                       stdout=file, check=True)


def engine(node):
    """LogTool 用同一份输入重放引擎，走过的分支与引擎当时相同。放在集群里运行，因为节点要能连回来。"""
    name, pod = "matching-engine", "coverage-replay"
    directory = fresh(name)
    app = os.path.join(os.environ["APM_DEMO"], "tracing/log-tool/target/app.jar")
    ip = kubectl("get", "pod", node, "-o", "jsonpath={.status.podIP}").strip()
    execution = os.path.join(directory, "replay.exec")
    kubectl("delete", "pod", pod, "--ignore-not-found")
    try:
        run("kubectl", "-n", NAMESPACE, "apply", "-f", "-", stdout=subprocess.DEVNULL, input=json.dumps({
            "apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod}, "spec": {
                "restartPolicy": "Never",
                "terminationGracePeriodSeconds": 0,
                "volumes": [{"name": "shm", "emptyDir": {"medium": "Memory", "sizeLimit": "256Mi"}}],
                # 只借用镜像里的 JRE
                "containers": [{"name": pod, "image": "demo/matching-engine:v1", "imagePullPolicy": "Never",
                                "command": ["sleep", "900"],
                                "volumeMounts": [{"name": "shm", "mountPath": "/dev/shm"}]}]}}))
        kubectl("wait", "--for=condition=Ready", f"pod/{pod}", "--timeout=120s")
        copy_in(pod, app, "/tmp/log-tool.jar")
        copy_in(pod, jar(JACOCO_AGENT), "/tmp/jacocoagent.jar")
        output = kubectl("exec", pod, "--", "java",
                         "-javaagent:/tmp/jacocoagent.jar=destfile=/tmp/replay.exec,includes=com.example.apm.matching.*",
                         "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
                         "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
                         # 不匹配任何一条，只重放，不逐条打印
                         "-jar", "/tmp/log-tool.jar", ip, "--position", "-1")
        print("重放：" + output.splitlines()[-1])
        copy_out(pod, "/tmp/replay.exec", execution, pod)
    finally:
        kubectl("delete", "pod", pod, "--ignore-not-found")
    classes = os.path.join(directory, "classes")
    unpack(app, classes, None)
    for path in glob.glob(os.path.join(classes, "**", "LogTool*.class"), recursive=True):
        os.remove(path)
    print_report(name, [execution], classes)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["on", "off", "report", "engine"])
    parser.add_argument("node", nargs="?", default="matching-2", help="engine 从哪个节点读日志，默认 matching-2")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--inject", action="store_true", help="on 时同时挂上 Byteman")
    parser.add_argument("--service", action="append", choices=SERVICES, help="只处理这个服务，可以重复")
    arguments = parser.parse_args()
    services = arguments.service or list(SERVICES)
    if arguments.action == "engine":
        engine(arguments.node)
    elif arguments.action == "report":
        report(services, arguments.reset)
    elif arguments.action == "on":
        on(services, arguments.inject)
    else:
        off(services)


if __name__ == "__main__":
    main()
