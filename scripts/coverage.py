#!/usr/bin/env python3
"""统计业务代码的分支：总共多少、走过多少、哪些行没执行过。只用于测试环境。

  coverage.py on                  给业务服务挂上 JaCoCo（会重启一次）
  coverage.py report [--reset]    随时导出报告，不重启；--reset 导出后清零，用来单独统计下一个场景
  coverage.py off                 卸下 JaCoCo（会重启一次）
  coverage.py engine [节点]       撮合引擎：在临时 Pod 里重放它收到过的全部输入来统计，不碰引擎进程

需要 kubectl、java，以及环境变量 APM_DEMO（用来显示源代码；engine 还需要先执行 mvn -f tracing package）。
JaCoCo 默认从 Maven 中央仓库下载，可以用 MAVEN_REPO 改成内部仓库。
"""
import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

NAMESPACE = "demo"
SERVICES = ["order-service", "strategy-gateway"]
VERSION = "0.8.16"
MAVEN = os.environ.get("MAVEN_REPO", "https://repo1.maven.org/maven2").rstrip("/")
SHA256 = {
    "org.jacoco.agent": "37ae2f374ad77e85c59c6e5b46565226c3ac3cb460ac19de0bcb844ac2f43e33",
    "org.jacoco.cli": "1f2a806225623fbd9f53d1ee0e42a6975323de0adebe01c12fc464ed147d756a",
}
WORK = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".work", "coverage")
# 自研插件和解码类也在这个包下，由 SkyWalking agent 加载，不属于业务
FILTER = "includes=com.example.apm.*,excludes=com.example.apm.valuelog.*:com.example.apm.decoder.*"
PORT = 6300
# 只监听 localhost：tcpserver 没有认证，能连上的人都可以读取和清空数据。导出时走 kubectl port-forward
JACOCO = f"-javaagent:/jacoco/jacocoagent.jar=output=tcpserver,address=127.0.0.1,port={PORT},{FILTER}"
ENGINE_ONLY = ("com/example/apm/common/AbstractEngine", "com/example/apm/common/ClusterNode")
SKYWALKING = "-javaagent:/skywalking/agent/skywalking-agent.jar"


def run(*command, **options):
    return subprocess.run(command, check=True, text=True, **options)


def kubectl(*arguments):
    return run("kubectl", "-n", NAMESPACE, *arguments, stdout=subprocess.PIPE).stdout


def jar(artifact, classifier):
    name = f"{artifact}-{VERSION}-{classifier}.jar"
    path = os.path.join(WORK, name)
    if not os.path.exists(path):
        os.makedirs(WORK, exist_ok=True)
        with urllib.request.urlopen(f"{MAVEN}/org/jacoco/{artifact}/{VERSION}/{name}", timeout=60) as response:
            content = response.read()
        if hashlib.sha256(content).hexdigest() != SHA256[artifact]:
            sys.exit(f"{name} 校验和不一致")
        with open(path, "wb") as file:
            file.write(content)
    return path


def agent_jar():
    return jar("org.jacoco.agent", "runtime")


def patch(service, spec):
    kubectl("patch", "deployment", service, "--type=strategic", "-p", json.dumps({"spec": {"template": {"spec": spec}}}))


def wait(services):
    for service in services:
        run("kubectl", "-n", NAMESPACE, "rollout", "status", f"deployment/{service}", "--timeout=300s")


def on(services):
    config = kubectl("create", "configmap", "jacoco", f"--from-file=jacocoagent.jar={agent_jar()}",
                     "--dry-run=client", "-o", "json")
    run("kubectl", "-n", NAMESPACE, "apply", "--server-side", "--force-conflicts", "-f", "-", input=config,
        stdout=subprocess.DEVNULL)
    for service in services:
        patch(service, {
            "containers": [{
                "name": service,
                "env": [{"name": "JAVA_TOOL_OPTIONS", "value": f"{JACOCO} {SKYWALKING}"}],
                "volumeMounts": [{"name": "jacoco", "mountPath": "/jacoco", "readOnly": True}]}],
            "volumes": [{"name": "jacoco", "configMap": {"name": "jacoco"}}]})
    wait(services)


def off(services):
    for service in services:
        patch(service, {
            "containers": [{
                "name": service,
                "env": [{"name": "JAVA_TOOL_OPTIONS", "$patch": "delete"}],
                "volumeMounts": [{"mountPath": "/jacoco", "$patch": "delete"}]}],
            "volumes": [{"name": "jacoco", "$patch": "delete"}]})
    wait(services)
    kubectl("delete", "configmap", "jacoco", "--ignore-not-found")


def running_pods(service):
    pods = json.loads(kubectl("get", "pods", "-l", f"app={service}", "-o", "json"))["items"]
    return [p["metadata"]["name"] for p in pods
            if p["status"]["phase"] == "Running" and "deletionTimestamp" not in p["metadata"]]


def dump(pod, target, reset):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    forward = subprocess.Popen(["kubectl", "-n", NAMESPACE, "port-forward", f"pod/{pod}", f"{port}:{PORT}"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        if "Forwarding" not in forward.stdout.readline():
            sys.exit(f"连不上 {pod}，先执行 coverage.py on")
        result = subprocess.run(["java", "-jar", jar("org.jacoco.cli", "nodeps"), "dump", "--address", "127.0.0.1",
                                 "--port", str(port), "--destfile", target, *(["--reset"] if reset else [])],
                                capture_output=True, text=True)
        if result.returncode:
            sys.exit(f"从 {pod} 导出失败，是否执行过 coverage.py on？\n{result.stderr[-500:]}")
    finally:
        forward.terminate()
        forward.wait()


def unpack(app_jar, target, skip=()):
    """只取业务自己的类。必须来自正在运行的那个 jar：JaCoCo 按字节码的校验和匹配，重新编译的可能对不上。"""
    with zipfile.ZipFile(app_jar) as archive:
        for name in archive.namelist():
            if name.startswith("BOOT-INF/classes/com/example/apm/") and name.endswith(".class") \
                    and not os.path.basename(name).startswith(skip):
                archive.extract(name, target)
            elif name.startswith("BOOT-INF/lib/common-"):
                archive.extract(name, target)
                with zipfile.ZipFile(os.path.join(target, name)) as common:
                    # 引擎的基类也在公共模块里，业务服务不会用到
                    common.extractall(target, [n for n in common.namelist() if not n.startswith(ENGINE_ONLY)])
                os.remove(os.path.join(target, name))


def print_report(name, executions, classes):
    """生成 HTML 报告，并输出分支汇总和没走全的行。"""
    directory = os.path.join(WORK, name)
    xml = os.path.join(directory, "report.xml")
    sources = [p for p in (os.path.join(os.environ.get("APM_DEMO", ""), m, "src/main/java") for m in
                           ("common", "order-service", "strategy-gateway", "matching-engine")) if os.path.isdir(p)]
    result = run("java", "-jar", jar("org.jacoco.cli", "nodeps"), "report", *executions, "--classfiles", classes,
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


def report(services, reset):
    for service in services:
        directory = fresh(service)
        pods = running_pods(service)
        if not pods:
            sys.exit(f"{service} 没有运行中的 Pod")
        executions = [os.path.join(directory, f"{pod}.exec") for pod in pods]
        for pod, target in zip(pods, executions):
            dump(pod, target, reset)
        app = os.path.join(directory, "app.jar")
        copy_out(pods[0], "/app/app.jar", app, service)
        classes = os.path.join(directory, "classes")
        unpack(app, classes)
        print_report(service, executions, classes)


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
        copy_in(pod, agent_jar(), "/tmp/jacocoagent.jar")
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
    unpack(app, classes, skip=("LogTool",))
    # 公共模块在业务服务的报告里统计
    shutil.rmtree(os.path.join(classes, "com"), ignore_errors=True)
    print_report(name, [execution], classes)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["on", "off", "report", "engine"])
    parser.add_argument("node", nargs="?", default="matching-2", help="engine 从哪个节点读日志，默认 matching-2")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--service", action="append", choices=SERVICES, help="只处理这个服务，可以重复")
    arguments = parser.parse_args()
    services = arguments.service or SERVICES
    if arguments.action == "engine":
        engine(arguments.node)
    elif arguments.action == "report":
        report(services, arguments.reset)
    else:
        {"on": on, "off": off}[arguments.action](services)


if __name__ == "__main__":
    main()
