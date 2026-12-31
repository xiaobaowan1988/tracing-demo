"""verify-rules.py 用的独立环境：另一个命名空间里的整套真实服务，业务服务都带上 SwapAgent 和 Byteman。"""
import contextlib
import glob
import importlib.util
import os
import re
import shutil
import signal
import subprocess
import sys
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import coverage  # noqa: E402

# 几条泳道同时跑时，各用一个命名空间，互不影响
NAMESPACE = os.environ.get("RULES_NAMESPACE", "rules-1")
# 用 hostPath 把改过的类送进 Pod，所以要在集群节点上运行
SHARED = f"/var/lib/verify-rules/{NAMESPACE}"
OUT = os.path.join(coverage.WORK, "mutants")
APPS = {"order-service": "order-service", "strategy-gateway": "strategy-gateway", "matching": "matching-engine",
        "strategy": "strategy-engine"}
MODULES = ("common", *APPS.values())
DEMO = os.path.join(os.path.dirname(os.path.dirname(HERE)), "deploy/demo.yaml")
NO_JVM_OPTIONS = {k: v for k, v in os.environ.items() if k not in ("JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS")}

coverage.NAMESPACE = NAMESPACE
spec = importlib.util.spec_from_file_location("orders", os.path.join(os.path.dirname(HERE), "test-order-service.py"))
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
t.NAMESPACE = NAMESPACE


def run(*command, **options):
    result = subprocess.run(command, text=True, capture_output=True, **options)
    if result.returncode:
        raise RuntimeError(f"{' '.join(command)[:200]}\n{result.stdout[-1500:]}{result.stderr[-1500:]}")
    return result.stdout


# 每次核对都从空的状态开始：有 clear 文件时，引擎处理下一条消息之前先清空。成交号不清，否则会与数据库里的重复
CLEAR = "".join(f"""RULE clear {name}
CLASS {name}
METHOD process
AT ENTRY
BIND file:java.io.File = new java.io.File("/swap/work/clear")
IF file.delete()
DO {"; ".join(f"$0.{field}.clear()" for field in fields)}
ENDRULE
""" for name, fields in (("com.example.apm.matching.MatchingEngine", ["books"]),
                         ("com.example.apm.strategy.StrategyEngine", ["emaBySymbol", "resultByTrade"])))


def clear(app):
    open(f"{SHARED}/{app}/clear", "w").close()


def manifest():
    """从 demo.yaml 改出来：引擎只要一个节点，不挂 SkyWalking，不存盘，去掉旁路程序、对账和前端。"""
    kept = []
    for item in yaml.safe_load_all(open(DEMO, encoding="utf-8")):
        kind, name = item["kind"], item["metadata"]["name"]
        if kind == "Namespace":
            item["metadata"]["name"] = NAMESPACE
        elif kind not in ("Deployment", "StatefulSet", "Service") or re.search("tailer|reconciler|frontend", name):
            continue
        else:
            item["metadata"]["namespace"] = NAMESPACE
        if kind in ("Deployment", "StatefulSet"):
            pod = item["spec"]["template"]["spec"]
            pod.pop("initContainers", None)
            # strategy-gateway 要正常退出，否则 Kafka 等 45 秒才把分区交给新的
            pod["terminationGracePeriodSeconds"] = 10 if name == "strategy-gateway" else 1
            pod["volumes"] = [v for v in pod.get("volumes", []) if v["name"] not in ("agent", "data")]
            item["spec"].pop("volumeClaimTemplates", None)
            if kind == "StatefulSet":
                item["spec"]["replicas"] = 1
            main = pod["containers"][0]
            main["volumeMounts"] = [m for m in main.get("volumeMounts", []) if m["name"] not in ("agent", "data")]
            if name in APPS:
                main.pop("envFrom", None)
                main.pop("livenessProbe", None)
                main["env"].append({"name": "JAVA_TOOL_OPTIONS", "value": "-javaagent:/swap/lib/swap.jar=/swap/work "
                                    "-javaagent:/swap/lib/byteman.jar=listener:true,address:127.0.0.1,port:9091,"
                                    "script:/swap/lib/clear.btm"})
                for variable in main["env"]:
                    value = variable.get("value", "").replace(".demo.svc", f".{NAMESPACE}.svc")
                    if variable["name"] in ("CLUSTER_HOSTS", "MATCHING_HOSTS"):
                        value = value.split(",")[0]
                    if value:
                        variable["value"] = value
                main["volumeMounts"] += [{"name": "swap", "mountPath": "/swap/work", "subPath": name},
                                         {"name": "swap", "mountPath": "/swap/lib", "subPath": "lib", "readOnly": True}]
                pod["volumes"].append({"name": "swap", "hostPath": {"path": SHARED, "type": "DirectoryOrCreate"}})
        kept.append(item)
    return yaml.safe_dump_all(kept, allow_unicode=True)


def up():
    dirty = [name for name in APPS if os.path.isdir(f"{SHARED}/{name}/classes") and os.listdir(f"{SHARED}/{name}/classes")]
    for name in APPS:
        os.makedirs(f"{SHARED}/{name}/classes", exist_ok=True)
        # 目录已经挂载在运行的 Pod 里，只能删里面的文件
        for path in glob.glob(f"{SHARED}/{name}/**/*", recursive=True):
            if os.path.isfile(path):
                os.remove(path)
    os.makedirs(f"{SHARED}/lib", exist_ok=True)
    build = os.path.join(coverage.WORK, "swap")
    os.makedirs(build, exist_ok=True)
    run("javac", "-d", build, f"{HERE}/SwapAgent.java", env=NO_JVM_OPTIONS)
    with open(f"{build}/MANIFEST.MF", "w") as file:
        file.write("Premain-Class: SwapAgent\nCan-Redefine-Classes: true\n")
    run("jar", "cfm", f"{SHARED}/lib/swap.jar", f"{build}/MANIFEST.MF", "-C", build, ".", env=NO_JVM_OPTIONS)
    shutil.copy(coverage.jar(coverage.BYTEMAN), f"{SHARED}/lib/byteman.jar")
    with open(f"{SHARED}/lib/clear.btm", "w") as file:
        file.write(CLEAR)
    run("kubectl", "apply", "-f", "-", input=yaml.safe_dump({"apiVersion": "v1", "kind": "Namespace",
                                                             "metadata": {"name": NAMESPACE}}))
    init = run("kubectl", "-n", NAMESPACE, "create", "configmap", "mysql-init", "--dry-run=client", "-o", "yaml",
               f"--from-file=init.sql={os.environ['APM_DEMO']}/docker/mysql-init.sql")
    run("kubectl", "apply", "-f", "-", input=init)
    run("kubectl", "apply", "-f", "-", input=manifest())
    for kind, name in [("deploy", n) for n in ("mysql", "redis", "kafka", "mongo", "order-service", "strategy-gateway")] + \
                      [("sts", "matching"), ("sts", "strategy")]:
        run("kubectl", "-n", NAMESPACE, "rollout", "status", f"{kind}/{name}", "--timeout=400s")
    t.BASE = f"http://{t.cluster_ip(NAMESPACE, 'order-service')}:8081/api/orders"
    for name in dirty:
        restart_app(name)
    connect()


def reachable():
    """新的 Pod 就绪以后，Service 的转发规则还要一会儿才更新。"""
    deadline = time.time() + 60
    while True:
        try:
            return t.http("GET", "/0")
        except OSError:
            if time.time() > deadline:
                raise
            time.sleep(0.3)


def connect():
    reachable()
    deadline = time.time() + 90
    while t.http("POST", body=t.request("BUY", 1, 1))[0] != 200:
        if time.time() > deadline:
            raise RuntimeError("下不了单")


def down():
    run("kubectl", "delete", "namespace", NAMESPACE, "--ignore-not-found")
    shutil.rmtree(SHARED, ignore_errors=True)


# ---------- 改代码 ----------

def class_path():
    path = os.path.join(coverage.WORK, "libraries")
    if not os.path.isdir(path):
        os.makedirs(path)
        for module in MODULES[1:]:
            run("unzip", "-qoj", f"{os.environ['APM_DEMO']}/{module}/target/app.jar", "BOOT-INF/lib/*", "-d", path)
        for own in glob.glob(f"{path}/common*.jar"):
            os.remove(own)
    return ":".join([*(f"{os.environ['APM_DEMO']}/{m}/target/classes" for m in MODULES), *sorted(glob.glob(f"{path}/*.jar"))])


def source_of(name):
    path, = glob.glob(f"{os.environ['APM_DEMO']}/*/src/main/java/**/{name}.java", recursive=True)
    return path


def compile_all(sources):
    """sources 是 {编号: (类名, 改过的源代码)}。全部编译，有一个不通过就报错。"""
    shutil.rmtree(OUT, ignore_errors=True)
    for key, (name, text) in sources.items():
        os.makedirs(f"{OUT}/{key}")
        with open(f"{OUT}/{key}/{name}.java", "w", encoding="utf-8") as file:
            file.write(text)
    run("java", f"{HERE}/Compile.java", class_path(), OUT, env=NO_JVM_OPTIONS)


def compiled(key):
    """编译好的 {类名: 字节码}。"""
    directory, classes = f"{OUT}/{key}/classes", {}
    for path in glob.glob(f"{directory}/**/*.class", recursive=True):
        with open(path, "rb") as file:
            classes[os.path.relpath(path, directory).replace("/", ".")] = file.read()
    return classes


def originals(names):
    """没有改过的字节码。"""
    found = {}
    for name in names:
        path, = glob.glob(f"{os.environ['APM_DEMO']}/*/target/classes/{name[:-6].replace('.', '/')}.class")
        with open(path, "rb") as file:
            found[name] = file.read()
    return found


def apps_using(name):
    """公共模块的类在几个服务里都有。"""
    module = os.path.relpath(source_of(name), os.environ["APM_DEMO"]).split("/")[0]
    return list(APPS) if module == "common" else [app for app, m in APPS.items() if m == module]


def load(app, classes, restart=False):
    """换上这些类。restart 用于只在启动时执行的代码。"""
    root = f"{SHARED}/{app}"
    with contextlib.suppress(FileNotFoundError):
        os.remove(f"{root}/result")
    for name, content in classes.items():
        with open(f"{root}/classes/{name}", "wb") as file:
            file.write(content)
    if restart:
        return restart_app(app)
    open(f"{root}/request", "w").close()
    deadline = time.time() + 20
    while not os.path.exists(f"{root}/result"):
        if time.time() > deadline:
            raise RuntimeError(f"{app} 没有响应换类的请求")
        time.sleep(0.02)
    result = open(f"{root}/result").read()
    if not result.startswith("ok"):
        # 改动增减了方法（例如 lambda），运行中的 JVM 不允许，重启后在加载时替换
        restart_app(app)


def restart_app(app):
    run("kubectl", "-n", NAMESPACE, "delete", "pod", "-l", f"app={app}", "--wait=true")
    kind = "sts" if app in ("matching", "strategy") else "deploy"
    run("kubectl", "-n", NAMESPACE, "rollout", "status", f"{kind}/{app}", "--timeout=120s")
    if app == "order-service":
        reachable()


# ---------- 故障 ----------

def process_of(pod):
    for path in glob.glob("/proc/[0-9]*/root/etc/hostname"):
        pid = path.split("/")[2]
        with contextlib.suppress(OSError):
            with open(path) as host, open(f"/proc/{pid}/cmdline") as command:
                environment = open(f"/proc/{pid}/environ").read()
                if host.read().strip() == pod and "/app/app.jar" in command.read() and f".{NAMESPACE}.svc" in environment:
                    return int(pid)
    raise RuntimeError(f"没有找到 {pod} 的进程，要在集群节点上用 root 运行")


@contextlib.contextmanager
def frozen(app):
    pid = process_of(f"{app}-0")
    watchdog = subprocess.Popen(["sh", "-c", f"sleep 9; kill -CONT {pid}"], start_new_session=True)
    try:
        os.kill(pid, signal.SIGSTOP)
        yield
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGCONT)
        with contextlib.suppress(ProcessLookupError):
            os.killpg(watchdog.pid, signal.SIGTERM)
        watchdog.wait()
