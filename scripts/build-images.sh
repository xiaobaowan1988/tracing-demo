#!/bin/bash
# 构建业务镜像，并导入集群的 containerd（单机演示，不需要 Registry）
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
APM_DEMO=${APM_DEMO:?apm-demo 仓库的路径，需要先在里面执行 mvn install 和 mvn -f tracing package}
CTR="ctr -a /run/containerd/containerd.sock -n k8s.io"

for m in order-service matching-engine strategy-gateway strategy-engine; do
  docker build -q -t demo/$m:v1 --build-arg MODULE=$m -f "$APM_DEMO/docker/Dockerfile" "$APM_DEMO"
done
# 自研的 agent 插件和引擎的旁路追踪
docker build -q -t demo/skywalking-agent:v1 --target agent -f "$APM_DEMO/tracing/docker/Dockerfile" "$APM_DEMO/tracing"
docker build -q -t demo/trace-tailer:v1 --target app --build-arg MODULE=trace-tailer -f "$APM_DEMO/tracing/docker/Dockerfile" "$APM_DEMO/tracing"
docker build -q -t demo/reconciler:v1 --target app --build-arg MODULE=reconciler -f "$APM_DEMO/tracing/docker/Dockerfile" "$APM_DEMO/tracing"
[ "${1:-}" = --no-import ] && exit 0
# 其余镜像由 kubelet 自己拉取
for i in demo/{order-service,matching-engine,strategy-gateway,strategy-engine,skywalking-agent,trace-tailer,reconciler}:v1; do docker save "$i" | $CTR images import --local -; done
