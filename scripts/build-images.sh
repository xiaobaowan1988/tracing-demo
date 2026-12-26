#!/bin/bash
# 构建插件镜像和业务镜像，并导入集群的 containerd（单机演示，不需要 Registry）
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
APM_DEMO=${APM_DEMO:?apm-demo 仓库的路径，需要先在里面执行 mvn -DskipTests package}
PLUGIN_IMG=${PLUGIN_IMG:-demo/ingress-sw-lua:v1}
SW_LUA_VERSION=v1.0.1
TABLEPOOL_VERSION=v0.03
CTR="ctr -a /run/containerd/containerd.sock -n k8s.io"

# lua-resty-http 已包含在 ingress-nginx 镜像里；tablepool 只有完整的 OpenResty 才自带，必须补上
LIB="$DIR/plugin/skywalking/lib"
if [ ! -f "$LIB/tablepool.lua" ]; then
  tmp=$(mktemp -d)
  git clone -q --depth 1 -c advice.detachedHead=false -b $SW_LUA_VERSION https://github.com/apache/skywalking-nginx-lua "$tmp/src"
  curl -fsSL -o "$tmp/tablepool.lua" https://raw.githubusercontent.com/openresty/lua-tablepool/$TABLEPOOL_VERSION/lib/tablepool.lua
  mkdir -p "$LIB" && cp -r "$tmp/src/lib/skywalking" "$tmp/tablepool.lua" "$LIB/"
  rm -rf "$tmp"
fi

docker build -q -t "$PLUGIN_IMG" "$DIR/plugin"
for m in order-service matching-engine; do
  docker build -q -t demo/$m:v1 --build-arg MODULE=$m -f "$APM_DEMO/docker/Dockerfile" "$APM_DEMO"
done
[ "${1:-}" = --no-import ] && exit 0
# 其余镜像由 kubelet 自己拉取
for i in "$PLUGIN_IMG" demo/order-service:v1 demo/matching-engine:v1; do docker save "$i" | $CTR images import --local -; done
