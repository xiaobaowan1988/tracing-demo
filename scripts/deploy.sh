#!/bin/bash
# 部署 SkyWalking、演示业务和独立的测试 ingress-nginx（最后一个支持 Lua 插件的版本线 1.11.x）
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
APM_DEMO=${APM_DEMO:?apm-demo 仓库的路径}
TEST_NS=${TEST_NS:-ingress-sw-test}
CHART_VERSION=4.11.8     # controller v1.11.8，不要升到 4.12+

kubectl apply -f "$DIR/deploy/skywalking.yaml" -f "$DIR/deploy/demo.yaml"
kubectl -n demo create configmap mysql-init --from-file=init.sql="$APM_DEMO/docker/mysql-init.sql" --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install ingress-sw-test ingress-nginx --repo https://kubernetes.github.io/ingress-nginx \
  --version $CHART_VERSION -n "$TEST_NS" --create-namespace -f "$DIR/deploy/values-sw.yaml" "$@" >/dev/null

kubectl -n "$TEST_NS" rollout status deploy/ingress-sw-test-ingress-nginx-controller --timeout=180s
kubectl apply -f "$DIR/deploy/ingress.yaml"
for d in skywalking/deploy/skywalking-oap demo/deploy/mysql demo/deploy/kafka demo/deploy/mongo demo/deploy/frontend \
  demo/sts/matching demo/sts/strategy demo/deploy/order-service demo/deploy/strategy-gateway demo/deploy/matching-tailer demo/deploy/strategy-tailer; do
  kubectl -n "${d%%/*}" rollout status "${d#*/}" --timeout=240s
done
