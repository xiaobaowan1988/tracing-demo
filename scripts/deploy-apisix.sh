#!/bin/bash
# 部署 APISIX，与测试 ingress-nginx 并存。先执行 deploy.sh（SkyWalking 和业务由它部署）
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
NS=apisix
CHART=https://github.com/apache/apisix-helm-chart/releases/download/apisix-3.1.0/apisix-3.1.0.tgz

kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f -
kubectl -n $NS create configmap trace-guard --from-file="$DIR/plugin/apisix/trace-guard.lua" --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install apisix "$CHART" -n $NS -f "$DIR/deploy/apisix/values.yaml" \
  --set-string "podAnnotations.trace-guard=$(md5sum < "$DIR/plugin/apisix/trace-guard.lua" | cut -c1-32)" "$@" >/dev/null   # 插件变化时重建 Pod

# APISIX 没有默认证书，演示用自签名证书
if ! kubectl -n demo get secret apisix-demo-tls >/dev/null 2>&1; then
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj /CN=example.com -keyout "$tmp/key" -out "$tmp/crt" \
    -addext "subjectAltName=DNS:api-test.example.com,DNS:web-test.example.com,DNS:rewrite-test.example.com" 2>/dev/null
  kubectl -n demo create secret tls apisix-demo-tls --cert="$tmp/crt" --key="$tmp/key"
fi
kubectl apply -f "$DIR/deploy/apisix/ingress.yaml"
kubectl -n $NS rollout status deploy/apisix --timeout=120s
kubectl -n $NS rollout status deploy/apisix-ingress-controller --timeout=120s
