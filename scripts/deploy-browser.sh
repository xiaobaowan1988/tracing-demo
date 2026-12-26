#!/bin/bash
# 部署带 skywalking-client-js 的演示页。先执行 deploy-apisix.sh
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
VERSION=1.1.0
SHA256=3124f0b34b87888119265e6eac1b32e2fe97ada9b62de01c3470afcaa8cea2a8

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
curl -fsSL "https://registry.npmjs.org/skywalking-client-js/-/skywalking-client-js-$VERSION.tgz" -o "$tmp/sdk.tgz"
echo "$SHA256  $tmp/sdk.tgz" | sha256sum -c --quiet
tar xzf "$tmp/sdk.tgz" -C "$tmp"
grep -v '^//# sourceMappingURL=' "$tmp/package/lib/index.js" > "$tmp/skywalking-client-js.js"

kubectl -n demo create configmap frontend-app --from-file="$DIR/demo/frontend/index.html" \
  --from-file="$tmp/skywalking-client-js.js" --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "$DIR/deploy/demo.yaml" -f "$DIR/deploy/apisix/browser-tracing.yaml"
kubectl -n demo rollout restart deploy/frontend
kubectl -n demo rollout status deploy/frontend --timeout=120s
