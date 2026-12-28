#!/bin/bash
# 部署 SkyWalking 和演示业务，入口由 deploy-apisix.sh 部署
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
APM_DEMO=${APM_DEMO:?apm-demo 仓库的路径}

# 已经有数据库时，先补上新增的列，再升级服务
if kubectl -n demo get deploy mysql >/dev/null 2>&1; then
  kubectl -n demo exec -i deploy/mysql -- mysql -uexchange -pexchange exchange < "$APM_DEMO/docker/mysql-upgrade.sql"
fi
kubectl apply -f "$DIR/deploy/storage.yaml"
kubectl apply -f "$DIR/deploy/skywalking.yaml" -f "$DIR/deploy/demo.yaml"
kubectl -n demo create configmap mysql-init --from-file=init.sql="$APM_DEMO/docker/mysql-init.sql" --dry-run=client -o yaml | kubectl apply -f -

# OAP 首次启动要建约 2000 张表，在 4 核机器上和业务一起启动时实测近 8 分钟
for d in skywalking/deploy/skywalking-oap demo/deploy/mysql demo/deploy/kafka demo/deploy/mongo demo/deploy/frontend \
  demo/sts/matching demo/sts/strategy demo/deploy/order-service demo/deploy/strategy-gateway demo/deploy/matching-tailer demo/deploy/reconciler demo/deploy/strategy-tailer; do
  kubectl -n "${d%%/*}" rollout status "${d#*/}" --timeout=900s
done
