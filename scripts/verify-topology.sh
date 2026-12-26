#!/bin/bash
# 拓扑准确性对账：verify-topology.sh [nginx|apisix]
# 给 4 个后端发不同数量的请求，对比拓扑每条边上客户端侧（入口上报）、服务端侧（后端上报）的请求数。约 2 分半
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
case "${1:-apisix}" in
  nginx)  NS=ingress-sw-test; SVC=ingress-sw-test-ingress-nginx-controller; ROOT=ingress-nginx-public; CLASS=nginx-sw-test ;;
  apisix) NS=apisix; SVC=apisix-gateway; ROOT=apisix-public; CLASS=apisix ;;
esac
IP=$(kubectl -n $NS get svc $SVC -o jsonpath='{.spec.clusterIP}')
OAP=http://$(kubectl -n skywalking get svc skywalking-oap -o jsonpath='{.spec.clusterIP}'):12800/graphql

# 用 order-service 的镜像再起两个独立命名的服务
for s in user-service pay-service; do
  kubectl -n demo get deploy order-service -o json | jq --arg s $s '
    {apiVersion,kind,metadata:{name:$s,namespace:"demo"},spec:(.spec|.selector.matchLabels.app=$s|.template.metadata.labels.app=$s
     |(.template.spec.containers[0].env[]|select(.name=="SW_AGENT_NAME")|.value)=$s)}' | kubectl apply -f - >/dev/null
  kubectl -n demo create service clusterip $s --tcp=8081:8081 --dry-run=client -o yaml | kubectl apply -f - >/dev/null
done
sed "s/CLASS/$CLASS/" "$DIR/deploy/topology-ingress.yaml" | kubectl apply -f - >/dev/null
for s in user-service pay-service; do kubectl -n demo rollout status deploy/$s --timeout=120s >/dev/null; done

# frontend 访问 /，它的 /api/ 会再转给 order-service，混在一起没法对账
hit() { local path=/api/orders/1; [ "$1" = web ] && path=/; seq "$2" | xargs -P4 -I{} curl -s --noproxy '*' -m 10 -o /dev/null -w '%{http_code}\n' --resolve "$1.topo.example.com:80:$IP" "http://$1.topo.example.com$path" | grep -c '^200' || true; }
HOSTS="order user pay web"
# 等路由生效，并让 OAP 先学到各服务的地址映射
for h in $HOSTS; do for _ in $(seq 60); do [ "$(hit $h 1)" = 1 ] && break; sleep 1; done; done
sleep 20
# 对齐到新的一分钟，避免把预热流量算进来
sleep $((61 - 10#$(date +%S)))
START=$(date -u '+%Y-%m-%d %H%M')
declare -A SENT; n=10
for h in $HOSTS; do SENT[$h]=$(hit $h $n); n=$((n + 10)); done
sleep 75
END=$(date -u '+%Y-%m-%d %H%M')

gql() { jq -n --arg q "$1" --arg s "$START" --arg e "$END" --argjson v "${2:-{\}}" '{query:$q,variables:({d:{start:$s,end:$e,step:"MINUTE"}}+$v)}' |
  curl -s --noproxy '*' -H 'Content-Type: application/json' "$OAP" -d @-; }
topo=$(gql 'query($d:Duration!){getGlobalTopology(duration:$d){nodes{id name isReal} calls{source target detectPoints}}}')
sum() { # <指标> <目标服务> <是否真实服务>
  gql 'query($d:Duration!,$x:String!,$n:Entity!){execExpression(expression:$x,entity:$n,duration:$d){error results{values{value}}}}' \
    "$(jq -n --arg x "$1" --arg s $ROOT --arg t "$2" --argjson r "$3" '{x:$x,n:{serviceName:$s,normal:true,destServiceName:$t,destNormal:$r}}')" |
    jq '[.data.execExpression.results[]?.values[]?.value|select(.!=null)|tonumber]|add // 0'; }

echo "真实请求数：order-service=${SENT[order]} user-service=${SENT[user]} pay-service=${SENT[pay]} frontend=${SENT[web]}（无 agent）"
printf '%-34s %-10s %-10s\n' "拓扑边" "客户端侧" "服务端侧"
jq -r --arg r $ROOT '.data.getGlobalTopology|(.nodes|map({(.id):.})|add) as $n|.calls[]|select($n[.source].name==$r)|"\($n[.target].name)\t\($n[.target].isReal)"' <<<"$topo" | sort |
while IFS=$'\t' read -r t real; do
  printf '%-34s %-10s %-10s\n' "$ROOT -> $t" "$(sum service_relation_client_cpm "$t" "$real")" "$(sum service_relation_server_cpm "$t" "$real")"
done
