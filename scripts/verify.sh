#!/bin/bash
# 端到端验收。需要 kubectl、curl、jq、swctl，约 20 秒。有任何一项失败则退出码为 1
set -uo pipefail
# 用法：verify.sh [nginx|apisix]，两种入口跑同一套检查
case "${1:-nginx}" in
  nginx)  NS=${TEST_NS:-ingress-sw-test}; CTL=ingress-sw-test-ingress-nginx-controller; SVC=$CTL; C=controller
          ROOT=ingress-nginx-public; ERR='skywalking plugin|running plugin .* error|error loading plugin|(Segment|Instance) report fails|Agent ping fails' ;;
  apisix) NS=apisix; CTL=apisix; SVC=apisix-gateway; C=apisix
          ROOT=apisix-public; ERR='\[error\].*(skywalking|trace-guard|report fails|ping fails)' ;;
  *) echo "用法：$0 [nginx|apisix]"; exit 2 ;;
esac
IP=${TEST_ENTRY_IP:-$(kubectl -n $NS get svc $SVC -o jsonpath='{.spec.clusterIP}')}
PORT=${TEST_ENTRY_PORT:-443}
OAP=${SW_OAP_GQL:-http://$(kubectl -n skywalking get svc skywalking-oap -o jsonpath='{.spec.clusterIP}'):12800/graphql}
fail=0; BEGIN=$(date -u +%FT%TZ)
ok()  { echo "PASS  $1"; }
bad() { echo "FAIL  $1"; fail=1; }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1（期望 '$3'，实际 '$2'）"; fi; }

# 测试域名直接指向入口地址，不能走出口代理
# 用 HTTP/1.1：HTTP/2 下 curl 会丢弃 Upgrade 头，WebSocket 用例就测不到了
# req <host> <path> [curl 参数...]：响应头写到 $HDR，响应体写到标准输出
HDR=$(mktemp); trap 'rm -f "$HDR"' EXIT
req() { local h=$1 p=$2; shift 2; : > "$HDR"
  curl -sk --http1.1 -m 15 --noproxy '*' -D "$HDR" --resolve "$h:$PORT:$IP" "$@" "https://$h:$PORT$p"; }
hdr() { grep -i "^$1:" "$HDR" | tail -1 | cut -d: -f2- | tr -d '\r' | sed 's/^ *//'; }
order() { echo "{\"clientOrderId\":\"v-$RANDOM$RANDOM-$(date +%s%N)\",\"symbol\":\"BTC-USDT\",\"side\":\"$1\",\"price\":$2,\"qty\":1,\"source\":\"USER\"}"; }
post() { req "$1" "$2" -H 'Content-Type: application/json' -d "$(order "$3" "$4")"; }
# 等 trace 里出现指定服务数后输出完整 JSON。上报后要过一会儿才能查到，实测可能超过 15 秒
trace() { local j; for _ in $(seq 45); do
    j=$(swctl --base-url "$OAP" --display json trace "$1" 2>/dev/null)
    [ "$(jq '[.spans[].serviceCode]|unique|length' <<<"$j" 2>/dev/null || echo 0)" -ge "$2" ] && break; sleep 1; done; echo "$j"; }

A=api-test.example.com; B=web-test.example.com; R=rewrite-test.example.com
FAKE="1-ZmFrZQ==-ZmFrZQ==-0-ZmFrZQ==-ZmFrZQ==-L2Zha2U=-MTI3LjAuMC4x"

# 滚动更新刚结束时，入口可能还有几秒不可用
for _ in $(seq 20); do [ "$(req $A /api/orders/1 -o /dev/null -w '%{http_code}')" != 000 ] && break; sleep 1; done

echo "== 5.1 X-Trace-Id"
post $A /api/orders SELL 20000 >/dev/null
body=$(post $A /api/orders BUY 20000); T1=$(hdr x-trace-id); echo "      $body"
req $A /api/orders/1 >/dev/null; T2=$(hdr x-trace-id)
[ -n "$T1" ] && [ "$T1" != "$T2" ] && ok "两次请求的 TraceID 非空且不同: $T1" || bad "TraceID: '$T1' '$T2'"
check "全链路下单成交" "$(jq -r .status <<<"$body" 2>/dev/null)" FILLED

echo "== 5.2 完整调用树"
j=$(trace "$T1" 2)
check "根 span 属于入口" "$(jq -r '.spans[]|select(.parentSpanId==-1 and (.refs|length)==0)|.serviceCode' <<<"$j" | sort -u | paste -sd,)" $ROOT
# 策略网关会在同一条 trace 里再下一单，所以只数直接挂在入口下的
under_root() { jq -r --arg r $ROOT '. as $d|[.spans[]|select(.serviceCode=="order-service" and .type=="Entry")|.refs[0].parentSegmentId as $p|select(any($d.spans[]; .segmentId==$p and .serviceCode==$r))]|length'; }
check "Spring Boot 挂在入口之下" "$(under_root <<<"$j")" 1
check "包含中间件 span" "$(jq -r '["Cache","Database","Http","MQ"]-[.spans[]|select(.type=="Exit")|.layer]|join(",")|if .=="" then "齐全" else "缺 "+. end' <<<"$j")" 齐全
post $B /api/orders BUY 1 >/dev/null; Tb=$(hdr x-trace-id)
check "情况 B：经前端 Nginx 不断链" "$(trace "$Tb" 2 | under_root)" 1
req $R /order/api/orders/1 >/dev/null; Tr=$(hdr x-trace-id)
[ -n "$Tr" ] && ok "rewrite-target 路由有追踪" || bad "rewrite-target 路由没有 X-Trace-Id"

echo "== 5.3 防伪造"
req $B /echo -H "sw8: $FAKE" -H 'sw8-correlation: a=b' -H 'sw8-x: 1' > /dev/null; t=$(hdr x-trace-id)
[ -n "$t" ] && [ "$t" != fake ] && ok "伪造 sw8 不影响 TraceID" || bad "伪造 sw8: '$t'"
through() { local b; b=$(cat); case "$b" in *ZmFrZQ==*|*sw8-x=1*) echo 穿透;; sw8=*) echo 拦截;; *) echo 无响应;; esac; }
skipped() { if ! grep -q '^HTTP/' "$HDR"; then echo 无响应; elif [ -n "$(hdr x-trace-id)" ]; then echo 追踪; else echo 跳过; fi; }
for c in "普通请求|$B|/echo|X-A: 1" "Upgrade: websocket|$B|/echo|Upgrade: websocket" "静态资源|$B|/assets/app.js|X-A: 1" "rewrite-target|$R|/front/echo|X-A: 1"; do
  IFS='|' read -r n h p x <<<"$c"
  check "伪造头不到达后端（$n）" "$(req "$h" "$p" -H "sw8: $FAKE" -H 'sw8-x: 1' -H "$x" | through)" 拦截
done
b=$(req $B /echo -H 'Request-Id: forged-id'); t=$(hdr x-trace-id)
[ -n "$t" ] && [ "$t" != forged-id ] && ok "Request-Id 不能指定 TraceID" || bad "Request-Id 伪造了 TraceID: '$t'"
check "Request-Id 原样传给后端" "$(grep -o 'request-id=.*' <<<"$b")" request-id=forged-id

echo "== 5.4 跳过规则"
for p in /healthz /assets/app.js; do req $A $p >/dev/null; check "$p 不追踪" "$(skipped)" 跳过; done
req $B /echo -H 'Upgrade: websocket' >/dev/null; check "WebSocket 不追踪" "$(skipped)" 跳过

echo "== 5.5 日志"
req $A '/api/orders/x"y' >/dev/null; Tq=$(hdr x-trace-id); [ -n "$Tq" ] || Tq=none
# APISIX 的访问日志有缓冲，约 3 秒才写出
for _ in $(seq 8); do sleep 1; kubectl -n $NS logs deploy/$CTL -c $C --tail=200 | grep -q "\"trace_id\":\"$Tq\"" && break; done
[ -n "$T1" ] || T1=none
line=$(kubectl -n $NS logs deploy/$CTL -c $C --tail=200 | grep "\"trace_id\":\"$T1\"")
check "日志是合法 JSON 且可按 TraceID 查到" "$(jq -r 'select(.req_id and .upstream_addr and .upstream_time)|.uri' <<<"$line" 2>/dev/null)" /api/orders
kubectl -n $NS logs deploy/$CTL -c $C --tail=200 | grep "\"trace_id\":\"$Tq\"" | jq -e .uri >/dev/null 2>&1 && ok "URI 含引号时仍是合法 JSON" || bad "URI 含引号时日志不是合法 JSON"
n=$(kubectl -n $NS logs deploy/$CTL -c $C --since-time=$BEGIN | grep -cE "$ERR")
check "插件无报错" "$n" 0

echo "== 5.6 CORS"
expose() { grep -i '^access-control-expose-headers:' "$HDR" | cut -d: -f2- | tr -d ' \r' | paste -sd'|'; }
req $A /api/orders/1 >/dev/null; check "普通 Ingress：由插件的 SW_EXPOSE_CORS 添加" "$(expose)" X-Trace-Id
req $B /echo -H 'Origin: https://other.example.com' >/dev/null; check "enable-cors 的 Ingress：由注解提供" "$(expose)" X-Foo,X-Trace-Id
exit $fail
