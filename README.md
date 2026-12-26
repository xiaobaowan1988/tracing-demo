# ingress-nginx 接入 SkyWalking

外网入口 `ingress-nginx` 用 Lua 插件生成可信的 `sw8` 作为 trace 根节点，清除外部伪造的追踪头，并在响应头返回 `X-Trace-Id`。
本仓库是可直接运行的实现，已在单节点 Kubernetes v1.37.1 上端到端验证。

```
client ─> 入口网关 ─┬─> order-service ─> Redis / MySQL / 撮合集群 / Kafka ─> strategy-gateway ─> MongoDB / Redis / 策略引擎
                    └─> 前端 Nginx ─/api/─> order-service    ^──────── 有信号时再下单 ────────┘
```

> **上生产前先看这里**
> - ingress-nginx **v1.12.0 起删除了 Lua 插件机制**（[#11821](https://github.com/kubernetes/ingress-nginx/pull/11821)）。
>   本方案最高只能用 v1.11.8（chart 4.11.8），不指定 `--version` 会装上不支持插件的新版本。
> - 整个项目已在 2026-03 停止维护，之后的漏洞不会再修。适合给存量的 1.11.x 使用，不建议为此新建或降级入口；
>   新入口应选仍在维护、支持 SkyWalking 的网关，见下面的 [APISIX](#apisix)。

## 运行

需要 root、Docker、containerd 2.x、helm、jq、[swctl](https://archive.apache.org/dist/skywalking/cli/)、JDK 21、Maven。
业务用的是 [apm-demo](https://github.com/xiaobaowan1988/apm-demo)。

```bash
sudo ./scripts/install-k8s.sh          # 没有集群时：kubeadm 单节点，结束时会打印要设置的环境变量
export APM_DEMO=/path/to/apm-demo      # 先在里面执行 mvn install 和 mvn -f tracing package
./scripts/build-images.sh              # 插件和业务镜像，直接导入 containerd
./scripts/deploy.sh                    # SkyWalking、业务、独立的测试 ingress-nginx
./scripts/verify.sh                    # 22 项验收
```

`install-k8s.sh` 面向没有 systemd 的沙箱，正常主机请按官方文档安装。
接入已有集群时只需要 `plugin/` 和 `deploy/values-sw.yaml`，把其中的镜像和 OAP 地址换成自己的。

## 与原手册的差异

以下问题都在集群上复现过，再修正：

| 原手册 | 实际结果 | 本仓库 |
|---|---|---|
| 只检查 `resty/http.lua` | 官方镜像缺 `tablepool`，**插件完全不工作**，业务不受影响，只有错误日志 | 构建时打入 `lua-tablepool` |
| 命中跳过规则后才清除 `sw8` | 带 `Upgrade: websocket` 或访问 `.js` 就能把伪造的 `sw8` 送到后端 | 先清除，再判断是否跳过 |
| 不处理 `Request-Id` | `skywalking-nginx-lua` 直接把它当作 TraceID，外部可任意指定 | 启动 tracer 时摘掉，之后原样还给后端 |
| 不处理 `sw8-x` | 外部可以传给后端的 agent | 一并清除 |
| 用 `ngx.req.is_internal()` 跳过 | 带 `rewrite-target` 的 Ingress **全部没有追踪**，也不清除伪造头 | 去掉该判断 |
| `SW_EXPOSE_CORS=true` | Ingress 开了 `enable-cors` 时被它覆盖 | 这类 Ingress 在 `cors-expose-headers` 注解里写上 `X-Trace-Id` |
| JSON 日志没有开启转义 | `"` 会被写成 `\x22`，不是合法 JSON（按 nginx 文档，未单独复现） | `log-format-escape-json: "true"` |
| 按需补 `resolver` | 1.11.8 已自动生成，再加会报 `duplicate`，控制器起不来 | 不加 |
| `extraEnvs` 里声明 `POD_NAME` | chart 已自带，重复 | 不加 |

原手册里的地址还带有 Markdown 链接残留（`[http://...](http://...)`），直接复制会出错。

## APISIX

同一套验收，APISIX 3.21.0（Ingress Controller 2.2.0，无 etcd）与 ingress-nginx 并存部署：

```bash
./scripts/deploy-apisix.sh        # 在 deploy.sh 之后执行
./scripts/verify.sh apisix
```

| 配置 | 结果 |
|---|---|
| 只启用自带的 `skywalking` 插件 | 8/22。能向后端传递 `sw8`，但不返回 `X-Trace-Id`，外部可以用 `sw8` 或 `Request-Id` 指定 TraceID |
| 加上 `plugin/apisix/trace-guard.lua` 和跳过规则 | 22/22 |

8/22 里有一部分失败只是因为没有 `X-Trace-Id`，脚本无从查询，不代表断链。

与 ingress-nginx 版的差别：

- 追踪由自带插件完成，不用打镜像。`trace-guard` 负责清除伪造头、修正上游名、返回 `X-Trace-Id`，并在 worker 启动时就开始上报，用 ConfigMap 挂载。
- 采样率、跳过规则都在 `GatewayProxy` 里，修改后几秒生效，不重启。但用 `kubectl` 直接改过之后，再执行 `helm upgrade` 不会改回来。
- 注解要改写：`rewrite-target` 改为 `rewrite-target-regex` + `rewrite-target-regex-template`；`cors-expose-headers` 没有对应注解，要用 `ApisixPluginConfig`。对照 `deploy/ingress.yaml` 和 `deploy/apisix/ingress.yaml`。
- `apisix.plugins` 会整体替换默认插件列表，用到的插件都要写上。
- 自带插件把所有上游都记为 `upstream service`，拓扑图会出错；`trace-guard` 已改成 APISIX 的服务名，见[拓扑图](#拓扑图是否准确)。
- 路由只在内存里，新 Pod 要等控制器推送配置后才就绪，最长约 1 分钟。生产上要多副本滚动更新。
- 节点没有启用 IPv6 时必须设 `enableIPv6: false`，否则启动失败。

## 用 apm-demo 的完整业务验收

部署的是 apm-demo 的全部服务（3 节点撮合集群、策略引擎、策略网关），Java 服务用它自研的 agent 插件 `value-log-plugin`，
两个引擎由 `trace-tailer` 旁路生成 span。apm-demo 本身没有改动。

```bash
./scripts/verify-apm.py browser    # 或 nginx、apisix
```

检查规则直接取自 apm-demo 的 `tracing/verify.py`，只把下单换成从入口发起。一次点击得到的 trace（36 个 span，同一棵树）：

```
demo-web → apisix-public → order-service → matching-engine
                                         → Kafka → strategy-gateway → strategy-engine
                                                                    → order-service → matching-engine
```

| 请求来源 | 结果 |
|---|---|
| 直接访问 order-service（原版 `verify.py`） | 24/24 |
| 浏览器 → APISIX | 27/27 |
| APISIX | 26/26 |
| ingress-nginx | 26/26 |

- apm-demo 的 `verify.py` 靠自己构造的 `sw8` 指定 TraceID，经过入口时会被当作伪造清除，所以不能直接对着入口跑。
- 引擎的消息会附带 `sw8`（约 300 字节），从浏览器发起时也一样，能否接受多余字节的要求见 apm-demo 的文档。
- `value-log-plugin` 会把 SQL、Redis、MongoDB、Kafka 的实际值写进追踪系统，`deploy/demo.yaml` 为演示打开了这些开关，生产上要评估后关闭。

## 拓扑图是否准确

`./scripts/verify-topology.sh [nginx|apisix]` 给 4 个后端分别发 10/20/30/40 个请求，再和拓扑图里的请求数对账。
“客户端侧”由入口上报，“服务端侧”由后端 agent 上报：

| 目标（真实请求数） | APISIX 自带插件，客户端侧 | 加上 `trace-guard`，客户端侧 | 服务端侧 |
|---|---|---|---|
| order-service (10) | **100** | 10 | 10 |
| user-service (20) | **0** | 20 | 20 |
| pay-service (30) | **0** | 30 | 30 |
| frontend，无 agent (40) | 不显示 | 40，节点名是 `demo_<Ingress 名>_<规则序号>-<路径序号>` | 无 |

（第一列那次 frontend 的请求走的是 `/api/`，服务端侧 order-service 相应为 50；修正后的测试改为访问 `/`。）

**没有 agent 的反向代理会被并入它后面的服务。** 情况 B 的前端 Nginx 原样透传 `sw8`，只要转发过 API 请求，
OAP 就把“前端”这个地址当成 `order-service`，之后静态页面的请求也算进去（实测 order-service 客户端侧变成 50）。
ingress-nginx 和 APISIX 都是这样。要避免，就让入口把 `/api/` 直接转给后端（情况 A），或者给前端 Nginx 也接入追踪。

## 前端全链路追踪

用官方的 `skywalking-client-js`（1.1.0，要求 SkyWalking 10+），trace 从浏览器开始：`demo-web → apisix-public → order-service → MySQL/Kafka`，
响应头 `X-Trace-Id` 就是浏览器生成的 TraceID。目前只在 APISIX 上实现，ingress-nginx 版插件仍会清除浏览器的 `sw8`。

```bash
./scripts/deploy-browser.sh        # 在 deploy-apisix.sh 之后执行
node scripts/verify-browser.js     # 用真实 Chromium 点页面验收，需要 playwright
```

接入自己的前端，照 `demo/frontend/index.html` 配置，并注意：

- **服务名要登记三处**：页面的 `service`、`trace-guard` 的 `browser_services`、`browser-tracing.yaml` 的 `service`。
  换域名时还要改 `browser-tracing.yaml` 的 `host` 和 `peer`。
- **`noTraceOrigins` 必须配**：默认给所有请求加 `sw8`，包括第三方接口，对方不允许这个头时请求会失败。自己的接口若跨域，要在 CORS 里允许 `sw8`。
- **关闭性能采集要用 `enableSPA: true`**：1.1.0 里 `autoTracePerf: false` 仍会上报性能数据。
- **采样由浏览器决定**：页面的 `SAMPLE_RATE` 抽中后，网关不再按 `sample_ratio` 丢弃，链路总是完整的。
- **直接关闭标签页会丢数据**：还没上报的浏览器 span 会丢（网关和后端的还在），所以上报间隔设为 2 秒。站内跳转不受影响。
- SDK 给每个请求单独生成一条 trace：一次点击发 3 个请求就是 3 条。浏览器 span 的名称是页面路径，具体接口看 `url` 标签。

安全边界：入口只放行字段全部合规的浏览器 `sw8`（服务名在名单内、ID 是 UUID、地址等于当前域名等），其余照旧清除；
外网只开放 `POST /v3/segments`，并校验内容、限流。**但浏览器里的数据本质上可以伪造**：有人仍能以 `demo-web` 的名义
自选 TraceID 或上报假 span，所以这些 trace 只能用来排查问题，不能当审计依据。

## 需要知道的行为

- 刚产生的 trace 不能马上查到，实测可能超过 15 秒，期间可能只看到一部分 span。
- **采样只影响入口**。未采中的请求没有 `X-Trace-Id`，也不向后端传 `sw8`，后端 agent 会按自己的采样率另起一条 trace。
- 上报的 `http.params` 是完整 URL，**包含查询参数**。URL 里有 token 等敏感信息时要先处理。
- span 名就是请求路径，`/api/orders/1`、`/api/orders/2` 是不同的 endpoint，路径带 ID 的接口多时要在 OAP 侧做归并。
- OAP 不可用时，已取出的 segment 会丢弃，不会重试；请求本身不受影响。

## 回滚

```bash
helm -n ingress-sw-test history ingress-sw-test
helm -n ingress-sw-test rollback ingress-sw-test <状态正常的 REVISION>   # 不要选 failed 的版本
```

只想停用插件时，从 values 里删掉 `plugins` 再升级即可，不需要重建 Pod。
