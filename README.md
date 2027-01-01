# APISIX 接入 SkyWalking

外网入口 APISIX 作为 trace 的根节点：清除外部伪造的追踪头，生成可信的 `sw8`，并在响应头返回 `X-Trace-Id`。
本仓库是可直接运行的实现，已在单节点 Kubernetes v1.37.1 上端到端验证（APISIX 3.21.0，Ingress Controller 2.2.0，无 etcd）。

```
client ─> 入口网关 ─┬─> order-service ─> Redis / MySQL / 撮合集群 / Kafka ─> strategy-gateway ─> MongoDB / Redis / 策略引擎
                    └─> 前端 Nginx ─/api/─> order-service    ^──────── 有信号时再下单 ────────┘
```

## 运行

需要 root、Docker、containerd 2.x、helm、jq、[swctl](https://archive.apache.org/dist/skywalking/cli/)、JDK 21、Maven。
业务用的是 [apm-demo](https://github.com/xiaobaowan1988/apm-demo)。

```bash
sudo ./scripts/install-k8s.sh          # 没有集群时：kubeadm 单节点，结束时会打印要设置的环境变量
export APM_DEMO=/path/to/apm-demo      # 先在里面执行 mvn install 和 mvn -f tracing package
./scripts/build-images.sh              # 业务镜像，直接导入 containerd
./scripts/deploy.sh                    # SkyWalking 和业务
./scripts/deploy-apisix.sh             # 入口网关
./scripts/verify.sh                    # 22 项验收
```

按订单号查一笔订单的下单和全部成交（包括挂单后来被别人吃掉的）：

```bash
python3 $APM_DEMO/tracing/order_trace.py 12 \
  --oap http://$(kubectl -n skywalking get svc skywalking-oap -o jsonpath='{.spec.clusterIP}'):12800/graphql
```

## 分支覆盖率（测试环境）

某一次请求走了哪些分支，看 trace 里的“执行过程”。要知道**还有哪些分支从没走过**，用 `scripts/coverage.py`，它用 JaCoCo 统计总分支、已走、未走，并列出没走全和从未执行的行（`catch` 不算分支，只看分支数会漏掉）：

```bash
export APM_DEMO=/path/to/apm-demo
./scripts/coverage.py on               # 业务服务和引擎挂上 JaCoCo，重启一次
./scripts/coverage.py report --reset   # 清零
#  …… 跑一个测试场景 ……
./scripts/coverage.py report           # 只统计这个场景，不需要重启
./scripts/coverage.py engine           # 不想重启撮合引擎时：在临时 Pod 里重放它的输入来统计
./scripts/coverage.py off              # 卸下，重启一次
```

- 业务服务上 JaCoCo 写在 SkyWalking agent 的前面。两者改写同一批类，这个顺序实测数据正确，反过来没有测过。
- 统计的是一段时间内所有请求的总和，不能对应到某一条 trace。要看单个场景，先清零，并保证期间没有其他流量。
- 数据在内存里，Pod 重启就清空，重启前要先导出。`tcpserver` 没有认证，所以只监听 localhost，由脚本通过 `kubectl port-forward` 连接。
- `engine` 从头重放全部输入，日志被清理过就不能用；快照恢复这类不由输入触发的代码不会被统计为已走。

`install-k8s.sh` 面向没有 systemd 的沙箱，正常主机请按官方文档安装。
接入已有集群时只需要 `plugin/apisix/` 和 `deploy/apisix/`，把其中的 OAP 地址换成自己的。

### 按报告补测试

下面两个脚本是按报告里没走到的代码补出来的业务测试。全部请求都走集群里的真实调用链，不用模拟对象：

```bash
export APM_DEMO=/path/to/apm-demo
./scripts/coverage.py on --inject
./scripts/test-order-service.py --faults --inject   # order-service，约 8 分钟，在集群节点上用 root 运行
./scripts/test-engines.py                           # strategy-gateway 和两个引擎，约 15 分钟，同上
./scripts/coverage.py report
./scripts/coverage.py off
```

公共模块 `common` 在几个服务里分别运行，报告把它们的数据合在一起统计，所以要跑完两个脚本再看。

`test-order-service.py`：

不带参数只跑正常、异常、查重和并发用例，不影响别人。每个用例都核对接口返回和数据库；主要用例还带着自己的 TraceID，
最后到 SkyWalking 核对调用链，并打印 TraceID，可以直接在界面上搜索。

- `--faults` 在真实中间件上制造故障：暂时把 `orders` 表改名、禁用 Redis 的 `DEL`、冻结引擎进程，结束后恢复。期间不能下单。
- `--inject` 触发真实环境里很难出现的故障：转 JSON 失败、线程被中断、Aeron 发送位置用完、会话被关闭、停机。
  用 Byteman 在运行中的 JVM 里临时加载规则，**不改业务代码和 jar**，请求仍走完整的调用链。`order-service` 会重启两次。
  Byteman 的端口可以改写进程里的任何代码，只监听 localhost，不要用于生产。

下单接口的状态码：400 是参数不对或单号重复，500 是没能落库，可以用同一个单号重试。
落库之后的任何失败都返回 504 和 `orderId`，表示结果未确认：可能已经成交，也可能没进入引擎。客户端应该用 `orderId` 查询，
状态 `UNKNOWN` 会由下面的对账程序更正。规则不明确的地方不判对错，会列为“待确认”，目前没有。
需要 `apm-demo` 默认分支的最新版本，更早的版本有 `clientOrderId` 和 `symbol` 校验的问题，会失败。

`test-engines.py`：

- 策略引擎不对外提供均线，测试按成交记录推算出精确值，用“差 1 不触发、刚好 1% 触发”来核对。超时、快照、恢复之后都用这个办法确认状态没有变。
- 快照和停机用 Aeron 自带的 `ClusterTool` 触发，与生产上的运维操作相同。撮合引擎的三个节点会一起停机，再从快照恢复。
- 引擎退出时由随 JVM 启动加载的 Byteman 规则保存覆盖率，下次 `report` 会一起算进去。Pod 被删除时才会丢。
- `strategy-engine` 在部署里没有持久卷，容器一重启均线就从头算。为了测恢复，`coverage.py on` 会给它挂一个临时目录，`off` 时去掉。

策略链路出错时：

- 依赖的服务出错，`strategy-gateway` 从 1 秒到 30 秒逐步拉长间隔重试，约 5 分钟后放弃。期间后面的成交排队等待。
- 放弃的消息，以及不是 JSON、交易对不存在、订单参数不对这类重试没有用的，原样转到 `trades-dlt` 主题，日志里有一条 `ERROR`。没有程序自动处理它们，要人工查看。
- 引擎的工作线程退出后进程可能还在。`deploy/demo.yaml` 的存活检查读 Aeron 每秒写的心跳，停了就重启引擎。
- `strategy-engine` 没有持久卷，Pod 重建后均线从头算。`strategy-tailer` 会发现日志换了，自己从头开始。

同时冻结全部引擎超过 10 秒，Aeron 会终止它们，由 Kubernetes 重启。引擎和 MySQL 都有持久卷，重启后订单簿和成交号会接着用。

## 执行过程：经过的类、语句和分支

`deploy/demo.yaml` 里的 `SW_PLUGIN_BUSINESS_DETAIL_PACKAGES: com.example.apm` 让两个业务服务把每次请求经过的类、方法、语句、每个判断的结果和变量的值写进 span 的 `classes`、`detail` 标签，不改业务代码。格式和限制见 apm-demo 的 `tracing/README.md`。

两个引擎的 span 上也有这些标签，还有引擎的回报 `reply`。引擎进程没有任何改动：由 `matching-tailer`、`strategy-tailer` 用同一份引擎代码重放日志得到（`TAILER_REPLAY_ENGINE`）。**升级引擎时要同时更新 `demo/trace-tailer` 镜像**，否则显示的是旧代码的执行过程。

```bash
./scripts/test-details.py            # 发真实请求，核对每种走法都如实记录，引擎重放的回报与真实的一致；加 --show 打印全文
./scripts/test-rules.py              # 用真实订单核对 span 的 rules 标签：用到哪些业务规则、每一步的数和结论，与接口返回的一致
./scripts/test-rules.py --triggered $START   # 统计这段时间哪些规则、哪种结论从来没有出现过
./scripts/verify-rules.py            # 自动验证业务规则写得对不对，不用人确认：真实下单核对，再逐处改坏代码，核对必须失败。在单独的命名空间里跑
./scripts/verify-rules.py --changed  # 只验证规则或代码改过的。结果写进 apm-demo 的 tracing/business-rules.verified
./scripts/verify-pseudocode.py --mutate  # apm-demo 的 pseudocode/：伪代码写的 order-service 与 Java 版是否一样，再逐处改坏两边，比对必须失败
./scripts/test-replay.py             # 旁路程序停机、OAP 卡住、引擎日志被清空之后，重放仍然正确
```

有没有漏记，用 JaCoCo 作对照。它认定执行过的每条语句、每个判断的真和假，trace 里都要找得到：

```bash
./scripts/coverage.py on --inject
./scripts/test-details.py && ./scripts/coverage.py report --reset    # 清掉启动时执行的部分
START=$(date +%s)
./scripts/test-order-service.py --faults --inject
./scripts/test-engines.py signals kafka_messages order_rejected strategy_timeout
./scripts/coverage.py report
./scripts/compare-details.py $START
./scripts/coverage.py off
```

JaCoCo 统计整个进程，而 trace 只包含请求，所以连接保活、重连、启动和停机会被列为“trace 里没有的语句”，它们不属于任何请求。

## 对账

引擎成交之后，如果超时、服务崩溃或写库失败，数据库就会和引擎对不上。`reconciler` 以引擎的 Raft 日志为准来核对：
用同一份撮合代码重放日志，得到数据库应该有的订单和成交，再与 MySQL 比较，并自动补写。
`deploy/demo.yaml` 里的 `REPAIR` 改成 `false` 就只报告，数据库会话也变成只读。

```bash
kubectl -n demo port-forward svc/reconciler 8083 &
curl -s localhost:8083 | jq .differences      # 当前的差异；同时写在 reconciler 的日志里
./scripts/test-reconciler.py                  # 制造真实的不一致，核对报告、补写和补发，约 14 分钟，期间不能正常下单
```

每条差异里，`expected` 是按引擎日志应该有的，`actual` 是数据库里的，`null` 表示没有：

| 差异 | 含义 | 处理 |
|---|---|---|
| `trade`，`actual` 为 `null` | 引擎成交了，数据库没有 | 补上成交，更新双方订单 |
| `order`，两边都有，只是状态为 `UNKNOWN` 或 `REJECTED` | 引擎其实收到了 | 更正状态 |
| `order`，`expected` 为 `null` | 数据库有这笔订单，引擎从没收到 | 改成 `REJECTED` |
| `order`，两边都有，其他不同 | 剩余数量对不上，又不缺成交 | 不改，一直报告 |
| `trade`，`actual` 不为 `null` | 成交多出来，或内容不同 | **停止所有补写** |
| `order`，`actual` 为 `null` | 引擎收到过的订单不见了 | **停止所有补写** |
| `order-repeated` | 引擎收到过两次同样的订单号，通常是只清空了 MySQL | **停止所有补写** |

停止补写时，接口的 `repair` 是 `halted`，`haltedBecause` 是原因，日志里有一条 `ERROR`。原因消除后自动恢复。
引擎日志不是原来那份时也会停止（日志的标识记在 `reconciler_progress` 表里）。
每次修改都在同一个事务里记到 `reconciler_repairs` 表。可以同时运行多个，不会重复补写。

- 订单稳定 10 秒后才核对，“引擎没收到”要等 60 秒，所以差异不会马上出现。
- 核对无误的内容不会再查。之后被改动的，要重启 `reconciler` 从头核对才能发现。
- 重放用的撮合代码来自构建时的 `matching-engine`，必须与线上的引擎同一个版本。日志被清理过就不能从头重放，会停止并报错。
- 数据在节点的 `/var/lib/demo-data`。引擎和 MySQL 要么都保留，要么都清空，只清一边会对不上。
- 不更新 Redis 最新价，下一笔成交会覆盖它。
- 引擎和 MySQL 都清空后，补写会从头开始；只有一边清空则会停止。

### 补发 Kafka

成交 4 分钟后还不在 `trades` 主题里，就补发，并带上 `"replayed": true`。等这么久是因为 `order-service` 自己可能还在重试，最长约 3 分钟。
`strategy-gateway` 收到补发的成交只存行情，不据此下单。接口的 `kafka.missing` 是还没补上的，补发记录在 `reconciler_repairs` 里，`type` 是 `message`。

- 只补数据库里已经有的成交，保证下游收到消息时能查到。`source` 取自 `orders.source`，升级前的订单没有记录，写 `UNKNOWN`。
- 核对到哪一笔记在 `reconciler_published` 表里，其中还没发出去的记在 `reconciler_unpublished` 表里，其余的不再核对，所以消息过期或主题被清空都不会把旧成交重发一遍。
  第一次启用时从当时最新的成交算起，更早丢的消息不补。
- 极端情况下可能重复发送，比如消息还没被对账程序看到，主题就被清空了，这时无法知道发没发过，会补发。其他消费者要按 `tradeId` 去重，并自己决定怎么处理 `replayed`。
- 只保证消息到了 Kafka，不管消费者有没有处理成功。
- 升级顺序：先给数据库加列（`deploy.sh` 会执行 `docker/mysql-upgrade.sql`），再升级 `order-service` 和 `strategy-gateway`，最后是 `reconciler`。

## 入口网关

| 配置 | `verify.sh` 结果 |
|---|---|
| 只启用自带的 `skywalking` 插件 | 8/22。能向后端传递 `sw8`，但不返回 `X-Trace-Id`，外部可以用 `sw8` 或 `Request-Id` 指定 TraceID |
| 加上 `plugin/apisix/trace-guard.lua` 和跳过规则 | 22/22 |

8/22 里有一部分失败只是因为没有 `X-Trace-Id`，脚本无从查询，不代表断链。

- 追踪由自带插件完成，不用打镜像。`trace-guard` 负责清除伪造头、修正上游名、返回 `X-Trace-Id`，并在 worker 启动时就开始上报，用 ConfigMap 挂载。
- 采样率、跳过规则都在 `GatewayProxy` 里，修改后几秒生效，不重启。但用 `kubectl` 直接改过之后，再执行 `helm upgrade` 不会改回来。
- 改写路径用 `rewrite-target-regex` + `rewrite-target-regex-template` 注解；CORS 的 expose headers 没有对应注解，
  要用 `ApisixPluginConfig`，并在其中列出 `X-Trace-Id`。写法见 `deploy/apisix/ingress.yaml`。
- `apisix.plugins` 会整体替换默认插件列表，用到的插件都要写上。
- 自带插件把所有上游都记为 `upstream service`，拓扑图会出错；`trace-guard` 已改成 APISIX 的服务名，见[拓扑图](#拓扑图是否准确)。
- 路由只在内存里，新 Pod 要等控制器推送配置后才就绪，最长约 1 分钟。生产上要多副本滚动更新。
- 节点没有启用 IPv6 时必须设 `enableIPv6: false`，否则启动失败。

## 用 apm-demo 的完整业务验收

部署的是 apm-demo 的全部服务（3 节点撮合集群、策略引擎、策略网关），Java 服务用它自研的 agent 插件 `value-log-plugin`，
两个引擎由 `trace-tailer` 旁路生成 span 和执行过程。

```bash
./scripts/verify-apm.py browser    # 或 apisix
```

检查规则直接取自 apm-demo 的 `tracing/verify.py`，只把下单换成从入口发起。一次点击得到的 trace（36 个 span，同一棵树）：

```
demo-web → apisix-public → order-service → matching-engine
                                         → Kafka → strategy-gateway → strategy-engine
                                                                    → order-service → matching-engine
```

| 请求来源 | 结果 |
|---|---|
| 直接访问 order-service（原版 `verify.py`） | 27/27 |
| 浏览器 → APISIX | 30/30 |
| APISIX | 29/29 |

- apm-demo 的 `verify.py` 靠自己构造的 `sw8` 指定 TraceID，经过入口时会被当作伪造清除，所以不能直接对着入口跑。
- 引擎的消息会附带 `sw8`（约 300 字节），从浏览器发起时也一样，能否接受多余字节的要求见 apm-demo 的文档。
- `value-log-plugin` 会把 SQL、Redis、MongoDB、Kafka 的实际值**不脱敏**地写进追踪系统，`deploy/demo.yaml` 为演示打开了这些开关，生产上要评估后关闭。

## 拓扑图是否准确

`./scripts/verify-topology.py` 从网关下单，走完撮合、Kafka、策略整条链路，再逐条边比较拓扑图里的请求数和真实次数。
真实次数由 MySQL 里新增的订单和成交换算，不依赖追踪数据。“客户端侧”由调用方上报，“服务端侧”由被调用方上报。
实测 66 笔网关委托、6 笔策略委托、36 笔成交，12 条边全部一致：

| 拓扑边 | 客户端侧 | 服务端侧 |
|---|---|---|
| User → apisix-public | 无 | 116 |
| apisix-public → order-service | 76 | 76 |
| apisix-public → frontend（显示为 `demo_<Ingress 名>_<规则序号>-<路径序号>`） | 40 | 无 agent |
| order-service → MySQL / Redis / Kafka | 262 / 108 / 36 | 无 agent |
| order-service → matching-engine | 72 | 72 |
| Kafka → strategy-gateway | 无 | 36 |
| strategy-gateway → strategy-engine | 36 | 36 |
| strategy-gateway → MongoDB / Redis | 42 / 6 | 无 agent |
| strategy-gateway → order-service | 6 | 6 |

连接池回收旧连接时会多出几次 MySQL 的 `Connection/close`，脚本允许这部分误差。以下几点不处理就会对不上：

**上游名。** APISIX 自带插件把所有上游都记为 `upstream service`，网关的全部请求会算到同一个后端，由 `trace-guard` 修正。

**集群地址过长。** OAP 默认把服务名截断到 70 个字符，撮合集群 3 个节点的地址拼起来有 143 个，截断后对不上，
order-service → matching-engine 的客户端侧指标就是空的。`deploy/skywalking.yaml` 里已设 `SW_SERVICE_NAME_MAX_LENGTH=200`。

**没有 agent 的反向代理必须改写 `sw8` 的最后一段。** 这一段是“上一跳访问的地址”。情况 B 的前端 Nginx 若原样透传，
后端 agent 会告诉 OAP“前端的地址就是 `order-service`”，只要转发过一次 API 请求，之后前端的静态页面请求也全算到它头上
（实测客户端侧由 10 变成 50）。在 Nginx 里用 `map` 换成真正的上游地址即可，不需要装 agent，链路也不会断：

```nginx
map $http_sw8 $sw8_upstream {
  default "";
  "~^(?<sw8_head>([^-]+-){7})[^-]+$" "${sw8_head}b3JkZXItc2VydmljZTo4MDgx";   # base64("order-service:8081")
}
```

再在对应的 `location` 里加 `proxy_set_header sw8 $sw8_upstream;`，完整配置见 `deploy/demo.yaml`。注意：

- 每个上游要用各自的地址，转发到多个后端时要写多个 `map`。
- **已经记错的地址不会马上恢复**，重启 OAP 也没用。要尽快恢复，就给对应的 Ingress 换个名字，让 APISIX 生成新地址。
  地址里含规则序号，所以调整 Ingress 的规则顺序也会记错，同样要换名字。
- 前端 Nginx 自己不产生 span，trace 里看不到它这一跳。需要的话只能给它接入追踪。

## 前端全链路追踪

用官方的 `skywalking-client-js`（1.1.0，要求 SkyWalking 10+），trace 从浏览器开始：`demo-web → apisix-public → order-service → MySQL/Kafka`，
响应头 `X-Trace-Id` 就是浏览器生成的 TraceID。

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
helm -n apisix history apisix
helm -n apisix rollback apisix <状态正常的 REVISION>   # 不要选 failed 的版本
```
