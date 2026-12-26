# ingress-nginx 接入 SkyWalking

外网入口 `ingress-nginx` 用 Lua 插件生成可信的 `sw8` 作为 trace 根节点，清除外部伪造的追踪头，并在响应头返回 `X-Trace-Id`。
本仓库是可直接运行的实现，已在单节点 Kubernetes v1.37.1 上端到端验证。

```
client ─> ingress-nginx (Lua 插件) ─┬─> order-service (Spring Boot + Java Agent) ─> Redis / MySQL / 撮合引擎 / Kafka
                                    └─> 前端 Nginx ─/api/─> order-service
```

> **上生产前先看这里**
> - ingress-nginx **v1.12.0 起删除了 Lua 插件机制**（[#11821](https://github.com/kubernetes/ingress-nginx/pull/11821)）。
>   本方案最高只能用 v1.11.8（chart 4.11.8），不指定 `--version` 会装上不支持插件的新版本。
> - 整个项目已在 2026-03 停止维护，之后的漏洞不会再修。适合给存量的 1.11.x 使用，不建议为此新建或降级入口；
>   新入口应选仍在维护、支持 SkyWalking 的网关（例如 APISIX 有 `skywalking` 插件）。

## 运行

需要 root、Docker、containerd 2.x、helm、jq、[swctl](https://archive.apache.org/dist/skywalking/cli/)、JDK 21、Maven。
业务用的是 [apm-demo](https://github.com/xiaobaowan1988/apm-demo)。

```bash
sudo ./scripts/install-k8s.sh          # 没有集群时：kubeadm 单节点，结束时会打印要设置的环境变量
export APM_DEMO=/path/to/apm-demo      # 先在里面执行 mvn -DskipTests package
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

## 需要知道的行为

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
