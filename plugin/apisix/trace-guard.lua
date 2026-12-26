-- 配合 APISIX 自带的 skywalking 插件：清除外部伪造的追踪头、修正上游名、在响应头返回 X-Trace-Id。
-- 配置了 browser_services 时，放行 skywalking-client-js 生成的 sw8，让 trace 从浏览器开始
local core = require("apisix.core")
local ngx = ngx
local decode = ngx.decode_base64

local _M = {
    version = 0.2,
    priority = 12020,       -- 必须大于 skywalking 的 12010，先于它执行
    name = "trace-guard",
    schema = {
        type = "object",
        properties = {
            -- 允许从浏览器发起 trace 的前端服务名；不配置则清除所有外部 sw8
            browser_services = { type = "array", items = { type = "string", minLength = 1 } },
        },
    },
}

function _M.check_schema(conf)
    return core.schema.check(_M.schema, conf)
end

-- trace 只由 0 号 worker 上报，而 skywalking 插件要等这个 worker 自己处理过被追踪的请求才启动上报。
-- 流量小时，重启后很久都看不到网关的 span，所以在 worker 启动时就开始
function _M.init()
    local client = require("skywalking.client")
    if require("ngx.process").type() ~= "worker" or client:isInitialized() then
        return
    end
    local attr = require("apisix.plugin").plugin_attr("skywalking") or {}
    client:startBackendTimer(attr.endpoint_addr or "http://127.0.0.1:12800")
    client.startBackendTimer = function() end     -- skywalking 插件之后还会调用一次，避免重复上报
end

local UUID = "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"

-- 浏览器里的内容都能伪造，所以每个字段都限制在 skywalking-client-js 会产生的范围内。
-- 格式：1-traceId-segmentId-spanId-service-instance-endpoint-address，除首位和 spanId 外都是 base64
local function valid_browser_sw8(conf, ctx, sw8)
    if type(sw8) ~= "string" or #sw8 > 1024 then
        return false
    end
    local p = ngx.re.match(sw8, "^1-([^-]+)-([^-]+)-0-([^-]+)-([^-]+)-([^-]+)-([^-]+)$", "jo")
    if not p then
        return false
    end
    local trace_id, segment_id, service = decode(p[1]), decode(p[2]), decode(p[3])
    local instance, endpoint, address = decode(p[4]), decode(p[5]), decode(p[6])

    return trace_id and ngx.re.find(trace_id, UUID, "jo")
        and segment_id and ngx.re.find(segment_id, UUID, "jo")
        and core.table.array_find(conf.browser_services, service)
        and instance and ngx.re.find(instance, [[^[\w.-]{1,64}$]], "jo")
        and endpoint and ngx.re.find(endpoint, [[^/[\w./:-]{0,127}$]], "jo")
        -- OAP 用这个地址认定“谁在提供服务”，伪造成别的地址会弄乱拓扑图
        and address == core.request.header(ctx, "Host")
        and true or false
end

function _M.rewrite(conf, ctx)
    ctx.trace_guard_browser = conf.browser_services
        and valid_browser_sw8(conf, ctx, core.request.headers(ctx)["sw8"])
    if not ctx.trace_guard_browser then
        core.request.set_header(ctx, "sw8", nil)
    end
    core.request.set_header(ctx, "sw8-correlation", nil)
    core.request.set_header(ctx, "sw8-x", nil)

    -- skywalking-nginx-lua 会把 Request-Id 直接当作 TraceID，先摘掉，在 access 阶段还给后端
    ctx.trace_guard_request_id = core.request.header(ctx, "Request-Id")
    if ctx.trace_guard_request_id then
        core.request.set_header(ctx, "Request-Id", nil)
    end
end

function _M.access(_, ctx)
    -- skywalking 插件把所有上游都记为 "upstream service"，OAP 会把全部流量算到同一个后端上。
    -- 换成 APISIX 的服务名（Ingress Controller 为每条 Ingress 路径生成一个），并重写 sw8
    local peer = ctx.service_name or ctx.route_name
    if ctx.skywalking_sample then
        if peer and ngx.ctx.exitSpan then
            require("skywalking.tracer"):inject(ngx.ctx.exitSpan, peer)
        end
    elseif ctx.trace_guard_browser then
        if ctx.skywalking_sample == false then
            -- 浏览器已经采样，网关却按 sample_ratio 没抽中：补上，否则链路缺了中间一段
            require("skywalking.tracer"):start(peer or "upstream service")
            ctx.skywalking_sample = true
        else
            -- skywalking 被 _meta.filter 跳过，不能让浏览器的 sw8 越过网关直达后端
            core.request.set_header(ctx, "sw8", nil)
        end
    end

    if ctx.trace_guard_request_id then
        core.request.set_header(ctx, "Request-Id", ctx.trace_guard_request_id)
    end
end

function _M.header_filter()
    local tracing = ngx.ctx.tracingContext
    if tracing and tracing.trace_id then
        core.response.set_header("X-Trace-Id", tracing.trace_id)
        -- 路由上的 cors 插件在此之后执行，配置了 expose_headers 时会覆盖这个值
        core.response.set_header("Access-Control-Expose-Headers", "X-Trace-Id")
    end
end

return _M
