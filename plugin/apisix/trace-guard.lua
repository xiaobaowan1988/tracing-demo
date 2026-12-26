-- 配合 APISIX 自带的 skywalking 插件：清除外部伪造的追踪头、修正上游名、在响应头返回 X-Trace-Id
local core = require("apisix.core")
local ngx = ngx

local _M = {
    version = 0.1,
    priority = 12020,       -- 必须大于 skywalking 的 12010，先于它执行
    name = "trace-guard",
    schema = { type = "object", properties = {} },
}

function _M.check_schema(conf)
    return core.schema.check(_M.schema, conf)
end

function _M.rewrite(_, ctx)
    for _, name in ipairs({ "sw8", "sw8-correlation", "sw8-x" }) do
        core.request.set_header(ctx, name, nil)
    end
    -- skywalking-nginx-lua 会把 Request-Id 直接当作 TraceID，先摘掉，在 access 阶段还给后端
    ctx.trace_guard_request_id = core.request.header(ctx, "Request-Id")
    if ctx.trace_guard_request_id then
        core.request.set_header(ctx, "Request-Id", nil)
    end
end

function _M.access(_, ctx)
    if ctx.trace_guard_request_id then
        core.request.set_header(ctx, "Request-Id", ctx.trace_guard_request_id)
    end

    -- skywalking 插件把所有上游都记为 "upstream service"，OAP 会把全部流量算到同一个后端上。
    -- 换成 APISIX 的服务名（Ingress Controller 为每条 Ingress 路径生成一个），并重写 sw8
    local peer = ctx.service_name or ctx.route_name
    if peer and ngx.ctx.exitSpan then
        require("skywalking.tracer"):inject(ngx.ctx.exitSpan, peer)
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
