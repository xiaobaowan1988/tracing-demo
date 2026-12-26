-- ingress-nginx（<= v1.11.x）自定义插件：为外网请求生成可信的 sw8，并回显 X-Trace-Id
local PLUGIN_LIB_PATH = "/etc/nginx/lua/plugins/skywalking/lib/?.lua;"
if not package.path:find(PLUGIN_LIB_PATH, 1, true) then
    package.path = PLUGIN_LIB_PATH .. package.path
end

local _M = {}

local SKIP_EXACT_PATHS = {
    ["/healthz"] = true,
    ["/readyz"] = true,
    ["/livez"] = true,
    ["/metrics"] = true,
    ["/nginx_status"] = true,
}

local STATIC_EXTS = {
    css = true, js = true, png = true, jpg = true, jpeg = true,
    gif = true, svg = true, ico = true, woff = true, woff2 = true,
    ttf = true, map = true,
}

-- SkyWalking 跨进程传播用到的全部请求头，外部传入的一律不可信
local PROPAGATION_HEADERS = { "sw8", "sw8-correlation", "sw8-x" }

local function header_first(val)
    if type(val) == "table" then
        return val[1]
    end
    return val
end

local function should_skip()
    local uri = ngx.var.uri or ""
    if SKIP_EXACT_PATHS[uri] then
        return true
    end

    local ext = uri:lower():match("%.([a-z0-9]+)$")
    if ext and STATIC_EXTS[ext] then
        return true
    end

    local upgrade = header_first(ngx.req.get_headers()["upgrade"])
    return type(upgrade) == "string" and upgrade:lower() == "websocket"
end

local function append_expose_header(name)
    local cur = ngx.header["Access-Control-Expose-Headers"]
    if type(cur) == "table" then
        cur = table.concat(cur, ", ")
    end
    if type(cur) == "string" and cur ~= "" then
        for token in cur:gmatch("[^,]+") do
            if token:match("^%s*(.-)%s*$"):lower() == name:lower() then
                return
            end
        end
        ngx.header["Access-Control-Expose-Headers"] = cur .. ", " .. name
    else
        ngx.header["Access-Control-Expose-Headers"] = name
    end
end

function _M.init_worker()
    local metadata_buffer = ngx.shared.tracing_buffer
    if not metadata_buffer then
        ngx.log(ngx.ERR, "skywalking plugin: lua_shared_dict tracing_buffer is not defined")
        return
    end

    local oap_url = os.getenv("SW_OAP_HTTP_URL")
    if not oap_url or oap_url == "" then
        ngx.log(ngx.ERR, "skywalking plugin: SW_OAP_HTTP_URL is empty, backend timer not started")
        return
    end

    local ok, err = pcall(function()
        require("skywalking.util").set_randomseed()

        metadata_buffer:set("serviceName", os.getenv("SW_SERVICE_NAME") or "ingress-nginx")
        metadata_buffer:set("serviceInstanceName", os.getenv("POD_NAME") or "ingress-nginx-default")
        metadata_buffer:set("includeHostInEntrySpan", false)

        require("skywalking.client"):startBackendTimer(oap_url)
    end)

    if not ok then
        ngx.log(ngx.ERR, "skywalking plugin init_worker error: ", err)
    end
end

function _M.rewrite()
    -- 不能用 ngx.req.is_internal() 判断：rewrite-target 产生的 rewrite 指令也会让它为 true，
    -- 那样带该注解的 Ingress 全部没有追踪。
    if ngx.is_subrequest then
        return
    end

    local trust_incoming = (os.getenv("SW_TRUST_INCOMING_SW8") == "true")

    -- 必须在 should_skip() 之前清除，否则带上 Upgrade: websocket 就能把伪造的头送到后端
    if not trust_incoming then
        for _, name in ipairs(PROPAGATION_HEADERS) do
            ngx.req.clear_header(name)
        end
    end

    if should_skip() then
        return
    end

    local has_incoming_sw8 = trust_incoming and header_first(ngx.req.get_headers()["sw8"]) ~= nil
    if not has_incoming_sw8 then
        local sample_rate = tonumber(os.getenv("SW_SAMPLE_RATE")) or 1.0
        -- math.random() 取值 [0, 1)，所以 0 全部不采、1 全部采
        if math.random() >= sample_rate then
            return
        end
    end

    -- skywalking-nginx-lua 会把客户端的 Request-Id 头直接当作 TraceID，等于另一个伪造入口。
    -- 启动 tracer 时先摘掉，之后原样还给后端。
    local request_id = ngx.req.get_headers()["request-id"]
    if request_id then
        ngx.req.clear_header("request-id")
    end

    local ok, err = pcall(function()
        require("skywalking.tracer"):start(ngx.var.proxy_upstream_name or "k8s-upstream")
        ngx.ctx.sw_trace_id = ngx.ctx.tracingContext.trace_id
        ngx.ctx.sw_tracing_active = true
    end)

    if request_id then
        ngx.req.set_header("Request-Id", request_id)
    end

    if not ok then
        ngx.log(ngx.ERR, "skywalking plugin rewrite error: ", err)
    end
end

function _M.header_filter()
    if not ngx.ctx.sw_tracing_active or not ngx.ctx.sw_trace_id then
        return
    end
    ngx.header["X-Trace-Id"] = ngx.ctx.sw_trace_id
    if os.getenv("SW_EXPOSE_CORS") == "true" then
        append_expose_header("X-Trace-Id")
    end
end

function _M.body_filter()
    if not ngx.ctx.sw_tracing_active or ngx.ctx.sw_finished or not ngx.arg[2] then
        return
    end
    ngx.ctx.sw_finished = true
    local ok, err = pcall(function()
        require("skywalking.tracer"):finish()
    end)
    if not ok then
        ngx.log(ngx.ERR, "skywalking plugin body_filter finish error: ", err)
    end
end

function _M.log()
    if not ngx.ctx.sw_tracing_active then
        return
    end
    -- 没有响应体时 body_filter 可能没跑到，prepareForReport 会补上 finish
    local ok, err = pcall(function()
        require("skywalking.tracer"):prepareForReport()
    end)
    if not ok then
        ngx.log(ngx.ERR, "skywalking plugin log error: ", err)
    end
end

return _M
