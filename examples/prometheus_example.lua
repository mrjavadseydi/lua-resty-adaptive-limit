-- Optional nginx-lua-prometheus integration (no mandatory dependency:
-- the core library never requires this file).
--
--   luarocks install nginx-lua-prometheus
--
-- Labels: the limiter name only — no high-cardinality labels anywhere.
--
-- Multi-worker accuracy: each worker pushes its own monotonic counter
-- deltas into the shared Prometheus dictionary once per second via a
-- timer (not only when /metrics hits that worker), so counters sum
-- accurately across all workers even when scrapes hit a subset of workers.
--
--   http {
--       lua_shared_dict adaptive_limit 10M;
--       lua_shared_dict prometheus_metrics 10M;
--       init_by_lua_block        { require("basic") }
--       init_worker_by_lua_block {
--           assert(require("resty.adaptive_limit").start())
--           require("prometheus_example").init()
--       }
--       exit_worker_by_lua_block { require("resty.adaptive_limit").exit() }
--       location /metrics {
--           content_by_lua_block { require("prometheus_example").collect() }
--       }
--   }

local adaptive = require "resty.adaptive_limit"

local prometheus
local metric_limit
local metric_inflight
local metric_admitted
local metric_rejected
local metric_would_reject
local metric_short_rtt
local metric_long_rtt
local metric_gradient
local metric_probe_active
local metric_stalled
local metric_workers_active
local metric_workers_expected
local metric_abrupt_exits
local metric_shdict_free
local metric_shdict_capacity
local metric_updates
local metric_skips
local metric_internal
local metric_anomalies

local limiters = {}
local prev_counts = {}
local timer_started = false

local function active_limiters()
    if #limiters > 0 then
        return limiters
    end
    local out = {}
    local names = adaptive.limiters()
    for i = 1, #names do
        out[i] = adaptive.get(names[i])
    end
    return out
end

local function inc_delta(metric, name, field, current, labels)
    current = current or 0
    local key = name .. ":" .. field
    local prev = prev_counts[key] or 0
    if current >= prev then
        local delta = current - prev
        if delta > 0 then
            metric:inc(delta, labels)
        end
    else
        -- counter reset (e.g. process reload/restart)
        metric:inc(current, labels)
    end
    prev_counts[key] = current
end

local function flush_worker_deltas()
    local list = active_limiters()
    for i = 1, #list do
        local lim = list[i]
        local name = lim.cfg.name
        local labels = { name }
        local s = lim.stats
        local anomalies = 0
        for _, v in pairs(lim.anomalies) do
            anomalies = anomalies + v
        end
        inc_delta(metric_admitted, name, "admitted", s.admitted_total, labels)
        inc_delta(metric_rejected, name, "rejected", s.rejected_total, labels)
        inc_delta(metric_would_reject, name, "would_reject", s.would_reject_total, labels)
        inc_delta(metric_updates, name, "updates", lim.controller_updates or 0, labels)
        inc_delta(metric_skips, name, "skips", lim.controller_skips or 0, labels)
        inc_delta(metric_internal, name, "internal", lim.internal_errors, labels)
        inc_delta(metric_anomalies, name, "anomalies", anomalies, labels)
    end
end

local M = {}

function M.register(limiter)
    limiters[#limiters + 1] = limiter
end

function M.init(opts)
    opts = opts or {}
    local dict_name = opts.dict_name or "prometheus_metrics"
    local sync_interval = opts.sync_interval or 1

    prometheus = require("prometheus").init(dict_name)
    metric_limit = prometheus:gauge(
        "adaptive_limit_limit", "Current adaptive concurrency limit", { "limiter" })
    metric_inflight = prometheus:gauge(
        "adaptive_limit_inflight", "Currently in-flight admitted requests", { "limiter" })
    metric_admitted = prometheus:counter(
        "adaptive_limit_admitted_total", "Admitted requests", { "limiter" })
    metric_rejected = prometheus:counter(
        "adaptive_limit_rejected_total", "Rejected requests", { "limiter" })
    metric_would_reject = prometheus:counter(
        "adaptive_limit_would_reject_total",
        "Requests that would have been rejected in dry_run mode", { "limiter" })
    metric_short_rtt = prometheus:gauge(
        "adaptive_limit_sample_rtt_seconds", "Smoothed observed RTT", { "limiter" })
    metric_long_rtt = prometheus:gauge(
        "adaptive_limit_baseline_rtt_seconds", "Long-term RTT baseline", { "limiter" })
    metric_gradient = prometheus:gauge(
        "adaptive_limit_gradient", "Last controller gradient", { "limiter" })
    metric_probe_active = prometheus:gauge(
        "adaptive_limit_probe_active",
        "1 while a baseline probe is active, 0 otherwise", { "limiter" })
    metric_stalled = prometheus:gauge(
        "adaptive_limit_controller_stalled",
        "1 when the pool is full with no completions past stale_threshold", { "limiter" })
    metric_workers_active = prometheus:gauge(
        "adaptive_limit_workers_active", "Workers with live heartbeats", { "limiter" })
    metric_workers_expected = prometheus:gauge(
        "adaptive_limit_workers_expected", "Expected nginx worker count", { "limiter" })
    metric_abrupt_exits = prometheus:gauge(
        "adaptive_limit_abrupt_worker_exits",
        "Cumulative abrupt worker exits (SIGKILL/crash) detected", { "limiter" })
    metric_shdict_free = prometheus:gauge(
        "adaptive_limit_shared_dict_free_bytes",
        "Free bytes in the limiter lua_shared_dict", { "limiter" })
    metric_shdict_capacity = prometheus:gauge(
        "adaptive_limit_shared_dict_capacity_bytes",
        "Total capacity bytes of the limiter lua_shared_dict", { "limiter" })
    metric_updates = prometheus:counter(
        "adaptive_limit_controller_updates_total",
        "Controller window updates", { "limiter" })
    metric_skips = prometheus:counter(
        "adaptive_limit_controller_skipped_total",
        "Controller windows skipped/held", { "limiter" })
    metric_internal = prometheus:counter(
        "adaptive_limit_internal_errors_total", "Limiter internal errors", { "limiter" })
    metric_anomalies = prometheus:counter(
        "adaptive_limit_counter_anomalies_total", "Counter anomalies", { "limiter" })

    if not timer_started then
        timer_started = true
        ngx.timer.every(sync_interval, function(premature)
            pcall(flush_worker_deltas)
            if premature then
                timer_started = false
            end
        end)
    end
end

function M.collect()
    flush_worker_deltas()
    local list = active_limiters()
    for i = 1, #list do
        local lim = list[i]
        local s = lim:state() -- a handful of dict reads per scrape: fine
        local name = lim.cfg.name
        local labels = { name }
        metric_limit:set(s.limit or 0, labels)
        metric_inflight:set(s.inflight or 0, labels)
        if s.short_rtt then metric_short_rtt:set(s.short_rtt, labels) end
        if s.long_rtt then metric_long_rtt:set(s.long_rtt, labels) end
        if s.gradient then metric_gradient:set(s.gradient, labels) end
        metric_probe_active:set(s.probe_active and 1 or 0, labels)
        metric_stalled:set(s.controller_stalled and 1 or 0, labels)
        metric_workers_active:set(s.workers_active or 0, labels)
        metric_workers_expected:set(s.workers_expected or 0, labels)
        metric_abrupt_exits:set(s.abrupt_worker_exits or 0, labels)
        if s.shared_dict_free then metric_shdict_free:set(s.shared_dict_free, labels) end
        if s.shared_dict_capacity then metric_shdict_capacity:set(s.shared_dict_capacity, labels) end
    end
    -- collect() prints the exposition: it must run after the gauges are set
    prometheus:collect()
end

return M
