-- Statistics pipeline: worker-local struct -> per-window shared
-- accumulators via monotonic delta flushing.

local ngx = require "spec.mock_ngx"
local adaptive = require "resty.adaptive_limit"
local runtime = require "resty.adaptive_limit.runtime"

-- sample_window = 10s and a clock starting at 1000: window ids are
-- whole numbers of the clock (100..101..102), easy to assert on.
local function fresh_limiter()
    runtime.started = false
    runtime.registry = {}
    runtime.order = {}
    ngx.reset()
    ngx.shared.adaptive_limit = ngx.make_dict()
    local limiter = assert(adaptive.new({ name = "pay",
        shared_dict = "adaptive_limit", initial_limit = 10,
        min_limit = 1, max_limit = 10, sample_window = 10 }))
    assert(adaptive.start())
    return limiter
end

local function win_key(n, f)
    return "al:1:pay:w:" .. n .. ":" .. f
end

describe("stats flush", function()
    it("writes deltas into the accumulator of the current window", function()
        local limiter = fresh_limiter()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.020, "success"))
        limiter:flush(1005) -- window floor(1005/10) = 100
        local d = ngx.shared.adaptive_limit._data
        assert.are.equal(1, d[win_key(100, "c")])
        assert.True(math.abs(d[win_key(100, "s")] - 0.020) < 1e-12)
        assert.Nil(d[win_key(100, "ovl")])
    end)

    it("flushes nothing when idle (no keys are created)", function()
        local limiter = fresh_limiter()
        limiter:flush(1005)
        local d = ngx.shared.adaptive_limit._data
        assert.Nil(d[win_key(100, "c")])
    end)

    it("accumulates across flushes within one window", function()
        local limiter = fresh_limiter()
        for i = 1, 3 do
            assert.True(limiter:try_acquire())
            assert.True(limiter:release(0.010, "success"))
        end
        limiter:flush(1002)
        limiter:flush(1008)
        local d = ngx.shared.adaptive_limit._data
        assert.are.equal(3, d[win_key(100, "c")])
        assert.True(math.abs(d[win_key(100, "s")] - 0.030) < 1e-12)
    end)

    it("splits samples across window rollovers", function()
        local limiter = fresh_limiter()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010, "success"))
        limiter:flush(1005) -- window 100
        ngx._now = 1010
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.030, "timeout"))
        limiter:flush(1012) -- window 101
        local d = ngx.shared.adaptive_limit._data
        assert.are.equal(1, d[win_key(100, "c")])
        assert.are.equal(1, d[win_key(101, "c")])
        assert.are.equal(1, d[win_key(101, "tmo")])
    end)

    it("keeps unflushed deltas when the dict write fails", function()
        local limiter = fresh_limiter()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010, "success"))

        -- break the dict's incr to simulate a shared-memory failure
        local real_incr = limiter.st.dict.incr
        limiter.st.dict.incr = function() return nil, "no memory" end
        limiter:flush(1005)
        assert.are.equal(1, limiter.internal_errors)

        -- recover: the same delta is retried and lands correctly
        limiter.st.dict.incr = real_incr
        limiter:flush(1006)
        local d = ngx.shared.adaptive_limit._data
        assert.are.equal(1, d[win_key(100, "c")])
        assert.are.equal(1, limiter.stats.sample_count) -- monotonic source
    end)

    it("creates window accumulators without evicting other keys", function()
        -- incr with init and add/set make room by evicting LRU keys:
        -- in a full zone that drops a limiter's inflight counter
        local limiter = fresh_limiter()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010, "success"))
        local dict = limiter.st.dict
        local incr, safe_add = dict.incr, dict.safe_add
        dict.incr = function(d, k, delta, init, ...)
            assert(init == nil, "incr with init can evict: " .. k)
            return incr(d, k, delta, init, ...)
        end
        dict.safe_add = function(d, k, ...)
            if k:find(":w:", 1, true) then return false, "no memory" end
            return safe_add(d, k, ...)
        end
        limiter:flush(1005)
        assert.are.equal(1, limiter.internal_errors)
        assert.is_nil(dict._data[win_key(100, "c")])
        assert.are.equal(0, dict._data["al:1:pay:inflight"])
        dict.safe_add = safe_add
        limiter:flush(1006)
        dict.incr = incr
        assert.are.equal(1, dict._data[win_key(100, "c")])
    end)

    it("accounts aborted, rejected and error outcomes in their buckets", function()
        local limiter = fresh_limiter()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010, "aborted"))
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010, "error"))
        -- force a rejection
        ngx.shared.adaptive_limit._data["al:1:pay:inflight"] = 10
        limiter:try_acquire()
        limiter:flush(1005)
        local d = ngx.shared.adaptive_limit._data
        -- aborted samples release but are not latency samples
        assert.are.equal(1, d[win_key(100, "c")])
        assert.are.equal(1, d[win_key(100, "abt")])
        assert.are.equal(1, d[win_key(100, "err")])
        assert.are.equal(1, d[win_key(100, "rej")])
        -- both releases are completions; the rejection is not
        assert.are.equal(2, d[win_key(100, "cmp")])
    end)
end)

describe("strong-signal classification (controllers)", function()
    it("treats connect errors as a strong signal", function()
        local g2 = require("resty.adaptive_limit.controller.gradient2")
        local common = require("resty.adaptive_limit.controller.common")
        local cfg = {
            min_samples = 20, sample_alpha = 0.5, baseline_alpha = 0.05,
            rtt_tolerance = 2.0, min_gradient = 0.5, smoothing = 0.5,
            headroom_min = 1, headroom_max = 50, min_limit = 1,
            max_limit = 2000, overload_min_samples = 20,
            overload_failure_ratio = 0.10, overload_backoff = 0.80,
        }
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = { sample_count = 100, mean_rtt = 0.020,
            connect_error_count = 20, completions = 100,
            rejected_count = 1 } -- ratio 0.2 > 0.10
        local next_state = assert(common.safe_update(g2, state, m, cfg))
        -- backoff: candidate = min(110, 80) = 80 -> limit 90
        assert.are.equal(90.0, next_state.limit)
        -- and the baseline is frozen
        assert.are.equal(0.020, next_state.long_rtt)
    end)

    it("does not treat application errors as a strong signal", function()
        local g2 = require("resty.adaptive_limit.controller.gradient2")
        local common = require("resty.adaptive_limit.controller.common")
        local cfg = {
            min_samples = 20, sample_alpha = 0.5, baseline_alpha = 0.05,
            rtt_tolerance = 2.0, min_gradient = 0.5, smoothing = 0.5,
            headroom_min = 1, headroom_max = 50, min_limit = 1,
            max_limit = 2000, overload_min_samples = 20,
            overload_failure_ratio = 0.10, overload_backoff = 0.80,
        }
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = { sample_count = 100, mean_rtt = 0.020, error_count = 50,
            completions = 100, rejected_count = 1 }
        local next_state = assert(common.safe_update(g2, state, m, cfg))
        -- no backoff: the healthy-window candidate wins -> 105. (The
        -- baseline-freeze behavior itself is covered by the backoff
        -- test above, where long_rtt provably stays put.)
        assert.are.equal(105.0, next_state.limit)
    end)
end)

describe("controller_stalled across workers", function()
    it("uses the newest completion of any worker, not just this one", function()
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        ngx.reset()
        ngx.shared.adaptive_limit = ngx.make_dict()
        ngx._worker_count = 2
        ngx._worker_id = 0
        local limiter = assert(adaptive.new({ name = "pay",
            shared_dict = "adaptive_limit", initial_limit = 1, max_limit = 1,
            stale_threshold = 30 }))
        assert(adaptive.start())
        ngx._now = 1000
        assert.True(limiter:try_acquire()) -- pool exhausted

        -- filling the pool starts the stall clock; it does not fire yet
        assert.False(limiter:state().controller_stalled)
        ngx._now = 1040
        assert.True(limiter:state().controller_stalled)
        -- a sibling's recent completion clears it, even though this
        -- worker itself has never completed
        limiter.st:publish_last_completion(1, 1020)
        assert.False(limiter:state().controller_stalled)

        -- ticks publish this worker's own completion under its id
        assert.True(limiter:release(0.01))
        limiter:tick(1040, 0)
        assert.are.equal(1040, limiter.st:worker_last_completion(0))
        assert.are.equal(1020, limiter.st:worker_last_completion(1))
        ngx._worker_count = nil
    end)

    it("does not false-positive after an idle period longer than stale_threshold", function()
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        ngx.reset()
        ngx.shared.adaptive_limit = ngx.make_dict()
        local limiter = assert(adaptive.new({ name = "pay",
            shared_dict = "adaptive_limit", initial_limit = 2, max_limit = 2,
            stale_threshold = 30 }))
        assert(adaptive.start())
        -- Complete a request at t=1000, then stay completely idle for 120s
        ngx._now = 1000
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.01, "success"))
        -- At t=1120, a healthy burst fills the pool
        ngx._now = 1120
        assert.True(limiter:try_acquire())
        assert.True(limiter:try_acquire())
        -- 5ms into the burst: pool is full and last_completion was 120s ago,
        -- but the pool has only been full for 0.005s -> NOT stalled!
        ngx._now = 1120.005
        assert.False(limiter:state().controller_stalled)
        -- If the burst genuinely hangs past stale_threshold -> stalled!
        ngx._now = 1151
        assert.True(limiter:state().controller_stalled)
    end)
end)

describe("abrupt worker crash vs graceful reload detection", function()
    local scheduler = require "resty.adaptive_limit.scheduler"

    local function boot_worker(dict, pid, now)
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        scheduler.reset()
        ngx._now = now
        ngx._worker_id = 0
        ngx._worker_pid = pid
        ngx.shared.adaptive_limit = dict
        local l = assert(adaptive.new({ name = "pay",
            shared_dict = "adaptive_limit", initial_limit = 10,
            min_limit = 1, max_limit = 100 }))
        assert(adaptive.start())
        return l
    end

    it("detects SIGKILL respawn (same worker_id, new PID, no clean exit)", function()
        ngx.reset()
        local dict = ngx.make_dict()
        local old = boot_worker(dict, 1001, 1000)
        old:tick(1001, 0)
        -- Simulate SIGKILL: old dies without exit_worker() or on_worker_exiting();
        -- its whb:1001 expires after HB_TTL
        dict:delete("al:1:pay:whb:1001")
        -- Nginx respawns worker 0 with PID 1002
        local replacement = boot_worker(dict, 1002, 1002)
        -- Before HB_TTL elapses: still watching
        replacement:tick(1005, 0)
        assert.are.equal(0, replacement:state().abrupt_worker_exits)
        -- After HB_TTL elapses: confirmed abrupt crash
        replacement:tick(1008, 0)
        assert.are.equal(1, replacement:state().abrupt_worker_exits)
        assert.are.equal(1, replacement.anomalies.worker_crash_detected)
    end)

    it("produces zero crash alerts on graceful HUP reload (even with slow drain)", function()
        ngx.reset()
        local dict = ngx.make_dict()
        local old = boot_worker(dict, 2001, 1000)
        old:tick(1001, 0)
        -- Graceful reload: old worker's timer receives premature=true
        old:on_worker_exiting()
        dict:delete("al:1:pay:whb:2001")
        -- Replacement worker starts while old worker is still draining
        local replacement = boot_worker(dict, 2002, 1002)
        replacement:tick(1010, 0)
        assert.are.equal(0, replacement:state().abrupt_worker_exits)
        assert.Nil(replacement.anomalies.worker_crash_detected)
        -- Old worker eventually finishes draining
        old:exit_worker()
        assert.are.equal(0, replacement:state().abrupt_worker_exits)
    end)
end)
