-- Admission/release semantics against a faithful mock of ngx.shared.DICT
-- (including nil + "not found" for missing keys and a deterministic
-- clock). The multi-worker race properties are additionally proven with
-- real workers in t/admission.t and t/multi_worker.t.

local mock = require "spec.mock_ngx"
local adaptive = require "resty.adaptive_limit"
local errors = adaptive.errors
local runtime = require "resty.adaptive_limit.runtime"

local function fresh_env(cfg_overrides)
    runtime.started = false
    runtime.registry = {}
    runtime.order = {}
    ngx.reset()
    ngx.shared.adaptive_limit = ngx.make_dict()

    local cfg = {
        name = "payments",
        shared_dict = "adaptive_limit",
        initial_limit = 10,
        min_limit = 1,
        max_limit = 10, -- stable limit for admission testing
    }
    if cfg_overrides then
        for k, v in pairs(cfg_overrides) do
            cfg[k] = v
        end
    end
    local limiter = assert(adaptive.new(cfg))
    assert(adaptive.start())
    return limiter, mock.shared.adaptive_limit
end

describe("admission", function()
    it("refuses to operate before start()", function()
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        ngx.reset()
        ngx.shared.adaptive_limit = ngx.make_dict()
        local limiter = assert(adaptive.new({ name = "x",
            shared_dict = "adaptive_limit" }))
        local ok, err = limiter:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.NOT_STARTED, err)
        local ok2, err2 = limiter:release(0.1)
        assert.falsy(ok2)
        assert.are.equal(errors.NOT_STARTED, err2)
    end)

    it("fails on a missing shared dict at new()", function()
        ngx.reset()
        local limiter, err = adaptive.new({ name = "x",
            shared_dict = "does_not_exist" })
        assert.falsy(limiter)
        assert.match("does_not_exist", err, 1, true)
    end)

    it("rejects duplicate names in one worker", function()
        fresh_env()
        local dup, err = adaptive.new({ name = "payments",
            shared_dict = "adaptive_limit" })
        assert.falsy(dup)
        assert.match("duplicate", err, 1, true)
    end)

    it("seeds shared state on first start", function()
        local limiter, dict = fresh_env()
        assert.are.equal("1", dict._data["adaptive_limit:schema"])
        assert.are.equal(10, dict._data["al:1:payments:limit"])
        assert.are.equal(0, dict._data["al:1:payments:inflight"])
    end)

    it("seeds every limiter sharing one zone, not just the first", function()
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        ngx.reset()
        ngx.shared.adaptive_limit = ngx.make_dict()
        local a = assert(adaptive.new({ name = "one",
            shared_dict = "adaptive_limit", initial_limit = 10,
            min_limit = 1, max_limit = 100 }))
        local b = assert(adaptive.new({ name = "two",
            shared_dict = "adaptive_limit", initial_limit = 20,
            min_limit = 1, max_limit = 100 }))
        assert(adaptive.start())
        local d = ngx.shared.adaptive_limit._data
        assert.are.equal(10, d["al:1:one:limit"])
        assert.are.equal(20, d["al:1:two:limit"])
        -- and neither limiter raised a missing-limit anomaly afterwards
        assert.Nil(a.anomalies.limit_missing)
        assert.Nil(b.anomalies.limit_missing)
    end)

    it("caps simultaneous admissions at the limit (invariant 1)", function()
        local limiter, dict = fresh_env()
        for _ = 1, 10 do
            assert.True(limiter:try_acquire())
        end
        local ok, err = limiter:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        assert.are.equal(10, dict._data["al:1:payments:inflight"])
        assert.are.equal(10, limiter._inflight)
    end)

    it("never lets a rejected request raise inflight (invariant 3)", function()
        local limiter, dict = fresh_env()
        assert.True(limiter:try_acquire())
        -- force the counter over the limit
        dict._data["al:1:payments:inflight"] = 10
        local before = dict._data["al:1:payments:inflight"]
        local ok, err = limiter:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        -- the rollback must undo the reservation exactly
        assert.are.equal(before, dict._data["al:1:payments:inflight"])
    end)

    it("releases slots for future admissions (invariant 2)", function()
        local limiter, dict = fresh_env()
        for _ = 1, 10 do
            assert.True(limiter:try_acquire())
        end
        assert.falsy(limiter:try_acquire())
        assert.True(limiter:release(0.020, "success"))
        assert.True(limiter:try_acquire())
        assert.are.equal(10, dict._data["al:1:payments:inflight"])
    end)

    it("snaps a double release to zero and counts the anomaly", function()
        local limiter, dict = fresh_env()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.010))
        -- simulate the double release: inflight is now 0
        assert.True(limiter:release(0.010))
        assert.are.equal(0, dict._data["al:1:payments:inflight"])
        assert.are.equal(1, limiter.anomalies.negative_inflight)
    end)

    it("does not repair another worker's negative hole", function()
        local limiter, dict = fresh_env()
        -- four unrepaired excess releases already sit in the counter
        dict._data["al:1:payments:inflight"] = -4
        assert.True(limiter:release(0.010))
        -- this call subtracted 1 and adds 1 back; the pre-existing hole stays
        assert.are.equal(-4, dict._data["al:1:payments:inflight"])
        assert.are.equal(1, limiter.anomalies.negative_inflight)
    end)

    it("repairs a negative rollback by one, not by the whole hole", function()
        local limiter, dict = fresh_env({ initial_limit = 1, max_limit = 1,
            min_limit = 1 })
        assert.True(limiter:try_acquire())
        local incr = dict.incr
        dict.incr = function(d, key, delta, init, ttl)
            local n, err = incr(d, key, delta, init, ttl)
            if key == "al:1:payments:inflight" and delta == 1 and n == 2 then
                -- concurrent releases drain the counter before rollback
                incr(d, key, -3)
            end
            return n, err
        end
        local ok, err = limiter:try_acquire()
        dict.incr = incr
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        -- rollback observed -2 and added back its own 1, leaving -1
        assert.are.equal(-1, dict._data["al:1:payments:inflight"])
        assert.are.equal(1, limiter.anomalies.negative_inflight)
    end)

    it("negative-inflight repair keeps a sibling's concurrent admission", function()
        local limiter, dict = fresh_env()
        -- inflight is 0; a double release drives it to -1, and another
        -- worker admits (incr +1) before the repair runs
        local incr = dict.incr
        local injected = false
        dict.incr = function(d, key, delta, init)
            local n, err = incr(d, key, delta, init)
            if not injected and key == "al:1:payments:inflight" and n == -1 then
                injected = true
                incr(d, key, 1) -- the sibling's admission
            end
            return n, err
        end
        assert.True(limiter:release(0.010))
        dict.incr = incr
        -- set(0) would have erased the sibling's slot; incr(+1) keeps it
        assert.are.equal(1, dict._data["al:1:payments:inflight"])
        assert.are.equal(1, limiter.anomalies.negative_inflight)
    end)

    for _, mode in ipairs({ "fail_closed", "fail_open" }) do
        it("never reconstructs sibling holdings after eviction under " .. mode,
            function()
                local a, dict = fresh_env({ initial_limit = 2, max_limit = 2,
                    failure_mode = mode })
                -- A second worker-local instance shares the same dictionary.
                runtime.registry = {}
                runtime.order = {}
                local b = assert(adaptive.new({ name = "payments",
                    shared_dict = "adaptive_limit", initial_limit = 2,
                    max_limit = 2, failure_mode = mode }))
                assert(adaptive.start())
                assert.True(a:try_acquire())
                assert.True(b:try_acquire())
                dict:delete(a.K_inflight)

                for _ = 1, 2 do
                    local ok, err = a:try_acquire()
                    assert.is_nil(ok)
                    assert.are.equal(errors.INTERNAL_ERROR, err)
                    assert.is_nil(dict:get(a.K_inflight))
                end
                ngx.ctx = {}
                local ok, err = a:access()
                if mode == "fail_open" then
                    assert.True(ok)
                    assert.are.equal(3, ngx.ctx[a._ctx_key])
                    assert.True(a:log())
                else
                    assert.is_nil(ok)
                    assert.are.equal(errors.INTERNAL_ERROR, err)
                end
                for _, worker in ipairs({ a, b }) do
                    local released, rerr = worker:release(0.010)
                    assert.is_nil(released)
                    assert.are.equal(errors.INTERNAL_ERROR, rerr)
                    assert.are.equal(1, worker._inflight)
                end
                assert.is_nil(dict:get(a.K_inflight))
                assert.are.equal(2, a._inflight + b._inflight)
            end)
    end

    it("surfaces a non-finite inflight counter as an internal error, never admits, never resets",
        function()
            for _, garbage in ipairs({ -math.huge, 0 / 0, math.huge }) do
                local limiter, dict = fresh_env()
                dict._data["al:1:payments:inflight"] = garbage
                -- -inf + 1 == -inf would otherwise admit forever
                local ok, err = limiter:try_acquire()
                assert.falsy(ok, tostring(garbage))
                assert.are.equal(errors.INTERNAL_ERROR, err)
                assert.are.equal(1, limiter.anomalies.inflight_corrupted)
                assert.are.equal(1, limiter.internal_errors)
                assert.are.equal(0, limiter._inflight)
                -- the key is left for the operator: no unsynchronized set
                local v = dict._data["al:1:payments:inflight"]
                assert.True(v ~= v or v == garbage)

                local rok, rerr = limiter:release(0.01)
                assert.falsy(rok)
                assert.are.equal(errors.INTERNAL_ERROR, rerr)
                assert.are.equal(2, limiter.anomalies.inflight_corrupted)
            end
        end)

    it("surfaces a non-numeric inflight counter and follows failure_mode",
        function()
            local limiter, dict = fresh_env()
            dict._data["al:1:payments:inflight"] = "garbage"
            local ok, err = limiter:try_acquire()
            assert.falsy(ok)
            assert.are.equal(errors.INTERNAL_ERROR, err)
            assert.are.equal(1, limiter.anomalies.inflight_corrupted)
            assert.are.equal("garbage", dict._data["al:1:payments:inflight"])

            -- lifecycle: fail_open admits without a slot, fail_closed sheds
            ngx.ctx = {}
            assert.True(limiter:access())
            assert.are.equal(3, ngx.ctx["alim:payments"])
            local closed = fresh_env({ failure_mode = "fail_closed" })
            ngx.shared.adaptive_limit._data["al:1:payments:inflight"] = "garbage"
            ngx.ctx = {}
            local cok, cerr = closed:access()
            assert.falsy(cok)
            assert.are.equal(errors.INTERNAL_ERROR, cerr)
        end)

    it("treats a limit above max_limit (or inf) as corrupted", function()
        local limiter, dict = fresh_env()
        dict._data["al:1:payments:limit"] = math.huge
        for _ = 1, 10 do
            assert.True(limiter:try_acquire())
        end
        local ok, err = limiter:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        assert.are.equal(1, limiter.anomalies.limit_corrupted)
        assert.are.equal(10, dict._data["al:1:payments:limit"])
    end)

    it("re-seeds from the last observed limit when the key disappears", function()
        local limiter, dict = fresh_env()
        assert.True(limiter:try_acquire())
        local last = limiter._last_limit
        dict._data["al:1:payments:limit"] = nil
        -- next admission must re-seed, not admit unbounded
        for i = 1, last do
            if i > 1 then
                assert.True(limiter:try_acquire())
            end
        end
        -- inflight was 1, now filled to `last` again
        local ok, err = limiter:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        assert.are.equal(1, limiter.anomalies.limit_missing)
        assert.are.equal(last, dict._data["al:1:payments:limit"])
    end)

    it("records observations into the fixed-size stats struct", function()
        local limiter, _ = fresh_env()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.020, "success"))
        local s = limiter.stats
        assert.are.equal(1, s.sample_count)
        assert.True(math.abs(s.latency_sum - 0.020) < 1e-12)
        assert.are.equal(1, s.success)
        assert.are.equal(1000.0, s.last_completion)
        assert.are.equal(1, s.admitted_total)
    end)

    it("does not sample latency for client aborts but still releases", function()
        local limiter, dict = fresh_env()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(9.999, "aborted"))
        local s = limiter.stats
        assert.are.equal(0, s.sample_count) -- truncated duration: no sample
        assert.are.equal(1, s.aborted)
        assert.are.equal(0, dict._data["al:1:payments:inflight"])
    end)

    it("ignores 'ignored' outcomes entirely", function()
        local limiter, dict = fresh_env()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.5, "ignored"))
        local s = limiter.stats
        assert.are.equal(0, s.sample_count)
        assert.are.equal(0, s.success)
        assert.are.equal(0, dict._data["al:1:payments:inflight"])
    end)

    it("releases the slot on an unknown outcome and drops the observation",
        function()
            local limiter, dict = fresh_env()
            assert.True(limiter:try_acquire())
            assert.True(limiter:release(0.1, "totally_broken"))
            -- the slot never leaks over a typo; the sample is not recorded
            assert.are.equal(0, limiter._inflight)
            assert.are.equal(0, dict._data["al:1:payments:inflight"])
            assert.are.equal(0, limiter.stats.completions)
            assert.are.equal(1, limiter.anomalies.bad_outcome)
        end)

    it("does not sample malformed latency but still releases", function()
        local limiter = fresh_env()
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(-5, "success"))
        assert.are.equal(0, limiter.stats.sample_count)
        assert.are.equal(1, limiter.anomalies.bad_latency)

        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0 / 0, "success"))
        assert.are.equal(0, limiter.stats.sample_count)
        assert.are.equal(2, limiter.anomalies.bad_latency)
    end)

    it("preserves a learned limit across a simulated reload", function()
        local limiter, dict = fresh_env()
        -- simulate controller-published state (float + integer)
        dict._data["al:1:payments:limit"] = 7
        dict._data["al:1:payments:limit_f"] = 7.35
        -- fresh worker VM: reset registries, keep the dict
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        local limiter2 = assert(adaptive.new({ name = "payments",
            shared_dict = "adaptive_limit", initial_limit = 10,
            min_limit = 1, max_limit = 10 }))
        assert(adaptive.start())
        assert.True(math.abs(limiter2._last_limit - 7.35) < 1e-9)
        -- and the schema marker was not recreated
        assert.are.equal("1", dict._data["adaptive_limit:schema"])
    end)

    it("refuses incompatible shared state schema", function()
        ngx.reset()
        local dict = ngx.make_dict()
        ngx.shared.adaptive_limit = dict
        dict._data["adaptive_limit:schema"] = "9"
        runtime.registry = {}
        runtime.order = {}
        local limiter = assert(adaptive.new({ name = "payments",
            shared_dict = "adaptive_limit" }))
        local ok, err = adaptive.start()
        assert.falsy(ok)
        assert.match("schema", err, 1, true)
        -- no state was reseeded under the foreign schema
        assert.Nil(dict._data["al:1:payments:limit"])
    end)

    it("re-seeds an integer limit even when _last_limit was adopted as a float", function()
        local _, dict = fresh_env()
        dict._data["al:1:payments:limit"] = 7
        dict._data["al:1:payments:limit_f"] = 7.85
        runtime.started = false
        runtime.registry = {}
        runtime.order = {}
        local limiter2 = assert(adaptive.new({ name = "payments",
            shared_dict = "adaptive_limit", initial_limit = 10,
            min_limit = 1, max_limit = 10 }))
        assert(adaptive.start())
        -- delete K_limit before first try_acquire
        dict._data["al:1:payments:limit"] = nil
        assert.True(limiter2:try_acquire())
        assert.are.equal(7, dict._data["al:1:payments:limit"])
    end)

    it("refuses a limiter created after start() until start() initializes it", function()
        fresh_env()
        local late = assert(adaptive.new({ name = "late",
            shared_dict = "adaptive_limit", initial_limit = 5 }))
        local ok, err = late:try_acquire()
        assert.falsy(ok)
        assert.are.equal(errors.NOT_STARTED, err)
        assert.True(adaptive.start())
        assert.True(late:try_acquire())
        assert.True(late:release(0.01, "success"))
    end)

    it("dry_run keeps slots and counts would_reject_total without shedding", function()
        local limiter, dict = fresh_env({ initial_limit = 2, max_limit = 2,
            dry_run = true })
        assert.True(limiter:try_acquire())
        assert.True(limiter:try_acquire())
        -- 3rd request exceeds limit=2: admitted in dry_run, slot kept
        assert.True(limiter:try_acquire())
        assert.are.equal(3, dict._data["al:1:payments:inflight"])
        assert.are.equal(3, limiter._inflight)
        assert.are.equal(1, limiter.stats.would_reject_total)
        assert.are.equal(1, limiter.stats.rejected_total)
        for _ = 1, 3 do
            assert.True(limiter:release(0.01, "success"))
        end
        assert.are.equal(0, dict._data["al:1:payments:inflight"])
        assert.True(limiter:state().dry_run)
        assert.are.equal(1, limiter:state().would_reject_total)
    end)

    it("enforces priority_thresholds and reserves headroom for high priority", function()
        local limiter, dict = fresh_env({
            initial_limit = 10, min_limit = 1, max_limit = 10,
            priority_thresholds = { low = 0.5, normal = 0.8, high = 1.0 },
        })
        -- Fill 5 slots with low priority
        for _ = 1, 5 do
            assert.True(limiter:try_acquire("low"))
        end
        -- 6th low-priority request sheds at floor(10 * 0.5) = 5
        local ok, err = limiter:try_acquire("low")
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        -- Normal priority still gets slots 6..8
        for _ = 1, 3 do
            assert.True(limiter:try_acquire("normal"))
        end
        ok, err = limiter:try_acquire("normal")
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        -- High priority gets the last 2 reserved slots (9..10)
        assert.True(limiter:try_acquire("high"))
        assert.True(limiter:try_acquire("high"))
        ok, err = limiter:try_acquire("high")
        assert.falsy(ok)
        assert.are.equal(errors.REJECTED, err)
        assert.are.equal(10, dict._data["al:1:payments:inflight"])
        -- Unknown priority fails safe to full limit and counts anomaly
        assert.True(limiter:release(0.01, "success"))
        assert.True(limiter:try_acquire("typo"))
        assert.are.equal(1, limiter.anomalies.bad_priority)
    end)

    it("caches limit locally within limit_cache_ttl to avoid per-request shdict gets", function()
        local limiter, dict = fresh_env({ limit_cache_ttl = 0.5 })
        local gets = 0
        local real_get = dict.get
        dict.get = function(d, k)
            if k == limiter.K_limit then gets = gets + 1 end
            return real_get(d, k)
        end
        for _ = 1, 5 do
            assert.True(limiter:try_acquire())
            assert.True(limiter:release(0.01, "success"))
        end
        -- adopt_shared_state seeded the cache at ngx._now = 1000.0 -> 0 dict gets!
        assert.are.equal(0, gets)
        -- Past TTL: next try_acquire refreshes from shdict once
        ngx._now = 1001.0
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.01, "success"))
        assert.are.equal(1, gets)
        assert.True(limiter:try_acquire())
        assert.True(limiter:release(0.01, "success"))
        assert.are.equal(1, gets)
        dict.get = real_get
    end)
end)
