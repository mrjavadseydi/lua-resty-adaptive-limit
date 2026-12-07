-- Gradient2 unit tests. Every numeric expectation is hand-computed from
-- the equations documented in lib/resty/adaptive_limit/controller/
-- gradient2.lua; epsilon is 1e-9 (differences below double-precision
-- noise for these inputs).

local g2 = require "resty.adaptive_limit.controller.gradient2"
local common = require "resty.adaptive_limit.controller.common"

local function base_cfg()
    return {
        min_samples = 20,
        sample_alpha = 0.5,
        baseline_alpha = 0.05,
        rtt_tolerance = 2.0,
        min_gradient = 0.5,
        smoothing = 0.5,
        headroom_min = 1,
        headroom_max = 50,
        min_limit = 1,
        max_limit = 2000,
        overload_min_samples = 20,
        overload_failure_ratio = 0.10,
        overload_backoff = 0.80,
    }
end

local function healthy_window(sc, mean)
    sc = sc or 1000
    return { sample_count = sc, mean_rtt = mean or 0.020,
        completions = sc, rejected_count = 1 }
end

local function near(a, b, eps)
    return math.abs(a - b) < (eps or 1e-6)
end

-- the controller's output as the next window's input (what the wiring does)
local function state_of(next_state)
    return { limit = next_state.limit, long_rtt = next_state.long_rtt,
        short_rtt = next_state.short_rtt, gradient = next_state.gradient,
        probe_restore = next_state.probe_restore,
        probe_start = next_state.probe_start,
        probe_due = next_state.probe_due }
end

describe("gradient2", function()
    it("grows by smoothing * headroom on a healthy window", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(1000, 0.020), base_cfg()))
        -- short' = 0.020; long' = 0.020; gradient = clamp(2.0) = 1.0
        -- headroom = sqrt(100) = 10; candidate = 110
        -- limit' = 100*0.5 + 110*0.5 = 105
        assert.are.equal(105.0, next_state.limit)
        assert.are.equal(1.0, next_state.gradient)
        assert.True(near(next_state.long_rtt, 0.020))
        assert.True(near(next_state.short_rtt, 0.020))
    end)

    it("does not shed within rtt_tolerance", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        -- mean 1.5x baseline: short' = 0.025, long' = 0.02025
        -- gradient = clamp(2 * 0.02025 / 0.025 = 1.62, 0.5, 1) = 1.0
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(1000, 0.030), base_cfg()))
        assert.are.equal(1.0, next_state.gradient)
        assert.are.equal(105.0, next_state.limit)
    end)

    it("sheds when queueing exceeds rtt_tolerance", function()
        -- State already tracking a 3x RTT episode (short EWMA caught up).
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.060 }
        -- short' = 0.060; long' = 0.020 (frozen: the window is saturated)
        -- gradient = clamp(2*0.020/0.060 = 0.6666.., 0.5, 1) = 0.6666..
        -- congested (gradient < 1): headroom suppressed -> candidate = 66.666..
        -- limit' = 50 + 33.333.. = 83.333..
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(1000, 0.060), base_cfg()))
        assert.True(near(next_state.gradient, 0.6666666666666666))
        assert.True(near(next_state.limit, 83.33333333333333))
        assert.True(near(next_state.long_rtt, 0.020))
    end)

    it("learns the baseline only from app-limited windows", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(1000, 0.060)
        m.rejected_count = 0
        -- short' = 0.040; long' = 0.05*0.040 + 0.95*0.020 = 0.021
        local next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.True(near(next_state.long_rtt, 0.021))
        -- the same window under saturation: the limit shapes the latency,
        -- learning it would ratchet (simulation I)
        m.rejected_count = 1
        next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.True(near(next_state.long_rtt, 0.020))
    end)

    it("probes the baseline under saturation every probe_interval windows", function()
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.5
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.044 }
        -- window 29: normal update, no probe
        local m = healthy_window(1000, 0.044)
        m.window = 29
        local s1 = assert(common.safe_update(g2, state, m, cfg))
        assert.is_nil(s1.probe_restore)
        -- window 30: normal update (gradient = 2*0.020/0.044 = 0.9090..,
        -- headroom suppressed when congested -> limit' = 50 + 100*0.9090..*0.5
        -- = 95.4545..), then published for the probe at probe_fraction x
        -- the Little's-law capacity estimate: 95.4545.. * 0.5 * (0.020 /
        -- 0.044) = 21.6942..
        m.window = 30
        local s2 = assert(common.safe_update(g2, state, m, cfg))
        assert.True(near(s2.probe_restore, 95.45454545454545))
        assert.True(near(s2.limit, 21.694214876033058))
        assert.are.equal(30, s2.probe_start)
        -- window 31 is polluted by pre-probe admissions: held at the
        -- probe limit, nothing learned
        m.window = 31
        m.mean_rtt = 0.030
        local s3 = assert(common.safe_update(g2, state_of(s2), m, cfg))
        assert.True(s3.held)
        assert.True(near(s3.limit, 21.694214876033058))
        assert.True(near(s3.long_rtt, 0.020))
        assert.True(near(s3.short_rtt, 0.044))
        -- window 32 ran entirely at the probe limit and restores it.
        -- 0.025 fell with the cut almost as far as a still-queued probe
        -- would (Little's law: 0.5 x 0.044 = 0.022): no evidence of a
        -- slower backend, so the baseline is not raised
        m.window = 32
        m.mean_rtt = 0.025
        local s4 = assert(common.safe_update(g2, state_of(s3), m, cfg))
        assert.is_nil(s4.probe_restore)
        assert.True(near(s4.limit, 95.45454545454545))
        assert.True(near(s4.long_rtt, 0.020))
        -- latency that did not fall with concurrency is service time
        m.mean_rtt = 0.040
        local up = assert(common.safe_update(g2, state_of(s3), m, cfg))
        assert.True(near(up.long_rtt, 0.040))
        -- a probe slower than before the cut is a capacity change during
        -- the probe (queueing), not service time: not learned either
        m.mean_rtt = 0.080
        local high = assert(common.safe_update(g2, state_of(s3), m, cfg))
        assert.True(near(high.long_rtt, 0.020))
        -- a lower probe is always learned
        m.mean_rtt = 0.015
        local down = assert(common.safe_update(g2, state_of(s3), m, cfg))
        assert.True(near(down.long_rtt, 0.015))
        m.mean_rtt = 0.025
        -- app-limited windows never probe: the baseline learns directly
        m.window = 60
        m.rejected_count = 0
        assert.is_nil(common.safe_update(g2, state, m, cfg).probe_restore)
        m.rejected_count = 1
        -- an overloaded probe window takes backoff at the reduced limit
        m.window = 32
        m.overload_count = 500
        local s5 = assert(common.safe_update(g2, state_of(s3), m, cfg))
        assert.is_nil(s5.probe_restore)
        assert.True(s5.limit < s3.limit)
        assert.True(near(s5.long_rtt, 0.020))
    end)

    it("backs off faster on explicit overload windows and freezes the baseline", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(100, 0.060)
        m.overload_count = 20 -- ratio 0.2 > 0.10
        -- overloaded: long frozen at 0.020; short' = 0.040
        -- gradient = clamp(2*0.020/0.040 = 1.0) = 1.0; candidate = 110
        -- backoff: candidate = min(110, 100*0.8) = 80; limit' = 50+40 = 90
        local next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.are.equal(90.0, next_state.limit)
        assert.True(near(next_state.long_rtt, 0.020)) -- frozen, not poisoned
    end)

    it("gates backoff on overload.min_samples", function()
        local cfg = base_cfg()
        cfg.overload_min_samples = 30
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(25, 0.060)
        m.overload_count = 20 -- ratio 0.8 > 0.10 but sc < overload_min_samples
        -- backoff must not fire; baseline is still frozen (strong signals)
        -- gradient = 1.0; candidate = 110; limit' = 105
        local next_state = assert(common.safe_update(g2, state, m, cfg))
        assert.are.equal(105.0, next_state.limit)
        assert.True(near(next_state.long_rtt, 0.020))
    end)

    it("holds exactly when samples are insufficient", function()
        local state = { limit = 137.5, long_rtt = 0.021, short_rtt = 0.023 }
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(19, 0.5), base_cfg()))
        assert.True(next_state.held)
        assert.are.equal(137.5, next_state.limit)
        assert.True(near(next_state.long_rtt, 0.021))
        assert.True(near(next_state.short_rtt, 0.023))
    end)

    it("holds exactly on a zero-sample window", function()
        local state = { limit = 137.5, long_rtt = 0.021, short_rtt = 0.023 }
        local next_state = assert(common.safe_update(g2, state,
            { sample_count = 0 }, base_cfg()))
        assert.True(next_state.held)
        assert.are.equal(137.5, next_state.limit)
    end)

    it("backs off on explicit failures even without latency samples", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local next_state = assert(common.safe_update(g2, state, {
            sample_count = 0,
            completions = 100,
            connect_error_count = 100,
        }, base_cfg()))
        assert.are.equal(90, next_state.limit)
        assert.are.equal(0.020, next_state.long_rtt)
        assert.are.equal(0.020, next_state.short_rtt)
    end)

    it("does not grow when demand has not reached the current limit", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(100, 0.020)
        m.rejected_count = 0
        local next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.are.equal(100, next_state.limit)
    end)

    it("seeds RTT state from the first sufficient window", function()
        local state = { limit = 50 } -- no RTT state yet (cold start)
        -- short = 0.020 (seed); long = 0.020 (seed); gradient = 1.0
        -- headroom = sqrt(50) = 7.0710678..; candidate = 57.0710678..
        -- limit' = 25 + 28.5355339.. = 53.5355339..
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(100, 0.020), base_cfg()))
        assert.True(near(next_state.limit, 53.53553390593274))
        assert.True(near(next_state.long_rtt, 0.020))
        assert.True(near(next_state.short_rtt, 0.020))
    end)

    it("treats zero RTT as healthy without dividing by zero", function()
        local state = { limit = 100, long_rtt = 0, short_rtt = 0 }
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(100, 0), base_cfg()))
        assert.are.equal(1.0, next_state.gradient)
        assert.are.equal(105.0, next_state.limit)
        -- a zero sample must not become the baseline
        assert.is_nil(next_state.long_rtt)
        assert.is_nil(next_state.short_rtt)
    end)

    it("does not floor the gradient after a zero-RTT window", function()
        local cfg = base_cfg()
        local state = { limit = 50 }
        local zero = healthy_window(100, 0)
        zero.rejected_count = 1
        local seeded = assert(common.safe_update(g2, state, zero, cfg))
        assert.are.equal(1.0, seeded.gradient)
        assert.is_nil(seeded.long_rtt)
        -- the next real sample is the first baseline, not a 4x spike
        local m = healthy_window(100, 0.020)
        local next_state = assert(common.safe_update(g2, state_of(seeded),
            m, cfg))
        assert.are.equal(1.0, next_state.gradient)
        assert.True(near(next_state.long_rtt, 0.020))
        assert.True(next_state.limit > seeded.limit)
    end)

    it("ignores a zero-mean window once a baseline exists", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(100, 0)
        m.rejected_count = 0
        local next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.True(near(next_state.long_rtt, 0.020))
        assert.True(near(next_state.short_rtt, 0.020))
        assert.are.equal(1.0, next_state.gradient)
        assert.are.equal(100, next_state.limit) -- no rejections, no headroom
    end)

    it("starts a probe only while latency is steady", function()
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.5
        -- saturation just began: the window reads 0.100 while short_rtt
        -- is still 0.020, so short' = 0.060 lags the real latency and
        -- would be a wrong pre-probe reference; this probe is skipped
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(1000, 0.100)
        m.window = 30
        assert.is_nil(assert(common.safe_update(g2, state, m, cfg)).probe_restore)
        -- the same window once latency has settled starts it
        state.short_rtt = 0.100
        assert.True(assert(common.safe_update(g2, state, m, cfg)).probe_restore ~= nil)
    end)

    it("raises the baseline from a probe only within a fixed tolerance", function()
        -- probe_fraction 0.1: a probe reading 0.575 x the pre-probe RTT
        -- fell with the cut (it is not service time) even though it is
        -- above the Little's-law midpoint (1 + 0.1) / 2 = 0.55
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.1
        local probe = { limit = 2.6, long_rtt = 0.010, short_rtt = 0.0247,
            probe_restore = 26 }
        local m = healthy_window(1000, 0.0142)
        m.window = 32
        local ns = assert(common.safe_update(g2, probe, m, cfg))
        assert.is_nil(ns.probe_restore)
        assert.True(near(ns.long_rtt, 0.010))
        -- within 25% of the reference it is service time and is learned
        m.mean_rtt = 0.0210
        assert.True(near(assert(common.safe_update(g2, probe, m, cfg)).long_rtt, 0.0210))
    end)

    it("does not reseed a probe window that has not drained", function()
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.5
        cfg.sample_window = 1
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.044 }
        local m = healthy_window(1000, 0.044)
        m.window = 30
        local started = assert(common.safe_update(g2, state, m, cfg))
        assert.True(started.probe_restore ~= nil)
        -- RTT is 1.5s and the window is 1s: offset 2 is still pre-probe
        -- completions. Hold the reduced limit, keep the old baseline.
        m.window = 32
        m.mean_rtt = 1.5
        local held = assert(common.safe_update(g2, state_of(started), m, cfg))
        -- window 31 would be the polluted hold; 32 is offset 2
        assert.True(held.held)
        assert.True(near(held.long_rtt, started.long_rtt))
        assert.True(near(held.probe_restore, started.probe_restore))
        -- offset 3 has had ceil(1.5)+1 windows: the sample is clean
        m.window = 33
        m.mean_rtt = 0.040
        local learned = assert(common.safe_update(g2, state_of(held), m, cfg))
        assert.is_nil(learned.probe_restore)
        assert.True(near(learned.long_rtt, 0.040))
        assert.True(near(learned.limit, started.probe_restore))
    end)

    it("never exceeds max_limit", function()
        local state = { limit = 1998, long_rtt = 0.020, short_rtt = 0.020 }
        -- candidate = 1998 + sqrt(1998) = 2042.69..; limit' = 2020.34..
        -- clamped to 2000
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(100, 0.020), base_cfg()))
        assert.are.equal(2000, next_state.limit)
    end)

    it("never drops below min_limit", function()
        local cfg = base_cfg()
        cfg.min_limit = 2.5
        cfg.overload_backoff = 0.5
        local state = { limit = 3.0, long_rtt = 0.020, short_rtt = 0.200 }
        local m = healthy_window(1000, 0.200)
        m.overload_count = 200 -- ratio 0.2 > 0.10: overloaded
        -- baseline frozen at 0.020; short' = 0.200
        -- gradient = clamp(2*0.020/0.200 = 0.2, 0.5, 1) = 0.5
        -- headroom = clamp(sqrt(3.0) = 1.7320508, 1, 50)
        -- candidate = min(3.0*0.5 + 1.7320508, 3.0*0.5) = 1.5
        -- limit' = 3.0*0.5 + 1.5*0.5 = 2.25 -> clamped to 2.5
        local next_state = assert(common.safe_update(g2, state, m, cfg))
        assert.are.equal(2.5, next_state.limit)
    end)

    it("clamps the gradient at min_gradient under extreme queueing", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 1.0 }
        -- gradient = clamp(2*0.020/1.0 = 0.04, 0.5, 1) = 0.5
        -- congested: headroom suppressed -> candidate = 50; limit' = 75
        local next_state = assert(common.safe_update(g2, state,
            healthy_window(1000, 1.0), base_cfg()))
        assert.are.equal(0.5, next_state.gradient)
        assert.True(near(next_state.limit, 75.0))
    end)

    it("sheds small limits (<= 4) cleanly under latency congestion without growing", function()
        local cfg = base_cfg()
        for _, start_limit in ipairs({ 2, 3, 4, 10 }) do
            local state = { limit = start_limit, long_rtt = 0.020, short_rtt = 0.200 }
            local next_state = assert(common.safe_update(g2, state,
                healthy_window(1000, 0.200), cfg))
            assert.True(next_state.limit < start_limit,
                "limit " .. start_limit .. " did not shed: " .. next_state.limit)
        end
        -- Repeated congested windows drive limit all the way down to min_limit = 1
        local state = { limit = 4, long_rtt = 0.020, short_rtt = 0.200 }
        for _ = 1, 15 do
            state = state_of(assert(common.safe_update(g2, state,
                healthy_window(1000, 0.200), cfg)))
        end
        assert.True(state.limit < 1.1, "small limit stuck above min_limit: " .. state.limit)
    end)

    it("does not apply a stale gradient on failure-only backoff windows", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020, gradient = 0.5 }
        local next_state = assert(common.safe_update(g2, state, {
            sample_count = 0,
            completions = 100,
            overload_count = 100,
            rejected_count = 1,
        }, base_cfg()))
        -- Must use overload_backoff (0.80 -> candidate 80 -> limit 90), NOT
        -- stale gradient 0.5 (which would have given candidate 50 -> limit 75).
        assert.are.equal(90.0, next_state.limit)
    end)

    it("retries a deferred probe on the next steady window instead of waiting an interval", function()
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.5
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        -- Window 30: latency jumped to 0.100 (moving) -> probe deferred
        local m = healthy_window(1000, 0.100)
        m.window = 30
        local s1 = assert(common.safe_update(g2, state, m, cfg))
        assert.is_nil(s1.probe_restore)
        assert.True(s1.probe_due)
        -- Once short_rtt catches up on window 32, probe starts immediately
        local settled = state_of(s1)
        settled.short_rtt = 0.100
        m.window = 32
        local s2 = assert(common.safe_update(g2, settled, m, cfg))
        assert.is_not_nil(s2.probe_restore)
        assert.are.equal(32, s2.probe_start)
        assert.is_nil(s2.probe_due)
    end)

    it("staggers probe trigger windows with probe_offset and survives probe_interval changes", function()
        local cfg = base_cfg()
        cfg.probe_interval = 30
        cfg.probe_fraction = 0.5
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.044, probe_offset = 7 }
        local m = healthy_window(1000, 0.044)
        -- Window 30 is NOT aligned with offset 7 -> no probe
        m.window = 30
        assert.is_nil(assert(common.safe_update(g2, state, m, cfg)).probe_restore)
        -- Window 37 IS aligned with (37 - 7) % 30 == 0 -> probe starts
        m.window = 37
        local started = assert(common.safe_update(g2, state, m, cfg))
        assert.is_not_nil(started.probe_restore)
        assert.are.equal(37, started.probe_start)
        -- Change probe_interval mid-probe (e.g. reload 30 -> 7): window 38
        -- has 38 % 7 == 3, but probe_start = 37 keeps offset = 1 (drain hold!)
        cfg.probe_interval = 7
        m.window = 38
        local drained = assert(common.safe_update(g2, state_of(started), m, cfg))
        assert.True(drained.held)
        assert.is_not_nil(drained.probe_restore)
        -- Window 39 (offset = 2) restores cleanly
        m.window = 39
        m.mean_rtt = 0.040
        local done = assert(common.safe_update(g2, state_of(drained), m, cfg))
        assert.is_nil(done.probe_restore)
        assert.True(near(done.long_rtt, 0.040))
    end)

    it("does not let aborts poison the baseline", function()
        local state = { limit = 100, long_rtt = 0.020, short_rtt = 0.020 }
        local m = healthy_window(100, 0.030)
        m.aborted_count = 50 -- client aborts are not strong signals
        m.rejected_count = 0
        -- baseline updates normally: long' = 0.020 + 0.05*(0.025-0.020)
        --                          = 0.02025
        local next_state = assert(common.safe_update(g2, state, m, base_cfg()))
        assert.True(near(next_state.long_rtt, 0.02025))
    end)
end)
