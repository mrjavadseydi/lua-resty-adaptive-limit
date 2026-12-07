-- Validation boundary shared by all controllers.
--
-- Controllers are pure and assume validated input (documented in each
-- module); every caller — the controller wiring in the limiter and the
-- test/simulation harnesses — goes through safe_update(), which validates
-- the state and the measurement, runs the update, and validates the
-- result. A controller failure therefore can never reach the shared
-- state: the wiring holds the previous limit and counts an internal
-- error instead (invariant 9).

local ewma = require("resty.adaptive_limit.util.ewma")

local _M = {}

local math_huge = math.huge
local math_ceil = math.ceil

-- How many windows a probe may stay reduced while waiting for pre-probe
-- admissions to drain. Past this, restore the limit and keep the old
-- baseline rather than learn a still-queued RTT.
local PROBE_OFFSET_CAP = 4

-- Relative RTT difference still read as "the same latency" (measurement
-- noise around a steady value). Service time does not change when
-- concurrency is cut, so this does not scale with probe_fraction.
local PROBE_RTT_TOLERANCE = 0.25

local function same_rtt(a, b)
    return math.abs(a / b - 1) <= PROBE_RTT_TOLERANCE
end

function _M.is_finite(v)
    -- NaN fails the first check (NaN ~= NaN); +-inf fail the others.
    return v == v and v < math_huge and v > -math_huge
end

-- A latency the controller may learn from. Zero is not a baseline:
-- ngx.now() has millisecond resolution, so a window of sub-millisecond
-- completions records mean_rtt = 0, and the next real sample then floors
-- the gradient. Non-positive stored state is treated as "not seeded".
function _M.usable_rtt(v)
    return type(v) == "number" and _M.is_finite(v) and v > 0
end

-- Update short/long RTT from one window. A non-positive mean updates
-- nothing. long_rtt still seeds from the first usable window even when
-- that window rejected: demand above the limit with a healthy backend
-- is how a cold limiter learns, and refusing it leaves the gradient at
-- 1 until the next probe.
function _M.observe_rtt(state, m, cfg, overloaded)
    local short_rtt = _M.usable_rtt(state.short_rtt) and state.short_rtt or nil
    local long_rtt = _M.usable_rtt(state.long_rtt) and state.long_rtt or nil
    if m.sample_count < cfg.min_samples or not _M.usable_rtt(m.mean_rtt) then
        return short_rtt, long_rtt
    end
    if short_rtt == nil then
        short_rtt = m.mean_rtt
    else
        short_rtt = ewma(short_rtt, m.mean_rtt, cfg.sample_alpha)
    end
    local in_cooldown = state.probe_cooldown ~= nil and m.window ~= nil
        and m.window <= state.probe_cooldown
    if not overloaded and not in_cooldown
        and (m.rejected_count == 0 or long_rtt == nil) then
        long_rtt = ewma(long_rtt, short_rtt, cfg.baseline_alpha)
    end
    return short_rtt, long_rtt
end

local function is_count(v)
    return type(v) == "number" and _M.is_finite(v)
        and v >= 0 and v % 1 == 0
end

-- Validate controller state. long_rtt/short_rtt may be nil before the
-- first sufficient window (controllers seed them from the first real
-- measurement; nothing is invented before that).
function _M.validate_state(state, cfg)
    if type(state) ~= "table" then
        return nil, "state must be a table"
    end
    local limit = state.limit
    if type(limit) ~= "number" or not _M.is_finite(limit)
        or limit < cfg.min_limit or limit > cfg.max_limit then
        return nil, "invalid limit"
    end
    local rtt = state.long_rtt
    if rtt ~= nil and (type(rtt) ~= "number" or not _M.is_finite(rtt) or rtt < 0) then
        return nil, "invalid long_rtt"
    end
    rtt = state.short_rtt
    if rtt ~= nil and (type(rtt) ~= "number" or not _M.is_finite(rtt) or rtt < 0) then
        return nil, "invalid short_rtt"
    end
    local pr = state.probe_restore
    if pr ~= nil and (type(pr) ~= "number" or not _M.is_finite(pr)
        or pr < cfg.min_limit or pr > cfg.max_limit) then
        return nil, "invalid probe_restore"
    end
    local ps = state.probe_start
    if ps ~= nil and not is_count(ps) then
        return nil, "invalid probe_start"
    end
    local po = state.probe_offset
    if po ~= nil and not is_count(po) then
        return nil, "invalid probe_offset"
    end
    local pd = state.probe_due
    if pd ~= nil and type(pd) ~= "boolean" then
        return nil, "invalid probe_due"
    end
    local pc = state.probe_cooldown
    if pc ~= nil and not is_count(pc) then
        return nil, "invalid probe_cooldown"
    end
    return true
end

-- Validate a window measurement, returning a normalized measurement or
-- nil + reason. Corruption detection bounds the outcome-class counts and
-- the sample count by the number of completed (non-ignored) outcomes —
-- never by the sample count itself: aborted outcomes and unusable
-- latencies are completions but not samples, so a legitimate abort-heavy
-- window has class counts exceeding sample_count. The wiring always
-- supplies completions and rejected_count; direct callers may omit them,
-- in which case the sum checks are skipped.
function _M.validate_measurement(m, _cfg)
    if type(m) ~= "table" then
        return nil, "measurement must be a table"
    end
    local sc = m.sample_count
    if not is_count(sc) then
        return nil, "invalid sample_count"
    end

    local mean = m.mean_rtt or 0
    if sc > 0 then
        if type(mean) ~= "number" or not _M.is_finite(mean) or mean < 0 then
            return nil, "invalid mean_rtt"
        end
    else
        mean = 0
    end

    local ovl = m.overload_count or 0
    local tmo = m.timeout_count or 0
    local cer = m.connect_error_count or 0
    local err = m.error_count or 0
    local abt = m.aborted_count or 0
    local rej = m.rejected_count or 0
    if not is_count(ovl) or not is_count(tmo) or not is_count(cer)
        or not is_count(err) or not is_count(abt) or not is_count(rej) then
        return nil, "invalid outcome counts"
    end

    local win = m.window
    if win ~= nil and not is_count(win) then
        return nil, "invalid window"
    end

    local cmp = m.completions
    if cmp ~= nil then
        if not is_count(cmp) then
            return nil, "invalid completions"
        end
        if sc > cmp then
            return nil, "sample_count exceeds completions"
        end
        if ovl + tmo + cer + err + abt > cmp then
            return nil, "outcome counts exceed completions"
        end
    end

    return {
        sample_count = sc,
        mean_rtt = mean,
        overload_count = ovl,
        timeout_count = tmo,
        connect_error_count = cer,
        error_count = err,
        aborted_count = abt,
        rejected_count = rej,
        completions = cmp,
        window = win,
    }
end

-- Baseline probe (design.md §8). Under saturated demand (rejections in
-- the window) the limit itself shapes the observed latency, so a baseline
-- learned from such windows normalizes the very queue the controller is
-- supposed to shed: gradient 1.0, headroom growth, more queue, higher
-- baseline — a ratchet that only failures stop. Both controllers
-- therefore learn the baseline only from app-limited windows, and under
-- saturation re-measure it by probing: every probe_interval windows the
-- limit is published at limit * probe_fraction for two windows; the
-- first is polluted by requests admitted under the old limit (the
-- publish lands aggregation_grace into it), the second is the clean
-- measurement and re-seeds the baseline. Window phases come from the
-- shared window number, so every worker agrees without extra state.
--
-- probe_step(state, m, cfg, overloaded) returns the complete next state
-- when this window belongs to a probe (the caller returns it as-is), or
-- nil when the normal update runs. probe_start(next_state, m, cfg)
-- turns a normal update into the start of a probe when one is due.
-- The window the reduced limit is published into is polluted. Later
-- windows reseed only once sample_window has had time to drain one RTT
-- of pre-probe admissions; otherwise the probe limit is held (up to
-- PROBE_OFFSET_CAP) and then restored without learning the queued RTT.
local function hold_probe(state, restore, probe_start)
    return {
        limit = state.limit,
        long_rtt = _M.usable_rtt(state.long_rtt) and state.long_rtt or nil,
        short_rtt = _M.usable_rtt(state.short_rtt) and state.short_rtt or nil,
        gradient = state.gradient,
        probe_restore = restore,
        probe_start = probe_start,
        held = true,
    }
end

-- The baseline a clean probe window teaches. A probe may always lower
-- it. Raising it needs evidence that the probe measured service time,
-- which does not change when concurrency is cut: the probe RTT must be
-- the same latency as the pre-probe RTT (probes start only when that is
-- steady, see probe_start). A saturated backend serves at a fixed rate,
-- so a probe still above capacity reads about probe_fraction x the
-- pre-probe RTT (Little's law) and fails low; a capacity drop during the
-- probe makes it read higher than before the cut and fails high.
-- Learning either queued RTT makes the gradient read 1 and the headroom
-- ratchet the limit up. Refusing a genuine raise only shrinks the limit
-- until a later probe, measured entirely in the new regime, passes.
local function probe_baseline(state, mean)
    local prior = _M.usable_rtt(state.long_rtt) and state.long_rtt or nil
    local pre = _M.usable_rtt(state.short_rtt) and state.short_rtt or nil
    if prior == nil or pre == nil or mean <= prior or same_rtt(mean, pre) then
        return mean
    end
    return prior
end

local function restore_probe(state, restore, long_rtt, m, cfg)
    -- Restoring from a reduced probe limit opens (1 - probe_fraction) * limit
    -- empty slots at once; during the refill window(s) rejected_count can
    -- temporarily drop to 0 while slow pre-probe stragglers are still
    -- completing. Freeze app-limited long_rtt updates through that refill.
    local cooldown
    if m and m.window ~= nil and restore > state.limit
        and cfg and type(cfg.sample_window) == "number" and cfg.sample_window > 0 then
        local rtt = _M.usable_rtt(state.short_rtt) and state.short_rtt or 0
        local win_span = math_ceil(rtt / cfg.sample_window)
        if win_span < 1 then
            win_span = 1
        end
        cooldown = m.window + win_span
    end
    return {
        limit = restore,
        long_rtt = long_rtt,
        short_rtt = _M.usable_rtt(state.short_rtt) and state.short_rtt or nil,
        gradient = state.gradient,
        probe_cooldown = cooldown,
        held = false,
    }
end

-- True when completions in this probe window were admitted under the
-- reduced limit. A completion was admitted about one RTT earlier — and
-- pre-probe admissions experienced at least the pre-probe short_rtt — so
-- window offset k (1 = the window the probe was published into) is clean
-- only once k >= ceil(max(mean, pre) / sample_window) + 1. Checking only
-- mean lets a half-drained mix of fast probe requests and slow pre-probe
-- stragglers look "drained" prematurely. Callers that do not pass
-- sample_window keep the historical "offset >= 2" rule.
local function probe_drained(mean, pre, sample_window, offset)
    if type(sample_window) ~= "number" or not (sample_window > 0) then
        return offset >= 2
    end
    if not _M.usable_rtt(mean) then
        return false
    end
    local drain_rtt = mean
    if _M.usable_rtt(pre) and pre > drain_rtt then
        drain_rtt = pre
    end
    local need = math_ceil(drain_rtt / sample_window) + 1
    if need < 2 then
        need = 2
    end
    return offset >= need
end

function _M.probe_step(state, m, cfg, overloaded)
    local restore = state.probe_restore
    local interval = cfg.probe_interval or 0
    if restore == nil then
        return nil
    end
    local long_rtt = _M.usable_rtt(state.long_rtt) and state.long_rtt or nil
    -- Strong overload takes the normal backoff path at the reduced limit,
    -- also when probing was just disabled (reload with a stranded probe).
    -- A weak one (too few completions to back off) must not: the normal
    -- path would hold without probe_restore and strand the reduced limit.
    if overloaded and (m.completions or m.sample_count)
        >= cfg.overload_min_samples then
        return nil
    end
    if interval <= 0 then
        return restore_probe(state, restore, long_rtt, m, cfg)
    end
    if m.window == nil then
        return nil
    end
    local probe_start = state.probe_start
    local offset
    if probe_start ~= nil then
        offset = m.window - probe_start
        -- Out-of-order window or skipped full cycle: restore without
        -- learning from whatever window happened to land here.
        if offset <= 0 or offset >= interval then
            return restore_probe(state, restore, long_rtt, m, cfg)
        end
    else
        -- Legacy state without probe_start (or unit-test fixtures): fall
        -- back to modulo phase so reload from 0.2.1 stays compatible.
        offset = m.window % interval
        if offset == 0 then
            return restore_probe(state, restore, long_rtt, m, cfg)
        end
    end
    -- The publish lands in the next window; that window is polluted by
    -- admissions taken at the old limit.
    if offset == 1 then
        return hold_probe(state, restore, probe_start)
    end

    local mean = m.mean_rtt
    if m.sample_count >= cfg.min_samples and not overloaded
        and _M.usable_rtt(mean)
        and probe_drained(mean, state.short_rtt, cfg.sample_window, offset) then
        return restore_probe(state, restore, probe_baseline(state, mean), m, cfg)
    end
    -- Undrained, too few samples, or a weak overload: keep the reduced
    -- limit so a later window can be the clean sample. Give up at the
    -- cap and restore the previous baseline unchanged.
    if offset < PROBE_OFFSET_CAP then
        return hold_probe(state, restore, probe_start)
    end
    return restore_probe(state, restore, long_rtt, m, cfg)
end

-- Determine whether a scheduled probe is due on this window (modulo the
-- per-limiter stagger offset) or deferred from an earlier unsteady window.
function _M.probe_is_due(state, m, cfg)
    local interval = cfg.probe_interval or 0
    if interval <= 0 or m.window == nil then
        return false
    end
    if state and state.probe_due then
        return true
    end
    local phase = (cfg.probe_offset or (state and state.probe_offset) or 0) % interval
    return (m.window - phase) % interval == 0
end

-- A probe starts only while latency is steady: its pre-probe reference
-- is the smoothed short_rtt, which lags a sudden change (load onset, a
-- capacity drop) and would let a queued probe pass as service time. A
-- moving or overloaded window marks probe_due so the next steady
-- saturated window retries without waiting another full probe_interval.
-- Carry post-probe refill cooldown across windows until m.window passes it.
function _M.active_cooldown(state, m)
    local pc = state and state.probe_cooldown
    if pc ~= nil and m and m.window ~= nil and m.window < pc then
        return pc
    end
    return nil
end

function _M.probe_start(next_state, m, cfg, overloaded, state)
    next_state.probe_cooldown = _M.active_cooldown(state, m)
    local interval = cfg.probe_interval or 0
    if interval <= 0 or m.window == nil then
        next_state.probe_due = nil
        return next_state
    end
    if m.rejected_count == 0 then
        -- App-limited window already updated long_rtt directly.
        next_state.probe_due = nil
        return next_state
    end
    if not _M.probe_is_due(state, m, cfg) then
        return next_state
    end
    if not overloaded and next_state.long_rtt ~= nil
        and _M.usable_rtt(m.mean_rtt) and _M.usable_rtt(next_state.short_rtt)
        and same_rtt(m.mean_rtt, next_state.short_rtt) then
        -- Cut below capacity, not just below the limit: at saturation
        -- Little's law puts capacity at limit * long_rtt / short_rtt. With
        -- a baseline inflated k times (a cold start into a saturated
        -- backend seeds it from a queued window) the probe still lands at
        -- k * probe_fraction x capacity, reads a lower RTT and lowers the
        -- baseline by probe_fraction; repeated probes converge to the
        -- uncongested RTT instead of re-measuring the same queue.
        local queue = math.min(1, next_state.long_rtt / next_state.short_rtt)
        next_state.probe_restore = next_state.limit
        next_state.probe_start = m.window
        next_state.probe_due = nil
        next_state.limit = math.max(cfg.min_limit,
            next_state.limit * cfg.probe_fraction * queue)
    elseif next_state.long_rtt ~= nil then
        -- Defer to the next steady saturated window rather than waiting
        -- an entire probe_interval.
        next_state.probe_due = true
    end
    return next_state
end

-- Repair a state table that failed validate_state (or wraps a limit whose
-- policy shrank across a reload) into one validate_state accepts: clamp
-- limit (and probe_restore) into [min_limit, max_limit] (falling back to
-- cfg.initial_limit / nil when non-numeric/non-finite), and drop
-- long_rtt/short_rtt when invalid rather than inventing a value. Returns
-- the repaired state and whether anything was actually changed.
function _M.repair_state(state, cfg)
    local repaired = false

    local limit = state.limit
    if type(limit) ~= "number" or not _M.is_finite(limit) then
        limit = cfg.initial_limit
        repaired = true
    elseif limit < cfg.min_limit then
        limit = cfg.min_limit
        repaired = true
    elseif limit > cfg.max_limit then
        limit = cfg.max_limit
        repaired = true
    end

    local long_rtt = state.long_rtt
    if long_rtt ~= nil and (type(long_rtt) ~= "number"
        or not _M.is_finite(long_rtt) or long_rtt < 0) then
        long_rtt = nil
        repaired = true
    end

    local short_rtt = state.short_rtt
    if short_rtt ~= nil and (type(short_rtt) ~= "number"
        or not _M.is_finite(short_rtt) or short_rtt < 0) then
        short_rtt = nil
        repaired = true
    end

    local pr = state.probe_restore
    if pr ~= nil then
        if type(pr) ~= "number" or not _M.is_finite(pr) then
            pr = nil
            repaired = true
        elseif pr < cfg.min_limit then
            pr = cfg.min_limit
            repaired = true
        elseif pr > cfg.max_limit then
            pr = cfg.max_limit
            repaired = true
        end
    end

    local ps = state.probe_start
    if ps ~= nil and (pr == nil or not is_count(ps)) then
        ps = nil
        repaired = true
    end

    local pd = state.probe_due
    if pd ~= nil and type(pd) ~= "boolean" then
        pd = nil
        repaired = true
    end

    local pc = state.probe_cooldown
    if pc ~= nil and not is_count(pc) then
        pc = nil
        repaired = true
    end

    return { limit = limit, long_rtt = long_rtt, short_rtt = short_rtt,
        probe_restore = pr, probe_start = ps, probe_due = pd,
        probe_cooldown = pc }, repaired
end

-- safe_update(algorithm, state, measurement, cfg) -> next_state | nil, err
--
-- The single entry point the wiring (and tests) use. On any validation
-- failure of the input or of the algorithm's output, the caller receives
-- nil + reason and must hold the previous state.
function _M.safe_update(algorithm, state, m, cfg)
    local ok, err = _M.validate_state(state, cfg)
    if not ok then
        return nil, "state: " .. (err or "?")
    end

    local mm, merr = _M.validate_measurement(m, cfg)
    if not mm then
        return nil, "measurement: " .. (merr or "?")
    end

    local next_state, aerr = algorithm.update(state, mm, cfg)
    if type(next_state) ~= "table" then
        return nil, "algorithm returned no state: " .. tostring(aerr)
    end

    ok, err = _M.validate_state(next_state, cfg)
    if not ok then
        return nil, "algorithm output invalid: " .. (err or "?")
    end
    local rtt = next_state.long_rtt
    if rtt ~= nil and not _M.is_finite(rtt) then
        return nil, "algorithm output invalid: long_rtt not finite"
    end
    rtt = next_state.short_rtt
    if rtt ~= nil and not _M.is_finite(rtt) then
        return nil, "algorithm output invalid: short_rtt not finite"
    end

    return next_state
end

return _M
