-- The limiter instance: admission, release, lifecycle helpers,
-- statistics and controller wiring.
--
-- Concurrency notes that the whole file depends on:
--
--  * An OpenResty worker runs Lua cooperatively in a single VM. A
--    sequence of Lua statements with no yield point is effectively
--    atomic within the worker; every yield-capable call here is in the
--    shared dictionary, and none of our read-modify-write pairs on
--    worker-local state contain one.
--  * Cross-worker state lives exclusively in the shared dictionary and
--    moves only through its atomic operations. The admission
--    linearization point is dict:incr(inflight, 1): every successful
--    increment receives a distinct resulting value, so more than `limit`
--    requests can never hold slots at a stable limit.

local errors = require("resty.adaptive_limit.errors")
local config_mod = require("resty.adaptive_limit.config")
local state_mod = require("resty.adaptive_limit.state")
local upstream_time = require("resty.adaptive_limit.upstream_time")
local http_mod = require("resty.adaptive_limit.http")
local runtime = require("resty.adaptive_limit.runtime")

local ngx = ngx
local ngx_now = ngx.now
local ngx_log = ngx.log
local ngx_ERR = ngx.ERR
local ngx_WARN = ngx.WARN
local ngx_shared = ngx.shared

local floor = math.floor
local math_log = math.log
local math_exp = math.exp
local math_max = math.max
local math_min = math.min
local string_byte = string.byte

-- Half a millisecond: midpoint floor used only in geometric_mean mode when
-- ngx.now()'s 1ms resolution records 0 for a completion in a window that
-- also contains positive latencies (all-zero windows still report 0).
local GEOM_ZERO_FLOOR = 0.0005

-- Stats fields flushed into shared window accumulators, and their
-- accumulator names. All flushed fields are monotonic: flush() writes
-- deltas (current - flushed-marker) so a request racing the flush can
-- only leave its increment for the next tick, never lose it.
local FLUSH_FIELDS = {
    "sample_count", "latency_sum", "log_latency_sum", "overload", "timeout",
    "connect_error", "error", "aborted", "rejected_total", "completions",
}
local FIELD_TO_WINDOW = {
    sample_count    = "c",
    latency_sum     = "s",
    log_latency_sum = "ls",
    overload        = "ovl",
    timeout         = "tmo",
    connect_error   = "cer",
    error           = "err",
    aborted         = "abt",
    rejected_total  = "rej",
    completions     = "cmp",
}

-- Outcomes accepted by release(). "ignored" excludes the sample from
-- controller statistics entirely (health checks, synthetic probes).
local OUTCOMES = {
    success = 1, timeout = 1, connect_error = 1, overload = 1,
    error = 1, aborted = 1, ignored = 1,
}

-- Sanity clamp for externally supplied latency values (design.md §10: a
-- malformed latency must not corrupt the stats). Values outside
-- [0, LATENCY_CAP] are counted as anomalies and not sampled.
local LATENCY_CAP = 3600

-- Rate-limited logging: at most one message per kind per LOG_INTERVAL
-- seconds per worker (surface violations, never spam).
local LOG_INTERVAL = 1.0

local _M = {}
local mt = { __index = _M }

-- rate_limited_log(self, kind, level, ...)
-- Returns true if the message was emitted within the budget.
local function rate_limited_log(self, kind, level, ...)
    local now = ngx_now()
    local last = self._log_last[kind]
    if last and now - last < LOG_INTERVAL then
        return false
    end
    self._log_last[kind] = now
    ngx_log(level, "adaptive_limit[", self.cfg.name, "] ", ...)
    return true
end

-- Every anomaly counter goes through here so the on_anomaly hook sees
-- all of them (README: "on anomalies/internal errors"). n defaults to 1.
local function count_anomaly(self, kind, n)
    self.anomalies[kind] = (self.anomalies[kind] or 0) + (n or 1)
    local hook = self.cfg.on_anomaly
    if hook then
        -- pcall: user code must never break accounting (invariant 10)
        pcall(hook, kind, self.anomalies[kind])
    end
end

-- Classify a raw shared-dict error into a limiter-internal failure.
local function internal_error(self, where, err)
    self.internal_errors = self.internal_errors + 1
    rate_limited_log(self, "internal", ngx_ERR,
        where, " failed: ", err or "unknown")
    local hook = self.cfg.on_anomaly
    if hook then
        pcall(hook, "internal_error", self.internal_errors)
    end
    return nil, errors.INTERNAL_ERROR
end

-- A corrupted inflight counter — non-numeric (incr fails with "not a
-- number") or numeric garbage (NaN, +-inf: -inf + 1 == -inf would admit
-- forever) — is a foreign write into the zone. Unlike the limit key it is
-- NOT re-seeded here: the library cannot know how many slots sibling
-- workers hold, and an unsynchronized set() while live requests move
-- the counter would erase their admissions (design.md §9 — the same
-- reason SIGKILL leaks are never auto-repaired). It is surfaced as an
-- internal error, governed by failure_mode, until traffic is quiesced and
-- nginx fully restarted to clear pending local mirrors too (README).
local function inflight_corrupted(self, where, detail)
    count_anomaly(self, "inflight_corrupted")
    rate_limited_log(self, "inflight_corrupted", ngx_ERR,
        "inflight counter corrupted (", detail, "); not repaired — ",
        "fully restart nginx once traffic is quiesced")
    return internal_error(self, where, "inflight corrupted")
end

local function non_finite(n)
    return n ~= n or n == math.huge or n == -math.huge
end

-- Undo only the excess this decrement introduced. `deducted` is the
-- positive amount just subtracted; `n` is the resulting counter (< 0).
-- Adding back -n would also fill a hole another worker has not repaired
-- yet, and H overlapping excess releases would leave H*(H-1)/2 phantom
-- slots that nobody holds — a full shed until the key is reset.
-- min(deducted, -n) is this call's excess either way: the whole
-- decrement when the counter was already negative, or the portion that
-- crossed zero when it was not.
local function repair_negative(self, n, deducted)
    local repair = -n
    if repair > deducted then
        repair = deducted
    end
    local _, rerr = self.st.dict:incr(self.K_inflight, repair)
    if rerr then
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "negative", ngx_WARN,
            "inflight repair failed: ", rerr)
    end
end

-- Missing distributed state cannot be reconstructed from one worker's
-- mirror. Failed releases also leave local mirrors pending; a full restart
-- after quiescing traffic clears those mirrors as well as the shared state.
local function inflight_missing(self, where)
    count_anomaly(self, "inflight_missing")
    rate_limited_log(self, "inflight_missing", ngx_ERR,
        "inflight counter missing (evicted?); not repaired — ",
        "fully restart nginx once traffic is quiesced")
    return internal_error(self, where, "inflight missing")
end

function _M.new(user_cfg)
    local cfg, err = config_mod.build(user_cfg)
    if not cfg then
        return nil, err
    end

    local dict = ngx_shared and ngx_shared[cfg.shared_dict] or nil
    local st, serr = state_mod.new(dict, cfg.name)
    if not st then
        return nil, "adaptive_limit: shared dict \"" .. cfg.shared_dict
            .. "\": " .. tostring(serr)
    end

    local algorithm = cfg.custom_algorithm
        or require("resty.adaptive_limit.controller."
            .. (cfg.algorithm == "aimd" and "aimd" or "gradient2"))

    if runtime.registry[cfg.name] then
        return nil, "adaptive_limit: duplicate limiter name \""
            .. cfg.name .. "\""
    end

    -- Precomputed, hot-path-only fields come first; the fast path reads
    -- nothing it does not need.
    local limiter = {
        cfg = cfg,
        st = st,
        algorithm = algorithm,

        -- shared-dict key handles
        K_limit = st.K.limit,
        K_inflight = st.K.inflight,

        -- per-limiter startup gate: set to true only after adaptive.start()
        -- has validated schema and adopted shared state for this instance
        _started = false,

        -- hot-path feature flags (flattened scalars)
        _dry_run = cfg.dry_run,
        _priority_thresholds = cfg.priority_thresholds,
        _limit_cache_ttl = cfg.limit_cache_ttl,
        _use_geom = (cfg.rtt_aggregation == "geometric_mean"),
        _cached_limit = nil,
        _cached_limit_at = 0,

        -- worker-local inflight mirror (see top comment: exact without
        -- synchronization because no yield sits between the paired
        -- updates)
        _inflight = 0,
        _last_limit = nil,

        -- worker PID lifecycle tracking (crash vs graceful reload)
        _worker_id = nil,
        _worker_pid = nil,
        _watching_prev_pid = nil,
        _started_at = nil,

        -- fixed-size worker-local statistics. Nothing here is ever
        -- indexed by request; no structure grows with traffic.
        stats = {
            sample_count = 0,
            latency_sum = 0,
            log_latency_sum = 0,
            success = 0,
            timeout = 0,
            connect_error = 0,
            overload = 0,
            error = 0,
            aborted = 0,
            completions = 0,
            admitted_total = 0,
            rejected_total = 0,
            would_reject_total = 0,
            last_completion = nil,
        },

        internal_errors = 0,
        anomalies = {},

        _log_last = {},
        -- ngx.ctx key, precomputed once ("alim:" .. name)
        _ctx_key = "alim:" .. cfg.name,

        -- flush bookkeeping (scheduler); _flush_pending is the window a
        -- partially failed flush must finish before moving on
        _flush_window = nil,
        _flush_pending = nil,
        -- last stats.last_completion value published to the shared dict
        _lc_published = nil,
        -- flushed-marker mirror of the monotonic stats fields: flush()
        -- writes deltas against these into the shared window
        -- accumulators and advances them by exactly the written delta
        _flushed = {
            sample_count = 0, latency_sum = 0, log_latency_sum = 0,
            overload = 0, timeout = 0, connect_error = 0, error = 0,
            aborted = 0, rejected_total = 0, completions = 0,
        },
    }

    runtime.registry[cfg.name] = limiter
    runtime.order[#runtime.order + 1] = limiter

    return setmetatable(limiter, mt)
end

function _M:reseed_shared_state()
    local st = self.st
    local cfg = self.cfg
    local learned, lerr = st.dict:get(st.K.limit_f)
    if learned == nil and lerr and lerr ~= "not found" then
        return nil, lerr
    end
    local limit = cfg.initial_limit
    if type(learned) == "number" and not non_finite(learned) then
        limit = math_max(cfg.min_limit, math_min(cfg.max_limit, learned))
    end
    local now = ngx_now()
    -- Concurrent first workers must not overwrite a sibling's live state.
    local seeds = {
        { st.K.limit_f, limit },
        { st.K.inflight, 0 },
        { st.K.last_window, 0 },
        { st.K.last_update, now },
        { self.K_limit, floor(limit) },
    }
    if cfg.probe_interval > 0 and cfg.probe_stagger then
        -- Mix limiter name hash, PID, and boot millisecond so limiters on
        -- one host and nodes across a fleet do not probe in lockstep.
        local h = 2166136261
        local name = cfg.name
        for i = 1, #name do
            h = ((h + string_byte(name, i)) * 16777619) % 2147483648
        end
        local pid = ngx.worker and ngx.worker.pid and ngx.worker.pid() or 0
        local offset = (h + pid + floor(now * 1000)) % cfg.probe_interval
        seeds[#seeds + 1] = { st.K.probe_offset, offset }
    end
    for i = 1, #seeds do
        local ok, err = st.dict:safe_add(seeds[i][1], seeds[i][2])
        if not ok and err ~= "exists" then
            return nil, err or errors.INTERNAL_ERROR
        end
    end
    self._last_limit = limit
    self._cached_limit = floor(limit)
    self._cached_limit_at = now
    return true
end

-- Validate the shared state schema marker and this limiter's own keys;
-- reseed what is missing, refuse on mismatch. Called from
-- adaptive.start() (init_worker).
--
-- The schema marker is dict-global but the controller keys are
-- per-limiter: without step 2 below, only the FIRST limiter in a zone
-- would get seeded at startup and every later limiter would lazily
-- create its limit key on the first admission (surfacing a spurious
-- anomaly per deployment).
function _M:check_schema()
    local st = self.st
    local dict = st.dict
    local v, err = st:read_schema()
    if v == nil then
        if err and err ~= "not found" then
            return nil, errors.INTERNAL_ERROR
        end
        -- no marker: first worker here, or the dict was flushed
        local ok, werr = st:write_schema()
        if not ok and werr ~= "exists" then
            return nil, errors.INTERNAL_ERROR, werr
        end
        v = st:read_schema()
    end
    if v ~= tostring(state_mod.SCHEMA_VERSION) then
        rate_limited_log(self, "schema", ngx_ERR,
            "shared state schema version ", tostring(v),
            " is not supported (expected ", tostring(state_mod.SCHEMA_VERSION),
            "); refusing to reuse incompatible state")
        return nil, errors.INVALID_STATE
    end

    -- per-limiter key existence (second+ limiters in a shared zone).
    -- limit and last_update are read BEFORE sample_window: a sibling adds
    -- sample_window before seeding them and never deletes it, so state
    -- seen here with sample_window still missing below is genuinely
    -- legacy, not a sibling's concurrent first boot.
    local limit, lerr = dict:get(self.K_limit)
    if limit == nil and lerr and lerr ~= "not found" then
        return nil, errors.INTERNAL_ERROR, lerr
    end
    local seeded = limit ~= nil or dict:get(st.K.last_update) ~= nil
    local sw, werr = dict:get(st.K.sample_window)
    if sw == nil then
        if werr and werr ~= "not found" then
            return nil, errors.INTERNAL_ERROR, werr
        end
        -- Legacy state has no cadence marker; guessing would mix IDs
        -- from draining old workers with the new worker's windows.
        if seeded then
            return nil, errors.INVALID_STATE,
                "shared state has no sample_window metadata; a full restart is required"
        end
        local ok, aerr = dict:safe_add(st.K.sample_window, self.cfg.sample_window)
        if not ok and aerr ~= "exists" then
            return nil, errors.INTERNAL_ERROR, aerr
        end
        sw = dict:get(st.K.sample_window)
    end
    if sw ~= self.cfg.sample_window then
        return nil, errors.INVALID_STATE,
            "sample_window changed from " .. tostring(sw) .. " to " ..
            tostring(self.cfg.sample_window) .. "; a full restart is required"
    end
    if seeded and dict:get(st.K.inflight) == nil then
        return nil, errors.INTERNAL_ERROR,
            "inflight counter missing; fully restart once traffic is quiesced"
    end
    if limit == nil then
        local ok, rerr = self:reseed_shared_state()
        if not ok then
            return nil, errors.INTERNAL_ERROR, rerr
        end
    end
    return true
end

-- Adopt existing shared controller state after a reload (graceful HUP):
-- the learned limit must survive. Returns the adopted limit.
function _M:adopt_shared_state()
    local st = self.st
    local cs = st:read_controller_state()
    if not cs then
        -- genuine dict error: let the caller surface it; the learned
        -- state is unknown, not absent
        return nil, errors.INTERNAL_ERROR
    end
    -- prefer the float controller state; fall back to the integer limit
    local adopted = cs.limit_f or cs.limit
    if adopted == nil or type(adopted) ~= "number" or non_finite(adopted) then
        adopted = self.cfg.initial_limit
    end
    local clamped = adopted
    if adopted < self.cfg.min_limit then
        clamped = self.cfg.min_limit
    elseif adopted > self.cfg.max_limit then
        clamped = self.cfg.max_limit
    end
    if cs.limit ~= floor(clamped) or cs.limit_f ~= clamped then
        -- Out-of-policy adopted state (e.g. max_limit lowered across a
        -- reload): publish the clamp immediately so admission is bounded
        -- from the first request, not just from the next controller
        -- window.
        local ok, werr = st.dict:safe_set(self.K_limit, floor(clamped))
        if ok then ok, werr = st.dict:safe_set(st.K.limit_f, clamped) end
        if not ok then return nil, werr or errors.INTERNAL_ERROR end
    end
    -- If a reload lowered max_limit (or raised min_limit) mid-probe,
    -- clamp probe_restore too so the next window does not fail validation
    -- and strand the halved probe limit.
    local pr = cs.probe_restore
    if pr ~= nil then
        if type(pr) ~= "number" or non_finite(pr) then
            st.dict:delete(st.K.probe_restore)
            st.dict:delete(st.K.probe_start)
        else
            local pr_clamped = math_max(self.cfg.min_limit,
                math_min(self.cfg.max_limit, pr))
            if pr_clamped ~= pr then
                local ok, werr = st.dict:safe_set(st.K.probe_restore, pr_clamped)
                if not ok then return nil, werr or errors.INTERNAL_ERROR end
            end
        end
    end
    self._last_limit = clamped
    self._cached_limit = floor(clamped)
    self._cached_limit_at = ngx_now()
    return clamped
end

------------------------------------------------------------------------
-- Admission (fast path)
------------------------------------------------------------------------

--- Try to acquire one concurrency slot.
-- Optional priority selects a threshold from cfg.priority_thresholds.
-- Returns true, or nil + one of errors.REJECTED / errors.INTERNAL_ERROR /
-- errors.NOT_STARTED / errors.INVALID_STATE.
function _M:try_acquire(priority)
    if not runtime.started or not self._started then
        return nil, errors.NOT_STARTED
    end

    local dict = self.st.dict
    local limit
    local ttl = self._limit_cache_ttl
    if ttl > 0 then
        local cached = self._cached_limit
        if cached ~= nil and (ngx_now() - self._cached_limit_at) < ttl then
            limit = cached
        end
    end

    if limit == nil then
        local err
        limit, err = dict:get(self.K_limit)
        if limit == nil then
            if err and err ~= "not found" then
                return internal_error(self, "get(limit)", err)
            end
            -- Critical key missing (eviction, flushed dict, or first boot).
            -- Re-seed an integer limit from this worker's last observed
            -- limit (fresh to within one window) and surface the anomaly
            -- instead of admitting unbounded.
            count_anomaly(self, "limit_missing")
            local seed = self._last_limit or self.cfg.initial_limit
            limit = floor(math_max(self.cfg.min_limit,
                math_min(self.cfg.max_limit, seed)))
            dict:safe_set(self.K_limit, limit)
            rate_limited_log(self, "limit_missing", ngx_WARN,
                "limit key missing; re-seeded from last observed value")
        elseif type(limit) ~= "number" or limit ~= limit
            or limit < self.cfg.min_limit or limit > self.cfg.max_limit then
            -- Corrupted shared value (non-numeric, NaN, or outside the
            -- configured policy — every legitimate publication is clamped
            -- into [min_limit, max_limit], so +inf or 10^9 can only be a
            -- foreign write): never trust it and never crash the request
            -- comparing against it. Replace with the last observed limit
            -- and surface.
            count_anomaly(self, "limit_corrupted")
            local seed = self._last_limit or self.cfg.initial_limit
            limit = floor(math_max(self.cfg.min_limit,
                math_min(self.cfg.max_limit, seed)))
            dict:safe_set(self.K_limit, limit)
            rate_limited_log(self, "limit_corrupted", ngx_ERR,
                "limit key corrupted (non-numeric or outside ",
                "[min_limit, max_limit]); re-seeded")
        end
        self._last_limit = limit
        if ttl > 0 then
            self._cached_limit = limit
            self._cached_limit_at = ngx_now()
        end
    end

    -- Priority-aware shedding threshold (O(1), zero extra dict ops):
    -- lower-priority requests shed earlier while reserving headroom for
    -- critical traffic.
    local eff_limit = limit
    local thresholds = self._priority_thresholds
    if thresholds and priority ~= nil then
        local frac = thresholds[priority]
        if frac == nil then
            count_anomaly(self, "bad_priority")
            rate_limited_log(self, "bad_priority", ngx_WARN,
                "unknown priority ", tostring(priority), "; using full limit")
        elseif frac < 1 then
            eff_limit = floor(limit * frac)
            if eff_limit < 1 then
                eff_limit = 1
            end
        end
    end

    -- Admission linearization point (see top-of-file comment). No init
    -- value: a missing counter is lost admission state, never zero.
    local n, ierr = dict:incr(self.K_inflight, 1)
    if not n then
        if ierr == "not a number" then
            return inflight_corrupted(self, "incr(inflight)", "non-numeric")
        elseif ierr == "not found" then
            return inflight_missing(self, "incr(inflight)")
        end
        return internal_error(self, "incr(inflight)", ierr)
    end
    if non_finite(n) then
        -- our increment is meaningless on garbage; no slot is held
        return inflight_corrupted(self, "incr(inflight)", "non-finite")
    end
    -- A finite result below 1 means the counter was negative before our
    -- increment: a double release being compensated on another worker.
    -- Admitting on it is at most one slot optimistic and self-corrects
    -- through that compensation; garbage negatives are unreachable
    -- because every write is an incr from a validated value.

    if n <= eff_limit then
        self._inflight = self._inflight + 1
        self.stats.admitted_total = self.stats.admitted_total + 1
        -- Pool just filled. state() measures a hang from here, not from
        -- the first time it is scraped.
        if n >= limit and not self._full_since then
            self._full_since = ngx_now()
        end
        return true
    end

    if n >= limit and not self._full_since then
        self._full_since = ngx_now()
    end

    -- Dry-run / shadow mode: keep the slot, count would_reject_total, and
    -- feed rejected_total to the controller so the learned limit converges
    -- as if enforcement were active — without shedding live requests.
    if self._dry_run then
        self._inflight = self._inflight + 1
        local s = self.stats
        s.admitted_total = s.admitted_total + 1
        s.would_reject_total = s.would_reject_total + 1
        s.rejected_total = s.rejected_total + 1
        return true
    end

    -- Over the limit: roll the reservation back unconditionally.
    -- The two incrs are not one atomic pair; a concurrent release can
    -- drive the rollback result negative. Repair only this -1.
    local rn, rerr = dict:incr(self.K_inflight, -1)
    if not rn then
        self.internal_errors = self.internal_errors + 1
        count_anomaly(self, "rollback_failed")
        rate_limited_log(self, "rollback", ngx_ERR,
            "rollback incr failed: ", rerr)
    elseif non_finite(rn) then
        self.internal_errors = self.internal_errors + 1
        count_anomaly(self, "inflight_corrupted")
        rate_limited_log(self, "inflight_corrupted", ngx_ERR,
            "inflight counter corrupted (non-finite) during rollback; ",
            "not repaired — fully restart nginx once traffic is quiesced")
    elseif rn < 0 then
        repair_negative(self, rn, 1)
        count_anomaly(self, "negative_inflight")
        rate_limited_log(self, "negative", ngx_WARN,
            "inflight went negative during rollback")
    end
    self.stats.rejected_total = self.stats.rejected_total + 1
    return nil, errors.REJECTED
end

------------------------------------------------------------------------
-- Release (fast path)
------------------------------------------------------------------------

-- Validate and normalize a latency sample; returns usable number or nil.
local function sanitize_latency(self, latency)
    if latency == nil then
        return nil
    end
    if type(latency) ~= "number" or latency ~= latency
        or latency < 0 or latency > LATENCY_CAP then
        count_anomaly(self, "bad_latency")
        return nil
    end
    return latency
end

-- Release the shared slot and the worker-local mirror. No observation
-- work: log() records the outcome only after this returns, so a yielding
-- classifier cannot hold the slot (invariant 10).
local function release_slot(self)
    if not runtime.started or not self._started then
        return nil, errors.NOT_STARTED
    end

    local dict = self.st.dict

    local n, err = dict:incr(self.K_inflight, -1)
    if not n and err == "not found" then
        return inflight_missing(self, "incr(inflight, -1)")
    end
    if not n then
        -- The slot leaks; surfaced via internal_errors and the stuck
        -- diagnostics. The caller may retry the release once.
        if err == "not a number" then
            return inflight_corrupted(self, "incr(inflight, -1)", "non-numeric")
        end
        return internal_error(self, "incr(inflight, -1)", err)
    end
    if non_finite(n) then
        return inflight_corrupted(self, "incr(inflight, -1)", "non-finite")
    end
    if n < 0 then
        -- Repair before the anomaly hook: the hook is user code and may
        -- yield, and the counter must not sit negative across that yield.
        repair_negative(self, n, 1)
        count_anomaly(self, "negative_inflight")
        rate_limited_log(self, "negative", ngx_WARN,
            "inflight went negative; double release suspected")
    end
    if self._inflight > 0 then
        self._inflight = self._inflight - 1
    end
    local cap = self._last_limit
    if self._full_since and type(cap) == "number" and n < cap then
        self._full_since = nil
    end
    return true
end

local function record_observation(self, latency, outcome, now)
    -- The slot is already released. An outcome typo must not leak
    -- concurrency, so it is dropped and surfaced instead of refused.
    if outcome == nil then
        outcome = "success"
    elseif not OUTCOMES[outcome] then
        count_anomaly(self, "bad_outcome")
        rate_limited_log(self, "bad_outcome", ngx_ERR,
            "release(): unknown outcome ", tostring(outcome),
            "; observation dropped")
        return true
    end

    -- 3. Record the observation (never blocks the release: fixed-size
    --    struct updates only). sample_count counts usable latency
    --    observations; outcome counters count every completed outcome;
    --    completions counts every non-ignored outcome (the denominator
    --    the controller's corruption check validates against — aborted
    --    outcomes and unusable latencies are completions but never
    --    samples).
    if outcome ~= "ignored" then
        local s = self.stats
        s.completions = s.completions + 1
        if outcome ~= "aborted" then
            -- Client aborts release the slot but their (truncated)
            -- duration is not a capacity signal; malformed latency is
            -- dropped by sanitize_latency so mean_rtt remains valid.
            local latency_n = sanitize_latency(self, latency)
            if latency_n then
                s.sample_count = s.sample_count + 1
                s.latency_sum = s.latency_sum + latency_n
                if self._use_geom then
                    local v = latency_n > 0 and latency_n or GEOM_ZERO_FLOOR
                    s.log_latency_sum = s.log_latency_sum + math_log(v)
                end
            end
        end
        if outcome == "success" then
            s.success = s.success + 1
        elseif outcome == "timeout" then
            s.timeout = s.timeout + 1
        elseif outcome == "connect_error" then
            s.connect_error = s.connect_error + 1
        elseif outcome == "overload" then
            s.overload = s.overload + 1
        elseif outcome == "error" then
            s.error = s.error + 1
        elseif outcome == "aborted" then
            s.aborted = s.aborted + 1
        end
        s.last_completion = now or ngx_now()
    end

    return true
end

--- Release one slot and record the completion observation.
-- latency: seconds (number) or nil; outcome: see design.md §10.
-- Accounting happens before observation; observation failures can never
-- prevent the release (invariant 10).
function _M:release(latency, outcome)
    local ok, err = release_slot(self)
    if not ok then
        return nil, err
    end
    return record_observation(self, latency, outcome)
end

------------------------------------------------------------------------
-- Statistics flush (control path — called by the scheduler only)
------------------------------------------------------------------------

--- Flush this worker's stats deltas into the shared accumulator of the
-- window that covers `now`. Non-yielding; safe inside timer callbacks.
-- Returns the window id the flush targeted.
-- The whole body contains no yield point, so a light thread can never
-- interleave mid-flush; the delta/flushed-marker pattern additionally
-- keeps the math exact even if a future dict op were to yield.
function _M:flush(now)
    local cfg = self.cfg
    local s = self.stats
    local flushed = self._flushed
    local current_win = floor(now / cfg.sample_window)
    -- A flush that failed part-way keeps targeting the SAME window until
    -- every field has landed so one completion's fields are not split
    -- across two windows. However, if a prolonged "no memory" outage
    -- outlived the target window's grace period, dumping fresh traffic
    -- into an already-closed window would waste shdict memory and lose
    -- live observations — abandon the stale target and start clean on
    -- the current window.
    local pending = self._flush_pending
    if pending ~= nil then
        local expired_before = floor((now - cfg.aggregation_grace) / cfg.sample_window) - 1
        if pending <= expired_before then
            for i = 1, #FLUSH_FIELDS do
                local f = FLUSH_FIELDS[i]
                flushed[f] = s[f]
            end
            self._flush_pending = nil
            count_anomaly(self, "stale_flush_dropped")
            rate_limited_log(self, "stale_flush", ngx_WARN,
                "abandoned stale pending flush for closed window ",
                tostring(pending))
            pending = nil
        end
    end
    local win = pending or current_win
    local ttl = cfg.sample_window + cfg.aggregation_grace + 15

    for i = 1, #FLUSH_FIELDS do
        local f = FLUSH_FIELDS[i]
        local delta = s[f] - flushed[f]
        if delta ~= 0 then
            local value, err = self.st:add_window(win, FIELD_TO_WINDOW[f],
                delta, ttl)
            if not value then
                -- do not advance the marker: the delta is retried on
                -- the next tick; surface the dict failure
                self.internal_errors = self.internal_errors + 1
                rate_limited_log(self, "flush", ngx_ERR,
                    "window flush failed: ", err or "unknown",
                    err == "no memory" and " (shared dict full; increase its size)" or "")
                self._flush_pending = win
                return win
            end
            if err then
                -- incr landed, expire did not. The marker must advance
                -- or the next tick adds the same delta again. The key
                -- has no TTL until a later write refreshes it.
                self.internal_errors = self.internal_errors + 1
                rate_limited_log(self, "flush", ngx_ERR,
                    "window ttl refresh failed: ", err)
            end
            flushed[f] = flushed[f] + delta
        end
    end

    self._flush_pending = nil
    self._flush_window = win
    return win
end

------------------------------------------------------------------------
-- Request lifecycle helpers (access / log)
------------------------------------------------------------------------
--
-- ngx.ctx values stored under the limiter's precomputed key:
--   1 = admitted by this limiter (a slot is held)
--   2 = released (log() already ran: idempotence latch)
--   3 = no slot held (explicit bypass, or fail-open admission after a
--       limiter-internal error): log() releases and records nothing
--
-- Within one location's phase chain, the ctx flag makes access() a no-op
-- for a limiter that already admitted this request: one request holds at
-- most one slot per limiter. ngx.ctx does NOT survive an internal
-- redirect (ngx.exec or error_page): both reset it, so a redirected
-- request re-enters access() with a clean ctx. Subrequests and internal
-- redirects are guarded separately (see access() below) because
-- subrequests never get a log phase and a redirected request would
-- otherwise acquire a second slot with no matching release in the
-- original location.

-- Default outcome classifier (design.md §10). 499 is a client abort, not
-- a capacity signal; 502/503/504 from the protected upstream are strong
-- overload signals; other 5xx are application errors, counted but not
-- treated as overload.
local STATUS_OUTCOMES = {
    [499] = "aborted",
    [502] = "connect_error",
    [503] = "overload",
    [504] = "timeout",
}

local function default_observation(self, now)
    local status = ngx.status
    -- 499 is a client abort, not a capacity signal; 502/503/504 from the
    -- protected upstream are strong overload signals; other 5xx are
    -- application errors, counted but not treated as overload
    local outcome = STATUS_OUTCOMES[status]
        or (status >= 500 and "error" or "success")

    local classifier = self.cfg.outcome_classifier
    if classifier then
        -- user code: never allowed to break the release
        local ok, custom = pcall(classifier, status)
        if ok and custom and OUTCOMES[custom] then
            outcome = custom
        elseif not ok then
            count_anomaly(self, "classifier_error")
            rate_limited_log(self, "classifier", ngx_ERR,
                "outcome_classifier failed: ", tostring(custom))
        end
    end

    if outcome == "aborted" or outcome == "ignored" then
        return nil, outcome
    end

    local source = self.cfg.latency_source
    if source == "manual" then
        return nil, outcome
    end
    if source == "upstream_response_time" then
        return upstream_time.parse(ngx.var.upstream_response_time,
            self.cfg.upstream_time_choice), outcome
    end
    if source == "upstream_header_time" then
        return upstream_time.parse(ngx.var.upstream_header_time,
            self.cfg.upstream_time_choice), outcome
    end
    -- "request_time": full request duration; trade-offs in README
    return (now or ngx_now()) - ngx.req.start_time(), outcome
end

--- Request-lifecycle admission. Call from access_by_lua*.
-- opts.bypass: admit nothing, track nothing (health checks, streams).
-- opts.priority: optional traffic class key in cfg.priority_thresholds.
-- Returns true, or nil + errors.REJECTED (caller chooses the response)
-- or a limiter-internal error (masked to `true` under fail_open).
function _M:access(opts)
    local ctx = ngx.ctx
    local has_opts = type(opts) == "table"
    if has_opts and opts.bypass then
        if ctx[self._ctx_key] == nil then
            ctx[self._ctx_key] = 3
        end
        return true
    end

    if ctx[self._ctx_key] ~= nil then
        -- admitted, released, or bypassed earlier in this request
        -- (internal redirect): never acquire a second slot
        return true
    end

    -- Subrequests (ngx.location.capture) NEVER execute a log phase in
    -- OpenResty, so admitting one would always leak a slot even when
    -- allow_internal = true is enabled for ngx.exec-fronted locations.
    if ngx.is_subrequest then
        ctx[self._ctx_key] = 3
        return true
    end

    -- Internal re-entries (error_page targets, ngx.exec targets) share
    -- the parent request's admission by default: the log phase runs only
    -- once (for the final location) in exec chains, so acquiring here too
    -- would leak a slot per re-entry (verified in t/lifecycle.t TEST 6/6b/10).
    --
    -- allow_internal = true re-enables admission for internal requests on
    -- locations reached ONLY through ngx.exec / X-Accel-Redirect (whose
    -- log phase runs there).
    if not self.cfg.allow_internal and ngx.req.is_internal() then
        ctx[self._ctx_key] = 3
        return true
    end

    local priority = has_opts and opts.priority or nil
    local ok, err = self:try_acquire(priority)
    if ok then
        ctx[self._ctx_key] = 1
        return true
    end

    if err == errors.NOT_STARTED or err == errors.INVALID_STATE then
        -- configuration-level problems: fail_open masks genuine limiter
        -- failures, not a misconfigured deployment
        return nil, err
    end

    if err ~= errors.REJECTED and self.cfg.failure_mode == "fail_open" then
        ctx[self._ctx_key] = 3
        return true
    end
    return nil, err
end

--- Request-lifecycle release. Call from log_by_lua*.
-- Idempotent; releases only what access() admitted; accounting happens
-- before any observation work; observability failures never block the
-- release (invariant 10). Yields nothing.
function _M:log()
    local ctx = ngx.ctx
    local state = ctx[self._ctx_key]
    if state == nil then
        -- nothing acquired through the lifecycle API (low-level usage or
        -- a request that never reached access())
        return true
    end
    if state == 2 then
        -- double log(): no-op, counters untouched
        return true
    end

    if state == 3 then
        ctx[self._ctx_key] = 2
        return true
    end

    -- Slot first, then the observation. default_observation runs user
    -- code (outcome_classifier, on_anomaly) which may yield; the
    -- concurrency slot must already be gone. The latch is set first so
    -- a retry of log() cannot decrement twice when the release got as
    -- far as the counter.
    ctx[self._ctx_key] = 2
    local ok, err = release_slot(self)
    if not ok then
        return nil, err
    end
    local now = ngx_now()
    local latency, outcome = default_observation(self, now)
    return record_observation(self, latency, outcome, now)
end

--- Convenience rejection response (optional, outside the core).
-- "rejected" -> configured status + Retry-After; internal errors -> 500.
function _M:enforce(err)
    return http_mod.reject(self.cfg, err)
end

--- access() + enforce() in one call: admit, or emit the rejection/500
-- response. Same opts as access(). Returns true when admitted.
function _M:guard(opts)
    local ok, err = self:access(opts)
    if ok then
        return true
    end
    http_mod.reject(self.cfg, err)
    return nil, err
end

------------------------------------------------------------------------
-- Controller wiring (control path — called by the scheduler only)
------------------------------------------------------------------------

local LEASE_TTL = 5      -- seconds; controller lease outlives any tick
local HB_TTL = 5         -- seconds; worker heartbeat key lifetime
-- At most this many closed windows are processed in one tick; older
-- backlog (timer pause, SIGSTOP, laptop sleep) is skipped and counted.
local MAX_WINDOWS_PER_TICK = 2

local common_ctrl = require("resty.adaptive_limit.controller.common")

--- One scheduler tick for this limiter: heartbeat, crash watch, stats
-- flush, controller work. Non-yielding throughout.
function _M:tick(now, worker_id)
    local st = self.st
    -- heartbeat first: liveness stays visible even if the rest fails
    if worker_id ~= nil then
        st:heartbeat(worker_id, now, HB_TTL)
    end
    if self._worker_pid ~= nil then
        st:pid_heartbeat(self._worker_pid, now, HB_TTL)
    end
    -- Detect abrupt death (SIGKILL/segfault) of the previous worker that
    -- held this worker_id slot: graceful HUP reloads mark wshut/wclean
    -- immediately when exiting; SIGKILL never does and whb:<prev_pid>
    -- expires after HB_TTL.
    local prev = self._watching_prev_pid
    if prev ~= nil then
        if st:pid_clean_or_exiting(prev) then
            self._watching_prev_pid = nil
        elseif self._started_at and (now - self._started_at) > HB_TTL
            and not st:pid_alive(prev) then
            self._watching_prev_pid = nil
            st:record_abrupt_exit()
            count_anomaly(self, "worker_crash_detected")
            rate_limited_log(self, "worker_crash", ngx_ERR,
                "previous worker pid ", tostring(prev),
                " exited abruptly without exit_worker; inflight slots may have leaked")
        end
    end
    -- Refresh optional worker-local limit cache on every tick so cached
    -- admission never lags past flush_interval.
    if self._limit_cache_ttl > 0 then
        local lim = st.dict:get(self.K_limit)
        if type(lim) == "number" and lim == lim
            and lim >= self.cfg.min_limit and lim <= self.cfg.max_limit then
            self._cached_limit = lim
            self._cached_limit_at = now
            self._last_limit = lim
        end
    end
    self:flush(now)
    -- Publish this worker's newest completion time so the stuck
    -- diagnostics in state() see the whole instance, not one worker
    -- (an idle worker next to saturated siblings would otherwise report
    -- a false stall). Monotonic max; once per tick, never per request.
    local lc = self.stats.last_completion
    if worker_id ~= nil and lc and lc ~= self._lc_published
        and st:publish_last_completion(worker_id, lc) then
        self._lc_published = lc
    end
    self:control(now)
end

--- Initial heartbeat, written synchronously in adaptive.start() so a
-- worker is visible in state() before its first scheduler tick.
function _M:heartbeat(worker_id)
    if worker_id ~= nil then
        self.st:heartbeat(worker_id, ngx_now(), HB_TTL)
    end
end

--- Register this worker's heartbeat and PID slot on startup, watching
-- any displaced PID so abrupt SIGKILL/segfault respawns are surfaced.
function _M:register_worker(worker_id)
    local now = ngx_now()
    local st = self.st
    self._worker_id = worker_id
    self._started_at = now
    st:heartbeat(worker_id, now, HB_TTL)
    local pid = ngx.worker and ngx.worker.pid and ngx.worker.pid()
    if pid ~= nil then
        local prev = st:get_worker_pid(worker_id)
        if prev ~= nil and prev ~= pid then
            self._watching_prev_pid = prev
        end
        self._worker_pid = pid
        st:set_worker_pid(worker_id, pid)
        st:pid_heartbeat(pid, now, HB_TTL)
    end
end

--- Called from the scheduler when nginx signals graceful worker exit
-- (premature timer callback). Marks this PID as exiting so a newly
-- forked HUP replacement worker does not misclassify a slow drain as
-- an abrupt crash.
function _M:on_worker_exiting()
    if self._worker_pid ~= nil then
        self.st:mark_pid_exiting(self._worker_pid)
    end
end

--- Run controller updates for every closed window past the grace period
-- that this limiter has not processed yet.
function _M:control(now)
    local cfg = self.cfg
    local sw = cfg.sample_window
    local st = self.st

    local cs, err = st:read_controller_state()
    if not cs then
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "control", ngx_ERR,
            "controller state read failed: ", err or "unknown")
        return
    end

    -- a non-numeric last_window (foreign write) must not throw on every
    -- tick: treat it as "never processed"; the next publish repairs it
    local last = tonumber(cs.last_window) or 0
    local n_ready = floor((now - cfg.aggregation_grace) / sw) - 1
    if n_ready <= last then
        -- Guard against large backward NTP wall-clock steps: without
        -- this, n_ready <= last would freeze controller updates for the
        -- entire duration of the backward jump.
        local jump_threshold = math_max(60, floor(60 / sw))
        if last > 0 and (last - n_ready) > jump_threshold then
            self._controller_seq = (self._controller_seq or 0) + 1
            local owner = tostring(ngx.worker and ngx.worker.pid() or 0)
                .. ":jump:" .. tostring(self._controller_seq)
            if st:try_controller_lease(owner, LEASE_TTL) then
                local cur_last = tonumber(st.dict:get(st.K.last_window)) or 0
                if (cur_last - n_ready) > jump_threshold then
                    local reset_to = math_max(0, n_ready - 1)
                    st.dict:safe_set(st.K.last_window, reset_to)
                    count_anomaly(self, "clock_jump_back")
                    rate_limited_log(self, "clock_jump", ngx_WARN,
                        "wall clock jumped backwards (",
                        tostring(cur_last - n_ready),
                        " windows); reset last_window to ", tostring(reset_to))
                end
                st:release_controller_lease(owner)
            end
        end
        return
    end

    -- stale backlog: never replay old windows after a long pause. On a
    -- fresh boot `last` is 0 and epoch-based window ids make n_ready
    -- astronomically large; the clamp below applies either way, but only
    -- a genuine pause (last > 0) counts as "skipped" — boot is not a
    -- pause.
    local from = last + 1
    if n_ready - from + 1 > MAX_WINDOWS_PER_TICK then
        from = n_ready - MAX_WINDOWS_PER_TICK + 1
        if last > 0 then
            local skipped = from - last - 1
            self.controller_skips = (self.controller_skips or 0) + skipped
            rate_limited_log(self, "stale", ngx_WARN,
                "skipping ", tostring(skipped),
                " stale controller windows after a pause")
        end
    end

    for n = from, n_ready do
        if not self:control_window(n, now) then
            break -- lease lost or dict failure: stop for this tick
        end
    end
end

local function control_window(self, n, now, owner)
    local cfg = self.cfg
    local st = self.st

    local acc, aerr = st:read_window(n)
    if not acc then
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "control", ngx_ERR,
            "window read failed: ", aerr or "unknown")
        return false
    end

    local cs, err = st:read_controller_state()
    if not cs then
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "control", ngx_ERR,
            "controller state read failed: ", err or "unknown")
        return false
    end
    -- The lease alone does not order publications: a worker paused
    -- between control() and here (timer stall, SIGSTOP) outlives its
    -- LEASE_TTL, a sibling re-leases and publishes this window and
    -- later ones, and our publish would then move limit and last_window
    -- backwards. The re-read above is the authority: superseded means
    -- abandon. (A pause between this read and the publish below is the
    -- residual window a shared dict without compare-and-set leaves open.)
    if (tonumber(cs.last_window) or 0) >= n then
        count_anomaly(self, "stale_controller_window")
        self.controller_skips = (self.controller_skips or 0) + 1
        return false
    end

    local mean_rtt = 0
    if acc.c > 0 then
        if self._use_geom then
            -- If every sample in the window was quantized to 0, report 0
            -- (matching mean mode so usable_rtt rejects it); otherwise
            -- compute the outlier-resistant geometric mean exp(sum(log)/c).
            mean_rtt = acc.s > 0 and math_exp(acc.ls / acc.c) or 0
        else
            mean_rtt = acc.s / acc.c
        end
    end

    local measurement = {
        sample_count = acc.c,
        mean_rtt = mean_rtt,
        overload_count = acc.ovl,
        timeout_count = acc.tmo,
        connect_error_count = acc.cer,
        error_count = acc.err,
        aborted_count = acc.abt,
        rejected_count = acc.rej,
        completions = acc.cmp,
        window = n,
    }

    local state = {
        limit = cs.limit_f or cs.limit or cfg.initial_limit,
        long_rtt = cs.long_rtt,
        short_rtt = cs.short_rtt,
        probe_restore = cs.probe_restore,
        probe_start = cs.probe_start,
        probe_offset = cs.probe_offset,
        probe_due = (cs.probe_due == 1 or cs.probe_due == true) or nil,
        probe_cooldown = cs.probe_cooldown,
    }

    local next_state, uerr = common_ctrl.safe_update(self.algorithm,
        state, measurement, cfg)
    local held = false
    if not next_state then
        -- invalid input or invalid algorithm output: hold the previous
        -- valid state; never publish anything unvalidated (invariant 9)
        held = true
        self.controller_skips = (self.controller_skips or 0) + 1
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "controller", ngx_ERR,
            "controller update rejected, holding limit: ", uerr or "?")

        -- Repair state before publishing so out-of-policy limits or corrupt
        -- RTT values do not permanently wedge the controller across reloads
        local repaired_state, repaired = common_ctrl.repair_state(state, cfg)
        if repaired then
            -- own kind: the "controller" ERR just above would otherwise
            -- always suppress this line
            rate_limited_log(self, "repair", ngx_WARN,
                "repaired invalid shared controller state during hold: limit=",
                tostring(repaired_state.limit))
        end

        next_state = {
            limit = repaired_state.limit,
            long_rtt = repaired_state.long_rtt,
            short_rtt = repaired_state.short_rtt,
            probe_restore = repaired_state.probe_restore,
            probe_start = repaired_state.probe_start,
            probe_due = repaired_state.probe_due,
            probe_cooldown = repaired_state.probe_cooldown,
            gradient = nil,
        }
    elseif next_state.held then
        held = true
        self.controller_skips = (self.controller_skips or 0) + 1
    end

    -- A stalled worker must abandon work if its limiter-wide lease expired.
    if not st:controller_lease_owned(owner) then
        count_anomaly(self, "stale_controller_window")
        self.controller_skips = (self.controller_skips or 0) + 1
        return false
    end
    local summary = {
        samples = acc.c,
        overloads = acc.ovl + acc.tmo + acc.cer,
        rejected = acc.rej,
        mean_rtt = acc.c > 0 and mean_rtt or nil,
    }
    local pok, perr = st:publish_controller_state(next_state.limit,
        next_state.long_rtt, next_state.short_rtt, next_state.gradient,
        next_state.probe_restore, n, now,
        next_state.probe_start, next_state.probe_due, summary,
        next_state.probe_cooldown)
    if not pok then
        -- Partial publication (no memory, ...): last_window is written
        -- last, so it did not advance and the window's accumulators are
        -- kept — the next tick re-processes it instead of losing it.
        self.internal_errors = self.internal_errors + 1
        rate_limited_log(self, "publish", ngx_ERR,
            "controller state publish failed: ", perr or "unknown")
        return false
    end
    if not held then
        self.controller_updates = (self.controller_updates or 0) + 1
    end
    local pub_limit = floor(next_state.limit)
    self._last_limit = pub_limit
    self._cached_limit = pub_limit
    self._cached_limit_at = now
    st:delete_window(n)

    -- The hook contract is "after each controller publication": held
    -- windows advance bookkeeping only and fire nothing.
    if cfg.on_update and not held then
        pcall(cfg.on_update, {
            name = cfg.name,
            window = n,
            limit = pub_limit,
            float_limit = next_state.limit,
            long_rtt = next_state.long_rtt,
            short_rtt = next_state.short_rtt,
            gradient = next_state.gradient,
            probe_restore = next_state.probe_restore,
            probe_active = next_state.probe_restore ~= nil,
            samples = measurement.sample_count,
            held = false,
        })
    end
    return true
end

--- Process one closed window while holding the limiter-wide lease.
-- The TTL recovers controller leadership after worker death; normal
-- completion releases it immediately so the next window need not wait.
function _M:control_window(n, now)
    local st = self.st
    self._controller_seq = (self._controller_seq or 0) + 1
    local owner = tostring(ngx.worker and ngx.worker.pid() or 0) .. ":" ..
        tostring(n) .. ":" .. tostring(self._controller_seq)
    local acquired, err = st:try_controller_lease(owner, LEASE_TTL)
    if not acquired then
        self.controller_skips = (self.controller_skips or 0) + 1
        if err ~= "exists" then
            internal_error(self, "controller lease", err)
        end
        return false
    end
    -- A sibling that held the lease just before us may already have
    -- published n: ordinary contention, skipped without an anomaly.
    if (tonumber(st.dict:get(st.K.last_window)) or 0) >= n then
        st:release_controller_lease(owner)
        self.controller_skips = (self.controller_skips or 0) + 1
        return false
    end
    -- Clean up even if an algorithm throws; the scheduler reports the error.
    local ok, result = pcall(control_window, self, n, now, owner)
    st:release_controller_lease(owner)
    if not ok then error(result, 0) end
    return result
end

------------------------------------------------------------------------
-- Worker exit reconciliation (control path — exit_worker_by_lua only)
------------------------------------------------------------------------

--- Reconcile this worker's still-held slots into the shared counter.
-- Call via adaptive.exit() from exit_worker_by_lua*. During graceful
-- shutdown the requests held here are torn down and will never reach
-- log_by_lua, so their slots would leak forever without this. If a
-- straggler log phase still fires afterwards, its excess decrement is
-- compensated and raises the negative-inflight anomaly —
-- visible, never corrupting. Abrupt death (SIGKILL) runs nothing at
-- all: that leak is a documented limitation, surfaced through heartbeat
-- expiry and the stuck diagnostics in state().
function _M:exit_worker()
    -- Mark this worker PID as cleanly exited before reconciling slots so
    -- a replacement worker (HUP reload) never misclassifies it as a crash.
    local st = self.st
    if self._worker_pid ~= nil then
        st:mark_pid_clean(self._worker_pid)
        st:clear_pid_heartbeat(self._worker_pid)
        if self._worker_id ~= nil then
            st:clear_worker_pid(self._worker_id, self._worker_pid)
        end
    end

    local held = self._inflight
    if held <= 0 then
        return true
    end
    local dict = st.dict
    local n, err = dict:incr(self.K_inflight, -held)
    if not n then
        return internal_error(self, "exit incr(inflight)", err)
    end
    if non_finite(n) then
        return inflight_corrupted(self, "exit incr(inflight)", "non-finite")
    end
    if n < 0 then
        repair_negative(self, n, held)
    end
    self._inflight = 0
    count_anomaly(self, "exit_with_inflight", held)
    rate_limited_log(self, "exit", ngx_WARN,
        "worker exited holding ", tostring(held),
        " slots; reconciled shared counter")
    return true
end

------------------------------------------------------------------------
-- Observability (NOT on the request hot path)
------------------------------------------------------------------------

--- Observability snapshot. Performs several shared-dict reads and a
-- fixed number of heartbeat probes; never call per request. Numeric
-- counters under `stats`, `anomalies` and the flat counters are
-- worker-local (since this worker's start); shared state (`limit`,
-- `inflight`, RTTs, window bookkeeping) is cluster-wide for this
-- nginx instance. No JSON is produced anywhere.
function _M:state()
    local st = self.st
    local dict = st.dict
    local K = st.K
    local cfg = self.cfg
    local now = ngx_now()
    local s = self.stats

    -- numbers only: a foreign non-numeric value must not make the
    -- comparisons below throw
    local function getnum(key)
        local v = dict:get(key)
        if type(v) ~= "number" then
            return nil
        end
        return v
    end

    local limit = getnum(K.limit)
    local inflight = getnum(K.inflight)
    -- worker liveness: heartbeat slots are indexed by worker id; the
    -- per-worker completion times live next to them (published once per
    -- tick, see tick()) and this worker's own may be a tick fresher
    local expected = ngx.worker.count() or 1
    local active = 0
    local last_completion = s.last_completion
    for i = 0, expected - 1 do
        if st:worker_alive(i) then
            active = active + 1
        end
        local lc = st:worker_last_completion(i)
        if lc and (last_completion == nil or lc > last_completion) then
            last_completion = lc
        end
    end
    local since_completion = last_completion and (now - last_completion)

    -- Stuck diagnostics (design.md §9): the pool is exhausted AND has
    -- remained continuously full with no completions on any worker for
    -- stale_threshold seconds. Using min(since_completion, full_for)
    -- prevents false positives when a healthy burst fills the pool right
    -- after a long idle period while still catching both cold-start hangs
    -- and mid-traffic hangs.
    local full = inflight ~= nil and limit ~= nil and inflight >= limit
    local stalled = false
    if not full then
        self._full_since = nil
    else
        if not self._full_since then
            self._full_since = now
        end
        local full_for = now - self._full_since
        if full_for < 0 then
            full_for = 0
        end
        local silent_for = full_for
        if since_completion ~= nil then
            local sc_age = since_completion >= 0 and since_completion or 0
            silent_for = math_min(sc_age, full_for)
        end
        stalled = silent_for > cfg.stale_threshold
    end

    -- Prefer the controller's persisted summary of the last processed
    -- window (stays accurate after delete_window() clears accumulators);
    -- fall back to the live previous window only before the first publish.
    local last_sample_count = getnum(K.last_samples)
    local last_overload_count = getnum(K.last_overloads)
    local last_rejected = getnum(K.last_rejected)
    local last_mean_rtt = getnum(K.last_mean_rtt)
    if last_sample_count == nil then
        local win = floor(now / cfg.sample_window) - 1
        local acc = st:read_window(win)
        if acc then
            last_sample_count = acc.c
            last_overload_count = acc.ovl + acc.tmo + acc.cer
            last_rejected = acc.rej
        end
    end

    local capacity_ok, capacity = pcall(dict.capacity, dict)
    if not capacity_ok then capacity = nil end
    local free_ok, free = pcall(dict.free_space, dict)
    if not free_ok then free = nil end

    local anomalies_total = 0
    local anomalies_copy = {}
    for k, v in pairs(self.anomalies) do
        anomalies_total = anomalies_total + v
        anomalies_copy[k] = v
    end

    local probe_restore = getnum(K.probe_restore)

    return {
        name = cfg.name,
        algorithm = cfg.algorithm,
        dry_run = cfg.dry_run,

        limit = limit,
        float_limit = getnum(K.limit_f),
        inflight = inflight,
        local_inflight = self._inflight,

        short_rtt = getnum(K.short_rtt),
        long_rtt = getnum(K.long_rtt),
        gradient = getnum(K.gradient),
        probe_restore = probe_restore,
        probe_start = getnum(K.probe_start),
        probe_active = probe_restore ~= nil,

        window = floor(now / cfg.sample_window),
        last_window = getnum(K.last_window),
        last_update = getnum(K.last_update),
        last_sample_count = last_sample_count,
        last_overload_count = last_overload_count,
        last_rejected = last_rejected,
        last_mean_rtt = last_mean_rtt,

        admitted_total = s.admitted_total,
        rejected_total = s.rejected_total,
        would_reject_total = s.would_reject_total,
        sample_count = s.sample_count,

        controller_updates = self.controller_updates or 0,
        controller_skips = self.controller_skips or 0,
        internal_errors = self.internal_errors,
        counter_anomalies = anomalies_total,
        anomalies = anomalies_copy,
        timer_failures = self.timer_failures or 0,

        last_completion_age = since_completion,
        controller_stalled = stalled,
        workers_active = active,
        workers_expected = expected,
        abrupt_worker_exits = getnum(K.abrupt_worker_exits) or 0,

        shared_dict_capacity = capacity,
        shared_dict_free = free,
    }
end

-- Exposed for tests and the scheduler.
_M.HB_TTL = HB_TTL
_M.rate_limited_log = rate_limited_log
_M.count_anomaly = count_anomaly
_M.default_observation = default_observation
_M.OUTCOMES = OUTCOMES

return _M
