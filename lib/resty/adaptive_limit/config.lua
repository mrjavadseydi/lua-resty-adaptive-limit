-- Configuration building and validation (design.md §3).
--
-- Everything here runs once, in adaptive.new() — never per request. The
-- result is a *flattened* config of scalar fields: the request path and
-- the controllers only ever touch cfg.<scalar>, no nested table lookups.
--
-- Invalid configuration is a startup error with a descriptive message,
-- never a silently accepted value. build() returns (nil, message) on
-- rejection; the internal validators return a plain message string or
-- nil so callers cannot confuse "the message" with "no error".

local _M = {}

local math_huge = math.huge

local function finite_number(v)
    return type(v) == "number" and v == v and v < math_huge and v > -math_huge
end

local ALGORITHMS = {
    gradient2 = true,
    aimd = true,
}

local PROFILES = {
    -- conservative: sheds early, grows slowly, backs off hard — for
    -- critical backends where queue formation is expensive
    conservative = {
        rtt_tolerance = 1.5,
        min_gradient = 0.5,
        smoothing = 0.35,
        overload_failure_ratio = 0.05,
        overload_backoff = 0.7,
        min_samples = 30,
    },
    -- balanced: the documented defaults
    balanced = {},
    -- responsive: tolerates bursts before shedding (2.5x RTT), then reacts
    -- and recovers quickly — for spiky workloads with cheap queueing
    responsive = {
        rtt_tolerance = 2.5,
        smoothing = 0.65,
        overload_failure_ratio = 0.15,
        overload_backoff = 0.85,
        min_samples = 10,
    },
}

local FAILURE_MODES = {
    fail_open = true,
    fail_closed = true,
}

local LATENCY_SOURCES = {
    request_time = true,
    upstream_response_time = true,
    upstream_header_time = true,
    manual = true,
}

local RTT_AGGREGATIONS = {
    mean = true,
    geometric_mean = true,
}

local UPSTREAM_CHOICES = {
    last = true,
    max = true,
    sum = true,
}

-- Limiter names become shared-dict key components and log prefixes.
-- Bounded, lowercase, no whitespace/control characters. Lua patterns, no
-- regex engine: validation runs only at startup anyway.
local NAME_PATTERN = "^%l[%l%d%.%-%_]*$"
local NAME_MAX = 63

-- Every option build() reads. Anything else is a typo (initial_limti)
-- that would otherwise silently activate the default.
local KNOWN = {}
for _, k in ipairs({
    "name", "shared_dict", "algorithm", "profile", "failure_mode",
    "latency_source", "upstream_time_choice", "rtt_aggregation",
    "rejection_status", "retry_after", "retry_after_jitter",
    "stale_threshold", "allow_internal", "dry_run", "priority_thresholds",
    "limit_cache_ttl", "on_update", "on_anomaly", "outcome_classifier",
    "min_limit", "max_limit", "initial_limit", "sample_window",
    "aggregation_grace", "min_samples", "rtt_tolerance", "min_gradient",
    "smoothing", "headroom_min", "headroom_max", "baseline_alpha",
    "sample_alpha", "overload_min_samples", "overload_failure_ratio",
    "overload_backoff", "probe_interval", "probe_fraction", "probe_stagger",
    "aimd_increment", "aimd_decrease",
}) do
    KNOWN[k] = true
end

local function fail(msg)
    return "adaptive_limit config: " .. msg
end

local function positive_num(v, name)
    if not finite_number(v) or v <= 0 then
        return fail(name .. " must be a positive number")
    end
end

local function integer_in_range(v, name, lo, hi)
    if type(v) ~= "number" or v % 1 ~= 0 or v < lo or v > hi then
        return fail(name .. string.format(" must be an integer in [%d, %d]", lo, hi))
    end
end

function _M.build(user)
    if type(user) ~= "table" then
        return nil, fail("options table required")
    end
    for k in pairs(user) do
        if not KNOWN[k] then
            return nil, fail("unknown option \"" .. tostring(k) .. "\"")
        end
    end

    local name = user.name
    if type(name) ~= "string" or #name == 0 or #name > NAME_MAX
        or not name:match(NAME_PATTERN) then
        return nil, fail("name must match [a-z][a-z0-9_.-]{0,62}")
    end

    local shared_dict = user.shared_dict
    if type(shared_dict) ~= "string" or #shared_dict == 0 then
        return nil, fail("shared_dict must be the name of a lua_shared_dict zone")
    end

    local raw_algorithm = user.algorithm
    local algorithm
    local custom_algorithm
    if raw_algorithm == nil then
        algorithm = "gradient2"
    elseif type(raw_algorithm) == "string" then
        if not ALGORITHMS[raw_algorithm] then
            return nil, fail("algorithm must be \"gradient2\", \"aimd\", or a controller table")
        end
        algorithm = raw_algorithm
    elseif type(raw_algorithm) == "table" and type(raw_algorithm.update) == "function" then
        if raw_algorithm.name ~= nil
            and (type(raw_algorithm.name) ~= "string" or #raw_algorithm.name == 0) then
            return nil, fail("custom algorithm name must be a non-empty string")
        end
        algorithm = raw_algorithm.name or "custom"
        custom_algorithm = raw_algorithm
    else
        return nil, fail("algorithm must be \"gradient2\", \"aimd\", or a controller table with update()")
    end

    local profile_name = user.profile or "balanced"
    local profile = PROFILES[profile_name]
    if not profile then
        return nil, fail(
            "profile must be \"conservative\", \"balanced\" or \"responsive\"")
    end

    -- helper: option > profile (explicit configuration always wins)
    local function opt(key, default)
        local v = user[key]
        if v == nil then
            v = profile[key]
        end
        if v == nil then
            v = default
        end
        return v
    end

    local failure_mode = user.failure_mode or "fail_open"
    if not FAILURE_MODES[failure_mode] then
        return nil, fail("failure_mode must be \"fail_open\" or \"fail_closed\"")
    end

    local allow_internal = user.allow_internal
    if allow_internal == nil then allow_internal = false end
    local dry_run = user.dry_run
    if dry_run == nil then dry_run = false end
    local probe_stagger = user.probe_stagger
    if probe_stagger == nil then probe_stagger = true end

    local cfg = {
        name = name,
        shared_dict = shared_dict,
        algorithm = algorithm,
        custom_algorithm = custom_algorithm,
        failure_mode = failure_mode,
        latency_source = user.latency_source or "request_time",
        upstream_time_choice = user.upstream_time_choice or "last",
        rtt_aggregation = user.rtt_aggregation or "mean",
        rejection_status = user.rejection_status or 503,
        retry_after = user.retry_after or 1,
        retry_after_jitter = user.retry_after_jitter or 0,
        stale_threshold = opt("stale_threshold", 30),
        allow_internal = allow_internal,
        dry_run = dry_run,
        limit_cache_ttl = user.limit_cache_ttl or 0,
        probe_stagger = probe_stagger,
        on_update = user.on_update,
        on_anomaly = user.on_anomaly,
        outcome_classifier = user.outcome_classifier,
    }

    if not LATENCY_SOURCES[cfg.latency_source] then
        return nil, fail("latency_source must be \"request_time\", " ..
            "\"upstream_response_time\", \"upstream_header_time\" or \"manual\"")
    end
    if not UPSTREAM_CHOICES[cfg.upstream_time_choice] then
        return nil, fail("upstream_time_choice must be \"last\", \"max\" or \"sum\"")
    end
    if not RTT_AGGREGATIONS[cfg.rtt_aggregation] then
        return nil, fail("rtt_aggregation must be \"mean\" or \"geometric_mean\"")
    end

    local err = integer_in_range(cfg.rejection_status,
        "rejection_status", 400, 599)
    if err then return nil, err end

    if not finite_number(cfg.retry_after) or cfg.retry_after < 0 then
        return nil, fail("retry_after must be a non-negative number")
    end
    cfg.retry_after_header = tostring(cfg.retry_after)

    if not finite_number(cfg.retry_after_jitter)
        or cfg.retry_after_jitter < 0 or cfg.retry_after_jitter > 1 then
        return nil, fail("retry_after_jitter must be in [0, 1]")
    end

    if not finite_number(cfg.stale_threshold) or cfg.stale_threshold <= 0 then
        return nil, fail("stale_threshold must be a positive number")
    end
    if type(cfg.allow_internal) ~= "boolean" then
        return nil, fail("allow_internal must be a boolean")
    end
    if type(cfg.dry_run) ~= "boolean" then
        return nil, fail("dry_run must be a boolean")
    end
    if type(cfg.probe_stagger) ~= "boolean" then
        return nil, fail("probe_stagger must be a boolean")
    end
    if not finite_number(cfg.limit_cache_ttl) or cfg.limit_cache_ttl < 0 then
        return nil, fail("limit_cache_ttl must be a non-negative number")
    end
    if user.priority_thresholds ~= nil then
        if type(user.priority_thresholds) ~= "table" then
            return nil, fail("priority_thresholds must be a table")
        end
        local thresholds = {}
        local count = 0
        for k, v in pairs(user.priority_thresholds) do
            if type(k) ~= "string" or #k == 0 then
                return nil, fail("priority_thresholds keys must be non-empty strings")
            end
            if not finite_number(v) or v <= 0 or v > 1 then
                return nil, fail("priority_thresholds[\"" .. k .. "\"] must be in (0, 1]")
            end
            thresholds[k] = v
            count = count + 1
        end
        if count == 0 then
            return nil, fail("priority_thresholds must not be empty")
        end
        cfg.priority_thresholds = thresholds
    end
    if cfg.on_update ~= nil and type(cfg.on_update) ~= "function" then
        return nil, fail("on_update must be a function")
    end
    if cfg.on_anomaly ~= nil and type(cfg.on_anomaly) ~= "function" then
        return nil, fail("on_anomaly must be a function")
    end
    if cfg.outcome_classifier ~= nil
        and type(cfg.outcome_classifier) ~= "function" then
        return nil, fail("outcome_classifier must be a function")
    end

    -- limits
    cfg.min_limit = opt("min_limit", 1)
    cfg.max_limit = opt("max_limit", 2000)
    cfg.initial_limit = opt("initial_limit", 50)

    err = integer_in_range(cfg.min_limit, "min_limit", 1, 2 ^ 31)
    if err then return nil, err end
    err = integer_in_range(cfg.max_limit, "max_limit", 1, 2 ^ 31)
    if err then return nil, err end
    err = integer_in_range(cfg.initial_limit, "initial_limit", 1, 2 ^ 31)
    if err then return nil, err end
    if cfg.min_limit > cfg.max_limit then
        return nil, fail("min_limit must be <= max_limit")
    end
    if cfg.initial_limit < cfg.min_limit
        or cfg.initial_limit > cfg.max_limit then
        return nil, fail("initial_limit must be within [min_limit, max_limit]")
    end

    -- windows
    cfg.sample_window = opt("sample_window", 1.0)
    err = positive_num(cfg.sample_window, "sample_window")
    if err then return nil, err end

    cfg.aggregation_grace = opt("aggregation_grace", 0.35)
    if not finite_number(cfg.aggregation_grace) or cfg.aggregation_grace < 0 then
        return nil, fail("aggregation_grace must be a non-negative number")
    end

    cfg.min_samples = opt("min_samples", 20)
    err = integer_in_range(cfg.min_samples, "min_samples", 1, 2 ^ 31)
    if err then return nil, err end

    -- controller knobs
    cfg.rtt_tolerance = opt("rtt_tolerance", 2.0)
    if not finite_number(cfg.rtt_tolerance) or cfg.rtt_tolerance <= 1 then
        return nil, fail("rtt_tolerance must be a number > 1")
    end

    cfg.min_gradient = opt("min_gradient", 0.5)
    if not finite_number(cfg.min_gradient) or cfg.min_gradient <= 0
        or cfg.min_gradient >= 1 then
        return nil, fail("min_gradient must be in (0, 1)")
    end

    cfg.smoothing = opt("smoothing", 0.5)
    if not finite_number(cfg.smoothing) or cfg.smoothing <= 0
        or cfg.smoothing > 1 then
        return nil, fail("smoothing must be in (0, 1]")
    end

    cfg.headroom_min = opt("headroom_min", 1)
    cfg.headroom_max = opt("headroom_max", 50)
    if not finite_number(cfg.headroom_min) or cfg.headroom_min < 0 then
        return nil, fail("headroom_min must be a non-negative number")
    end
    if not finite_number(cfg.headroom_max)
        or cfg.headroom_max < cfg.headroom_min then
        return nil, fail("headroom_max must be >= headroom_min")
    end

    cfg.baseline_alpha = opt("baseline_alpha", 0.05)
    if not finite_number(cfg.baseline_alpha) or cfg.baseline_alpha <= 0
        or cfg.baseline_alpha >= 1 then
        return nil, fail("baseline_alpha must be in (0, 1)")
    end

    cfg.sample_alpha = opt("sample_alpha", 0.5)
    if not finite_number(cfg.sample_alpha) or cfg.sample_alpha <= 0
        or cfg.sample_alpha > 1 then
        return nil, fail("sample_alpha must be in (0, 1]")
    end

    -- overload backoff
    cfg.overload_min_samples = opt("overload_min_samples", 20)
    err = integer_in_range(cfg.overload_min_samples,
        "overload_min_samples", 1, 2 ^ 31)
    if err then return nil, err end

    cfg.overload_failure_ratio = opt("overload_failure_ratio", 0.10)
    if not finite_number(cfg.overload_failure_ratio)
        or cfg.overload_failure_ratio <= 0
        or cfg.overload_failure_ratio > 1 then
        return nil, fail("overload_failure_ratio must be in (0, 1]")
    end

    cfg.overload_backoff = opt("overload_backoff", 0.80)
    if not finite_number(cfg.overload_backoff) or cfg.overload_backoff <= 0
        or cfg.overload_backoff >= 1 then
        return nil, fail("overload_backoff must be in (0, 1)")
    end

    -- baseline probe under saturation (controller.common): every
    -- probe_interval windows, two windows at limit * probe_fraction;
    -- 0 disables probing (the baseline then only learns while
    -- app-limited)
    cfg.probe_interval = opt("probe_interval", 30)
    if cfg.probe_interval ~= 0 then
        err = integer_in_range(cfg.probe_interval, "probe_interval", 3, 2 ^ 31)
        if err then return nil, err end
    end

    cfg.probe_fraction = opt("probe_fraction", 0.5)
    if not finite_number(cfg.probe_fraction) or cfg.probe_fraction <= 0
        or cfg.probe_fraction >= 1 then
        return nil, fail("probe_fraction must be in (0, 1)")
    end

    -- aimd-specific
    cfg.aimd_increment = opt("aimd_increment", 1)
    if not finite_number(cfg.aimd_increment) or cfg.aimd_increment <= 0 then
        return nil, fail("aimd_increment must be a positive number")
    end
    cfg.aimd_decrease = opt("aimd_decrease", 0.8)
    if not finite_number(cfg.aimd_decrease) or cfg.aimd_decrease <= 0
        or cfg.aimd_decrease >= 1 then
        return nil, fail("aimd_decrease must be in (0, 1)")
    end

    return cfg
end

return _M
