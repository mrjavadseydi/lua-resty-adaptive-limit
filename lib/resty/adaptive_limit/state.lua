-- Shared-dictionary state layer.
--
-- Owns every key the module reads or writes, all of them interned at
-- construction time. The request path performs zero string construction:
-- admission touches exactly K_limit and K_inflight.
--
-- Key layout (prefix = "al:<schema>:<name>:"):
--   limit, inflight, long_rtt, short_rtt, gradient, probe_restore,
--   last_window, last_update   — permanent controller state
--   sample_window             — immutable window size for reload validation
--   controller_lease          — limiter-wide publication lease (TTL + cleanup)
--   lc:<worker_id>             — that worker's newest completion time
--   w:<n>:c|s|ovl|tmo|err|abt|rej|cmp — per-window aggregate accumulators;
--       every writer uses atomic incr (init 0), so flushes from any
--       number of workers are race-free by construction. Keys carry an
--       exptime (set once per window per worker, on rollover) so an
--       interrupted controller cannot leak window keys; the controller
--       additionally deletes them after processing.
--   hb:<worker_id>             — worker heartbeat (TTL only)
--
-- All methods return library-level results; raw dict error strings are
-- propagated to the caller (limiter.lua classifies them).
--
-- Every write is non-evicting (safe_add / safe_set, incr without init).
-- The plain variants make room by evicting least-recently-used keys, and
-- in this zone those are permanent ones: a window accumulator created in
-- a full zone would drop a limiter's inflight counter (admission then
-- runs uncapped under fail_open) or its sample_window marker (the next
-- worker start is refused as legacy state). A full zone must fail the
-- write that needs the room, loudly, instead.

-- expire() lives in lua-resty-core, not on the C shared-dict metatable.
-- Every supported OpenResty (>= 1.19.3.1) loads it already; the explicit
-- require keeps that true for embedders. Missing is fine (plain Lua unit
-- tests); start() refuses a dict that still has no expire.
pcall(require, "resty.core")

local WINDOW_FIELDS = { "c", "s", "ls", "ovl", "tmo", "cer", "err", "abt",
    "rej", "cmp" }

local floor = math.floor

local _M = {}

_M.SCHEMA_VERSION = 1

-- The schema marker lives OUTSIDE the versioned per-limiter namespace:
-- if it sat at "al:<version>:..." an upgraded library would simply use a
-- different prefix and old/new workers would split-brain into two
-- independent counters inside the same zone without ever detecting each
-- other. One dict-global marker makes an incompatible shared state a
-- loud startup error instead.
_M.SCHEMA_KEY = "adaptive_limit:schema"

function _M.new(dict, name)
    if not dict then
        return nil, "shared dict not found"
    end
    local prefix = "al:" .. _M.SCHEMA_VERSION .. ":" .. name .. ":"

    local K = {
        limit       = prefix .. "limit",       -- published integer limit
        limit_f     = prefix .. "limit_f",     -- controller float state
        inflight    = prefix .. "inflight",
        long_rtt    = prefix .. "long_rtt",
        short_rtt   = prefix .. "short_rtt",
        gradient    = prefix .. "gradient",
        probe_restore  = prefix .. "probe_restore",  -- set only mid-probe
        probe_start    = prefix .. "probe_start",    -- window id when active probe began
        probe_offset   = prefix .. "probe_offset",   -- per-limiter stagger phase
        probe_due      = prefix .. "probe_due",      -- deferred probe flag
        probe_cooldown = prefix .. "probe_cooldown", -- post-probe refill window end
        last_window = prefix .. "last_window",
        last_update = prefix .. "last_update",
        last_samples   = prefix .. "last_samples",
        last_overloads = prefix .. "last_overloads",
        last_rejected  = prefix .. "last_rejected",
        last_mean_rtt  = prefix .. "last_mean_rtt",
        sample_window = prefix .. "sample_window",
        controller_lease = prefix .. "controller_lease",
        abrupt_worker_exits = prefix .. "abrupt_exits",
    }

    local state = {
        dict = dict,
        K = K,
        prefix = prefix,
        -- 2-slot per-window key cache: avoids ping-pong string reallocations
        -- between flush(N) and control(N-1)/state() on the control path.
        _win_a = { n = nil },
        _win_b = { n = nil },
        _win_next_b = false,
    }

    return setmetatable(state, { __index = _M })
end

-- Window accumulator key cache (2-slot): control path only.
function _M:window_keys(n)
    local a = self._win_a
    if a.n == n then
        return a
    end
    local b = self._win_b
    if b.n == n then
        return b
    end
    local slot
    if self._win_next_b then
        slot = b
        self._win_next_b = false
    else
        slot = a
        self._win_next_b = true
    end
    local p = self.prefix .. "w:" .. n .. ":"
    slot.n = n
    for i = 1, #WINDOW_FIELDS do
        local f = WINDOW_FIELDS[i]
        slot[f] = p .. f
    end
    return slot
end

-- Atomic add of a partial aggregate into window n. init 0 makes the
-- first writer create the key; concurrent flushers serialize inside the
-- shared dictionary. window_ttl is applied on EVERY write (not just the
-- first): a field whose first write lands after a worker's first flush
-- of the window must still get the backstop expiry, and this way no
-- per-worker rollover state is needed. One extra expire per written
-- field per tick — control-path cost only.
function _M:add_window(n, field, delta, window_ttl)
    local dict = self.dict
    local expire = dict.expire
    if type(expire) ~= "function" then
        return nil, "shared dict expire() requires lua-resty-core"
    end
    local keys = self:window_keys(n)
    local key = keys[field]
    -- First write of the window creates the key with safe_add (its TTL
    -- covers the gap before expire()); incr with init would evict. incr
    -- keeps an existing key's TTL, so expire() refreshes it every write.
    local value, err = dict:incr(key, delta)
    if err == "not found" then
        local ok, aerr = dict:safe_add(key, 0, window_ttl)
        if not ok and aerr ~= "exists" then
            return nil, aerr
        end
        value, err = dict:incr(key, delta)
    end
    if not value then
        return nil, err
    end
    local ok, eerr = expire(dict, key, window_ttl)
    if not ok then
        -- The delta is in the accumulator. Returning nil here would make
        -- flush retry the incr and double-count. The error is the TTL.
        return value, eerr or "expire failed"
    end
    return value
end

-- Read all accumulators of window n; missing keys read as 0.
-- (dict:get returns nil, "not found" for absent keys — that is a normal
-- empty accumulator here, only genuine errors are propagated.)
function _M:read_window(n)
    local keys = self:window_keys(n)
    local out = {}
    local dict = self.dict
    for i = 1, #WINDOW_FIELDS do
        local f = WINDOW_FIELDS[i]
        local v, err = dict:get(keys[f])
        if v == nil and err and err ~= "not found" then
            return nil, err
        end
        -- a foreign non-numeric value reads as an empty accumulator
        out[f] = type(v) == "number" and v or 0
    end
    return out
end

function _M:delete_window(n)
    local keys = self:window_keys(n)
    for i = 1, #WINDOW_FIELDS do
        self.dict:delete(keys[WINDOW_FIELDS[i]])
    end
end

-- One limiter-wide lease serializes different windows as well as workers.
function _M:try_controller_lease(owner, ttl)
    return self.dict:safe_add(self.K.controller_lease, owner, ttl)
end

function _M:controller_lease_owned(owner)
    return self.dict:get(self.K.controller_lease) == owner
end

function _M:release_controller_lease(owner)
    if self:controller_lease_owned(owner) then
        self.dict:delete(self.K.controller_lease)
    end
end

function _M:heartbeat(worker_id, now, ttl)
    return self.dict:safe_set(self.prefix .. "hb:" .. worker_id, now, ttl)
end

function _M:worker_alive(worker_id, _now)
    local v = self.dict:get(self.prefix .. "hb:" .. worker_id)
    return v ~= nil, v
end

-- PID-scoped worker lifecycle markers used to distinguish graceful HUP
-- reload drains from abrupt SIGKILL/segfault respawns (where nginx
-- immediately reuses the same worker_id and refreshes hb:<worker_id>).
function _M:get_worker_pid(worker_id)
    return self.dict:get(self.prefix .. "wpid:" .. worker_id)
end

function _M:set_worker_pid(worker_id, pid)
    return self.dict:safe_set(self.prefix .. "wpid:" .. worker_id, pid)
end

function _M:clear_worker_pid(worker_id, pid)
    local key = self.prefix .. "wpid:" .. worker_id
    if self.dict:get(key) == pid then
        self.dict:delete(key)
    end
end

function _M:pid_heartbeat(pid, now, ttl)
    return self.dict:safe_set(self.prefix .. "whb:" .. pid, now, ttl)
end

function _M:pid_alive(pid)
    return self.dict:get(self.prefix .. "whb:" .. pid) ~= nil
end

function _M:clear_pid_heartbeat(pid)
    self.dict:delete(self.prefix .. "whb:" .. pid)
end

function _M:mark_pid_exiting(pid, ttl)
    return self.dict:safe_set(self.prefix .. "wshut:" .. pid, 1, ttl or 300)
end

function _M:mark_pid_clean(pid, ttl)
    return self.dict:safe_set(self.prefix .. "wclean:" .. pid, 1, ttl or 60)
end

function _M:pid_clean_or_exiting(pid)
    return self.dict:get(self.prefix .. "wclean:" .. pid) ~= nil
        or self.dict:get(self.prefix .. "wshut:" .. pid) ~= nil
end

function _M:record_abrupt_exit()
    local dict = self.dict
    local key = self.K.abrupt_worker_exits
    local v, err = dict:incr(key, 1)
    if err == "not found" then
        local ok, aerr = dict:safe_add(key, 0)
        if not ok and aerr ~= "exists" then
            return nil, aerr
        end
        v, err = dict:incr(key, 1)
    end
    return v, err
end

function _M:read_schema()
    return self.dict:get(self.SCHEMA_KEY)
end

function _M:write_schema()
    -- no TTL; add so a concurrent first-worker race is benign
    return self.dict:safe_add(self.SCHEMA_KEY, tostring(self.SCHEMA_VERSION))
end

-- Controller state read/write (control path only). Missing keys come
-- back as nil fields; the return value is nil only on genuine dict
-- errors.
function _M:read_controller_state()
    local dict = self.dict
    local K = self.K
    local cs = {}
    local fields = { "limit", "limit_f", "long_rtt", "short_rtt",
        "probe_restore", "probe_start", "probe_offset", "probe_due",
        "probe_cooldown", "last_window" }
    local keys = { K.limit, K.limit_f, K.long_rtt, K.short_rtt,
        K.probe_restore, K.probe_start, K.probe_offset, K.probe_due,
        K.probe_cooldown, K.last_window }
    for i = 1, #fields do
        local v, err = dict:get(keys[i])
        if v == nil and err and err ~= "not found" then
            return nil, err
        end
        cs[fields[i]] = v
    end
    return cs
end

-- Returns true, or nil + the first dict error. last_window is written
-- LAST: if a write fails (no memory) or the worker dies mid-publish,
-- last_window lags and the window is simply processed again — at worst
-- one extra smoothing step on values that are clamped and finite either
-- way. (Writing last_window first instead would skip the window; both
-- failure orders are bounded, the repeated-update order keeps more
-- signal.)
-- Optional trailing arguments (probe_start, probe_due, summary) keep the
-- historical 7-argument signature backwards compatible.
function _M:publish_controller_state(limit_f, long_rtt, short_rtt, gradient,
                                     probe_restore, last_window, now,
                                     probe_start, probe_due, summary,
                                     probe_cooldown)
    local dict = self.dict
    local K = self.K
    -- nil RTT state means "no valid value" (not seeded yet, or dropped by
    -- repair_state): the key must go, or a corrupt foreign value would
    -- be read back and rejected again on every window.
    local function put(key, value)
        if value == nil then
            return dict:delete(key)
        end
        return dict:safe_set(key, value)
    end
    if gradient ~= nil then
        -- diagnostics only; kept across held windows (which carry none)
        dict:safe_set(K.gradient, gradient)
    end
    if summary then
        -- diagnostics only: persist last closed window's counts so state()
        -- stays accurate after delete_window() cleans up the accumulators.
        dict:safe_set(K.last_samples, summary.samples)
        dict:safe_set(K.last_overloads, summary.overloads)
        dict:safe_set(K.last_rejected, summary.rejected)
        if summary.mean_rtt ~= nil then
            dict:safe_set(K.last_mean_rtt, summary.mean_rtt)
        else
            dict:delete(K.last_mean_rtt)
        end
    end
    local ok, err = put(K.limit_f, limit_f)
    if ok then ok, err = put(K.limit, floor(limit_f)) end
    if ok then ok, err = put(K.long_rtt, long_rtt) end
    if ok then ok, err = put(K.short_rtt, short_rtt) end
    if ok then ok, err = put(K.probe_restore, probe_restore) end
    if ok then ok, err = put(K.probe_start, probe_start) end
    if ok then ok, err = put(K.probe_due, probe_due and 1 or nil) end
    if ok then ok, err = put(K.probe_cooldown, probe_cooldown) end
    if ok then ok, err = put(K.last_update, now) end
    if ok then ok, err = put(K.last_window, last_window) end
    if not ok then
        return nil, err
    end
    return true
end

-- Per-worker newest completion time (no TTL: a dead worker's last
-- completion is still a completion). One key per worker, so no
-- cross-worker read-modify-write exists; state() takes the max.
function _M:publish_last_completion(worker_id, t)
    return self.dict:safe_set(self.prefix .. "lc:" .. worker_id, t)
end

function _M:worker_last_completion(worker_id)
    local v = self.dict:get(self.prefix .. "lc:" .. worker_id)
    return type(v) == "number" and v or nil
end

return _M
