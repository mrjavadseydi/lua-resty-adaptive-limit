-- Optional HTTP-facing helpers. Deliberately outside the core limiter:
-- the low-level API returns decisions and never touches nginx response
-- state itself.

local errors = require("resty.adaptive_limit.errors")

local ngx = ngx
local ngx_exit = ngx.exit
local tostring = tostring
local math_random = math.random
local math_floor = math.floor
local math_ceil = math.ceil

local _M = {}

--- Produce the configured rejection response.
-- err must be one of the limiter's error constants. "rejected" maps to
-- the configured rejection_status (default 503 — backend capacity
-- exhaustion; 429 fits client-facing quota policies instead, see README)
-- with a Retry-After header; limiter-internal failures map to 500.
-- Must be called from a content/access phase that is allowed to produce
-- a response.
function _M.reject(cfg, err)
    -- ngx.header is per-request: it must be read at call time, never
    -- cached at module load
    if err == errors.REJECTED then
        local jitter = cfg.retry_after_jitter
        if jitter and jitter > 0 and cfg.retry_after > 0 then
            local ra = cfg.retry_after
            local lo = math_floor(ra * (1 - jitter))
            if lo < 0 then
                lo = 0
            end
            local hi = math_ceil(ra * (1 + jitter))
            ngx.header["Retry-After"] = tostring(math_random(lo, hi))
        else
            ngx.header["Retry-After"] = cfg.retry_after_header
                or tostring(cfg.retry_after)
        end
        ngx_exit(cfg.rejection_status)
        return
    end
    ngx_exit(500)
end

return _M
