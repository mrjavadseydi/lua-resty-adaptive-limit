-- Parser for NGINX upstream timing variables ($upstream_response_time,
-- $upstream_header_time, $upstream_connect_time).
--
-- With upstream retries these variables hold multiple values separated
-- by commas, colons and/or spaces, e.g. "0.005, 0.010". Colons separate
-- attempts made by different upstream groups after an internal redirect.
-- "-" means that attempt produced no timing (e.g. connect failure).
-- Calling tonumber() on the raw value would either yield nil or, worse,
-- silently parse only the first token depending on LuaJIT's conversion
-- semantics — so a compound value is parsed here, explicitly:
--
--   choice = "last"  the final attempt's duration (default: the attempt
--                    whose response the client actually saw)
--   choice = "max"   the slowest attempt
--   choice = "sum"   total time spent across attempts
--
-- Any token that is not a finite non-negative number makes the whole
-- value unusable: the parser returns nil and no observation is recorded.
-- Missing data is preferable to a wrong number.

local tonumber = tonumber
local math_huge = math.huge
local string_byte = string.byte
local string_sub = string.sub

local _M = {}

function _M.parse(raw, choice)
    if raw == nil or raw == "" or raw == "-" then
        return nil
    end

    -- Fast path (99.9% of requests — single upstream attempt without
    -- retries): tonumber() is JIT-compiled in LuaJIT with zero allocations
    -- and returns nil on compound strings containing separators ("," / ":")
    -- or multiple space-separated tokens.
    local single = tonumber(raw)
    if single ~= nil then
        if single == single and single >= 0 and single < math_huge then
            return single
        end
        return nil
    end

    -- Compound value (retries / redirects across upstream groups): byte
    -- scanning avoids string.gmatch, which is NYI in LuaJIT.
    local len = #raw
    local i = 1
    local total = 0
    local max_v
    local last_v
    local count = 0

    while i <= len do
        while i <= len do
            local b = string_byte(raw, i)
            if b ~= 44 and b ~= 58 and b ~= 32 and (b < 9 or b > 13) then
                break
            end
            i = i + 1
        end
        if i > len then
            break
        end
        local start = i
        while i <= len do
            local b = string_byte(raw, i)
            if b == 44 or b == 58 or b == 32 or (b >= 9 and b <= 13) then
                break
            end
            i = i + 1
        end
        local v = tonumber(string_sub(raw, start, i - 1))
        if v == nil or v ~= v or v < 0 or v == math_huge then
            return nil
        end
        total = total + v
        if max_v == nil or v > max_v then
            max_v = v
        end
        last_v = v
        count = count + 1
    end

    if count == 0 then
        return nil
    end
    if choice == "sum" then
        return total
    end
    if choice == "max" then
        return max_v
    end
    return last_v
end

return _M
