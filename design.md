# lua-resty-adaptive-limit — Design

Adaptive concurrency limiting and load shedding for OpenResty. The allowed
number of concurrent requests against a protected capacity pool adjusts
automatically from observed completion latency and explicit overload signals,
so excess load is shed *early* instead of piling onto a saturating upstream.

Design principles, in priority order: correctness; predictable behavior under
failure; extremely low request-path overhead; controller stability; bounded
CPU and memory; multi-worker correctness; operational visibility; API
simplicity. No claim in this document is unfalsifiable: every property is
either trivially inspectable in the code or backed by a test, a simulation,
or a benchmark in this repository.

## 1. The two planes

### Fast path — per request, O(1), allocation-free

Runs in `access_by_lua` / `log_by_lua` (or the low-level API from any Lua
phase). Responsibilities: read the current limit, atomically take a
concurrency slot, admit or reject, release on completion, accumulate one
worker-local observation. It never performs: network/DNS/file I/O, Redis,
JSON, regex, `string.format`, controller math, histogram merges, timer
creation, `resty.lock`, per-request logging, dynamic key construction, or
configuration parsing.

Admission cost budget (shared-memory ops): 1 read of `limit` + 1 atomic
`incr` of `inflight`; a rejected request pays one extra `incr` to roll the
reservation back. A released request pays 1 atomic `incr` (decrement). The
observation update touches only a fixed-size worker-local Lua structure.

### Control path — timer driven, never per request

One `ngx.timer.every` per worker (the *scheduler*) services **all** limiter
instances: flush worker-local aggregates into shared per-window accumulators,
refresh worker heartbeats, and — for at most one worker per limiter per
window — run the controller update. No per-request timers are ever created;
no per-limiter timers beyond the one scheduler.

## 2. Public API

```lua
local adaptive = require "resty.adaptive_limit"

local limiter, err = adaptive.new({
    name         = "payments",        -- required
    shared_dict  = "adaptive_limit",  -- required (lua_shared_dict zone name)
    algorithm    = "gradient2",       -- "gradient2" (default) | "aimd"
    -- ... options below ...
})

-- Low-level API (maximum performance; no ngx.ctx involvement):
local ok, err = limiter:try_acquire()
--   true                 admitted
--   nil, "rejected"      concurrency limit reached (caller picks the response)
--   nil, <internal err>  limiter failure ("internal_error", "not_started",
--                        "invalid_state"); governed by failure_mode
local ok, err = limiter:release(latency, outcome)
--   latency: seconds (number) or nil when the outcome carries no sample
--   outcome: "success" | "timeout" | "connect_error" | "overload" |
--            "error" | "aborted" | "ignored"  (default "success")

-- Request-lifecycle convenience API:
local ok, err = limiter:access()          -- call in access_by_lua
local ok, err = limiter:log()             -- call in log_by_lua; idempotent

-- Convenience rejection helper (outside the core; optional):
limiter:enforce(err)                      -- sets Retry-After, ngx.exit(status)

-- Observability (not on the hot path):
local state = limiter:state()

-- Module-level lifecycle (call once per worker from init_worker_by_lua):
local ok, err = adaptive.start({ flush_interval = 0.2 })
local ok, err = adaptive.stop()           -- test/shutdown use

-- Errors are stable string constants, interned and identity-comparable:
adaptive.errors.REJECTED        == "rejected"
adaptive.errors.INTERNAL_ERROR  == "internal_error"
adaptive.errors.NOT_STARTED     == "not_started"
adaptive.errors.INVALID_STATE   == "invalid_state"
```

`err == "rejected"` (string compare) and `err == adaptive.errors.REJECTED`
are the same comparison; errors are plain interned strings so no error
object is ever allocated per rejection.

### `access()` / `log()` contract

- `access()` stores a single scalar under a **precomputed** `ngx.ctx` key
  (`"alim:" .. name`); no per-request table is allocated by the library.
- `log()` order of operations (telemetry can never block accounting):
  1. validate the request was admitted by *this* limiter (ctx flag)
  2. release the concurrency slot (shared decrement + worker-local mirror)
  3. clear the admission flag, set the released flag
  4. record the latency/outcome observation into worker-local stats
  5. optional hooks (`on_anomaly`) — pcall-protected
- `log()` is idempotent: a second call sees the released flag and returns
  without touching counters. `log()` without a matching `access()` is a
  no-op (supports mixed low-level usage in the same location).
- Re-entry within one location's phase chain: a second `access()` for
  the same limiter in the same request sees the ctx flag and returns
  `true` **without acquiring a second slot**. Internal redirects
  (`error_page`, `ngx.exec`) and subrequests do **not** keep `ngx.ctx`:
  they are guarded separately (`ngx.req.is_internal()`) — their ctx is
  fresh and their log phase never runs / runs only at the chain's end,
  so they bypass admission by default; `allow_internal = true` re-enables
  admission for limiters that live on exec-fronted locations. A request
  is admitted at most once per limiter unless the caller clears the ctx
  flag deliberately.
- **The location that admits must run the log phase**: in `error_page` internal
  redirects, nginx resets `ngx.ctx` and executes only the fallback location's log
  phase. To avoid leaking the admitted slot, the fallback location must explicitly
  call `limiter:release(nil, outcome)` or the error must be handled in the admitting
  location without redirect.
- `access({ bypass = true })` skips admission entirely (health checks,
  streaming endpoints documented in §12).

## 3. Configuration reference

Validation happens once, in `new()`. Invalid configuration aborts startup
with a descriptive error — never silently accepted.

| Option | Type | Default | Notes |
|---|---|---|---|
| `name` | string | required | `[a-z][a-z0-9_.-]{0,62}`; becomes part of precomputed dict keys |
| `shared_dict` | string | required | name of a dedicated `lua_shared_dict` zone |
| `algorithm` | string | `"gradient2"` | `"gradient2"` or `"aimd"` |
| `profile` | string | `"balanced"` | `"conservative"`, `"balanced"`, `"responsive"`; explicit options override profile values |
| `initial_limit` | number | 50 | cold-start limit; `min_limit <= initial_limit <= max_limit` |
| `min_limit` | number | 1 | `>= 1` |
| `max_limit` | number | 2000 | `>= min_limit` |
| `sample_window` | number | 1.0 | controller window seconds; `> 0`; changing it requires a full stop/start |
| `aggregation_grace` | number | 0.35 | seconds after window close before it is processed |
| `min_samples` | number | 20 | minimum usable latency samples for an RTT update |
| `failure_mode` | string | `"fail_open"` | or `"fail_closed"`, see §9 |
| `rtt_tolerance` | number | 2.0 | tolerated short/long RTT ratio before shedding (gradient2) |
| `min_gradient` | number | 0.5 | lower clamp of the gradient (gradient2) |
| `smoothing` | number | 0.5 | limit EWMA factor, `(0, 1]` |
| `headroom_min` / `headroom_max` | number | 1 / 50 | bounds on the `sqrt(limit)` headroom |
| `baseline_alpha` | number | 0.05 | long-RTT (baseline) EWMA speed, `(0, 1)` |
| `sample_alpha` | number | 0.5 | short-RTT EWMA speed, `(0, 1]` |
| `overload_min_samples` | number | 20 | minimum completed outcomes before explicit-signal backoff may trigger |
| `overload_failure_ratio` | number | 0.10 | strong-signal/completion ratio that triggers backoff |
| `overload_backoff` | number | 0.80 | multiplicative backoff, `(0, 1)` |
| `probe_interval` | integer | 30 | windows between baseline probes under saturation; `>= 3`, `0` disables |
| `probe_fraction` | number | 0.5 | limit factor during the two probe windows, `(0, 1)` |
| `latency_source` | string | `"request_time"` | `"request_time"` \| `"upstream_response_time"` \| `"manual"` |
| `upstream_time_choice` | string | `"last"` | when retries produced several upstream timings: `"last"` \| `"max"` \| `"sum"` |
| `rejection_status` | number | 503 | used only by `enforce()` |
| `retry_after` | number | 1 | non-negative seconds; used only by `enforce()` |
| `stale_threshold` | number | 30 | seconds without completions before `controller_stalled` is reported |
| `on_update` | function | nil | `function(snapshot)` after each controller publication (held windows fire nothing) |
| `allow_internal` | boolean | false | admit on internal requests (exec-fronted locations; see §2) |
| `on_anomaly` | function | nil | `function(kind, detail)` for counter anomalies / internal errors |
| `outcome_classifier` | function | nil | `function(status) -> outcome or nil`; errors use the default classifier |

Profiles (tuned via simulation, see `spec/simulation_spec.lua`):
`conservative` = lower `rtt_tolerance`, stronger smoothing, earlier backoff;
`responsive` = the opposite. Explicit options always override profiles; no
undocumented values exist — profile expansions are listed in the README.

## 4. Shared state model

A dedicated `lua_shared_dict` is required and the module never writes keys
outside its namespace. All key strings are interned Lua strings built once
in `new()`; the request path performs no concatenation.

Namespace prefix: `al:<schema_version>:<name>:` (currently `al:1:`).
One dict-global schema marker, `adaptive_limit:schema`, lives *outside*
the versioned namespaces: a future library version would otherwise write
under `al:2:` while old workers kept `al:1:` and neither would ever
detect the other (split-brain counters). With the marker, an
incompatible shared state is a loud startup error.

| Key | Type | Writer | Lifetime |
|---|---|---|---|
| `adaptive_limit:schema` | `"1"` | init_worker (first worker) | permanent |
| `...:limit` | number (integer) | controller lease holder | permanent |
| `...:inflight` | number | admission (incr), release (incr), exit_worker | permanent |
| `...:long_rtt` / `...:short_rtt` / `...:gradient` | number | controller | permanent |
| `...:probe_restore` | number | controller | present only during a baseline probe |
| `...:last_window` | number | controller | permanent |
| `...:last_update` | number | controller | permanent |
| `...:w:<n>:c` / `:s` | number | worker flush (atomic incr) | exptime + explicit delete |
| `...:w:<n>:ovl` / `:tmo` / `:cer` / `:err` / `:abt` / `:rej` / `:cmp` | number | worker flush (atomic incr) | exptime + explicit delete |
| `...:controller_lease` | string `"<pid>:<n>:<seq>"` | lease contender (add) | TTL 5s + owner release |
| `...:hb:<worker_id>` | number (timestamp) | scheduler heartbeat | TTL 5s |
| `...:lc:<worker_id>` | number (timestamp) | scheduler tick (newest completion) | permanent |

Invariants of the shared model:

- Window accumulator keys exist only for windows younger than
  `window + aggregation_grace + lease_ttl + 10s`; they carry an `exptime`
  so nothing can leak even if a controller never runs.
- Worker heartbeat slots are indexed by `ngx.worker.id()`, bounded by
  `ngx.worker.count()`; an expired heartbeat identifies a lost worker.
- The schema marker identifies the shared state; a version mismatch at
  `init_worker` is a hard startup error rather than interpreting or deleting
  foreign data.
- No JSON, no blobs, no Lua-serialized tables: every shared value is a
  number or short string, parseable by any tool.

## 5. Admission algorithm

```lua
-- The shared-dict increment is the admission linearization point.
-- Every successful incr returns a distinct resulting inflight value, so
-- concurrent admissions can never observe the same slot. A result above
-- the current limit is rolled back immediately and the request is rejected.
local limit = dict:get(limit_key)          -- (1)
if limit == nil then
    -- Critical state missing (eviction/resize): re-seed from the worker's
    -- last observed limit, count an anomaly, rate-limited WARN.
    limit = reseed_limit()
end
local n = dict:incr(inflight_key, 1, 0)    -- (2) linearization point
if not n then return internal_error() end
if n <= limit then
    return true                            -- admitted
end
dict:incr(inflight_key, -1)                -- (3) rollback
return nil, REJECTED
```

- The classic `get`-then-`set` race cannot exist: the counter moves only by
  atomic `incr`, and each admission consumes exactly one increment. For a
  **stable** limit `L`, more than `L` requests cannot pass admission
  simultaneously (proven by `t/admission.t` under 1/2/4 workers with
  thousands of repetitions).
- A rejected request can never permanently raise `inflight`: the rollback
  decrement is unconditional; if a decrement ever returns a negative
  value only **this call's** excess is compensated with an atomic
  increment (`min(deducted, -n)`, never a `set`, which would erase a
  sibling's concurrent admission) and a counter anomaly is counted.
  Repairing the whole negative value would also fill a hole another
  worker has not repaired yet. A non-finite counter is surfaced as
  `inflight_corrupted` and left for the operator (§9).

### Semantics while the limit changes

The limit is read *before* the increment, so admission decisions use a limit
value that may be up to one increment-old. Consequences (documented, tested,
bounded):

- *Increase*: a request may be rejected using the stale lower limit for at
  most the instant before the next read; no over-admission is possible.
- *Decrease*: requests admitted just before publication used the old, higher
  limit, so `inflight` may transiently exceed the new limit by the number of
  admissions that crossed the publication point (bounded by live worker
  concurrency). No running request is ever terminated; new admissions are
  rejected until `inflight <= new_limit`. Steady-state behavior after the
  transition satisfies the stable-limit invariant.

## 6. Request accounting and worker-local bookkeeping

Each limiter keeps, in plain module-local Lua state per worker:

- `local_inflight` — number of slots this worker holds (mirrors its share of
  the shared counter). The worker VM is cooperative and single-threaded per
  Lua state; the increment/decrement pairs contain no yield points, so the
  mirror is exact without synchronization.
- Fixed-size stat struct (no arrays, no per-request tables):
  `sample_count, latency_sum, success, timeout, connect_error, overload,
  error, aborted, rejected, admitted_total, rejected_total, last_completion`
- Rate-limited log state (max one message per kind per second per worker).
- Anomaly counters: `internal_errors`, per-kind `counter_anomalies`,
  `timer_failures`, and `controller_skips`.

## 7. Statistics pipeline

```text
request completes (log phase / release)
   ↓  (fast, non-yielding, fixed-size)
worker-local stat struct
   ↓  every flush_interval (scheduler tick)
shared per-window accumulators w:<n>:*  — atomic incr, race-free by design
   ↓  window N-1 closed + aggregation_grace elapsed
controller lease holder aggregates window N-1, computes, publishes
```

- Flushes are partial aggregates: `incr` on the window's accumulator keys.
  Atomic increments mean worker flushes never need locks and never lose
  updates, regardless of worker count.
- The controller reads a window only after it is closed *and* the grace
  period passed, so straggler flushes are accounted for. After processing,
  the accumulator keys are deleted explicitly (exptime is the backstop).
- Windows with `sample_count < min_samples` hold unless enough explicit
  failures independently trigger backoff. Idle periods change nothing (no
  manufactured samples, no baseline reset, no drift toward min/max).
  `last_window` advances so the backlog is not reprocessed later.
- After a long pause (e.g. laptop sleep, SIGSTOP), the controller processes
  at most the two most recent closed windows and skips older ones
  (`controller_skips` counter), so a timer backlog cannot cause a burst of
  stale decisions.

## 8. Controller

### Interface (pure, ngx-free, deterministic)

```lua
local g2 = require "resty.adaptive_limit.controller.gradient2"
local common = require "resty.adaptive_limit.controller.common"
local state = { limit = 100.0, long_rtt = 0.020, short_rtt = 0.020 }
local m = { sample_count = 900, mean_rtt = 0.024,
            overload_count = 2, timeout_count = 0, error_count = 1,
            aborted_count = 0 }
local next_state, err = common.safe_update(g2, state, m, config)
```

Algorithms never touch `ngx`, shared dicts, or I/O; all inputs are
validated numbers. They are unit-tested with hand-computed values and fuzzed
for the controller properties (finite, positive, bounded, no movement on empty
input, corrupted input cannot corrupt state).

### Gradient2-inspired controller (`gradient2`, default)

This is a window-aggregated adaptation, not a line-for-line port of
[Netflix's Gradient2Limit](https://github.com/Netflix/concurrency-limits/blob/master/concurrency-limits-core/src/main/java/com/netflix/concurrency/limits/limit/Gradient2Limit.java).
It uses rejection evidence as the app-limited guard because OpenResty workers
publish aggregate windows rather than a single per-sample inflight value.

Given window measurement `m` and current state:

1. Compute the strong-signal ratio `(overload + timeout + connect_error) /
   completions`. If it exceeds `overload_failure_ratio` with at least
   `overload_min_samples` completions, explicit-signal backoff may run even
   when no usable latency sample exists.
2. If `m.sample_count < min_samples` and explicit backoff did not trigger →
   hold (no update at all).
3. `short_rtt' = sample_alpha * m.mean_rtt + (1 - sample_alpha) * short_rtt`
   when `mean_rtt > 0`. A non-positive mean (sub-millisecond completions
   recorded as 0 by `ngx.now()`) does not seed or move RTT state; a stored
   non-positive RTT is treated as unset. Seeding 0 floors the gradient on
   the next real sample and, once rejections freeze the baseline, pins the
   limit at `min_limit` until a probe.
4. Update `long_rtt` from `short_rtt'` only on app-limited windows (no
   rejections) that are not overloaded; seed it from the first sufficient
   non-overloaded window either way, including one that rejected, so a
   cold limiter that is already the bottleneck still learns a healthy
   backend. Under saturation the limit shapes the
   observed latency: a baseline learned there normalizes the queue, the
   gradient reads 1.0, headroom grows the limit, and only failures stop the
   ratchet (simulation I reproduces it: capacity 100, no timeouts,
   limit 2000 and 3 s latency by window 180 with the old rule). Freeze it as
   well whenever the strong-signal ratio exceeds the threshold. Application
   errors such as HTTP 500 are not strong signals.
   Under saturation the baseline is re-measured instead: when
   `window % probe_interval == 0` and the window had rejections, the update
   runs normally but is published at `limit' * probe_fraction` with the
   real `limit'` kept in `probe_restore`. The next window (`% == 1`) is
   polluted by requests admitted under the old limit (the publish lands
   `aggregation_grace` into it) and holds. A later window re-seeds
   `long_rtt` from its `mean_rtt` only once that window is long enough to
   have drained one RTT of pre-probe admissions
   (`offset >= ceil(mean_rtt / sample_window) + 1`); until then the reduced
   limit is held for up to three windows after the cut, then restored
   **without** learning a still-queued RTT. Undersampled or weakly
   overloaded probe windows hold under the same cap. The clean window may
   always lower `long_rtt`; it may raise it only if its RTT stayed within
   25% of the pre-probe `short_rtt`, either way: service time does not
   change when concurrency is cut. That reference is trustworthy only when
   latency was steady, since `short_rtt` lags a sudden change (load onset,
   a capacity drop), so a probe starts only on a window whose RTT is within
   the same 25% of `short_rtt`; a moving window skips to the next interval. A saturated
   backend serves at a fixed rate, so its latency scales with concurrency
   (Little's law) and a probe still above capacity reads about
   `probe_fraction` x the pre-probe RTT (fails low); a capacity drop during
   the probe reads above the pre-probe RTT (fails high). Without this gate
   either queued RTT became the baseline, the gradient read 1 and headroom
   ratcheted the limit up (simulation J: 32x capacity). Refusing a genuine
   raise only shrinks the limit until a later probe, measured entirely in
   the new regime, passes (simulation H). The cut itself targets capacity,
   not the limit: `limit * probe_fraction * min(1, long_rtt / short_rtt)`,
   since at saturation Little's law puts capacity at
   `limit * long_rtt / short_rtt`. That matters when the baseline is
   already too high: a cold start into a saturated backend seeds `long_rtt`
   from a queued first window, and a cut to `limit * probe_fraction` stays
   above capacity and re-measures the same queue (simulation K: 34x
   capacity, permanently). Scaled by the estimate, a baseline inflated k
   times probes at `k * probe_fraction` x capacity, reads a lower RTT and
   is lowered by `probe_fraction` per probe until the probe runs
   uncongested. An overloaded probe cancels restoration and takes normal
   overload handling at the reduced limit; overloaded windows never start
   a new probe.
   Phases derive from the shared window number, so any worker can run any
   phase. A window skipped during a probe restores on the next one
   processed when that window is clean, and otherwise keeps holding.
   (Same mechanism as Envoy adaptive concurrency's minRTT
   recalculation and BBR's PROBE_RTT; both controllers share it via
   `controller.common`.)
5. `gradient = clamp(rtt_tolerance * long_rtt' / short_rtt', min_gradient, 1.0)`
   (computed only when `sample_count >= min_samples`; failure-only backoff
   windows do not reuse a stale prior gradient).
6. If the window contains a rejection, is not congested (`gradient >= 1.0`),
   and did not trigger explicit backoff, offered demand reached the cap:
   `headroom = clamp(sqrt(limit), headroom_min, headroom_max)`. Otherwise
   `headroom = 0`, preventing app-limited drift and avoiding the small-limit
   fixed point $L = 1 / (1 - g)^2$ where `sqrt(limit)` would block shedding
   below 4 (simulation L).
7. `candidate = limit * eff_gradient + headroom`
8. On explicit overload: `candidate = min(candidate, limit * overload_backoff)`.
9. `limit' = clamp(limit * (1 - smoothing) + candidate * smoothing,
   min_limit, max_limit)`
10. Publish `floor(limit')`; retain the float state for subsequent updates.
11. Any invalid or non-finite result holds or repairs the previous state,
    increments `internal_errors`, and emits a rate-limited error log.

### AIMD (reference)

A healthy window with at least one rejection adds `aimd_increment` (default
1); an app-limited healthy window holds. Latency congestion or a strong-signal
window with at least `overload_min_samples` completions multiplies by
`aimd_decrease` (default 0.8). Explicit failures can therefore shed without a
latency sample. AIMD uses the same baseline, clamp, and safety rules.

### Publication

One limiter-wide lease serializes publications from different windows.
It expires after five seconds for worker-death recovery and is released
on normal completion or an exception, only while its owner token matches.
Per-window leases still prevent duplicate processing. Before publication,
the worker verifies that it still owns the limiter-wide lease.

The lease holder writes `limit`, `long_rtt`, `short_rtt`, `gradient`,
`probe_restore`, `last_window`, `last_update` (7 `set`/`delete` ops) and
deletes the processed window keys. Before computing, it re-reads
`last_window` under the lease and abandons the window if it is already
`>= n` (`stale_controller_window` anomaly): a worker stalled past
`lease_ttl` must not publish over a sibling's later windows (the lease
orders leadership, not publication). The residual lease-expiry race — a
stall between the final ownership check and the writes or lease cleanup —
is what a shared dict without compare-and-set cannot close; it needs a
pause beyond the lease lifetime inside a non-yielding block. Controller
work per limiter per window is a fixed number of shared-dict
operations, executed by at most one worker, once per `sample_window`.

## 9. Failure model

### Distinct error classes

- `rejected` — the limiter works, the pool is full. Not a failure.
- `internal_error` — shared dict failures (missing zone, no memory,
  unexpected errors), invalid state. Governed by `failure_mode`:
  `fail_open` (default) admits the request *without holding a slot* (so
  there is nothing to release and `log()` records nothing) —
  availability over protection; `fail_closed` rejects. The limiter never
  crashes a request because of its own errors.
- `not_started` — `adaptive.start()` was not called (or `new()` was never
  completed). Returned as an error, never masked by `fail_open`.
- `invalid_state` — shared state failed validation (schema mismatch,
  non-numeric limit). Counted, rate-limited logged, state re-seeded from
  configuration.

### Worker crash

- **Graceful exit / HUP reload drain**: `exit_worker_by_lua` reconciles the
  worker's `local_inflight` into the shared counter (subtract-only, floored
  at 0, anomaly counted if non-zero). The exact ordering of `exit_worker`
  versus late `log_by_lua` calls was verified empirically (see
  `t/resilience.t` and `benchmark/resilience.sh`); reconciliation is coded to be safe under both orderings.
- **Abrupt death (SIGKILL / segfault)**: nothing runs; the victim's slots
  leak — the shared counter stays high, permanently reducing effective
  capacity until an operator acts:
  - the worker's heartbeat key expires → `workers_active` drops;
  - `inflight >= limit` combined with no completions for
    `stale_threshold` seconds → `controller_stalled` in `state()`.
    The clock starts when this worker fills the pool (or on the first
    `state()` call that observes it full), so a cold start is not
    reported as hung before the threshold has elapsed;
  - no automatic reset ever runs (an unsynchronized "repair" while live
    requests modify the counter would corrupt it). The README documents the
    operator procedure: quiesce (or accept the shedding), then fully stop
    and start nginx; resetting only the `inflight` key is unsafe because
    surviving workers may hold local mirrors. A *lost* `inflight` key is lost
    distributed state. The library itself never causes the loss: all its
    writes are non-evicting (`safe_add`/`safe_set`, `incr` without init),
    so a full zone fails the write that needed room rather than dropping a
    permanent key; only an outside `flush_all` or a foreign writer in a
    shared zone removes it. Then `incr` runs without an init value, a `not found`
    is counted (`inflight_missing`), and both acquisition and release fail
    as internal errors without recreating the key. One worker's mirror
    cannot account for sibling holdings. Recovery after counter loss is
    a full restart with traffic quiesced, so pending local mirrors from
    failed releases are cleared too. The same rule covers a *corrupted*
    `inflight` (foreign non-numeric or non-finite write): surfaced as
    `inflight_corrupted` + `internal_error`, governed by `failure_mode`,
    never re-seeded by the library. The `limit` key is different: a
    corrupt limit is replaced by this worker's last observed value, which
    erases nothing — every limit is a whole-instance value, not a sum of
    per-worker contributions. A lease/quota-based backend that
    recovers automatically is a **separate, optional** backend and is not
    part of the default shared-counter path.

### Graceful reload

The shared dictionary survives HUP. New workers validate the schema marker
and stored `sample_window`, then adopt the learned `limit`/RTT state — a
healthy limit is never
deliberately discarded by a reload. Old workers drain and reconcile via
`exit_worker`. `t/resilience.t` and `benchmark/resilience.sh` hammer this with continuous traffic: no
permanent lockout, no negative counters, no runaway admission, no schema
corruption.

Changing `sample_window` changes epoch-based window IDs and requires a
full stop/start. Startup rejects a different stored window size before
modifying controller state. Legacy state without this marker also needs
a full stop/start when upgrading; its cadence cannot safely be guessed
while old workers drain. Initial key creation uses checked atomic adds
so concurrent first workers preserve a sibling's published state and held
slots. Startup also checks writes that repair or clamp adopted limits.

**Reload-overlap note:** during a graceful reload where code changes the
measurement schema (such as the addition of `completions`), draining old
workers do not write the new field. A mixed transition window may fail invariant
validation and hold the previous limit once (failing safe); subsequent windows
self-heal immediately as old workers finish draining.

## 10. Latency and outcome classification

- `request_time` (default): `ngx.now() - ngx.req.start_time()` measured in
  the log phase. Includes client-body download / response streaming —
  documented trade-off; appropriate when the protected resource is the
  whole request.
- `upstream_response_time`: parsed from `ngx.var.upstream_response_time` in
  the log phase. With upstream retries the variable holds multiple values
  (`"0.005, 0.010"` or `"0.005 , 0.010"`); the parser splits on
  commas/spaces, validates each token as a finite non-negative number, and
  applies `upstream_time_choice` (`last` = final attempt, default; `max`;
  `sum`). Garbage/empty values yield no sample — never a guessed number.
- `manual`: the low-level `release(latency, outcome)` is authoritative.
- Outcomes (default classifier, overridable via `outcome_classifier`):
  `499` → `aborted` (slot always released; not an overload signal; latency
  not sampled — it is a truncation artifact), `503` → `overload`,
  `504` → `timeout`, `502` → `connect_error`, other `5xx` → `error`
  (counted, not a strong overload signal), `2xx/3xx/4xx` → `success`.
  HTTP 400-class errors are *not* capacity signals.

## 11. Scheduler and leadership

- `adaptive.start()` creates exactly one `ngx.timer.every(flush_interval)`
  per worker, shared by all limiters (registered automatically by `new()`).
  The callback body is fully pcall-wrapped: the timer cannot die from a
  limiter error; per-tick errors are counted and logged rate-limited.
- Controller leadership: one limiter-wide `dict:add(controller_lease,
  "<pid>:<n>:<seq>", 5s)` per window update. The winner runs window `n`'s
  update and releases the lease when done; losers do nothing. The TTL only
  recovers leadership after worker death. Before publishing, the holder
  re-reads `last_window` (skips if `>= n`) and re-checks it still owns the
  lease, so a stalled worker whose lease expired abandons its update.
- No `resty.lock`, no network, no yielding anywhere in the scheduler.

## 12. Scope and documented limitations

- Node-local: each OpenResty instance learns its own limit. Four instances
  × 100 ⇒ ≈400 cluster capacity — an emergent approximation, not a global
  semaphore.
- One limiter = one named capacity pool; no tenant fairness inside the
  pool (use separate limiters).
- Default lifecycle mode assumes request-scoped work: WebSocket/SSE/gRPC
  streaming/long uploads bypass the limiter (`access({bypass=true})`) and
  manage their own admission, or define an explicit completion signal via
  the low-level API.
- Completion-based observation sees no samples when all in-flight requests
  hang; the limiter keeps shedding at the limit (backpressure holds) and
  surfaces `controller_stalled` for alerting.
- Abrupt worker death leaks that worker's slots (§9) — surfaced, not hidden.
- Shared-dict sizing guidance (README): ~10 permanent keys per limiter
  plus ≤ 3 live windows × 9 accumulator keys and `worker_count` heartbeat
  slots; a 10m zone comfortably serves dozens of limiters. `state()`
  exposes `shared_dict_capacity`/`shared_dict_free` for monitoring.

## 13. Invariants (and where they are enforced)

| # | Invariant | Enforced by |
|---|---|---|
| 1 | Stable limit L ⇒ simultaneous admissions ≤ L | atomic incr linearization (§5); `t/admission.t`, `t/multi_worker.t` |
| 2 | Every admitted request releases exactly once | ctx released-flag; rollback on reject; `t/lifecycle.t` |
| 3 | A rejected request cannot permanently raise inflight | unconditional rollback; negative-snap anomaly; `t/admission.t` |
| 4 | `min_limit <= published limit <= max_limit` | clamp at publication; fuzz spec |
| 5 | Low-sample healthy windows hold; explicit failures may back off | controller gates; unit specs and simulations F/G |
| 6 | Controller state never NaN/inf | input/output validation; hold-on-invalid; fuzz spec |
| 7 | No request-path external I/O or yielding | construction (only dict get/incr + fixed-size math); admission integration tests |
| 8 | Memory does not grow with total requests | fixed-size structs; TTL'd window keys; soak test |
| 9 | Controller failure never silently maximizes the limit | hold-on-invalid + clamp; internal_errors counter |
| 10 | Observability failures never prevent release | release-before-observe ordering (§2); pcall-protected extras |

## 14. Verification matrix

| Concern | Method |
|---|---|
| Algorithm math (hand-computed values, edge inputs) | busted `spec/*_spec.lua` |
| Controller properties under generated inputs | busted fuzz specs (seeded PRNG) |
| Scenarios A–M (including small-capacity and discrete-event FIFO queue) | deterministic simulations (`spec/simulation_spec.lua`) |
| Admission races, multi-worker caps | Test::Nginx `t/admission.t`, `t/multi_worker.t` (1/2/4 workers, 100 concurrent vs limit 10, thousands of reps) |
| Lifecycle (§2 contract) | `t/lifecycle.t` |
| Reload under traffic | `t/resilience.t`, `benchmark/resilience.sh` (HUP × N while wrk drives requests) |
| Worker SIGKILL | `benchmark/resilience.sh` |
| Controller integration (windows, lease, backoff) | `t/controller.t` |
| Bounded memory / no leaks | `benchmark/soak.sh` + `t/stats.t` assertions |
| Overhead vs baseline | `benchmark/run.sh` (baseline vs fixed-counter vs adaptive; 1/2/4 workers) |
