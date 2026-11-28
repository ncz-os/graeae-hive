# Elastic model/verify slots (operator order 2026-11-24)

Status: implemented behind `HIVE_ELASTIC_SLOTS` (default **OFF**).

Operator order: "Model slots and verify slots should be elastic" and "if we
allocate cpu for agentic use those model slots should not be wasted on verify;
if the hosts have the cpu capacity, use it".

## Measured problem

69 of 81 queued jobs are `verify:build:zeroclaw` while ~63 of 121 workers sit
idle. Only 8 fixed `verify-only` workers (2 each on minos, cerberus, tydeus,
argos) may take verify jobs, so throughput is ~13 verify/h against ~42/h
submitted and the queue grows. The 2 argos verify-only workers sit idle even
though unpinned verify jobs are queued.

## Current state (file/line references at the base commit)

### Bus claim path

- `hive/bus/routers/jobs.py:1326` `GET /v1/jobs/next` (dequeue) and
  `hive/bus/routers/jobs.py:3185` `POST /v1/jobs/{id}/claim` both build an
  agent dict and call `job_agent_eligible` (`jobs.py:1571` and `jobs.py:3325`).
- `hive/bus/domain/eligibility.py:543-547` is the dedicated-verify rule:
  - line 544: an agent advertising `VERIFY_ONLY_CAPABILITY` (`verify-only`,
    defined at `eligibility.py:70`) takes **only** verify kinds;
  - line 546: when `HIVE_VERIFY_DEDICATED=1` (`verify_dedicated()`,
    `eligibility.py:101`), every agent **without** `verify-only` is refused
    verify jobs. This is why only the 8 fixed workers drain the queue.
- `hive/bus/domain/pool.py:196-204` `job_wants_role` already excludes verify
  kinds from GPU/model pool roles: a verify job never holds a model/GPU slot
  on the bus side. The elasticity gap is CPU-suite capacity, not GPU.
- `_claim_health` (`jobs.py:211-259`) blocks claims on infrastructure holds,
  `engine_unavailable(agent metadata)` and budget; it is kind-agnostic, so a
  worker whose heartbeat reports a dead engine is refused **even for verify**,
  which needs no engine.

### Worker gate (`deploy/hive_worker.py`)

- `claim_gate()` (line 3616) returns `all | light | none`:
  - line 3665-3673: while `zoder_route_hold()` is active (the local zoder
    daemon is in cooldown, line 2202), a zeroclaw worker claims **nothing**
    (`mode=none`) — including verify jobs, which never talk to the daemon.
    **This is why the argos verify-only workers idle**: argos is a production
    host whose zoder daemon is frequently in route cooldown, and the gate
    starves verify along with authoring.
  - line 12993: the main loop additionally refuses everything while
    `engine_hold()` (line 2160) reports a cooldown.
  - line 3675-3704: `build_busy` hard markers / drain block everything; a soft
    build marker admits only LIGHT kinds when load/RAM headroom exists.
- `job_weight()` (line 3534): `verify:*` **with a suite** is HEAVY
  (line 3555-3561), so the light path (line 3707) never takes the queued
  `verify:build:zeroclaw` jobs on a busy host; on an idle host the normal
  `all` path takes them, but the bus refuses non-`verify-only` workers
  (above). Verify without a suite is LIGHT.
- Slot accounting today: `worker_slots()` (line 3287, FLEET-FO-002
  `min(cpu//2, ram//2)`), the busy markers `BUSY_DIR` (line 3298) and the light
  slots `LIGHT_DIR` / `light_cap()` / `acquire_light_slot()` (lines 3302,
  3402, 3442). There is **no** separate verify capacity: a host is either
  fully open or limited to light kinds.
- Heartbeat metadata (`heartbeat_metadata`, line 2053; gate facts via
  `gate_heartbeat_fields`, line 3512) carries load and gate state but no
  model/verify slot counts.

## Design

One CPU/RAM budget per host, two slot classes:

- **model slots** — authoring/review jobs that hold LLM-allocated capacity.
  A verify job NEVER consumes a model slot (bus: `pool.job_wants_role` already
  excludes verify; worker: verify claims acquire a *verify* marker, never a
  model marker).
- **verify slots** — clone + suite on base and head, no model. They grow and
  shrink with measured headroom between a configured min and max per host.

No bespoke host config: the budget uses the existing standard sizing
(fleet-ops FLEET-FO-002, `worker_slots()`): `B = max(1, min(cpu//2, ram_gib//2))`.
Only fleet-wide knobs exist (`HIVE_ELASTIC_*` env, same defaults everywhere).

### Control law (`hive/bus/domain/elastic_slots.py:slot_targets`)

Inputs (all measured by the worker each gate/heartbeat tick): cores, total
RAM GiB, load1, mem_free_gib, disk gate, drain, hard/soft `build_busy`
markers, and the live model/verify marker counts.

```
B              = max(1, min(cores//2, ram_gib//2))          # FLEET-FO-002
core_room      = LOAD_FRACTION * cores - load1              # default 0.85
ram_room       = mem_free_gib - RESERVE_GIB                 # default 4 GiB
capacity       = floor(min(core_room / CPU_PER_VERIFY,      # default 2 cores
                           ram_room / RAM_PER_VERIFY_GIB))  # default 2 GiB
verify_target  = 0                       if draining, hard marker, disk gate
                                         fails, load/RAM unreadable, or
                                         capacity < 1
               = max(base, floor)        otherwise
                 ceiling = min(VERIFY_MAX or B, B - max(model_used, 1))
                 base    = min(capacity, ceiling)
                 floor   = min(max(1, VERIFY_MIN), capacity,
                               B - max(model_used, 1))
                 (explicit form: base is clamped by ceiling, so measured
                  headroom respects VERIFY_MAX and the budget; the floor is
                  bounded by B - max(model_used, 1), so VERIFY_MIN can raise
                  the target up to that budget ceiling but never beyond it.
                  The soft build_busy cap is applied LAST so VERIFY_MIN can
                  never bypass it; the target never exceeds B - max(model_used, 1))
model_target   = min(B, max(model_used, B - verify_used, 1))
```

Invariants:

1. `verify_target <= B - max(model_used, 1)`: verify can never eat capacity
   that running model jobs hold, and at least one model slot always stays
   free — a model job never waits on a verify slot.
2. `model_target >= model_used`: a model job is never preempted; shrinking
   verify never shrinks in-use model slots.
3. Busy host ⇒ `verify_target = 0` (hard marker, drain, disk, unreadable
   sensors, or no headroom). Idle host ⇒ verify grows toward `B - 1` (one
   model slot always stays free), never above measured capacity.
4. Flag OFF ⇒ every code path is byte-for-byte the old behavior.
5. Slot lifetime: a claim holds a `verify` marker; the post-claim relabel
   re-checks the target and, if saturated mid-window, releases the job
   without a retry burn and frees the marker — a job never runs without a
   valid slot of its own class.

### Admission

- Worker (`deploy/hive_worker.py`): `claim_gate()` gains a `verify` mode.
  While the zoder route/engine is in cooldown, an elastic worker drops to
  `verify` mode instead of `none` (verify needs no daemon) — the argos fix.
  With model slots saturated it first admits `light` mode (light kinds hold
  no model slot) while a light slot is free, then `verify` mode when verify
  headroom remains, and `none` when nothing is free. `verify` mode
  claims by id (`claim_verify_job`, mirrors `claim_light_job`) and never
  reaps or claims heavy authoring work. Disk gate and argonas auth still
  apply in every mode.
- Slot markers live in `~/.config/hive-worker/slots.d/<pid>` (flock-guarded,
  same liveness rules as light slots) and record the class (`model`/`verify`)
  plus the job id, so counts are correct across worker processes.
- Bus (`eligibility.py`): `verify-only` semantics are unchanged. With
  `HIVE_ELASTIC_SLOTS=1`, a worker that advertises the `verify-headroom`
  capability **and** reports spare verify slots (`slots.verify.target -
  slots.verify.used > 0`) in its heartbeat metadata may take verify jobs even
  under `HIVE_VERIFY_DEDICATED=1`. Missing metadata fails closed. The claim
  paths inject the agent's heartbeat `slots` into the eligibility dict.
- Visibility: the worker heartbeat metadata carries
  `slots = {budget, model:{used,target}, verify:{used,target}, reason}`;
  `GET /v1/agents` (the dashboard worker pool) aggregates it per host as
  `slots_by_host`.

### Failure modes

- **Oscillation**: targets move only at gate/heartbeat boundaries against
  load1 (a 1-minute average, already damped) with a 4 GiB RAM reserve and a
  0.85 load fraction; admission shrinks immediately but running jobs are never
  preempted, so a target drop cannot kill work. Hysteresis comes from the
  reserve margins: a host must regain a full slot of headroom before admission
  grows again.
- **Runaway load on production hosts (argos)**: verify admission is bounded by
  `B - model_used` and by measured load/RAM; the hard `build_busy` marker and
  drain still block everything; the disk gate still applies. A production
  host under load reports `capacity < 1` and takes zero verify jobs.
- **Build hosts under build_busy**: a soft build marker caps verify admission
  at 1 concurrent suite (the suite shares the host with the build); a hard
  marker sets verify_target to 0. The existing light gate is unchanged.
- **Stale markers**: a dead worker's slot marker is ignored via the same
  pid-liveness check the busy/light markers use.
- **Bus/worker version skew**: an old worker never advertises
  `verify-headroom`, so the bus keeps the dedicated-only rule for it; a new
  worker against an old bus simply never gets verify offered (flag OFF
  behavior) — no claim errors.

## Rollout

Enable `HIVE_ELASTIC_SLOTS=1` first on the **idle build/verify fleet hosts**
(the minos/cerberus/tydeus/argos class and other non-production suite hosts)
where the verify queue drains; keep it OFF on production authoring hosts
until the heartbeat slot counts are observed for a day. `HIVE_VERIFY_DEDICATED`
may stay 1: elastic headroom admission is additive and fails closed.

## Tests

`tests/test_elastic_slots_20261124.py` — control-law invariants, eligibility
bypass (fails on the old dedicated-only rule), the worker `verify` mode under
zoder cooldown (fails on the old `none`), slot accounting and heartbeat
metadata.