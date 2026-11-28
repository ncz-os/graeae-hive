# Control-plane loop architecture (2026-11-10)

Status: accepted direction, revised after review (operator asked 2026-11-10: "determine where all loop functions
should live, if we need consolidated loops or further separated for best maintainability and performance and
reliability. Also determine if we should modularize code or make libraries"; operator approved the write-up and an
independent review). Review: GRAEAE consult `ba8cd8c2-7f0f-46d9-a8cb-9baa35226948` (mode all): claude-opus-5 and
grok-4.20 approve-with-changes, nemotron-3-ultra and muse-spark-1.3 reject-as-sequenced; all four converged on the
changes recorded in section 5, which are folded into sections 2-4 below.

## 1. Where things stand

Measured on PYTHIA prod `8ea1baf8`:

- **One runner, one sequential tick.** `hive-cp-runner` runs every loop in one process, one after another
  (`hive/cp/runner.py` `tick_async`: `for loop in KNOWN_LOOPS`). Ticks land about every 3 minutes (19:43:01Z,
  19:45:55Z, 19:48:50Z; 107-191 decisions each), so the slowest loop sets the cadence for all of them. Per-loop
  exceptions are caught, which is good.
- **Live loops:** placer, pool_manager, verifier, reviewer, merge_train, deployer, disposition, dlq_sweep;
  dry_run: closure_sweep, continuation_sweep. Pending ports: author_gap, triage, v2 rules (disposition).
- **`hive/cp/runner.py` is 5,302 lines / 155 functions**; several loops' decide functions live in it rather than in
  their own modules (`decide_pool_manager`, `decide_verifier_live`, ...).
- **The old doctor is stopped, not gone.** `hive/workers/doctor.py` (10,662 lines) is still imported by eight
  control-plane modules (closure_sweep, continuation_sweep, decision_logic, dlq_sweep, gates, reviewer, runner,
  supervisor_questions): the ports call its "shared core" (`process_triage_job`, `_closure_submit`,
  `_review_queue_submit`, ...). Retirement inventory: 14 functions moved, 20 partial, 4 plumbing, 1 not moved.
- **The worker is one 11k+ line file** (`hive_worker.py`) copied to `/opt/graeae` on every host. It carries its
  own copy of roster, provider and model-family knowledge, separate from the bus (`hive/core/*.json`,
  `review_queue`) and from fleet-ops (`zoder-config/deploy.py`, `build_model_strength.py`).
- **Drift incident, same day:** the worker's review host gate looked up the roster's provider id (`deepseek`,
  `meta`) in the host overlay, whose providers are `deepseek-direct`, `meta-muse-contrib`. Every API reviewer pin
  was refused fleet-wide and the failure rate went 22% -> 44% until it was reverted and fixed (worker line
  `67b9a7c3`). Three code bases each had their own idea of a provider's name.

## 2. Decisions

### 2.1 Where loop functions live

| Layer | Owns | Never does |
|---|---|---|
| Control plane (`hive/cp`) | every decision loop: what to place, review, merge, deploy, sweep, ask | executes jobs, serves the API |
| Bus (`hive/bus`) | state, the job API, admin/human endpoints, dashboards | decides on its own schedule |
| Workers (`hive_worker`) | claim, run, report one job; host gates (can I serve this pin) | decide routing, retries across reviewers, closes rows |
| fleet-ops | configuration and deployment of the above | runtime decisions |

The doctor module is retired completely: its shared core moves into `hive/core` (pure functions: triage cascade,
SOP executor, closure and review-submit helpers) and no control-plane module imports `hive.workers.doctor`.

### 2.2 Separate loops, consolidated machinery

- **Keep each loop a separate decider**, one concern each, with its own mode (off / dry_run / live), kill switch,
  action budget, decision records and tests. This is what makes dry-run-then-live rollouts safe; merging loops
  would couple their rollouts and their failures.
- **One sweep framework.** closure, continuation, dlq, triage and author_gap all do: select candidate rows ->
  decide -> execute -> record. Give them a common base (candidate predicate, decide, guarded execute, matrix row,
  budget) so a port is a rule set plus tests, not a new loop skeleton.
- **Isolate loops inside ONE runner process first** (`scheduler.py`): each loop runs as its own asyncio task with
  its own cadence and an `asyncio.wait_for` deadline, so a stuck or heavy sweep is recorded and skipped instead of
  stalling placement or review dispatch. One process keeps a single writer on the control-plane store and
  read-your-writes between loops.
- **Split into services only later, and only on Postgres.** SQLite allows one writer database-wide; three services
  on the 224 MB `cp.db` would trade the cadence problem for lock contention. The target split, if measured loop
  latency still demands it after the in-process scheduler:

  | Service | Loops | Cadence |
  |---|---|---|
  | `hive-cp-fast` | placer, pool_manager, verifier | 15-30 s |
  | `hive-cp-flow` | reviewer, merge_train, deployer, disposition | 60 s |
  | `hive-cp-sweep` | dlq_sweep, closure_sweep, continuation_sweep, triage, author_gap | 3-5 min |

  Precondition: the control-plane tables move to the existing Postgres backend first (dual-write, compare, cut
  over). The cadences are starting guesses; measure per-loop latency before fixing them.
- **Sweep machinery as composable helpers, not a base class.** The five sweeps have different semantics (dead
  letters, terminal closure, fix-round settle, triage, quota). Share only what is genuinely common: an action-budget
  guard (per loop, with explicit backpressure: stop for this tick, resume next), decision-record persistence, the
  candidate cap/pagination, and the guarded-execute wrapper (compare-and-set on the row, refuse on a moved row).
  Each sweep stays a standalone decider behind one protocol (`decide(rows, now) -> decisions`).

### 2.3 Modules vs libraries

- **Modules inside graeae-hive for most code.** These change together, so separate libraries would only add version
  bumps:
  - `hive/cp/loops/<name>/` per loop (`decide.py`, `execute.py`, `tests/`);
  - `hive/cp/sweep.py` (the framework), `hive/cp/scheduler.py` (what `runner.py` shrinks to);
  - `hive/core/doctor_core/` (the extracted shared core).
- **Real libraries only where several code bases must agree, split by consumer:**
  - `hive-core-types` (bus, worker AND fleet-ops): reviewer roster schema and model families, the provider and
    served-model mapping (overlay `[[providers]]` ids, `serves`, aliases, roster provider names), the structured
    review-verdict schema and parser. Pure data and validation, no I/O policy.
  - `hive-core-cp` (control plane only): strength snapshot reader and tier floors, ranking and pick logic.
  The worker depends only on `hive-core-types`. This removes the drift class behind the 2026-11-10 gate incident
  (roster `deepseek`/`meta` vs overlay `deepseek-direct`/`meta-muse-contrib`); fleet-ops `deploy.py` validates
  configs against the same types and fails loudly on an unknown provider id.
- **Versioning and skew:** semver for `hive-core-types`; every worker heartbeat reports its library version and git
  sha; the claim path refuses work to workers outside the allowed version window; new schema reaches workers before
  the control plane relies on it.
- **The worker becomes a package** (`hive-worker`, built as a wheel from the repo, installed by the existing deploy
  timer) importing `hive-core-types` instead of carrying copies.

## 3. Order of work (revised after review)

0. **In flight, unchanged:** land the remaining doctor ports (author_gap, triage, v2 rules rebases) and finish the
   20 partial inventory rows, so every doctor function has a control-plane home.
1. **Contracts first: `hive-core-types`.** Characterisation tests pinning today's name mappings (including the
   exact roster-vs-overlay pairs that failed on 2026-11-10), then the package, consumed by the worker, the bus and
   fleet-ops `deploy.py` / `build_model_strength.py`; worker heartbeats carry the version.
2. **Decision log + replay harness** on the current monolithic runner: record every decision with its inputs for
   48 h; a deterministic replay of the same candidate sets is the equivalence test for every later refactor
   (match = same set of executed actions per row, order-insensitive).
3. **Per-loop packages + in-process scheduler** (`hive/cp/loops/<name>/`, `scheduler.py` with per-loop tasks and
   deadlines); retire `hive/workers/doctor.py` incrementally, importer by importer, moving only the functions each
   one calls into `hive/core/doctor_core`; delete it when the import count is 0. Replay must match.
4. **Worker wheel** on `hive-core-types` (can run in parallel with 2-3 once 1 is done).
5. **Only if measured latency still demands it:** move control-plane tables to Postgres, then split into the
   fast/flow/sweep services, dry_run first with replay comparison.

Each step: tests red->green where behaviour changes, characterisation tests where it must not, structured
non-author review, orchestrator merge/deploy, loops started in dry_run.

## 4. Measures of success

- Placement latency independent of sweep load (fast loop cadence held within 2x target under a full sweep).
- No `hive.workers.doctor` import in `hive/cp`.
- One definition of roster/families/providers used by bus, worker and fleet-ops (grep: no second copy).
- Per-loop failures isolated: an exception or overrun in one loop shows in its own record and does not delay others.
- Worker/control-plane version skew is visible in heartbeats and refused at claim time.

## 5. Review record (GRAEAE consult ba8cd8c2, 2026-11-10)

| Reviewer | Verdict | Main points adopted |
|---|---|---|
| claude-opus-5 | approve-with-changes | no 3 writers on SQLite (Postgres first or one process); hive-core versioning + skew; define sweep guards/budget/backpressure; define decision equivalence before refactors; fleet-ops validates against hive-core |
| grok-4.20 | approve-with-changes | contracts library first; split hive-core into types vs cp; decision log + replay harness; worker reports library version, claim refuses skew |
| nemotron-3-ultra | reject as sequenced | single process with per-loop asyncio deadlines; split only after Postgres and only if measured; strangle doctor.py per importer; composable helpers instead of a sweep base class |
| muse-spark-1.3 | reject as sequenced | direction of placement / separate deciders / libraries right; service split and order wrong |

MiniMax (Token Plan 429) and MiMo (HTTP 402 insufficient balance) did not answer.

## 6. Sweep consolidation, shaped for the engines (operator 2026-11-10)

Operator: "We should consolidate the sweep logic in anticipation of creating the engines". The five row-settling
sweeps (dlq_sweep, closure_sweep, continuation_sweep, and the pending triage and author_gap ports, plus the v2-rule
disposition family) each carry their own candidate scan, budget handling, lane-B guard, compare-and-set write and
decision record, and they act by calling `hive.workers.doctor` builders directly. Consolidate into one kit,
`hive/cp/sweep_kit.py`, of composable helpers (not a base class, per the review in section 5):

| Helper | One definition of |
|---|---|
| `candidates(rows, predicate, cap, page)` | the candidate scan with a per-tick cap and pagination |
| `Budget(loop, per_hour)` | per-loop action budget with backpressure: stop for this tick, resume next, recorded |
| `guard_lane_b(row)` | the lane-B refusal (executor and handler both call it) |
| `Decision(loop, rule, action, row, inputs, effect)` | the decision record, one schema for every sweep |
| `Effect` (typed) | WHAT to do as data -- `submit_review`, `requeue`, `park(reason)`, `close(evidence)`, `write_fields(cas)`, `resubmit`, `escalate` -- never the doing |
| `Executor` protocol | HOW an effect is carried out: `BusExecutor` today (the bus API and guarded `reclassify`/`submit_job`); an `EngineExecutor` later sends the effect to the review/verify/merge engines and records their signed envelope as the outcome |
| `record(conn, decisions)` | persistence + the dry_run/live split (dry_run records effects, live executes them) |

Rules: a sweep's `decide(rows, now) -> list[Decision]` is pure (no I/O, deterministic, unit-testable, replayable by
the decision-log harness of step 2); every side effect goes through `Executor`; `doctor.*` builders the sweeps use
today move into `hive/core/doctor_core` as `BusExecutor` internals. Sequencing: land the three pending ports first,
then pin current behaviour with characterisation tests and the decision log, then move each sweep onto the kit one
at a time with replay equivalence (same effects per row), live loops staying live throughout.
