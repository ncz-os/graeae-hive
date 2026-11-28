# Control plane and bus refactor roadmap · 22 November 2026

Prioritize three observable outcomes: an authorized actor can move every nonterminal job, a decision to wait records who will reconsider it and when, and a restart after an accepted operation converges on the same delivery. Keep the bus authoritative for job mutations and the runner authoritative for choosing the next action. Start with transaction and replay contracts before moving loop code.

## Findings at 009e0265b

Reproduce from the repository root with `python3 -B docs/design/analysis/control_plane_bus_inventory.py`. The inventory parses tracked Python without importing the application. Edges resolve explicit local imports, including relative and function-local imports. Components are maximal mutually reachable sets within the three packages. Conditional edges indicate coupling, not a startup failure. Complexity starts at one and counts branches, exception handlers, boolean junctions and comprehension generators/filters per function, excluding nested definitions. It is a ranking, not a measured failure rate.

| Area | Evidence | Operational consequence or hypothesis to test |
|---|---|---|
| Job commands | Of 171 scoped modules, the highest complexity is `routers/jobs.py:update_job` (320), followed within that file by `dequeue_next_job` (178) and `create_job` (127). | Cancellation authorization, old row shapes and claim/result races intersect at one HTTP boundary. An extraction that loses the actor or expected state can remove the only exit for an ownerless claim. |
| Storage and locks | SQLite `claim_next_job` scores 60. One eight-module component connects bus deps/event relay, repository factory and five backends. CP store's recorded lock incidents led to a 30-second busy timeout and five-second retry hint. | Distinguish a blocking database writer from a job with no legal transition. Extending a timeout cannot give that job an exit. Track lock duration separately from refusal reasons. |
| Review | `dispatch_needs_review` scores 135. Dispatch and intent form a two-module cycle through `resume_dispatches`. The review-intent design records 335 reviews in 582 submissions, with p90 review claim wait of 17.8 minutes in its historical sample. | A pending probe, a reused verdict and an empty delivery can all produce no new child. Conflating them loses the next action or rolls back valid settlement. Multiple reviews of one branch alone do not establish duplicate work on one head. |
| Runner and decisions | 513 directed edges; five cyclic components. The largest contains 44 modules including runner, escalation, store and the bus decisions router. Runner scores include reviewer 208, lifecycle backfill 128, disposition 100 and merge lanes 92. Live verifier scores 94. | A slow shared read or loop delays later loops in the sequential tick. Heartbeat refresh alone does not establish that a loop processed its oldest row. |
| Delivery ownership | Supersede `_decide` scores 174, disposition `decide` 106 and decision logic `deterministic` 64. The stuck-closure design documented 11 of 53 waiting jobs as report rows, oldest 167 hours. | A report child and its delivered parent have different settlement rules. A broad terminal check can strand the parent or discard an unconsumed verdict. |
| Repeated helpers | Identical AST bodies and names: five `_guarded` wrappers across author gap, closure, continuation, DLQ and triage; three `forced_mode` bodies; 15 `_text` bodies. | Live veto behavior merits a shared contract. Identical function bodies can read different module globals. Preserve each loop's flag lookup and reason before sharing a wrapper. String normalization alone has little bearing on progress. |
| Unreachable code | Across imports from all tracked Python including tests, only `hive.bus` and `hive.bus.domain` have zero explicit incoming edges. Both are package initializers implicitly loaded for submodules; the former also exports capacity APIs. | Zero removal candidates pass the no-importer, no-test, no-entry-point screen. Dynamic loading and external callers could further increase reachability. |
| Other cycles | The remaining two pairs are bus app/system router and plan lane/provider slots. | Avoid making a domain planner import the application to obtain runtime services. Module-level imports alone undercount these edges. |

**Change frequency.** Physical lines at HEAD joined to file appearances in local HEAD history, 24 September through 22 November inclusive (UTC). Case-insensitive subject prefix `fix` or `revert`, ordinary Git name-only merge handling, current paths only. This deliberately misses incident fixes titled with job IDs.

| Current path | Qualifying touches | Lines |
|---|---:|---:|
| hive/bus/routers/jobs.py | 27 | 3,442 |
| hive/persistence/sqlite.py | 18 | 3,667 |
| hive/bus/domain/jobs.py | 6 | 623 |
| hive/bus/routers/admin.py | 4 | 1,758 |
| hive/bus/schemas.py | 4 | 439 |
| hive/persistence/base.py | 4 | 587 |
| hive/bus/provider_slots.py | 3 | 333 |
| hive/cp/job_summary.py | 3 | 318 |
| hive/bus/domain/branch_admission.py | 3 | 472 |
| hive/persistence/oracle.py | 3 | 1,007 |

### Promotion punch-list traceability

The specified `docs/punchlist/HIVE-PROMOTION-PUNCHLIST.md` is absent from this checkout. Local all-ref history for the path also returns no commits. Sections A–K and their current statuses cannot be verified here. The following two IDs have independent references in [Review intent and backpressure](review-intent-and-backpressure.md). Obtain the source and reconcile the remaining IDs before issuing jobs against them.

| Reference | Area and proposed owner |
|---|---|
| A7, infrastructure retry budget | `hive/bus/domain/review_intent.py` owns per-delivery attempts; `hive/bus/domain/review_dispatch.py` consumes the refusal. W2 preserves the budget across retries. |
| A10, route eligibility | `hive/bus/domain/eligibility.py` and `hive/bus/provider_slots.py` own eligibility inputs. W2 consumes a reason and wake-up condition; route pooling stays with A10. |
| Corroborated problems without verified IDs | Actor-reachable exits → W1; review backpressure → W2; lock contention → W3; stale tick progress → W4; stranded deliveries → W5; live action vetoes → W6. These mappings describe the operator outcomes, pending the A–K crosswalk. |

## Target architecture

**Bus process.** Routers authenticate, parse and translate domain outcomes to the existing HTTP contract. A job command takes the actor, expected status/claim, delivery identity and requested transition. The bus domain chooses an authorized transition or a typed refusal. Persistence applies the compare-and-set, child reservation, result and durable event in the owning transaction where applicable. Send external notifications after commit. An ambiguous response is resolved by rereading the committed identity. Keep review and verification evidence distinct.

**Control-plane runner.** Keep one scheduler and the existing per-loop modes. Build bounded snapshots with freshness and explicit read failures. Reviewer owns review requests; verifier owns suite evidence; merge train owns merge eligibility and execution. Closure owns report settlement, supersede owns replacement proof, disposition selects recovery, escalation owns questions when policy cannot advance. Decision logic consumes evidence; lifecycle projects it. Neither projection nor dashboard requests should execute job transitions. Keep existing action names during migration.

**Three seams.** (1) A planner accepts recorded facts and time and emits an action, a wait with a reason and reevaluation condition, or a terminal outcome. (2) A live executor rechecks identity and ownership, invokes the bus or forge once, and reconciles uncertain responses before retry. (3) The CP store records decision, progress cursor and outcome in short transactions. A missing read remains unknown. A worker owns its claim and supplied evidence; central policy interprets that evidence. Preserve compatibility with workers already holding leases.

This extends the existing [loop architecture](../control-plane/LOOP-ARCHITECTURE-20261110.md), [disposition design](../control-plane/DISPOSITION.md) and [supersede rules](../control-plane/SUPERSEDE-AND-AGE-LIMITS-20261113.md). Establish bounded per-loop progress before considering independent scheduling.

## Work items

Write sets below are exclusive, including characterization tests. All paths are repository-relative. Acceptance commands are for implementation jobs. Run each characterization on the incumbent path before changing production code. Explicitly label newly desired behavior that fails on baseline, then demonstrate it passes on the candidate. Proposed selectors default to incumbent behavior and may share the existing per-loop control mechanism.

### W1 · Actor-reachable job transitions — L, high risk, Astra design

- **Write set:** `hive/bus/routers/jobs.py`, `hive/bus/domain/jobs.py`, `test_deadlock_bus_20261117.py`, `test_bus_result_cas_20261102.py`.
- Extract the transition decision from `update_job` behind its current route. Specify old status, actor, owner, requested status, expected claim and refusal for each transition. Keep the existing transaction and response translation through the first cut.
- **Before:** exercise every nonterminal state with and without an owner, legitimate and unrelated actors, duplicate completion and stale claim after requeue. Compare HTTP status/body, result history, persisted status and events after rollback.
- **Dark/rollback:** compute both decisions on the same loaded row; only the incumbent writes. Select the candidate for one transition family at a time, beginning with cancellation. Disable that selection on any new denial or double event.
- **Accept:** `python3 -m pytest -q test_deadlock_bus_20261117.py test_bus_result_cas_20261102.py test_job_lifecycle_stateful_20261030.py`. Every legal exit still works and stale writers lose CAS.

### W2 · Review settlement and resume — L, high risk, Astra design

- **Write set:** `hive/bus/domain/review_dispatch.py`, `hive/bus/domain/review_intent.py`, `hive/bus/routers/admin.py`, `hive/bus/domain/review_resume.py` (new), `test_review_dispatch_transaction.py`, `tests/persistence_contract/test_review_intents.py`. Keep the existing public resume callable as an adapter during migration.
- Separate resume orchestration from reservation. Inject dispatch into the resume coordinator at its call boundary. Give child creation, existing child, pending probe, settled-empty and refused distinct internal outcomes. Specify which outcomes commit and when to notify. Use existing intent identity, caps and persistence.
- **Before:** race two dispatches for the same head, change the base, retry a timed-out response, close an empty delivery via admin, restart after reservation and exhaust the same attempt twice. Assert child count, parent evidence, event count and pending reason through actual route/transaction boundaries.
- **Dark/rollback:** compare outcome translation without a second reservation. Enable candidate translation for admin first, then resume dispatch. Disable it to return to the incumbent reader over the same durable intents.
- **Accept:** `python3 -m pytest -q test_review_dispatch_transaction.py tests/persistence_contract/test_review_intents.py test_review_record_bus.py`. One active reservation per compatible identity; committed settlement survives childless responses.

### W3 · Bound CP write-lock ownership — M, high risk, Astra design

- **Write set:** `hive/cp/runner.py`, `hive/cp/store.py`, `tests/cp/test_decision_log_partial_tick_20261111.py`, `test_deadlock_store_20261117.py`.
- Trace transaction entry/commit around the tick, housekeeping, event recording and bus calls. Move remote waits outside write transactions. Define the smallest atomic unit that preserves journal replay and committed progress under compaction. Preserve busy timeout and retry responses.
- **Before:** two connections representing runner and bus; block an injected remote read, attempt a bus write, interrupt immediately before/after each commit, then replay. Verify old partial journals remain readable and no watermark skips unapplied actions.
- **Dark/rollback:** collect transaction timing on incumbent path first. Select new boundaries per tick; finish or abort that tick before switching back. Keep journal format readable by the prior build.
- **Accept:** `python3 -m pytest -q test_deadlock_store_20261117.py tests/cp/test_decision_log_partial_tick_20261111.py tests/cp/test_tick_twice_20261112.py`. Bus writer completes while the simulated remote read is paused.

### W4 · Extract runner planning and expose progress — L, high risk, Astra design; cheaper model for parity extractions

- **Write set:** `hive/cp/runner.py`, `hive/cp/reviewer.py`, `hive/cp/live_verifier.py`, `hive/cp/merge_train.py`, `hive/cp/live_mergetrain.py`, `hive/cp/lifecycle.py`, `tests/cp/test_tick_heartbeat_20261107.py`, `test_cp_decisions_characterisation_20261105.py`.
- Move runner reviewer and merge-lane planning behind their owners' callable interfaces; keep verifier and forge I/O injected. Delegate lifecycle derivation through its existing module. Expose last completed pass, oldest eligible row considered and reason for deferral per loop. Rotate bounded work across eligible rows while preserving priority and existing backlog reads.
- **Before:** capture action order, reasons, per-head evidence and tick report on missing facts, changed head, disabled loop, duplicate tick, slow verifier and backlog larger than one page. Include injected runner callables used by existing callers.
- **Dark/rollback:** replay a recorded snapshot through both planners with no executor; enable per loop after parity. Preserve runner adapters and switch each loop back independently. First deployment preserves tick order.
- **Accept:** `python3 -m pytest -q tests/cp/test_tick_heartbeat_20261107.py test_cp_decisions_characterisation_20261105.py test_merge_train_sop.py test_lifecycle_characterisation_20261107.py`. Unchanged snapshots give equivalent actions; advancing ticks eventually consider every eligible fixture row.

### W5 · Give each stranded row a recovery owner — L, high risk, Astra design

- **Write set:** `hive/cp/disposition.py`, `hive/cp/closure_sweep.py`, `hive/cp/escalation.py`, `hive/cp/decision_logic.py`, `hive/cp/supersede.py`, `tests/test_closure_sweep_loop_20261110.py`, `tests/cp/test_supersede_replay_20261114.py`.
- Specify ownership by row kind, parent state, delivery head and available proof. Consume consolidated exit actions. Preserve escalation identity across ticks. Unknown ancestry or unreadable parent yields a recorded retry; proven replacement requires the existing delivery and target checks.
- **Before:** replay an unconsumed review on a done parent, missing parent versus transport error, branch reused on another target, stale snapshot, repeated question, and concurrent parent advancement. Compare proposed effects and evidence across all five consumers.
- **Dark/rollback:** shadow the ownership decision and log conflicts by reason. Enable one row class at a time through existing loop modes and a reversible classifier selector. Leave historical evidence intact; reconcile any already accepted exit before retry.
- **Accept:** `python3 -m pytest -q tests/test_closure_sweep_loop_20261110.py tests/cp/test_supersede_replay_20261114.py tests/cp/test_escalation_ladder_20261114.py`. Each fixture has exactly one next owner or a proved terminal state and no duplicate live effect.

### W6 · Consolidate the five live veto wrappers — S, medium risk, cheaper model from spec

- **Write set:** `hive/cp/sweep_kit.py`, `hive/cp/author_gap.py`, `hive/cp/closure_sweep.py`, `hive/cp/continuation_sweep.py`, `hive/cp/dlq_sweep.py`, `hive/cp/triage.py`, `tests/cp/test_closure_sweep_kit_migration_20261111.py`.
- Parameterize the existing wrapper by the module's mode getter. Preserve call-time lookup, observable refusal, metadata and exceptions. Keep handler registration in its loop.
- **Before:** run a single table against all five wrappers with mode changed after registration. Assert zero live calls on veto and exactly one call with identical arguments when enabled.
- **Dark/rollback:** retain local adapters and select implementation at registration. Compare guard decisions in dry-run, then switch one loop at a time.
- **Accept:** `python3 -m pytest -q tests/cp/test_closure_sweep_kit_migration_20261111.py tests/test_closure_sweep_loop_20261110.py`. No veto becomes an unreported success.

## Dependencies, conflicts and release batches

Reconcile write sets against the landed in-flight changes before assigning branches. A newly needed shared path moves its consumer to the next batch. The gates below are prerequisites for implementation, independent of whether branches edit the same file.

| Batch | Parallel work | Shared files or semantic dependencies that require serialization |
|---|---|---|
| 1 | W1 and W2 have disjoint write sets. Exercise both together before activating either route. | W1 waits for exit-action consolidation to publish the actor/exit contract. W2 can proceed independently after confirming review-intent and A7/A10 ownership. If the exit work edits review dispatch or admin, land it before W2. |
| 2 | W3 and W6 have disjoint code and test paths. | W3 waits for journal compaction to land and pass interrupted-tick replay. W6 waits for doctor retirement to settle the guard adapters and the exit-action migration to settle handler registration. |
| 3 | W4 and W5 have disjoint write sets. Integrate replay results before enabling live execution. | W3 → W4 shares `hive/cp/runner.py`. W6 → W5 shares `hive/cp/closure_sweep.py`. W4 also waits for doctor library retirement and compaction; W5 waits for doctor retirement and consolidated exit ownership. W2's settlement contract precedes reviewer activation in W4. |

Doctor retirement here means migrated library callers and verified behavior of the affected paths. Stopping the daemon alone does not satisfy that gate. Capture the compacted journal reader/writer contract and the actual consolidated exit vocabulary in the downstream specs.

## Deployment and rollback

Record the incumbent build, loop modes, oldest eligible age per lifecycle state, pending reason counts, claim/result conflicts, duplicate children per head, lock errors and last completed loop passes. Compare like workload windows. A healthy process with a growing oldest-row age requires investigation. Keep one live executor per action throughout.

| Batch | Release and promotion checks | Rollback |
|---|---|---|
| 1 | On the central service host restart the bus with both selectors on incumbent. Exercise an ownerless cancellation and a childless review using controlled jobs. Restart cp-runner against the compatible API. Activate W1 and W2 separately; confirm stored evidence and event counts after a second request. | Disable the affected selector, restore the prior bus build if needed, restart bus then cp-runner. Inspect committed reservations/settlements by identity before retrying ambiguous responses. |
| 2 | Deploy compatible store readers to bus first, restart it, then restart cp-runner with timing only. Activate new boundaries for one full tick. Check concurrent bus writes and interrupted-tick recovery. Enable guard migration loop by loop. | Stop candidate scheduling at a tick boundary, restore old modes and the compatible reader, restart bus then cp-runner. Replay from the last committed progress marker. Preserve journal and intent rows. |
| 3 | Restart the central bus and cp-runner on the compatible release. Start all changed planners in shadow, compare one complete backlog pass including old rows, then activate reviewer, verifier and merge planning separately. Activate settlement one row class at a time. Check pending reasons have an owner and an observable next evaluation. | Return the affected planner and classifier to incumbent. Drain in-flight calls, restore the previous compatible services and reread head, reservation and effect receipts before resuming. An accepted merge or terminal transition needs reconciliation, not a second execution. |

These batches target central services. If the coordinated release includes worker changes, deploy one worker canary after bus compatibility checks, verify claim, heartbeat, result retry and delivery-evidence round trip, then roll the fleet in waves while retaining capacity for active leases. On a canary failure halt expansion, drain it and restore the previous worker build. Keep the bus accepting both worker payload generations until the fleet converges.

## What to leave in place

- Keep backend-specific locking, placeholder rewriting and claim SQL. The churn in SQLite warrants contract tests for contention; equivalent helper text in Oracle and DB2 alone does not establish equivalent transaction semantics.
- Keep loop processes and scheduling topology stable during these extractions. Splitting processes first would introduce concurrent ownership before replay and transaction boundaries are established.
- Preserve the worker protocol, public HTTP routes, historical tests and root plan files. Renaming them does not give a waiting row an owner. The separate worker and doctor programs retain their own rollout schedules.
- Keep small generic helpers such as `_text` local unless a policy change requires identical behavior. Prioritize vetoes and durable transitions where a divergence affects work.
