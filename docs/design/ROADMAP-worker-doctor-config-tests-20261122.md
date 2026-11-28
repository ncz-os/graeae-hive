# Worker delivery, doctor dependencies, configuration and test layout

Decision basis: main `009e0265b`, 22 November 2026. Prioritize recovery of an interrupted delivery and prevention of a second writer. The first fleet release depends on proving which files reach the worker. A successful test of the reference worker alone does not establish that.

## Findings

| Area | Evidence at this revision | Failure mechanism or regression exposure |
|---|---|---|
| Fleet payload | `deploy/hive_worker.py` has 12,455 lines. `deploy/images/build.sh` lines 131–143 archive root `hive_worker.py` and the module list from a **different, pinned revision**. Four Python files live under deploy. | A fix can pass the reference suite and miss every worker. A new import can exist on a development host and be absent from the staged payload. |
| Claim to outcome | Branch scores: `_run_job_inner` 242, `_run_verify_job` 51. `run_job` maintains job identity, cancellation, budget and provenance across exception paths. `patch_job` retries selected terminal failures and returns false on exhaustion. Its duplicate suppression includes process-local state. | Execution can finish while the bus still shows a claim. An ambiguous acknowledgement needs reconciliation before releasing the claim, cleaning evidence or spending another retry. |
| Doctor dependencies | 25 doctor modules including `hive/core/doctor_core.py`, 35,431 lines, 23 direct production/script consumers. One strongly connected component has 85 modules, including doctor, CP, bus and persistence. | Deleting the daemon implementation by filename could break live ticks or status rendering. The component includes deferred imports and does not establish a startup deadlock. |
| Recovery decisions | Branch scores: `doctor_closure._closure_core` 176, `doctor_remediation.continue_one` 156, `doctor_closure.closure_sweep` 120, `doctor.process_awaiting_review_row` 99. | Changes to one guard can re-open settled work, lose a continuation's head, or strand its parent. Compare complete proposed actions, including the no-action reason. |
| Repeated helpers | Top-level names in deploy/workers/doctor core: 8 definitions each of `_result` and `_env_float`, 6 of `_env_int`, 4 each of `_switch` and `_git`. Both doctor autonomy and remediation define `continuation_spec`. | Similar names invite incompatible defaults, time units or branch selection. Name matches are candidates for behavioral comparison. |
| Other workers | Two additional two-module components: `hive.workers` ↔ `hive.workers.run` (package re-export and host-gate import), and `hive.core.verification` ↔ `hive.workers.hive_verifier`. Scores: supervisor plan validation 66, watcher load calculation 55. | Moving a verifier function can pull its process dependencies into a library caller. Host observations and plan refusals feed scheduling decisions and need stable result shapes. |
| Configuration | Existing `scripts/audit_env_usage.py` finds 516 distinct HIVE-prefixed names under its narrower scan, 75 declared in `docs/environment-requirements.json`, 443 read-only-in-code and 2 declaration-only by this matcher. The operator's broader inventory is 740. Existing `scripts/check_env.py` has profile and redaction support. | `MIN_FREE_GB` converts a string at import time. A malformed value can prevent registration before a startup diagnostic. Inconsistent permissive defaults can also leave an otherwise healthy worker declining jobs. |
| Test isolation | 902 tracked Python files named `test_*.py`, 766 ending in eight digits, 308 at root (232 dated), 593 under tests and one under scripts. Root and tests conftests have 279 and 85 lines. | Moving a file under tests changes its fixture ancestry. The root fixtures isolate doctor state and network access and establish environment defaults before test modules import. A collection-only check misses these behavioral changes. |
| Root hygiene | 17 root PLAN-FB documents and 11 root non-test Python files including conftest. `tests/cp/test_diff_classifier.py` uses a root plan path as a classification example. | Bulk relocation could invalidate historical classifiers, operational commands or path-based tests. There is no direct evidence that document placement stalls jobs. |

### How to reproduce and interpret the measurements

Run `python3 -B docs/design/analysis/worker_inventory.py` from the checkout. It parses tracked Python without importing application modules. Edges include function-local and conditional imports, resolve relative names and include package imports. The non-test graph has 332 module names and 1,231 distinct directed edges. Branch score is one plus branches, conditional expressions, handlers, match cases, comprehension generators/filters and extra boolean operands, excluding nested function bodies. It is a ranking, not a Radon grade. Line counts include blanks and comments. Test totals count files, not collected pytest node IDs.

Fix/revert churn uses reachable HEAD history for the 60 UTC calendar dates September 24 through November 22 inclusive, subject prefix case-insensitive, one name-only touch per listed commit/path. Default git merge-diff behavior applies. The leading scoped files:

| Exact path | Fix/revert touches | Lines |
|---|---:|---:|
| hive/workers/doctor.py | 33 | 7,393 |
| hive/workers/doctor_state.py | 14 | 857 |
| hive/workers/merge_train.py | 13 | 1,005 |
| deploy/hive_worker.py | 7 | 12,455 |
| hive/workers/doctor_gates.py | 6 | 150 |
| hive/workers/watcher.py | 3 | 771 |
| hive/workers/doctor_closure.py | 1 | 2,700 |

This metric misses repairs with different subjects and worker repairs on the rollout line. Reproduce the configuration comparison with the existing scanner:

```sh
python3 -B - <<'PY'
from pathlib import Path
from scripts.audit_env_usage import collect_reads, load_declared
root = Path.cwd()
reads, declared = ({k for k in keys if k.startswith("HIVE_")}
                   for keys in (collect_reads(root), load_declared(root)))
print(len(reads), len(declared), len(reads - declared), len(declared - reads))
PY
```

**Reachability check.** Five scoped modules had zero incoming static edges even with tests included. The image launches the worker by filename. The worker loads `deploy/route_reload.py` by path and uses `deploy/hive_strip_msg.py` as a script. `deploy/ncz_hive_monitor.py` exposes a CLI. `test_watcher_characterisation_20261107.py` loads `hive/workers/watcher.py` by path. Confirmed dead modules under the requested three-part test: **zero**. Operational inactivity cannot be inferred from an AST.

**Doctor consumer ledger.** These are direct imports (including local imports), grouped by source directory. The inventory command prints the fully qualified edges' consumers for rechecks after retirement.

| Directory | Consumer files |
|---|---|
| hive/bus/domain | review_dispatch.py |
| hive/core | fleet_zoder.py, live_status.py, triage_view.py |
| hive/cp | alerts.py, author_gap.py, closure_sweep.py, continuation_sweep.py, decision_logic.py, disk_pressure.py, dlq_resubmit.py, merge_train.py, review_writeback.py, reviewer.py, runner.py, triage.py, v2_rules.py |
| hive/workers | upstream_monitor.py |
| scripts | cp_replay_log.py, doctor_replay.py, gen_triage_scenarios.py, hive_status.py |
| root | zeroclaw_doctor.py |

### Punch-list traceability and limits

`docs/punchlist/HIVE-PROMOTION-PUNCHLIST.md` is absent from this revision. A workspace filename search and `git log --all -- docs/punchlist/HIVE-PROMOTION-PUNCHLIST.md` supplied no copy. **Sections A–K remain unverified.** Before assigning lettered spec jobs, reconcile every item against the actual checklist and record its owner, acceptance case and any dependency outside this scope. The following mapping uses the operator's stated symptoms and the available designs.

| Problem | First code boundary to inspect | Evidence or existing design | Work |
|---|---|---|---|
| Claimed job stops progressing, including cancellation during execution | deploy/hive_worker.py, hive/workers/run.py | test_deadlock_worker_20261117.py, docs/control-plane/WORKER-VERIFY.md | W1, W4 |
| Terminal result lost or posted twice | deploy/hive_worker.py, hive/bus/routers/jobs.py | tests/test_worker_patch_retry_20261107.py, test_worker_patch_idempotency_20261029.py | W4, bus owner for receipt contract |
| Silent refusal or worker fails to register | deploy/hive_worker.py, hive/workers/host_gates.py | test_worker_cooldown_cause_20261115.py, scripts/check_env.py | W2, W5 |
| Stranded continuation or overlapping recovery | hive/workers/upstream_monitor.py, hive/workers/doctor_autonomy.py, hive/cp/continuation_sweep.py | docs/control-plane/DOCTOR-RETIREMENT.md, docs/control-plane/STUCK-CLOSURE-FIXES-20261114.md | W3, retirement owner |
| Review backlog after successful delivery | hive/bus/domain/review_dispatch.py, hive/cp/reviewer.py | docs/design/review-intent-and-backpressure.md | W4 preserves head/evidence, dispatch policy stays with bus/CP owners |
| Order-dependent regressions | conftest.py, tests/conftest.py | tests/test_conftest_bus_guard_20261109.py | W6 |

## Target architecture

The fleet worker owns local execution. Its entry point validates settings, registers capabilities and acquires a claim. One attempt context carries job and claimant identity, lease-loss signal, deadline, workspace and provenance. Heartbeat and execution share that context. The executor produces evidence and a proposed outcome. The already-in-flight exit-action component selects the disposition once. A delivery adapter records the pending disposition durably before submission, reconciles ambiguous replies and permits cleanup only after an authoritative disposition. No background replay may patch a new owner's claim. Retain existing worker kinds, external payloads and standalone deployment during adoption.

The bus owns claim transitions, persisted result and acknowledgement. CP owns recovery policy and records why it waits, retries or closes. The worker reports a bounded reason and evidence for each refusal. CP may consume it after commit. Neither network I/O nor process waits should hold the worker attempt lock or a bus transaction. Reuse the in-flight journal format, replay identity and compaction rules after their contracts settle. Establish any missing acknowledgement semantics with the bus owner before enabling replay.

Doctor-derived pure functions move to a domain owner one consumer group at a time. Data in, proposed decision out. Durable state stays behind its current store. Production daemons keep their present owners: the upstream monitor observes and proposes, the verifier measures, the watcher publishes host observations, and the harness worker provides adapter execution. Preserve library imports through forwarding wrappers during cutover. The retirement inventory distinguishes superseded hooks from active library contracts.

Settings have one schema and immutable process-specific snapshots. Each entry specifies owning role, type, units, bounds, default, aliases and precedence, whether empty is meaningful, sensitivity, and startup-only versus reload semantics. Build snapshots from explicitly supplied mappings in tests. A reloadable group swaps a completely validated snapshot. Keep existing CLI/profile checks as adapters. Diagnostics identify key and reason only. Bus and CP start independently on the central service host. Fleet workers validate locally before registering.

## Work items

Paths in each item are its reserved write set, including proposed files. Referenced pre-change tests outside that set are run unchanged. Acceptance commands are for future spec jobs in isolated disk-backed workspaces with test dependencies and the normal test locality guards enabled.

### W1 — Prove the deployable worker seam · M · medium risk · cheaper model from spec

- **Goal and paths.** In `deploy/images/build.sh`, `deploy/images/hive-worker.Containerfile` and new `tests/test_worker_payload_manifest.py`, produce a source-to-staged digest manifest for the entry point and dependencies. Check the legacy rollout module list. Permit an explicit opt-in overlay of individually enumerated main-owned files. Record both immutable revisions. An overlay must identify and test every changed import.
- **Before.** Characterize current archive layout with a synthetic rollout tree, missing module, invalid ref, standalone import, path-loaded helpers and invalid worker-kind smoke. Pin the legacy entry point and exit code.
- **Dark and rollback.** Default to the current payload. Stage and smoke the overlay in a separate image. Roll back by selecting the previous image digest.
- **Accept.** `python3 -m pytest -q tests/test_worker_payload_manifest.py`. Run `sh deploy/images/build.sh --out "$JOB_DISK_OUT" --worker-ref "$ROLLOUT_SHA" --check-reproducible` with a fresh output directory. Require manifest-to-image digest equality and the existing offline entry-point smoke for both modes.

### W2 — Typed settings inventory and shadow parser · M · medium risk · Astra schema, cheaper implementation

- **Goal and paths.** `hive/core/settings.py` (new), `docs/environment-requirements.json`, `scripts/audit_env_usage.py`, `scripts/check_env.py`, new `tests/test_settings_registry.py`. Extend the existing declaration format. Inventory tracked Python beyond the legacy scanner, shell/unit defaults, aliases, indirect and constructed names. Classify each of the supplied 740 names or record a scoped discrepancy with site and owner. Use typed rules first for the worker disk floor and disk-pressure thresholds.
- **Before.** Pin missing, blank, zero, invalid, boundary and explicit override behavior for each pilot field, including root fixture overrides. Snapshot CLI report shape and redaction. Test roles with unrelated settings present and with no doctor settings.
- **Dark and rollback.** Audit-only with no import-time global snapshot. Compare effective values in memory, report counts and key names. Retain old readers. Require no unexplained difference for each migrated field before enforcing it.
- **Accept.** `python3 -m pytest -q tests/test_settings_registry.py test_check_env_20261029.py test_audit_env_usage_20261031.py`. Run `python3 scripts/audit_env_usage.py` and diff findings against the captured baseline, accounting explicitly for the scanner's known docstring match.

### W3 — Extract the upstream continuation contract · M · high risk · Astra

- **Goal and paths.** `hive/workers/upstream_monitor.py`, `hive/workers/doctor_autonomy.py`, `hive/workers/doctor_remediation.py`, new `hive/core/continuation.py`, `tests/cp/test_upstream_monitor_20261105.py`. Move only the upstream caller's lineage, delivered-head and spec-building contract behind a doctor-free interface. Resolve state-dependent lineage in an adapter. Keep old module entry points callable.
- **Before.** Golden payloads for legacy and same-branch modes, missing tip, parent chain, retry round, preferred models and repeated observation. Compare full spec and number of submissions. Instrument the input state reads so a nominally pure extraction cannot discard durable lineage.
- **Dark and rollback.** Wait for the retirement owner to settle these exports. Compare both builders on the same inputs with submission disabled in the shadow path. Switch only the upstream caller, keep the old builder selectable for one release.
- **Accept.** `python3 -m pytest -q tests/cp/test_upstream_monitor_20261105.py test_doctor_autonomy_wiring_20261102.py test_doctor_continuation_rounds_20261101.py`. Re-run the inventory and require upstream_monitor to drop from the direct consumer list after removing its legacy selector. Repeat this consumer-led process against the ledger, with separate owner-approved write sets before additional extractions.

### W4 — Make a completed attempt recoverable · L · high risk · Astra

- **Goal and paths.** `deploy/hive_worker.py`, new `deploy/worker_delivery.py`, `deploy/images/build.sh`, new `tests/test_worker_delivery_recovery.py`. Bind the settled exit-action API to a single result writer. Persist its redacted payload and attempt identity before send. Reuse the journal owner's append, replay and compaction API. After timeout, check the bus for the same claim/attempt, head and accepted outcome. If identity cannot be established, keep evidence and surface a bounded reconciliation reason. Agree receipt/readback semantics before enabling new writes.
- **Before.** Drive the normal claim loop with loss before append, after append, after bus commit but before reply, during cleanup and during compaction. Include a new claimant, concurrent heartbeat, cancellation, 403, 409, repeated 5xx and restart. Assert transition count, retry budget, preserved workspace, bounded lock hold and eventual visible disposition. Never interpret a bare conflict as proof of delivery.
- **Dark and rollback.** Wait for both exit-action consolidation and journal compaction. Compare proposed outcomes with the legacy path while only the legacy writer posts. Gate new sends separately from replay. Disable new admissions on rollback, drain or reconcile pending records with the compatible reader, then restore the previous writer.
- **Accept.** `python3 -m pytest -q tests/test_worker_delivery_recovery.py tests/test_worker_patch_retry_20261107.py test_deadlock_worker_20261117.py test_worker_patch_idempotency_20261029.py test_worker_execution_evidence.py`. Repeat W1's staged-image smoke including the new module. Every injected interruption ends in a confirmed result, a lease-loss disposition or a visible pending record with evidence and an owner.

### W5 — Validate settings at process startup · M · high risk · cheaper model after W2 schema sign-off

- **Goal and paths.** `deploy/hive_worker.py`, `deploy/images/build.sh`, `hive/bus/app.py`, `hive/cp/runner.py`, `hive/core/settings.py`, new `tests/test_settings_startup.py`. Wire profile validation into worker startup before registration, bus lifespan before readiness and CP main before ticks. Shift pilot conversions out of module import. Stage the shared parser and schema in the standalone payload. Ship groups incrementally by role with one owner per group.
- **Before.** Exercise entry points in subprocesses with isolated configuration. Capture readiness/registration ordering, accepted aliases and legacy fallbacks. Invalid optional features disable only their feature when the schema permits it. Invalid required fields in enforce mode must stop startup with the key and actionable reason. Check diagnostics contain no supplied values.
- **Dark and rollback.** Observe first. Enforce only migrated groups after every host profile passes offline preflight and a canary start. Keep the previous compatible config and binary as a pair. Retire an alias only after observed usage reaches zero across a release window.
- **Accept.** `python3 -m pytest -q tests/test_settings_startup.py tests/test_settings_registry.py test_check_env_20261029.py test_worker_claim_loop_20261029.py`. Run W1 smoke with the schema present and deliberately absent. Missing required schema must be diagnosed before a worker claims.

### W6 — Move worker tests without changing isolation · M · medium risk · cheaper model from spec

- **Goal and paths.** Pilot move `test_worker_claim_loop_20261029.py` to `tests/worker/test_claim_loop.py` and `test_worker_patch_idempotency_20261029.py` to `tests/worker/test_patch_idempotency.py`. Reserve `conftest.py`, `tests/conftest.py` and new `tests/worker/conftest.py` for fixture changes only where required. Preserve root-level early environment setup and the network guards throughout migration.
- **Before.** Save normalized collected IDs, marks, fixture closure and outcomes for both files. Run them alone and in both orders alongside the guard tests. Check file-relative worker loading, process-global doctor store isolation and blocked nonlocal connections.
- **Dark and rollback.** Compare old and relocated selections in separate checkouts/jobs before switching CI selectors. Map old IDs to new IDs, preserving test names and parameters. Reverse the move and selector map together. Continue in domain batches only after enumerating path-based consumers. Retain dates in regression descriptions when they identify an incident.
- **Accept.** `python3 -m pytest --collect-only -q` with equal normalized IDs, then `python3 -m pytest -q tests/worker/test_claim_loop.py tests/worker/test_patch_idempotency.py tests/test_bus_locality_guard_20261109.py tests/test_conftest_bus_guard_20261109.py test_doctor_test_isolation_20261102.py`. Run the full suite once in the migrated layout.

### W7 — Archive a root plan and classify loose scripts · S · low risk · cheaper model from spec

- **Goal and paths.** Pilot `PLAN-FB124.md` → `docs/archive/plans/PLAN-FB124.md`. Add `docs/archive/plans/README.md` with a disposition for the other 16 plans and the root scripts (service entry, compatibility import, audit CLI, or owner unknown). Audit script invocations statically, including units and subprocess calls. Some scripts perform work on import.
- **Before.** Snapshot incoming Markdown links, historical path classifier and any script usage in service entry points. Preserve examples describing a historical diff. Require an exact old/new path map and owner for each subsequent move.
- **Dark and rollback.** Stage the index first. Validate links with the plan at its proposed destination, restore the original path if a live consumer still requires it. No script move in this pilot.
- **Accept.** `python3 -m pytest -q tests/cp/test_diff_classifier.py test_audit_doc_links_20261029.py test_doc_links_no_missing_paths_20261106.py` and inspect `git grep -n -F PLAN-FB124.md` for unresolved operational references.

## Dependency, conflict and deployment map

| Batch | Branches that can run together | Serialization and release gate | Deploy and rollback |
|---|---|---|---|
| 1 | W1, W2, W7 | Disjoint write sets. W1 reserves the image recipe and build script. W2 reserves the schema, parser and audits. W7 is documentation only. | Publish a candidate worker image with overlay off and verify its manifest. W2 runs offline. W7 runs link checks. Restore the prior image, CLI or document path independently. |
| 2 | W3, W4 | W3 waits for doctor retirement changes affecting autonomy/remediation. W4 waits for W1, exit-action consolidation and journal compaction. Separate paths. If an in-flight owner still edits a reserved path, hold that branch. | Restart the upstream monitor with shadow comparison, then switch its builder. Drain one worker, install the pinned candidate, restart and return it to service. Exercise a delivery and a replay across restart. Apply W4's pending-record drain before rollback. |
| 3 | W5 | W5 shares build.sh with W1/W4, hive_worker.py with W4 and settings.py with W2. Coordinate the bus app and runner write windows with their owners. | Stage registry and observe-only config. Restart bus on the central service host, wait for readiness, then restart cp-runner there and wait for a successful tick. Canary one worker per affected profile before fleet waves. Revert enforcement per role or restore its previous binary/config pair. |
| 4 | W6 | W6 relocates paths used by W4/W5 acceptance commands. Land it after those jobs, even though their source write sets differ. Avoid concurrent fixture edits or test renames by retirement jobs. | CI-only. Verify full collection, guard isolation and suite outcomes. Restore old paths and selectors together on failure. |

For each worker wave capture worker revision, claim age, pending terminal count and oldest age, refusal reasons, heartbeat continuity, duplicate transitions and retry-budget deltas. Compare with contemporaneous old-version workers across at least a lease expiry and retry window. Hold expansion for a growing pending backlog, unexplained refusal, duplicate transition, lost evidence or missing heartbeat. Drain active attempts before replacement. Track pending records through rollback and restart. Finish the fleet only after each affected worker role has processed a representative job. Keep control-plane restarts independent of the worker roll.

## Boundaries to retain

- Preserve bus claim/CAS semantics and CP decision ownership. Worker refactoring alone cannot resolve a database lock cycle. Escalate a demonstrated bus-side lock or missing readback contract to its owner with a failing integration case.
- Keep doctor safety state, persisted keys, dry-run behavior, compatibility CLIs and replay tooling until every consumer and stored record has a migration path. Retiring the container did not retire the library.
- Keep standalone watcher, verifier, worker message filter, route reloader and monitor entry points. The reachability evidence supports their retention. Preserve the two package cycles unless an observed failure or the chosen extraction requires a narrower import.
- Keep fanout, retention, merge-train, route-health and supervisor policy with their existing owners. Churn or a high branch score alone does not justify transferring scheduling or remediation authority to a worker.
- Keep backend implementations, historical fixtures and the remaining dated tests in place during delivery recovery. A rename wave would obscure evidence and consume the same review capacity as the incident fixes.
