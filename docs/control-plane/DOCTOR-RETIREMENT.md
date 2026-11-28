# Legacy doctor retirement inventory (HCP-02 phase 1, HCP-03)

Operator question, 2026-11-07: "Has the old doctor been decommissioned and have
all of its prior functions been migrated to the loops?"

**No.** The `zc-doctor` container still runs on the bus host and publishes 19
instrumented hooks (`doctor status: publishing doctor_activity (19 hooks: ...)`
in its journal). Several of them still do work no control-plane loop does. This
page lists every function, hook, sweep, triage scenario and knob of the legacy
doctor, the evidence that it runs, the loop that covers it, the gap, and the
order in which each one can be switched off once its loop is trusted.

Nothing on this page switches anything off. Every switch named here defaults to
today's behaviour.

**Update 2026-11-11.** The `zc-doctor` container no longer runs anywhere (retired
2026-11-08), so a row below that is not ported is simply not done. The rows
this pass closed (8, 9, 12, 18, 23, 29, 30, 31 and S6, S7, S13, S15, S18) carry
their new status in the tables, and the section "Doctor port 2026-11-11" at
the end has the evidence, the parity tables and the env to enable. A second
pass the same day (p2, branch `hv/cp-port-p2-remediation-20261111`) ported
row 14's merged-rebase proof, row 23's supersede half, row 31's dead-letter
resubmit and the row 36 mapping, made S4 the reviewer loop's question, and
retired S11 and the four row-12 leftovers with their reasons ("Doctor port
2026-11-11 (p2)" below).

## How this was measured (2026-11-07, read-only)

* `journalctl -u zc-doctor --since -3h` / `-6h` on the bus host (the container
  logs to journald; 17,267 lines in 3 h).
* `systemctl cat zc-doctor` for the unit's `Environment=` lines. The
  `EnvironmentFile` (`doctor-env`) is not readable by the deploy user, so knobs
  set only there are inferred from the doctor's own log lines.
* `GET /v1/cp/loops` and `GET /v1/cp/decisions` on the bus: all seven loops
  (`placer`, `pool_manager`, `verifier`, `reviewer`, `merge_train`, `deployer`,
  `disposition`) are `live`.
* The live executors registered in `hive/cp/live_registry.py` and the
  `live_*.py` modules: placer `offer`; reviewer `submit_review`,
  `reroute_review`; verifier `submit_verification`; merge_train `merge`,
  `retarget`; deployer `deploy`; disposition `requeue_elsewhere`,
  `close_with_evidence`. A loop decision with no executor is recorded only.
* Code reading of `hive/workers/doctor*.py` at the branch base.

Live facts that shape the table: `HIVE_DOCTOR_REMEDIATE=0` is set in the unit,
so the whole remediation sweep (field fixes, settles, continuations, closure,
author gap, autonomy, disk pass) is **off** live (`remediation sweep:
{'enabled': False, ... 'reason': 'HIVE_DOCTOR_REMEDIATE=0'}`). The review
follow-up reports `disabled: 55`, so the first-review dispatch is already handed
to the reviewer loop. `DLQ_APPLY=1` and `DOCTOR_V2_MODE=shadow` are set.

## Summary

Status words: **migrated** (a live loop and executor do the same job; the doctor
copy can be switched off), **partial** (a loop decides or covers part of it; a
gap remains), **doctor-only** (no loop does it today; switching it off drops the
work), **plumbing** (the doctor's own process machinery; it retires with the
process and needs no replacement).

| Status | Functions | Scenarios (S1-S20) |
|---|---|---|
| migrated | 5 | 3 (S5, S10, S12) |
| partial | 20 | 10 |
| doctor-only | 10 | 7 |
| plumbing | 4 | - |
| **total** | **39** | **20** |

Doctor-only today (functions, 2026-11-07): dead-letter remediation, protection-violation
remediation, legacy review adoption, verdict completion from the driver tail,
fix rounds (grind until green), the author-gap fixer, lost-work (never pushed)
continuations, the claimed `triage:`/`doctor:` job path with its playbook
actions, the restart allowlist and approval gate, and the LLM supervisor.
Since then (per-row status below is current; the counts above are the 11-07
measurement): the restart allowlist and approval gate are ported to the
deployer (row 32, 2026-11-11), the LLM supervisor is retired (row 20) and the
doctor-owned direct review is retired (row 27). Row 20, 2026-11-11 (p1): the module
is deleted (`test_doctor_supervisor_deleted_20261111.py`); no `HIVE_DOCTOR_SUPERVISOR*` knob is read anywhere.

## Function inventory

Hooks marked * are the 19 hooks `doctor_status.install` wraps (the live list).
"Evidence" is from the journal window above unless it says "code".

### Main loop (`doctor_loop_body`, every pass)

| # | Function (module) | What it does | Evidence it runs | Covered by | Status | Gap | Kill switch |
|---|---|---|---|---|---|---|---|
| 1 | `handle_dead_letter_queue`* (doctor.py) | classifies each dead-letter row: resubmit, remove, back to needs-review; `DLQ_PROTECT_*` owners skipped | `dlq scan: {'scanned': 1, 'resubmit': 0, 'remove': 1 ...} (apply=True)`, 38 scans / 3 h; `dlq remove refused` 22 | disposition treats `dead-letter` as closed (`hive/cp/lifecycle.py`) | doctor-only | no loop resubmits or removes a dead-letter row | `DLQ_APPLY=0` (dry run) |
| 2 | `handle_protection_violation` (doctor.py) | a driver that touched another session's checkout: remove from DLQ, re-dispatch once excluding the host | **PORTED 2026-11-08**: `disposition.protection_violation` rule + `live_registry.remediate_protection_violation` (purge, then requeue with `failed_hosts`; no host -> purge only) | placer `failed_hosts` exclusion | loop rule (`HIVE_CP_LIVE_ACTIONS_DISPOSITION`) | the exact-token predicate, the empty-attempt test and the host requirement | none |
| 3 | `run_needs_review_sweep`* -> `report_needs_review_sweep` (doctor.py, doctor_v2.py) | report-only classification of needs-review rows; one `doctor.needs_review_stuck` message per stuck row | `needs-review report-only:` ~400 lines / 3 h | disposition decisions + `/v1/cp/lifecycle` + `/v1/cp/questions` | **ported 2026-11-11 (p1)**: the stuck row is the reviewer loop's `needs_review_stuck` `ask_human` (`hive/cp/review_writeback.py` `stuck_question`): the doctor's blocker text, the queue's own exhaustion test (`doctor._review_queue_exhausted` by import, nothing in flight), untouched for `DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS` (1800 s); on `/v1/cp/questions`; never deferred as transient (`remedy_tick.NON_TRANSIENT_ASK_RULES`); `tests/cp/test_review_writeback_20261111.py` | none | n/a |
| 4 | `run_review_followup_sweep` (doctor.py) | submits the first review for an unreviewed row | `review_followup: {... 'submitted': 0, 'disabled': 55}` | reviewer `head_match` -> `submit_review` (live) | migrated | none | `HIVE_DOCTOR_REVIEW_DISPATCH=off` (already off live) |
| 5 | `run_review_queue_sweep` / `process_awaiting_review_row` (doctor.py, review_queue.py) | advances awaiting_review rows: reads the verdict, head-match, park/backoff/exhaust, rescue a reviewed head | `review_queue: {'head_match_capped': 0, ...}` every sweep | reviewer `head_match`, `superseded_on_branch`, `review_cooldown`, `reroute_review` (live) | **ported 2026-11-11 (p1)**: `hive/cp/review_writeback.py` `decide` (the doctor's transitions by import: `_review_child_outcome`, `_tried_entry`, `_resume_state`, `REVIEW_REARM_MAX`, `review_queue.backoff_seconds`) -> handler `write_back_review_state` (one compare-and-set field repair on `review_state`, plus `verdict`/`review_evidence` and the `review_record.apply` derivation for a verdict; status stays needs-review, a `done` row is never written). The doctor's state is the oracle: `tests/cp/test_review_writeback_20261111.py` runs both on live-shaped rows (`01a1cb18`). Inert until `write_back_review_state` is on `HIVE_CP_LIVE_ACTIONS_REVIEWER`; `HIVE_CP_LIVE_REVIEW_WRITEBACK=0` silences it. Decided in `runner.decide_reviewer` (`review_writeback_decisions`), `HIVE_CP_REVIEW_WRITEBACK_PER_TICK` 20 | `rescue_reviewed_head` (a git push of the reviewed commit onto the head branch) is retired, not ported: a loop never pushes; an approve of another head is recorded `review_head_mismatch` (the doctor's own switch-off branch) and the loop's `head_match`/`stale_approval` rules re-review at the delivered head. A cp-dispatched child is tracked through the bus marker `auto_review_job_id` (consumed once recorded) and its own pin names the failed reviewer | none |
| 6 | `submit_adopted_reviews` / `adopt_legacy_review_row` (doctor.py, doctor_adopt.py, doctor_advance.py) | gives legacy needs-review rows a `review_state`; adopts a head the review child advanced | code; `HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS` default on | none | doctor-only | no loop adopts a review child's head | `HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS=0` |
| 7 | `complete_stuck_verdict_jobs` (doctor.py) | completes a needs-review row whose driver tail already holds the verdict JSON | `verdict completion: {'scanned': 55, 'completed': 0}` 139 / 3 h | none | doctor-only | no loop parses a verdict out of a driver tail | none |
| 8 | `run_scenario_sweep` (doctor.py, doctor_scenarios.py) | S1-S20 catalog, bounded actions (see the scenario table) | 5,383 `triage_scenario` lines / 3 h (11-07); the doctor no longer runs | see the scenario table | **ported 2026-11-11** for S6, S7, S15, S18; S4 is the reviewer loop's one owner question and S13 is covered (p2, scenario table) | S11 retired with a reason (scenario table) | n/a (doctor retired) |
| 9 | `sweep_orphan_failures`* (doctor.py) | resubmits failed rows nothing else triages | `orphan-failure sweep: {'scanned': 4, ...}` (11-07) | **`hive/cp/orphan_failures.py` `orphan_failure_decision`**, run by `runner._orphan_failure_entry` behind the v2 table; handler `resubmit_orphan_failure` | **loop rule 2026-11-11** (inert until `resubmit_orphan_failure` is on `HIVE_CP_LIVE_ACTIONS`); the doctor's worker-kind skip ported the same day (pass 3: `orphan_failures.kinds_claimable` / `live_worker_kinds` over the tick's agent listing, a resubmit into a pool with no live worker of the row's `eligible_kinds` is a named leave; `tests/cp/test_orphan_live_kinds_20261111.py`) | class map: see "Doctor port 2026-11-11" below. The doctor's parked-row class (`infrastructure_parked` queued rows) needs no stage: the bus releases a parked row after its TTL | `HIVE_CP_ORPHAN_FAILURES=0` |
| 10 | `sweep_unclaimable_queued`* (doctor.py) | re-dispatches a queued row no worker can claim | `unclaimable-queued sweep: {'scanned': 21, 'acting': {}}` 137 / 3 h | placer `offer` (live); **`hive/cp/pin_conversion.py`** (2026-11-11, pass 3): the placer loop decides `host_pin_unsatisfiable` -> `convert_pin_to_requirement` with the doctor's predicate over the tick's queued rows and agent listing, and the handler runs the bus's own conversion (`POST /v1/admin/cp/pins/convert`, `apply_pin_conversion`) on exactly that row; the same handler makes the engine's own answer executable | **ported 2026-11-11** (inert until `convert_pin_to_requirement` is on `HIVE_CP_LIVE_ACTIONS_PLACER`) | the doctor minted a replacement row with the pin removed; the port writes the requirement the pinned hosts imply and clears the pin only when the fleet proves them interchangeable (a pin naming a host no capability row knows is refused with the bus's `pin_unsatisfiable`). Never a `pin_reason` row, a placer offer or lane B | `HIVE_CP_PIN_CONVERSION=0`; `HIVE_CP_PIN_STALE_QUEUE_SEC` (900) |
| 11 | `prefetch_review_mirrors`* (doctor.py) | refreshes git mirrors of repos with delivered needs-review rows | runs before every remediation sweep, even with it off | its only consumer is item 12; verifier and merge train keep their own mirrors | migrated | none | `HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH=0` (new) |
| 12 | `run_remediation_sweep`* -> `doctor_remediation.sweep` | classifies the backlog and applies field fixes / reclassifies | doctor retired | disposition + v2 table + continuation/closure/author-gap sweeps (parity table below) | **parity pass 2026-11-11 (p2)**: 8 ported, 3 reused by import, 3 partial with a named owner, 5 retired with a reason (parity table below) | none open without an owner | n/a |
| 13 | `doctor_remediation.settle_merged_sweep`* | cancels a row whose every commit is already in its base | off (inside 12) | disposition `superseded_by_merged` -> `close_with_evidence` (live) | migrated | none | `HIVE_DOCTOR_SWEEP_MERGED_SETTLE=0` (new) |
| 14 | `doctor_remediation.settle_obsolete_sweep`* | settles rows whose work is in the real target, superseded by a merged rebase, or WIP-only | off (inside 12) | the merged-rebase proof is **ported 2026-11-11 (p2)**: `hive/cp/obsolete_delivery.py` `content_landed` (the doctor's `_merge_adds_nothing` on the merge port: `merge-tree --write-tree --no-messages <target> <tip>`, then `diff --quiet <tree> <target>`, the two commands the repository host's forced shell allows); `runner._delivered_unmerged_sync` records it per (repo, branch, target) under the unmerged TTL, `with_superseded` sets the row's `content_landed` fact (never on a head already proven merged), `triage_class` reads it as `superseded_by_merged`, `superseded_evidence` carries `merge_proof: merge_tree_unchanged`, and `live_registry._close_content_landed_row` cancels the row as `obsolete_delivery:superseded` with the doctor's evidence shape (lane B, reports, undelivered statuses and merged heads refused). `tests/cp/test_content_landed_20261111.py` | partial | the WIP-only proof (`OBSOLETE_EMPTY`: every commit ahead is a `WIP: preserve uncommitted work` commit -> rerun the author, capped 2) is **left with a reason**: it needs the commit subjects, which neither the bus row (`result.commits` are shas) nor the merge port (`log` accepts only `--format=` and a sha range) exposes; once the port grows that read, the fact feeds the lifecycle's `empty_delivery_wip` state and the engine's EMPTY_DELIVERY rule | `HIVE_CP_SUPERSEDED_FROM_PORT` (the port check) |
| 15 | `run_continuation_sweep`* / `continue_one` (doctor.py, doctor_remediation.py) | grind until green: fix in place on the row's own branch, then a follow-up review | off (inside 12) | reviewer convergence decides `fix_round_same_branch` (hive/cp/reviewer.py) | doctor-only | **no live executor runs a fix round** | `HIVE_DOCTOR_REMEDIATE=0` |
| 16 | `run_closure_sweep`* (doctor.py, doctor_closure.py) | strong-review closure, `doctor_next` owner labels, backlog/SLO stats | off (inside 12; labels-only needs `HIVE_DOCTOR_LABELS_WHEN_DISABLED=1`, not seen live) | reviewer quorum (one strong family); lifecycle owner/timeout per state | **ported 2026-11-11 (p1)**: the `doctor_next` labels were already the closure sweep's `annotate_entries` (`closure_sweep:annotate` -> `record_closure_state`: the standing label for an unlabelled needs-review row, the age rule on a stored one); the SLO line is now the `backlog_slo` alert (`hive/cp/alerts.py` `backlog_slo`, kind on `/v1/cp/alerts`): `backlog_size` / `backlog_age` over the lifecycle backlog states with the doctor's thresholds by import (`SLO_MAX_ROWS` 20, `SLO_MAX_AGE_SEC` 4 h), lane B and report rows excluded, human/author-owned states counted but never aging (the doctor's `WAITING_OWNERS`). `tests/cp/test_backlog_slo_20261111.py` runs the doctor's `backlog_stats`/`slo_check` and the alert on the same backlog | retired with a reason: the `merge_pass_silent` breach is the `silent_loop` alert on `merge_train`; the `needs_human` breach is `question_unanswered` + the re-notify; the `orchestrator.coordination` publish and `SLO_ALARM_INTERVAL_SEC` are the alert store's open/clear dedup and the ntfy notifier; `doctor_next` owner `doctor` has no cp meaning (the lifecycle owner loop is the label) | none |
| 17 | `doctor_author_gap.Runner` `_adopt`* `_dispatch`* `_supersede`* `_settle_verify`* `pre`* | dispatches a fixer when no author exists for a request_changes row; adopts, supersedes, settles verify | off (inside 16) | none | doctor-only | same gap as 15 | `HIVE_DOCTOR_AUTHOR_GAP=0` |
| 18 | `scan_for_failure_clusters`* + `submit_auto_triage` (doctor.py) | N+ failures of one base kind -> a `triage:<kind>` job for the doctor | doctor retired | `hive/cp/class_remedy.py` `_sweep_core` via `hive/cp/remedy_tick.run` | **safe to run live 2026-11-11 (p2 confirmed)**: `tests/cp/test_class_remedy_idempotent_20261111.py` runs `_sweep_core` (via `sweep`) and `remedy_tick.run` twice over one backlog: the second pass applies nothing and hands the executor no entry (the class's remedy is `pending`, then measured, then the per-class-hour bound); only `failed`/`needs-review` rows are requeued, lane B never. Enable: `HIVE_CLASS_REMEDY_MODE=dry_run` for a day, then `live`; the re-offers execute as `requeue_elsewhere` on `HIVE_CP_LIVE_ACTIONS_DISPOSITION` (already there) | none | `HIVE_CLASS_REMEDY_MODE=off` |
| 19 | `run_retention_sweep`* (doctor.py, retention.py) | cap-based terminal-row purge with snapshot and invariant | `retention sweep: sweep planned=8 purged=8 ... invariant=True` 29 live + 9 dry / 6 h | **PORTED 2026-11-11**: the `bus_retention` loop (`hive/cp/bus_retention.py`) runs the doctor's planner unchanged (same protections and `RETENTION_*` caps), bounded to `HIVE_CP_BUS_RETENTION_MAX_PER_TICK` (50) ids per decision inside the loop budget, records the plan as dry-run evidence every tick, and live re-reads each id against a fresh open-row listing, writes the snapshot first (no snapshot, no purge), purges by explicit id through the `retention_purge` contract (`hive/cp/gates.py`: terminal statuses only) and re-plans the recount for the invariant (`remaining_over_cap`). The bus reaper's own sweep (`hive/bus/app.py`, `RETAIN_DONE_JOBS_DAYS` 7) is NOT the same invariant: age-only, no snapshot, and it purges old dead-letter and lane-B rows. Measured 2026-11-11: 4,265 `cancelled` rows vs the cap of 500. `tests/cp/test_bus_retention_20261111.py` | migrated; **confirmed complete 2026-11-11 (p1)**: `runner.DECIDERS["bus_retention"]` is `bus_retention.decide`, the handler `purge_terminal_rows` is registered and inert without its allow-list, the full suite covers plan/snapshot/purge/invariant. It reads `off` on `/v1/cp/loops` (budget 0) because `loops._begin_tick` creates every loop's `loop_control` row `off` with no budget the first time the runner looks at it and nobody set this one (`tests/cp/test_bus_retention_loop_default_20261111.py`). Enabling: `UPDATE loop_control SET mode='dry_run', actions_per_hour=6 WHERE loop='bus_retention'` on the cp store, read the `bus_retention:plan` decisions for a day, then `mode='live'` with `HIVE_CP_LIVE_ACTIONS_BUS_RETENTION=purge_terminal_rows`, `HIVE_CP_ACTOR_URN` set and a writable `HIVE_RETENTION_DIR` on the runner host (no snapshot, no purge) | cp.db retention is a separate owner | `HIVE_CP_BUS_RETENTION=off` |
| 20 | `doctor_supervisor.tick` (doctor_supervisor.py) | LLM planner over the playbook, `shadow` by default | **fails every pass**: `supervisor pass failed (doctor continues): job listing truncated (1000 of 3681)` | none by design (the architecture lists "LLM supervisor live" as never automatic) | **deleted 2026-11-11 (p1)**: `hive/workers/doctor_supervisor.py` and its replay harness `hive/workers/supervisor_replay.py` are removed (shadow-only, failed every pass; the operator-approved plan named no replacement loop). The read tools (`supervisor_tools.host_health`, read by the worker contract tests) and the playbook loader/data (`supervisor_playbook.py`, `hive/core/supervisor/`) stay. `tests/test_doctor_supervisor_deleted_20261111.py` fails if the files come back or anything under `hive/` or `deploy/` imports them | none | none: the `HIVE_DOCTOR_SUPERVISOR*` knobs no longer exist |
| 21 | `heartbeat` / `register` / `broadcast_doctor_message` | agent presence and `doctor.*` messages | every pass | `loop_control.heartbeat_at` per loop | plumbing | - | - |

### Inside the remediation closure (all off live with `HIVE_DOCTOR_REMEDIATE=0`)

| # | Function (module) | What it does | Covered by | Status | Gap | Kill switch |
|---|---|---|---|---|---|---|
| 22 | `doctor_autonomy.decide` stale base | rebase/refresh continuation for a head that cannot merge | merge_train `retarget` (live), lifecycle `stale_base` owner human | **ported 2026-11-11 (p1)**: the refresh job itself is the live train's (`live_mergetrain.merge` -> `_submit_refresh`/`refresh_spec`: same branch, `refresh:<job>:<tip>` idempotency, 3/day then the `merge_train:refresh_cap` question; a clean merge takes `rebase_onto_target`/the merge commit instead, a stacked base `retarget_to_configured_branch`). The doctor's verdict over the check is `hive/cp/merge_train.py` `stale_base_decision` (thresholds `STALE_MAX_BEHIND`/`STALE_MAX_FOREIGN` and the sibling-branches rollback knob by import from `doctor_autonomy`/`doctor_remediation`): `refresh_same_branch`, or `stale_base_foreign_history` -> one owner question (`merge_train:stale_base_foreign_history`, `runner._stale_base_annotation`) and the merge handler refuses the refresh on that verdict (the one hook in `live_mergetrain.merge`). `tests/cp/test_stale_base_decision_20261111.py` | the foreign-history read itself: the merge port exposes no cherry/rev-list command (its forced git commands are rev-parse/merge-base/merge-tree/update-ref), so `stale_base_check` answers unknown in production and the refresh path is unchanged until the repository host grows that read (`MergePort.stale_base`, optional, duck-typed); the stacked-on-open-branch and newer-sibling waits are `target_mismatch` and `branch_items.holders` | none |
| 23 | `doctor_autonomy.decide` not pushed | lost-work continuation or supersede by a merged newer row | disposition `unpushed_head_decision` -> `live_continuations.redo_same_branch` (allow-listed 11-11); the supersede half **ported 2026-11-11 (p2)**: `disposition.lost_work_superseded` (reached from `unpushed_head_decision`) closes a `pushed: false` row whose task a NEWER row of the series DELIVERED and landed; `runner.with_superseded` computes `lost_work_landed` for a not-pushed row of any lane (`newer_landed_sibling(delivered_only=True)`: a sibling with commits, a different head, proven in the target, the doctor's `merged_sibling` guards; a kernel/image row whose only landed sibling delivered nothing keeps the engine's series rule and is never redone), and `close_with_evidence` cancels it `superseded by <job>@<sha>` with `lost_work` evidence, refusing a row whose head was pushed since. `tests/cp/test_lost_work_supersede_20261111.py`; `tests/cp/test_cp_row23_supersede_20261111.py` (the Hive job's fixture test on ARGONAS `hv/cp-port-row23-lostwork-20261111`, adopted; one assertion updated: a landed newer row is now a close, still never a redo) | **ported 2026-11-11** (both halves) | none | `HIVE_CP_LIVE_REDO=0` (the redo); the close rides `close_with_evidence` |
| 24 | `run_disk_pass` / `doctor_disk` / `doctor_proactive` | worker disk pressure: reap/drain requests | **`hive/cp/disk_pressure.py`** (2026-11-11, pass 3): pool_manager `request_reap` / `drain_host` (+ one `ask_human` per escalation) over the tick's worker heartbeats through the doctor's own view (`doctor_disk.host_view`, imported) and thresholds; the handlers post the bus host-maintenance request the worker honours; the per-host episode is read from the executor's records (`disk_pressure_recovered` closes it); worker proactive reap unchanged | **ported 2026-11-11** (inert until `request_reap,drain_host` are on `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER`) | the doctor's `needs_human` bus message is a `pool_manager` `ask_human` decision (tier `needs_approval`) instead; report-only hosts (excluded, no live worker) are not recorded | `HIVE_CP_DISK_PRESSURE=0`; thresholds stay the doctor's `HIVE_DOCTOR_REAP_*` |
| 25 | `refresh_model_load` / `doctor_elastic` | review and fix slots follow the backlog | pool_manager `set_slot_target` with an executor (2026-11-11, pass 3, `hive/cp/live_pool.py`): the slot target (hard zeros: controller, build, lost heartbeat, draining, full disk; then disk / RAM / load shedding) is written to `pool_host_ledger.slot_target` / `slot_reason`, served by `GET /v1/cp/capacity[/<host>]` beside the reconciler's `target_workers`; the decide reads the applied target back, so the same target twice is no decision and the handler refuses `unchanged`. The backlog-following growth itself is `capacity_target`'s `queue_pressure` (`set_target_workers`, applied) | **ported 2026-11-11** (inert until `set_slot_target` is on `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER`) | `target_workers` (what the reconciler applies) is unchanged: the slot columns are additive until the reconciler reads them; the doctor's per-model in-flight caps (`doctor_elastic.MODEL_CAPS`) have no cp counterpart beyond the routes ledger's `in_flight` / concurrency | none |
| 26 | `record_green_mergeable` / `merge_handoff` | marks a GREEN row approved_mergeable for the merge pass | verifier `submit_verification` + merge_train `merge` (live) | migrated | none | `HIVE_DOCTOR_REMEDIATE=0` |
| 27 | `doctor_review.DoctorReviewer` | doctor-owned strong reviews, conformance probes | reviewer loop + `routes` table | **retired** (2026-11-11, not ported) | none: strong reviews are asked as review JOBS (the reviewer loop's quorum `submit_review`, the closure sweep's `submit_strong_review`), where the worker fleet enforces the structured verdict, the non-author family and the job accounting a direct model call from the control plane would bypass. The conformance probe is replaced by the route circuit: a route that answers prose, invalid JSON or a truncated reply fails its review job, and that failure counts in the durable per-route breaker (row 34). Evidence: `zc-doctor` inactive with no unit file on the bus host; `HIVE_DOCTOR_OWNED_REVIEW` is read only in `hive/workers/doctor.py`; cp.db 48 h: `closure_sweep/submit_strong_review` 60 decisions. `doctor_review.virtual_children` stays: the author-gap and continuation sweeps still READ the strong reviews the doctor recorded on rows. **Re-route after every review child of a head died (2026-11-11 p1):** the write-back (row 5) records each dead child in `tried[]` with the backoff, so the reviewer loop's `submit_review` picks the next route away from them (`review_timers.avoid_routes`), re-arms twice and then asks the owner (row 3) instead of cycling. Live before this: 50 of 500 reviewer decisions were S6 questions deferred as `transient_retry:reviewer_unavailable` because the parent's stale `failure_reason` named a transient class; `remedy_tick.NON_TRANSIENT_ASK_RULES` keeps S6, S18 and the stuck question out of that deferral | none needed |

### Rules, models and rails the sweeps use

| # | Function (module) | What it does | Covered by | Status | Gap |
|---|---|---|---|---|---|
| 28 | `doctor_head_match` | does an approval cover the delivered head | reviewer `head_match` (imports the same module) | migrated | none |
| 29 | `doctor_v2` R1-R10 (`DOCTOR_V2_MODE=shadow`) | deterministic needs-review rules | `hive/cp/v2_rules.py` `v2_rule_decision` (same ids, same TOML), runner v2 stage | **ported** (2026-11-10) | none |
| 30 | `doctor_rules.classify_row` + `doctor_models` chain | deterministic triage table, slot-aware model chain | disposition `Triage` + `decide`, `runner.triage_class`; judge routes in `decision_logic.judge_routes` | **ported** (parity table below); `ModelChain` obsolete in cp | none: S4 arbitration is the reviewer loop's ONE owner question by design (`review_convergence` at the cap -> `ask_human`, tier approval, recorded once per (job, rule, action) and served on `/v1/cp/questions`; `tests/cp/test_s4_arbitration_question_20261111.py`) |
| 31 | `doctor_decline_paths` | worker decline vocabulary -> resubmit with a sane head branch | the cp triage loop runs `doctor.process_triage_job` -> `_handle_decline_job` live | **ported 2026-11-11**: `resubmit_fields_for` wired into `_resubmit_job_once(drop=)`; **p2**: the dead-letter rule no longer removes an `invalid_head_branch` row: `hive/cp/dlq_resubmit.py` `decision` (read by `disposition.dead_letter_decision` and `dlq_sweep.decide`) answers `resubmit_sanitized_dead_letter` once (a fresh job with the work fields, the sanitized head, `parent_job_id` and the key `cp-dlq-resubmit:<job>`), `remove_dead_letter` once that resubmit itself declined, `wait` while it is open; the handler lists the children and refuses a second generation. `tests/cp/test_dlq_sanitized_resubmit_20261111.py` | none; enable: `resubmit_sanitized_dead_letter` on `HIVE_CP_LIVE_ACTIONS_DLQ_SWEEP` (the loop that reads the children) or `HIVE_CP_LIVE_ACTIONS_DISPOSITION` |
| 32 | `doctor_gates` (restart allowlist, approvals, purge contracts) | executor rails | **PORTED 2026-11-11** to the deployer: `hive/cp/gates.py` (approval gate, purge contracts, restart targets) + `hive/cp/live_deployer.py` `restart_service`: exact `host:unit` allow-list (`HIVE_CP_RESTART_ALLOWED_UNITS`), PYTHIA/ARGOS, the bus/control-plane units and every lane-B unit refused on any host, the approval contract (`operator:` approver, fresh, single use), durable rate caps in `cp_restart_ledger` (3/h fleet-wide, 1800 s per host, reserved before the effect), a lane-B notice on `orchestrator.coordination` before (no notice, no restart) and after, and the SSH port behind `HIVE_CP_RESTART_PORT=ssh`. `tests/cp/test_restart_rails_20261111.py`, `tests/cp/test_restart_allowlist_20261107.py` | migrated | `restart_service` is safe to add to `HIVE_CP_LIVE_ACTIONS_DEPLOYER` once the units, the port and an approval exist |
| 33 | `doctor_grants` | operator-only scoped grants | loop modes + `HIVE_CP_LIVE_ACTIONS` allow-list + `cp_approvals` (`POST /v1/admin/cp/approve`) | migrated (2026-11-11, mapped; nothing live reads the doctor's grant file) | none. The CLI wrote the doctor's file store, read only by `doctor.py`'s `ApprovalGate` (retired). Each grant kind now has a control-plane owner: `restart_service` -> an approval for `restart:<host>:<unit>` with `approved_by` `operator:<id>` (one approval, one restart, row 32); a deploy -> `deploy:graeae-hive:<previous>:<target>`; `dlq_remove` -> the `dlq_sweep` loop's allow-list (the bus route enforces its own grant); `cancel_jobs` -> disposition `close_with_evidence`; `dispatch_codex_fix` -> not ported on purpose (Codex runs only on an explicit operator request). The CLI stays on MIGRATION.md's delete list. Pinned 2026-11-11 (pass 3, `tests/cp/test_doctor_grants_owners_20261111.py`): each kind's handler is registered; no module under `hive/cp` or `hive/bus` reads the grant store; the one surviving reader -- `doctor.APPROVALS` behind `action_dispatch_codex_fix`, still reachable from the triage loop's `process_triage_job` -- can only refuse now that nothing issues grants, so it is a gate, not a dead reader; the CLI module (58 characterisation tests of its own) is a writer and was left for MIGRATION.md's delete |
| 34 | `route_breaker` | per-route breakers in the durable store | **PORTED 2026-11-11**: `route_breakers` table in cp.db beside `routes` (`hive/cp/routes.py` `route_failure_counts` / `record_breakers` / `open_breakers`): the reviewer loop writes each route's outcomes, failures, rate limits, `opened_at`, `open_until` and trip count every tick and reads the open windows back, so an opened circuit holds across a failed bus read or a runner restart. `tests/cp/test_route_breakers_durable_20261111.py`. Pass 3 (2026-11-11) added the doctor's half-open rule: a breaker whose `open_until` lapsed less than `HALF_OPEN_PROBE_SEC` (600 s, `CIRCUIT_HALF_OPEN_SEC`) ago re-opens on ONE failed review after the lapse (`routes.half_open_breakers` + `route_circuit(half_open=)`, read at pick time in `decide_reviewer`); a success inside the window closes nothing and the 3-in-10 rule resumes after it. `tests/cp/test_route_breaker_half_open_20261111.py` pins the doctor's `Breakers.check` by import, the live review-row shape, the read-back at pick time and the re-close after `open_until` | migrated | the provider-signal classes (quota/credit/auth reset times) stay in `routes.apply_signal`, which no live path feeds yet; the doctor's "one probe at a time" slot (`probe_at`) is not kept: the half-open window admits the route to the pick like any other, and the first failure re-opens it |

### Claimed jobs (`claim_next_job` -> `process_triage_job`*)

| # | Function | What it does | Evidence | Covered by | Status |
|---|---|---|---|---|---|
| 35 | `process_triage_job`, `execute_sop_decision`, LLM residue triage | runs `triage:<kind>` / `doctor:*` jobs: deterministic SOP first, model only for the residue | 2 claims / 6 h (`triage:review:build:zeroclaw`, `triage:verify:build:zeroclaw`) | disposition + class remedy (decisions) | doctor-only |
| 36 | playbook actions `action_restart_service`, `action_resubmit_jobs`, `action_cancel_jobs`, `action_release_to_queue`, `action_dispatch_codex_fix` | the bounded actuators the SOP and scenarios call | code | **mapped 2026-11-11 (p2)**: `action_restart_service` -> deployer `restart_service` (row 32 rails); `action_resubmit_jobs` -> the class re-offer (`class_remedy` -> `requeue_elsewhere`, 5 rows per class per hour) and the failed-row stage (`resubmit_orphan_failure`, one row at a time inside the submitter's budget; the doctor's budget-spent "resubmit as new" is the orphan stage's question, see INFRA_RETRIES); `action_cancel_jobs` -> `close_with_evidence` (a cancel with evidence per row; the hard purge is retired: retention (row 19) purges terminal rows by cap and nothing else deletes work rows); `action_release_to_queue` -> the stuck-claim release (`hive/cp/stuck_claim.py`, placer `requeue_elsewhere` with the audited override); `action_dispatch_codex_fix` -> not ported on purpose (row 33). No executor is missing. `tests/cp/test_class_remedy_idempotent_20261111.py` | ported |

### Process plumbing (retires with the process)

| # | Function | Replaced by |
|---|---|---|
| 37 | `doctor_loop_body`* scheduling, `idle_sleep`, adaptive tick | `hive-cp-runner` tick (confirmed 2026-11-11: `ExecStart ... -m hive.cp.runner --interval 60`; a failed tick is logged and the next one runs) |
| 38 | `WATCHDOG` (`doctor_autonomy.SweepWatchdog`) | loop `heartbeat_age_s` on `/v1/cp/loops` plus the `silent_loop` alert (`hive/cp/alerts.py`, `HIVE_CP_ALERT_SILENT_LOOP_S` 900 s), which `GET /v1/cp/alerts` also derives on read, so a hung or stopped runner is still reported. The doctor's watchdog only alerted too; the stuck frame (`where`) it named is not ported (a failing tick logs its traceback). Confirmed 2026-11-11: 12 loops, heartbeat ages 23-49 s |
| 39 | `doctor_status` activity record, `doctor_idle` utilisation, `doctor_state` durable store | `/v1/cp/loops`, `/v1/cp/decisions`, the cp store (confirmed 2026-11-11) |

Plumbing rows: 21 and 37-39.

## Triage scenarios S1-S20

Live counts are `triage_scenario` lines in 3 h (`acted` true/false).

| id | scenario | doctor action | loop that covers it | status | live (3 h) |
|---|---|---|---|---|---|
| S1 | reviewer unavailable | requeue | reviewer `reroute_review` (live) + `review_timers` | partial | 4,530 escalate (waiting), 460 requeue, **80 acted** |
| S2 | review timeout on a large diff | requeue | reviewer reroute | partial | 0 |
| S3 | unroutable reviewer id | requeue | reviewer route selection over `routes` | partial | 1 acted |
| S4 | false findings (arbitration) | arbitrate (model) | reviewer `review_convergence` cap -> ONE `ask_human` to the repo owner on `/v1/cp/questions` (never a model, never a log line only) | **ported as a question** (p2) | 0 |
| S5 | approve on a verdict-only descendant | escalate | reviewer `head_match` (live) | **migrated** | 0 |
| S6 | review overreach (review pushed code) | escalate | reviewer `review_overreach_decision` (`runner.review_overreach_decisions`): one question; ref check now the doctor's (`review/` prefix, not the author branch) | **ported** | 109 questions / 21 rows / 24 h (11-11) |
| S7 | author commits never pushed | recover_push (no executor in the doctor) | disposition `unpushed_head_decision` -> `redo_same_branch` (same branch, from the remote tip, original task carried) | **ported** | 1 row (01a1b7c4) / 24 h |
| S8 | merge conflict with the target | continuation | merge_train `retarget` / `rebase_onto_target` | partial | 0 |
| S9 | merged-tree failure the base lacks | continuation | verifier (suite on the merged tree) | partial | 0 |
| S10 | base suite already failing | escalate | verifier: only introduced failures block | **migrated** | 0 |
| S11 | host-dependent test | continuation | none | **retired** (p2): the detector needs `result.host_os`/`runner_os`, which no worker records, and the action is an author brief a person must judge; a test that fails only on the runner is the verifier's introduced-failure / `env_noise` verdict today | 0 |
| S12 | superseded row | cancel | disposition `superseded_by_merged` -> `close_with_evidence` (live) | **migrated** | 0 |
| S13 | composite baseline sha | requeue | covered: no cp path writes `baseline_sha` (`live_reviewer.submit_review` asks the bus endpoint, which derives the head); a review child that dies on one is a dead review the reviewer loop resubmits (`reroute_stuck_reviews`) | **covered** | 0 |
| S14 | empty feeder run | no_action | disposition `empty_delivery` | partial | 0 |
| S15 | review children over the limit | cancel children | reviewer `extra_review_children` -> `cancel_review_child` (allow-listed 11-11) | **ported** | 0 / 24 h |
| S16 | host pin that already failed | requeue | placer `failed_hosts`; disposition `host_pin_unsatisfiable` | partial | 0 |
| S17 | provider quota / price window | defer | reviewer in-window price; pool_manager route saturation | partial | 43 defer |
| S18 | branch clobbered by a resubmit | requeue (never wired in the doctor: NoOpAction) | disposition `clobbered_branch_decision`: one question (a ref restore is a git write) | **ported** (question) | 0 / 24 h |
| S19 | stale-base approval | reverify | reviewer `stale_approval` state | partial | 0 |
| S20 | flaky test | rerun | verifier env_noise retry | partial | 0 |

Counts (11-07): migrated 3, partial 10, doctor-only 7. 2026-11-11: S6, S7, S15, S18 ported; S13 obsolete; S4 and S11 remain (S4 needs a model arbiter, which the loops never run automatically: the reviewer convergence cap asks the owner; S11 needs a hermetic-fix author brief, which is a person's call).

## Top 5 doctor-only gaps and the proposed owner

| # | Gap | Live impact | Proposed owner module | First test |
|---|---|---|---|---|
| 1 | Fix rounds: the reviewer loop decides `fix_round_same_branch` but nothing executes it, and the doctor's grind is off (`HIVE_DOCTOR_REMEDIATE=0`) | a request_changes row waits for a person | `hive/cp/live_reviewer.py`: register an executor for `ACT_FIX_ROUND` that submits a fix job on `same_branch(head)` (the doctor's `grind_spec` shape) | a request_changes decision with rounds left submits ONE fix job on the delivered branch, never `-rN` |
| 2 | Dead-letter remediation (`handle_dead_letter_queue`, `DLQ_APPLY=1`) | ~1 row / 10 min removed or refused | **PORTED 2026-11-08**: `hive/cp/disposition.py` `dead_letter_remediation` + `live_registry` `resubmit_dead_letter` / `remove_dead_letter` / `dlq_needs_review` | an exhausted retry budget re-tags for a human, never resubmits; a protected owner's row is never touched |
| 3 | S6 review overreach, S15 over-limit children, S18 clobbered branch | S6: 884 waiting escalations / 3 h | `hive/cp/reviewer.py` (S6, S15) and `hive/cp/disposition.py` (S18) | S15: extra children cancelled, parent untouched |
| 4 | Lost-work continuations (S7, `doctor_autonomy` not pushed) | rows wait for the operator with a preserved workspace | `hive/cp/disposition.py` `unpushed_head` rule + a same-branch redo executor | a not-pushed row gets one redo on its own branch (HCP-03 shape) |
| 5 | Claimed `triage:` jobs and playbook actions (`process_triage_job`, restart allowlist) | 2 claims / 6 h; cluster scan creates them | `hive/cp/class_remedy.py` (cluster -> remedy) and `hive/cp/live_deployer.py` (restart allowlist) | a cluster of 3 failed rows of one kind gets a remedy, not a triage job |

Also found while measuring: the LLM supervisor (row 20) fails every pass on a
truncated listing (1000 of ~3,600 rows) and so never completes; it is shadow-only
and a retirement candidate, not a migration target.

## Safe switch-off order

Each step needs its loop live (true today for all seven) and one clean day of
`/v1/cp/decisions` for the rule named. Set the variable in the doctor's unit or
env file and restart the container; unset it to roll back.

| Step | Switch | Turns off | Precondition |
|---|---|---|---|
| 1 | `HIVE_DOCTOR_REVIEW_DISPATCH=off` | first-review dispatch | reviewer loop live (**done** live) |
| 2 | `HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH=0` | mirror prefetch | remediation off (true live) |
| 3 | `HIVE_DOCTOR_SCENARIOS_OFF=S12` | S12 cancels | disposition `close_with_evidence` live |
| 4 | `HIVE_DOCTOR_SCENARIOS_OFF=S12,S5,S10` | S5 and S10 escalations | reviewer `head_match` and verifier live |
| 5 | `HIVE_DOCTOR_SWEEP_MERGED_SETTLE=0` | merged settle (only matters if remediation is ever turned back on) | disposition live |
| 6 | (module deleted 2026-11-11) | the failing shadow supervisor | done |
| 7 | `HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS=0` | legacy adoption | gap 1 closed |
| 8 | `HIVE_DOCTOR_SCENARIOS=0` | the whole catalog | gaps 3 and 4 closed |
| 9 | `DLQ_APPLY=0` | dead-letter actions | gap 2 closed |
| 10 | stop `zc-doctor` | everything else | `hive.cp.retirement.parity_report` shows `retirement_allowed: true` |

The new switches live in `hive/workers/doctor_retire.py` and are documented in
`docs/ENVIRONMENT.md`. Only hooks a live loop covers get one; a doctor-only
function is not switchable there, and `HIVE_DOCTOR_SCENARIOS_OFF` ignores every
id outside S5, S10 and S12 (shown in `hooks.scenarios_ignored`).

## The `doctor --status` report

The doctor's activity record (`metadata.doctor_activity` on its heartbeat,
served by `GET /v1/hive/status`) has a `hooks` section:

```json
"hooks": {
  "installed": 19,
  "ran": {"handle_dead_letter_queue": {"n": 38, "at": 1794084788.7}},
  "never_ran": ["Runner._adopt"],
  "skipped": {"prefetch_review_mirrors": 4},
  "disabled": {"prefetch_review_mirrors": "HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH"},
  "scenarios_off": ["S12"],
  "scenarios_ignored": ["S6"]
}
```

`ran` counts every call of an instrumented hook since the process started,
`skipped` every pass a kill switch skipped, `disabled` the switches set now.

## HCP-03: continuations on the same branch

The legacy doctor cut a `<branch>-rN` sibling for every lost-work and stale-base
continuation. It now runs them on the row's own branch
(`hive.cp.reviewer.same_branch`), the rule the reviewer loop already follows:

* lost work (never pushed): redo on the same branch, from what the host holds;
* stale base: refresh in place by merging the target into the branch, never a
  force-push; a branch carrying another line's history cannot be fixed that
  way and goes to the operator (`stale_base_foreign_history`);
* an existing sibling row (`x-r2`) is continued on `x-r2`, never on `x-r3`;
* the doctor's fix rounds (`grind_spec`) were already in place.

`HIVE_DOCTOR_SIBLING_BRANCHES=1` restores the old naming (rollback only).
`hive/workers/upstream_monitor.py` builds its own `-rN` head for upstream
rework and is outside the doctor; it is a follow-up.

## Knob inventory

Every `HIVE_DOCTOR_*` and `RETENTION_*` name in `hive/`, the module that reads
it and its compiled-in default (blank: no literal default, or read through a
helper). Generated from the source at this branch's head. The status of a knob
is the status of its module's function above; the doctor-wide switches that
gate whole halves are `HIVE_DOCTOR_REMEDIATE`, `HIVE_DOCTOR_SCENARIOS`,
`HIVE_DOCTOR_AUTHOR_GAP`, `HIVE_DOCTOR_STATUS`,
`HIVE_DOCTOR_REVIEW_DISPATCH` and the four HCP switches.

| knob | read in | default |
|---|---|---|
| `HIVE_DOCTOR_ADAPTIVE_TICK` | doctor.py | `"1"` |
| `HIVE_DOCTOR_ADOPT_DRY_RUN` | doctor.py | `"0"` |
| `HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS` | doctor.py | `"1"` |
| `HIVE_DOCTOR_ANNOTATE_REPORTS` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_AUTHOR_GAP` | doctor_author_gap.py, doctor_proactive.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_ADOPT` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_CODEX` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_DAILY_MAX` | doctor_author_gap.py | `12` |
| `HIVE_DOCTOR_AUTHOR_GAP_DISPATCH` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_DRY_RUN` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_GRACE_MIN` | doctor_author_gap.py | `30.0` |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_AGE_HOURS` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_ATTEMPTS` | doctor_author_gap.py | `3` |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_OPEN` | doctor_author_gap.py | `4` |
| `HIVE_DOCTOR_AUTHOR_GAP_NO_FIXER_HOURS` | doctor_author_gap.py | `2.0` |
| `HIVE_DOCTOR_AUTHOR_GAP_NO_PROGRESS_HOURS` | doctor_author_gap.py | `12.0` |
| `HIVE_DOCTOR_AUTHOR_GAP_OPEN_TTL_HOURS` | doctor_author_gap.py | `6.0` |
| `HIVE_DOCTOR_AUTHOR_GAP_SETTLE_VERIFY` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTHOR_GAP_SUPERSEDE` | doctor_author_gap.py |  |
| `HIVE_DOCTOR_AUTONOMY_CONTINUATION_MAX` | doctor_autonomy.py | `2` |
| `HIVE_DOCTOR_AUTONOMY_MAX_PER_SWEEP` | doctor_autonomy.py | `3` |
| `HIVE_DOCTOR_BACKEND_KV_CAP` | doctor_elastic.py | `"0.9"` |
| `HIVE_DOCTOR_BACKEND_RUNNING_CAP` | doctor_elastic.py |  |
| `HIVE_DOCTOR_BACKLOG_EXCLUDE_REPORTS` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_BOARD_SNAPSHOT` | doctor.py | `"1"` |
| `HIVE_DOCTOR_BREAKER_CREDIT_RECHECK_SEC` | route_breaker.py | `6 * 3600.0` |
| `HIVE_DOCTOR_BREAKER_FAILURES` | route_breaker.py | `3` |
| `HIVE_DOCTOR_BREAKER_OPEN_SEC` | route_breaker.py | `900.0` |
| `HIVE_DOCTOR_BREAKER_PROBE_SEC` | route_breaker.py | `600.0` |
| `HIVE_DOCTOR_BREAKER_QUOTA_BASE_SEC` | route_breaker.py | `900.0` |
| `HIVE_DOCTOR_BREAKER_QUOTA_MAX_SEC` | route_breaker.py | `6 * 3600.0` |
| `HIVE_DOCTOR_BREAKER_RATE_LIMIT_SEC` | route_breaker.py | `120.0` |
| `HIVE_DOCTOR_BREAKER_WINDOW_SEC` | route_breaker.py | `600.0` |
| `HIVE_DOCTOR_CLOSURE_BACKOFF_SEC` | doctor_closure.py | `600.0` |
| `HIVE_DOCTOR_CLOSURE_COOLDOWN_AFTER` | doctor_closure.py | `3` |
| `HIVE_DOCTOR_CLOSURE_COOLDOWN_SEC` | doctor_closure.py | `6 * 3600.0` |
| `HIVE_DOCTOR_CLOSURE_EXTRA_FAMILY_ATTEMPTS` | doctor_closure.py | `3` |
| `HIVE_DOCTOR_CLOSURE_LADDER_ADVANCE` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_CLOSURE_MAX_ATTEMPTS` | doctor_closure.py | `6` |
| `HIVE_DOCTOR_CLOSURE_MAX_BACKOFF_SEC` | doctor_closure.py | `7200.0` |
| `HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP` | doctor_closure.py | `3` |
| `HIVE_DOCTOR_CLOSURE_REVIEW_TIMEOUT_SEC` | doctor_closure.py | `4 * 3600.0` |
| `HIVE_DOCTOR_CODEX_REVIEW` | doctor_status.py |  |
| `HIVE_DOCTOR_CONTINUATION_MAX_PER_SWEEP` | doctor_remediation.py | `"3"` |
| `HIVE_DOCTOR_CONTINUATION_MAX_ROUNDS` | doctor_remediation.py |  |
| `HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR` | doctor_remediation.py | `6` |
| `HIVE_DOCTOR_COOLDOWN_DIR` | doctor_remediation.py |  |
| `HIVE_DOCTOR_ELASTIC` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_FIX_CEIL` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_FIX_PER` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_REVIEW_CEIL` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_REVIEW_PER` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_ROUTE_CEIL` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_ROUTE_PER` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_SUBMIT_CEIL` | doctor_elastic.py |  |
| `HIVE_DOCTOR_ELASTIC_SUBMIT_PER` | doctor_elastic.py |  |
| `HIVE_DOCTOR_EVAL_SKIP` | doctor.py, doctor_idle.py |  |
| `HIVE_DOCTOR_EVAL_SKIP_TIMER_FLOOR_SEC` | doctor_idle.py | `30.0` |
| `HIVE_DOCTOR_EVAL_SKIP_TTL_SEC` | doctor_idle.py | `300.0` |
| `HIVE_DOCTOR_FIXED_INFRA_RETRY` | doctor_remediation.py | `"1"` |
| `HIVE_DOCTOR_GIT_CACHE` | doctor.py |  |
| `HIVE_DOCTOR_GIT_FETCH_INTERVAL` | doctor_head_match.py | `"120"` |
| `HIVE_DOCTOR_GIT_FETCH_RETRY_DELAY` | doctor_head_match.py | `"2.0"` |
| `HIVE_DOCTOR_GIT_FETCH_WORKERS` | doctor_head_match.py | `"4"` |
| `HIVE_DOCTOR_GRIND_DIFF_BUDGET` | doctor_remediation.py | `400` |
| `HIVE_DOCTOR_GRIND_MAX_ROUNDS` | doctor_remediation.py | `GRIND_MAX_ROUNDS_DEFAULT` |
| `HIVE_DOCTOR_GRIND_MAX_SPEND_USD` | doctor_remediation.py | `GRIND_MAX_SPEND_DEFAULT` |
| `HIVE_DOCTOR_HEAD_MATCH_DRY_RUN` | doctor.py |  |
| `HIVE_DOCTOR_HEAD_MATCH_MAX` | doctor.py | `25, minimum=0` |
| `HIVE_DOCTOR_HEARTBEAT_TOPIC_SEC` | doctor_autonomy.py | `300` |
| `HIVE_DOCTOR_INFRA_ENOSPC_MIN_FREE_GB` | doctor_remediation.py | `"20"` |
| `HIVE_DOCTOR_INTEGRATION_TARGETS` | doctor_remediation.py |  |
| `HIVE_DOCTOR_KERNEL_RELEASE_BRANCHES` | doctor_remediation.py |  |
| `HIVE_DOCTOR_LABELS_WHEN_DISABLED` | doctor.py, doctor_closure.py |  |
| `HIVE_DOCTOR_LANE_B_BRANCH_FAMILIES` | doctor_decline_paths.py | `"0"` |
| `HIVE_DOCTOR_MERGE_PASS_AGENT` | doctor_closure.py | `"merge-pass"` |
| `HIVE_DOCTOR_MERGE_PASS_BLOCKS` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_MERGE_PASS_HEARTBEAT_MAX_AGE_SEC` | doctor_closure.py | `600.0` |
| `HIVE_DOCTOR_MODEL_CAPS` | doctor_elastic.py | `_DEFAULT_CAPS` |
| `HIVE_DOCTOR_MODEL_METRICS` | doctor_elastic.py | `_DEFAULT_METRICS` |
| `HIVE_DOCTOR_NO_STRONG_REVIEWER_PARK_HOURS` | doctor_closure.py | `6.0` |
| `HIVE_DOCTOR_OBSOLETE_EMPTY_MAX_REQUEUES` | doctor_remediation.py | `2` |
| `HIVE_DOCTOR_OBSOLETE_MAX_PER_SWEEP` | doctor_remediation.py | `10` |
| `HIVE_DOCTOR_OWNED_REVIEW` | doctor.py | `"1"` |
| `HIVE_DOCTOR_PROACTIVE` | doctor_disk.py, doctor_proactive.py |  |
| `HIVE_DOCTOR_PROACTIVE_DRY_RUN` | doctor_disk.py, doctor_proactive.py |  |
| `HIVE_DOCTOR_PROACTIVE_EXCLUDE_REPOS` | doctor_proactive.py | `r"riskyeats"` |
| `HIVE_DOCTOR_PROACTIVE_HARDWARE_RE` | doctor_proactive.py |  |
| `HIVE_DOCTOR_PROACTIVE_MAX_BLOCKED_RETRIES` | doctor_proactive.py | `2` |
| `HIVE_DOCTOR_PROACTIVE_MAX_REFRESH_BONUS` | doctor_proactive.py | `1` |
| `HIVE_DOCTOR_PROACTIVE_MAX_REVIEW_BONUS` | doctor_proactive.py | `2` |
| `HIVE_DOCTOR_PROACTIVE_MAX_VERIFY` | doctor_proactive.py | `2` |
| `HIVE_DOCTOR_PROVIDER_QUOTA_MEMORY_SEC` | doctor_remediation.py | `5 * 3600` |
| `HIVE_DOCTOR_REAP` | doctor_disk.py |  |
| `HIVE_DOCTOR_REAP_ESCALATE_TTL_SEC` | doctor_disk.py | `6 * 3600.0` |
| `HIVE_DOCTOR_REAP_EXCLUDE_HOSTS` | doctor_disk.py | `"studio,argos"` |
| `HIVE_DOCTOR_REAP_HARD_PCT` | doctor_disk.py | `92.0` |
| `HIVE_DOCTOR_REAP_MAX_ATTEMPTS` | doctor_disk.py | `2` |
| `HIVE_DOCTOR_REAP_MAX_PER_SWEEP` | doctor_disk.py | `2` |
| `HIVE_DOCTOR_REAP_PCT` | doctor_disk.py | `85.0` |
| `HIVE_DOCTOR_REAP_RECENT_SEC` | doctor_disk.py | `1800.0` |
| `HIVE_DOCTOR_REAP_REQUEST_SEC` | doctor_disk.py | `1800.0` |
| `HIVE_DOCTOR_REAP_STALE_SEC` | doctor_disk.py | `300.0` |
| `HIVE_DOCTOR_REMEDIATE` | core/triage_view.py, doctor.py, doctor_autonomy.py, doctor_closure.py, doctor_remediation.py, doctor_retire.py | `"1"` |
| `HIVE_DOCTOR_REMEDIATE_DRY_RUN` | doctor_remediation.py | `os.environ.get("DRY_RUN", "0")` |
| `HIVE_DOCTOR_REMEDIATE_ESCALATE_TTL` | doctor_remediation.py | `str(7 * 86400)` |
| `HIVE_DOCTOR_REMEDIATE_MAX_ATTEMPTS` | doctor_remediation.py | `"2"` |
| `HIVE_DOCTOR_REMEDIATE_MAX_PER_SWEEP` | doctor_remediation.py | `"10"` |
| `HIVE_DOCTOR_REMEDIATE_TTL` | doctor_remediation.py | `str(30 * 86400)` |
| `HIVE_DOCTOR_REVIEW_ATTEMPT_ROUTES` | doctor_review.py | `3` |
| `HIVE_DOCTOR_REVIEW_ATTEMPT_WALL_SEC` | doctor_review.py | `1500.0` |
| `HIVE_DOCTOR_REVIEW_CHUNKED` | doctor_review.py | `"1"` |
| `HIVE_DOCTOR_REVIEW_CHUNK_MAX_GROUPS` | doctor_review.py | `8` |
| `HIVE_DOCTOR_REVIEW_DAILY_USD` | doctor_review.py | `5.0` |
| `HIVE_DOCTOR_REVIEW_DIFF_CAP_BYTES` | doctor_review.py | `120_000` |
| `HIVE_DOCTOR_REVIEW_DISPATCH` | doctor.py |  |
| `HIVE_DOCTOR_REVIEW_HARD_CAP_BYTES` | doctor_review.py | `600_000` |
| `HIVE_DOCTOR_REVIEW_MAX_CONCURRENT` | doctor_review.py | `3` |
| `HIVE_DOCTOR_REVIEW_MAX_FILES` | doctor_review.py | `200` |
| `HIVE_DOCTOR_REVIEW_MAX_GROUPS` | doctor_review.py | `3` |
| `HIVE_DOCTOR_REVIEW_MINIMAX_QUOTA_TTL_SEC` | doctor_review.py | `300.0` |
| `HIVE_DOCTOR_REVIEW_PROBE_SWEEP` | doctor_review.py | `"1"` |
| `HIVE_DOCTOR_REVIEW_PROBE_TTL_SEC` | doctor_review.py | `24 * 3600.0` |
| `HIVE_DOCTOR_REVIEW_QUEUE_MAX` | doctor_review.py | `32` |
| `HIVE_DOCTOR_REVIEW_REARM_MAX` | doctor.py | `2, minimum=0` |
| `HIVE_DOCTOR_REVIEW_ROUTE_MAX_CONCURRENT` | doctor_review.py | `2` |
| `HIVE_DOCTOR_REVIEW_SUBMIT_MAX` | doctor.py | `3, minimum=0` |
| `HIVE_DOCTOR_REVIEW_TRUNC_CHUNK` | doctor_review.py | `"1"` |
| `HIVE_DOCTOR_REVIEW_TRUNC_MIN_CAP_BYTES` | doctor_review.py | `8000` |
| `HIVE_DOCTOR_SCENARIOS` | doctor.py, doctor_scenarios.py |  |
| `HIVE_DOCTOR_SCENARIOS_DRY_RUN` | doctor.py, doctor_scenarios.py |  |
| `HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP` | doctor.py, doctor_scenarios.py |  |
| `HIVE_DOCTOR_SCENARIOS_OFF` | doctor.py, doctor_retire.py |  |
| `HIVE_DOCTOR_SETTLE_FAILED_REPORTS` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_SETTLE_FAILED_REVIEW_JOBS` | doctor_remediation.py | `"1"` |
| `HIVE_DOCTOR_SETTLE_MERGED_MAX_PER_SWEEP` | doctor_remediation.py | `"10"` |
| `HIVE_DOCTOR_SETTLE_RECORDED_VERIFY` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_SIBLING_BRANCHES` | doctor_autonomy.py, doctor_remediation.py |  |
| `HIVE_DOCTOR_SLO_ALARM_INTERVAL_SEC` | doctor_closure.py | `1800.0` |
| `HIVE_DOCTOR_SLO_MAX_AGE_HOURS` | doctor_author_gap.py, doctor_closure.py | `4.0` |
| `HIVE_DOCTOR_SLO_MAX_ROWS` | doctor_closure.py | `20` |
| `HIVE_DOCTOR_SLO_NEEDS_HUMAN` | doctor_closure.py | `"1"` |
| `HIVE_DOCTOR_STALE_BASE_MAX_BEHIND` | doctor_autonomy.py | `200` |
| `HIVE_DOCTOR_STALE_BASE_MAX_FOREIGN` | doctor_autonomy.py | `20` |
| `HIVE_DOCTOR_STATUS` | doctor.py, doctor_status.py | `"1"` |
| `HIVE_DOCTOR_STATUS_BUSY_SEC` | doctor_status.py | `"5"` |
| `HIVE_DOCTOR_SWEEP_MAX_SEC` | doctor_autonomy.py | `900` |
| `HIVE_DOCTOR_SWEEP_MERGED_SETTLE` | doctor_retire.py |  |
| `HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH` | doctor_retire.py |  |
| `HIVE_DOCTOR_SWEEP_SILENT_SEC` | doctor.py, doctor_autonomy.py | `300` |
| `HIVE_DOCTOR_TICK_MAX_SEC` | doctor.py | `"120"` |
| `HIVE_DOCTOR_TICK_MIN_SEC` | doctor.py | `"15"` |
| `HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS` | doctor_closure.py | `6.0` |
| `HIVE_DOCTOR_UNAVAILABLE_SLO_GRACE_SEC` | doctor_closure.py | `2 * 3600.0` |
| `HIVE_DOCTOR_UPSTREAM_PR_REPOS` | doctor_closure.py | `"zeroclaw"` |
| `HIVE_DOCTOR_UTIL_WINDOW_SEC` | doctor_idle.py | `900.0` |
| `HIVE_DOCTOR_VERDICT_DESCENDANT` | doctor.py |  |
| `HIVE_DOCTOR_VERIFY_MAX_PER_HOUR` | doctor_remediation.py | `6` |
| `HIVE_DOCTOR_VERIFY_MAX_PER_SWEEP` | doctor_remediation.py | `3` |
| `HIVE_DOCTOR_WATCHDOG_INTERVAL_SEC` | doctor_autonomy.py | `30` |
| `RETENTION_DEAD_TTL_SEC` | doctor.py, retention.py | `"3600"` |
| `RETENTION_DRY_RUN` | doctor.py | `"0"` |
| `RETENTION_MAX_DEAD` | doctor.py, retention.py | `10, minimum=0` |
| `RETENTION_SWEEP_INTERVAL` | doctor.py | `"600"` |
| `RETENTION_TRIAGE_TTL_SEC` | doctor.py, retention.py | `"600"` |

165 names (the 16 `HIVE_DOCTOR_SUPERVISOR*` knobs left with the module, 2026-11-11).

## Doctor port 2026-11-11 (rows 8, 9, 12, 18, 23, 29, 30, 31)

Branches on ARGONAS, each reviewed `approve` by `muse-spark-1.3-contributor`
(zoder structured review, `--scope branch --base origin/deploy/integrate-20261017`):

| branch | rows | what |
|---|---|---|
| `feat/cp-doctor-port-scenarios-20261111` | 8, 9, 23 | S7 redo made runnable, S6 ref parity, orphan-failure stage |
| `feat/cp-class-remedy-safe-20261111` | 18 | class remedies bounded and lane-B free |
| `feat/cp-doctor-port-decline-resubmit-20261111` | 31, this page | the sanitized resubmit (rebased `hv/lt-doc-sanitized-resubmit-20261111`) and its executor wiring |

### Row 8 / scenarios

S6, S15 and S18 already had loop rules (2026-11-07). This pass checked them
against the doctor and fixed what differed:

* **S6** (`hive/cp/reviewer.py` `review_overreach_decision`): the child's own
  ref must START with `review/` and not be the author branch (the doctor's
  `_pushed_to_own_review_ref`). The substring test skipped a push onto an
  author branch like `hv/review/x`. The pushed head is the verified
  `remote_sha` first (the doctor's `_child_head`). It stays one `ask_human`
  question with the three options (ratify / revert / superseded).
* **S15** (`reviewer.extra_review_children` -> `live_reviewer.cancel_review_child`):
  parity confirmed (keep the oldest two, cancel the rest, parent untouched).
  `cancel_review_child` is on `HIVE_CP_LIVE_ACTIONS_REVIEWER` since 11-11.
* **S18** (`disposition.clobbered_branch_decision`): the doctor decided
  `requeue` but its executor never wired S18 (`requeue not wired` ->
  `NoOpAction`), so it never acted. Restoring a ref is a git write: it stays one
  question. A loop that executes it would be a new handler, not a port.
* **S7 / row 23** (`disposition.unpushed_head_decision` ->
  `live_continuations.redo_same_branch`): the redo was decided but **could not
  run live**. (1) Its handler read only a `bus_job_rows` mapping. The
  production client (`HttpBusClient`) has no such attribute, and the tick's
  snapshot is a list. Every live redo would have refused `no_jobs_snapshot`.
  The children are now read through `list_jobs`
  (`GET /v1/jobs?parent_job_id=`), with the snapshot as the fallback in either
  shape. (2) The brief told the worker to verify the branch "is still at" the
  lost head, a commit the git host never had (live `01a1b7c4`: `9f4ec6f7`
  only in `/home/ncz/hive-workspaces/...`, the remote at `b2afd4b2`). It now
  starts from the recorded remote tip and carries the original task verbatim
  (the doctor's `lost_work_brief`). It waits while another live job works the
  same branch (the doctor's "a newer row is redoing it"), and it is never
  decided for a row whose head already landed or that a newer open row of the
  branch carries (the doctor superseded or waited; 51 live work rows carried
  unpushed commits on 11-11). (3) The `pushed` fact
  follows the doctor's `doctor_closure.not_pushed` (`remote_verified` false
  without `pushed` true). Review/verify/triage reports and closed rows are
  never redone.
* S4 (arbitration) and S11 (hermetic-fix continuation) stay with a person: S4
  needs a model arbiter, which the loops never run automatically (the reviewer
  convergence cap asks the owner). S11 needs an author brief someone must
  judge.

### Row 9: orphan failures

`hive/cp/orphan_failures.py` `orphan_failure_decision`, run by
`runner._orphan_failure_entry` inside `decide_disposition`. The population is
the doctor's: bus status `failed`, no parent, not a report, not owner-protected,
never lane B. It covers the engine's `terminal` park once the v2 table matched
nothing, and a requeue rule's `not requeued (not_stuck:failed)` (in the 24 h
before this pass: 1,486 `route_unproductive` and 95 daemon-fault decisions on 166
rows). The same `loop_outcome.classify` / `decide` table, offline:

| class | decision |
|---|---|
| killed_by_signal, clone_failed, author_failed, timeout, crash (<2 retries) | `resubmit_orphan_failure`: bus requeue off the failed host, no budget override |
| reviewer_unavailable | `wait` until `loop_outcome.requeue_backoff_sec`, then resubmit |
| exhausted_request_changes, nothing_to_commit, empty_diff, any class at the cap, local-only commits | leave: `orphan_failure:<class>:leave`, parked for the human retry |
| approved_unmerged | leave: the merge train owns it |
| unknown | leave: the doctor's blind "default" resubmit is deliberately not ported |

Bounds: the bus `retry_count`/`max_retries` budget, `HIVE_CP_ORPHAN_PER_TICK`
(default 2), and the executor's allow-list, cooldown, lane-B gate and hourly
budget. The operator's 2026-11-05 item-15 rule kept `requeue_elsewhere` off
failed rows. This is a separate action, so allow-listing it is that decision.

### Row 18: class remedies

`hive/cp/class_remedy.py` is safe to switch on. Lane B is dropped at detection.
A re-offer remedy runs at most `HIVE_CP_CLASS_REMEDY_PER_CLASS_HOUR` (1) times
per class per hour, for at most `HIVE_CP_CLASS_REMEDY_ROWS_PER_REMEDY` (5) rows.
At most `HIVE_CP_CLASS_REMEDY_CLASSES_PER_TICK` (5) classes run per tick. An
escalation's hold is released once the class drains (`escalate_cleared`), and
every remedy records `executes_live`. Only the re-offers execute, as
`requeue_elsewhere` through the disposition executor. The other rungs are
records for the owning loop.

### Row 31: decline paths

The cp triage loop runs `doctor.process_triage_job` live, which reaches
`_handle_decline_job`. The rebased sanitizer (`resubmit_fields_for`) was
never called: the executor copied the dead row's `claimed_by`, `retry_count`,
`failure_reason` ... into the fresh JobCreate. It is now wired:
`_resubmit_job_once(..., drop=)` pops every key the sanitizer names None, and
a corrected field wins over a drop.

### Row 12 parity: `doctor_remediation`

| doctor rule | cp equivalent | status |
|---|---|---|
| HOST_PINNED (clear the pin) | `disposition.decide` PIN_UNSATISFIABLE -> `convert_pin_to_requirement` | partial: decided, no registered executor (the placer's, outside this pass) |
| daemon_cancel_unconfirmed | `disposition.daemon_fault_evidence` -> WORKER_DAEMON_FAULT -> `requeue_elsewhere` | ported |
| EMPTY_DELIVERY | `decide` EMPTY_DELIVERY; `closure_sweep.close_empty_diff_parent` | ported |
| WAITING_REVIEW | `decide` AWAITING_REVIEW / REVIEWER_UNAVAILABLE; reviewer `head_match` | ported |
| REVIEW_JOB, `_settle_finished_child` | `review_timers.report_outcome` -> `close_with_evidence` | ported |
| MERGED_ALREADY (`settle_merged_sweep`) | `runner.triage_class` SUPERSEDED_BY_MERGED -> `close_with_evidence` | ported |
| `fixed_infra_cause` ENOSPC (disk freed) | v2 R8 (`ENOSPC`/`disk full` -> requeue on another host) | ported |
| INFRA_RETRIES (budget spent, infra proven) | v2 R2/R6/R8 release within budget; `dead_letter_decision` | retired (p2): an override of the submitter's retry budget is the submitter's decision; past the budget the orphan stage asks the question with the infra evidence and the dead-letter rule re-tags (never re-run on the submitter's behalf) |
| `classify_obsolete` / `settle_obsolete_delivery` | `disposition.superseded_evidence` (`content_landed`, p2); `closure_sweep._superseded_entry` / `close_superseded_on_branch` | ported (p2): the content proof (`merge-tree` + `diff --quiet`, the doctor's hard guard) decides alone; `git cherry` is not on the port and was only a pre-check of the same fact |
| `_settle_failed_review` | `review_timers.report_outcome`; reviewer reroute | partial (the needs_human branch is the reviewer question) |
| OBSOLETE_EMPTY (WIP-only delivery) | lifecycle `empty_delivery_wip`, owned by `author_gap` (live 11-11) | partial, left with a reason (p2): the proof needs commit subjects the row and the merge port do not expose (row 14) |
| `continue_one` / grind, `grind_spec`, `fix_brief`, fixer ladder | `continuation_sweep.decide` / `apply_continuation` (imports `dr.continue_one`) | reused by import |
| verify request/read/stale/retarget | inside `continue_one`; native `live_verifier`, `verify_ledger`, `live_mergetrain.retarget` | reused by import + ported |
| provider quota memory | inside `continue_one`; `routes.apply_signal` for review routes | reused by import |
| MAX_AUTO_REMEDIATIONS | `failure_classes.MAX_ATTEMPTS`, decision-logic retry cap | ported |
| UNRESOLVABLE_REF (composite baseline) | none needed for cp-submitted reviews (S13 above) | retired (p2): no cp path writes a composite `baseline_sha`; a legacy review child that dies on one is a dead review the reviewer loop resubmits |
| MISSING_BRANCH (field repair from the registry) | `decide` BRANCH_NOT_FOUND -> rerun elsewhere, then ask; v2 R1 | left: a brief repair is the submitter's |
| STRANDED_WIP (push the preserved workspace) | `redo_same_branch` re-authors from the remote tip; `lost_work_superseded` closes what a newer row landed (row 23) | retired (p2): a loop never pushes from a worker workspace |
| UNAVAILABLE_MODEL (pin a healthy route) | `route_unproductive` / `provider_failed` `avoid_models` (`HIVE_CP_LIVE_ROUTE_CHANGE`) | retired (p2): pinning one healthy route is the reviewer/placer route choice over the durable breakers (row 34); avoidance is the ported half |

### Row 30 parity: `doctor_rules.classify_row` and `doctor_models`

| doctor class | cp equivalent | status |
|---|---|---|
| NEVER_ACT_MARKERS | `dlq_sweep`, `protection_violation_decision`, `dead_letter_decision`, `doctor_decline_paths.never_reviewed_row` (runner screen) | ported |
| `loop:approved` | `decide` APPROVED_UNMERGED -> merge | ported |
| `loop:reviewer_unavailable` | REVIEWER_UNAVAILABLE -> wait, then ask; transient retry | ported |
| `loop:author_failed` | orphan-failure stage (failed rows); v2 table | ported (this pass) |
| `loop:timeout` / `loop:crash` | LOOP_TIMEOUT / LOOP_CRASH -> rerun elsewhere; orphan stage for failed rows | ported |
| `loop:exhausted` | FIX_EXHAUSTED -> other family / split / ask | ported |
| `loop:nothing_to_commit` | EMPTY_DELIVERY, ROUTE_UNPRODUCTIVE; orphan leave | ported |
| `loop:unknown`, `residue:unknown` | Triage.UNKNOWN -> wait, then ask; `decision_logic` judge on questions | ported |
| `empty_result` | EVIDENCE_MISSING -> review or close | ported |
| `retryable_transport` | v2 R2/R4/R6/R8; CLONE_FAILED rerun | ported |
| `residue:no_action` | SUPERSEDED / SUPERSEDED_BY_MERGED close | ported |
| `doctor_models.default_rungs` | `decision_logic.judge_routes` (imports `doctor_models` for base_url / key env) | reused by import |
| `doctor_models.ModelChain` (slot-aware chain) | none: the loops make no model call except the decision-logic judge | obsolete |

### Env to enable (nothing here was changed on PYTHIA)

| switch | effect | default |
|---|---|---|
| add `resubmit_orphan_failure` to `HIVE_CP_LIVE_ACTIONS` | row 9 resubmits execute | inert |
| `HIVE_CP_ORPHAN_PER_TICK` | resubmits per tick | 2 |
| `HIVE_CP_ORPHAN_FAILURES=0` | the stage off (the `terminal` park back) | on |
| `HIVE_CLASS_REMEDY_MODE=dry_run`, then `live` | row 18 | off |
| `HIVE_CP_CLASS_REMEDY_PER_CLASS_HOUR`, `_ROWS_PER_REMEDY`, `_CLASSES_PER_TICK` | the row-18 bounds | 1, 5, 5 |
| `redo_same_branch` (already on `HIVE_CP_LIVE_ACTIONS`), `HIVE_CP_LIVE_REDO=0` | S7 redo; kill switch | on |
| add `resubmit_sanitized_dead_letter` to `HIVE_CP_LIVE_ACTIONS_DLQ_SWEEP` (or `_DISPOSITION`) | row 31 p2: the one sanitized resubmit executes | inert |
| `HIVE_CP_SUPERSEDED_FROM_PORT=1` | row 14 p2: the content proof is read on the merge port with the unmerged check | off |
| `close_with_evidence` on `HIVE_CP_LIVE_ACTIONS_DISPOSITION` | rows 14 and 23 p2: the content-landed and lost-work closes execute | on |
| `HIVE_CLASS_REMEDY_MODE=live` | row 18: the class re-offers (as `requeue_elsewhere`) | off |

## Doctor port 2026-11-11 (p2): rows 8, 12, 14, 18, 23, 30, 31, 36

Branch `hv/cp-port-p2-remediation-20261111` on ARGONAS. Method per row: a
characterisation test pinning the doctor's decision on realistic rows (its own
commit), the loop decision importing the doctor's pure helpers where they
exist, a live handler registered in `hive/cp/live_registry.py` that refuses
lane B and anything the doctor refused, off by default. The decision
commits and tests per row are in the tables above; the one finding worth a
line here: `clio` is named as lane B in the operator's brief but is in neither
`disposition.LANE_B_REPOS` nor `bus_client.excluded_repos`; nothing here
changed that list (an operator decision, not a port).

## Doctor port 2026-11-11, pass 3 (rows 9, 10, 24, 25, 33, 34: the pool executors)

Branch `hv/cp-port-p3-pool-executors-20261111`. Method per row: a
characterisation test pinning the doctor's decision on rows shaped like the
live bus answers (committed first), the loop decision reusing the doctor's
pure helpers by import, a live handler in `hive/cp/live_registry.py` with the
lane-B guard, off by default. Nothing here changes a default or a host.

| row | decide | handler (loop / action) | reuses | enable |
|---|---|---|---|---|
| 24 | `hive/cp/disk_pressure.py` `decide` over `doctor_disk.host_view(agents)` of the tick's `GET /v1/agents`; the episode from the executor's own `decisions` rows | `pool_manager` / `request_reap`, `drain_host` (+ `ask_human`, tier `needs_approval`) -> `POST /v1/admin/hosts/<host>/maintenance` | `doctor_disk.host_view`, its thresholds (`REAP_PCT` 85, `HARD_PCT` 92, `RECENT_SEC`, `REQUEST_EVERY_SEC`, `MAX_ATTEMPTS` 2, `MAX_PER_SWEEP` 2, `ESCALATE_TTL_SEC` 6 h, `EXCLUDE_HOSTS`) and `DiskPass._escalation_reason` | `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=request_reap,drain_host`; the runner's env needs `HIVE_BUS_ADMIN_TOKEN` when the bus has one (sent on that route only) |
| 25 | `pool.PoolManager._slot_decisions` (unchanged rule; `job_id` `host:<name>`; `restore_ledger` reads the applied target back) | `pool_manager` / `set_slot_target` -> `pool_host_ledger.slot_target` / `slot_reason` / `slot_decided_at` (`hive/cp/live_pool.py`), served by `GET /v1/cp/capacity[/<host>]` | `pool.slot_target`; `doctor_elastic.scaled` pinned by test as the doctor's rule | `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=set_slot_target` |
| 34 | `routes.half_open_breakers` + `route_circuit(half_open=)` in `decide_reviewer` | none (a breaker is a pick-time fact) | `route_breaker.HALF_OPEN_PROBE_SEC` | always on with the reviewer loop |
| 33 | none to add | the owners already registered (`deployer/restart_service`, `dlq_sweep/remove_dead_letter`, `disposition/close_with_evidence`); `dispatch_codex_fix` has none on purpose | `gates.DESTRUCTIVE_ACTIONS` | n/a |
| 10 | `hive/cp/pin_conversion.py` `decision` over the tick's queued rows and `worker_hosts(agents)`, emitted by `decide_placer` | `placer` / `convert_pin_to_requirement` (also registered for `disposition`) -> `POST /v1/admin/cp/pins/convert` on exactly that row | the bus's `placer_bus.apply_pin_conversion` / `placer.pin_to_requirement` (the control plane's conversion helper); the doctor's predicate and `STALE_QUEUE_SEC` (900) | `HIVE_CP_LIVE_ACTIONS_PLACER=convert_pin_to_requirement` |
| 9 | `orphan_failures.orphan_failure_decision(live_kinds=)` with `live_worker_kinds(agents)`; the resubmit becomes a named leave when the row's `eligible_kinds` have no online worker | unchanged (`resubmit_orphan_failure`) | `loop_outcome.decide`; `kinds_claimable` pinned equal to the doctor's `_kinds_claimable` | unchanged (`HIVE_CP_LIVE_ACTIONS` carries `resubmit_orphan_failure`) |

Decision keys added to the matrix: `pool_manager:disk_pressure:request_reap`,
`pool_manager:disk_pressure_escalated:drain_host`,
`pool_manager:disk_pressure_escalated:ask_human`,
`pool_manager:disk_pressure_recovered:wait`,
`placer:host_pin_unsatisfiable:convert_pin_to_requirement`,
`disposition:host_pin_unsatisfiable:convert_pin_to_requirement`.
`BusClient` grew `request_host_maintenance` and `convert_pin`;
`action_coverage.APPLIED_IN_TICK` lost `set_slot_target` (it has a handler).

### Env to enable, pass 3 (nothing here was changed on PYTHIA)

| switch | effect | default |
|---|---|---|
| `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=request_reap,drain_host` | row 24 reap / drain requests execute | inert |
| `HIVE_CP_DISK_PRESSURE=0` | row 24 stage off | on |
| `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=set_slot_target` | row 25 slot targets written to the ledger the fleet reads | inert |
| `HIVE_CP_LIVE_ACTIONS_PLACER=convert_pin_to_requirement` | row 10 pin conversions execute | inert |
| `HIVE_CP_PIN_CONVERSION=0`, `HIVE_CP_PIN_STALE_QUEUE_SEC` | row 10 stage off; the stale-queue window | on; 900 |
| `HIVE_DOCTOR_BREAKER_PROBE_SEC` | row 34 half-open window (the doctor's knob, reused) | 600 |

