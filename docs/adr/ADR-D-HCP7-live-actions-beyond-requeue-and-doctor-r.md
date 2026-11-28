# ADR-D-HCP7: Live actions beyond requeue, and retiring the legacy doctor

**Status:** Proposed
**Date:** 2026-11-07
**Decision owner:** operator
**Backlog source:** supplied backlog text (see "Could not verify" — the file
`refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md` is not in this repo,
so items are named by text, not id)
**Evidence base:** this repository at `8a39485c` (base
`deploy/integrate-20261017`); every `file:line` below was checked against it.

---

## 1. DECISION NEEDED

The control plane can already run one bus action unattended — putting a stuck
job back in the queue (`requeue_elsewhere`) — and we must decide which further
actions it may take alone, and when the old `zc-doctor` service may be switched
off. We must decide now because `close_with_evidence` is already written as a
handler and one environment-variable edit would make it live, while
`mark_superseded` has no handler at all. If we do nothing, the legacy doctor
keeps running beside the new loops deciding the same rows, and the parity that
would let us retire it is never measured or recorded.

## 2. CONTEXT (verified evidence)

### 2.1 What can act live today

- Live execution is gated per loop: `loop_control.mode = live`, an actor URN,
  and the action in that loop's allow-list. Default allow-list is
  `requeue_elsewhere` only — `hive/cp/bus_client.py:40`; per-loop parsing at
  `hive/cp/bus_client.py:123-151` (`HIVE_CP_LIVE_ACTIONS_<LOOP>`; other loops
  inherit nothing).
- Gates, applied in order: `hive/cp/live_executor.py:20-45`; budget gate at
  `hive/cp/live_executor.py:199-202`.
- Registered handlers, complete list: `disposition/requeue_elsewhere`
  (`hive/cp/live_registry.py:146`), `disposition/close_with_evidence`
  (`:171`), `reviewer/submit_review` + `reviewer/reroute_review`
  (`hive/cp/live_reviewer.py:129-130`), `verifier/submit_verification`
  (`hive/cp/live_verifier.py:315`), `placer/offer`
  (`hive/cp/live_placer.py:93`), `deployer/deploy`
  (`hive/cp/live_deployer.py:116`), `merge_train/merge`
  (`hive/cp/live_mergetrain.py:610`).
- `close_with_evidence` is registered but NOT live: it is not in the default
  allow-list, and it refuses without merge proof
  (`hive/cp/live_registry.py:159-160`).
- `mark_superseded` is NOT implementable today: it is a constant
  (`hive/cp/disposition.py:147`), a doc comment
  (`docs/astra/evidence/INBOX.md:328`) and a plan line
  (`docs/astra/evidence/PRODUCTION-PLAN.md:8`), with no handler, no
  registration, and no entry in either ladder
  (`hive/cp/class_remedy.py:117-134`). The inventory agrees: "Decisions exist;
  comprehensive live settlement/cancellation still missing"
  (`docs/astra/DOCTOR-ACTION-INVENTORY.md:14`).

### 2.2 "Cannot be undone" is operationally true, structurally false

- Both actions are ordinary admin writes. `close_with_evidence` posts to
  `/v1/admin/jobs/reclassify` (`hive/cp/bus_client.py:284-290`), which requires
  `fields.closure_evidence.merged_into` for `done`
  (`hive/bus/routers/admin.py:843-846`) and allows `done` only from
  `needs-review`/`failed` (`:216`, `:846`).
- `done` is not in `RECLASSIFY_DONE_FROM`, so a silently-closed row can be moved
  back to `needs-review` with the same admin endpoint. `requeue_elsewhere` is
  likewise reversible (reclassify accepts `queued`).
- The real irreversibility is attention, not state: a closed row stops being
  counted and the archived result history is the only record. That is the cost
  this ADR prices.

### 2.3 The retirement gate

- `hive/cp/retirement.py:16-51` is read-only and fails closed:
  `retirement_allowed` needs `enabled`, `complete`, a snapshot under 120s old
  (`:24`), no gaps, and no empty-id row (`:50`).
- Coverage counts an action when a handler EXISTS, not when it is enabled:
  `hive/cp/retirement.py:39-42`. So a `close_with_evidence` decision counts as
  covered even though the default allow-list would refuse it. The gate is a
  handler-existence check, not an execution check.
- Nothing in the repository schedules the gate or records its history. It
  appears only in `hive/cp/retirement.py`, `tests/cp/test_retirement_20261106.py`,
  and the inventory. The inventory's stop procedure stops `zc-doctor` after
  repeated sweeps across quiet and busy periods
  (`docs/astra/DOCTOR-ACTION-INVENTORY.md:34-49`); no code produces that record.

### 2.4 Knob count today

Constants under `hive/cp/` (`bus_client.py:36-39`, `live_executor.py:108`,
`live_mergetrain.py:77`, `live_verifier.py:47`, `pool.py:63-69`,
`runner.py:116-119,152,167,170,317,1044`, `store.py:57-63`, `deploy_facts.py:22`,
`class_remedy.py:27`, `deployer.py:48`, `merge_lanes.py:52`, `merge_train.py:49`,
`placer.py:417`, `reviewer.py:61`): live-action safety 5; loop modes 7;
per-loop policy 8; storage/housekeeping 5; deployer 8; misc 2 — **35 total**.
No test enforces a knob count today.

### 2.5 Could not verify

- `refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md` and its ids are
  not in this repository. `HCP-15` is referenced nowhere in the repo: I cannot
  confirm what it is, what "soaks clean" means, or that it gates this decision.
- "12 or fewer knobs": no authoritative definition of "knob" exists; the 35
  above is my own reading of those constants.
- "1 per hour": `actions_per_hour` is per-LOOP (`hive/cp/lifecycle.py:89`,
  `hive/cp/loops.py:198-263`, set via `PUT /v1/cp/loops/{loop}`,
  `hive/bus/routers/loops.py:20-41`). A per-action cap does not exist, so "1/h
  for close_with_evidence" cannot be expressed today.
- The doctor's live row counts, its report-only state, and any 7-day history:
  fleet data, not in this repository.
- Any forge issue naming D-HCP7: none referenced; this job is barred from forge
  actions.

## 3. OPTIONS

**A — Do nothing** (keep `requeue_elsewhere`, never retire the doctor).
Benefit: zero new blast radius. Cost: two remediators forever, parity work never
finishes. Risk: low, but keeps the double-decision risk the inventory flags
(`DOCTOR-ACTION-INVENTORY.md:14-26`). Reversibility: total.

**B — Wait for HCP-15, then enable `close_with_evidence` (RECOMMENDED).**
Benefit: one narrowly double-guarded action (`live_registry.py:159-160`, bus
`admin.py:843-846`) that fixes a named production complaint — merge-train
fast-forwards leaving rows in needs-review (`live_registry.py:152-153`).
Cost: one env edit plus a budget choice; a new unattended close path to watch.
Risk: medium; a wrong close is stickily unnoticed, but at a low cap it is
visible in the decision log before it is a pattern. Reversibility: high — drop
it from the allow-list or set the loop to `dry_run` (next tick).

**C — Enable both actions now.** Benefit: closes two stuck-row classes at once.
Cost: `mark_superseded` does not exist; writing it is production code this
decision does not cover. Risk: high — enabling an unimplemented action yields
`action_not_executable` refusals on every attempt
(`live_executor.py:20-24`): noise, no benefit. Reversibility: high but empty.
Rejected.

**D — Delete the doctor as soon as the gate is enabled.** Benefit: fastest end
to double decision. Cost: the gate needs only ONE fresh snapshot
(`retirement.py:24`), not a week. Risk: high — one quiet tick proves nothing,
and the inventory asks for repeated quiet and busy sweeps
(`DOCTOR-ACTION-INVENTORY.md:34-49`). Reversibility: medium — config and state
are preserved, but unmeasured history is not recoverable.

**E — Cut knobs now.** Benefit: smaller surface. Cost/risk: this job is Docs
only; every knob found is read by code, so deletion is a production change.
Reversibility: high. Deferred to the enforcement test.

## 4. RECOMMENDATION

**Take Option B**, in the plan's order, and do not delete the legacy doctor
until the parity gate has a recorded 7-day history. Reasoning: (1)
`close_with_evidence` is the only backlog action that is implemented,
registered, and double-guarded, so it is the cheapest real widening; (2) a low
cap plus the existing cooldown (`hive/cp/bus_client.py:154`) keeps the failure
mode small and visible; (3) `mark_superseded` cannot be enabled because no
handler exists, so the backlog text overstates what is available; (4) the
doctor cannot be retired on a single `parity_report`, because the gate is
point-in-time and nothing records it.

**Strongest argument against:** the recommendation leans on "1 per hour" as the
safety cap, but `actions_per_hour` is per-loop, not per-action — setting it to 1
also throttles the working `requeue_elsewhere`. The operator must either accept a
slower requeue path or accept a higher cap for both actions, and neither is what
the backlog text describes.

## 5. IMPLEMENTATION PLAN

0. **Resolve backlog ids.** Read `BACKLOG-FROM-FABLE-20261107.md` from its own
   branch and record the real ids for `close_with_evidence`, `mark_superseded`,
   `HCP-15`, `retirement.parity_report`, and the knob item.
1. **Define "knob" and add the test** that reads `hive/cp/` constants and
   asserts the target (12) — pinned at today's 35 first and lowered step by
   step, never silently passing.
2. **Record the gate over time.** A scheduled job that runs
   `hive.cp.retirement.parity_report` once per shift against the legacy
   report-only sweep and the new loops' decisions, writing to durable storage.
   The gate itself needs no change (`hive/cp/retirement.py:1-6`).
3. **Wait for HCP-15 to soak clean** — unverified here (2.5); the operator
   confirms.
4. **Enable `close_with_evidence`** by adding it to `HIVE_CP_LIVE_ACTIONS`
   beside `requeue_elsewhere` (`hive/cp/bus_client.py:40-42`, `:123-151`), with
   `HIVE_CP_ACTOR_URN` set (`:114-116`) and `HIVE_CP_LIVE_EXCLUDE_REPOS` at its
   default (lane B excluded regardless, `:48`, `:162-183`).
5. **Choose the rate** (Open Question 2): a loop budget of 1, a higher shared
   budget, or new per-action budget code.
6. **Watch 7 days.** Success per action: row leaves needs-review; closure
   carries `closure_evidence.merged_into` matching the lane target; no other row
   closes; nothing repeats inside the cooldown. Abort on any wrong close.
7. **Delete legacy doctor modules only when** the recorded history shows, over
   7 consecutive days, 100% of actionable rows decided by the new loops with
   `retirement_allowed` true on every fresh complete snapshot — and after
   fixing the 2.3 coverage gap (count enabled, not merely registered, handlers).
   The orchestrator performs deletion, preserving config and durable state for
   rollback (`DOCTOR-ACTION-INVENTORY.md:46-49`).

**Tests:** extend `tests/cp/test_retirement_20261106.py` with a case proving a
registered-but-not-allowed handler does not count as covered (2.3); add the
knob-count test (step 1); add a per-action budget test once step 5 is decided.
Handler guards for `close_with_evidence` are already covered.

**Rollout:** one loop (`disposition`), allow-list change only, one clean window
before widening. **Rollback:** remove the action from `HIVE_CP_LIVE_ACTIONS`
and restart the runner, or set the loop to `dry_run` — immediate, no deploy
(`hive/cp/loops.py:231-242`). The legacy doctor is never stopped by this ADR.

## 6. OPEN QUESTIONS

1. What is HCP-15, and what counts as "soaks clean"? Undefined in this repo.
2. Per-action budget, or is a per-loop budget acceptable? Per-action is new
   production code and a new decision.
3. Which variables count toward "12 or fewer knobs" — do `HIVE_LOOP_<X>_MODE`
   and the deployer settings count?
4. Should `retirement.parity_report` count only ENABLED handlers (2.3)?
5. Where does the 7-day history live, and who reads it before deletion?
6. Who writes the `mark_superseded` handler, and is it in this programme?

## 7. STATUS

Proposed — awaiting operator decision.
