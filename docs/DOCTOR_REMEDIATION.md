# Doctor remediation (2026-10-31)

*Operator rule 2026-10-31: "the doctor has to review everything in the triage
queue, that is the point of the doctor. it needs to actually fix jobs to alter
the fields to make them run correctly and get completed jobs reviewed if the
auto reviewer is busy."*

The doctor used to classify a stuck row and report it. This module makes it
**fix** the row: classify the cause, change the FIELDS that made it unrunnable,
and re-enter the row through the existing admin reclassify path. Every change is
recorded with its before/after values and a reason.

The bus checks pending review preflight and unavailable-facts retries before
scheduled terminal re-probes. `HIVE_REVIEW_REPROBE_MAX_PER_TICK` defaults to
8. Set it to 0 on the bus to pause background probing and retries. Initial
synchronous preflight still runs. Within the tick limit,
`HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK` caps catch-up for previously
unscheduled terminal gates at 2 by default. Set it to 0 to pause that catch-up.

## Review round 2 (2026-10-31) — what changed and why

A structured review by a different model family (muse-spark-1.3-contributor)
raised six findings against the first attempt. Each was checked against the
source, each was real, and each now has a regression test in
`test_doctor_remediation_20261031.py` (the `test_r2_*` family) that fails on
`f557f7c` and passes with the fix:

- **A health probe that raises is not health.** `model_problem` called the
  probe bare, so an exception escaped `classify`. It now reads a raising probe
  as an unusable route, the same way `healthy_alternative` does.
- **`max_cost_tier` is a ceiling.** `healthy_alternative` ranked a route whose
  `cost_class` could not be read *below* every known class, so it could be
  chosen above the ceiling. A route that cannot be proven under the ceiling is
  never chosen.
- **No head is not the head `"none"`.** `delivered_head` stringified `None`
  into the truthy string `"none"`, so a row with no delivered commit satisfied
  every `if delivered_head(...)` guard. Missing (and the JSON placeholder
  spellings) now read as no head.
- **A marker is not its own clock.** `_marked_within(now=None)` compared the
  marker against its own stamp, so the age was always zero and every marker
  read as fresh forever. `now=None` means the real clock; only the age of the
  stamp is judged.
- **A head-only fix must not look already applied.** `_fields_unchanged`
  skipped `result.head_sha` when the row had no head, so a fix whose *only*
  change is the head read as a no-op after a crash between the field write and
  the status move.
- **A future stamp is not a recent fix.** `recent_audit` accepted any stamp
  ahead of the clock, so a clock-skewed stamp blocked the row's own fix
  indefinitely. Only `0 <= age < within` counts.

Two further gaps found while verifying those findings are fixed in the same
round: the sweep's `health` probe never reached `classify` (so a capped route
was invisible to the classifier), and the doctor's call site now passes the
real reviewer roster and its own route-health view.

### Invariants

The module never approves, merges, deletes a branch or rewrites a review
verdict; it only changes fields through the admin reclassify path, records
before/after plus a reason on every change, acts at most `MAX_AUTO_REMEDIATIONS`
times per row before escalating `doctor.needs_review_stuck`, caps each sweep,
excludes lane B entirely, is idempotent across sweeps and restarts via the
durable per-(row, cause, head) marker, and honours `HIVE_DOCTOR_REMEDIATE=0`
and the dry-run switch.

## Review round 5 (2026-10-31) — one key for the head sha

A continuation review found one remaining inconsistency in the plan's change
dictionary: the head was written under `result.head_sha` while the rest of the
mapping used bare row field names (`baseline`, `verify_baseline`), and the
executor (`doctor._remediate_apply_fields`, which posts `fields: {name: after}`
to the admin reclassify path) cannot tell a holder qualifier from a field name.
One change
dict carried two dialects, and `_fields_unchanged` special-cased the qualified
spelling rather than fixing it.

The plan's `changes` mapping is now keyed **only** by row field name — the same
name the worker writes and `delivered_head` reads. The holder qualifier
(`result.<key>`) stays where it belongs: on `Cause.fields`, which is how the
classifier says which holder it read a bad value from. The reader resolves a
bare key to the job column when the row keeps that field there and to the
result otherwise, so writer and reader cannot disagree about where a head went.

Regression tests: `test_r5_*` in `test_doctor_remediation_20261031.py` (all
three fail on `0d1d402` and pass with this change).

## Review round 6 (2026-10-31) — a field present on both holders

Round 5's reader resolved a bare key by asking "is it on the job dict?", which
made the job column win for every field the row keeps there. That is wrong for
the fields this module writes: `plan_for` documents `changes` as
`{field: {before, after}}` **on the row's own result**, and the executor writes
them there. A row that was fixed once can still carry a stale copy of the same
name on its column (the legacy shape keeps `baseline` there), so the reader
compared the plan's target against the stale copy and reported an already-fixed
row as unfixed.

The resolution now follows where the executor writes: a bare key reads the
result when the result holds it, the job column otherwise. That keeps the
column path for `base_branch`/`head_branch` intact.

Regression test: `test_r6_a_result_owned_field_beats_a_stale_job_column_copy`
(fails on `901f2e3`). Two further `test_r6_*` cases are pinning tests that pass
on both trees — they guard the fix against over-correction in either direction.

A reported "duplicate `head_sha` key" in `plan_for` was **disproved**: the cause
loop iterates `BASELINE_FIELDS`, which does not contain `head_sha`, so the key
cannot collide. `test_r6_the_head_key_can_never_collide_with_a_cause_field`
pins that invariant.

## Review round 8 (2026-10-31) — the patch now actually lands

Round 8 again repeated the disproved claims (the `head_sha` container, the
`_fields_unchanged` ordering, `_REPLAY_OK_STATUS`, `_MODEL_CALL_LEDGER`,
`doctor_rules` exports, the `loop_outcome` import) — all re-verified against
source and all still false, with the existing pins holding. Chasing the one
substantive sentence ("verify the executor's expected change-dict key format
by checking the admin reclassify path") did surface a **real** defect one
layer below the review's claim:

`POST /v1/admin/jobs/reclassify` accepted only `job_ids`/`status`/`reason`/
`override_*`. The doctor's executor (`doctor._remediate_apply_fields`) posts
`fields: {name: after}`, and pydantic ignores unknown keys — so the route
returned `200 ok`, moved the status, and **dropped the field patch**. The
doctor reported a repair, the row kept its broken `baseline`/`head_sha`, and
the next sweep classified the same cause again until the attempt cap escalated
a row the doctor believed it had fixed. Every remediation test passed because
the suite's `apply_fields` was a fake in-process callable that never crossed
the wire.

`ReclassifyRequest.fields` is now accepted and merged into the row's `result`
on the non-queued path — a merge, not a replace, so the evidence the doctor did
not touch (error text, commits, review contract) survives. A row going back to
`queued` still archives and clears its result (FB51); writing fields there would
be discarded, so the merge is deliberately confined to the in-place path.

Regressions: `test_reclassify_fields_20261031.py` — the field write, in-place
overwrite of a bad value, merge preservation, and a full plan→executor→route→
reader round trip (all four fail on `a7b71dd`); the no-`fields` and requeue
cases are pinning tests that pass both.

Two review findings on the first cut were real and are fixed here:

- **Lost update.** The merge read `result`, then wrote it back unconditionally.
  A concurrent writer that replaced the payload between the two steps lost its
  write. The merge is now ONE conditional UPDATE whose WHERE also pins
  `result IS <the value read>`, so a lost race misses and is reported in
  `skipped_conflict` rather than clobbering the other write.
- **Non-object results were discarded.** A `result` that is valid JSON but not
  an object (a legacy bare string or list) was reset to `{}` and replaced. It is
  now preserved under `previous_result`: a repair never destroys evidence it
  cannot merge into.

## Review round 9

Nine of the claims repeat what rounds 7-8 already disproved (and the round-9
wording now argues itself into the opposite of the truth: it says `result IS ?`
fails on a bound NULL and asks for `= ?`. `IS` matches NULL, `=` does not --
switching would break exactly the empty-result rows the finding was worried
about). Verified again against sqlite and pinned.

One finding was real: a patch field literally named `previous_result` could
claim the preservation slot and destroy the value that key exists to hold. The
merge now refuses that key, so the slot can only ever carry the row's own
preserved payload.

## Review round 10 (r6 branch, 2026-10-31) — the hand-over, the raw payload, the full pin

A structured review by muse-spark-1.3-contributor (a different model family)
returned `request_changes` against r5 with three findings. Each was checked
against the source first; the regression tests are the `test_r6_*` family in
`test_doctor_remediation_r6_20261031.py` (fixtures reuse the r5 row shapes).

- **HIGH — the review hand-over dropped `result.*` changes. REAL, FIXED.**
  `remediate_one` built the row it passes to `advance_review` from
  `{... if not k.startswith("result.")}`, while `plan_for(WAITING_REVIEW)`
  writes exactly one such field: `result.review_state`, the block
  `review_queue.review_state` consumes. The field write landed on the row, but
  the row the doctor then announced to the review queue carried no state, so
  the queued review had nothing to adopt. The hand-over now carries every
  planned `after` value. `test_r6_high_*` fails on the r5 base and passes here.
- **MEDIUM — an invalid-JSON result was discarded. REAL, FIXED (on the row).**
  The bus already preserved a non-object payload on the column
  (`_merge_field_patch` parks it under `previous_result`), but on the ROW every
  reader in this module returned `{}`: the preserved text was invisible to
  classification, to `_fields_unchanged` and to the hand-over, and the next
  patch had nothing to re-write it from. `result_dict` now keeps the raw text
  under `raw` (the key `doctor._job_result_dict` and the loop finaliser already
  use) for a string that does not decode, and `json.dumps` of a non-string,
  non-object value. A dict result and an empty/null one are unchanged.
  `test_r6_medium_*` fail on the r5 base and pass here.
- **MEDIUM — host-pin handling triggers on any overlap. REAL, FIXED.**
  `host_pin_fields` returned a pin on `any(h in failed for h in hosts)`. The
  bus refuses only the hosts that failed the row
  (`hive/bus/routers/jobs.py:_claimant_allowed`), so with `eligible_hosts =
  [cerberus, tydeus]` and only `cerberus` failed the row is still offered to
  `tydeus`: clearing that pin widened a deliberate pin for no reason. The rule
  is now `all(...)` — a pin is cleared only when EVERY eligible host has
  failed. The single-host fixture (the observed shape) still classifies exactly
  as before, and the new `test_r6_overlap_pin_is_disproved_*` tests pin both
  sides so a regression back to `any` fails.

### Second reviewer run — dispositions

A panel of a different family (MiniMax-M3.1-Flash, nemotron-3-ultra) reviewed
the branch at `8185c70`. Two findings were raised against this work and one
against a file that the merge from `deploy/integrate-20261017` brought in:

- **HIGH — "nested `result.*` changes passed to `apply_fields`. DISPROVED.**
  The hand-over sample and the executor's payload are two different dicts:
  `apply_fields` receives `plan.changes` (`doctor._remediate_apply_fields`
  flattens `{name: after}` from it) and the `result` merge only builds the
  sample handed to `advance_review`. No `result.`-qualified key exists in
  `plan.changes` — `plan_for` writes the bare key, as the r5 round pinned —
  and the new `test_r6_the_executor_never_sees_a_nested_result_change` proves
  the executor's payload stays top-level.
- **LOW — the test module's docstring said no code changed for the host pin.
  REAL (documentation only), FIXED.** The r6 branch does change `any` -> `all`
  (r5 shipped `any`). The docstring now says so, and the pinning tests cover
  both directions.
- The remaining findings name `scripts/mutation_lite_fb63.py` and
  `test_mutation_killers_20261031.py`, which arrive from the integrate merge
  and are outside this task's scope: not changed here.

### Third reviewer run — the qualified key

MiniMax-M3.1-Flash read the comment "the plan writes `result.review_state`"
as a literal key and asked for the hand-over to nest it. Verified against the
source: the production plan key is BARE (`plan_for` returns
`{"review_state": ...}`; a `result.<key>` key is never emitted, as the r5 round
pinned) so no qualified key could ever have reached the merge. The comment was
the crude part and now says "the result field `review_state`".

Defensively, the hand-over now goes through `_handover_result`, which unpacks
a `result.<key>` key into the result if one is ever produced — the payload can
never carry a literal `"result.review_state"` key. Two tests cover it: the
production bare-key path read through `review_queue.review_state`, and a
qualified plan key unpacked into the holder (both fail without the helper).

## Review round 11 (r7, 2026-10-31) — findings against r6

muse-spark-1.3-contributor reviewed r6. Each finding was checked against the
source first; the tests are in `test_doctor_remediation_r7_20261031.py`.

- **HIGH — `healthy_alternative` does not catch probe exceptions. DISPROVED.**
  The probe call is already wrapped (`except Exception: continue`). Pinned by
  `test_r7_disproved_healthy_alternative_treats_a_raising_probe_as_unhealthy`
  and `test_r7_disproved_a_raising_probe_does_not_crash_the_sweep`.
- **HIGH — the INFRA_RETRIES requeue lacks the override. DISPROVED for the
  plan.** The plan sets `override=True` with a non-empty `override_reason`, the
  doctor's executor posts `override_max_retries`/`override_reason`, and the live
  admin route requeues a spent `needs-review`/`failed`/`dead-letter` row with
  that body (`TestInfraOverrideAgainstTheRealRoute`). Verifying it found a
  **real** defect one layer down: the route answers `200` when it REFUSES a row
  (`skipped_retry_budget`, `skipped_conflict`, ...), and `remediate_one` judged
  success on the HTTP code alone, so a refused requeue was recorded as applied
  and spent an attempt. It now reads the per-row lists
  (`test_r7_real_a_200_that_refused_the_requeue_is_not_recorded_as_applied`).
- **HIGH — MISSING_BRANCH keeps a valid-but-missing head branch. REAL, FIXED.**
  Only the base branch was probed. The head branch is now probed too: a head
  absent on the remote is pushed from the preserved workspace HEAD before the
  requeue, and with no workspace (or an unreadable probe) the row is not
  requeued (`test_r7_real_a_missing_head_branch_*`,
  `test_r7_real_a_failed_workspace_push_does_not_requeue`,
  `test_r7_real_an_unreadable_head_probe_is_not_proof_the_head_exists`).
- **MEDIUM — inconsistent case normalization of `capped_routes`. DISPROVED.**
  Every consumer lower-cases both sides before comparing; the spelling never
  changes the cause or the chosen route
  (`test_r7_disproved_capped_route_spelling_does_not_change_the_fix`).
- **INFO — `is_composite` broader than its comment. REAL, FIXED.** It accepted
  any 36-hex value with a letter (and rejected an all-digit composite). It now
  checks the real shape: 36 hex characters, the `head_sha[:28]` prefix and the
  workspace-uuid tail when the caller names them, and never a value the
  repository resolves (`test_r7_real_is_composite_*`).
- **Earlier: absolute workspace path in the fixture.** The fixture still
  carried `/var/tmp/...`; it now uses a `{workspace_root}` placeholder that the
  test helper roots at `tmp_path` (`test_fixture_paths_are_portable`, tightened).

## Closing self-review (2026-10-31)

- **REAL, FIXED — the field patch ran before the workspace push.** A plan that
  pushes (stranded WIP, or a head branch missing on the remote) records
  `workspace_pushed: True`. That patch was written before the push, so a
  rejected push, or a missing rescuer, left the claim on the row, and every
  later sweep read the row as `already_fixed`: never pushed, never moved. The
  push now runs first and nothing is written unless it succeeds
  (`test_close_*` in `test_doctor_remediation_r7_20261031.py`).
- `remediate_one` now lower-cases `capped_routes` at both call sites
  (behaviour-neutral: the consumers already lower-cased).
- Not wired in production yet: `doctor.run_remediation_sweep` passes no
  `default_branch`, `branch_exists`, `ref_exists`, `resolve_ref` or
  `rescue_workspace`. With them unset, MISSING_BRANCH ends `no_provable_fix`,
  STRANDED_WIP and missing-head repairs end `FAILED no_workspace_rescuer`
  (nothing written), and the composite check is shape-only.

## Review round 12 (2026-11-01) — the sweep is finally CALLED, and a first live sweep works

The remediation module and `doctor.run_remediation_sweep` shipped to PYTHIA on
2026-10-31, but nothing ever called the sweep. The doctor's main loop ran the
DLQ scan, the needs-review sweep, the orphan-failure sweep and the
unclaimable-queued sweep and never the one that fixes rows: the live log showed
`needs-review report-only` lines and zero `remediation` lines, so the doctor
still only reported the backlog it was built to drain. The loop's per-interval
body is now the function `doctor.doctor_loop_body(last)` (extracted from `main`
so the order is testable, and so the next un-called sweep is a failing test
rather than a live discovery), and it runs the remediation sweep once per
`NEEDS_REVIEW_SCAN_INTERVAL`, after `run_needs_review_sweep` (whose
classification it reads) and inside its own `try/except` that logs
`remediation sweep error: ...` and never kills the loop. Its summary is logged
as `remediation sweep: <summary>`, the same shape as its siblings; the startup
line now says `remediation enabled|disabled dry_run=... max_per_sweep=...
max_attempts_per_row=...` so an operator can tell from the first log line
whether the doctor will fix and whether that is only a preview. The kill switch
(`HIVE_DOCTOR_REMEDIATE=0`) and the dry-run flag are honoured where they always
were — inside `run_remediation_sweep` — and `MAX_REMEDIATIONS_PER_SWEEP` still
caps a pass. Three defects that would have stopped or poisoned a first live
sweep are fixed with it: the durable-state guard now precedes the bus listing (a
refused sweep no longer reads the board first), an unreadable/empty reviewer
roster is a refused sweep instead of "no route serves any model" (which, with a
missing roster file, is every row), and the `remediation:` key prefix now has a
`COUNTER_TTLS` window — without one the store pruned those keys at the longest
configured window, so a per-head "already fixed" marker never aged on its own
clock. The doctor's `STATE` is a file at `DOCTOR_STATE_PATH` (default
`$XDG_STATE_HOME`/`$HOME/.local/state/hive-doctor/state.json`); the container
mounts `/srv/agent-bus`, which is the BUS's database path, not the doctor's
state path, so the deployment must set `DOCTOR_STATE_PATH` inside that writable
mount for the sweep to run at all — otherwise every pass refuses with
`remediation refused: durable state unavailable`. Regressions:
`test_doctor_remediation_wiring_20261101.py` and the `remediation` TTL pin in
`test_doctor_remediation_20261031.py`; all fail on the base.

## Continuation rounds (2026-11-01) — request_changes → continuation → re-review

The orchestrator used to run this loop by hand: a cross-family review asked for
changes, someone wrote a continuation job carrying the findings, and the
continuation's head went back to the review queue. The doctor now runs it
(`doctor_remediation.continuation_sweep`, called from `run_remediation_sweep`
after the field-fix sweep, summary under `continuations`). Conflicts and
merged-tree failures are **not** handled here; they belong to the merge-pass
tool (fleet-ops). Only the review-driven path lives in this module.

**Who qualifies.** A `needs-review` WORK row (not `review:`/`triage:`, not
lane B, with a `head_branch`) whose BEST non-author review of the current tip
is `request_changes` with located findings, and whose lineage has had fewer
than `CONTINUATION_MAX_ROUNDS` (2, `HIVE_DOCTOR_CONTINUATION_MAX_ROUNDS`)
automatic rounds. The reviews are the row's `review:` children
(`_needs_review_child_review_jobs`). A review counts only if:

* it is not refused as overreach;
* its verdict reads as approve or request_changes (`review_verdict.child_verdict`, else
  the `review_evidence.reviewers` verdicts);
* its reviewer family differs from the author's (an unknown author family proves
  nothing and counts nothing);
* its head is the row's delivered tip, or a **verdict-only descendant** of it proven
  on disk (`classify_review_head` → `doctor_head_match.VERDICT_ONLY`; the live
  2026-11-01 shape where the reviewer reports the commit adding its verdict
  artifact). An unproven descendant is not the tip.

Any approve of the tip outranks every request_changes. Among the request_changes
reviews with located findings, the most severe finding wins, then the most
findings, then the newest. A finding is *located* when it names a place: a
`location` string, a `location` object (`path`/`file` + `line`) or top-level
`file`/`path` + `line`. It also needs a title or a body. Findings are read from
`result.findings`, `verdict`/`reviewer`/`review_evidence` and their per-reviewer
entries (an approving reviewer's notes are skipped), the loop log's last
iteration and a JSON `tail`/`stdout`.

**The job.** One continuation per row and tip:

* the same `kind`, `repo` and `project`;
* `base_branch` = the row's `head_branch`, `head_branch` = `<slug>-rN`. The slug
  loses a previous `-rN` only when the row is itself a continuation;
* `parent_job_id` = the WORK row. A review row is refused by `continuation_spec`,
  so the never-review-a-review guard stands;
* submitted as the doctor (`submit_job_spec`);
* `idempotency_key` = `doctor-continuation:<root>:r<N>:<tip12>`.

The brief names the round, the base branch and tip, and the new branch. It then
quotes every located finding of the best review verbatim (severity, location,
title, body) and ends with the standing instruction (`CONTINUATION_INSTRUCTION`):
*verify every finding against source first; failing test first when it holds;
pinning test and a note when it does not; never change correct code to satisfy
a disproved claim; push your final HEAD and confirm with git ls-remote.*

**Model ladder.**

* **Round 1:** the author's own model (same family as the author), refused if
  that family requested changes.
* **Round 2:** the strongest hard-lane route, meaning roster routes with a
  positive `hard_lane_priority`, ordered by `review_queue._bulk_key(..., LANE_HARD)`.
  The route's family must not have requested changes on the tip and must not be
  forbidden. Today that is `codex-worker` (`gpt-6-luna`, openai). The job gets
  `eligible_kinds: ["codex"]` and `max_concurrency: 1`, like a Codex review, and
  its cost tier is raised to the route's class.
* **No model:** when no model qualifies (for example an openai reviewer in round
  2), the row escalates.

**Bounds.**

* The marker `remediation:continuation:<row>:<tip12>:r<N>` is written after a
  successful submit. A row with a marker for its tip at any round is a no-op, so
  the original row does not mint round 2 while its round-1 continuation is in
  review.
* The lineage `{root, round}` is recorded on the new job id, and the per-root
  round count is durable, so a continuation whose idempotency key the bus dropped
  still counts its rounds.
* After two rounds, or with no ladder model, the doctor escalates ONCE per root
  through `doctor.needs_review_stuck` (`_remediate_escalate`) and stops.
* At most `CONTINUATION_MAX_PER_SWEEP` (3, `HIVE_DOCTOR_CONTINUATION_MAX_PER_SWEEP`)
  new continuations per sweep, oldest first. The rest are `deferred`.
* A failed submit writes no marker and is retried next sweep. The idempotency
  key keeps the bus from minting a duplicate.
* `HIVE_DOCTOR_REMEDIATE=0` stops the pass before any read.
* A dry run (`HIVE_DOCTOR_REMEDIATE_DRY_RUN`, or the doctor-wide `DRY_RUN`)
  submits, marks and escalates nothing and lists `would_submit`.

Regressions: `test_doctor_continuation_rounds_20261101.py` (fixture
`tests/fixtures/doctor_continuation_rows.json`, plus the `waiting_review` row
of `doctor_remediation_rows.json` and the live `work_root` of
`doctor_review_chain_rows.json`); all fail on the base.

Not verified: the operator's routing note
`~/.claude/rules/coding-slot-routing-20261031.md` was not available. The round-2
"stronger hard-lane model" is taken from `hive/core/reviewer-roster.json`
(`hard_lane_priority`) and `docs/REVIEW_QUEUE.md`, not from that note. The
Codex gate (plan usage, cooldown, online worker) is not consulted at submit
time: the job waits for a codex worker to claim it.

### The continuation pass fails closed (2026-11-01, DeepSeek HIGH)

This pass makes the doctor CREATE jobs by itself, and a remediation runaway
earlier the same day built a ten-deep review chain. The round number came from
`rounds_spent` = max(the row's own lineage, the per-root counter). The own
lineage is known only from the durable `_lineage_key(<job id>)` record
(`MARK_TTL_SEC`) or a `doctor-continuation:` idempotency key. With both gone it
fell back to `(own id, 0)`, so the row became round 1 again on the author's
family and started a new chain (the regression reproduced
`hv/...-r1` → `hv/...-r1-r1`). If the per-root counter is lost too, that repeats
forever. Three guards now stand in front of every submit. Each one works on
its own.

1. **`lineage_unknown`: a lost continuation is refused, not restarted.** When
   neither the lineage record nor a well-formed key exists,
   `continuation_evidence` looks for continuation markers that do not depend on
   either. The markers are: a `doctor-continuation:` key prefix; the brief's
   `Continuation round N of M for work job` line (or the standing instruction)
   in `description`/`brief`/`prompt`/`task` on the row or its result; a `-rN`
   head branch; a parent the store shows the doctor continued (a lineage,
   rounds or continuation marker); or, through `_chain_job`, a parent chain
   where a work row's `head_branch` is this row's `base_branch` or carries a
   marker itself. When any marker is present, the doctor creates nothing. The
   outcome is `refused` with `lineage_unknown`, and the doctor logs one WARNING
   and escalates once through `doctor.needs_review_stuck`. The escalation
   repeats at most once per `ESCALATE_TTL_SEC`
   (`remediation:continuation_lineage_unknown:<id>`). Repeat refusals are
   logged at DEBUG. A dry run escalates nothing. If the parent chain can't be
   read, the result is `refused`/`lineage_lookup_failed`: nothing is created
   or escalated, and the next sweep reads the chain again. A genuinely new root
   with no marker anywhere still gets round 1. A parent whose head is not this
   row's base, and which the doctor never continued, does not count as a
   marker.
2. **A global hourly brake.** At most `HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR`
   (default 6) continuation jobs per rolling hour across ALL rows. The limit is
   counted in its own durable record (`remediation:continuation_hourly`, a list
   of stamps) and read independently of every per-row record. The stamp is
   written BEFORE the submit, so a submit that fails (and may still have
   created the job) also counts. A clock that moves backwards never frees the
   brake. Rows over the limit are `throttled`, and the sweep logs one WARNING.
   Dry runs do not count. `0` creates nothing, and an unreadable value means 6.
3. **A durable store or nothing.** `continuation_sweep` refuses before any read
   (`refused: durable_state_unavailable`) when `STATE.loaded_ok` or
   `STATE.persist_ok` is false, and `doctor.run_continuation_sweep` raises.
   This is the same rule `run_remediation_sweep` already applied. Each submit
   checks the store again, before and after the brake's own write, because a
   counter that did not persist is no brake.

**Kill switch.** `HIVE_DOCTOR_REMEDIATE=0` stops both halves (the field-fix
sweep and the continuation pass) before any read. `HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR=0`
stops only the creation of continuation jobs.

Regressions: `test_doctor_continuation_guards_20261101.py`. Every test in it
failed on `836a28d`.

## Grind until green (2026-11-01)

*Operator rule 2026-11-01, amended after a soundness review: "doctor reviews
GRIND UNTIL GREEN with ALTERNATING FIX-IN-PLACE reviewers, with hard limits."*

The old continuation path ran two automatic rounds and then escalated. It is
replaced by a **bounded loop**. Each round is one of two kinds on the same row:
a `fix` round when the last review found blocking problems, or a `review` round
when it did not. The loop stops the moment the row is objectively green.

### Green is objective

A row is green only when all three hold:

1. the merged-tree suite is clean (`suite_gate`),
2. the import preflight is clean, and
3. a **structured `APPROVE` from a STRONG reviewer family** lands on the exact
   head being judged.

*Strong* families are `muse`, `deepseek`, `codex` (review-only, per the ladder)
and `opus`. `cerberus-reviewer/gpt-oss-20b`, `qwen38` and the other local
models may still review, but their approval never counts toward green.
`astra` never counts.

### Only high and critical block

A `request_changes` verdict blocks only on **high** and **critical** findings.
**Medium and low** findings are written to a follow-up row whose
`parent_job_id` is the work row — recorded, never re-opening the loop, never
blocking. One follow-up row is written per finding.

### Each round reviews the delta

A round reviews the **delta since the last reviewed head**, plus whether the
previous round's blocking findings were resolved. It is not a fresh full
review. A verdict-only head advance (the fix round changed nothing but the
verdict) keeps the existing green review rather than forcing a re-review.

### Rotation

- The reviewer family differs from the **branch author** family.
- The reviewer family differs from the **previous round's reviewer**.
- A reviewer that finds blocking problems gets them fixed by a **fix job in
  place** (a continuation commit on the branch); the next round is reviewed by
  a family that is **not the fixer**.
- A fixer never approves its own commit.

`_reviewer_pick` orders the roster hard-lane routes first, then every other
eligible route, and skips any family that is blocked, is the author's, or is
the fixer's.

### Verify before fixing (mandatory)

The fix job first **reproduces each finding against source with a failing
test**. If it cannot reproduce it, it adds a pinning test and a note, and the
finding is **closed as disproved**. Correct code is never changed to satisfy a
disproved claim.

### Test integrity guard

A fix commit that **deletes or weakens** existing assertions/tests, **skips or
xfails** tests, or grows the diff by more than the per-round budget (default
**+400 lines**, `GRIND_DIFF_BUDGET`) **fails the round and is never merged**.

### Limits and escalation

| Limit | Env | Default |
| --- | --- | --- |
| Rounds per row | `HIVE_DOCTOR_GRIND_MAX_ROUNDS` | 6 |
| Per-row spend cap | `GRIND_MAX_SPEND_USD` | configurable |
| Hourly global brake | `HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR` | 6 |
| Diff budget per round | `GRIND_DIFF_BUDGET` | 400 |

- **Stall detection** is by finding fingerprint: the *same* fingerprint in two
  rounds is a stall.
- On **any** limit — round cap, spend cap, stall — the doctor escalates
  **once** to the operator with the evidence (rounds, findings, spend) and
  stops.

### Rails kept

- Fail **closed** on unknown lineage.
- **Durable marker** keyed on `(row, tip, round)`.
- `HIVE_DOCTOR_REMEDIATE=0` and `DRY_RUN` are honoured; a dry run fixes
  nothing and marks nothing.
- **Never review a review.**
- **Never touch lane-B rows.**
- Merge + deploy stays under the existing standing rule, and only after green.

Regressions: `test_doctor_grind_until_green_20261101.py`. Every test in it
failed on the base (`6710615`) and passes with this change.

## Gates from verify evidence (2026-11-01)

Until this change nothing in production supplied the `gates` that
`continue_one` needs, so `green_blocker` always answered `gates_unknown` and no
row could reach GREEN. The gates are now **durable evidence**.

### The gate record

`GateProvider.for_row(row, tip)` (wired in `doctor.run_continuation_sweep`)
returns `{"suite": {"clean", "detail"}, "import_preflight": {"clean", "detail"}}`
from the record `remediation:gate:<repo>:<base_branch>:<full tip>` in the
doctor's `DurableStateStore`. The record is written **only** from a verify
job's result (`read_verify_result`) for that exact repo, base and tip, and
only when that result was produced by the deterministic verifier
(`hive/workers/hive_verifier.py`, see [Verifier](#verifier-2026-11-01)).

- **Absent** → `None` → `gates_unknown` (never clean).
- **Stale** (a record for another tip, base or repo) → `None`.
- **Malformed** (a missing gate, a non-boolean `clean`, a non-int
  `returncode`, a result naming another tip/base) → `None`.
- Called with a bare tip (no row, so no repo/base) → `None`.

### The verify request

A STRONG, non-fixer `APPROVE` on the exact tip with no gate record makes the
sweep submit **one** job:

| Field | Value |
| --- | --- |
| `kind` | `verify:build:zeroclaw` (`VERIFY_KIND`; name kept, the `verify:` prefix is what matters) |
| `eligible_kinds` | `["verifier"]` (`VERIFY_ELIGIBLE_KINDS`) — no `eligible_hosts` pin |
| `repo` / `project` | the row's |
| `base_branch` | the row's **head** branch (what the worker clones) |
| `head_branch` | none: there is no output branch |
| `parent_job_id` | the work row |
| `idempotency_key` | `doctor-verify:<row>:<tip[:12]>` |
| `description` | first line `VERIFY_SPEC {"base", "head_branch", "repo", "tip"}` (sorted-key JSON, the only part the verifier reads), then `VERIFY_BRIEF` for humans |

- One durable marker per **(row, tip)** (`remediation:verify:<row>:<tip12>`),
  written only after the bus accepts the job; the next sweep reports
  `verify_pending` until the result arrives.
- A verify job that **finished** (`done`, `needs-review`, `failed`,
  `dead-letter`, `cancelled`, `failed_completion`) without a valid record
  marks the marker `unreadable`. It is re-requested at most
  `VERIFY_UNREADABLE_RETRIES` (2) times, each with a fresh idempotency key
  (`...:r2`, `...:r3`), then escalated **once** (`escalated`); later sweeps
  report `verify_unreadable` and request nothing. Never a loop, never clean.
- Capped per sweep (`HIVE_DOCTOR_VERIFY_MAX_PER_SWEEP`, 3) and per hour
  (`HIVE_DOCTOR_VERIFY_MAX_PER_HOUR`, 6), separately from the fix brake.
- `HIVE_DOCTOR_REMEDIATE=0` and DRY_RUN are honoured. Lane-B rows, review jobs
  and verify jobs never get a verify request.

**The reader.** On a later sweep the provider looks up the requested job
(`_chain_job`). If the job is settled (`done`, or `needs-review`/`failed`) it
copies the result into the gate record, but only when the result itself says
`runner: "hive-verifier"`, names the same `repo`, `base` and `tip`, carries an
int `returncode >= 0` and a well-formed `import_preflight`, and the job's
`eligible_kinds` is `["verifier"]`. `result.tail` is **never** parsed: an LLM
that echoes the brief (live 2026-11-01) or prints a verifier-shaped JSON line
produces no record. A `returncode` of `-1` is the verifier's "could not
verify" and is no record either. The suite gate is
`suite_gate({returncode, summary})`, so a skip, an xfail, a `0 failed` or "no
tests ran" is not clean.

### The sweep

| Gates for the tip | What the sweep does |
| --- | --- |
| no record | request a verify, once (`verify_requested`, then `verify_pending`) |
| verify finished, no valid record | re-request ×2, then escalate once (`verify_unreadable`) |
| clean | **GREEN**: the existing green marker plus a PATCH of the parent row's `result.review_state` to `state: approved_mergeable` (`record_green_mergeable`) |
| dirty (suite or preflight) | the existing **fix** path; the dirty gate becomes a high finding at location `suite` / `import_preflight` |
| stale | ignored; the current tip is verified |

An approve from a family that fixed the row is ignored: no verify and no GREEN.

`record_green_mergeable` writes the same shape as the head-match path
(`approved`, `approved_mergeable`). It adds `reviewer_model`, `reviewed_sha` and
the `gates` that the merge pass reads. The row **stays `needs-review`**. If the
PATCH fails, no GREEN marker is written and the next sweep tries again.
**The doctor never merges.**

### Bus constraints this design works around

- `verify:` is not a read-only kind on the bus (`READONLY_KINDS`), so a job
  that carries a `repo` is held to the commit-evidence gate. A commitless
  verify run therefore lands `needs-review` with `completion_evidence_missing`.
  The reader accepts that status. `ensure_review_followup` skips verify rows
  (`skipped_verify_job`), and the remediation classifier never "fixes" their
  missing `head_branch`.
- With no `head_branch`, the bus does no output-branch probe, so
  `output_branch_exists` cannot refuse the job.

Regressions: `test_doctor_gates_provider_20261101.py`. Every test in it failed
on the base (`f471b91`) and passes with this change.

## Verifier (2026-11-01)

Live 2026-11-01 the verify job went to a zeroclaw LLM agent. The only
`returncode` in its result was the echoed brief inside `result.tail`, no gate
record was ever written and every sweep logged "gates pending". An LLM must
not be the source of an objective gate, so the gates now come only from
`hive/workers/hive_verifier.py`: a plain Python bus agent with no model.

### Protocol

- Registers (`POST /v1/agents/register`) as runtime and kind `verifier`, and
  heartbeats (`POST /v1/agents/heartbeat`). A 404 heartbeat or a 409 claim
  re-registers. While a job runs, a same-status `PATCH {status: claimed}`
  renews its lease.
- It does **not** use `POST /v1/jobs/next`, which would hand it any
  `eligible_kinds: null`/`["*"]` job. It lists `GET /v1/jobs?status=queued`,
  keeps rows whose kind starts with `verify:` **and** whose `eligible_kinds`
  names `verifier` (`is_verify_job`), and claims one with the targeted
  `POST /v1/jobs/{id}/claim?by=<urn>`.
- It reads only the `VERIFY_SPEC` line. A job without one (or with a malformed
  one) completes with `returncode: -1`.
- Completes with `PATCH /v1/jobs/{id} {status: done, result, claimed_by}`. A
  failing suite is still `done` (a verdict of "not clean"). The bus may file it
  `needs-review` (`completion_evidence_missing`); the doctor reads that too.

### One verification

1. Clone `<HIVE_GIT_BASE>/<repo>.git` into `<HIVE_VERIFY_ROOT>/<job id>`
   (removed afterwards).
2. Check out `origin/<head_branch>`; **refuse** unless it is exactly `tip`.
3. `git merge --no-commit --no-ff origin/<base>`. A conflict is a verdict:
   `returncode: 1`, `summary: "merge conflict"`, preflight not clean.
4. Import preflight: every `.py` changed between `origin/<base>` and `tip`
   must byte-compile.
5. The suite, per repo (`SUITES`):

| Suite | Repos | Command |
| --- | --- | --- |
| python | graeae-hive, mnemos, fleet-ops | `python -m pytest -p no:cacheprovider --rootdir=<work tree> -c /dev/null --junitxml=...` in `<HIVE_VERIFY_CACHE>/venv-<repo>` (deps from `pyproject.toml` incl. dev/test extras and `requirements*.txt`, reinstalled when their hash changes; the workspace is on `PYTHONPATH`, no editable install). Both roots are pinned (see below), so an ini file above the workspace is never adopted as the repo's config. The summary falls back to the junit totals when the repo's `addopts` silence pytest's summary line. |
| rust | zoder | `cargo fmt --check`, then `cargo test --workspace` (target dir under the cache) |
| shell | cix-installer | every `build/test-*.sh`; `N passed` or `N failed, M passed` |

Result: `{repo, base, tip, runner: "hive-verifier", host, returncode,
summary, import_preflight: {clean, detail}, merged_base, suite, duration_s}`
plus `tail` when the suite failed. An unknown repo, a clone/checkout failure, a
tip mismatch, a missing base, a timeout (`HIVE_VERIFY_TIMEOUT`, 2400 s) or any
crash gives `returncode: -1` with a `detail`: unknown, never clean.

### The base comparison (pytest repos)

The RAW suite result is useless as a verdict on a repo that is not green on its
own base: mnemos carries about 40 failures on the build host (no live
PG/MySQL/Oracle, mcp version), so every mnemos row would read `returncode 1, 47
failed` and could never turn GREEN. For pytest repos the verifier therefore
compares failing test **names**, exactly like the orchestrator's own
`verify-merge.sh`:

- The suite runs once on the **base tip** per `(repo, base sha)`, with its
  junit report and failing-name set cached under `HIVE_VERIFY_CACHE`
  (`base-failures/<repo>-<sha>.json`, written atomically via a temp file and a
  rename) and reused by every later row on the same base. The base sha is
  normalized (stripped, lower case) once, before the cache key is built, so a
  sha that arrives upper-case or padded reads and writes the same entry. The
  base tip is
  checked out in a **separate `git worktree`** next to the work tree
  (`<repo>/../.hive-base-<repo>-<sha>`, its junit report beside it) that
  is removed before the comparison returns: the merged workspace is never
  checked out, restored or otherwise mutated, and never gains an untracked
  entry (a nested worktree inside it was once staged as a gitlink by a
  worker's finalizer, continuation 01a19f6d, 2026-11-02). A corrupted or unreadable cache
  file is ignored and rebuilt, as is one written under a different
  `BASE_CACHE_VERSION`: a stale entry is never trusted as truth about a base
  that was not measured that way. **Only a base run that completed is cached**
  -- pytest's own exit `0`/`1` with a junit report that reads back and agrees
  with the counts. A timeout, an unreadable report, a crash or pytest's
  `2`/`3`/`4`/`5` did not measure the base, so nothing is written and the row
  is `returncode: -1` (`summary: "base run incomplete"`): an empty partial set
  would make every real base failure look new to every later row. The base run
  counts against `HIVE_VERIFY_TIMEOUT`; a base that will not finish is
  `returncode: -1`.
- Both pytest **roots are pinned to the work tree**: `--rootdir <work tree>`
  and `-c /dev/null` (ignore every ini file). Pytest otherwise walks *up* from
  the workspace for its `rootdir` and its config, so a stray
  `pytest.ini`/`pyproject.toml`/`conftest.py` in a parent directory, or a
  workspace path that pytest's own truncated directory names do not advertise,
  made an unrelated file the repo's config and left `rootdir` at `/`. Every
  junit `file` attribute is relative to `rootdir`; the base worktree and the
  merged tree always live at different paths, so failing ids then embedded the
  absolute workspace path and no base failure ever matched. The id builder also
  makes every id relative to the work tree (a path outside it keeps only its
  file name), so an id depends on the tree's content, never on where the tree
  lives, and the SAME format is used for the base and the merged runs.
- A junit case may carry a `file` attribute or only a dotted `classname`
  (pytest omits `file` for some collection errors). Both branches build
  pytest's node-id form, slash-separated (`sub/test_x.py::test_bad`), so one
  failure has exactly one id however the report described it -- otherwise a
  failure common to both trees would read as new on whichever side wrote the
  other attribute. The `file` attribute is preferred when present: a dotted
  classname does not say which dot is a directory.
- It runs on the merged tree, failing ids are collected from the junit report
  (the exit code's meaning is kept).
- `returncode: 0` **only** when the merged tree introduces no failing name the
  base does not already have **and at least one test passed**. A tree where
  nothing passes proves nothing and is never clean, even when it names no new
  failure. New failures give `returncode: 1` and a summary naming the first
  three, e.g. `3 new failing tests vs base: a::x, b::y, c::z`.
- The clean summary is one line `suite_gate()` reads as clean (it rejects
  `failed`/`error`/`skipped`/`xfailed`/`deselected` preceded by a number), e.g.
  `5149 passed; no new failures vs base (47 known on base)`.
- Extra result fields: `base_sha`, `base_failing_count`, `base_failing`,
  `base_run` (did this job run the base suite), `merged_failing_count`,
  `new_failing`. `runner` stays `hive-verifier`.

Non-pytest repos (rust, shell) are unchanged: their raw result is the verdict.

### Stale tips

A result of `returncode: -1` whose `detail` starts `tip mismatch` is correct but
used to be re-requested up to three times for the SAME stale tip. In
`hive/workers/doctor_remediation.py` such a result now marks the `(row, tip)`
pair stale: it is not re-requested, the audit reason is `verify_tip_stale`, and
the normal head logic re-reads the row's current head.

### Deployment

Template unit `deploy/hive-verifier.service` and environment
`deploy/hive-verifier.env.example`. Nothing installs them. The first host is
**HYDRA**. `HIVE_URL` and `HIVE_GIT_BASE` are required and have no default in
code (`scripts/audit_hardcoded_addresses.py` refuses fleet addresses); the
ARGONAS git base belongs only in the host's EnvironmentFile. Optional:
`HIVE_BUS_TOKEN`, `AGENT_HOST`, `HIVE_VERIFY_ROOT` (`~/hive-verify`),
`HIVE_VERIFY_CACHE` (`~/.cache/hive-verify`), `HIVE_VERIFY_TIMEOUT`,
`POLL_INTERVAL` (15), `HEARTBEAT_INTERVAL` (20).

Until a verifier is online, verify jobs stay queued and rows stay
`verify_pending`: no row turns GREEN without one.

Regressions: `test_hive_verifier_20261101.py` (the agent, against real
temporary git repos and a fake bus) and `test_doctor_verifier_gates_20261101.py`
(verifier-only gates, bounded unreadable retries). The latter fails on the
base (`d932b29`); the former imports a module the base does not have.

## Cause `empty_delivery` (2026-11-01)

A WORK row that ends `needs-review`/`failed` with `commits == []`, `files_changed == []` and
`head_sha == base_sha` delivered nothing: its author died before committing (live: the zeroclaw
`Session limit reached (code -32001)` fault). It is classified `empty_delivery` **before** the review
hand-over causes and its plan requeues the author (a spent retry budget is raised by one). It is
never reviewed: `_review_child_refusal` refuses a review child for it on both submit paths, because a
reviewer approving an empty diff, or returning prose, only burns the row's review attempts. A row that
lacks either sha is not called empty; review, verify and triage rows never are. Kill switch and caps are
the remediation sweep's own (`HIVE_DOCTOR_REMEDIATE`, per-sweep and per-row attempt budgets).

## Review re-arm and strong-first picking (2026-11-01)

A review row that uses all of its attempts used to park as `attempts_exhausted_owner_wait` and wait for a
human, even when strong families (Muse, DeepSeek, Codex) were available and untried. Policy is grind until
green, bounded: `_park_exhausted` now re-arms such a row up to `HIVE_DOCTOR_REVIEW_REARM_MAX` (default 2,
0 = off) times (attempt back to 0, `rearm_count` recorded, `tried[]` kept as the audit trail, broadcast
`doctor.review_rearmed`, outcome `rearmed`) before it parks for its owner. `_pick_routes` now orders strong
reviewer families (`is_strong_reviewer`) before local ones, stably.

## Head-match through a git mirror (2026-11-01)

A review of a DESCENDANT commit (the verdict-artifact commit a review job pushes) is judged by asking git where
both the delivered tip and the reviewed head live. Review workspaces live on the worker hosts, never on the bus host
the doctor runs on, so the local-workspace answer was always "not in any reachable workspace" and every such review
was discarded (live: 17 rows in `review_head_mismatch`). The doctor now keeps one bare mirror per repo under
`HIVE_DOCTOR_GIT_CACHE` (default `~/.hive-doctor-git-cache`) and fetches every branch into it from
`HIVE_GIT_BASE` (`<base>/<repo>.git`) when no local workspace holds both commits: read-only, at most one fetch per
repo per `HIVE_DOCTOR_GIT_FETCH_INTERVAL` seconds (default 120, an unknown commit never re-fetches every sweep), the
repo is a NAME never a path, and any failure leaves the old head-exact rule (fail closed). `HIVE_GIT_BASE` unset
disables it. The container needs `GIT_SSH_COMMAND` naming a key the git host accepts.

## Cause `merged_already`: the doctor settles merged rows (2026-10-31 operator rule, live 2026-11-02)

Twelve `needs-review` build rows (`01a19872-e9ad` zf-d12-typed, `01a198b2-54f2`,
`01a19873-1871`, `01a1987d-6aaa`, …) were still open although **every** commit they
delivered was already an ancestor of the repo's base branch on ARGONAS: the
orchestrator merged them and nothing told the doctor. The operator cancelled them
by hand through admin reclassify. The doctor now does it itself.

The rule (`doctor_remediation.settle_merged_sweep`, wired from
`doctor.run_remediation_sweep`):

* it applies to a `needs-review` or `failed` row with a **delivered** commit list
  (`result.commits`); review/triage/verify report rows and empty deliveries are
  never settled on this ground;
* the base is the row's `base_branch`, else the repo's default branch from the
  catalog (`doctor._row_default_branch`);
* the proof is the read-only git mirror the head-match rule already uses
  (`doctor_head_match.mirror_checkout` on `HIVE_GIT_BASE` /
  `HIVE_DOCTOR_GIT_CACHE`): every sha in `result.commits` must be present in the
  mirror **and** an ancestor of the base branch (`merge-base --is-ancestor`);
* it fails CLOSED: a commit the mirror does not hold, a commit that is not on the
  base, an unreadable base, or no mirror at all leaves the row exactly as it was;
* it never touches a lane-B-owned row (`is_lane_b_owned`: project `riskyeats`,
  the sibling lanes' branch prefixes **on the head branch** and the owner-wait
  chains — never on `base_branch`, which only says where the row diverged) —
  those are refused before the mirror is even asked;
* before the status move the proof is written to the row through the existing
  field-patch path (`result.merged_evidence`: `settled_by`, `base_branch`,
  `proving_sha`, `commits`, `head_branch`, `at`), then the row goes to
  `cancelled` through the existing admin reclassify with a reason naming the base
  and the proving sha (`merged_already: all N delivered commit(s) are ancestors
  of <base> (proven at <sha>)`);
* it is bounded (`HIVE_DOCTOR_SETTLE_MERGED_MAX_PER_SWEEP`, default 10 settles per
  sweep; the rest are `deferred`), idempotent (a durable
  `remediation:merged_settle:<job>:<head>` marker, and a refused reclassify spends
  no marker), and killed by the same `HIVE_DOCTOR_REMEDIATE=0` switch and the
  global dry run as the rest of the sweep. It spends **no** remediation attempt:
  the row is finished, not broken.

Regression: `test_doctor_settle_merged_20261102.py` (real git repositories, a
mirror probe bound to them, no bus or network). It fails on the base — the module
has no `settle_merged_sweep`, the sweep has no `mirror_probe`, and the doctor has
no `merged_mirror_probe`.

### Queue/review protocol note (operator rule 2026-10-31)

The reviewer roster stays "every local and provider model" with an author and a
reviewer always from different model families (`review_record` provenance,
`deploy/hive_worker.py` reviewer selection and `REVIEWER_QUIET_WINDOWS`). A
settled merged row spends no review slot at all, which is the point: the roster
and the review queue are for work that still needs a decision.

## Doctor autonomy: closure, merge_ready, SLO and obsolete delivery (2026-11-02)

Operator 2026-11-02: the doctor must clear the triage queue by itself (review,
merge-ready, settle) with no orchestrator session. Four additions run inside
`run_remediation_sweep`, each under the same `HIVE_DOCTOR_REMEDIATE` switch,
dry run and durable store as the rest, each in its own `try/except`:

**`settle_obsolete_delivery`** (`doctor_remediation.py`). Through the same
read-only git mirror as the merged settle, a `needs-review`/`failed` work row
is judged against the repo's INTEGRATION TARGET (`integration_targets()`:
graeae-hive `deploy/integrate-20261017`, zoder/mnemos/zeroclaw `master`,
fleet-ops `main`, cix-installer `release/preview4-20261025`,
ncz-screensavers `release/0.8.19-20261029`, amd64-kernel-t2 and meta-cix the
r295 release branches; `HIVE_DOCTOR_INTEGRATION_TARGETS` and
`HIVE_DOCTOR_KERNEL_RELEASE_BRANCHES` are JSON overrides) and against its own
base when that base is a real line, not another row's work branch:

| outcome | when | action |
|---|---|---|
| `merged` | every delivered and approved head is an ancestor of the target | cancel, reason `head <sha> is an ancestor of <target>` |
| `empty` | the only commits ahead are `WIP: preserve uncommitted work` | `nothing_delivered`: requeue (capped by `HIVE_DOCTOR_OBSOLETE_EMPTY_MAX_REQUEUES`, default 2), never cancel |
| `superseded` | every real commit ahead is patch-equivalent in the target (`git cherry` `-`) AND `git merge-tree --write-tree target head` equals the target's tree | cancel, reason names the target |
| `stays` | anything else (including a deleted ref whose commit still carries content) | reported with the exact commits; doctor_next says so |

Fail closed: no mirror, an unknown target, a head or target the mirror does not
hold, or any failing git question changes nothing. The evidence
(`result.obsolete_evidence`) is merged into the row before the status move; the
review evidence on the row is untouched. Cap: `HIVE_DOCTOR_OBSOLETE_MAX_PER_SWEEP`.

**Strong review closure** (`doctor_closure.py`). A delivered `needs-review`
work row with no STRONG non-author approve on its exact head (or a proven
verdict-only descendant) gets ONE review job from the existing cross-family
pick, filtered to strong reviewers (Muse/meta and Codex first, then DeepSeek;
never the author's family, never a weak local reviewer alone). The job id,
model, family and head go to `result.review_state.strong_review`. A failed
reviewer (failed/prose/empty/no structured verdict, or still running after
`HIVE_DOCTOR_CLOSURE_REVIEW_TIMEOUT_SEC`) is never an approval: the next family
is tried after a doubling backoff (`HIVE_DOCTOR_CLOSURE_BACKOFF_SEC`),
`HIVE_DOCTOR_CLOSURE_MAX_ATTEMPTS` per head, then the operator owns the row. A
strong approve is recorded as `review_state.state = approved_mergeable` with
`reviewer_model`, `reviewed_sha` and `author_model` (the fields the fleet-ops
merge-pass quorum reads; `tests/fixtures/merge_pass_contract` vendors it for
the contract test). A strong request-changes is recorded and the existing
grind runs the fix. Exhausted owner-wait rows outside lane B are closed too.

**`result.merge_ready`** = `{head, target, base_branch, retarget, reviewers,
gates, at}` when a strong approve covers the exact delivered head and the gates
passed or have not run (`gates: not_run`; the merge pass verifies the merged
tree on a build host). `target` is the row's own base when that base is a real line
(a release or kernel-build branch), and the repo's integration target when the
base is another row's work branch (`hv/`, `sonnet/`, `opus/`, `codex/`,
`wip/`, `review/`), which is then flagged `retarget: true`. Never set for a
head that never reached the git host (`remote_verified: false`). Cleared when
the head moves.

**`result.doctor_next`** = `{reason, action, owner, since}` on every
`needs-review` row that is not moving (owner: `doctor`, `merge_pass`,
`author`, `operator`); `since` holds while the reason holds. Failed rows are
never PATCHed (a terminal PATCH stamps a new `ended_at`). Finished review
children their parent no longer waits on (no structured verdict, or already
consumed) and auto-triage reports whose sampled failure has settled
(`HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS`, default 6) are cancelled with the
record kept; unreadable verify children of a purged or settled parent too.

**Backlog SLO watchdog.** Each sweep logs `doctor stats: backlog=N
oldest=Hh(job) merge_pass_heartbeat=… slo=… reasons=…` and publishes ONE
message to Hive topic `orchestrator.coordination` when the backlog (lane B
excluded) exceeds `HIVE_DOCTOR_SLO_MAX_ROWS` (20), the oldest non-owner-wait
row exceeds `HIVE_DOCTOR_SLO_MAX_AGE_HOURS` (4), or the merge-pass agent
has not heartbeated the bus for `HIVE_DOCTOR_MERGE_PASS_HEARTBEAT_MAX_AGE_SEC`
(600; the pass beats every 120 s). The agent is the `GET
/v1/agents?include_offline=true` row whose `metadata.daemon`, a capability or
`version` (`merge-pass/2`) names `HIVE_DOCTOR_MERGE_PASS_AGENT` (default
`merge-pass`), or whose urn/kind/runtime contains it: the merge pass registers
as `kind=human`, so matching the urn/kind alone read `none`. At most one alarm
per `HIVE_DOCTOR_SLO_ALARM_INTERVAL_SEC` (1800), one recovery when it clears.

The git mirror fetch now retries once after `HIVE_DOCTOR_GIT_FETCH_RETRY_DELAY`
(2 s) to ride out the start-up ssh burst, and the merged settle only asks for a
repo default when the row has no base (integration target first, then the
catalog), which silences the per-row "repo catalog lookup failed" warnings.

Never touched: lane-B rows (project `riskyeats`, the lane-B branch families and
the owner-wait chains `01a18ab8-0a4f` / `01a18a8d-9ffa`).

Rollback: `HIVE_DOCTOR_REMEDIATE_DRY_RUN=1` previews every half without a
write; `HIVE_DOCTOR_REMEDIATE=0` stops them all; setting
`HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP=0` and `HIVE_DOCTOR_OBSOLETE_MAX_PER_SWEEP=0`
stops new strong reviews and obsolete settles while keeping doctor_next and
the SLO. A full rollback is redeploying the previous integrate tip; the fields
written (`strong_review`, `merge_ready`, `doctor_next`, `obsolete_evidence`)
are additive and ignored by older code.

## Doctor autonomy round 2 (2026-11-02)

Measured on the live board after round 1: seven kinds of row still waited for a
human. Each fix below is under the same `HIVE_DOCTOR_REMEDIATE` switch, dry run,
durable store and lane-B exclusion as round 1. Code: `doctor_autonomy.py`
(stale base, never-pushed heads, continuations, watchdog), `doctor_closure.py`
(ladder, upstream queue, empty delivery owner), `doctor_head_match.py` (mirror),
`doctor_remediation.py` (empty delivery requeue). Tests:
`test_doctor_autonomy2_*_20261102.py`.

**Mirror (gap 4).** Every mirror fetch from the doctor container failed (exit 128,
"Host key verification failed"): the hermetic git environment dropped
`GIT_SSH_COMMAND`, the variable the deployment sets so ssh finds its key and
known-hosts file. A fetch now keeps the ssh transport variables only
(`GIT_SSH_COMMAND`, `GIT_SSH`, `GIT_SSH_VARIANT`); every other `GIT_*` is still
dropped. And `mirror_checkout` never fetched when the row's commits were already
held, so a TARGET that moved later (fleet-ops main merged `fo-merge-pass-quorum`
as ab06dc6, then deleted the branch) stayed stale for ever. The settle probes
(merged, obsolete, round 2) pass `refresh=True`: one fetch per repo per
`HIVE_DOCTOR_GIT_FETCH_INTERVAL` even when the commits are held; a failed refresh
answers from what is held (a stale target only under-proves a merge). Every
target in `integration_targets()` was checked on ARGONAS.

**Empty delivery (gap 5).** The plan has no field change while the retry budget
holds, and `_fields_unchanged` read a change-free plan as "already in
needs-review", so a needs-review empty row was never requeued. The check now
compares with the plan's own target (`queued`). The idempotency key carries the
run stamp (`started_at`), so a second empty run on the same head (head == base)
is requeued again; `HIVE_DOCTOR_REMEDIATE_MAX_ATTEMPTS` (2) bounds it, then the
row escalates and `doctor_next` = `{owner: operator, reason:
empty_delivery_exhausted}` with the last finalizer status.

**Strong-review ladder (gap 2).** Live, the doctor asked for `muse-spark-1.3`,
a MiniMax-M3 worker claimed the job and its pinned cerberus reviewer ran it; the
row said only `loop_unresolved`. Each failed attempt now records `how`
(`substituted`, `prose_only`, `empty`, `timeout`, `provider_unavailable`,
`rate_limited`, `branch_unresolvable`, `review_missing`, `review_<status>`),
`ran_as` and a detail. The next family is tried after the doubling backoff;
after `HIVE_DOCTOR_CLOSURE_COOLDOWN_AFTER` (3) failures one cooldown of
`HIVE_DOCTOR_CLOSURE_COOLDOWN_SEC` (6 h, reason `strong_review_cooldown`); after
`HIVE_DOCTOR_CLOSURE_MAX_ATTEMPTS` the operator owns it and `doctor_next` names
every failed reviewer and how. `no_strong_reviewer` for longer than
`HIVE_DOCTOR_NO_STRONG_REVIEWER_PARK_HOURS` (6) parks for the operator too.
Rows of `HIVE_DOCTOR_UPSTREAM_PR_REPOS` (default `zeroclaw`, merged on ARGONAS
only and queued for an upstream PR) are never review-looped: `{owner:
orchestrator, reason: upstream_pr_queue}`. `orchestrator` is a new owner; like
author and operator it does not age the SLO.

**Stale base (gap 1).** Before any strong review, a delivered head is checked
against its merge target (the base when it is a real line, else the
integration target) in the refreshed mirror: `git merge-tree --write-tree`
conflicts, more than `HIVE_DOCTOR_STALE_BASE_MAX_BEHIND` (200) commits behind,
or more than `HIVE_DOCTOR_STALE_BASE_MAX_FOREIGN` (20) commits ahead that are
neither the row's delivery nor patch-equivalent in the target. A stale head
gets NO review; the doctor opens ONE rebase continuation of the same task (new
branch `<head>-rN` cut from the target, the delivered commits to cherry-pick,
the original task verbatim, `parent_job_id` = the row, idempotency key
`doctor-continuation:<root>:rN:<tip>:stale_base`, lineage recorded),
`doctor_next = {owner: author, reason: stale_base}`. It waits instead when the
row is stacked on another open row's branch (that one goes first) or a newer
open row of the same task (same repo, same task slug) is already redoing it.
Any merge_ready on the stale head is cleared.

**Never-pushed heads (gap 3).** A newer row of the same task whose delivered
head is an ancestor of the target (git-proven, and past this row's own base)
supersedes the row: cancelled with `result.superseded_evidence` in one admin
reclassify with a result compare-and-set on the proven delivery. Else ONE
lost-work continuation (cut from the head branch as the git host holds it,
else the base). Else, after the cap, the operator owns it with the workspace
path in `doctor_next`. No mirror, an unreadable listing or a failing git
question decides nothing.

**Continuations (gaps 1, 3).** At most `HIVE_DOCTOR_AUTONOMY_CONTINUATION_MAX`
(2) per row (durable record `remediation:autonomy:continuations:<row>`), at
most `HIVE_DOCTOR_AUTONOMY_MAX_PER_SWEEP` (3) writes per sweep, and the
continuation hourly brake. While one is in flight nothing new is opened; when
it DELIVERS (pushed, non-empty) the original row is cancelled as superseded by
it, with the evidence; when it fails the next round opens, then the operator.

**Self-watchdog (gap 6).** The loop stamps the remediation sweep; a daemon
thread checks every `HIVE_DOCTOR_WATCHDOG_INTERVAL_SEC` (30) and posts ONE
alarm to `orchestrator.coordination` when a sweep runs longer than
`HIVE_DOCTOR_SWEEP_MAX_SEC` (900, with the stuck frame `file:line function`) or
no sweep finished for `max(HIVE_DOCTOR_SWEEP_SILENT_SEC (300), 2 x
NEEDS_REVIEW_SCAN_INTERVAL)`, and one recovery when it clears. A
`doctor.heartbeat` message (last sweep seconds + the stats line) goes out at
most every `HIVE_DOCTOR_HEARTBEAT_TOPIC_SEC` (300); the stats log line carries
`last_sweep=`. A DEAD process is not the watchdog's job: `zc-doctor.service` is
a podman quadlet (`/etc/containers/systemd/zc-doctor.container`, generated unit
`Restart=always`, `RestartSec=30`), so systemd restarts the container when the
process exits. A live but hung process is what the watchdog reports; restart
it with `systemctl restart zc-doctor` (unit unchanged by this round).

**Merge-pass handoff (gap 7).** `tests/fixtures/merge_pass_contract` `quorum.py`
and `bus.py` are byte-identical to fleet-ops main (ab06dc6) on 2026-11-02; no
change.

Rollback: `HIVE_DOCTOR_AUTONOMY_MAX_PER_SWEEP=0` stops every round-2 write
(stale rows still get no review and say why); `HIVE_DOCTOR_UPSTREAM_PR_REPOS=`
(empty) returns zeroclaw rows to the review closure.

## Review-job failure classes (2026-11-03)

Three failure classes from live rows; tests in
`test_review_job_failure_classes_20261103.py`.

- **Subject too long (01a1a05c).** An approved `review:` job failed
  `delivery_integrity_check_failed` because the reviewer wrote its own commit
  subjects (`review(<branch>): ... (job <id>)`, 121-140 characters) and the
  delivery check allows `MAX_COMMIT_SUBJECT_CHARS` (120). The `review(` prefix
  was never the problem. The review delivery brief now names the subject to
  use (`review_commit_subject`: `review: verdict for <branch slug>`, at most 72
  characters). The check itself is unchanged for every job kind.
- **No author branch (01a1a09d).** A `followup:` work row has no `head_branch`
  (its author picks one, recorded only in `result.remote_ref`), so its review
  job went out with `head_branch` None and the worker refused it as
  `review_unprovable`. Both review builders now take the branch from
  `_review_author_branch` (`head_branch`, else `refs/heads/<b>` from
  `remote_ref`, else `result.branch`; never the base, `main`/`master` or a
  `review/` ref). A `review_unprovable` child now counts as the reviewer
  failure `review_unprovable` (retried with the queue's backoff and attempt
  cap), no longer as `review_overreach`.
- **reviewer_unavailable requeue (01a1a037).** The orphan sweep already
  classified this and requeued it at most `MAX_AUTO_REQUEUES` (2) times, but
  60 s after each failure and, once its park to needs-review was overtaken by
  a rerun, the row stayed `failed` for good. A reviewer_unavailable requeue now
  waits `loop_outcome.requeue_backoff_sec(n)` after the failure (600 s,
  doubling, capped at 3600 s), and `_park_for_review` parks again when the
  row's `ended_at` is newer than its `loop_park:<id>` marker.

Rollback: revert the commit; no state, schema or configuration changed.
Existing `loop_park:<id>` markers stay valid.

## Failed review jobs are settled (2026-11-03)

Review jobs the doctor dispatched (`review:build:zeroclaw*`,
`review:followup:*`) that ended `failed` (`loop_unresolved`,
`reviewer_unavailable`, `review_unprovable`, `delivery_integrity_check_failed`)
were answered `healthy_row` by the remediation sweep and stayed in the failed
queue until the operator cancelled them by hand. A failed review job carries no
author work: its subject (the build row in `needs-review`) is what matters, and
the review queue re-reviews the subject. `_settle_failed_review` now runs where
the sweep would otherwise say `healthy_row`, so any cause the existing retry
logic can fix (an infrastructure requeue, a host pin, a model switch) keeps
precedence. It reads the subject through the parent lookup and decides:

- the subject still waits on this job (`review_state.review_job_id`, its strong
  review, or an unconsumed `auto_review_job_id`): left to the review queue,
  which records the failure and schedules the retry (`no_change`,
  `failed_review_owned_by_review_queue`);
- the subject is `needs-review` with queue attempts left, or its review already
  resolved on this job's verdict or on another review: cancelled through the
  existing admin reclassify (`reason` names the `failure_reason`, the subject
  and its review path), the evidence logged on the `doctor.remediation` line
  (`failed_review_evidence`) and kept in the durable marker
  `remediation:failed_review:<id>`;
- the subject has no other review path (parked `attempts_exhausted_owner_wait`
  or `no_cross_family_reviewer`, or the subject itself `failed`/`dead-letter`):
  never cancelled; `needs_human`, escalated once per
  `HIVE_DOCTOR_REMEDIATE_ESCALATE_TTL`;
- anything unproven is left with a reason that says why: subject being
  reworked, not yet adopted by the queue, budget spent but not yet re-armed or
  parked, an unconsumed request for changes, an unreadable parent.

Non-review rows, lane-B rows and lane-B parents are never touched; dry run
(`dry_run`, `HIVE_DOCTOR_REMEDIATE_DRY_RUN`) and `HIVE_DOCTOR_REMEDIATE=0` are
honoured; each cancel is an APPLIED outcome under the sweep's per-sweep cap and
spends one remediation attempt. Tests: `test_doctor_failed_review_jobs_20261103.py`.

Rollback: `HIVE_DOCTOR_SETTLE_FAILED_REVIEW_JOBS=0` turns the rule off (back to
`healthy_row`), or revert the commit. No schema change; cancelled rows keep
their result and can be reclassified back by the admin route.

## Only a clean review child counts its verdict (2026-11-03)

`_review_child_outcome` used to parse a structured verdict from any terminal
review child, `failed` included. Live rows 01a1a05c and 01a1a0fb carried
`verdict: approve`, `remote_verified: true` and a resolved `approved`
teardown, yet the worker failed them `delivery_integrity_check_failed`: the
review's own commits were refused, so the review artifact was never
verifiably delivered. The queue would still have recorded `approved` on the
subject and handed it to the merge pass. A verdict now counts only when the
child's status is `done` or `needs-review` (`_REVIEW_CHILD_VERDICT_STATUSES`).
A `failed`, `cancelled` or `dead-letter` child is the reviewer failure
`review_failed` (`review_http_503` when its tail says 503), whatever verdict it
carries, and the queue retries with its backoff and attempt cap. Neither
`remote_verified` nor the teardown is accepted as delivery proof: both live
rows had them. `cancelled` is included because the failed-review settle above
cancels failed review jobs with their result intact, so a cancelled child can
be a failed one under another name. A child with no output still reads as
`review_empty`, and `review_unprovable`/`review_overreach` keep their names.
`done` and `needs-review` children are read exactly as before. Tests:
`test_doctor_failed_child_verdict_20261103.py`.

Rollback: revert the commit; no state, schema or configuration changed. A row
the queue retried under this rule just took one more review attempt.

## Proactive disk reaping (2026-11-03)

Operator 2026-11-03: "reap those disks and the doctor should know how to reap
and proactively do it". STUDIO reached 91% and PROTEUS / ACHILLES had earlier
crises because nothing reaped between the scratch reaper's 3-hour timer ticks
and after big merges. Three parts:

* **Worker** (rollout line, root `hive_worker.py`): between jobs, above
  `HIVE_WORKER_REAP_PCT` (80) it runs `ncz-scratch-reaper --apply --json` at
  most once per host per `HIVE_WORKER_REAP_MIN_INTERVAL_SEC` (900), never while
  a build or pipeline holds the host, never when the reaper is not installed.
  Every heartbeat carries `disk_pct`, `reaper_last_run`, `reaper_freed_bytes`,
  `disk_pct_before`, `disk_pct_after`, `reap_ineffective` (still above the
  claim gate after the reap), `reap_request_honored` and `reaper_top_kept`
  (the largest items the reaper kept). Kill switch `HIVE_WORKER_REAP=0`.
* **Bus**: `POST /v1/admin/hosts/{host}/maintenance` with `{"reap": true}`
  and/or `{"drain": true, "reason": ...}` stores `reap_requested_at` /
  `drain_requested_at` (+ `drain_reason`) in the metadata of that host's live
  `zeroclaw`/`codex` agents (compare-and-set on `last_heartbeat`, no schema
  change) and emits `host.maintenance_requested`. The heartbeat answer then
  carries `directives` with those keys; a heartbeat with no request answers
  exactly as before. A worker honours each timestamp once: a reap at its next
  safe point, a drain by writing its usual drain marker
  (`~/.config/hive-worker/drain`), which an operator removes as before to
  resume. Needs a registered active `X-Hive-Actor` and, when
  `HIVE_BUS_ADMIN_TOKEN` is set, the admin tier (the doctor sends it on
  `/v1/admin/` paths). 404 when no live worker is on the host.
* **Doctor** (`hive/workers/doctor_disk.py`, run from `run_closure_sweep`
  after the proactive verify pass; it uses no review or fix slot):
  * reads per-host `disk_pct` and the reaper fields from fresh worker
    heartbeats (older than `HIVE_DOCTOR_REAP_STALE_SEC`, 300, are ignored);
    hosts with no worker use the system watcher's local volumes, report-only;
  * on a managed host above `HIVE_DOCTOR_REAP_PCT` (85) whose workers have not
    reaped within `HIVE_DOCTOR_REAP_RECENT_SEC` (1800) and are not
    build-busy, requests a reap; at most one request per host per
    `HIVE_DOCTOR_REAP_REQUEST_SEC` (1800), `HIVE_DOCTOR_REAP_MAX_PER_SWEEP` (2)
    per sweep and `HIVE_DOCTOR_REAP_MAX_ATTEMPTS` (2) per episode. A failed
    bus call is not an attempt. The episode (its durable record) ends when the
    host drops back to the threshold;
  * escalates when a worker reports `reap_ineffective`, or the host is still
    above `HIVE_DOCTOR_REAP_HARD_PCT` (92) after the attempts were spent and
    the last one was honoured (`reap_request_honored` >= the request's bus
    timestamp) or went unanswered for two request intervals: drains the host
    (unless it already reports `draining`) and publishes ONE `needs_human`
    `decision_request` on `orchestrator.coordination` naming the host, its
    usage, the last reap and the largest items the reaper kept. Once per host
    per `HIVE_DOCTOR_REAP_ESCALATE_TTL_SEC` (6 h);
  * never acts on `HIVE_DOCTOR_REAP_EXCLUDE_HOSTS` (default `studio,argos`:
    not Hive worker hosts) or on hosts with no live worker: they are listed in
    the pass's `report_only`;
  * held by `HIVE_DOCTOR_REAP` (default on) and the proactive master switches
    (`HIVE_DOCTOR_PROACTIVE`, `HIVE_DOCTOR_AUTHOR_GAP`,
    `HIVE_DOCTOR_REMEDIATE`), previewed under `HIVE_DOCTOR_PROACTIVE_DRY_RUN=1`
    or a dry-run sweep (`would_request` / `would_escalate`, no bus write, no
    state write), refused without the durable state store. Every decision is
    a `doctor.disk` log line; the pass summary is `summary["disk"]` of the
    closure sweep.

The supervisor catalog now maps `trigger_reaper` and `drain_worker` to this
request; both stay **gated** for the supervisor (shadow records the proposal,
live mode never executes a gated tool). `host_health` also reports `disk_pct`,
`reap_ineffective` and the last reaper run's age. Playbook class
`host_disk_full` reads those first.

Known limits: a worker heartbeat whose storage-layer metadata merge read the
row before the request was written can drop the request; the doctor asks again
after its per-host interval because the worker never reports it honoured. A
worker on the old line ignores `directives` (the doctor then escalates after
two unanswered intervals if the disk stays above 92%). Tests:
`test_doctor_proactive_reap_20261103.py`.

Rollback: `HIVE_DOCTOR_REAP=0` stops the doctor half (nothing else changes;
`HIVE_DOCTOR_PROACTIVE=0` stops it with the rest of the proactive work).
Revert the commit to remove the bus route and the heartbeat `directives`;
stored `reap_requested_at`/`drain_requested_at` keys in agent metadata are
inert without it. A host the doctor drained is resumed by removing
`~/.config/hive-worker/drain` on it, as before.
