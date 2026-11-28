# Stuck-closure fixes 1 and 2 (2026-11-14)

Read-only triage 2026-11-14 03:10Z found systemic blockers behind the oldest rows of the review chain. Both fixes
below ship inert (dry-run or switch off) and are flipped by the orchestrator after review.

## Fix 1: report rows nobody owns (`close_settled_report`)

11 of 53 `WAITING FOR REVIEW` jobs (the oldest 167 h) were `review:*` / `triage:*` rows that are never reviewable:
the reviewer says `review_not_eligible`, the closure sweep said "report row settles with its parent", the parent was
done or purged (404) or there was none, and the disposition said "awaiting_review belongs to the reviewer loop".

`hive/cp/closure_sweep.py` now settles them, as the port of `doctor_closure.settle_reports` (revised after lane B's
review so that it follows the doctor's rule exactly). The row is cancelled (`failure_reason: report_settled`,
`closure_evidence`) when, and only when:

* a `review:` child whose parent is `failed` / `failed_completion` / `cancelled` / `dead-letter` (NEVER `done`: on
  this bus `done` is a delivered in-chain status whose review chain may still wait on the child) and the doctor's own
  `superseded_child_reason` lets it go (the child is not the parent's `review_job_id`, its strong-review job or an
  unconsumed `auto_review_job_id`, and holds no structured verdict the parent has not consumed or recorded):
  `settled_report:parent_terminal`;
* a `review:` child whose parent the bus no longer has (`404` whose body says `job not found`):
  `settled_report:parent_missing`;
* a PARENTLESS `triage:` row whose sampled failure (the id in its description) has left `failed` / `dead-letter`
  (`settled_report:triage_sample_left_failed`) or was purged (`settled_report:triage_sample_purged`). A triage row with a
  parent, one whose sample is still failing and one without a sample id are a live escalation or not the doctor's
  settle: never. A parentless `review:` row is not settled either (the doctor has no rule for it).

Every branch also waits for the doctor's age (`HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS`, 6 h): a parent that failed a
minute ago may still be retried.

Never: a row with a live child (a non-terminal child, `done` included, or an untrusted listing), a lane-B row or
parent, a parent or sampled failure that cannot be read (a failed read is not "gone"; a 404 without the bus's
`job not found` detail, such as a proxy's, is not "gone" either: `runner.bus_get_job`), a report whose age cannot be
read, a `verify:` row. The handler re-reads the parent (or the sample) and the children at write time, re-applies the
doctor's guard, re-checks the age from the row id, and writes with `expected_status` plus the six-field
compare-and-set. At most `HIVE_CP_SETTLE_REPORTS_PER_TICK` (25) close per tick and `HIVE_CP_SETTLE_REPORTS_PER_HOUR`
(60) per rolling hour by this loop (counted in-process: a restart resets it; the executor's hourly budget also applies).

Follow-ups (lane B's review of the deployed inert code, same day):

* **The handler decides on the bus row, re-read by id.** The executor hands a handler the tick's LIFECYCLE row
  (`job_id`, no `id`, no `result`, no `description`; `runner.lifecycle_rows` + `EXTRA_COLUMNS`), so the doctor's
  `superseded_child_reason` saw an empty child id (its "already consumed" branch then settled a child the parent still
  named as `review_job_id`) and the triage `sample_mismatch` check never ran (no description). `close_settled_report`
  now re-reads the report row at write time (`_require_child`, the same strict read as the parent: only a 404 whose
  body says `job not found` is "gone" -> `job_gone`; any other failure -> `child_unreadable`, fail closed) and passes
  THAT row to the guard and to the sample check. A re-read row that is no longer `needs-review`, is lane B, has another
  parent (review proofs) or a parent (triage proof) is refused. The triage sample check is now strict: the re-read
  description must name exactly the entry's sample, and one that names none, or two different ones, is a
  `sample_mismatch` refusal.
* **`HIVE_CP_SETTLE_REPORTS_PER_HOUR` fails closed.** Unset = 60. A value that is SET and unreadable (`abc`, empty,
  negative, `inf`, `nan`) is `0` (closes nothing) with one WARNING per value; a readable one is capped at 600 (`1e9`
  is a typo). The loop's rolling stamps never forget a settle that is newer than `now` (a replayed or older `now`
  used to prune them: 60 future stamps counted 0); only stamps a full hour old or older are dropped.
* **`triage_sample_id`** (`hive/workers/doctor_closure.py`, shared with the doctor's settle) returns an id only when
  the description names exactly one distinct `Sample failed job id:`; two different ids are unreadable and the report
  is kept, never settled on the first one found.

Flip: add `close_settled_report` to `HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`. Until then the sweep records each close as
a dry-run observation (`closure_sweep:settle_report`).

## Fix 2: a stale `failure_reason` label no longer hides an ask (`HIVE_CP_STALE_LABEL_ASKS`)

91 of 164 chain rows carried `failure_reason == "reviewer_unavailable"`, the author loop's label from an earlier
attempt, on a row that had since been delivered. `remedy_tick.defer_transient_asks` read it as a live reviewer outage,
so every ask about them became `transient_retry:reviewer_unavailable` / wait.

`HIVE_CP_STALE_LABEL_ASKS=off|on` (default `off`: today's behaviour, exactly). `on`:

* on a row the bus holds as `needs-review` or `done`, a transient `failure_reason` is ignored (the delivery is the
  later successful author turn) unless nothing is delivered and the row entered its state within
  `HIVE_CP_STALE_LABEL_WINDOW_S` (3600 s); the row's other facts (`final_verdict`, `triage_class`, ...) still defer;
* `verification_exhausted`, `supervisor_no_doctor_next`, `unknown`, `repo_not_configured:ask`, `target_mismatch:ask`,
  `no_exact_target:ask`, `merge_train:refresh_cap` are never deferred as transient (beside `review_overreach`,
  `clobbered_branch`, `needs_review_stuck`);
* the backlog (~100 asks) reaches people at most `HIVE_CP_STALE_LABEL_ASKS_PER_TICK` (10) newly surfaced per tick; the
  rest stay deferred (marked `stale_label_throttled`) and are let through on later ticks; an ask already surfaced by
  the process is not counted again, one `(job, rule class)` counts once.
