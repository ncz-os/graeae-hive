# Escalation ladder (2026-11-14)

Operator: a stuck class turns red and says `escalated`, and nothing happens. This is the loop that makes it happen:
an SLA breach triggers the NEXT automatic remedy, and only when the ladder is exhausted does ONE typed, named-owner
question reach a person.

Code: `hive/cp/escalation.py` (loop `escalation`), table `hive/cp/escalation_policy.json`, handlers are the existing
live handlers registered for the new loop behind its own switch. Tests: `tests/cp/test_escalation_ladder_20261114.py`.

## What `escalated` meant until now

- `lifecycle.escalate_at` = `entered_at + OWNERSHIP timeout of the state` (`runner._deadlines`,
  `disposition.OWNERSHIP`: awaiting_review 180 min, stale_approval 120, review_changes_requested 120,
  merge_ready 60). Disposition-owned states have none.
- `GET /v1/cp/lifecycle` `rows[]` (`board_view.class_rows`) reports the earliest `escalate_at` of the class;
  `static/dashboard.js` paints the class `escalated` once that time has passed. It is a label.
- Nothing read the time. `needs_human` was 0, no person was named, no automatic action changed. The owner loops
  (reviewer, merge train, closure sweep) repeat their own first action every tick; when it does not land nothing
  tries something different. The only paths to a person were per-loop `ask_human` entries (disposition rules,
  review timers) that the decision logic turns into a named-human escalation (`decision_logic.escalate_verdict`).
- `closure_sweep`'s supersession pass already has hard age limits (`docs/control-plane/SUPERSEDE-AND-AGE-LIMITS-20261113.md`):
  proofs, `request_refresh`, a first `submit_review`. The ladder does not replace it; it runs after it, per class,
  and covers the cases that pass cannot (a second route, a fix round, a person).

## The ladder (defaults)

`sla` = the state's `escalate_at - entered_at` (the table pins them equal to `OWNERSHIP`), so rung 1 starts exactly
when the dashboard turns red. Rung k is due at `entered_at + after_sla * sla`; a state change restarts the ladder
(history counts only decisions made since `entered_at`).

| class (dashboard) | state | rung 1 (1 x SLA) | rung 2 (2 x SLA, 1 h after rung 1) | person (4 x SLA, 2 h after the last action) |
|---|---|---|---|---|
| WAITING FOR REVIEW | awaiting_review | `submit_review` on the next healthy route (a QUEUED review child is `reroute_review`d instead; a RUNNING child holds the row) | `submit_review` on a route of ANOTHER family, strong reviewers only | `ask_human` (orchestrator) |
| REVIEW AGAIN | stale_approval | `submit_review` at the current head, family other than the earlier reviews | same, strong only | `ask_human` (orchestrator) |
| FIX IN PROGRESS | review_changes_requested | `fix_round_same_branch` when a STRONG (score >= 0.80) request_changes sits at the current head, no live fix child exists and the round cap allows; otherwise a strong `submit_review` of the head | same options; a (head, round) already dispatched is never repeated | `ask_human` (orchestrator) |
| READY TO MERGE | merge_ready | by the merge train's latest decision: `conflict` -> `request_refresh` (merge train's own refresh job); `needs_approval` (needs_strong_review, advisory approve ...) -> `submit_review` at the floor the merge gate asks | `needs_approval` -> a strong review on another family | `ask_human` (orchestrator) typed by blocker |
| WAITING ON A PERSON / NEEDS YOU / FAILED / UPSTREAM PR / NEEDS REBASE | | not laddered: already a person, or owned by another stage (failed rows: `orphan_failures`; rebase: the merge train) | | |

Every action reuses a registered handler and its guards (`live_reviewer.submit_review`, `reroute_review`,
`fix_round`; `closure_sweep.request_refresh_core` over `live_mergetrain._submit_refresh`): lane B refusal, family
and review-base checks, the bus's own refusals (`review_exists`, `not_reroutable`), the idempotency keys
(`needs-review-followup:<job>`, `cp-fix-round:<job>:<head>:r<n>`, `refresh:<job>:<tip>`).

The route pick is the reviewer loop's own (`reviewer.candidate_routes` over the routes ledger: the open circuit
breakers, the engine room, the MiniMax Token Plan gate, the budget gate, the review policy order and tier floors,
author-family block), so the operator ladder (`HIVE_ZODER_LADDER`: MiniMax, Muse, MiMo only on a spent MiniMax
week, DeepSeek off-peak) is whatever that pick says; a route already used for the row (and, in rung 2, its family) is
excluded.

### What a rung may not do

- **A rung is bounded**: `max_attempts` executed live calls (default 1), `max_refusals` FAILED or REFUSED tries
  (default 2), `settle_s` after the previous action, and the executor's per-job cooldown
  (`HIVE_CP_LIVE_COOLDOWN_S`, 1800). A try that did not execute counts when it says something about the rung: a
  call that raised (`executed: false` with an error), a handler refusal (`review_exists`, `not_reroutable`,
  `author_family` ...) and a gate that will refuse the same call again (`action_not_allowed`,
  `action_not_executable`, `tier:`). A refusal that says nothing about the rung does not count: the switch is not
  `on` (`escalation_*`), a cooldown, a spent hourly budget, lane B. Spent rungs hand over to the next one and, last,
  to the person: a row whose bus answers 500 for two days, or whose action is not on the allow-list, ends as one
  typed question, never as a retry loop.
- **A failed try is retried only after `caps.retry_s`** (3900 s, and always longer than the recorder's hourly dedupe
  window: the recorder keeps ONE row per `(job, rule, action)` per hour, so a second refusal inside the hour would
  not be written, the count would stay at one and the handler would run every tick). Every try is recorded, counted,
  and a row costs the bus at most one call an hour per rung.
- **A row that IS its lane's branch** (`target_branch == head_branch`) gets no fix round, review or refresh from the
  ladder (`self_target` skips): a same-branch fix child would push straight onto the integration branch, bypassing
  review and the merge train, and the bus refuses every review of it (`review_base_is_head`). It goes to the person
  rung without spending tries. `live_reviewer.fix_round_spec` refuses it too (`branch_is_target`) whoever asks.
- **No head-of-line blocking**: a row in `retrying` / `settling` / `person_asked` takes no per-tick or per-repo slot,
  so five refused rows of one repository no longer freeze the ladder; the next rows are offered in turn.
- **Budgets**: per tick 5 actions, per hour 20 executed, per repository per tick 2, questions 2 per tick and 6 per
  hour (`caps` in the policy; env `HIVE_CP_ESCALATION_MAX_PER_TICK`, `_MAX_PER_HOUR`, `_MAX_PER_REPO`,
  `_QUESTIONS_PER_TICK`, `_QUESTIONS_PER_HOUR`), plus the loop's own `actions_per_hour` in `loop_control`. Classes take
  turns (oldest first within a class) so one long queue cannot starve another. What a cap holds back is `deferred` in
  the summary and decided the next tick.
- **No action** on: lane B repositories (`bus_client.exclusion_reason`, `HIVE_CP_LIVE_EXCLUDE_REPOS`, the same
  predicate the handlers and the executor use), report rows (`review:`, `verify:`, `triage:`), a row another row of
  its work item holds (`branch_items.holders`), a head already in the target (the supersession pass owns that close; a row that IS the lane branch is not "in" itself, as in the decision logic),
  a row with a question already open. A blocker with no wired remedy (`suite_unknown`, `suite_red`, `target_mismatch`,
  `unclassified`) has no rung: it waits, visibly, for the person window.
- **A blocker with no remedy is not guessed at.** Verification (`submit_verification`), `retarget_to_configured_branch`,
  `close_superseded_by_proof` need entries only their owner loop can build (verify-once ledger, lane facts, git proof
  seam); building them here would bypass their gates. They stay with their owners; the ladder asks a person for them
  once the window passes. See "Policy decisions needed".

### The person rung

Emitted only when every rung is spent or has nothing applicable and the row is past `human_rung.after_sla`: ONE
`ask_human` per row per state entry (history), `needs_approval`, `outcome.human` = the class owner (`orchestrator`, READY TO MERGE included:
its blocked rows are lane A merge decisions), `outcome.question` = row, class, age, the rungs executed, why each skipped rung did not
apply, the blocker; `outcome.evidence` carries the structured version. It goes through `decision_logic` like any loop's question (intake turns it into `decision_pending`, the disposition
tick decides it), with three differences for a ladder question (`decision_logic.Question.is_ladder`, loop
`escalation`; lane A decision 2026-11-14):

- **The default action is `hold`, never `abandon`.** The escalation names the person (`HIVE_DECISION_HUMAN`) with a
  deadline and `default_action: hold`. When the deadline passes with no answer the question simply stays open
  (rule `ladder_held`, recorded nothing, re-notified like any open question): the row is not closed, cancelled or
  requeued. A `done` parent holding a strong request_changes is never dropped by a timeout. With no named person
  configured the question stays pending (`no_named_human_held`), it is not abandoned.
- **The LLM judge is not asked.** Every automatic remedy was already tried; the judge's `abandon` / `retry` are not
  available for these questions. A fact still closes the question with its evidence (the row is merged, closed,
  gone from the bus, superseded by a newer row of its branch, the branch moved past the asked head): that is the work
  being finished elsewhere, not a timeout.
- A deterministic fact can still end a ladder question: the row is merged, closed, gone from the bus, superseded by a
  newer row of its branch (`_newer_on_branch`; a child of the row itself - the ladder's own fix round - never counts as
  newer), or the branch moved past the asked head. That is the work finished elsewhere, not a timeout, and it is
  recorded with its evidence.
- `outcome.ladder` (not `outcome.escalation`, which is the decision logic's named-person block) holds the ladder's own
  record, so the questions endpoint does not mistake an unescalated ladder question for an escalated one.

Capped (2 per tick, 6 per hour) so a burst (the deferred asks that start to surface once the stale-label fix lands,
about 100) is absorbed: the automatic rungs run first, the questions trickle out. Never for lane B.

That covers a NEW row. A backlog row, and a READY TO MERGE row the merge train already answers, is not a question of
its own: see "The person rung is a digest" below.

## The person rung is a digest (lane B decision 2026-11-14)

Why: the dry_run showed 62 distinct would-be questions at once (READY TO MERGE 43, FIX IN PROGRESS 16, WAITING FOR
REVIEW 3), rows up to 61 h old, 33 of them recorded under the old owner `operator`. 62 questions are not a hand-off,
they are a flood, and most of the READY TO MERGE ones are rows the merge train already classifies (suite red, target
mismatch ...) and a person cannot do anything about from a question.

What a row is, when the ladder reaches the person rung (rungs spent or not applicable, the person window passed):

| the row | goes to |
|---|---|
| NEW: first seen by the live ladder younger than `person_digest.age_s` (12 h) and no merge blocker below | its own `ask_human`, capped `questions_per_tick` 2 / `questions_per_hour` (env), exactly as before |
| BACKLOG: first seen already `>= age_s` old (the rows the first live tick finds) | the DIGEST |
| READY TO MERGE the merge train blocks for a classified reason (`person_digest.blocker_classes`: `suite_red`, `suite_unknown`, `target_mismatch`, `conflict`, `hold`) or is draining (a LIVE, EXECUTED train call within `merge_active_s` = 1 h: not a `wait`, not a `dry_run` record, not a refused call such as `action_not_allowed` / `budget_exhausted`, not a failed one: a row the train only re-proposes every hour is not draining) | the DIGEST, counted under that blocker (`draining` for the second case), whatever its age |
| a row with an open question (any loop), a lane B row, an operator-excluded repo, a report row, a held row | nothing (as before: ignored, never counted) |
| an unclassified or `needs_approval` READY TO MERGE row, no recent train attempt | the same as NEW / BACKLOG by age |

**The digest** is ONE `ask_human` per owner (`escalation:digest`, `needs_approval`, loop `escalation`), owner =
the class's `human` read from the CURRENT policy at ask time (a would-record that carried `operator` is never copied:
the digest of those rows names `orchestrator`). The owner is a LABEL (and half of the digest id): the PERSON who is
asked is `decision_logic`'s `HIVE_DECISION_HUMAN` (default `jperlow`); `orchestrator` is in `NOT_A_PERSON`, so it can
never be the named human. With no named person configured the digest stays open (`no_named_human_held`). Its `job_id` is the digest id
`digest:<owner>:<n>` (`n` = 1, 2 ... per owner): NOT a function of the date or of the policy digest, so neither a UTC
rollover nor a policy edit can mint a new one. The decision logic keys questions on `(loop, job_id)`, so it is one question
per id, held like every ladder question (default action `hold`, never `abandon`).

- First sentence (what the decision logic keeps, <= 240 characters): the count, class counts, the age of the oldest,
  the blocker counts (the lead is cut at 190 characters). Then the FULL-LIST PATH, then the 10 oldest rows: the path
  sits inside the first ~270 characters because the decision logic's resolution row keeps only 300 of the question
  (`source_question`). The person's escalation text also appends the path
  (`<digest id>: <sentence> Full list: <path> Decide (keep or note only) ...`) and the resolution row carries the
  digest's evidence (`top`, `full_list`, the counts).
- `outcome.evidence`: `rows`, `new_rows`, `by_class`, `by_blocker`, `oldest_h`, `top` (the 10 oldest: `job`, `class`,
  `age_h`, `repo`, `branch`, `blocker`), `owner`, `digest_key`, `age_threshold_s`, and `full_list`
  (`{decision_job_id, rule, field: "outcome.digest.rows", path: "/v1/cp/decisions?loop=escalation&job_id=<key>"}`).
- `outcome.digest.rows`: the covered rows in detail (`job`, `class`, `age_h`, `repo`, `branch`, `blocker`), the first
  1000 (a display cap); `outcome.digest.ids`: EVERY covered job id, uncapped. Coverage is read from `ids`, so a backlog
  larger than the display cap is still all marked digested and never forces a refresh. That decision record is the
  stable place the full list lives.
- Covered set: each owner has a ledger row in `escalation_ledger` (`job_id` `digest-owner:<owner>`) with the newest
  number, when it was asked, and the UNION of every row any digest covered (`{job: [entered_at, last seen day]}` plus a
  hash). A row is covered when ANY owner's digest covered it in its current state entry (a row that re-entered its
  state is a new row; a row that left is remembered 30 days). Covered rows are also marked `digested`
  (`RowHistory.digested`), so they are never asked individually, not even after the question is answered or the
  blocker clears. A restart, a decisions prune or a lost per-row ledger does not re-ask.
- A NEW id is minted ONLY when rows exist that no earlier digest covered AND at least `refresh_s` (24 h) have passed
  since the last digest was asked: `digest:<owner>:<n+1>`, with the counts of all rows still stuck (`new_rows` says how
  many are new). An unchanged backlog across a date change or a policy-digest edit is ZERO new asks; new rows inside
  24 h queue (`deferred.digest_refresh`, `digest: refresh_wait`) and ride the next refresh.
- Idempotent against a failed ledger write: the digest decision (the question) is the source of truth. If the ledger
  write failed after the question was recorded, the next tick re-derives the number, the time and the covered set
  from that decision and completes the ledger write; it never asks a second digest for the same rows. With both
  gone (decisions pruned and ledger lost) the rows are new again: the only case that re-asks.
- A digest names no job. `decision_logic` holds it (`Question.is_digest`: default action `hold` at the deadline and
  with no named person, the judge can only escalate it, `_default_action` and `_close_job_action` refuse it), and
  `POST /v1/cp/questions/<id>/answer` answers `422 digest questions take keep/note only` for any other decision
  (`abandon`, `retry`, `merge_ready_hint`); `answers.disposition_entries` never builds an action for a `digest:` id.
- `hold` is the merge train's latest decision naming a hold (the word `hold` / `held` in its rule or refusal). It is a
  LABEL for the digest only (`merge_hold` in the context): the train's blocker class (`needs_approval` ...) is left as
  `classify_merge_block` says, so the `submit_review` rung for `needs_approval` still runs before the person rung.
- A corrupt ledger row (a non-numeric `first_age_s`, a bad counter) is skipped and logged, and rewritten from the
  fresh sight; it never aborts the sync of the other rows. A policy number that is not finite (`NaN`, `Infinity`,
  which JSON allows) is a policy error like any other and the built-in defaults stay in force.
- Not a question for the caps: the digest takes no `questions_per_tick` slot and is not counted in the hour's
  questions (`hour_counts` skips it); the caps hold only individual questions.

**First sight.** `RowHistory.first_age_s` is the row's age the first time the ladder saw it in this state entry, kept
in `escalation_ledger` (`first_seen_at`, `first_age_s`, `first_mode`). A dry_run stamp is replaced by the FIRST `on`
tick, so the flip itself decides "backlog or news": rows already past 12 h at that tick are backlog, rows younger are
news and stay news as they age (they get their own question when their person window comes, 4 h / 8 h / 12 h by class).
A new state entry (`entered_at`) starts over. If the ledger cannot be written the first sight is the current tick.

**dry_run shows it.** The would-digest is ONE record `escalation:digest` (`action: decided`, `would_action: ask_human`,
`ladder.would: true`) instead of one would-ask per row, and `escalation:summary` carries:

| field | meaning |
|---|---|
| `digest` | `would_ask` / `asked` (emitted this tick), `standing` (covered by a digest already asked), `refresh_wait` (new rows, inside `refresh_s`), `none` |
| `digest_rows` | rows covered now: already digested plus new this tick |
| `digest_by_class` | `{class: rows}` |
| `digest_by_blocker` | `{blocker: rows}` for READY TO MERGE rows: the blocker class, `draining`, `hold`, `unclassified`, `none` |
| `digest_key` | the key of a digest emitted this tick |
| `deferred.digest_refresh` | new rows the 24 h refresh window held back (they queue for the next digest) |

A dry_run would-ask of a row that is NEWS (young at first sight) still holds that row (`person_asked`), as before; a
would-ask of a backlog row does not hide it from the digest (the old per-row would-records, owner `operator` included,
are history, not input). A would-digest never keeps the live digest from being asked.

`person_digest` (policy table; defaults above) is validated like the rest: an unknown key, an unknown blocker class or a
non-positive threshold falls back to the built-in policy with `policy_error`. `blocker_classes: []` turns the blocker
route off and the typed single-row blocker question (`BLOCKER_ADVICE`) comes back.

## Switches

| env | default | |
|---|---|---|
| `HIVE_CP_ESCALATION` | `dry_run` | `off`: the loop decides nothing. `dry_run`: per row, an observation (`action: decided`, `outcome.would_action`, `outcome.ladder.would: true`, `simulated: true`); no action, no question. `on`: real actions and questions. |
| `HIVE_CP_ESCALATION_POLICY` | packaged file | path of a policy JSON; an invalid file falls back to the built-in defaults and says so (`summary.policy_error`) |
| `HIVE_CP_LIVE_ACTIONS_ESCALATION` | empty (nothing may run) | allow-list: `submit_review`, `reroute_review`, `fix_round_same_branch`, `request_refresh` |
| caps | policy | the five names above |
| `person_digest.*` | policy | `age_s` 43200, `top` 10, `refresh_s` 86400, `merge_active_s` 3600, `blocker_classes` (see the digest section); no env override |

Execution also needs the `escalation` loop `live` in `loop_control` (it is created `off` with budget 0),
`HIVE_CP_ACTOR_URN`, and the handler's own check: each handler refuses with `escalation_dry_run` / `escalation_off`
unless `HIVE_CP_ESCALATION=on`. `HIVE_CP_FIX_ROUND`'s own switch (`HIVE_CP_LIVE_FIX_ROUND`) still applies.

## dry_run walks the whole ladder

A `dry_run` pass records its would-records as SIMULATED attempts and decides the next rung on the live history plus
those (`RowHistory.for_mode`): rung 1 for a row, rung 2 once its settle window (at least one hour past the recorder's
dedupe) has passed, then the person record (`escalation:<class>:person`, action `decided`, `would_action:
ask_human`; a BACKLOG row's person record is the single `escalation:digest` record instead, see the digest section). A row with a simulated record takes no slot until its next rung is due, so every row is shown, not the two
oldest. Simulated attempts are marked (`outcome.ladder.simulated`), never count toward the live ladder, the hourly
budgets or the question caps, and never become a real question: going `on` starts every row at rung 1. So the
observation step of the rollout can validate rung 2 and the question text before anything is live.

## Strong reviewers only

A rung with `strong_only` is enforced by the pick (`candidate_routes(min_strength=max(floor, caps.strong_min))`,
default 0.8): an unscored or weaker route is never offered for it, whatever the review policy says. The same
`strong_min` decides what a "strong request_changes" is for the fix rung (at the CURRENT head: a strong verdict at an
older head is not one).

## Progress that survives the prune

The decisions table is pruned (default 7 days) and a row stuck longer lost its history, so rung 1 fired again and
the person was asked again. The ladder keeps the live facts per row (rungs executed, failed tries, last times,
routes and families used, fix rounds, asked, the digest key that covers the row, and its first sight) in `escalation_ledger`, refreshed from the decisions on every tick and
valid for one `entered_at` (a new state starts over). A row that is still a candidate is refreshed daily, so a
still-stuck row never ages out; only a row that LEFT is dropped, 30 days after it left. The decide writes only this
table.

## Reading it

- `GET /v1/cp/decisions?loop=escalation`: rule `escalation:<class>:r<k>` (action = the real action live, `decided`
  in dry_run) or `escalation:<class>:person`; `outcome.ladder = {row, class, rung, action, age_s, sla_s, would}`,
  `outcome.skipped` (rungs that had nothing to do and why), and `escalation:summary` per tick with the counts
  (`candidates`, `by_class`, `acted`, `asked`, `waits`, `skips`, `ignored`, `deferred`, `policy`, and the digest fields
  `digest`, `digest_rows`, `digest_by_class`, `digest_by_blocker`, `digest_key`). The digest is `escalation:digest`
  (`job_id` = the digest key).
- `GET /v1/cp/lifecycle`: each `rows[]` class gains `escalation_rung` (highest), `escalation_action`,
  `escalation_at` (when), `escalation_next` (the next rung's action), `escalation_would` (true while the newest is a
  dry-run record) and `escalation_rungs` (rows per rung); each listed job gains `escalation_rung/action/at/next/would`.
  The dashboard shows `rung 2: submit_review 5m ago` instead of the bare `escalated`; `escalated` alone now means
  "past its SLA and the ladder has not acted".
- An invalid policy (a typo in a state, a blocker, a parameter, a cap or a triage class) is never applied silently:
  the loader logs an error, the built-in defaults stay in force, `escalation:summary` carries `policy_error` and the
  alert `escalation_policy_invalid` (high) is raised until a valid file is read.
- Replay: the loop is in `decision_inputs` (`ROW_INPUT_LOOPS`, `ENV_INPUT_LOOPS`, `BUS_ROW_INPUT_LOOPS`): rows, bus
  rows and every `HIVE_*` read are journaled. The store reads (ladder history, open questions, route ledger, merge
  decisions) are not journaled; `scripts/cp_replay_log.py` classes a difference they cause `store_dependent`. The
  git port's target tip is not available offline: a `request_refresh` rung replays as `no_git_port`.

## Rollout

1. Deploy the runner and the bus (the dashboard fields). Nothing changes: the loop is created `off`, budget 0.
2. `UPDATE loop_control SET mode='dry_run', actions_per_hour=20 WHERE loop='escalation'` (the cp store), leave
   `HIVE_CP_ESCALATION` unset (`dry_run`). Read three ticks: `GET /v1/cp/decisions?loop=escalation`,
   `escalation:summary` (`acted` is what `on` would do per tick, `skips` why the rest cannot), the class table on the
   dashboard (`would run`). Spot-check five rows per class: the route, the family, the fix round, the refresh tip.
3. `HIVE_CP_ESCALATION=on`, `HIVE_CP_LIVE_ACTIONS_ESCALATION=submit_review` only, loop `live`, `HIVE_CP_ACTOR_URN` set,
   `HIVE_CP_ESCALATION_MAX_PER_TICK=2`. Watch `live_executed`, the `live_refusals` map and the bus rows for one hour.
   (`on` with the loop in `dry_run` already records real-action entries and the person questions; do step 3 only with
   the loop live.)
4. Add actions one at a time, an hour apart: `reroute_review`, `request_refresh`, `fix_round_same_branch`. Raise the
   caps to the policy defaults last.
5. The person rung needs no allow-list (it is a question): it is live as soon as `on` is set. The backlog is ONE digest
   and only NEW rows are individual questions; see the flip checklist below. If the first burst is still too large, lower
   `HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR`.

### Flip checklist (`HIVE_CP_ESCALATION` unset -> `on`)

The built-in cap stays `questions_per_hour` 6; the FIRST live hours run at 2 by environment, not by a changed default.

1. Before: read `escalation:summary` in dry_run: `digest` is `standing`/`would_ask`, `digest_rows` ~= the backlog,
   `digest_by_class` / `digest_by_blocker` look right, no per-row `ask_human` would-records are new. `GET
   /v1/cp/decisions?loop=escalation&job_id=<digest_key>` lists every covered row.
2. Set `HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR=2` (and leave `_QUESTIONS_PER_TICK` at its 2) in the runner's environment
   together with `HIVE_CP_ESCALATION=on`. Same semantics as any cap env: an integer >= 0 overrides the policy.
3. Restart the runner. The FIRST live tick stamps every candidate row's first sight in mode `on`: rows already >= 12 h old
   are the backlog (one digest, asked once, named `orchestrator`), younger rows are news (at most 2 questions an hour).
4. Check after the first live tick: exactly one `escalation:digest` decision with action `ask_human`/`decision_pending`
   and `outcome.evidence.rows` ~= the dry_run `digest_rows`; `escalation:summary.asked` <= 2; next tick `digest:
   standing`, no new digest; every covered job shows `waits.digested` in the summary.
5. A day later: no second digest unless `deferred.digest_refresh` showed new backlog rows, and then only >= 24 h after
   the last one (`digest:<owner>:2`). A date change or a policy edit alone asks nothing.
6. Raise `HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR` (or drop the env for the policy's 6) once the individual questions are
   being answered.
7. Rollback is unchanged (`HIVE_CP_ESCALATION=dry_run`): the open digest stays open like any question; its rows stay
   `digested`, so going `on` again does not re-ask them (a new `digest:<owner>:<n+1>` only on new backlog rows, >= 24 h on).

## Rollback

- Immediate: `HIVE_CP_ESCALATION=dry_run` (handlers refuse at once; no new question), or `off`.
- Per action: remove it from `HIVE_CP_LIVE_ACTIONS_ESCALATION`.
- Whole loop: `UPDATE loop_control SET mode='off' WHERE loop='escalation'`.
- Nothing is destructive: a review, a fix round and a refresh are idempotent bus jobs the owner loops would also
  create, and cancelled by the same paths (`cancel_review_child`, the over-limit rule). A question is withdrawn like
  any decision-logic question.

## Refused bus listing

When the tick's `/v1/jobs` read failed, the ladder fails closed (no fix round, `fix_round_same_branch:bus_rows_unavailable`
in `skips`) and the `escalation:summary` decision carries `bus_error` (exception type + message, secrets redacted, at
most 200 characters, cut to 1000 characters, percent-decoded and NFKC-normalised, then redacted by the repo issuer-shape filter plus URL-userinfo, Authorization, key=value (quoted values to the closing quote), spaced-token, bearer, query-string and long-opaque-run passes (every pattern bounded, none backtracks) before the 200-character cap; look-alike keys from another script are not folded; also in its inputs, so the refused tick is not deduped against a clean one). A clean tick has no
`bus_error` key; the next healthy tick plans normally.

READY TO MERGE questions typed by blocker (`suite_red`, `target_mismatch`, `suite_unknown`) name the blocker, the merge
train's reason and the one thing to do. `unclassified` is what `supersede.classify_merge_block` returns when the merge
train has no decision on record for the row, or its latest decision matches none of the known blocker names (and is not
`needs_approval`); that question keeps the generic wording.

## Policy decisions (lane A, 2026-11-14)

1. **A fix child that runs for hours: held, never cancelled.** FIX IN PROGRESS rung 1 holds while a live fix child
   exists (`fix_child_running`); the ladder never cancels an author job. The person rung handles a fix that never
   finishes (one typed question, default hold).
2. **Verification, retarget and close-by-proof blockers stay person-typed.** `suite_unknown` / `suite_red` /
   `target_mismatch` / `unclassified` on READY TO MERGE have no ladder action: the owners are the verifier
   (`submit_verification`, the verify-once ledger), the merge train (`retarget_to_configured_branch`, lane facts) and
   the closure sweep (`close_superseded_by_proof`, the git proof seam), and they hold entries only they can build.
   Planned follow-up (not in this change): a hook that lets those loops read the ladder's rung for a row
   (`escalation_rung` among the row facts) to lift their own per-row cooldown or caps one step, so the owner acts
   again with its own gates instead of the ladder bypassing them.
3. **The default at the question deadline is hold** (above); a test pins that an unanswered ladder question never
   leads to abandon, through the rules, the judge, a missing named person and the step.
4. **Replay limit accepted.** The ladder's store reads (history, open questions, route ledger, merge decisions) are
   not journaled and the git target tip is unavailable offline; `scripts/cp_replay_log.py` classes the resulting
   differences `store_dependent` and a `request_refresh` rung replays as `no_git_port`.
5. Policy owner names `orchestrator` (lane A) and `operator` are labels on the question (both are in `NOT_A_PERSON`); the person who sees
   `/v1/cp/questions` is `decision_logic`'s configured named human (`HIVE_DECISION_HUMAN`, default `jperlow`).
