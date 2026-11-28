# Waiting vs stuck

Operator, 2026-11-07: "32 jobs are showing in the dash as 'stuck' but are they really stuck or just awaiting
review? we need a better definition of 'stuck' versus 'waiting' in a queue for action to be taken."

Every in-flight row has exactly one flow state. It is computed in one place, `hive/cp/flow_state.py`, and
served by `GET /v1/hive/triage` (each row's `triage.flow_state` and `triage.flow`, plus a top-level `flow`
count) and by `GET /v1/cp/lifecycle` (on each listed job, plus `flow` per phase and overall).

| flow_state | means | example |
|---|---|---|
| `waiting` | in a queue with a named owner loop and a next action due within the state's SLA | `awaiting_review` for 40 min: the reviewer loop submits the review next |
| `active` | a worker is running it (the row, or its review/verify child) and the claim lease is alive | review child running on CERBERUS |
| `stuck` | no progress past the SLA; or no owner or next action (owner loop off, a person with no escalation); or a retry cap with no decision; or a broken dependency or base; or a claim past its lease | `merge_ready` for 16 h, the merge train refusing `tier:needs_approval` and nobody asked |
| `needs_you` | only an escalation the decision logic set, naming a person and a deadline (after it, the default action runs) | decision logic escalated to `jperlow`, default `abandon` in 12 h |

Every row carries `flow_state, reason, sla_s, due_at, owner_loop, next_action, since` (`human` and `held_by`
when they apply). `since` is the last measured progress: the later of the row's entry into its lifecycle state,
the last executed action any loop took for it (a refused or observed decision does not count), and its live
child's claim. `due_at = since + sla_s`.

## SLA per lifecycle state

| state | owner | SLA |
|---|---|---|
| queued / placing | placer | 30 min / 15 min |
| authoring | worker | 2 h |
| verifying | verifier | 90 min |
| awaiting_review, stale_approval | reviewer | 2 h |
| blocked_infra | reviewer | 3 h |
| review_changes_requested | worker | 2 h |
| merge_ready | merge_train | 1 h |
| stale_base, needs_human | a person | stuck unless escalated |
| lane_b_hold | lane B owner | none: always `waiting`, never acted on |

Override one with `HIVE_FLOW_SLA_<STATE>_S`, for example `HIVE_FLOW_SLA_AWAITING_REVIEW_S=5400`. A retry cap
handed to the decision logic (`decision_pending`) waits for it until `HIVE_DECISION_PENDING_MAX_S` (1 h) from
the question's first record, then it is stuck.

## Rules that keep the count honest

- A held row (`superseded_on_branch`, `branch_in_flight`: another row of the work item carries the branch)
  takes the flow state of its holder. One work item is never counted twice.
- The board counts work items (`repo` + branch root, `-rN` suffixes removed), and an item takes its worst
  row: needs_you > stuck > active > waiting. A failed row that the disposition closed is the item's state only
  when the item has no other open row.
- The retired doctor's scenario notes (`result.triage`, S1/S6) do not decide anything. A resolved note is
  ignored; a row the control plane holds in a lifecycle state takes that state's category.
- `triage.needs_human` means `flow_state == needs_you` (lane B keeps its own flag).
- The dashboard's STUCK card shows the bus's `flow.stuck`; waiting and active items are the pipeline.

## Review refused by the bus

When the bus answers `review_exists` to every review the reviewer loop asks for, for longer than
`HIVE_REVIEW_REFUSED_MAX_S` (2 h) with no review created since, the row's review cap is spent. The reviewer
then treats the head budget as spent and asks once (`review_attempts_exhausted`), and the decision logic
decides it. Before this, `01a1af43-6371` sat for 14 h while every tick's refused submit was deduplicated
into silence.

## Kill switch

`HIVE_FLOW_STATE=off`: no flow fields, no `flow` counts, and the triage categories are exactly as before.
`HIVE_REVIEW_REFUSED_MAX_S=0` turns off the refused-review timer.

## Replay

`python3 scripts/flow_replay.py [--bus URL] [--json OUT]` reads the live bus (nothing is written) and prints
the old STUCK count next to the new per-work-item counts, row by row.
