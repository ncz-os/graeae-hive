# Review caps, answered families, comment verdicts, strong block (2026-11-14)

Four changes to the review loop. Two are on for everyone, two are behind switches (default off).

## Not switch-gated (live on deploy)

| change | value | where |
|---|---|---|
| row backstop `HIVE_REVIEW_MAX_PER_ROW` | 24 -> 96 | `review_dispatch.MAX_REVIEWS_PER_ROW` |
| per-head cap `HIVE_REVIEW_MAX_PER_HEAD` | new, 12 | dispatch (`dispatch_needs_review`) AND the admin `/review` path |
| answered-family preference | a family with a `done` verdict at the head is not asked again while another family can take it | `decide_reviewer` |
| `review_timers` evidence | written whenever a family answered (`answered_families`) | decision `inputs` |

Consequences to expect on the first tick after deploy:

- Rows held at the old 24-review cap become reviewable again for a NEW head (the cap is per delivered head now;
  96 is only a runaway backstop for the row's whole life).
- A row with 12 or more non-cancelled reviews of its CURRENT head still gets no dispatch (`None`) and the admin
  path answers 409 `review_exists`. With `HIVE_REVIEW_REFUSED_MAX_S=0` (refused-review timer off) such a row parks
  quietly: nothing asks a person. The escalation ladder reaches a person only when `HIVE_CP_ESCALATION=on` (and
  in `dry_run` nothing acts at all). Watch the count of rows at 12 before turning the timer off.
- `review_timers` shows up in more decision rows (every row where a family answered), not only dead/stale ones.

What counts against a head: every review child whose brief names the head (`at HEAD <sha>`), or, when the brief
names none, whose own verdict names it; `cancelled` children never count. A child that names no head anywhere
(the doctor's `at HEAD (resolve and report)` briefs, legacy briefs) counts against NO head -- counted against
every head it would lock a row on each future head, turning the per-head cap into a lifetime cap. It still counts
toward the row backstop (96). A row with no delivered head counts every review.

Known, pre-existing, left alone: the admin cap check reads the children without `FOR UPDATE`, so two concurrent
`/review` posts can both pass at 11 and create a 12th and 13th review (TOCTOU). The cap is a runaway bound, not a
quota, so one extra review is harmless; a lock would be needed only if the cap ever became a quota.

## HIVE_CP_COMMENT_AS_APPROVE (default off)

A `comment` review resolves like the engine reads it (`hive.engine.verdict.normalize`):

1. the reviewer must be a NAMED model (`review_verdict.named_model`): no model or a placeholder (`(failed)`,
   `unknown`, `none`, `auto`, `null`) resolves to nothing -- the engine refuses a model-less verdict, and the merge
   gate's quorum accepts an approve that names no approver;
2. a child (or its evidence) that records a `failure` / `failure_reason` did not review: nothing;
3. the child's own engine reading `result.review_verdict` (approve | request_changes) wins;
4. else the findings the engine reads -- `review_evidence.findings`, `review_evidence.reviewers[].findings` and the
   confirmation pass's `confirm[*].findings` -- any critical/high (or `effective_blocking`) is request_changes;
5. approve only when at least one findings LIST is really present and none blocks. A `confirm: [{}]` entry with no
   `findings` key proves nothing, and no engine reading plus no findings list stays unresolved.

A comment read as an approve counts in `approve_models_at_head` only from a `done` child.

## HIVE_CP_STRONG_CHANGES_BLOCK (default off)

The speaking child's approve of the judged head is withdrawn when another reviewer, as its NEWEST finished verdict at
exactly that head, asked for changes and its strength is known and AT LEAST the approver's. This is NOT a fixed 0.80:
an approver with no score has floor 0, so any scored reviewer's request for changes blocks it; a 0.64 approver is
blocked by any reviewer scoring 0.64 or more. The approver's own later words, other heads, unfinished or failed
children and unscored objectors never count. When it fires, the strongest objector (newest on a tie) becomes the
child the row's facts are read from: `review_verdict`, `review_model`, `review_child`, `verdict_head` all name the
objector, so the lifecycle state (`review_changes_requested`), the facts, the escalation ladder's inputs and the
fix-round inputs agree.

## Gate-refused children (2026-11-14, with `HIVE_ENGINE_GATE=enforce`)

Review children the engine gate refused under enforce do not count toward the 96 row cap or the 12 per-head cap; they have their
own caps (`HIVE_REVIEW_MAX_REFUSED_PER_HEAD` 4, `HIVE_REVIEW_MAX_REFUSED_PER_ROW` 24) and typed evidence at the cap
(`review_gate_refused` on the parent, 409 `review_exists` on the admin path). With the gate off or in dry_run nothing is refused and
the counts are the ones above. Design and limits: `ENGINE-GATE-ENFORCE-ROLLOUT.md` section 0.5.
A re-asked review cannot exclude the host or route that was refused (no exclude list exists on a job): the refused caps bound the
cost, and `HIVE_REVIEW_REFUSED_MAX_S` must be set before stage 2 so a capped row reaches a person.
