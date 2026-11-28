# When the review job advances the branch — decision, proof, adoption

**Status:** delivered. The doctor names the fact that decides an advanced head,
proves it from the bus record and a read-only mirror, and **adopts** the head
when all five conditions hold. It is a remediation, so `DRY_RUN` and
`REMEDIATE_ENABLED` gate it — with remediation off nothing moves. No review
check is weakened.

## The rows

Live 2026-11-05/06: nine rows read

> approved, but the review job advanced the branch: reviewed head X differs
> from delivered head Y; a human or the owner must confirm the branch tip
> before merging

The verdict is an **approve of the commit the review job itself pushed**. The
child's base was the delivered head, so the branch is one fast-forward from
`merge_ready` — and the old sentence did not say *which* confirmation was
missing, so every row waited for someone to re-derive it from git.

(Why a read-only review pushed at all is the Codex delivery bug, job
`01a1a945-7580`; the doctor's job here is to judge the result, not to excuse it.)

## The decision — `hive/workers/doctor_advance.py`

A pure decision over the facts; `ADOPT` only when all five hold:

1. **the approval names the advanced tip** — the verdict's head IS the reviewed
   head (an approve of the delivered head is not an advance);
2. **the author branch tip IS the reviewed head** — the branch really moved;
3. **the reviewed head descends from the delivered head** — a fast-forward,
   never a rewind or a force-push;
4. **the review job pushed the reviewed head** — its `remote_sha`, not a local
   commit only it has;
5. **the delta is test/doc-only, or only the paths its own findings named** — a
   read-only review may not change product code and then approve itself into the
   merge lane.

Anything the row cannot prove is `ask_human` naming that fact, never a guess.

## The proof

The facts that decide an advance live on the review **child**, and the doctor
reads only the parent, so the bus records two of them at reconcile time
(`review_evidence.advanced_from`, `review_evidence.child_pushed_head`).

The **descendant check is always a git read** — `advanced_from` says which base
the child *started* from, and a child that rewrote history can push a head that
does not descend from it, so base equality is evidence, never proof. With no
mirror answer the descendant stays unproven and the row goes to a person.

What only git can answer (the branch tip, the delta, the ancestry) comes from
the same read-only mirror the head-match rules use
(`doctor_head_match.mirror_checkout`, `refs/heads/*`).

## The adoption — `doctor._adopt_advanced_head`

Runs first in `ensure_review_followup` for a row whose evidence says
`child_advanced_branch`. On `ADOPT` it PATCHes the row so **`result.head_sha`
becomes the reviewed head** (appended to `commits`, with
`advance_adopted {from, to, files, review_job_id, reason}` and a `doctor_reason`
that says why). The next reconcile then sees evidence that covers the head, and
the row can leave `needs-review`.

Boundaries:

* **idempotent** — once the head *is* the approved tip there is nothing to adopt;
* **gated** — `DRY_RUN` and `REMEDIATE_ENABLED`; with remediation off the row
  keeps its old answer;
* **never lane B** — an excluded repository is never touched;
* **never a rewind** — condition 3 is a descendant check, not a head compare.

## What stays a person's

* any advance that misses one of the five conditions — the reason names it;
* the review job that pushed at all (the Codex delivery bug).

## What the doctor says

`doctor_closure.doctor_next_for` reports the row as `review_advanced_branch`
with the operator as owner, reading `ctx["advance_*"]` facts when the sweep has
them, so a row that is not adopted still says exactly what is missing.
