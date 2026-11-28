# A cancelled row with an intact branch and an exact-head approve (design, 2026-11-15)

Live 2026-11-14: mnemos jobs `01a1db4f` (FB797), `01a1dbbd` (FB791), `01a1dc0f` (FB787) read `status=cancelled` on the bus
although their branches (`freebuff/FB797-20261107` 67e084a7, `FB791` 56718659, `FB787` fc4e06ac) are intact and Lane B
recorded exact-head approvals at those heads. This note says what the correct behaviour is, why the train could not see
the approvals, and the documented way back. Nothing here is automated; the decision to bring a row back is a person's.

## Why a cancelled row hides a valid approve

* `hive/cp/lifecycle.py:154` `CLOSED_STATUSES` contains `cancelled`: the lifecycle derives state `closed` and every loop
  that reads a candidate (merge train, verifier, reviewer) takes its rows from the review-chain states, so a closed row
  is not a candidate however good its review evidence is. The evidence is still on the row; nothing reads it.
* The approve is at the BRANCH head, but these rows record the wrong head. The worker pushed a local branch named
  `ARGONAS` (worker line branch `hv/lane-a-worker-push-ref-guard-20261115`: the finalizer pushed any branch that was not the repository default) and recorded
  `head_sha=9ca5f5fc` / `remote_ref=refs/heads/ARGONAS` (FB797), `6ddf5f26` (FB791), `e87603c3` (FB787): the approve
  names `67e084a7`, the row names `9ca5f5fc`; even a live row would read "approve at another head".
* Who cancelled them is NOT recorded on the rows: no `close_reason`, no `closure_evidence`, `failure_reason` is still
  `reviewer_unavailable`, `last_update_at` is the worker's terminal write plus ~47 s, and none of the control plane's
  decision logs for the three jobs (closure_sweep, disposition, merge_train, reviewer, verifier, author_gap) holds a
  cancelling action: the live allow-lists could not have produced it without writing evidence
  (`close_superseded_*` and `close_empty_diff_parent` always write `closure_evidence`). The remaining writers are an
  admin/orchestrator reclassify or PATCH (`hive/bus/routers/admin.py` reclassify, `jobs.py` submitter cancel) and the
  worker's own terminal patch. The bus `job_audit_log` row (`actor_urn`, `patch`) names the actor: on PYTHIA
  `SELECT ts, actor_urn, old_status, new_status, patch FROM job_audit_log WHERE job_id IN (...) ORDER BY ts` (not read
  here: the bus was read-only for this lane and the database credentials are not readable from the lane account).

## Correct behaviour

1. A `cancelled` row is closed work. The control plane never moves it back on its own: a cancel is an actor's decision,
   and the loops cannot tell "cancelled because it was wrong" from "cancelled because it was a duplicate".
2. A person (or an orchestrator acting for one) can bring it back, with evidence, when ALL of these hold:
   * the head branch exists on the repository host and its tip IS the head the approve names (`git ls-remote`);
   * an exact-head, non-author-family structured `approve` is on the row (`result.review_evidence` /
     `hive_reviews`) at that tip;
   * no newer open row owns the branch (`GET /v1/cp/lifecycle`) and the work is not already in the target (the
     supersession pass would close it instead);
   * the repository is not lane B.
3. The row goes back as `needs-review`, with the delivered head repaired in the same compare-and-set so the approve and
   the row name the same commit. The reviewer, verifier and merge train then treat it like any delivered row.

## The documented path (exists today; no new code)

`POST /v1/admin/jobs/reclassify` (orchestrator actor, `hive/bus/routers/admin.py`; `needs-review` is an allowed target and
`fields` is merged into the result in the same compare-and-set):

```json
{
  "job_ids": ["01a1db4f-13bd-722f-ba7c-e8f81f86526a"],
  "status": "needs-review",
  "reason": "resurrected: exact-head approve at 67e084a7, branch intact, cancelled without a recorded cause",
  "expected_status": "cancelled",
  "fields": {
    "head_sha": "67e084a784c685976d794f542e901a9b4adb327b",
    "remote_sha": "67e084a784c685976d794f542e901a9b4adb327b",
    "remote_ref": "refs/heads/freebuff/FB797-20261107",
    "branch": "freebuff/FB797-20261107",
    "resurrected_from": {"status": "cancelled", "recorded_head": "9ca5f5fc4f62a06e64abb0804d0c3f36834a0d2b"}
  }
}
```

The bus then dispatches the review of the judged head (`dispatch_needs_review`, `admin.py` after the status move), so the
row re-enters the chain at `awaiting_review` and reaches `merge_ready` through the ordinary gates (tier floor, verifier,
secret gate, lane policy). Order for a batch: repair and resurrect rows of ONE branch lineage together; do not
resurrect a row whose branch tip differs from the approved head.

## What is deliberately not built

An automatic "resurrect when the evidence matches" sweep. The three rows show why: their cancel has no recorded cause, so
the sweep could not know whether it would undo a deliberate decision. When the cancelling actor is known (job_audit_log)
and the cause was a defect now fixed (the stray `ARGONAS` push, the attribution false positive), resurrecting the batch
is a one-off orchestrator action with the body above, not a loop.
