# Codex delivery gate: severity rule, rescue ref, stranded alert (J12)

Date: 2026-11-23. Punchlist J12; operator incident 2026-11-23.

## What broke

A Codex job whose inline review returned `request_changes` delivered NOTHING:
the worker-owned delivery gate refused the task-branch push for ANY finding,
low and info included. The result carried `finalizer.status =
skipped_codex_delivery`, `pushed = false`, failure reason
`codex_delivery_failed`, and the commit existed only in the job workspace
(a `.hive-stranded` marker, no alert). Three jobs lost 8-12 files each when
their workspaces were cleaned.

The control plane's rule is that only high, blocker and critical findings
block (`hive/cp/reviewer.py`, BLOCKING_SEVERITIES / NON_BLOCKING_SEVERITIES).
The worker gate did not apply it.

## What changed (deploy/hive_worker.py)

1. **Same severity rule as the control plane.** The worker gate mirrors
   `hive/cp/reviewer.py` BLOCKING_SEVERITIES (a test pins the two together):
   only high, blocker and critical findings block a delivery; low, medium and
   info findings never block the push. An unknown severity fails closed, as
   the control plane's rank does.
2. **A completed review is required to push.** The gate checks
   `review.status == "ok"` with a verdict in the explicit completed set
   `{approve, comment, request_changes}` (spelling normalized: case, dashes and
   spaces folded, mirroring `hive.engine.verdict`) before it can treat findings
   as non-blocking. Zero findings still counts as completed. Any OTHER verdict —
   a sentinel such as `reviewer_unavailable` or `error`, an arbitrary word, or
   empty — is **not** a finished review even when `status == "ok"`, and fails
   closed. A failed, errored, empty, missing or non-completed review is never
   pushed to the task branch and never marked delivered; it is handled like a
   blocking review (rescued, refused) with `gate.decision = "review_failed"`.
3. **Push before the gate can strand work.** After the worker commit and the
   inline review, a delivery whose findings are all non-blocking pushes the
   task branch (with upstream tracking) before any strand/discard decision.
   Task branches only: protected/default branches (main, master, rollout/,
   deploy/, deployment/) stay refused exactly as before. If the task-branch
   push itself fails, the delivery records the real push error (`error` /
   `failure_reason = "push_failed"`), never a stale review-rejection message,
   sets `gate.decision = "push_failed"` (not `pushed_non_blocking`), and still
   rescues the commit to the holding ref.
4. **Rescue ref before any discard.** A blocking review (or failed review)
   keeps the task branch task-only, but the commit is pushed to
   `refs/heads/<branch>-rescued[-<job_id>]` on the repository host first, and
   `rescued_ref` is recorded in the job result. The work is never lost even
   when the delivery is refused. The push is forced and, for a named job, the
   ref carries a per-job suffix, so a retry with a diverged commit updates the
   rescue ref instead of being rejected as non-fast-forward.
5. **Bus-visible stranded record.** When a delivery is stranded anyway, the
   job result carries `stranded_delivery` (workspace host, workspace path,
   branch, reason, rescued_ref, alert_posted) and a `fleet.alert` message is
   posted to the bus; `hive/bus/routers/messages.py` emits every published
   message as an event, so the strand is visible on the event feed, not only
   as the local `.hive-stranded` marker (which is kept). A delivery whose
   `push.pushed` is already True (the sidecar's `review_unavailable` push for
   a later review) is never misrecorded as stranded: the work is remote, not
   local-only. The record uses the job's computed `failure_reason` (written
   into `result` before the strand call) rather than a fallback string.
6. **`review_unavailable` rescues a failed push.** The early return that keeps
   the sidecar's push now requires `push.pushed is True`. If the sidecar push
   failed (or is absent) while review was unavailable, the committed work is
   local-only, so the gate falls through and rescues it to the holding ref
   instead of stranding it.
7. **No false alert for a refusal with no work.** A `protected_branch_refused`
   gate only counts as stranded work when the workspace actually has commits
   beyond the baseline, a tracked change, or untracked files. A read-only job
   or one that failed before modifying anything no longer writes
   `.hive-stranded` or posts a `fleet.alert`. The specific delivery
   `failure_reason` (`push_failed`, `review_not_approved`) is forwarded to the
   row and the stranded record instead of being overwritten by a generic
   `codex_delivery_failed`; a computed loop reason is forwarded too when the
   status came back `failed` without an integrity/attribution error.
8. **Push helpers never raise.** `codex_push_task_branch` and
   `codex_push_rescued_ref` catch `subprocess.SubprocessError` (including
   `TimeoutExpired`), not just `CalledProcessError`, so a timeout returns a
   `push_failed` report and the gate still rescues the commit rather than
   swallowing the exception and leaving a stale review-rejection error.

Tests: `tests/test_codex_stranded_delivery_gate_20261123.py` (fakes for the
push and the inline review: low-only findings push, a high finding keeps the
branch task-only and records stranded, protected-branch refusal unchanged, a
failed/empty/missing review is rescued not pushed, a sentinel verdict with
`status == "ok"` fails closed, a failed task push records the push error and
rescues with `gate.decision = "push_failed"`, a `review_unavailable` delivery
with a failed/absent push is rescued while a pushed one emits no false stranded
alert, a protected refusal with no workspace work emits no false alert, and a
`TimeoutExpired` in either push helper is swallowed and still rescues; real-git
checks of both push refspecs against a local bare remote, including the forced
per-job rescue ref with a genuinely diverged base+work retry).
`tests/test_codex_per_job_model_20261101.py` adds an end-to-end check that a
refused delivery's specific `failure_reason` reaches both the job row and the
stranded record. Each regression test fails on the BASE head and passes after.

## Follow-up: bounded Codex re-review (not in this change)

FOLLOW-UP (codex-review-followup-rounds): where feasible, the Codex loop
should receive the inline review's findings as a follow-up prompt and
re-review on the same branch, bounded to 2 rounds (the control plane's
review cap), instead of ending the job on the first request_changes. That
requires re-entering the driver loop with a findings prompt and a second
worker commit/review pass; it is too invasive for this change and is left as
a named follow-up. Until it lands, the rescue ref above guarantees the work
survives a refused delivery, and low/info findings no longer refuse it at
all.