# The deployer loop — design note (INBOX override item 4)

**Status:** design only. No code, no loop mode, no default changes. This note
exists so the deployer's decide function and its (future) executor can be
reviewed before anything can restart a service.

## What the loop is for

`merge_ready` rows become `deployed` when the lane's integrate tip has been
deployed and each merged branch is live. Today nothing makes that transition:
the merge train moves work into the tip, and a deploy is a person running the
fleet's own process. The loop's job is to make that gap visible and to propose
the deploy — not to run it unattended.

## The decision (already exists, dry-run only)

`hive/cp/verify_deploy.py::decide_deployer` is delivered and inert
(`runner.tick(deploy_facts=...)` is the opt-in):

* **inputs**: `integrate_tip` and `deployed_head`, supplied by an injected
  callable; with no callable the loop keeps its `not_implemented` observation.
* **decide**: nothing when the two heads are equal; inside a frozen window
  (07:30–08:30 and 18:00–19:00 America/New_York) a `wait`; otherwise one
  `deploy` decision at tier **needs_approval** with both heads as evidence.
* **never automatic**: a deploy is a fleet-wide change; the tier is the gate.

## The executor (proposed, not built)

An action `deploy`, registered for loop `deployer` in
`hive/cp/live_registry.py`, executed by `hive/cp/live_executor.py` under the
same gates every live loop already has (tier, allow-list, lane B, cooldown,
failure cooldown, budget). On top of those, the handler must hold:

1. **a recorded approval** — the `cp_approvals` row from item 25 (job-less
   deploy rows need their own job id convention; proposal: the approval names
   the integrate tip sha, so a stale approval cannot deploy a different tip);
2. **an allow-list** — `HIVE_CP_LIVE_ACTIONS_DEPLOYER=deploy`, unset by
   default: the loop can be live and still deploy nothing;
3. **a fresh, green suite cache** for the integrate tip (the same cache the
   merge train reads; unknown is a refusal, never a guess);
4. **a fast-forward check** — the deployed head must be an ancestor of the
   integrate tip (a deploy never rewinds);
5. **the lane's `apply`** flag, exactly as a merge requires it;
6. **a port**, not an inline command — `DeployPort.deploy(repo, tip,
   expected_old) -> str`, with the real implementation owned by fleet-ops
   (the same shape as `MergePort`). No doctor-side shell, no service restarts
   from this process.

Refusals (no call, no budget): window closed, no approval for this tip, suite
unknown or red, not a fast-forward, lane B, loop dry-run. A refused call is a
refusal; an unreachable host or a failed deploy command is a **failed call**
with the executor's failure cooldown — the distinction the merge train already
draws (`Refused` vs `PortUnavailable`).

## Why it is not built yet

A deploy restarts services on every host; the merge train can already move a
branch into the tip, and the operator's deploy process owns health checks,
canary order and rollback. Building the executor before those are decided would
put a fleet-wide action behind a switch that only says "the suite was green".

The decide half is enough to see the backlog: a `deploy` proposal per lane
whose tip is ahead, with the window and the evidence attached.

## Rollout, when approved

1. Decide who deploys: fleet-ops' process as the port, or a HYDRA-first canary
   inside this loop.
2. Make the approval name the **tip sha**, and add the suite-cache gate.
3. Turn the loop `dry_run` first and read the proposals for a day.
4. Then `live` with `HIVE_CP_LIVE_ACTIONS_DEPLOYER` naming the one host or lane
   that goes first, and the approval row as the second key.

## Open questions for the operator

1. Which process deploys (fleet-ops reconciler, a systemd unit, a manual
   runbook), and can it expose a CAS-style `deploy(tip, expected_old)`?
2. HYDRA first, or a lane first?
3. Does a deploy approval name the tip sha (proposed) or the lane?
4. What proves a deploy succeeded — a health endpoint, the reconciler's
   reported version, or the deployed head matching the tip?
5. Rollback: a second approval for the previous tip, or the operator's own
   process?
