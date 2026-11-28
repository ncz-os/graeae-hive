# Forge coordination on ARGONAS

## Source and target

The forge targets `main`. The shared bare repository advertises `master` as its default. At the review baseline, `master..0d675301e0ebc3d7ca0941942d494e747a5a8cd5` contained 2,865 commits. Set the target explicitly on clones, base-suite jobs, review receipts and merge operations. The operator retained the shared default.

## Admission and progress

Select the first eligible reviewer with sufficient strength and independence. Consider available local models first, followed by eligible subscription seats and included or free API capacity. Respect quota windows, physical billing identity, model grants and family exclusions at every step. A paid review needs a bounded direct transport, a live claim, capacity and a dollar reservation. A worker that cannot obtain the reservation parks with `awaiting budget reservation`. A hand-run review or a Codex plugin session uses its existing operator path.

Count each host's current model and compute occupancy once. Count live reporting workers separately. Admit deterministic verification against compute capacity and model-backed review against agent capacity. Apply the installed host policy under the same host lock as claim admission. Retain disk, load, memory, drain and test-host gates. The November capacity design applies to both edge hosts.

Cache verification by repository, target and exact commit. Record the observed review head and child when writing a verdict. A train may batch disjoint work after verifying the candidate and its target base. An asynchronous post-merge failure belongs to its recorded landing. A rollback requires an unambiguous predecessor and an unchanged target ref.

## Recovery between the bus and the control plane

The bus owns job mutations and the accompanying durable events. The control-plane store also writes receipts for remote actions. A process can die after the remote action and before the local receipt. An HTTP timeout cannot distinguish those outcomes.

The executor now defers a remote call when it cannot release its local write lock. Reconnecting SSE clients drain paginated history, including events arriving while a page is being sent.

A conditional control-plane requeue binds the intended transition to the observed job status and retry generation. The bus can return the original receipt after an interrupted response. Extend that protocol to other remote actions by assigning an operation ID before dispatch. Persist it with the repository, target, parent, exact head and expected revision. The bus should apply the action and store its result under the operation ID in the same database transaction. Reusing an ID with a different request must conflict. On restart the control plane should read the original receipt, then reconcile the job and Git ref before advancing. Git updates also require the expected predecessor. A missing receipt for an external side effect needs reconciliation before retry.

Exercise recovery at three boundaries. Stop before sending, after the bus has committed and before the control plane has stored its receipt. Each case should converge to one externally visible transition and one attributable receipt. The opt-in PostgreSQL v2 publication stream covers concurrent transactions that commit in reverse order of event ID allocation. Its migration and client cutover are described in `docs/POSTGRES_EVENT_PUBLICATION.md`.

## Throughput acceptance

Track time from a reviewable head to first eligible dispatch, verdict and verified merge. Break down p50/p95 and oldest age by repository and reason. Record holds for owner intervention, verification, provider quota, reviewer independence, budget and stale target separately. Compare merges per hour at similar arrival rates alongside reruns per merged head, exact-head rejection counts and model/compute utilization. An owner-held lane has a different release condition from an unattended review.

Exercise the staged integration with a disposable repository, bus database and provider fixtures before enabling the live worker. Verify that an expired claim cannot initiate a paid call, a worker crash cannot return uncertain spend to the pool, a fresh balance can fund a bounded eligible call, and a grant expiry parks one. Compare throughput against the same arrival mix before changing fleet concurrency.
