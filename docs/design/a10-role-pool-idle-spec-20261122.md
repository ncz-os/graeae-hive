# A10/E5 — Scope empty-claim capacity results to the requesting worker

## 1. Problem and evidence

An empty poll can put a worker into capacity backoff while its own role has room. The operator reported alternating empty and saturated results, queued reviews pinned to one route while another idled, and eight of fourteen agents restricted by verification or kind. A newly registered, undrained worker on kernel 7.4 also reported saturation. These are observations. The checkout establishes a reproducible scheduler condition, but contains no per-request trace establishing the cause of every observed poll or a kernel dependency.

Baseline evidence from this checkout:

- Ran `env -u HIVE_URL -u HIVE_BUS_URL -u HIVE_BASE_URL TMPDIR="$PWD" PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -p no:cacheprovider -q tests/cp/test_role_pool_second_role_20261119.py`. Output was `... [100%]`. The last assertion of the mixed-role test at line 222 actually *requires* the false positive. At line 312 the “empty queue” still contains the review left queued at line 304.
- Exercised that fixture directly with two registered workers (default coder A and second coder B), its registry and its one-slot local reviewer cap. Submitted one review pinned to the first fixture reviewer route, claimed it with A, submitted another identically pinned review and polled with B. Output was `fill 200`, then `204 role_pool_saturated {'local_route_cap': 1}`. No lease had been assigned to B's coder model. This example needs neither concurrent claims nor a full engine queue.
- `rg -n 'ATOMIC_POOL_CAP|CLAIM_RACE' hive/bus/routers/jobs.py` identifies separate counters at lines 1920 and 1926. A1's effective-route accounting is already present. A legacy compatibility *path* still exists when no measured verdict governs a candidate. The counter name is not evidence of a configured cap of five.

## 2. Root cause

In `hive/bus/routers/jobs.py:1748` the loop checks job/agent eligibility and placement. Those checks do allow a coder worker to launch a pinned review on a different engine. At line 1766 it computes a local cap from the **job's** first pin. At line 1773 a full route counts as a pool hold for **every** eligible requester that encounters it. The worker's registered role is already known at line 1556. Nothing associates the hold with that role. The measured path has the same distinction: `hive/cp/gpu_pool.py:703` binds an explicit review pin even when it differs from the registration, and line 750 checks the bound engine's share. Neither decision is itself an admission error.

In `hive/bus/claim_hold.py:93`, any positive count in any pool gate sets the request-level pool result, subsequently emitted at `jobs.py:2085`. The loop already continues on a held candidate and returns a later success at line 2043. The defect is attributing the exhausted scan to the wrong pool. The reproduction does not establish that dequeue stops on the first full route.

There is a second ambiguous condition at `jobs.py:1882,1917`: passing a non-null cap and receiving zero rows is treated as proof that the cap refused the claim, even for purposes of a hosted retry. SQLite's update also requires a queued row or this worker's offer and an undrained worker (`hive/persistence/sqlite.py:2645`), in addition to its active-lease count at line 2677. Plan admission and provider slots can also return zero before the update. PostgreSQL and Oracle return zero at a locked cap check or forward the ordinary claim result (`hive/persistence/postgres.py:455`, `hive/persistence/oracle.py:841`). An ordinary CAS miss with room is therefore mislabeled by a test on the *presence* of the cap.

## 3. Decision and rationale

Keep admission per candidate. Attribute capacity separately, using the pool identity of the requester and the identity of the resource that refused the job. A foreign full pin still blocks that candidate and remains visible in the counts. An open foreign reviewer pin remains usable under existing eligibility rules. Changing affinity or automatically moving reviews would change execution policy. Returning empty for every zero-row update would hide genuine saturation. Rechecking occupancy before every claim would add cost and would not replace atomic admission.

Use the following decision table verbatim in the **implementer's commit body**. Rows for exhausted scans assume no earlier overriding outcome. “Own” includes the legacy default-role attribution defined in section 4. Counts describe scanned candidates only.

| Decision, in precedence order | Before | After |
|---|---|---|
| Any scanned candidate wins, including after an earlier full route | 200 claimed job | same |
| Existing immediate host hold, MiniMax override or provider all-rungs result applies | existing specialized result and precedence | same |
| At least one eligible candidate held by confirmed own capacity, including a mix with foreign holds or ordinary misses | role_pool_saturated | role_pool_saturated |
| Only foreign or unmapped capacity evidence, optionally ordinary misses | role_pool_saturated | no_jobs_available |
| Capped CAS miss with room or row no longer claimable, no other hold, no hosted fallback available | role_pool_saturated | no_jobs_available (claim_race) |
| Same miss with a hosted fallback available | attempts uncapped retry, yields success or ordinary miss | no retry, no_jobs_available (claim_race) |
| Genuine atomic cap, hosted fallback available | attempts existing retry | same |
| Plan-lane hold plus foreign capacity or ambiguous capped miss, no own hold | role_pool_saturated if a pool gate was counted | plan_lane_unavailable |
| Plan lane alone | plan_lane_unavailable | same |
| Empty scan, only ineligible, placement, health, dependency or ordinary race skips | no_jobs_available | same |

## 4. Change list for implementation

1. **hive/bus/claim_hold.py** — extend `ClaimHold.add(self, gate, detail="", *, fallthrough=None, own_pool=True) -> None`. Keep existing annotations, add `own_pool: bool`. In `__init__` initialize a request-local integer for own capacity holds. Increment it only for gates in `POOL_GATES` with own_pool true. In the `result` property use this integer in the existing pool-precedence branch. Keep `pool_held` as the sum of all raw pool counts. Keep detail, JSON, recent-host recording, fall-through counts and all public headers intact. A foreign-only hold still has a nonzero total and gets recorded.
2. **hive/bus/routers/jobs.py**, `async def dequeue_next_job(agent_urn: str)` — compute the home engine once per existing engine/role setup with `gpu_pool.bound_engine(pool_engines, {}, model=_claim_model, provider=_claim_provider)`. The empty row is deliberate: a queued candidate's route must never determine the requester's identity. Compare normalized engine identities by name, not object identity. No network or registry reload per candidate.
   - For measured `POOL_SHARE_FULL` and measured `ENGINE_QUEUE`, pass own_pool true exactly when home exists and the refusing verdict's engine is home. For legacy `POOL_BLOCK` and a confirmed `ATOMIC_POOL_CAP` the applied ceiling already belongs to the matched role and candidate.
   - For `LOCAL_ROUTE_CAP` resolve the capped alias via `gpu_pool.held_engine(pool_engines, _route)`. If resolved, compare it with home. Otherwise try `gpu_slots.route_pool_role(_pool_roles, _route)` and compare named roles with the requester's matched role. For a legacy alias listed only in local caps, assign the alias to the **default registered pool role** for reporting, preserving the existing single-pool compatibility case. With no matching requester role this comparison is false (two missing roles never match). A cap-only alias provides no independent second-role mapping. This default is an attribution convention, not an admission rule.
   - For legacy `ENGINE_QUEUE`, retain the current engine admission gate, but attribute the shared engine to the default registered role, or to a requester directly resolved to the monitored engine when its identity is available. For all paths, perform existing second-engine and bounded-wait attempts before recording the terminal hold. Continue scanning exactly as today.
   - Disambiguate the **first capped zero** before offering an uncapped retry or counting an atomic hold. Add a module-private coroutine `_atomic_role_full_for_candidate(tx, *, job_id: str, agent_urn: str, now: float, models: Sequence[str], cap: int) -> bool`. Run one parameterized SELECT in the same transaction, only on that miss. Select the candidate with the same queued/own-offer and host-drain predicates as the claim. Require a scalar active count >= cap with the same normalized role models, pin exclusions, lease timestamp and candidate-ID exclusion as the binding cap. Use the existing active-lease predicate and GPU pin exclusion SQL generator, qualifying columns or using isolated subqueries so the inner count uses the active rows. The caller has a matched role with models; use the claim model as the existing backend fallback for an empty normalized model set. Bind all values. Zero ceiling is a real ceiling. Missing row, lost offer, drained worker or count below ceiling returns false. Propagate database errors through the existing request error path. This is evidence of a **currently binding** capacity constraint, not reconstruction of an earlier database snapshot.
   - Keep the provider/plan-specific zero handling ahead of ordinary race classification. Track confirmed capacity on the individual candidate only. For a confirmed cap retain today's hosted retry rules. A zero on the uncapped retry is a fresh miss, clear the atomic attribution. A plain capped miss must neither retry off-pool nor add `ATOMIC_POOL_CAP`; count `CLAIM_RACE` after the specialized checks. Preserve `DependencyNotReady`. Leave repository write statements, locking and return signatures intact.
3. **tests/cp/test_role_pool_second_role_20261119.py** — extend `RolePoolSecondRoleTests` as below. Reuse its ASGI client, SQLite helpers, test-only registry and fake engine configuration. Update line 222 to expect empty with local cap detail preserved. At the end of the genuinely-busy test first assert the still-queued review remains held, then remove it from contention by marking it done with the fixture helper and poll for a genuinely empty result.
4. **tests/cp/test_claim_hold_20261111.py** — add the aggregation tests below, retain the current single-default-role local cap assertions. No changes to persistence adapters, registration, routing configuration, worker backoff, or targeted claim endpoint.

## 5. Test plan

Add the following methods in the two-role file. Each drives the real dequeue endpoint. For every 204 assert empty body, result header and the indicated parsed held counts. Assert successful IDs and persisted claimant. Isolate route/engine settings and disable fall-through unless the case requires it.

| Test method | Setup and expected observation |
|---|---|
| test_foreign_full_review_route_reports_empty_then_free_role_claims | Seed one active lease on reviewer route A (cap 1). Register two idle coders, one per role. Queue an A review at priority 10. B polls: 204 empty with exactly local_route_cap=1. A polls: 204 saturated with the same count. Add a B-model build at priority 1. B skips the higher-priority review and claims the build, review still queued. Release the seed and have B claim the review: open foreign pins still work. |
| test_measured_share_attribution_uses_worker_provenance | Configure two measured fixture engines (one slot each, review share one), both workers eligible for reviews. Occupy A's review slot with an active review, queue another explicitly pinned to A. Poll B then A: same pool_share_full=1, respectively empty and saturated. Repeat B using only its provider alias to identify home. |
| test_engine_queue_attribution_uses_worker_provenance | Give the measured default engine review-share room, force engine_has_room false, queue an explicit review there, disable fallback. Poll home and foreign worker: engine_queue=1 for both, saturated only for home. In legacy mode repeat with an unregistered pool model that triggers the legacy engine check, expect empty when there is no home match. |
| test_unmapped_requester_does_not_inherit_legacy_local_cap | No measured engines. Use an eligible worker outside both registered roles, queue a review pinned to the full cap-only alias. Expect empty with local_route_cap=1. Also exercise an alias that matches a registered second-role model: only a worker in the second role gets saturated. |
| test_capped_zero_with_room_is_claim_race | Use a role-A build with room, stub the first repository claim to return 0, leaving the candidate queued. Run fresh and aged with an otherwise allowed hosted second preference. In both cases exactly one capped write attempt, 204 empty, claim_race=1, no atomic hold or hosted retry. |
| test_lost_candidate_does_not_inherit_full_atomic_role | Simulate another claimant owning the candidate by changing the row in the same fixture transaction before returning 0. Fill the role with other live leases. Expect empty, claim_race=1; the winner and every other lease remain intact. Repeat with a withdrawn own offer and with the worker drained at write time. |
| test_atomic_confirmation_matches_binding_count | Exercise the diagnostic helper against SQLite rows: cap 2, two matching live leases => true; expire one => false; own offered candidate excluded => false; unrelated role or hosted first pin does not fill the slot. Use two model aliases of one role and a review pinned to the other alias to verify whole-role pin exclusion. Queued otherwise-claimable candidate with cap 0 => true. |
| test_failed_hosted_retry_is_only_a_race | Fill the role, age a job with an allowed hosted second preference, delegate first claim to real repository, force only the uncapped retry to return 0. Expect two attempts, queued row, 204 empty and claim_race=1. |
| test_verify_and_kind_ineligible_workers_report_empty | Queue a review on a full route. Independently poll a verify-only worker, then a worker excluded by eligible_kinds. Expect only the respective ineligible counter, empty result and untouched review. |

In the claim-hold file add `test_foreign_capacity_retains_detail_without_pool_result`: add a foreign local-route hold and a race. Assert pool_held=1, both raw counts, preserved route detail and empty result. Add `test_capacity_attribution_precedence`: starting with foreign share-full, add plan-lane, own pool-block, then all-rungs-full; assert empty, plan, saturated, all-rungs in order. Existing endpoint tests cover author/reserve ceilings, real atomic fallback and specialized results.

From repository root, run the following on a disk-backed checkout. The fresh workspace-local directory contains pytest's transient files. Keep these files out of delivery.

```sh
scratch=$(mktemp -d "$PWD/.a10-check.XXXXXXXX")
env -u HIVE_URL -u HIVE_BUS_URL -u HIVE_BASE_URL TMPDIR="$scratch" PYTHONDONTWRITEBYTECODE=1 \
  python3 -m pytest -p no:cacheprovider -q \
  tests/cp/test_role_pool_second_role_20261119.py tests/cp/test_claim_hold_20261111.py \
  tests/cp/test_role_pool_claim_20261108.py tests/cp/test_pool_fallthrough_20261111.py \
  tests/test_persistence_claim_signature_20261108.py test_worker_claim_loop_20261029.py
```

## 6. Acceptance checklist

- [ ] On base, run the first new mixed-role reproduction alone with the section 5 command and node selector `tests/cp/test_role_pool_second_role_20261119.py::RolePoolSecondRoleTests::test_foreign_full_review_route_reports_empty_then_free_role_claims`. Its first B poll fails on saturated versus empty. After the fix the entire section 5 command passes.
- [ ] The section 5 tests verify raw hold reasons on both workers, claim ownership, the surviving queued pin and a successful lower-priority claim in the same scan.
- [ ] Run `git diff --check` and inspect `git diff --stat`. Implementation changes are confined to the four files in section 4. No schema, role inventory, cap value or backend claim signature changes.
- [ ] During implementation delivery compare `git log -1 --format=%B` with section 3. Include the before/after table in the implementation commit body.

## 7. Non-goals and risks

Preserve review pins, verify-only and kind restrictions, family and capability checks, grant checks, existing scan budgets, specialized backoff and all occupancy rules from A1. Idle agents need not be eligible for the work visible fleet-wide. A changed summary cannot redistribute pinned reviews or establish the reason a particular machine never claimed. A scan that reaches its budget can still miss work beyond that budget.

The diagnostic read adds latency only on capped misses. Keep it in the current transaction with the same time and model set. Legacy cap-only aliases have limited ownership metadata; raw detail remains available when the result is empty. Roll back the router and hold aggregation together to restore previous response classification and fallback behavior. No data conversion is needed.

## 8. Implementation order

1. Add the red mixed-role endpoint assertion and capped zero-row test. Capture the headers on base.
2. Implement attribution in ClaimHold and wire each terminal pool gate to its resource identity.
3. Confirm capacity on capped misses and restrict hosted retry to confirmed capacity.
4. Complete the decision-table tests, correct the two existing fixture expectations and run section 5.
5. Check the implementation diff and include the decision table at delivery.
