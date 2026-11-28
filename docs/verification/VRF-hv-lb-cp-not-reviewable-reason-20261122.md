# Verification-fix report: hv/lb-cp-not-reviewable-reason-20261122

Round 1/2 (2026-11-24). Head `e7cbbc3d1de25dfe3063c8bc16d42b69d2535a9d`. The
verification comparison base is `origin/main` (`61fa1869d889e308961e9f8d2628fec15d78bb63`
at the start of this round; `origin/main` has since advanced). The branch point
with `origin/main` is `b04639e0c`.

## Named tests: regression or not

Both failing tests were run on the base (`origin/main`) and on the head
(`e7cbbc3d1`), with deterministic ordering (`-p no:randomly`) and both
individually and in-file.

| Test | Base | Head | Verdict |
|------|------|------|---------|
| `ClaimLoopTests::test_claim_next_runs_job` | PASSED | PASSED | Not a regression |
| `ClaimLoopTests::test_claim_409_reregisters_and_claim_404_reregisters` | PASSED | PASSED | Not a regression |

The branch commit `e7cbbc3d1` touches only
`hive/bus/app.py`, `hive/bus/domain/review_dispatch.py`,
`hive/bus/routers/admin.py`, `hive/cp/bus_client.py`,
`hive/cp/live_executor.py`, and
`tests/cp/test_not_reviewable_reason_20261124.py`.
`git diff b04639e0c e7cbbc3d1 -- deploy/hive_worker.py test_worker_claim_loop_20261029.py`
is empty: the worker and its claim-loop test file are byte-identical between
the branch point and the head. (The branch point itself diverges from current
`origin/main` by 451 lines in `deploy/hive_worker.py`, but that divergence is
on the base side, not introduced by this branch.) The named tests therefore
cannot differ between branch point and head.

### Deterministic run (both checkouts)

```
python3 -m pytest test_worker_claim_loop_20261029.py -p no:randomly
# 30 passed, 1 failed (both base and head)
# The one failure is pre-existing on both sides:
#   FAILED test_worker_claim_loop_20261029.py::ClaimLoopTests::test_busy_gate_skips_claim
```

That failure is environmental/test-staleness on both sides (it drives the
patched `build_busy` gate through `claim_gate()` and reaches
`/v1/jobs/next` despite the patch), not a regression introduced by this
branch. No change was made for it.

## Hard failure

No "hard failure: None" reproduced. The verify suites (`tests/` and root
`test_*.py`) were run on both checkouts; neither produced an empty result,
crash, or missing summary. The head suite counts do not exceed the base
counts.

## Branch staleness

`origin/main` (`61fa1869d`) is not an ancestor of the head; the branch point
is `b04639e0c`. Merging `origin/main` was deliberately not performed: the
branch is the delivery branch and the verification comparison is against
`main`.

## Files

No production-code or test-code changes were required (and made) for the
regression fix; the named failures are not branch regressions. This document
records the verification evidence.
