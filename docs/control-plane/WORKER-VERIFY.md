# Worker verification (`verify:*` jobs)

A `verify:` job measures a delivered head and reports **counts**, never a
commit: the suite on the base and on the head, plus the shas it measured. The
control plane's backfill turns that into `verified_head` / `tests_base` /
`tests_head`, and `hive.cp.runner.suite_verdict` gates the merge on *"the head's
suite is not worse than the base's"* (a base that is already red does not block
a head that is exactly as red).

Who submits one: the live `verifier` loop (`hive/cp/live_verifier.py`) for a
delivered row, and the doctor's own gate path. Both read the reference tables
below, so **the worker's table must name the same suites** or a job is submitted
that no host can run.

## The contract, in one table

| rule | what it means | live evidence | pinned by |
|---|---|---|---|
| **one suite table** | `hive/workers/hive_verifier.SUITES` (reference), `hive/core/verification.json` (`none` kinds), and the worker's `_VERIFY_SUITES` name the same repos and kinds | `no_verify_suite` ×5/h for `ncz-screensavers` (2026-11-07), after the same failure on `01a19873` (2026-11-03) | `test_verify_suite_tables_20261107.py`, `test_worker_shell_suite_20261107.py` |
| **measure the resolved tip** | the sha in the description is a *fact from a budgeted refresh*; the worker measures the branch tip it cloned and reports `head_sha` plus `requested_head` / `head_moved` | `head_mismatch` ×7/h (2026-11-07) while the head fact lagged | `tests/test_worker_verify_mode_20261106.py` |
| **no own `-q`** | a repo whose `addopts` already say `-q` would run at `-qq`, which prints **no counts line**; the worker must not add one | `suite_unmeasurable` on the base tree, `01a1b106-fd24` (2026-11-07) | `tests/test_worker_verify_counts_20261107.py` |
| **the host's toolchain** | suites run with `~/.cargo/bin` and `~/.local/bin` on PATH (`_verify_env`), and a suite whose `argv[0]` this host lacks **releases** the job (`missing_toolchain:<tool>`) before any clone | 8 zoder children bouncing `queued`; `suite_unmeasurable` ×6/h on four hosts (2026-11-06) | `tests/test_worker_verify_toolchain_20261107.py` |
| **shell suites** | `build/test-*.sh`, one pass/fail per script (`@shell_scripts`); no scripts is **unmeasured**, never a pass | the last suite no host could run (`cix-installer`) | `tests/test_worker_shell_suite_20261107.py` |
| **read-only is terminal** | a `review:` / `verify:` / `audit:` / `investigate:` / `probe:` row is `done` or `failed`, never `needs-review` — nobody reviews a review | 3 review children parked in `needs-review`, swept as stale ×4/h (2026-11-07) | `tests/test_worker_readonly_disposition_20261107.py` |
| **completion gate fields** | a done verify record carries `verdict` and `deliverable`; `verify:` kinds need no commit evidence | rows parked for "no commit" before the bus read-only kinds | `tests/test_worker_verify_mode_20261106.py` |
| **name the cause, keep the tail** | when a suite produced no counts, the row carries the classified cause (`compile failed: …` / `collection failed: …`) and a bounded, redacted `suite_output_tail`; the class stays `suite_unmeasurable` (no counts is unknown, never a pass) | `suite root produced no pass/fail summary (exit 1)` on a base tree stayed unexplained for a cycle: the bus purges the child before anyone can read it (2026-11-07) | `tests/test_worker_suite_hint_20261107.py`, `tests/test_worker_suite_tail_20261107.py` |
| **name the loop's verdict** | a run that is not delivered and whose loop ended `reviewer_unavailable` is failed with **that** reason, not `loop_unresolved`; a delivered authoring branch still goes to the review queue, so the named reason is in `_REVIEW_QUEUE_TAKES_OVER` | six rows carried `loop_unresolved` while the teardown said `reviewer_unavailable` (2026-11-07); `hive/cp/class_remedy` maps the named reason to `switch_route_family`, the generic one to nothing | `tests/test_worker_reviewer_unavailable_20261107.py` |

## The two lines

The worker exists twice, and they are **not** generated from one another:

| copy | path | line | tests |
|---|---|---|---|
| reference | `deploy/hive_worker.py` | `deploy/integrate-*` | `tests/test_worker_*.py` in this tree |
| deployed | `hive_worker.py` | `rollout/hive-worker-line-*` | none — the fleet pulls it |

The reconciler deploys the **rollout** copy; a change there reaches every host
within ~5 minutes. The reference copy is what the characterisation tests load,
so a rule that lands only on the rollout line leaves the tests describing old
behaviour, and a rule that lands only on the serve line never reaches a host.
**Land both, and merge the serve half first** so the tests and the fleet agree.

The seven rules above were each found as a *drift between these two copies*;
the tests in the right-hand column pin the reference copy, and the rollout
branches of the same name carry the deployed half.

## Which branch carries which rule

The fixes above live in two copies and are stacked where they touch the same
function. Merge a serve half before its rollout half; the rollout halves reach
hosts within ~5 minutes of the push.

| rule | serve branch | rollout branch |
|---|---|---|
| one suite table (`ncz-screensavers`) | `hv/ltd-verify-suite-table-20261107` | `hv/ltd-verify-suite-table-rollout-20261107` |
| shell suite (`cix-installer`) | `hv/ltd-worker-shell-suite-20261107` (on the row above) | `hv/ltd-worker-shell-suite-rollout-20261107` |
| measure the resolved tip | `hv/ltd-worker-tip-moved-20261107` | already deployed 2026-11-06 |
| no own `-q` | `hv/ltd-worker-verify-quiet-20261107` | already deployed (never passed it) |
| host toolchain / hand-back | `hv/ltd-worker-verify-toolchain-20261107` | already deployed 2026-11-06 |
| read-only rows are terminal | `hv/ltd-worker-readonly-20261107` | `hv/ltd-worker-readonly-rollout-20261107` |
| name the loop's verdict | `hv/ltd-worker-reviewer-verdict-20261107` (on the read-only row) | `hv/ltd-worker-reviewer-verdict-rollout-20261107` |
| the base + triple caches | `hv/ltd-worker-base-cache-20261107` (on the toolchain row) | `hv/ltd-worker-base-cache-rollout-20261107` |
| name the cause, keep the tail | `hv/ltd-worker-suite-hint-20261107` → `hv/ltd-worker-suite-tail-20261107` (on the cache row) | `hv/ltd-worker-suite-tail-rollout-20261107` (on the cache rollout row) |
| the heartbeat's disk/reaper facts | `hv/ltd-worker-heartbeat-facts-20261107` → `hv/ltd-worker-supervisor-contract-20261107` | already deployed 2026-11-03 |
| this page | `hv/ltd-worker-verify-doc-20261107` | — |

## After deploying a worker change

Submit one verify job for a repo with a known suite and check the result keys:

```
kind: verify:build:zeroclaw, repo: graeae-hive, head_branch: <a delivered branch>
result: head_sha | requested_head | head_moved | tests_base | tests_head |
        verified_head (backfill) | verdict | deliverable
```

A result without `tests_base`/`tests_head` counts was **not measured** — the
gate stays unknown, and the job says why in `error` (`no pass/fail summary`,
`no build/test-*.sh`, `no suite known`, `missing_toolchain:<tool>`). None of
those is a pass.
