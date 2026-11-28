# Control-plane residual blocker fixes — 2026-11-17

Baseline: `origin/main` / starting HEAD `3e84447966f310b862afee068d348e6f1141be2e`.

## Changes

- R2: the runner persists a retry budget per `(job_id, rule class)` through `HiveMindRepository`. A due retry consumes one attempt with a compare-and-set; polling before its deadline consumes nothing. After the last retry window, the original owned question is restored. `HIVE_CP_TRANSIENT_RETRY_MAX` defaults to 12; invalid/nonpositive values retain 12. Class-remedy episodes also stop at that cap and record one question. Review head attempts default to 12 and continuous review refusals hand off after 24 hours. Existing explicit review-timer overrides remain available.
- R3: UUIDv7 dates remain preferred. Legacy holders without a usable date acquire a durable first-seen timestamp, shared across restarts. Existing in-flight and stalled-delivery TTLs then apply. A progressing child preserves the hold.
- R4: checking recovery runs the existing verifier decision engine to obtain submission inputs and apply ledger, policy, retry, sibling-head and capacity gates. The disposition executor has an explicit exception only for a checking row's exact delivered head with no open verification child. Its handler checks that condition again before using the ordinary verifier submission path.

The new persistence methods receive the **local CP store transaction**, as does the existing merge-queue interface. SQLite implements them; Oracle explicitly delegates this CP-store operation to the same implementation. Tests exercise both repository classes with a real temporary CP database. They do not claim validation against a live Oracle server.

No verdict acceptance, protected-target, secret, lane-cap, review, or existing CAS requirement is relaxed. The stale-label and terminal-row assertion files are unchanged. No root test file is changed. No commits, pushes or merges were made; the required external review remains a pre-merge step.

## Validation

Final counts and failure identifiers are recorded in [the validation evidence](evidence/cp-residual-blockers-20261117.json). The complete CP suite is compared against a `git archive origin/main` snapshot. Both runs use the existing `evidence/deadlock_test_runner_20261117.py` timer workaround for this sandbox's lost asyncio thread wakeups. Child-process and socket restrictions are not bypassed.

The new regression file plus the changed class-remedy budget test fail on unchanged main: **11 failed**. The additional unchanged backend-contract root tests pass on main: **9 passed**. The focused final selection passes **110 tests**, including both protected assertion files, holder-expiry compatibility, and the backend contract.

Scoped Ruff comparison: **28 existing findings after, 29 on main**, no new findings. `git diff --check` passes.

| Whole CP suite | Passed | Failed | Passing subtests |
| --- | ---: | ---: | ---: |
| Main snapshot | 5,927 | 189 | 49 |
| Final tree | 5,937 | 189 | 49 |

**Failure-set comparison: zero added, zero removed.** The 189 shared failures are 187 socket `PermissionError` failures and two runner-subprocess timeouts. All target-spelling tests pass at this baseline. The final run reports two warnings. This is not a green whole-suite claim.

## File inventory

- `hive/cp/class_remedy.py`, `remedy_tick.py`, `review_timers.py`: bounded retry and review handoffs.
- `hive/cp/branch_items.py`: durable date fallback and progressing-child hold preservation.
- `hive/cp/disposition.py`, `live_executor.py`, `live_registry.py`, `live_verifier.py`, `runner.py`: guarded checking recovery and runner integration.
- `hive/persistence/base.py`, `sqlite.py`, `oracle.py`: repository interface and CP-store implementations.
- `tests/cp/test_residual_blockers_20261117.py`: ten new failing-before regression cases.
- `tests/cp/test_class_remedy_transient_20261107.py`: replace the infinite-retry expectation with a bounded handoff regression.
- This note and `evidence/cp-residual-blockers-20261117.json`: validation evidence.

Remaining work: production rollout/observation and live Oracle validation require the corresponding runtime; the required Gemini review remains pending before any merge. Other audit residuals outside R2–R4 are outside this change's scope.
