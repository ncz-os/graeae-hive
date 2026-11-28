# Oracle qwen38 atomic-cap scratch proof

`qwen_atomic_scratch.py` proves the Oracle form of the qwen38 slot cap against a
**scratch schema only**. It creates `zz_scratch_20261108_lock` and
`zz_scratch_20261108_jobs`, runs 30 parallel claim attempts (then 10 attempts at
cap 3), asserts the active count never exceeds the cap, and drops both tables in
`finally`. It never touches a Hive table.

    ORACLE_DSN='user/password@host:port/service' python3 tests/oracle/qwen_atomic_scratch.py

The pattern matches `OracleHiveRepository.claim_job`:

1. `SELECT id FROM qwen_pool_lock WHERE id = 1 FOR UPDATE` — the singleton row
   created by `_ensure_qwen_pool_lock` at init. Every qwen claim takes this row's
   write lock, so claims are serialised.
2. Count active qwen38 leases in the same transaction.
3. Refuse when `count >= cap`; otherwise run the normal claim UPDATE.

Why this is atomic under Oracle read-committed: a second claim blocks on the
`FOR UPDATE` row until the first commits, then its count sees the committed
claim. A bare `count < cap` predicate would let two sessions both read a
below-cap count before either commits.

Exit codes: 0 PASS, 1 FAIL (cap exceeded), 2 SKIP (no python-oracledb).
