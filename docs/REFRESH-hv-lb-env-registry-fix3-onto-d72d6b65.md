# REFRESH hv/lb-env-registry-20261122-fix3 onto main (d72d6b65)

The refresh job `[refresh:rebase-onto]` rebases the own commits of
`hv/lb-env-registry-20261122-fix3` (head `31eae9abec9593fdea8e3793ee3214bc213ac6ac`)
onto `origin/main` (`d72d6b65b7fea1e179da5e9b2c6e6022b28a4b2e`).

## Result: no code change (branch already superseded by main)

The only own commit in the range `4a306408..31eae9ab` is the refresh commit
`31eae9ab` (`Merge hv/lb-env-registry-20261122-fix2 (4a306408) into the branch`).
It touches exactly two files:

- `hive/core/env_registry.py`
- `docs/ENVIRONMENT.md`

When `31eae9ab` is replayed onto `origin/main`, git applies it and then drops it
as **empty**: the patch is fully superseded by content already merged into main.
Applying the branch's tree for those files manually produces a non-empty diff
(39 insertions, 62 deletions), but it introduces **new test failures**
(`tests/test_env_registry_20261122.py::test_registry_covers_every_hive_read_in_code`)
because `origin/main` added code that reads env vars the branch's older
549-entry registry does not contain:

- `HIVE_CP_BASE_SUITE_ENQUEUE_MIN_S`
- `HIVE_CP_MISMATCH_CHECKS_PER_TICK`
- `HIVE_CP_OWN_COMMITS`
- `HIVE_CP_REBASE_ONTO`
- `HIVE_CP_REBASE_ONTO_PER_REPO_HOUR`
- `HIVE_CP_SNAPSHOT_BASE`
- `HIVE_CP_SNAPSHOT_SUFFIXES`
- `HIVE_CP_TARGET_MOVING`
- `HIVE_CP_TRAIN_BATCH`
- `HIVE_CP_TRAIN_BATCH_MAX`
- `HIVE_DELIVERY_GATE`
- `HIVE_ELASTIC_SLOTS`
- `HIVE_PROTECTED_BASE_ALLOW`
- `HIVE_ROUTE_FILE`
- `HIVE_WORKER_SLOT_DIR`

In addition, `origin/main`'s `hive/core/env_registry.py` already contains the
branch's intended docstring change (`Five entries are dynamic-read families`)
and `origin/main`'s `docs/ENVIRONMENT.md` already records the corrected count
(`562 registered names`, with `HIVE_` noted as a prefix that is not a variable
family).

Therefore the change **cannot stand without the stacked line**: it needs the
registry state that only exists on the unmerged stacked branch. Per the delivery
contract, no manufactured edit is committed. The branch is delivered at
`origin/main` with an empty diff (this documentation note only).

## Verification

- `git rebase --onto origin/main 4a30640889fe505f94b51c7856c9ed77c0d8ca0b`
  completed; the replayed commit was dropped as empty.
- Manual tree application (`git checkout 31eae9ab -- hive/core/env_registry.py
  docs/ENVIRONMENT.md`) confirmed the 15 missing-var failures listed above, then
  was reverted.
- No commit was pushed to `hv/lb-env-registry-20261122-fix3`.
