## Headline findings

The queue is not draining because finished work has no owner once it is labelled merge_ready, review rounds never converge, and failed jobs are never re-offered. The fix is six small loops over one explicit lifecycle table in the bus, not a bigger doctor.

- Nine merge_ready rows are frozen only by a base-branch vs merge-table mismatch; a retarget rule plus one named question unsticks all nine and is deployable in a day (phase 1).
- The merge train spends most of its hour re-running the base suite and waiting serially; a (repo, target sha) cache, batches of disjoint-file candidates and a doc/test-only fast path cut suite runs 84 → 17 and time-to-merge 675 → 129 min in the replay.
- Review rounds must happen on the same branch with a cap of 2; at the cap, findings ≤ medium merge with a follow-up issue and high findings become a question. The replay creates 0 sibling branches instead of 22.
- Stale base after a history rewrite is a rebase, never a redo; the replay goes from 1 to 8 merged rows and 16 to 0 redos.
- Empty deliveries and exhausted fixes get a ladder (other family → other host → close with evidence or split) so no needs-review row waits without a disposition.
- Placement by declared requirement against watcher-reported host capabilities, with `failed_hosts`, quarantine and temporary-host lifetime, replaces every hand pin and makes every queued row explain itself.
- GitLab becomes the only merge target; ARGONAS is a mirror pushed after GitLab accepts; force-push and lane apply flips are never automatic (kernel/image lanes merge like any lane once their apply is true).
- The doctor's own changes ship through a dedicated lane with local quorum and auto deploy, so control-plane fixes stop queueing behind product work.
Prototype: 46 of 46 pytest tests pass (placement 18, merge-train simulator 15, disposition engine 13). Nothing was committed or pushed.

### Drive files (My Drive root)

| File | Bytes | SHA-256 |
|---|---|---|
| hive-arch-00-manifest.md | see Drive | written last; lists every file, length, hash and pytest counts |
| hive-arch-01-architecture.md | 19712 | 3083e1e387509e46087e7bc2cb028fd9e72ae631ab36d30b7330b00b5ce79900 |
| hive-arch-02-logjam-matrix.md | 10424 | 30d7e8546be1d7d8dc17ed14dcbd6ea6ec72706a35ab003859b7094cb39ef665 |
| hive-arch-03-prototype-placement.py | 16272 | e1efa0d6b020958d762dd910c0688be4edfe46f6ce8644a8899126b0ccbe79e8 |
| hive-arch-03-prototype-merge_train.py | 15249 | dfb43237054131f5659049dc656359ad766e6df57b280124e4c82cfc8dab0709 |
| hive-arch-03-prototype-disposition.py | 17130 | 80510a4cfee520df4466cf8e5e533c3732361926ba1a342d908cd65b3bd6929e |
| hive-arch-03-tests-placement.py | 8429 | 7c74890b3e027fcc304cc91206a795cf5c63867efaaf79d077173df0ea890294 |
| hive-arch-03-tests-merge_train.py | 3452 | f5a8f0240b2b233aeb1a2bea43a4fc5ff807519a6307c9a0a0b914066a6c6aa2 |
| hive-arch-03-tests-disposition.py | 5994 | d7e905fc636886a00ae08e98055c065d9db8319a05b045193968aec3325c605d |
| hive-arch-04-migration.md | 8593 | 404e4cd9a6c1fe9d8788767e804ce497f10f782057154a2c658dc18f9b9d4eef |
| hive-arch-05-risks.md | 5491 | 1387a68562243576baad0e244c32da5b224052d535e1aa39852a0ccbfa81d18f |
| hive-arch-06-work-breakdown.md | 6501 | ef96b8719485dcc47f800ff6c55f20381d1acc8e79663ac44e55732acaec59af |
