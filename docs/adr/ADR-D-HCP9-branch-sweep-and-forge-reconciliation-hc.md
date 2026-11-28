# ADR-D-HCP9: Branch sweep and forge reconciliation (HCP-11/13)

- **Status:** Proposed
- **Date:** 2026-11-07
- **Decision owner:** Operator (Jason Perlow)
- **Scope:** Documentation only. This ADR changes no production code.
- **Base:** `4395c8f3` (parent of this branch; ancestor of
  `origin/deploy/integrate-20261017` at `bf94f1b1`, 11 commits ahead, no change
  to the files cited here)
- **Backlog text (supplied with the job; the cited file is not in this repo —
  see §2.8):** "run the sweep in dry-run, review it, then apply with
  `--max-delete`. Reconcile per repo after D-HCP1."

## 1. DECISION NEEDED

We must decide whether to delete the stale unmerged branches on ARGONAS in one
approved pass using the existing `branch_sweep` tool, and whether to reconcile
each repository's GitLab and ARGONAS history by hand, and in what order
(ADR-D-HCP1 is still Proposed). We need to decide now because the sweep tool is
written, tested and inert — no switch turns it on — and running it first is cheap.
If we do nothing, the branches stay, the forges stay divergent, and nothing
records which history is authorised.

## 2. CONTEXT (verified evidence)

Each `file:line` was checked against source at base commit `4395c8f3`; claims from
backlog prose rather than code say so.

### 2.1 The sweep tool exists, is tested, and is not wired to anything

`hive/cp/branch_sweep.py` is a standalone CLI (`python -m hive.cp.branch_sweep`,
`build_parser` at `:408`). It has **no** import in `hive/`: `grep -rn
"cp.branch_sweep"` hits only its own module string `:344`, the `prog=` string
`:409`, `docs/control-plane/BRANCH-SWEEP.md:25,28`, and
`tests/cp/test_branch_sweep_apply.py:156,229`. No scheduler, bus router or runner
calls it and no `HIVE_*_MODE` switch governs it: a one-time, human-invoked job.

### 2.2 What the sweep classifies and what it deletes

Four classes (`:38-43`): `redundant` (`git cherry` lists no `+` commit, `:158`),
`superseded` (tip is an ancestor of another unmerged branch, or shares an
identical tip with one — the lexicographically first name survives;
`_find_superseder` `:214`), `abandoned` (tip older than `--max-age-days`, default
14, `:47`, and no open job names it), `live` (never deleted). Protected and never
deleted: the target, `main`, `master`, `HEAD` (`:45`) and the prefixes
`release/`, `deploy/`, `kb/` (`:46`).

### 2.3 The safety properties are real and tested

- Dry run is the **default**: `apply` changes nothing unless `--apply` is passed
  (`:418`). Archive tag before delete, compare-and-delete against the classified
  tip (`_archive_and_delete` `:378-389`): a branch that moved, or whose tag is
  missing after creation, is kept and reported under `failed`.
- Hard cap: `--max-delete`, default 50 (`:48`), enforced in `plan_deletions` `:288`
  and tested at `tests/cp/test_branch_sweep_apply.py:73`.
- Full undo per deletion (`undo` string, `:364`), plus an idempotent second run.
- 19 and 12 `def test_` functions (30 and 12 collected, 42 total) in
  `tests/cp/test_branch_sweep.py` and `tests/cp/test_branch_sweep_apply.py`; doc
  `docs/control-plane/BRANCH-SWEEP.md`.

### 2.4 The sweep deletes refs only in the repository it is pointed at

`run_git` invokes `git --git-dir <repo> ...` (`hive/cp/branch_sweep.py:58-60`), so
`--repo` must be a **filesystem path** to a bare repository: an `ssh://` remote is
not accepted and there is no `push` call in the module. The docstring calls it
"the bare git repository (the working remote)" (`:400`). So to delete branches
that live on ARGONAS, the sweep must run against ARGONAS's own bare repository
directory (on the host that stores it, or a mount of it). A **clone deletes refs in
the clone, not on ARGONAS**, and is useful only for the read-only `report`.

### 2.5 Deletions bypass the forge adapter, and are not unique to the sweep

`forge_gates.validate_refspecs(..., allow_delete=False)` refuses any ref deletion
(`hive/cp/forge_gates.py:186`); `push_to_forge` hard-codes `allow_delete=False`
(`:242`) and its docstring is "never forces, never deletes, never mirrors"
(`:218`). The sweep deletes with a local `update-ref -d`
(`hive/cp/branch_sweep.py:389`), outside that choke point. It is **not** the only
such path: `hive/cp/live_mergetrain.py:321` (`drop_candidate`) also deletes one
candidate ref. The sweep is the only human CLI aimed at the stale-branch pile.

### 2.6 Reconciliation primitives exist; the job does not

`classify_drift` (`hive/cp/forge_gates.py:279`) returns `in_sync`,
`gitlab_behind`, `argonas_behind`, `diverged` or `unrelated`. `mirror_to_backup`
(`hive/cp/forge_gitlab.py:319`) pushes ARGONAS forward only when the branch is
`argonas_behind`; otherwise it records a `forge_drift` decision and asks a human
(`:349-351`). `fleet-ops` is exempt and never goes to GitLab (`forge_ports.py:87`).
**But nothing constructs the adapter:** `grep -rn "ForgeConfig(" --include=*.py .`
returns only `tests/cp/forge_fakes.py:101` and `tests/cp/test_forge_gitlab.py`, and
there is no `HIVE_FORGE_MODE` variable anywhere. Reconciliation has primitives and
zero executor — as ADR-D-HCP1 §2.4 found.

### 2.7 Sequencing: the reconciliation should follow D-HCP1

ADR-D-HCP1 decides *where a merge is written*. Reconciling before that answer
exists risks fixing divergence the next merge recreates — an argument, not a fact
recorded in this repo. LOGJAM-MATRIX row 8 (`docs/control-plane/LOGJAM-MATRIX.md:14`)
lists "one-time reconciliation per repo (APPROVAL); unrelated histories → question
each; force-push NEVER", status `design only`. The job's supplied text says
"Reconcile per repo after D-HCP1", but that file is absent (§2.8) and
`MIGRATION.md` never mentions D-HCP1, so the sequencing rests on the argument.

### 2.8 The backlog numbers do not agree — could not verify which is right

- `docs/control-plane/MIGRATION.md:16`: "sweep of the **381** unmerged
  `review/`, `hv/`, `fix/` branches … forge reconciliation for the **6 divergent
  and 3 unrelated** repos".
- `docs/astra/evidence/STATE.md:73`: inventory gave "24 equal, **12 diverged**,
  38 no GitLab repo or branch".
- `WORK-BREAKDOWN.md:23` (rank 17) repeats 381; `:24` (rank 18) says "divergence
  0 on a test repo pair".

**Could not verify:** the real branch count (381) or the diverged-repo count (6 vs
12). The source inventories (`doctor-prod/FORGE-INVENTORY-20261105.txt`) are not in
this repo and no live remote was queried by this ADR. The two documents disagree by
a factor of two, which matters for how many approvals reconciliation costs; treat
both as unconfirmed until plan step 1. **Also could not verify:** the backlog file
`refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md` is absent (searched by
name and content; `grep -r "HCP-11"` finds nothing), so backlog items are named by
identifiers in `MIGRATION.md`, `WORK-BREAKDOWN.md` and `LOGJAM-MATRIX.md`.

## 3. OPTIONS

### (a) Run the sweep as a one-time approved job; reconcile after D-HCP1

- **Benefit.** Uses a tool that already has dry-run, archive tags, a delete cap,
  compare-and-delete and a per-branch undo (§2.3). No new code. Removing stale
  branches is expected to make later drift comparison simpler — an assumption,
  since `classify_drift` works per branch and no code walks the pile.
- **Cost.** One operator run per repository, with a dry-run manifest reviewed in
  between; must run against ARGONAS's real bare repository (§2.4).
- **Risk.** A misclassification deletes a branch someone still wanted. Mitigated
  four ways: the open-jobs file protects referenced branches, `live` is never
  deleted, everything is archive-tagged first, and the manifest holds an `undo`
  line per branch.
- **Reversibility.** High: every deletion is one `git update-ref` from restored,
  and the archive tag stays.

### (b) Do the sweep automatically from the control plane

- **Benefit.** No human step; branches are swept continuously.
- **Cost.** Needs a new loop, a mode switch, a scheduler entry and a bus action —
  all new code, which this decision does not authorise, and a far larger blast
  radius than one reviewed pass.
- **Risk.** Runs unattended against real branches; a classification regression
  deletes live work on a schedule. The backlog calls these one-time jobs.
- **Reversibility.** Medium — you can undo refs, but you must first notice.

### (c) Skip the sweep; reconcile only

- **Benefit.** Smallest action; no deletion at all.
- **Cost.** The branch pile stays, and every operator reading a drift report must
  discount the stale branches by eye.
- **Risk.** Divergence stays large, so "divergence = 0" (LOGJAM-MATRIX row 8's
  proof metric) cannot be observed, and stale branches muddy drift classification.
- **Reversibility.** High (nothing done), but it leaves the problem in place.

## 4. RECOMMENDATION

**Option (a).** Run the sweep as a one-time approved job in dry-run, review the
manifest, then apply with an explicit `--max-delete`; reconcile per repo only
after ADR-D-HCP1 is decided.

Reasoning:

1. The tool is ready, and its safety properties are the ones we would design
   anyway (§2.3); nothing must be built to get the main benefit.
2. Doing it first is cheap and is expected to simplify later drift reading — but
   note `classify_drift` compares one branch at a time, so this is an assumption,
   not a proven saving.
3. Reversibility is per-branch and mechanical (§2.3), so the cost of being wrong
   is bounded and small.
4. Reconciling before D-HCP1 risks doubling the work: that ADR decides which
   forge is canonical (§2.7).
5. The order costs one operator sitting and one review — proportionate to a
   one-time cleanup.

**Strongest argument against:** if the branch pile is far smaller than the
backlog claims (§2.8) or mostly `live`, the sweep may delete almost nothing and
the dry-run review is a wasted approval cycle — in which case option (c) is
cheaper and the 381 figure was never real.

## 5. IMPLEMENTATION PLAN
Ordered steps. None are in this ADR's change set (documentation only).

1. **Measure.** Per repository, run the read-only report:
   `python -m hive.cp.branch_sweep report --repo <ARGONAS-bare-path> --target <T>
   --open-jobs open-jobs.json --format both`. A clone suffices here only because the
   report writes nothing; export `open-jobs.json` from the bus first (the tool never
   contacts it, `docs/control-plane/BRANCH-SWEEP.md`). Compare the real unmerged
   count with the 381 in §2.8.
2. **Dry run against the real repository.** `... apply --repo
   <ARGONAS-bare-path> --target <T> --open-jobs open-jobs.json --max-delete 50
   --manifest sweep-<repo>-<date>.json` (no `--apply`). Every `deleted[].branch`
   should be `redundant`, `superseded` or `abandoned`; `live`/protected entries
   belong under `skipped`.
3. **Spot-check the riskiest class.** Pick three `abandoned` branches and confirm
   by hand (`git log`, `git cherry`) that they carry nothing wanted — `abandoned`
   is the only class judged by age, not by content.
4. **Apply, capped, on the same real repository.** A clone would only change the
   clone (§2.4). Re-run step 2 with `--apply` and a `--max-delete` deliberately
   below the planned count, so the operator sees one capped batch succeed first.
   Keep the manifest.
5. **Verify.** Re-run `report` on that path: deleted branches gone,
   `live`/protected untouched, a second `apply` deletes nothing (`BRANCH-SWEEP.md`).
6. **Then reconcile per repo**: build the missing executor (ADR-D-HCP1 §2.4), run
   it in `mode="dry_run"` first, and record each repo's `classify_drift` result.
   `unrelated` histories get one question each; `fleet-ops` stays ARGONAS-only
   (`forge_ports.py:87`). Force is refused structurally: `+` refspecs
   (`forge_gates.py:175-176`), non-fast-forwards (`:258-259`), and
   `assert_never_force` on the argv (`:261-264`, defined `:191`).
7. **Tests.** The sweep suite must stay green: class rules
   (`tests/cp/test_branch_sweep.py`), tag-before-delete, cap and idempotency
   (`tests/cp/test_branch_sweep_apply.py`). No new sweep tests unless step 1
   reveals an uncovered classification. Reconciliation tests belong to D-HCP1.
8. **Rollout.** Per repository, never fleet-wide: report → dry-run manifest →
   capped `--apply` → verify; reconcile one repo to `in_sync`, then the next.
9. **Rollback.** Sweep: replay the manifest `undo` lines against the same bare
   path (`git --git-dir <ARGONAS-bare-path> update-ref refs/heads/<branch> <tip>`);
   archive tags remain a second source. Reconciliation: do not run it, or stop at
   `mode="dry_run"`; no force-push exists to undo.

**Backlog items unblocked** (ids not readable, §2.8): `WORK-BREAKDOWN.md` rank 17
"branch sweep job for the 381 unmerged branches"; rank 18 "forge reconciliation
job with per-repo approval"; `MIGRATION.md` "One-time approved jobs"; and
`LOGJAM-MATRIX.md` row 8 "Forge drift", which moves from *design only* toward
observed once reconciliation runs.

## 6. OPEN QUESTIONS FOR THE OPERATOR

1. **Which number is true — 381 branches and 6 diverged repos, or 12 diverged
   (§2.8)?** It decides the approval cycles needed; step 1 settles it. Is a
   re-measure acceptable before the operator approves anything?
2. **Where does the sweep run?** `--repo` must be ARGONAS's own bare path (§2.4):
   on the ARGONAS host, or over a mount from the runner host? Either way the git
   dir must be the real one; confirm which this fleet allows.
3. **Target branch per repo.** The tool defaults `--target main` (`:401`); some
   repos use `master`. Must the operator pass it explicitly per repo, and should
   a wrong target be an operator error rather than tool-handled?
4. **`--max-delete`.** Default 50. Should the first live run be capped well below
   the planned count (step 4), and who signs off raising it?
5. **`abandoned` age.** 14 days is the default. Is that right for this fleet, or
   should the first pass use a longer age so nothing recent is touched?
6. **Reconciliation owner.** Per-repo approval is required (LOGJAM-MATRIX row 8).
   Is that one approval per repo, or one for the whole set once the dry-run
   classifications are shown?

## 7. STATUS

**Proposed.** Awaiting the operator's answers on the six questions in section 6; no code was changed by this ADR.
