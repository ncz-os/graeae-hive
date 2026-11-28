# ADR-D-HCP1: The merge write path (HCP-01)

- **Status:** Proposed
- **Date:** 2026-11-07
- **Decision owner:** Operator (Jason Perlow)
- **Scope:** Documentation only. This ADR changes no production code.
- **Base:** `deploy/integrate-20261017` at `8a39485c`

## 1. DECISION NEEDED

We must choose one place where a merge is written: GitLab (through its API,
with ARGONAS following as a mirror) or ARGONAS (through `git update-ref`, with a
separate mirror job pointing at GitLab). We need to decide now because both
paths exist in the code, only the ARGONAS one is wired, and the 2026-10-28 rule
says GitLab is source of truth. If we do nothing, the fleet keeps writing
merges straight to ARGONAS, GitLab drifts further from what people are told is
canonical, and every new merge makes the eventual reconciliation bigger.

## 2. CONTEXT (verified)

### 2.1 The 2026-10-28 rule: GitLab is source of truth

`docs/astra/evidence/STATE.md:72` records the operator decision verbatim:

> (2) 'gitlab and argonas need to be consolidated' -> starting read-only
> divergence inventory of all ARGONAS repos vs GitLab ncz-os; **GitLab is
> source of truth (CLAUDE.md 2026-10-28)**; pushes to GitLab need secret gate
> each; zoder/mnemos have known divergence.

The same file records the starting inventory as 24 repos equal, 12 diverged, 38
with no GitLab repo or branch. The divergence is real, not hypothetical.

**Could not verify:** the rule cites `CLAUDE.md 2026-10-28`, but no `CLAUDE.md`
exists in this repository. It is verifiable only through this paraphrase, not
its cited primary text.

### 2.2 The design says GitLab primary, and calls the work "design only"

`docs/control-plane/LOGJAM-MATRIX.md:14` (row 8, "Forge drift"):

> GitLab API merge is the only write; ARGONAS mirror push after; gates before
> any push; fleet-ops ARGONAS-only ... force-push NEVER ... divergence = 0 and
> stays 0; gate-failed pushes = 0 | **design only**

"design only" is the status. This is the gap HCP-01 closes.

### 2.3 The GitLab adapter exists and is complete

`hive/cp/forge_gitlab.py:3` restates the rule in code: "GitLab is PRIMARY, every
candidate is pushed and merged there through the GitLab REST API; ARGONAS ... is
a backup mirror that follows GitLab". The pieces named in the backlog all exist:

| Piece | Location |
| --- | --- |
| `merge_candidate` (open/find MR, require green pipeline, merge without squash) | `hive/cp/forge_gitlab.py:208` |
| the merge call (`PUT /merge_requests/{iid}/merge`) | `hive/cp/forge_gitlab.py:277-278` |
| `mirror_to_backup` (fast-forward ARGONAS, record drift, never force) | `hive/cp/forge_gitlab.py:319` |
| `land` (push -> merge on GitLab -> mirror) | `hive/cp/forge_gitlab.py:363` |
| the single outward-push choke point | `hive/cp/forge_gates.py:209` |
| drift classification table | `hive/cp/forge_gates.py:279` |
| ports and production implementations | `hive/cp/forge_ports.py:42-58`, `:136`, `:149` |
| decisions written to the `decisions` table | `hive/cp/forge_gitlab.py:55` |

Two properties matter for option (b): `push_to_forge` is the only outward push
and refuses force, `+` refspecs, `--mirror`, deletions and non-fast-forwards
(`hive/cp/forge_gates.py:209-271`); and `validate_refspecs` blocks a *deletion*
of a protected branch, not an *update* (`:166-186`), so a mirror updating
`master` is permitted and no gate changes for option (a).

### 2.4 Nothing in production constructs the GitLab adapter

This is narrower than the backlog's "only need wiring". `grep -rn
"ForgeAdapter(" --include=*.py .` returns **zero** hits under `hive/`; the only
constructions are in `tests/cp/forge_fakes.py` and
`tests/cp/test_forge_gitlab.py`. `GitLabHttpClient` and `ForgeConfig(mode=...)`
are likewise never constructed in `hive/`, and `hive/cp/runner.py` does not
import `forge_gitlab` — though the docstring says the mode "is injected by the
loop runner" (`hive/cp/forge_gitlab.py:12-14`). The adapter is complete, tested
and *not called*: "wiring" means creating a call site, not connecting one.

### 2.5 The ARGONAS path is what actually runs

`hive/cp/live_mergetrain.py` is the registered handler for the merge action
(`live_registry.register(LOOP, ACT_MERGE, merge)` at `:610`). It performs one
compare-and-swap on the bare repository over ssh — fast-forward at `:309`,
merge commit at `:222`, both `update-ref` against an expected old sha — with the
host from `HIVE_MERGE_SSH_HOST`, no default (`:74`, `:159`, `:170`). Gates are
enforced in `merge()` at `:538-600`: not lane B (`:543-546`), `apply is True`
(`:548`), a recorded approval (`:550-551`), a non-author structured approve
(`:552`), then suite green, secret gate and the ancestor check. Its docstring
says it "never talks to GitHub or GitLab" (`:6-8`). It is inert: `apply` is
"false everywhere today, so the train is inert" (`:12`, `:547`;
`docs/control-plane/RUNNER.md:297`).

### 2.6 A second write port is also unimplemented

`hive/cp/merge_train.py:191` declares `push(repo, target, sha, expected_tip)`,
used by the lane runner at `:528`. No implementation exists in `hive/` (grep for
`expected_tip` returns only the declaration). Whichever path we pick, this port
must be pointed at it: this lane runner (mode `HIVE_LOOP_MERGE_TRAIN_MODE`) is
the batch merge engine.

### 2.7 Five switches currently decide "do we write"

`ForgeConfig.mode` defaults `off` (`hive/cp/forge_ports.py:84`);
`HIVE_LOOP_MERGE_TRAIN_MODE` defaults `dry_run` (`docs/ENVIRONMENT.md:211`);
`HIVE_MERGE_LANES_MODE` defaults `dry_run` (`hive/cp/merge_lanes.py:54`); lane
`apply` is false everywhere (`hive/cp/live_mergetrain.py:12`); and
`HIVE_CP_MERGE_COMMIT` is off (`:81`). Any rollout must move these together, or
it will appear to work while writing nothing.

### 2.8 Backlog items

**Could not verify:** the backlog file named in the job,
`refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md`, does not exist in
this repository (searched by name and by content; `grep -r "HCP-01"` finds
nothing). Section 5 names work by content and by identifiers that do exist here
(LOGJAM-MATRIX row 8, INBOX item 25, module names).

## 3. OPTIONS

### (a) Merge through the GitLab API, then mirror to ARGONAS

- **Benefit.** Matches the 2026-10-28 rule (§2.1) and the recorded design
  (§2.2). The gate chain, pipeline check and no-squash setting already exist
  and are tested. One authority answers "what is merged". `land` mirrors only
  on a clean fast-forward and records drift otherwise
  (`hive/cp/forge_gitlab.py:319-343`), so ARGONAS cannot silently gain a commit
  GitLab lacks.
- **Cost.** A call site must be written (§2.4). It needs a GitLab project id
  per repo, a token, and runner-to-GitLab reachability.
- **Risk.** Merges block when GitLab is down or slow — a new single point of
  failure on a path that today needs only ssh to ARGONAS. The attributed
  merge-commit path in `live_mergetrain` has no GitLab equivalent yet:
  `merge_candidate` merges the MR as the API caller and returns
  `merge_commit_sha` or the head sha (`hive/cp/forge_gitlab.py:280`).
- **Reversibility.** High. Both paths remain in the tree; the choice is a
  switch plus which handler is registered. Flipping to `off`/`dry_run` stops
  writes immediately.

### (b) Keep ARGONAS `update-ref`, add a mirror job to GitLab

- **Benefit.** Smallest change to what runs today: the executor, its gates and
  its CAS semantics are already live and reviewed (§2.5). No new GitLab
  dependency for the merge itself.
- **Cost.** A new mirror job, scheduler, drift table and retry/backoff, run
  forever. Two writers is more code than one writer plus a follower.
- **Risk.** When the mirror lags or breaks, GitLab is stale while being called
  canonical — the worst combination, because people act on it. The mirror
  pushes *to* GitLab, so the secret gate must run in that direction too; an
  error there pushes unscreened history to a forge. It also contradicts §2.1
  and needs an explicit reversal of the 2026-10-28 rule.
- **Reversibility.** Medium. Reversing later means untangling which commits
  travelled in which direction.
- **Honest note.** Reasonable only if GitLab availability is unacceptable for
  merges — which the operator has not said.

## 4. RECOMMENDATION

**Option (a): merge through the GitLab API, then mirror to ARGONAS.**

1. It is the only option consistent with the rule that already exists (§2.1).
   Option (b) is not an implementation choice; it is a request to reverse that
   rule, which should be done explicitly and separately if wanted.
2. Most of the work is done and tested (§2.3). What remains is bounded: a call
   site, per-repo project ids and tokens, and a rollout.
3. Failure modes are asymmetric in (a)'s favour: if GitLab is down, merges wait
   — visible, safe, self-correcting. If a mirror is down in (b), GitLab is
   quietly wrong — invisible.
4. ARGONAS keeps its backup role and cannot be corrupted: `mirror_to_backup`
   refuses to push on any classification other than `argonas_behind` and
   records drift for a human (§2.3).

**Strongest argument against:** as wired, the ARGONAS path is the only route
that can write today and it passes six gates including a non-author approval, a
green suite and a secret gate; replacing it with an API call makes merge
throughput depend on a service that is currently only a catalog source, and will
block every merge whenever GitLab is unreachable.

## 5. IMPLEMENTATION PLAN

Ordered steps. None are in this ADR's change set (documentation only).

1. **Make the target concrete.** For each repo in the merge lanes, record a
   GitLab project id and default branch, as `Project`
   (`hive/cp/forge_ports.py:97`). Unmapped repos are refused, not guessed.
2. **Build the missing call site (§2.4).** Construct `ForgeAdapter` with
   `SubprocessGitRunner`, `GitLabHttpClient` and `sqlite_decision_sink` in
   `hive/cp/runner.py`, and replace the handler registration at
   `hive/cp/live_mergetrain.py:610` with the forge path behind a switch that
   defaults to today's behaviour.
3. **Keep the six gates in front of it.** The gates live in `merge()`
   (`hive/cp/live_mergetrain.py:538-600`); they must run before `land`, not
   inside it, or the approval, lane-apply, suite and lane-B checks are lost.
4. **Point the lane-runner port at the same path.** Implement
   `hive/cp/merge_train.py:191` (§2.6) on `push_candidate` + `merge_candidate`.
5. **Add a scheduled reconciliation job** reporting `classify_drift`
   (`hive/cp/forge_gates.py:279`) per repo and target, giving the 12 diverged
   repos from §2.1 a one-time, human-approved catch-up path (LOGJAM-MATRIX row
   8's stated remedy) and making "divergence = 0" observed rather than assumed.
6. **Tests.**
   - Call site: the runner constructs the adapter with `mode="off"` by default
     and writes nothing.
   - Refusals: merge refused when the pipeline is missing, red, or
     absent-but-CI-enabled (`tests/cp/test_forge_gitlab.py:129-147`); mirror
     records drift instead of pushing when ARGONAS is ahead (`:65`).
   - Integration (fakes): after a merge, ARGONAS equals GitLab's returned sha;
     on a mirror block, `drift` is recorded and ARGONAS is unchanged.
   - Regression: `tests/cp/test_forge_gates.py` stays green — the choke point
     is the safety property being relied on.
7. **Rollout**, each step observed before the next: `mode="dry_run"` with lanes
   still `apply=false` -> confirm `dry_run` decisions on real repos ->
   `apply=true` on one non-kernel, non-image lane -> `mode="live"` on that lane
   only -> widen. Keep `HIVE_LOOP_MERGE_TRAIN_MODE` at `dry_run` until step 4
   lands.
8. **Rollback.** Set `ForgeConfig.mode="off"` (or
   `HIVE_LOOP_MERGE_TRAIN_MODE=dry_run`, `HIVE_MERGE_LANES_MODE=dry_run`) and
   restart the runner; the ARGONAS `update-ref` path remains in the tree
   (§2.5), so reverting the registration restores today's behaviour. ARGONAS
   needs no rollback: the mirror only pushes fast-forwards, and a blocked
   mirror writes nothing.

**Backlog items unblocked** (by name, since ids were not readable, §2.8):
LOGJAM-MATRIX row 8 "Forge drift" moves from *design only* to implemented;
INBOX item 25 (live merge train) gains a canonical merge authority instead of a
local one; the merge-lane batch runner (`hive/cp/merge_train.py`) gains an
implementation for its push port.

## 6. OPEN QUESTIONS FOR THE OPERATOR

1. **GitLab as a hard dependency under (a):** is a pause in merges during a
   GitLab outage acceptable, or must ARGONAS availability be preserved? If the
   latter, we need a stated fallback policy, not a second writer.
2. **Which GitLab is canonical?** §2.1 says "GitLab ncz-os"; the registry
   default is `https://gitlab.com` (`hive/registry.py:96`). Which is
   authoritative for the merge path?
3. **Merge commits:** should fleet merges carry an attributed merge commit
   (author Jason Perlow), as the ARGONAS path can
   (`hive/cp/live_mergetrain.py:77-79`), or is a GitLab fast-forward/no-squash
   merge acceptable? This changes the cost of (a).
4. **The 38 repos with no GitLab repo or branch** (§2.1): in scope for
   canonicalisation, or are some deliberately ARGONAS-only like `fleet-ops`
   (`hive/cp/forge_ports.py:87`)?
5. **Should the 2026-10-28 rule live in this repository** rather than only be
   cited? Its cited primary source, `CLAUDE.md`, is not present (§2.1).

## 7. Status

**Proposed.** Awaiting the operator's decision on the five questions in
section 6. No code was changed by this ADR.
