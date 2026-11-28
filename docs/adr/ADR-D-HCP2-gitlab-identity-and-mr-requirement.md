# ADR-D-HCP2: GitLab identity and the MR requirement

- **Status:** Proposed
- **Date:** 2026-11-07
- **Decision owner:** Operator (Jason Perlow), id D-HCP2
- **Scope:** Documentation only. This ADR changes no production code.
- **Base:** `deploy/integrate-20261017` at `4395c8f3`

## 1. DECISION NEEDED

We must choose **who** the fleet acts as when it writes to GitLab — a project
access-token bot, or the operator's own account — and **whether** a branch may be
merged directly or must go through a merge request (MR) first. We need to decide
now because the GitLab adapter is written and reviewed but not yet wired, so
every repo configured before the answer is set will bake in whatever identity
and path was picked first (the merge itself is the subject of
`docs/adr/ADR-D-HCP1-merge-write-path-hcp-01.md`). If we do nothing, merges keep
going to ARGONAS only, under the operator's ssh login, and no GitLab branch
protection or MR review is ever in force — which is today's state.

## 2. CONTEXT (verified)

Each claim was checked against this tree at HEAD `4395c8f3`.

### 2.1 The backlog line this decision answers

`docs/control-plane/RISKS.md:11` names the risk verbatim:

> GitLab permissions, protected branches, MR requirement ... API merge may need
> a bot account or MR flow ... check per repo; kernel/image likely want MRs even
> with apply=false

That is the whole backlog text for this item. It also names the check to run
first: **protected branches per repo**.

### 2.2 Today the fleet acts as the operator, over ssh, not as a bot

The only live merge path is the ARGONAS merge train. It reaches the bare repo
with `ssh` **as a named user**, not through GitLab: `hive/cp/live_mergetrain.py:220`
builds `["ssh", "-o", "BatchMode=yes", f"{self.user}@{self.host}", command]`, and
the default user is `"jasonperlow"` (`:207`). The host is configuration
(`HIVE_MERGE_SSH_HOST`, no default, `:94-95`). Merge commits are authored as the
operator — `MERGE_COMMIT_AUTHOR = ("Jason Perlow", "jperlow@gmail.com")`
(`hive/cp/live_mergetrain.py:99`). So the identity used today is the operator's,
and the transport is ssh, not a GitLab token.

### 2.3 The GitLab adapter takes an injected token, and its caller is unwired

`GitLabHttpClient` accepts `token` and sets the `PRIVATE-TOKEN` header
(`hive/cp/forge_ports.py:149-157`); "the token is injected, never read here". The
registry reads `gitlab_pat` from config (`hive/core/config.py:77`, fed from the
`GITLAB_PAT` environment variable at `:112`) and uses it read-only to discover
projects (`hive/registry.py:96-102`). **No production code constructs
`ForgeAdapter`:** `grep -rn "ForgeAdapter(" --include=*.py` finds only
`tests/cp/forge_fakes.py` and `tests/cp/test_forge_gitlab.py`. The identity
question is open precisely because the GitLab writer is not yet called.

### 2.4 The adapter's only merge path is an MR, and no caller pushes the target

`merge_candidate` always opens or finds an MR and merges *that*: it lists open
MRs (`hive/cp/forge_gitlab.py:239`), creates one if absent with `squash: False`
(`:249-250`), requires a green head pipeline where the project has CI
(`:262-275`), and merges via `PUT .../merge_requests/{iid}/merge` (`:278`). Its
docstring: "GitLab has no endpoint that moves a protected branch directly"
(`:211-213`). The candidate branch is pushed first by `push_candidate` (`:169`),
through the single choke point `push_to_forge`, which refuses force, `+`
refspecs, mirror, deletion and non-fast-forwards
(`hive/cp/forge_gates.py:209-271`). Two nuances matter. "Direct" *is* possible
through that choke point: deletion is always refused (`validate_refspecs` with
`allow_delete=False`, `:183-185`), but an *update* of a protected branch is not
checked there, so a fast-forward update of `refs/heads/<target>` would pass
(`:250-259`). No current caller does that, though — the only calls move a
candidate branch (`:197`) or mirror GitLab to ARGONAS (`:353`). So "direct
merges" today means keeping the ARGONAS `update-ref` path as the merge
authority (the status quo), not switching GitLab on.

### 2.5 "Protected" is a local guess; GitLab's real settings are unread

`ForgeConfig.protected_branches` defaults to `{"main", "master"}`
(`hive/cp/forge_ports.py:88`); each `Project` may add its own (`:102`). The
effective set is the union of config, project and default branch
(`hive/cp/forge_gates.py:241`), and the gate blocks *deleting* a protected
branch (`:185`). The code never reads GitLab's real protection: grep finds only
the comment at `hive/cp/forge_gitlab.py:211`; there is no `/protected_branches`
call. So the backlog's per-repo protection check is genuinely undone.

### 2.6 The commit author gate already forbids an AI/bot identity

`check_authors` fails any identity naming an AI tool and any email outside a
configured allow-list (`hive/cp/forge_gates.py:111-121`). That gate concerns
**commit authors**, not the GitLab **API account**: a bot token may open and
merge MRs while every commit inside stays the human author.

### 2.7 Kernel and image are first-class repo classes

`REPO_CLASSES = ("normal", "kernel", "image")` (`hive/cp/merge_lanes.py:79`),
carried as `repo_class` on the lane (`:153`). Since 2026-11-07 a kernel/image
lane with `apply = true` "merges like any other lane" (`:19-23`); both remain
non-deployable (`NEVER_DEPLOY_CLASSES`, `hive/cp/deployer.py:62`). The backlog's
"kernel/image likely want MRs" cuts against that relaxation unless the MR
requirement is enforced at the repo level.

### 2.8 The operator is the recorded human gate on GitLab, by hand

`docs/astra/evidence/STATE.md:98` records the practice: work is pushed to
ARGONAS and "pushes ARGONAS only, I gate+push GitLab". `:72` records the
2026-10-28 decision that "GitLab is source of truth" and that pushes to GitLab
need the secret gate. That is the operator's recorded manual gate; no bot with
GitLab write access is recorded, but that absence is not proven (§2.9).

### 2.9 What I could NOT verify

- The job's backlog file `refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md`
  is not in this repo. Section 5 names work by identifiers that do exist here.
- **GitLab's actual per-repo protection and MR settings** — no inventory or API
  snapshot is in the tree; step 1 collects it.
- Whether `gitlab_pat` (`hive/core/config.py:77`) is a personal or project token
  and its scopes (`api` vs `read_api`). The token is not in the tree.
- Repo namespace ownership and bot membership — no membership data here.

## 3. OPTIONS

"Bot" = a project/group access token on a dedicated non-human account;
"operator" = the human's own token or ssh key.

### Identity: (I-a) bot token vs (I-b) operator account

**I-a Bot token for normal repos; operator only where a repo requires a human.**
- *Benefit.* The account that writes is meant to write: revoking a leaked token
  or the operator leaving does not take the fleet down, and audit shows "the bot
  merged" distinctly from human actions. Commits stay the human author (§2.6).
- *Cost.* One token per GitLab instance plus repo membership; provision the
  secret to the runner (already injected, §2.3).
- *Risk.* A bot with `api` scope is a standing write credential; a leak can push
  and merge anywhere it is a member. Mitigate with least-privilege membership
  and short expiry.
- *Reversibility.* High: swap the secret; no code change.

**I-b Operator account.**
- *Benefit.* No new accounts; matches today's practice (§2.8).
- *Cost.* The fleet shares a human credential reachable by every checkout/script.
- *Risk.* A leak compromises every repo the human can touch; auditing what the
  fleet did becomes impossible, because bot and human are one actor.
- *Reversibility.* High technically; account separation cannot be recovered for
  actions already taken.

### MR path: (M-a) require MRs vs (M-b) allow direct merges

**M-a Require MRs (at least for kernel/image).**
- *Benefit.* The only merge the adapter implements (§2.4). An MR is where
  GitLab enforces protection, required approvals and the green-pipeline check
  already awaited (`hive/cp/forge_gitlab.py:262-275`). Worth most where mistakes
  cost most: kernel/image (§2.7).
- *Cost.* One MR object per merge; a dependency on GitLab's merge API.
- *Risk.* A merge blocks when CI is red for an unrelated reason
  (`hive/cp/forge_gitlab.py:262-275` refuses on any non-success).
- *Reversibility.* High: project setting plus adapter switch; turning it down
  returns to the ARGONAS path (§2.2).

**M-b Allow direct merges.**
- *Benefit.* Keeps the current single write (`update-ref` on ARGONAS) and the
  merge train's six gates.
- *Cost.* GitLab gains no protection; the "source of truth" (§2.8) has no review.
- *Risk.* GitLab refuses direct pushes to a protected default branch for most
  tokens, so M-b in practice means "not GitLab", contradicting §2.8.
- *Reversibility.* High, but once direct merges are the norm, enabling MRs later
  freezes whatever the bot was already allowed to do.

## 4. RECOMMENDATION

**Bot token for normal repos; operator only where a repo requires a human; MRs
required for kernel and image repos (and any repo whose GitLab settings say
"merge requests only"); check each repo's protected branches before configuring.**

1. **Identity (I-a).** The token is already an injected value, not code (§2.3),
   so choosing a bot is configuration; it restores the separation the operator
   practices by hand (§2.8) and keeps commit attribution human (§2.6).
2. **MR path (M-a).** The adapter only knows the MR path (§2.4); a direct GitLab
   merge would be new call-site code. Requiring MRs lets GitLab's protection
   actually apply, most valuably where mistakes cost most — kernel and image.
3. **Kernel/image first.** The backlog predicts it (`docs/control-plane/RISKS.md:11`),
   and those classes were only recently allowed to merge on `apply = true` (§2.7).
4. **Protected branches first (§2.5).** The code's "protected" is a local guess;
   GitLab's real settings are unread, so configuring a bot against a repo whose
   protection forbids its merges would fail at the first merge.

**Strongest argument against:** a bot token is a new standing write credential
with `api` scope, and the operator's manual gate (§2.8) is the only gate
recorded today, with no automation holding GitLab write access — making the
fleet a GitLab member lowers the bar for what one leaked secret can destroy.

## 5. IMPLEMENTATION PLAN

None of these are in this ADR's change set (documentation only).

1. **Inventory protected branches (first).** Per repo, record GitLab's real
   default branch, whether the target is protected, and the "merge requests
   only" flag — as data a `Project` can carry (`hive/cp/forge_ports.py:96-105`).
   Unreadable repos are not configured.
2. **Create the bot identity.** A dedicated account and a project/group access
   token with `api` scope limited to the repos the fleet writes, short expiry,
   stored only in the runner's secret environment (injected, §2.3).
3. **Set per-repo MR requirements in GitLab.** For kernel/image and flagged
   repos, enable "merge requests only" on the protected target and require the
   pipeline the adapter already waits for (`hive/cp/forge_gitlab.py:262-275`).
4. **Per-repo classification.** Add `require_mr` and a `bot`/`operator` field
   beside `repo_class` on the lane (`hive/cp/merge_lanes.py:140-158`) so the
   choice is data. This is the one production change the decision implies.
5. **Wire the adapter with the bot token.** Point the `ForgeAdapter`
   construction (absent in production, §2.3) at the bot token and the step-4
   table.
6. **Tests.** `merge_candidate` refuses to merge when the recorded protected set
   (from step 1) excludes the target — a new assertion on that method, not on
   the push-time union at `hive/cp/forge_gates.py:241` (which only blocks
   deletion); a kernel/image lane with `require_mr` never takes the direct
   `update-ref` path; an operator-account repo keeps `MERGE_COMMIT_AUTHOR`
   (`hive/cp/live_mergetrain.py:99`); `tests/cp/test_forge_gitlab.py` and
   `tests/cp/test_forge_gates.py` stay green.
7. **Rollout, observed each step.** One normal repo with the bot in `dry_run`
   (`ForgeConfig.mode` defaults `off`), then `live`, then one kernel repo with
   MRs required. Widen only when the `decisions` rows show the expected identity.
8. **Rollback.** Set the adapter `mode` to `off`/`dry_run`, revert the per-repo
   rows to operator defaults, revoke the bot token. The ARGONAS train (§2.2)
   remains the fallback throughout.

**Backlog items unblocked (by name; ids unreadable, §2.9):** the `RISKS.md` row
"GitLab permissions, protected branches, MR requirement" moves from unchecked
risk to decided policy; `LOGJAM-MATRIX` row 8 "Forge drift" gains a named
writer identity; HCP1 §2.4 "nothing in production constructs the GitLab adapter"
gains the identity/MR policy its call site must apply.

## 6. OPEN QUESTIONS FOR THE OPERATOR

1. **Bot scope:** is `api` acceptable, or must it split into read-only
   discovery and a merge-only write token?
2. **Kernel/image strictness:** must those repos require an MR *and* a human
   approval inside GitLab, or does the merge train's recorded approval satisfy
   the MR's required approver?
3. **Normal repos:** make MRs mandatory there too, or only use the MR flow
   (which the adapter does anyway) without GitLab refusing direct pushes?
4. **Operator fallback:** when protection or ownership blocks the bot, may the
   fleet fall back to the operator account, or must the repo stay ARGONAS-only?
5. **Pipeline gate:** `merge_candidate` refuses on any non-success pipeline
   (`hive/cp/forge_gitlab.py:262-275`). For a flaky-CI repo, is refusing the
   wanted behaviour, or do we need an explicit override?

## 7. Status

**Proposed.** Awaiting the operator's answers to section 6. No code was changed.
