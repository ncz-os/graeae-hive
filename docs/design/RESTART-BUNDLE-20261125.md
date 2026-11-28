# Bus restart bundle, 2026-11-25 (for operator approval)

Owner: Lane B. Announcer: Lane A (announces the window to all sessions before the restart).
**No restart before the operator says go.**

Deployed bus on PYTHIA `/srv/agent-bus`: `07272d354`. Target: graeae-hive `main` `a8668a73c`
(fast-forward from the deployed commit; 18 files, +1842/-277).

## Wave 1: ready now (merged to main, structured non-author approve, full suite unchanged)

| # | Merge on main | What it does | Review | Tests |
|---|---|---|---|---|
| 1 | `50058702e` | Merge train: base is provenance. Rows whose head carries none of the base's unmerged commits move onto the lane target; stacked rows hold 24 h, then ONE job rebases only `base..head` onto the target into a new branch (fresh review) and the old row closes as superseded; self-based conflicts get one `[refresh]`; unreadable git waits. Unclassified rows (10-row git budget, classifier errors) no longer fall into `unknown_history:ask`. Includes the snapshot-base fix. | `nvidia/nemotron-3-ultra-550b-a55b` approve on `f7ea8ff71`, 3/3 chunks | 22 new + 9 updated; full suite 96 failures before and after, same set |
| 2 | `a8668a73c` | Dashboard: verify-only hosts shown as one Verify block after the all-purpose hosts. | `MiniMax-M3.1-Flash` approve on `9dffb1585` | 5 new; full suite 96 = 96 |
| 3 | `edf415dac` | Dashboard and status show the merge train only; merge-pass served as retired. | approved earlier today | merged earlier today |

### Wave 1 env/flag changes (exact values, in the bus/cp-runner environment)

| Variable | Value | Starts as |
|---|---|---|
| `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` | existing list **+ `rebase_own_commits_onto_target`** | live (without it the rebase action stays dry-run; the other new rules run through the existing `rebase_onto_target` / `retarget_to_configured_branch`) |
| `HIVE_CP_OWN_COMMITS` | unset (= on) | live |
| `HIVE_CP_REBASE_ONTO` | unset (= on) | live |
| `HIVE_CP_REBASE_ONTO_PER_REPO_HOUR` | unset (= 3) | live, capped |
| `HIVE_CP_TARGET_MOVING` | `cix-installer:<Phase 1 merge-release + 24 h, ISO, Z>` | set by Lane A; holds the 25 cix-installer stacked rows instead of rebasing them |

Kill switches if anything misbehaves: `HIVE_CP_OWN_COMMITS=off`, `HIVE_CP_REBASE_ONTO=off` (restart cp-runner only).

## Wave 2: NOT ready (listed so nothing is assumed shipped)

| Item | State 2026-11-25 19:20Z |
|---|---|
| Plan/hosted pins never bind to the local coder slot (`01a21365`, `hv/lb-plan-pin-binding-20261125`) | job still claimed (in progress) |
| Fall-through never offers an off provider; MiniMax role binds 3.1-Flash first (`01a2139f`) | job FAILED: needs a new round |
| Slot ledger idempotent lease (`01a21389-36f4`) | needs-review |
| Branch probe: slow origin retried, not cached (`01a21389-360b`) | done, not merged |
| Bus ride-along (`01a21389-37dc`) | done, not merged |
| One authoritative backlog (`01a21374-290c`) | needs-review |
| Verify-first dispatch (`hv/lb-verify-first-20261125` `1e1d1c349`) | delivered, not reviewed/merged |
| Muse Code worker rung (`hv/lb-musecode-worker-20261125` `662617d35`) | canary job failed; not merged |
| `off_until` provider stop in the route manifest (Meta until 12-01, **Alibaba until 2026-12-17T16:00Z**) | not written |
| Outcome contract phase 1 (no `done` on exit != 0 or without a typed record; requested vs actual model + `substituted`; typed verify/review outcome; reject future `ended_at`) | not written |
| Verify/e2e/merge jobs claim with a non-model binding (dashboard model panels count only model-bound jobs) | not written (part of phase 1) |

Wave 2 items join a later window once each is merged with a structured non-author approve.

## Deploy steps (wave 1)

1. Lane A announces the window to all sessions; confirm no deploy or merge in flight.
2. On PYTHIA, as root, chown every tracked path to `graeae-hive` first (11-25 trap: root-owned `docs/design` stopped the fast-forward halfway):
   `cd /srv/agent-bus && git ls-files -z | xargs -0 chown graeae-hive: && git ls-files -z | xargs -0 dirname -z | sort -zu | xargs -0 chown graeae-hive:`
3. Chown `.git` to the service user too (root-owned `.git/objects` subdirectories made the 11-25 fetch fail with "insufficient permission for adding an object to repository database"):
   `find .git ! -user graeae-hive -print0 | xargs -0 -r chown graeae-hive:`
4. `sudo -u graeae-hive git -C /srv/agent-bus fetch argo-jason && sudo -u graeae-hive git -C /srv/agent-bus merge --ff-only argo-jason/main`
   (must report a fast-forward from `07272d354`; if not, stop.)
5. Set the env values above in the bus/cp-runner environment file.
6. `systemctl restart graeae-hive` (bus, :5005), wait for `curl -fsS http://127.0.0.1:5005/v1/agents`, then `systemctl restart hive-cp-runner`.

**Expected blip:** :5005 down about 5-15 s. Worker claims and heartbeats during it fail and are retried on the next poll. No running job is lost: workers keep running and report when the bus is back.

## Checks after the restart (observable before/after)

| Check | Before | Expected after |
|---|---|---|
| `git -C /srv/agent-bus rev-parse --short HEAD` | `07272d354` | `a8668a73c` |
| Merge-train `target_mismatch` rows with `action=ask_human` | 50 (replay of the 97 live rows) | 2 (both deleted bases with no recorded sha) |
| Same replay: moved / held / rebase jobs | 34 / 13 / 0 | 34 / 13 / up to 48, at most 3 per repo per hour; cix-installer held by `HIVE_CP_TARGET_MOVING` |
| New `[refresh:rebase-onto]` jobs | none | branch `<branch>-onto-<tip8>`, `base_branch` = lane target, `parent_job_id` = old job; old row `done` with `closure_evidence.kind=rebased_onto_target` |
| Dashboard worker panel | verify-only hosts as host cards | one Verify block after the all-purpose hosts |
| Dashboard merge panel | merge-pass column | merge train only, merge-pass shown RETIRED |
| Canary | | submit one trivial job, it claims, delivers, reviews; `curl -fsS http://127.0.0.1:5005/v1/agents` succeeds for 10 min |

## Rollback (per item, any time)

- Whole bundle: `sudo -u graeae-hive git -C /srv/agent-bus reset --keep 07272d354` (the deployed commit before the bundle; `--keep` refuses to discard local changes, never `--hard`), then restart `graeae-hive` and `hive-cp-runner` (same blip).
- Item 1 only, no code change: `HIVE_CP_OWN_COMMITS=off` and `HIVE_CP_REBASE_ONTO=off`, restart `hive-cp-runner`. Rows return to the old hold-then-ask path.
- Item 1, rebase action only: drop `rebase_own_commits_onto_target` from `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` (dry-run), restart `hive-cp-runner`.
- Items 2 and 3 are dashboard-only: rollback = the whole-bundle reset.
