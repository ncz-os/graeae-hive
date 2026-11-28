# Investigation: `no_repo_mapping` (and the job-release thrash class)

**Date:** 2026-10-16  **Owner:** opencode  **Status:** root-caused; thrash fixed; worker fixes committed on worker lines (pending reconcile/deploy)

> Verified against source 2026-11-07 — see
> `docs/verification/investigation-no-repo-mapping-20261016.verification.md`;
> re-verified 2026-11-14 against the merged base
> (`deploy/integrate-20261017` @ `9c66a437`).
> The "Where it is emitted" section below describes the worker as it was on
> 2026-10-16; Fix 1 (worker registry fallback) landed the same day as
> `feat(hive-worker): resolve repos via the bus's PAT-generated registry`
> (6851996b) + `f4e7bf67` on `fix/hive-worker-registry-url-guard-20261016`.

## Symptom

Jobs fail / re-queue with `result.worker_error = "no_repo_mapping"`. Live example
observed this session:

```
id   01a146dc-e19c-72b6-8163-ffdc71b5c8c0
kind investigation:magnetar-installer-pool-online
status queued   retry_count 5   result {"worker_error":"no_repo_mapping","via":"hive_worker"}
```

A `retry_count` that keeps climbing with the job stuck in `queued` is the tell:
the job is **thrashing** (claimed → declined → requeued) rather than terminating.

## Where it is emitted

`hive_worker.py` (deployed `/opt/graeae/hive_worker.py`), the thin
claim/execute worker:

```python
repo_url = resolve_repo_url(job)
if not repo_url:
    release_job(job_id, "no_repo_mapping")   # -> PATCH status=queued + worker_error
```

At the time of the incident, `resolve_repo_url()` resolved **only** against a
hardcoded `REPO_MAP` (16 keys in the worker deployed on 2026-10-16; the
finalizer-branch blob also has 16) plus three URL-normalization regexes
(`_REPO_URL_RES`) that required the extracted slug to already be a `REPO_MAP`
key:

```python
# as of 2026-10-16 (pre-6851996b)
def resolve_repo_url(job):
    repo = (job.get("repo") or "").strip()
    if not repo: return None
    if repo in REPO_MAP: return REPO_MAP[repo]
    for rx in _REPO_URL_RES:
        m = rx.match(repo)
        if m and m.group(1) in REPO_MAP: return REPO_MAP[m.group(1)]
    return None
```

Since 6851996b the regex-extracted and bare-slug names fall back to
`_registry_repo_url(slug)` → `GET /v1/repos/{slug}` (300 s TTL cache) with
`REPO_MAP` kept as the offline fallback; only URLs that match no known
forge/ARGONAS pattern are refused (F4e7bf67).

The 2026-10-16-era worker emits exactly three release reasons —
`no_repo_mapping`, `malformed_job_id`, `invalid_head_branch`. (Later worker
lines added more, e.g. `workdir_outside_workspace_root` on 2026-10-17.) The
bus counts the malformed/branch reasons as job-level unschedulable
(`hive/bus/domain/jobs.py:JOB_LEVEL_DECLINE_REASONS`: `malformed_job_id`,
`invalid_head_branch`, `invalid_base_branch`); `no_repo_mapping` is
deployment-dependent since audit BLOCKING-1 (2026-10-16) and counts toward
dead-letter only when the repo is genuinely absent from the catalog (see the
Fixes table).

## Root causes

### 1. The worker ignores the PAT-generated repo index (primary)

The bus already builds and serves the authoritative, auto-updating repo catalog:

- build: `hive/registry.py:build_registry()` (gitlab PAT + github token + ARGONAS +
  buildkite + R2) → `data/repos.json` (built by `scripts/build_repo_registry.py`).
- serve: `GET /v1/repos`, `GET /v1/repos/{id}`, `GET /v1/repos/resolve?q=`.

Live: **123 repos** (sources `argonas, buildkite, github, gitlab, overlay`).
Worker `REPO_MAP`: **16** keys in the deployed worker (no worker blob in the
310-commit historical scan had 17 — sizes seen: 10, 15, or 16; the tracked
worker on the deploy branch still builds that 16-key map from `_FLEET_SLUGS`
(15 slugs) plus the `graeae-hive-mind` alias, as the offline fallback). So on
a worker without the registry fallback every repo not hand-added to
`REPO_MAP` (and every newly-created repo) was invisible until someone edited
the worker and redeployed — exactly what the PAT index was meant to end.
Since 6851996b the workers that carry the fallback resolve the rest through
`GET /v1/repos/{id}`.

### 2. Repo-less / noncommit kinds can never run

The bus classifies `investigation`/`analysis`/`review`/`triage`/`docs:` as
noncommit (`hive/bus/domain/workspace.py:ADMISSION_NONCOMMIT_PREFIXES`) — no repo
required at admission. But the worker **hard-requires** a repo for every job, so a
repo-less noncommit kind (like the magnetar `investigation:` job, `repo=null`)
is declined by every worker and can never complete. The two components disagree.

### 3. Requeued jobs never dead-lettered (FIXED — `f2ceeb9`)

The bus release path increments `retry_count` + backoff on **every** release, but
only increments `decline_count` (→ dead-letter at `MAX_DECLINE_REQUEUES=3`) when
`worker_error ∈ DECLINE_REASON_PREFIXES`. That tuple held only
`no_workspace_for_kind`/`no_workspace_for_repo` — **none** of the worker's three
reasons. Result: job-level-unschedulable jobs requeue forever (magnetar hit
`retry_count=5`). The fix adds `is_unresolvable_release()`; as landed,
`malformed_job_id` and `invalid_head_branch` count through
`JOB_LEVEL_DECLINE_REASONS` toward `MAX_DECLINE_REQUEUES=3`, while
`no_repo_mapping` stays out of `DECLINE_REASON_PREFIXES` and counts only when
the repo is genuinely absent from the catalog, on the larger
`NO_REPO_MAPPING_DECLINE_BUDGET` (20) — see the Fixes table.

### 4. Process: the worker was not on `master` (tracked there since 2026-11-02)

`hive_worker.py` was never on `master` at the time of the investigation, and
was absent from `deploy/integrate-20261017` too. Both are fixed now: the
deploy branch carries the worker as `deploy/hive_worker.py` (moved there in
`9fcd71f`, "deploy: track the worker that actually runs", 2026-10-27) and
`master` carries the same path since `e5cc0c29` (2026-11-02). The file is on
many other tracked branches as well — the deploy branches
(`deploy/hive-canonical-20261003`, `deploy/completion-integrity-20261001`, …),
`feat/hive-worker-finalizer-20261004`, the `fix/hive-worker-*` lines and
`wip/studio/2026-06-15-register-dedup` (re-checked at the 2026-11-14
verification: 5608 of 5979 remote-tracking tips carry `deploy/hive_worker.py`).
At the time of the investigation the **live** file's blob (`bf7a8eb4…`)
matched **no committed blob** — the running worker had on-host drift. The
tracked file is on a branch now, so the remaining gap is reconciling the live
file with the tracked blob and redeploying it.

## Impact

- Real work (esp. `investigation:`/`analysis:` jobs) silently bounces and never
  runs; orchestrators see "queued" not "failed".
- Wasted claim cycles + backoff churn; no dead-letter signal.
- Repo catalog investment (PAT index) is unused by the worker.

## Fixes

| # | Fix | State |
|---|-----|-------|
| 3 | count the three worker reasons toward dead-letter (`is_unresolvable_release`) | **done** `f2ceeb9` (2026-10-16; later refined by audit BLOCKING-1: `no_repo_mapping` is deployment-dependent and counts only when the repo is genuinely absent from the catalog, on the larger `NO_REPO_MAPPING_DECLINE_BUDGET` (20)) |
| 1 | worker resolves via `GET $HIVE_URL/v1/repos/{id}` (cached, TTL) with `REPO_MAP` as offline fallback; keep the "URL must come from the trusted catalog, never the job string" guarantee | **done** `6851996b` + `f4e7bf67` (2026-10-16, `fix/hive-worker-registry-url-guard-20261016`; the tracked worker is on the deploy branch and on `master` — the live-file reconcile is still open, see Fix 4) |
| 2 | noncommit kinds (bus's `ADMISSION_NONCOMMIT_PREFIXES`) run in a scratch workspace when `repo` is empty; skip clone/push in the finalizer | **done** `cbd04be3` (2026-10-16, read-only/noncommit jobs succeed without commits) |
| 4 | land `hive_worker.py` on `master` (or a single tracked deploy branch) and reconcile the live file | **done** for the tracking half (the deploy branch carries `deploy/hive_worker.py` since `9fcd71f`, `master` since `e5cc0c29`); reconciling the live file with the tracked blob is still open |

## Verify

```sh
# live: is a job thrashing? (retry climbing + status queued + worker_error)
curl -s http://192.168.207.67:5005/v1/jobs?limit=50 |
  python3 -c 'import sys,json;[print(j["id"],j["status"],j.get("retry_count"),j.get("result")) for j in json.load(sys.stdin)["jobs"]]'

# the PAT index the worker should use:
curl -s 'http://192.168.207.67:5005/v1/repos/resolve?q=graeae-hive'
```

## Refs

- `hive/bus/routers/jobs.py` (release path), `hive/bus/domain/jobs.py`
  (`DECLINE_REASON_PREFIXES`, `is_unresolvable_release`), `test_decline_reasons.py`
- `hive/registry.py`, `scripts/build_repo_registry.py`, `data/repos.json`
- `hive/bus/domain/workspace.py` (`ADMISSION_NONCOMMIT_PREFIXES`)
- worker: `deploy/hive_worker.py` on `deploy/integrate-20261017` (and `master`);
  `hive_worker.py` on `feat/hive-worker-finalizer-20261004`
