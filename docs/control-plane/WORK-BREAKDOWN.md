## Deliverable 6 — Ranked work breakdown

21 jobs, each one coding-agent branch with tests, reviewable in one round. Size: S ≤ 300 lines, M ≤ 800, L ≤ 1500. The first four ship phase 1.

| Rank | Job | Phase | Size | Done when |
|---|---|---|---|---|
| 1 | `hive/cp/lifecycle.py` + DDL + backfill with dry-run report | 1 | M | backfill of a production DB copy reports counts per state; every status × review_state combination tested |
| 2 | `hive/cp/disposition.py` port + `decisions` writer + `/v1/cp/lifecycle`, `/v1/cp/questions`, answer endpoint | 1 | M | 46 prototype tests pass under `tests/cp/`; API reference check passes |
| 3 | `merge_lanes` table + loader from merge-pass.toml + retarget action wired to RETARGET / REPO_NOT_CONFIGURED | 1 | M | 9 frozen rows → 8 retargeted + 1 question in dry-run; 5 kernel rows merge after approval |
| 4 | loop runner skeleton: `loop_control`, modes, budget/hour, heartbeat, dry-run decorator, `PUT /v1/cp/loops/{loop}` | 1 | S | dry_run writes decisions and changes nothing; off stops within a tick |
| 5 | merge train lane runner with base-suite cache, disjoint-file batches, bisect | 2 | L | synthetic 10-candidate queue verified with 2 base runs; bisect finds an injected failure |
| 6 | GitLab merge adapter + ARGONAS mirror + gate chain with never-force choke point | 2 | M | sandbox project merges; gate failure blocks with a decision; force flags rejected |
| 7 | diff classifier (code / test-only / doc-only) + touched-test selection | 2 | S | 95% agreement with hand labels on the last 50 merged branches |
| 8 | `routes` table + ledger from 429/credit headers and registry prices + `/v1/cp/routes` | 3 | M | synthetic 429 sets saturated_until; prices come only from the registry |
| 9 | reviewer loop: route pick, quorum, head match, delta review, carry verdict | 3 | L | replay of 20 real review records reproduces approvals; doc-only delta carries verdict |
| 10 | same-branch fix rounds in the worker + round cap handling | 3 | M | no -rN branch created end to end; cap behaviour matches disposition tests |
| 11 | `host_caps` from watcher specs + per-host capability file + `/v1/cp/hosts` | 4 | M | every fleet host listed with arch/ram/gpu/classes; temp host shows draining |
| 12 | placer inside `/v1/jobs/next` with `requirements`, `failed_hosts`, `placement_reason`, kind→requirement table, legacy pin filter | 4 | L | 18 prototype tests pass; bus contract tests unchanged; failed job re-offered elsewhere end to end |
| 13 | pool manager: quarantine, temp-host lifetime, slot targets, route reserve for review | 4 | M | quarantine after 2 host faults and release after window; slot targets equal today's formula at low load |
| 14 | `eligible_hosts` → `requirements` conversion + `submit_job.py` update | 4 | S | zero queued rows with pins on a DB copy |
| 15 | all 28 disposition classes live + `class_remedy` loop | 5 | M | a synthetic stuck class drains after the first remedy with rows_before/after recorded |
| 16 | operator console page (lifecycle by state/class, questions, lanes, hosts, routes, loop modes) | 5 | M | one page answers owner / waiting_for / escalate_at / human for any row |
| 17 | branch sweep job for the 381 unmerged branches | 5 | M | dry-run report reviewed; live run leaves live candidates untouched |
| 18 | forge reconciliation job with per-repo approval | 2/5 | M | divergence 0 on a test repo pair; unrelated history yields a question, not a push |
| 19 | deployer loop + doctor-lane auto deploy | 6 | L | forced bad health rolls back; doctor lane deploys a change end to end |
| 20 | deletion PRs per phase + `docs/ENVIRONMENT.md` update | 1–6 | M each | env-usage audit passes; knob count ≤ 12 |
| 21 | `POST /v1/cp/replay` + the 19 `doctor_replay_cases.json` cases as disposition table tests | 5 | S | all 19 cases map to the expected action |
