# Verification: docs/DOCTOR_REMEDIATION.md and docs/DOCTOR_MODELS.md

Base: `origin/deploy/integrate-20261017` (commit `925ef70`). Checked 2026-11-01 by
reading the source named in the third column. Status is per-claim: VERIFIED
(matches), WRONG (fixed in the docs-fix commit), UNVERIFIED (not checkable from
source).

Line numbers were re-checked against `925ef70` on 2026-11-03, when this branch
was rebased onto that target: the citations point at the rebased tree, which is
the tree the merge pass will land. A citation is only useful if it resolves on
the branch being merged, so the ranges below are the current ones — do not
"restore" older numbers.

## A. docs/DOCTOR_REMEDIATION.md

| Claim | Where checked (file:function) | Status | Correction |
| --- | --- | --- | --- |
| `model_problem`, `healthy_alternative`, `delivered_head`, `_marked_within`, `_fields_unchanged`, `recent_audit` exist | hive/workers/doctor_remediation.py:603 (`model_problem`), 643 (`healthy_alternative`), 765 (`delivered_head`), 970 (`_marked_within`), 1307 (`_fields_unchanged`), 1353 (`recent_audit`) | VERIFIED | — |
| `max_cost_tier` is a ceiling; unreadable `cost_class` never chosen | hive/workers/doctor_remediation.py:578 (`_tier_index`, ceiling comment) | VERIFIED | — |
| `delivered_head` no longer stringifies `None` into `"none"` | hive/workers/doctor_remediation.py:765-791 (`delivered_head`), 781-791 (`_head_text`) | VERIFIED | — |
| `_marked_within(now=None)` means the real clock | hive/workers/doctor_remediation.py:970-1004 | VERIFIED | — |
| `recent_audit` accepts only `0 <= age < within` | hive/workers/doctor_remediation.py:1353-1370 | VERIFIED | — |
| Acts at most `MAX_AUTO_REMEDIATIONS` (2) times, then escalates | hive/workers/doctor_remediation.py:90 (`MAX_AUTO_REMEDIATIONS`), 1235ff | VERIFIED | env is `HIVE_DOCTOR_REMEDIATE_MAX_ATTEMPTS`, default `"2"` |
| Caps each sweep at `MAX_REMEDIATIONS_PER_SWEEP` | hive/workers/doctor_remediation.py:86 (`MAX_REMEDIATIONS_PER_SWEEP`), 2275 (cap applied in `sweep`) | VERIFIED | env `HIVE_DOCTOR_REMEDIATE_MAX_PER_SWEEP`, default `"10"` |
| Excludes lane B entirely (`is_lane_b_owned`) | hive/workers/doctor_remediation.py:211 (`is_lane_b_owned`), 1996-1997 (`remediate_one` first guard, `Outcome(status=SKIPPED, reason="lane_b_owned")`), 2201 (`_would_act` mirrors it so a lane-B row is never counted `deferred`) | VERIFIED | the predicate itself is `doctor_decline_paths.lane_b_row` (doctor_decline_paths.py:170); this module only re-exports it (206-208). `classify` does NOT call it — the exclusion is a `remediate_one` guard, before any classification |
| Durable per-(row, cause, head) marker; `HIVE_DOCTOR_REMEDIATE=0` + dry-run honoured | hive/workers/doctor_remediation.py:93 (`REMEDIATE_ENABLED`), 96 (`DRY_RUN`), 924 (`mark_key`) | VERIFIED | dry-run env `HIVE_DOCTOR_REMEDIATE_DRY_RUN` (falls back to `DRY_RUN`), default `"0"` |
| `MARK_TTL_SEC` 30 days; `ESCALATE_TTL_SEC` 7 days | hive/workers/doctor_remediation.py:102 (`MARK_TTL_SEC`), 105 (`ESCALATE_TTL_SEC`) | VERIFIED | envs `HIVE_DOCTOR_REMEDIATE_TTL` / `..._ESCALATE_TTL` |
| `plan.changes` keyed by bare row field name; holder qualifier stays on `Cause.fields` | hive/workers/doctor_remediation.py:798 (`class Cause`), 1091-1260 (`plan_for`) | VERIFIED | — |
| `BASELINE_FIELDS` has no `head_sha`, so the key cannot collide | hive/workers/doctor_remediation.py:315 (`BASELINE_FIELDS`) | VERIFIED | fields are `baseline, baseline_sha, base_sha, verify_baseline` |
| Executor posts `fields: {name: after}` to the admin reclassify path | hive/workers/doctor.py:6332 (`_remediate_apply_fields`); hive/bus/schemas.py:300-314 (`fields` at 314) | VERIFIED | see WRONG row below for the round-5 bare name |
| `fields` merged into `result` on the non-queued path; queued path archives/clears (FB51) | hive/bus/routers/admin.py:87 (`_merge_field_patch`), comment at hive/bus/schemas.py:307-314 | VERIFIED | — |
| Lost-update guard: one conditional UPDATE, conflict in `skipped_conflict` | hive/bus/routers/admin.py:129 (`_patch_result_cas`), 214, 267 | VERIFIED | compare is backend null-safe CAS; `IS ?` vs `=` history in the comment |
| Non-object `result` preserved under `previous_result`; `previous_result` key refused | hive/bus/routers/admin.py:77 (`PREVIOUS_RESULT_KEY`), 87-115 (`_merge_field_patch`) | VERIFIED | merge helper lives in `admin.py`, not the remediation module |
| Hand-over carries every planned `after` value (`_handover_result`); row `result.review_state` consumed by `review_queue.review_state` | hive/workers/doctor_remediation.py:1402 (`_handover_result`), hive/review_queue.py:1035 (`review_state`) | VERIFIED | — |
| `advance_review` hand-over for `WAITING_REVIEW` | hive/workers/doctor_remediation.py:2162-2170; wired at hive/workers/doctor.py:6394 | VERIFIED | `advance_review` is a `remediate_one` callback (param at remediation.py:1956), not a module function |
| Raw invalid-JSON result kept under `raw` (`result_dict`) | hive/workers/doctor_remediation.py:252-283 (`result_dict`) | VERIFIED | key shared with the `doctor._job_result_dict` loop-finaliser contract (doctor.py:4054) |
| `host_pin_fields` uses `all(...)`, not `any(...)` | hive/workers/doctor_remediation.py:423-447 | VERIFIED | — |
| Bus refuses only failed hosts (claimant rule) | hive/bus/routers/jobs.py `eligible_hosts` handling | VERIFIED | exact helper name in the doc not found; the `eligible_hosts` gating is as described |
| `remediate_one` judges requeue success on per-row lists, not HTTP 200 | hive/workers/doctor_remediation.py:1949 (`remediate_one`); `skipped_retry_budget`/`skipped_conflict` lists at admin.py:214-267 | VERIFIED | — |
| `MISSING_BRANCH`: head branch probed, pushed from workspace HEAD, else no requeue | hive/workers/doctor_remediation.py:127 (`MISSING_BRANCH`), 1149ff (`plan_for`) | VERIFIED | — |
| `no_provable_fix`, `no_workspace_rescuer`, `STRANDED_WIP` outcomes exist | hive/workers/doctor_remediation.py:131 (`STRANDED_WIP`), 2070 (`no_provable_fix`), 2107 (`no_workspace_rescuer`) | VERIFIED | — |
| `is_composite` shape check (36-hex, `head_sha[:28]` prefix, workspace tail) | hive/delivery_ref.py:57 | VERIFIED | lives in `hive/delivery_ref.py`, called at remediation.py:318 (`composite_baseline_fields`) |
| `doctor_loop_body(last)` runs the sweep after `run_needs_review_sweep`, guarded, logged as `remediation sweep: ...` | hive/workers/doctor.py:9944 (`doctor_loop_body`), 9849 (`remediation sweep:` log) | VERIFIED | interval gate `NEEDS_REVIEW_SCAN_INTERVAL` (default `"3600"`) at doctor.py:371 |
| Startup line `remediation enabled\|disabled dry_run=... max_per_sweep=... max_attempts_per_row=...` | hive/workers/doctor.py:9794 (`remediation_startup_line`), logged at 10034 | VERIFIED | — |
| Durable-state guard precedes bus listing; missing roster refuses | hive/workers/doctor.py:6377 (`remediation refused: durable state unavailable`), 6387 (`reviewer roster unavailable`); sweep itself at hive/workers/doctor_remediation.py:2240 (`sweep`) | VERIFIED | the guards are in the doctor's wiring, not the remediation module |
| `remediation:` key has a `COUNTER_TTLS` window | hive/workers/doctor_state.py:59 (`"remediation": 30 * 86400.0`) | VERIFIED | — |
| `DOCTOR_STATE_PATH` default `$XDG_STATE_HOME`/`$HOME/.local/state/hive-doctor/state.json` | hive/workers/doctor_state.py (state-path resolver) | VERIFIED | — |
| Regression files `test_doctor_remediation_20261031.py` (`test_r2_*`, `test_r5_*`, `test_r6_*`, `test_r7_*`, `test_close_*`, `TestInfraOverrideAgainstTheRealRoute`, `test_fixture_paths_are_portable`), `test_doctor_remediation_r6_20261031.py`, `test_doctor_remediation_r7_20261031.py`, `test_doctor_remediation_wiring_20261101.py`, `test_reclassify_fields_20261031.py` | repo root | VERIFIED | files live at the repo root, not under `tests/` (the doc never claims a directory) |
| Referenced base SHAs `f557f7c`, `0d1d402`, `901f2e3`, `a7b71dd`, `8185c70` | `git cat-file -t` | VERIFIED | all resolve to commits |
| Executor named bare `apply_fields` (round-5 section) | nowhere: no `def apply_fields` in hive/; real def is hive/workers/doctor.py:6332 | WRONG | fixed to `doctor._remediate_apply_fields` (the round-8 section already names it correctly) |
| `/srv/agent-bus` mount; live-log narrative; reviewer-panel dispositions | deployment / incident history | UNVERIFIED | not checkable from source; left as-is |

## B. docs/DOCTOR_MODELS.md

| Claim | Where checked (file:function) | Status | Correction |
| --- | --- | --- | --- |
| Everything lives in `hive/workers/doctor_models.py`; call site is `invoke_doctor_agent` in `doctor.py` | hive/workers/doctor_models.py:56-100 (`CHAIN_ENV`, tunables); call site `invoke_doctor_agent` in doctor.py | VERIFIED | chain entered via `chain_from_env` (doctor_models.py:938); legacy path kept when unset |
| Opt-in file `DOCTOR_MODEL_CHAIN` (TOML/JSON); `reserve` default 2, `max_attempts` default 4 | hive/workers/doctor_models.py:56 (`CHAIN_ENV`), 938-1000 (`chain_from_env` returns `None` when unset) | VERIFIED | — |
| Default order: cerberus-gpt-oss / tydeus-qwen38 / minimax-m3 / deepseek-flash / muse-spark with the stated models, hosts, ports, bases, guards | hive/workers/doctor_models.py:298-380 (`default_rungs`) | VERIFIED | cerberus `max_concurrent` 8; tydeus host `tydeus` port 8006; minimax/deepseek bases and `quota_guard`s as stated |
| Unknown-host local rung gets empty `base_url`, skipped, never guessed | hive/workers/doctor_models.py:277-297 (`_local_base`), 298ff (`default_rungs`) | VERIFIED | — |
| Slot table: llama `GET <root>/slots` + `is_processing`; vLLM `GET <root>/metrics` + running/waiting; openai none | hive/workers/doctor_models.py:431 (`_llama_busy`), 450 (`_vllm_busy`) | VERIFIED | `<root>` is the base URL minus trailing `/v1` (server_root) |
| Probe cache 5 seconds | hive/workers/doctor_models.py:89 (`PROBE_CACHE_SECS = 5.0`) | VERIFIED | — |
| Unreadable probe is not capacity: rung skipped (fail closed) | hive/workers/doctor_models.py:625-665 (`capacity_skip`) | VERIFIED | — |
| Empty `slots` list is UNKNOWN-not-busy: it is skipped, never read as `0/0 busy` | hive/workers/doctor_models.py:431-448 (`_llama_busy`: `if not slots or any(...): return None, "unparsable /slots occupancy"`), 639-642 (`capacity_skip`: `busy is None` -> `capacity unreadable`) | VERIFIED | matches docs/DOCTOR_MODELS.md:82-84 ("Empty, malformed, unhealthy ... capacity is skipped"); an empty list is a probe that measured nothing, so it fails closed like any other unreadable probe. Pinned by test_doctor_deterministic_rules_20261031.py:801-802 |
| `quota_guard = minimax`: Token Plan 429 `usage limit reached (2056)` / `minimax-quota` exit 3; `deepseek_peak`: 01-04 / 06-10 UTC Mon-Fri; `operator_blocking` may spend peak | hive/workers/doctor_models.py:62 (`CONTRIBUTOR_TIER_REPOS`), 71 (`DEEPSEEK_PEAK_HOURS_UTC`), 95-96 (`BASE_COOLDOWN_SECS` / `MAX_COOLDOWN_SECS`), 625-640 | VERIFIED | `DEEPSEEK_PEAK_HOURS_UTC = ((1, 4), (6, 10))`, Sat/Sun excluded |
| In-flight calls counted by `ModelChain.lease`; rung at cap skipped | hive/workers/doctor_models.py:565 (`lease`), 625 (`capacity_skip`) | VERIFIED | — |
| 429/503/timeout cools down 30 s, doubling, capped at 15 min; other 4xx is a config stop | hive/workers/doctor_models.py:95-96 (`BASE_COOLDOWN_SECS` / `MAX_COOLDOWN_SECS`), 585-592 (`mark_busy`) | VERIFIED | — |
| Empty/prose-only/truncated replies fail the rung; "structured" needs non-empty `action_type` (`parse_doctor_response` alone accepts a bare truncated object) | hive/workers/doctor_models.py (reply validation); hive/workers/doctor.py (structured check) | VERIFIED | — |
| Busy rung re-probed on the next attempt before colder rungs (`prefer_unread`) | hive/workers/doctor_models.py:689-719 (`choose`) | VERIFIED | — |
| Review never picks the author's family (`review_queue.family_of`) | hive/workers/doctor_models.py:689-719 (`choose`); hive/review_queue.py:294 (`family_of`) | VERIFIED | roster at `hive/core/reviewer-roster.json` (doc gives the bare filename) |
| Decision log line on `doctor.models`: `doctor.chain {...}` | hive/workers/doctor_models.py:52-54 (`log = logging.getLogger("doctor.models")`), 585-600 (decision/busy logging) | VERIFIED | logger `doctor.models` / `doctor.models.decision`, payload as documented |
| Rung carries the key's env-var name (`api_key_env`); literal key rejected | hive/workers/doctor_models.py:140 (`api_key_env` field), 161-170 (literal-key refusal) | VERIFIED | — |
| Env table: `DOCTOR_MODEL_CHAIN`, `MINIMAX_API_KEY`, `DEEPSEEK_API_KEY`, `MUSE_BASE_URL`, `MUSE_API_KEY` (+ legacy `DOCTOR_<PHASE>_*`, `DOCTOR_OPENWEIGHT_*`, `DOCTOR_FALLBACK_*`) | hive/workers/doctor_models.py:56-68 and 298-320; hive/workers/doctor.py (legacy env resolution) | VERIFIED | muse env names via `MUSE_BASE_URL_ENV` / `MUSE_API_KEY_ENV` constants |
| Muse tier: `muse-spark-1.3` standard, `-contributor` on graeae-hive, fleet-ops, tokenomics, ncz-screensavers, zoder | hive/workers/doctor_models.py:62 (`CONTRIBUTOR_TIER_REPOS`), 102-120 (tier selection) | VERIFIED | exact 5-tuple `CONTRIBUTOR_TIER_REPOS` |
