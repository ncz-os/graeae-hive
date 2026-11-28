# Hive Bus API Reference

Generated from the live FastAPI app (`app.openapi()` cross-checked
against `hive/bus/deps.py` and `hive/bus/routers/`). Do not edit by
hand: run `scripts/gen_api_reference.py` (or `--check` in tests).
No addresses, no tokens; examples use a placeholder host.

Base URL: `http://<bus-host>:5005`
App: GRAEAE Hive Mind 0.2.0

Auth tiers used below:

- `admin tier`: `Authorization: Bearer` with the bus admin token.
- `X-Hive-Actor`: header naming a registered, active agent.
- `X-Hive-Token`: required with `X-Hive-Actor` when `HIVE_SHARED_SECRET` is set.
- `none`: no header; the route gates on its payload instead.

## `GET /`

Handler: `dashboard`. Dashboard — Minimal HTML+JS dashboard. Auto-refreshes /v1/agents + /v1/jobs + /v1/stats/* + SSE. Served from ``HIVE_DASHBOARD_PATH`` (default ``/srv/agent-bus/dashboard.html``). That live-deploy path is…

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 404 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/`

## `GET /health`

Handler: `health`. Health — Liveness — 200 only if the DB probe succeeds AND the reaper is running. Returning 200 unconditionally (as the argonas line did) hides a downed DB or a stopped reaper from any external monitor. 503…

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 503 (raised explicitly in code: 503)

Example: `curl http://<bus-host>:5005/health`

## `POST /mcp`

Handler: `mcp_rpc`. Mcp Rpc

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters: none.

Body type: object.

Status codes: 200, 400, 403, 404, 409, 422, 503 (raised explicitly in code: 400, 403, 404, 409, 422, 503)

Example: `curl http://<bus-host>:5005/mcp`

## `POST /v1/admin/cp/approve`

Handler: `approve_merge`. Approve Merge — Record an approval; the next merge_train tick may act on it for its TTL.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ApproveRequest`):

| field | required | type |
| --- | --- | --- |
| `approved_by` | True | string |
| `job_id` | True | string |
| `reason` | False | string (default 'merge-train-approval') |
| `ttl_s` | False | number (default 3600.0) |

Status codes: 200, 400, 403, 422 (raised explicitly in code: 400, 403)

Example: `curl http://<bus-host>:5005/v1/admin/cp/approve`

## `POST /v1/admin/cp/pins/convert`

Handler: `convert_pins`. Convert Pins

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`PinConvertRequest`):

| field | required | type |
| --- | --- | --- |
| `apply` | False | boolean (default False) |
| `job_ids` | False | array | null |
| `limit` | False | integer | null |

Status codes: 200, 403, 422 (raised explicitly in code: 403)

Example: `curl http://<bus-host>:5005/v1/admin/cp/pins/convert`

## `GET /v1/admin/hosts/{host}/maintenance`

Handler: `host_maintenance_status`. Host Maintenance Status

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `host` | path | True | string |

Body: none.

Status codes: 200, 403, 422 (raised explicitly in code: 403)

Example: `curl http://<bus-host>:5005/v1/admin/hosts/{host}/maintenance`

## `POST /v1/admin/hosts/{host}/maintenance`

Handler: `request_host_maintenance`. Request Host Maintenance — Ask one host's Hive workers to reap scratch and/or drain (doctor or orchestrator). Needs a registered, active ``X-Hive-Actor`` and the admin tier (no admin token configured = nobody is admin tier)…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `host` | path | True | string |

Body (`HostMaintenance`):

| field | required | type |
| --- | --- | --- |
| `deadline_minutes` | False | integer | null |
| `drain` | False | boolean (default False) |
| `reap` | False | boolean (default False) |
| `reason` | False | string | null |
| `resume` | False | boolean (default False) |

Status codes: 200, 403, 404, 422 (raised explicitly in code: 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/admin/hosts/{host}/maintenance`

## `POST /v1/admin/jobs/offer`

Handler: `admin_offer_job`. Admin Offer Job — Prefer ``hosts`` for one queued job (the live placer's only write). An offer is a PREFERENCE: ``eligible_hosts`` is what the claim path filters on, so writing it steers the job to the hosts the…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`OfferRequest`):

| field | required | type |
| --- | --- | --- |
| `hosts` | True | array |
| `job_id` | True | string |
| `reason` | False | string (default 'control-plane-offer') |

Status codes: 200, 400, 403, 404, 409, 422 (raised explicitly in code: 400, 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/offer`

## `POST /v1/admin/jobs/purge`

Handler: `admin_purge_jobs`. Admin Purge Jobs — Permanently remove terminal dead-letter jobs (doctor 'remove' action). Safety: ONLY purges jobs currently in 'dead-letter'. Anything else (active, or other-terminal done/failed/cancelled) is refused…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`PurgeRequest`):

| field | required | type |
| --- | --- | --- |
| `job_ids` | True | array |
| `reason` | False | string (default 'doctor-dlq-remove') |

Status codes: 200, 403, 422 (raised explicitly in code: 403)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/purge`

## `POST /v1/admin/jobs/reclassify`

Handler: `admin_reclassify_jobs`. Admin Reclassify Jobs — Admin override to move terminal (esp. dead-letter) jobs to a safe target status, bypassing ALLOWED_TRANSITIONS. The doctor uses status='needs-review' to surface ambiguous dead-letter jobs for a human.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ReclassifyRequest`):

| field | required | type |
| --- | --- | --- |
| `expected_result_fields` | False | object | null |
| `expected_retry_count` | False | integer | null |
| `expected_status` | False | string | null |
| `fields` | False | object | null |
| `force` | False | boolean (default False) |
| `job_ids` | True | array |
| `override_max_retries` | False | boolean (default False) |
| `override_reason` | False | string | null |
| `reason` | False | string (default 'doctor-dlq-reclassify') |
| `status` | True | string |

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/reclassify`

## `POST /v1/admin/jobs/requeue`

Handler: `admin_requeue_jobs`. Admin Requeue Jobs — Force-requeue terminal (failed/cancelled) or any non-done jobs back to queued. A dedup-hash conflict on ONE job (two jobs of a batch sharing a hash) is that job's ``skipped_conflict`` and the rest of…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`RequeueRequest`):

| field | required | type |
| --- | --- | --- |
| `avoid_models` | False | array (default []) |
| `force` | False | boolean (default False) |
| `job_ids` | True | array |
| `override_max_retries` | False | boolean (default False) |
| `override_reason` | False | string | null |
| `reason` | False | string (default 'manual-requeue') |

Status codes: 200, 403, 409, 422 (raised explicitly in code: 403, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/requeue`

## `POST /v1/admin/jobs/requeue/v2`

Handler: `conditional_requeue_job`. Conditional Requeue Job — Requeue one observed job generation and return its original receipt on redelivery.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ConditionalRequeueRequest`):

| field | required | type |
| --- | --- | --- |
| `avoid_models` | False | array (default []) |
| `expected_retry_count` | True | integer |
| `expected_status` | True | string |
| `force` | False | boolean (default False) |
| `job_ids` | True | array |
| `operation_id` | True | string |
| `override_max_retries` | False | boolean (default False) |
| `override_reason` | False | string | null |
| `reason` | False | string (default 'manual-requeue') |

Status codes: 200, 403, 409, 422 (raised explicitly in code: 403, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/requeue/v2`

## `POST /v1/admin/jobs/review`

Handler: `admin_submit_review`. Admin Submit Review — Create the review child of one needs-review row, pinned to a reviewer route. A row whose approval is for an OLDER head than it delivered is RE-REVIEWED (keyed by the delivered head), not refused…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ReviewRequest`):

| field | required | type |
| --- | --- | --- |
| `automatic` | False | boolean (default False) |
| `job_id` | True | string |
| `reason` | False | string (default 'control-plane-review') |
| `reviewer_route` | True | string |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/review`

## `POST /v1/admin/jobs/review-at-head`

Handler: `admin_submit_review_at_head`. Admin Submit Review At Head — Submit an automatic review conditional on the exact observed delivery head.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ReviewAtHeadRequest`):

| field | required | type |
| --- | --- | --- |
| `automatic` | False | boolean (default True) |
| `expected_head` | True | string |
| `job_id` | True | string |
| `reason` | False | string (default 'control-plane-review') |
| `reviewer_route` | True | string |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/review-at-head`

## `POST /v1/admin/jobs/review-bounded`

Handler: `admin_bounded_review`. Admin Bounded Review — Require a bounded route before either mutation. Older receivers reject this path.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`BoundedReviewRequest`):

| field | required | type |
| --- | --- | --- |
| `automatic` | False | boolean (default True) |
| `expected_head` | False | string | null |
| `job_id` | True | string |
| `reason` | False | string (default 'control-plane-review') |
| `reroute` | False | boolean (default False) |
| `reviewer_route` | True | string |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409, 422)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/review-bounded`

## `POST /v1/admin/jobs/review-reroute`

Handler: `admin_reroute_review`. Admin Reroute Review — Move a QUEUED review child to another reviewer route (2026-11-06). A review pinned to a saturated route (the local gpt-oss-20b held 7 reviews while the hosted routes idled) waits for that route's…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ReviewRerouteRequest`):

| field | required | type |
| --- | --- | --- |
| `automatic` | False | boolean (default False) |
| `job_id` | True | string |
| `reason` | False | string (default 'review-reroute') |
| `reviewer_route` | True | string |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/review-reroute`

## `POST /v1/admin/jobs/upstream`

Handler: `record_upstream`. Record Upstream — Record the upstream PR and take the row out of the triage queue.

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`UpstreamRequest`):

| field | required | type |
| --- | --- | --- |
| `job_id` | True | string |
| `number` | False | integer | null |
| `repo` | False | string (default '') |
| `state` | False | string (default 'open') |
| `url` | True | string |

Status codes: 200, 400, 403, 404, 409, 422 (raised explicitly in code: 400, 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/upstream`

## `GET /v1/admin/jobs/{job_id}/history`

Handler: `admin_job_result_history`. Admin Job Result History — Read-only view of the result payloads an admin requeue archived (FB51). Before this existed there was no way to see the ``hive_reviews`` evidence a force-requeue had destroyed; now every cleared…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `job_id` | path | True | string |
| `limit` | query | False | integer (default 50) |

Body: none.

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/admin/jobs/{job_id}/history`

## `POST /v1/admin/upstream/external`

Handler: `record_external_upstream`. Record External Upstream — Record a PR/MR that was filed outside the Hive (2026-11-11: the operator's open GitHub PRs). No bus job carries it, so ``job_id`` is ignored and the row is keyed ``external:<repo>#<number>`` (or the…

Auth: X-Hive-Actor (admin operation; must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`UpstreamRequest`):

| field | required | type |
| --- | --- | --- |
| `job_id` | True | string |
| `number` | False | integer | null |
| `repo` | False | string (default '') |
| `state` | False | string (default 'open') |
| `url` | True | string |

Status codes: 200, 400, 403, 422 (raised explicitly in code: 400, 403)

Example: `curl http://<bus-host>:5005/v1/admin/upstream/external`

## `GET /v1/agents`

Handler: `list_agents`. List Agents

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `cost_tier` | query | False | string | null |
| `host` | query | False | string | null |
| `include_offline` | query | False | boolean (default False) |
| `kind` | query | False | string | null |
| `pid` | query | False | integer | null |
| `runtime` | query | False | string | null |
| `status` | query | False | string | null |

Body: none.

Status codes: 200, 422 (raised explicitly in code: 422)

Example: `curl http://<bus-host>:5005/v1/agents`

## `POST /v1/agents/heartbeat`

Handler: `heartbeat`. Heartbeat

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters: none.

Body (`AgentHeartbeat`):

| field | required | type |
| --- | --- | --- |
| `last_heartbeat` | False | number | null |
| `metadata` | False | object | null |
| `status` | False | string (default 'online') |
| `ts` | False | number | null |
| `urn` | True | string |

Status codes: 200, 409, 422 (raised explicitly in code: 409, 422)

Example: `curl http://<bus-host>:5005/v1/agents/heartbeat`

## `POST /v1/agents/register`

Handler: `register`. Register

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters: none.

Body (`AgentRegister`):

| field | required | type |
| --- | --- | --- |
| `auth_method` | False | string (default 'unknown') |
| `autonomy_level` | False | string (default 'unknown') |
| `capabilities` | False | array | null |
| `host` | True | string |
| `instance` | False | string | null |
| `kind` | False | string | null |
| `last_heartbeat` | False | number | null |
| `metadata` | False | object | null |
| `model` | False | string (default 'unknown') |
| `models` | False | array | null |
| `pid` | False | integer | null |
| `plan_cap_usd` | False | number | null |
| `provider` | False | string (default 'unknown') |
| `runtime` | False | string (default 'unknown') |
| `subscription_pools` | False | array | null |
| `version` | False | string | null |

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/agents/register`

## `GET /v1/agents/stats`

Handler: `agent_stats`. Agent Stats

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/agents/stats`

## `GET /v1/agents/whoami`

Handler: `whoami`. Whoami — Help a session find ITS OWN urn by (host, pid) — most recent online registration wins. Useful when a session forgets its urn after restart and needs to re-discover its identity.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `host` | query | True | string |
| `pid` | query | True | integer |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/agents/whoami`

## `POST /v1/agents/{urn_path}/deregister`

Handler: `deregister_agent`. Deregister Agent — Take an agent offline with a recorded reason. Idempotent. Allowed for the admin tier or the agent itself. The record lives in the agent's metadata under ``deregistered`` (no schema change). Repeating…

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `urn_path` | path | True | string |

Body type: AgentDeregister | null.

Status codes: 200, 401, 403, 404, 409, 422 (raised explicitly in code: 401, 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/agents/{urn_path}/deregister`

## `POST /v1/agents/{urn_path}/plan-reset`

Handler: `reset_plan_period`. Reset Plan Period — Operator zeros the MTD usage — call monthly on billing rollover. Orchestrator actor plus the admin tier: until 2026-11-11 (audit M14) anyone who could reach the bus could zero any agent's spend meter.

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `urn_path` | path | True | string |

Body: none.

Status codes: 200, 403, 404, 422 (raised explicitly in code: 403, 404)

Example: `curl http://<bus-host>:5005/v1/agents/{urn_path}/plan-reset`

## `GET /v1/agents/{urn_path}/throttle`

Handler: `agent_throttle`. Agent Throttle — Inspect an agent's plan-cap throttle state.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `urn_path` | path | True | string |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/agents/{urn_path}/throttle`

## `GET /v1/cp/alerts`

Handler: `list_cp_alerts`. List Cp Alerts

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `include_cleared` | query | False | boolean (default False) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/alerts`

## `GET /v1/cp/capacity`

Handler: `list_cp_capacity`. List Cp Capacity — The pool manager's last target per host, with whether it may be applied. ``authoritative`` is the decision's own flag: the live pool loop only marks a target authoritative for a host in…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/capacity`

## `GET /v1/cp/capacity/{host}`

Handler: `get_cp_capacity_host`. Get Cp Capacity Host — One host's target in the exact shape the fleet-ops reconciler consumes. ``hive_workers_count.resolve_target`` reads ``authoritative`` (only JSON true is applied), ``updated_at`` (ISO-8601 string; its…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `host` | path | True | string |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/cp/capacity/{host}`

## `GET /v1/cp/console`

Handler: `console`. Console

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `alert_limit` | query | False | integer (default 50) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/console`

## `GET /v1/cp/console/hosts`

Handler: `console_hosts`. Console Hosts

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/console/hosts`

## `GET /v1/cp/console/questions`

Handler: `console_questions`. Console Questions

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/console/questions`

## `GET /v1/cp/console/routes`

Handler: `console_routes`. Console Routes

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/console/routes`

## `GET /v1/cp/decisions`

Handler: `list_cp_decisions`. List Cp Decisions — Recorded loop decisions, newest first. ``loop`` and ``job_id`` filter; ``limit`` is 1..500 (default 100). Answers ``{"v", "count", "store_present", "loops", "last_tick", "decisions"}``.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | query | False | string | null |
| `limit` | query | False | integer (default 100) |
| `loop` | query | False | string | null |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/decisions`

## `GET /v1/cp/fabric`

Handler: `cp_fabric`. Cp Fabric — Capacity units, their free capacity and health, and the demand queue by operation.

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 404 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/cp/fabric`

## `GET /v1/cp/gpu-pool`

Handler: `gpu_pool_split`. Gpu Pool Split — The pooled GPU slot split as the claim path computes it now (``HIVE_GPU_POOL_MODE``; off shows the mode only).

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/gpu-pool`

## `GET /v1/cp/hosts`

Handler: `list_cp_hosts`. List Cp Hosts — Capability record per host for the placer. ``refresh=true`` rebuilds the rows from the watcher specs and the capability file first; the default returns the stored rows -- an anonymous GET must not…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `include_stale` | query | False | boolean (default False) |
| `refresh` | query | False | boolean (default False) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/hosts`

## `GET /v1/cp/lanes`

Handler: `list_cp_lanes`. List Cp Lanes — One merge lane per repository, in the shape the dashboard's ``normLane()`` reads. Counts (waiting_review, blocked_tests, target_mismatch, ready, merged_24h) come from the lifecycle rows; target and…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/lanes`

## `GET /v1/cp/lifecycle`

Handler: `list_cp_lifecycle`. List Cp Lifecycle — Every lifecycle phase: count overall and per repo, oldest age, the 20 newest jobs. Answers ``{"v", "generated_at", "store_present", "total", "counts", "repos", "phases", "rows", "unit", "scope"}``…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `repo` | query | False | string | null |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/lifecycle`

## `GET /v1/cp/loops`

Handler: `list_cp_loops`. List Cp Loops — Every known loop with its mode, hourly budget, heartbeat, activity in the last hour and the last tick. A loop with no ``loop_control`` row is listed with ``mode: off`` and no heartbeat: that is the…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/loops`

## `PUT /v1/cp/loops/{loop}`

Handler: `put_loop_control`. Put Loop Control — Set a loop mode and per-hour action budget. Body ``{"mode", "actions_per_hour"?, "actor"?, "reason"?, "lane"?}``: 200 with the updated loop record; 403 without admin tier; 404 unknown loop; 409 when…

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `loop` | path | True | string |

Body (`LoopUpdate`):

| field | required | type |
| --- | --- | --- |
| `actions_per_hour` | False | integer | null |
| `actor` | False | string | null |
| `lane` | False | string | null |
| `mode` | True | string |
| `reason` | False | string | null |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409, 422)

Example: `curl http://<bus-host>:5005/v1/cp/loops/{loop}`

## `POST /v1/cp/operations/apply`

Handler: `apply_operation`. Apply Operation — Apply one named bus action, or recover its original response after an interrupted reply.

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |

Body (`BusOperation`):

| field | required | type |
| --- | --- | --- |
| `body` | True | object |
| `decision` | True | string |
| `observed` | False | array |
| `path` | True | string |
| `step` | True | string |

Status codes: 200, 403, 409, 422 (raised explicitly in code: 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/cp/operations/apply`

## `POST /v1/cp/operations/receipts`

Handler: `lookup_receipts`. Lookup Receipts — Read committed responses for this actor's exact request; an absent receipt never dispatches an action.

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |

Body (`ReceiptLookup`):

| field | required | type |
| --- | --- | --- |
| `operations` | True | array |

Status codes: 200, 403, 422 (raised explicitly in code: 403)

Example: `curl http://<bus-host>:5005/v1/cp/operations/receipts`

## `GET /v1/cp/overview`

Handler: `cp_overview`. Cp Overview — Work-item counts per flow bucket, overall and per repo, with scope and completeness. Answers ``{"v", "generated_at", "unit", "window", "complete", "incomplete", "inputs", "items", "headline"…

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 404 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/cp/overview`

## `GET /v1/cp/questions`

Handler: `list_cp_questions`. List Cp Questions — Unresolved questions from each loop's latest decision for a job. Reading this endpoint never grants approval or changes a job. A subsequent decision from the same loop supersedes its question; other…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `limit` | query | False | integer (default 100) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/cp/questions`

## `POST /v1/cp/questions/{question_id}/answer`

Handler: `answer_cp_question`. Answer Cp Question

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `question_id` | path | True | string |

Body (`AnswerRequest`):

| field | required | type |
| --- | --- | --- |
| `answer` | True | string |
| `decision` | False | string (default 'note') |

Status codes: 200, 403, 422 (raised explicitly in code: 403)

Example: `curl http://<bus-host>:5005/v1/cp/questions/{question_id}/answer`

## `POST /v1/cp/replay`

Handler: `cp_replay`. Cp Replay — Replay rows through the disposition engine; reports actions, never applies them. ``rows`` are inline cases (status, review_state, triage_class, age_min, facts, optional expected); ``job_ids`` are…

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ReplayRequest`):

| field | required | type |
| --- | --- | --- |
| `job_ids` | False | array |
| `now` | False | number | null |
| `rows` | False | array |

Status codes: 200, 400, 403, 422 (raised explicitly in code: 400, 403, 422)

Example: `curl http://<bus-host>:5005/v1/cp/replay`

## `GET /v1/cp/routes`

Handler: `list_cp_routes`. List Cp Routes — Reviewer routes: roster identity, registry price, and the ledger's saturation and burn windows.

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/routes`

## `GET /v1/cp/upstream`

Handler: `list_upstream`. List Upstream — The Upstream PRs panel's feed (INBOX 26 part 1): every filed PR still on the panel, shaped for reading — url, repo, number, state, the PR's opened date, last-checked, rework count and days open…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/cp/upstream`

## `GET /v1/events`

Handler: `stream_events`. Stream Events — SSE stream of events. Optional since_id for catch-up. An explicit ``since_id`` wins; otherwise the ``Last-Event-ID`` header a reconnecting browser sends is the resume cursor.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `since_id` | query | False | integer | null |

Body: none.

Status codes: 200, 422, 503 (raised explicitly in code: 503)

Example: `curl http://<bus-host>:5005/v1/events`

## `GET /v1/events/log`

Handler: `events_log`. Events Log — JSON polling alternative to SSE.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `limit` | query | False | integer (default 100) |
| `since_id` | query | False | integer | null |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/events/log`

## `GET /v1/hive/status`

Handler: `hive_status`. Hive Status — The Worker Pool's live status. Served stale-while-revalidate: the cached snapshot answers immediately and a background refresher rebuilds it on ``CACHE_SEC`` (``hive.bus.swr``).

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/hive/status`

## `GET /v1/hive/triage`

Handler: `hive_triage`. Hive Triage — Triage Queue rows (needs-review, failed, dead-letter) with their display category, oldest first. ``limit`` is per status and follows the pagination contract: absent, 0 or negative is the default…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `If-None-Match` | header | False | string | null |
| `limit` | query | False | integer (default 100) |

Body: none.

Status codes: 200, 304, 422 (raised explicitly in code: 304)

Example: `curl http://<bus-host>:5005/v1/hive/triage`

## `GET /v1/hosts`

Handler: `list_hosts`. List Hosts — Aggregate view of all system-watcher agents: specs + current load. Returns one entry per host (latest system agent wins if multiple). Agents that last heartbeated > 60s ago are flagged as stale…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `include_stale` | query | False | boolean (default False) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/hosts`

## `GET /v1/jobs`

Handler: `list_jobs`. List Jobs

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `agent_urn` | query | False | string | null |
| `include_result` | query | False | boolean (default True) |
| `limit` | query | False | integer (default 100) |
| `parent_job_id` | query | False | string | null |
| `reason_prefix` | query | False | string | null |
| `review_state` | query | False | string | null |
| `since` | query | False | number | null |
| `status` | query | False | string | null |

Body: none.

Status codes: 200, 400, 422 (raised explicitly in code: 400)

Example: `curl http://<bus-host>:5005/v1/jobs`

## `POST /v1/jobs`

Handler: `create_job`. Create Job — Submit work to the triage queue. No agent assignment — workers self-claim via /v1/jobs/next. ROLE ENFORCEMENT (user directive 2026-05-23): Worker runtimes…

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters: none.

Body (`JobCreate`):

| field | required | type |
| --- | --- | --- |
| `author_model` | False | string | null |
| `base_branch` | False | string | null |
| `codex_model_authorization` | False | string | null |
| `deadline` | False | number | null |
| `depends_on` | False | array | null |
| `description` | False | string | null |
| `eligible_hosts` | False | array | null |
| `eligible_kinds` | False | array | null |
| `head_branch` | False | string | null |
| `idempotency_key` | False | string | null |
| `kind` | True | string |
| `max_cost_tier` | False | string (default 'B') |
| `max_retries` | False | integer (default 2) |
| `mnemos_refs` | False | array | null |
| `parent_job_id` | False | string | null |
| `pin_reason` | False | string | null |
| `pr_number` | False | integer | null |
| `preferred_models` | False | array | null |
| `preferred_providers` | False | array | null |
| `priority` | False | integer (default 0) |
| `project` | False | string | null |
| `repo` | False | string | null |
| `required_capabilities` | False | array | null |
| `review_head_sha` | False | string | null |
| `site` | False | string | null |
| `submitter_urn` | True | string |
| `target_workspace` | False | string | null |
| `zero_retry_reason` | False | string | null |

Status codes: 200, 400, 403, 409, 422, 503 (raised explicitly in code: 400, 403, 409, 422, 503)

Example: `curl http://<bus-host>:5005/v1/jobs`

## `GET /v1/jobs/metrics`

Handler: `job_metrics`. Job Metrics

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/jobs/metrics`

## `POST /v1/jobs/next`

Handler: `dequeue_next_job`. Dequeue Next Job — Atomic dequeue: highest-priority queued job that this agent is eligible for. Algorithm (eligibility / MiniMax pool / role-aware ordering) lives here in the router; every storage op goes through the…

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `agent_urn` | query | True | string |

Body: none.

Status codes: 200, 204, 409, 422, 500, 503 (raised explicitly in code: 204, 409, 500, 503)

Example: `curl http://<bus-host>:5005/v1/jobs/next`

## `POST /v1/jobs/purge`

Handler: `purge_jobs`. Purge Jobs — Housekeeping purge: delete the terminal jobs matching the given filters. Every filter that is set is ANDed. Active statuses (queued/offered/claimed/ running/needs-review) are excluded unless…

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`JobPurgeRequest`):

| field | required | type |
| --- | --- | --- |
| `description_contains` | False | string | null |
| `ids` | False | array | null |
| `include_active` | False | boolean (default False) |
| `kind_prefix` | False | string | null |
| `older_than_seconds` | False | number | null |
| `reason` | False | string (default 'housekeeping-purge') |
| `status` | False | string | null |
| `statuses` | False | array | null |
| `submitter_urn` | False | string | null |

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/jobs/purge`

## `POST /v1/jobs/record`

Handler: `create_record_job`. Create Record Job — Record a branch pushed outside a Hive worker: who authored it, and what it contains. Work authored off-worker (opencode on STUDIO on the provider credit, the Codex plugin, Freebuff, agy, the…

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`AuthorRecordRequest`):

| field | required | type |
| --- | --- | --- |
| `author_family` | False | string | null |
| `author_model` | True | string |
| `base_branch` | True | string |
| `commits` | False | array |
| `description` | False | string | null |
| `files_changed` | False | array | null |
| `harness` | True | string |
| `head_branch` | True | string |
| `head_sha` | True | string |
| `priority` | False | integer (default 0) |
| `project` | False | string | null |
| `repo` | True | string |
| `submitter_urn` | False | string | null |
| `tests` | False | - |

Status codes: 200, 403, 422, 503 (raised explicitly in code: 403, 422, 503)

Example: `curl http://<bus-host>:5005/v1/jobs/record`

## `GET /v1/jobs/summary`

Handler: `jobs_summary`. Jobs Summary — Queue state + dead-letter reasons in one read-only call. Shape:: { "by_status": {<status>: n}, "dead": {"failed", "dead-letter", "cancelled", "total", "oldest_age_sec", "cap"}, "dead_by_reason"…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/jobs/summary`

## `GET /v1/jobs/{job_id}`

Handler: `get_job`. Get Job — Fetch a single job by id (previously 405 -> callers had to scan the list or query the DB directly to find one job, e.g. a just-submitted build).

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}`

## `PATCH /v1/jobs/{job_id}`

Handler: `update_job`. Update Job

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body (`JobUpdate`):

| field | required | type |
| --- | --- | --- |
| `cancel_actor` | False | string | null |
| `claimed_by` | False | string | null |
| `claimed_cost_tier` | False | string | null |
| `claimed_model` | False | string | null |
| `claimed_provider` | False | string | null |
| `claimed_runtime` | False | string | null |
| `eligible_hosts` | False | array | null |
| `eligible_kinds` | False | array | null |
| `expected_result_fields` | False | object | null |
| `expected_status` | False | string | null |
| `reason` | False | string | null |
| `release_reason` | False | string | null |
| `result` | False | object | null |
| `result_mnemos_id` | False | string | null |
| `status` | True | string |
| `tokens_cached` | False | integer | null |
| `tokens_in` | False | integer | null |
| `tokens_out` | False | integer | null |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409, 422)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}`

## `POST /v1/jobs/{job_id}/auto-retry`

Handler: `auto_retry_job`. Auto Retry Job — Recheck stored retry policy under a row lock before consuming a retry.

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body: none.

Status codes: 200, 404, 409, 422 (raised explicitly in code: 404, 409)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/auto-retry`

## `POST /v1/jobs/{job_id}/claim`

Handler: `claim_job`. Claim Job — Targeted single-job claim with the same eligibility checks as /v1/jobs/next.

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |
| `by` | query | True | string |

Body: none.

Status codes: 200, 403, 404, 409, 422, 429, 503 (raised explicitly in code: 403, 404, 409, 429, 503)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/claim`

## `PATCH /v1/jobs/{job_id}/cleanup-warning`

Handler: `record_cleanup_warning`. Record Cleanup Warning

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body (`JobCleanupWarning`):

| field | required | type |
| --- | --- | --- |
| `claimed_by` | True | string |
| `errno` | False | integer | null |
| `error` | True | string |
| `path` | True | string |
| `retry_count` | False | integer | null |

Status codes: 200, 403, 404, 409, 422 (raised explicitly in code: 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/cleanup-warning`

## `POST /v1/jobs/{job_id}/codex-authorization`

Handler: `authorize_codex_model`. Authorize Codex Model — Record an operator-bound Codex model authorization for one job.

Auth: admin tier (Authorization: Bearer) or self via X-Hive-Actor

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `authorization` | header | False | string | null |
| `job_id` | path | True | string |

Body (`CodexAuthorizationRequest`):

| field | required | type |
| --- | --- | --- |
| `billing` | False | string (default 'plan') |
| `model` | True | string |

Status codes: 200, 400, 403, 404, 409, 422 (raised explicitly in code: 400, 403, 404, 409)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/codex-authorization`

## `GET /v1/jobs/{job_id}/preview`

Handler: `zcgate_get_preview`. Zcgate Get Preview — Return the zerocode-gate PreviewBundle stored on a needs-review job.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/preview`

## `POST /v1/jobs/{job_id}/release`

Handler: `zcgate_release`. Zcgate Release — Human-gated 'Release & Push': enqueue a release:<repo> job that a worker claims and runs `zc-gate release` on (push branch + open upstream PR).

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `job_id` | path | True | string |

Body: none.

Status codes: 200, 400, 404, 409, 422, 503 (raised explicitly in code: 400, 404, 409, 422, 503)

Example: `curl http://<bus-host>:5005/v1/jobs/{job_id}/release`

## `GET /v1/manifest`

Handler: `get_manifest`. Get Manifest

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 304, 503 (raised explicitly in code: 304, 503)

Example: `curl http://<bus-host>:5005/v1/manifest`

## `GET /v1/manifest/host/{host}`

Handler: `get_host_manifest`. Get Host Manifest

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `host` | path | True | string |

Body: none.

Status codes: 200, 304, 422, 503 (raised explicitly in code: 304, 503)

Example: `curl http://<bus-host>:5005/v1/manifest/host/{host}`

## `GET /v1/messages`

Handler: `list_messages`. List Messages

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `limit` | query | False | integer (default 100) |
| `since` | query | False | number | null |
| `to_urn` | query | False | string | null |
| `topic` | query | False | string | null |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/messages`

## `POST /v1/messages`

Handler: `publish_message`. Publish Message

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters: none.

Body (`MessagePublish`):

| field | required | type |
| --- | --- | --- |
| `from_urn` | True | string |
| `in_reply_to` | False | string | null |
| `payload` | True | object |
| `to_urn` | False | string | null |
| `topic` | True | string |

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/messages`

## `GET /v1/mnemos/servers`

Handler: `list_mnemos_servers`. List Mnemos Servers — One card per mnemos server: state, memories, federation peers, replica lag.

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/mnemos/servers`

## `GET /v1/model-strength`

Handler: `model_strength`. Model Strength — The bus strength snapshot, verbatim, with its sha256 in ``X-Hive-Strength-Sha256``; 404 when absent/invalid.

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 404 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/model-strength`

## `GET /v1/plan-lane`

Handler: `get_plan_lane`. Get Plan Lane — Read live provider slot occupancy and legacy host lease status.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `provider` | query | False | string (default 'alibaba-plan') |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/plan-lane`

## `GET /v1/repos`

Handler: `list_repos`. List Repos — List repos in the registry. `host` adds per-host load instructions.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `host` | query | False | string | null |
| `language` | query | False | string | null |
| `owner` | query | False | string | null |
| `source` | query | False | string | null |
| `status` | query | False | string | null |
| `tag` | query | False | string | null |

Body: none.

Status codes: 200, 422, 503 (raised explicitly in code: 503)

Example: `curl http://<bus-host>:5005/v1/repos`

## `GET /v1/repos/resolve`

Handler: `resolve_repos`. Resolve Repos — Fuzzy-resolve a project name to catalog entries (id/alias/display_name).

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `q` | query | True | string |

Body: none.

Status codes: 200, 422, 503 (raised explicitly in code: 503)

Example: `curl http://<bus-host>:5005/v1/repos/resolve`

## `GET /v1/repos/{repo_id}`

Handler: `get_repo`. Get Repo — One repo: location, remotes, forges, Buildkite pipeline, load recipe (when `host` is given), and the REQUIRED MNEMOS queries to run first.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `repo_id` | path | True | string |
| `host` | query | False | string | null |

Body: none.

Status codes: 200, 404, 422, 503 (raised explicitly in code: 404, 503)

Example: `curl http://<bus-host>:5005/v1/repos/{repo_id}`

## `GET /v1/route-manifest`

Handler: `get_manifest`. Get Manifest — Fetch a signed route manifest for the requested host.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `if-none-match` | header | False | string | null |
| `host` | query | False | string (default 'default') |

Body: none.

Status codes: 200, 304, 422, 503 (raised explicitly in code: 304, 503)

Example: `curl http://<bus-host>:5005/v1/route-manifest`

## `POST /v1/route-manifest/applied`

Handler: `applied`. Applied — Record the outcome of a manifest application by an active actor on that host.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `x-manifest-signature` | header | False | string | null |

Body (`AppliedReport`):

| field | required | type |
| --- | --- | --- |
| `host` | True | string |
| `manifest_version` | True | string |
| `reason` | False | string | null |
| `status` | True | string |

Status codes: 200, 401, 403, 404, 422, 503 (raised explicitly in code: 401, 403, 404, 422, 503)

Example: `curl http://<bus-host>:5005/v1/route-manifest/applied`

## `GET /v1/route-manifest/status`

Handler: `status`. Status — Audit application status across known manifest hosts.

Auth: none

Parameters: none.

Body: none.

Status codes: 200, 503 (raised explicitly in code: 503)

Example: `curl http://<bus-host>:5005/v1/route-manifest/status`

## `GET /v1/route/availability`

Handler: `get_route_availability`. Get Route Availability

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `host` | query | False | string (default '') |

Body: none.

Status codes: 200, 304, 422, 503 (raised explicitly in code: 304, 503)

Example: `curl http://<bus-host>:5005/v1/route/availability`

## `GET /v1/route/select`

Handler: `select_route`. Select Route — Read-only strength-band candidates and explanations; does not claim or reserve capacity.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `author_family` | query | False | string (default '') |
| `band` | query | False | string (default 'S4') |
| `complexity_tier` | query | False | string (default '') |
| `exclude` | query | False | string (default '') |
| `host` | query | False | string (default '') |
| `job_id` | query | False | string (default '') |
| `lane` | query | False | string (default 'coding') |

Body: none.

Status codes: 200, 422, 503 (raised explicitly in code: 422, 503)

Example: `curl http://<bus-host>:5005/v1/route/select`

## `GET /v1/schedules`

Handler: `list_schedules`. List Schedules

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/schedules`

## `POST /v1/schedules`

Handler: `create_schedule`. Create Schedule — Create a recurring scheduled job. Re-fires every `interval_seconds`. job_template is the JobCreate body that will be submitted each tick. Submitter_urn auto-injected from caller — they take…

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`ScheduleCreate`):

| field | required | type |
| --- | --- | --- |
| `enabled` | False | boolean (default True) |
| `interval_seconds` | True | integer |
| `job_template` | True | object |
| `name` | True | string |

Status codes: 200, 401, 403, 422 (raised explicitly in code: 401, 403, 422)

Example: `curl http://<bus-host>:5005/v1/schedules`

## `DELETE /v1/schedules/{sid}`

Handler: `delete_schedule`. Delete Schedule

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `sid` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/schedules/{sid}`

## `PATCH /v1/schedules/{sid}`

Handler: `patch_schedule`. Patch Schedule

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `sid` | path | True | string |
| `enabled` | query | False | boolean | null |
| `interval_seconds` | query | False | integer | null |

Body: none.

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/schedules/{sid}`

## `GET /v1/slots`

Handler: `list_slots`. List Slots — Read occupancy for every capped provider.

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/slots`

## `POST /v1/slots/acquire`

Handler: `acquire_slot`. Acquire Slot — Acquire a slot. Alibaba rejects a holder that already has an active lease.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`Acquire`):

| field | required | type |
| --- | --- | --- |
| `holder` | True | string |
| `holder_kind` | True | string |
| `host` | True | string |
| `job_id` | False | string | null |
| `provider` | True | string |
| `ttl_s` | True | number |

Status codes: 200, 401, 403, 404, 409, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/slots/acquire`

## `POST /v1/slots/budget/reserve`

Handler: `reserve_budget`. Reserve Budget

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`BudgetRequest`):

| field | required | type |
| --- | --- | --- |
| `attempt_id` | True | string |
| `job_id` | True | string |
| `max_input_tokens` | True | integer |
| `max_output_tokens` | True | integer |
| `model` | True | string |
| `provider` | True | string |

Status codes: 200, 401, 403, 409, 422 (raised explicitly in code: 401, 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/slots/budget/reserve`

## `POST /v1/slots/budget/{attempt_id}/release`

Handler: `release_budget`. Release Budget

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `attempt_id` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 409, 422 (raised explicitly in code: 401, 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/slots/budget/{attempt_id}/release`

## `POST /v1/slots/budget/{attempt_id}/settle`

Handler: `settle_budget`. Settle Budget

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `attempt_id` | path | True | string |

Body (`BillableUsage`):

| field | required | type |
| --- | --- | --- |
| `input_tokens` | False | integer | null |
| `output_tokens` | False | integer | null |

Status codes: 200, 401, 403, 409, 422 (raised explicitly in code: 401, 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/slots/budget/{attempt_id}/settle`

## `POST /v1/slots/budget/{attempt_id}/start`

Handler: `start_budget`. Start Budget

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `attempt_id` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 409, 422 (raised explicitly in code: 401, 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/slots/budget/{attempt_id}/start`

## `POST /v1/slots/jobs/{job_id}/drop-alibaba-reservation`

Handler: `drop_alibaba_reservation`. Drop Alibaba Reservation — Drop the Alibaba claim reservation before executing a different route.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `job_id` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 409, 422 (raised explicitly in code: 401, 403, 409, 422)

Example: `curl http://<bus-host>:5005/v1/slots/jobs/{job_id}/drop-alibaba-reservation`

## `POST /v1/slots/outcomes`

Handler: `report_outcome`. Report Outcome — Record one idempotent per-job provider completion outcome.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body (`Outcome`):

| field | required | type |
| --- | --- | --- |
| `job_id` | True | string |
| `outcome` | True | string |
| `provider` | True | string |
| `reset_at` | False | number | null |

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/slots/outcomes`

## `POST /v1/slots/{lease_id}/cool`

Handler: `cool_slot`. Cool Slot — Report a provider quota response while holding an Alibaba plan lease.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `lease_id` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/slots/{lease_id}/cool`

## `POST /v1/slots/{lease_id}/release`

Handler: `release_slot`. Release Slot — Release a lease owned by this actor.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `lease_id` | path | True | string |

Body: none.

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/slots/{lease_id}/release`

## `POST /v1/slots/{lease_id}/renew`

Handler: `renew_slot`. Renew Slot — Extend an active lease owned by this actor.

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `lease_id` | path | True | string |

Body (`Renew`):

| field | required | type |
| --- | --- | --- |
| `ttl_s` | True | number |

Status codes: 200, 401, 403, 404, 422 (raised explicitly in code: 401, 403, 404, 422)

Example: `curl http://<bus-host>:5005/v1/slots/{lease_id}/renew`

## `GET /v1/slots/{provider}`

Handler: `get_slots`. Get Slots — Read occupancy for one capped provider.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `provider` | path | True | string |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/slots/{provider}`

## `GET /v1/stats/api-usage`

Handler: `get_usage`. Get Usage — Per-provider calls/tokens/cost for 5 m, 1 h and 24 h, live sessions, reviewer routes and engine load.

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/stats/api-usage`

## `POST /v1/stats/api-usage/ingest`

Handler: `ingest_usage`. Ingest Usage — One shipper batch: ``{host, ledger_id, offset_from, offset_to, buckets: [...]}``. 422 for a malformed batch. 503 with ``Retry-After`` when the control-plane store is still locked after its busy wait…

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body type: object.

Status codes: 200, 401, 403, 422, 503 (raised explicitly in code: 401, 403, 422, 503)

Example: `curl http://<bus-host>:5005/v1/stats/api-usage/ingest`

## `GET /v1/stats/cache`

Handler: `cache_stats`. Cache Stats — Result-cache hit-rate + cost savings.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `top_n` | query | False | integer (default 20) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/stats/cache`

## `GET /v1/stats/costs`

Handler: `cost_stats`. Cost Stats — Aggregated cost stats. group_by: provider | model | runtime | cost_tier | claimed_by | day. since_hours: window in hours (default 168 = 7 days).

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `group_by` | query | False | string (default 'provider') |
| `since_hours` | query | False | integer (default 168) |

Body: none.

Status codes: 200, 422 (raised explicitly in code: 422)

Example: `curl http://<bus-host>:5005/v1/stats/costs`

## `GET /v1/stats/provider-facts`

Handler: `provider_facts_read`. Provider Facts Read — Read the plan-facts store (operator-recorded quotas and credit balances).

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/stats/provider-facts`

## `POST /v1/stats/provider-facts`

Handler: `provider_facts_record`. Provider Facts Record — Record one plan fact. Requires the orchestrator capability.

Auth: none (payload-gated: e.g. claimed_by must match; no header)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |

Body type: object.

Status codes: 200, 403, 422 (raised explicitly in code: 403, 422)

Example: `curl http://<bus-host>:5005/v1/stats/provider-facts`

## `GET /v1/stats/providers`

Handler: `provider_summary`. Provider Summary — Per-family and per-model job summary over 24 h and 7 d. Unknown token and cost totals are ``null`` (never ``0``): a missing column is summed over the rows that have it and reported ``None`` when none…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/stats/providers`

## `GET /v1/stats/spend`

Handler: `spend_stats`. Spend Stats

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/stats/spend`

## `POST /v1/stats/spend/calls`

Handler: `ingest_spend_calls`. Ingest Spend Calls

Auth: X-Hive-Actor (must name a registered, active agent)

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `X-Hive-Actor` | header | False | string | null |
| `X-Hive-Token` | header | False | string | null |
| `x-hive-spend-token` | header | False | string | null |

Body: none.

Status codes: 200, 401, 403, 413, 422 (raised explicitly in code: 401, 403, 413, 422)

Example: `curl http://<bus-host>:5005/v1/stats/spend/calls`

## `GET /v1/stats/spend/weekly`

Handler: `weekly_spend_status`. Weekly Spend Status — Read aggregate weekly funding from the same ledger the paid admission gate consults.

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/stats/spend/weekly`

## `GET /v1/stats/workers`

Handler: `worker_stats`. Worker Stats — Per-worker per-kind capability scores. Submitters use this to pick best worker for a kind. #8 FIX (review 2026-05-23): exclude `system` kind agents by default (they're host monitors, not compute…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `include_review_intents` | query | False | boolean (default False) |
| `include_system` | query | False | boolean (default False) |
| `kind` | query | False | string | null |
| `top_n` | query | False | integer (default 30) |

Body: none.

Status codes: 200, 422

Example: `curl http://<bus-host>:5005/v1/stats/workers`

## `GET /v1/version`

Handler: `version`. Version — Build + schema identity (unauthenticated, no secrets). ``{"api": "v1", "package": hive.__version__, "build": <digest-or-null>, "schema": {"expected": <tip-or-null>, "applied": <pg-max-or-null>}…

Auth: none

Parameters: none.

Body: none.

Status codes: 200

Example: `curl http://<bus-host>:5005/v1/version`

## `GET /v1/work-items`

Handler: `list_work_items`. List Work Items — Work items, newest activity first. Each item: ``id`` (the root job), ``title`` (branch root), ``repo``, ``branches``, ``phase``, ``outcome`` (merged / closed / aborted / needs_human / in progress)…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `completed` | query | False | boolean | null |
| `limit` | query | False | integer (default 50) |
| `outcome` | query | False | string | null |
| `repo` | query | False | string | null |
| `since_hours` | query | False | number | null |

Body: none.

Status codes: 200, 400, 422 (raised explicitly in code: 400)

Example: `curl http://<bus-host>:5005/v1/work-items`

## `GET /v1/work-items/{item_id}`

Handler: `get_work_item`. Get Work Item — The work item whose root job or any activity is ``item_id`` (default window 14 days). Same stale-while-revalidate serving as the listing: the cached snapshot answers immediately while the background…

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `item_id` | path | True | string |
| `since_hours` | query | False | number | null |

Body: none.

Status codes: 200, 404, 422 (raised explicitly in code: 404)

Example: `curl http://<bus-host>:5005/v1/work-items/{item_id}`

## `GET /v2/events`

Handler: `events_v2`. Events V2

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `after` | query | False | string | null |

Body: none.

Status codes: 200, 404, 422, 503 (raised explicitly in code: 404, 503)

Example: `curl http://<bus-host>:5005/v2/events`

## `GET /v2/events/log`

Handler: `log_v2`. Log V2 — Page by publication cursor. A legacy source checkpoint requests replay of all retained events.

Auth: none

Parameters:

| name | in | required | type |
| --- | --- | --- | --- |
| `after` | query | False | string | null |
| `legacy_since_id` | query | False | integer | null |
| `limit` | query | False | integer (default 100) |

Body: none.

Status codes: 200, 400, 404, 422 (raised explicitly in code: 400, 404)

Example: `curl http://<bus-host>:5005/v2/events/log`

## Status values

- `VALID_JOB_STATUSES`: cancelled, claimed, dead-letter, done, failed, failed_completion, needs-review, offered, queued, running
- `TERMINAL_JOB_STATUSES`: cancelled, dead-letter, done, failed
- `IN_FLIGHT_JOB_STATUSES`: claimed, offered, queued, running
- `DEP_DEAD_STATUSES`: cancelled, dead-letter, failed, failed_completion
- `VALID_AGENT_STATUSES`: error, idle, offline, online, stale

Job lifecycle: queued → offered → claimed → running → done/failed;
failed rows may be requeued to queued (budget permitting) or parked
as needs-review; dead-letter/cancelled are terminal.

## Pagination and errors

Cross-cutting contract for every list route. It is generated (not hand-
written) so a regeneration keeps it, and it is asserted against live
behaviour by `test_pagination_20261030.py` (limits, ordering) and
`test_error_shapes_20261030.py` (error bodies).

### Pagination

A page parameter is an integer query parameter named `limit` (a few
aggregates call it `top_n`). The rules are the same everywhere:

- Absent, `0` and negative values all mean the route's **default**; none of
  them means "no rows" and none means "unbounded".
- A value above the route's **max** is clamped to the max, never rejected:
  a caller asking for a million rows gets one page of at most the max.
- A value that is not an integer (`limit=abc`, `limit=1.5`) is a **422** from
  the framework's own query validation, with the standard `detail` list.
- Ordering is deterministic: the same request twice returns the same rows in
  the same order, and `limit=N` is a prefix of `limit=M` for `M > N`.
- `/v1/events/log` uses a numeric source ID. Concurrent PostgreSQL commits can
  arrive below that ID. PostgreSQL consumers can use `/v2/events/log` and pass
  the returned publication `cursor` as `after` on their next read.
- A listing's order is not a claim's order. `GET /v1/jobs` is newest first so
  an operator sees recent work; `POST /v1/jobs/next` dispatches priority DESC
  then started_at ASC, so the oldest high-priority row goes first.

| route | parameter | default | max | ordering |
| --- | --- | --- | --- | --- |
| `GET /v1/jobs` | `limit` | 100 | 1000 | started_at/ended_at DESC (newest first), then priority DESC for open rows |
| `GET /v1/messages` | `limit` | 100 | 1000 | ts DESC, newest first |
| `GET /v1/events/log` | `limit` | 100 | 1000 | id ASC, cursor via since_id |
| `GET /v2/events/log` | `limit` | 100 | 1000 | PostgreSQL publication order, cursor via after, out-of-range limit returns 422 |
| `GET /v1/hive/triage` | `limit` | 100 | 300 | per status (dead-letter, failed, needs-review); merged oldest first by row creation |
| `GET /v1/cp/decisions` | `limit` | 100 | 500 | created_at DESC, newest first |
| `GET /v1/cp/questions` | `limit` | 100 | 500 | created_at ASC, oldest unresolved first |
| `GET /v1/work-items` | `limit` | 50 | 500 | last activity DESC, newest first |
| `GET /v1/admin/jobs/{job_id}/history` | `limit` | 50 | 500 | archived_at DESC, attempt DESC; out of range is 422, not a clamp |
| `GET /v1/stats/cache` | `top_n` | 20 | 500 | hit_count DESC, cost_saved_usd DESC |
| `GET /v1/stats/workers` | `top_n` | 30 | 500 | success_count DESC, success_pct DESC |

`GET /v1/agents`, `/v1/hosts`, `/v1/repos` and `/v1/schedules`
take no page parameter: they return the whole (small, bounded) collection.

### Errors

One shape for every non-2xx JSON body:

- a route's own refusal: `{"detail": "<one sentence, no internals>"}`;
- a framework schema refusal: `{"detail": [{"loc": [...], "msg": "...", "type": "..."}]}`.

No error body carries a traceback, a filesystem path, a SQL fragment or a
driver message. The framework's own 422 echoes only the offending field
value, under `input`. `500` is reserved for an unhandled fault and is not
used for a client mistake.

| status | when |
| --- | --- |
| 400 | a filter or enum value that is not valid (`status=`, `review_state=`, unknown MCP method) |
| 401 | a mutating call with no `X-Hive-Actor` (and no admin token), or a bad `X-Hive-Token` |
| 403 | an actor that is neither the admin tier nor the resource's owner, or a denylisted host |
| 404 | an unknown job, agent, repo or schedule id |
| 409 | an illegal status transition, a claim conflict, or a concurrent modification (retry) |
| 422 | a schema violation, or a limit outside a route's accepted range |
| 503 | `GET /health` only: the bus is up but the DB probe or the reaper is not |

Documented exceptions to the envelope: `GET /health` answers 503 with the
health document (`ts`, `service`, `version`, `status`, `detail`) rather than
a bare error, and `POST /mcp` is JSON-RPC and answers `{"error": ...}`.
