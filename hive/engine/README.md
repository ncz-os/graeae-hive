# hive.engine: deterministic review and delivery engine

Design: `docs/control-plane/REVIEW-ENGINE-20261110.md`. Model: ic-engine's signed envelope.

## What it owns

| step | module | typed outcome on failure |
|---|---|---|
| HEAD, merge base with the base branch | `gitfacts`, `review` | `head_unreadable`, `no_merge_base` |
| pinned unified diff, its sha256, stats, empty-diff decision, chunk plan | `gitfacts`, `mcp_server.chunk_diff` | `diff_failed`, `empty_diff` |
| judgement (one tool call) | `verdict.normalize`, `mcp_server` | `reviewer_unavailable`, `reviewer_timeout`, `verdict_schema_invalid` |
| no-fabrication: every finding cites a file/line in the diff | `verdict.locate` | `findings_unlocated` (blocking findings outside the diff) |
| served-model record | `review.served_models` | |
| verdict artifact write, commit, push to `review/<branch>-<job>`, remote sha check | `review` | `verdict_write_failed`, `verdict_commit_failed`, `verdict_push_rejected`, `remote_sha_mismatch`; `verdict_ref_replaced` when a previous attempt's artifact was replaced under lease |
| authoring delivery gate (commits on base, attribution, tracked-clean, remote == HEAD, daemon fault) | `delivery` | `no_delivery`, `empty_delivery`, `attribution_trailer`, `uncommitted_tracked_changes`, `remote_branch_missing`, `push_rejected`, `delivery_sha_mismatch`, `finalizer_error`, `daemon_fault` |
| signing and verification | `envelope` | `bad_shape`, `key_unknown`, `HMAC validation failed`, head mismatch |

The full table with bus-facing `failure_reason` per code: `outcomes.py`.

## Envelope

`schema_version: hive-review/v1` (reviews) or `hive-delivery/v1` (delivery gates):
`{generated_at, job_id, repo, host, key_id, base_sha, head_sha, diff_sha256, outcome{code, detail},
sections, section_meta, failed_sections, review_result{hmac, engine_version, command, run_id}}`.
Signature: HMAC-SHA256 over canonical JSON (`sort_keys`, `separators=(",", ":")`, `review_result.hmac` blanked).

## Keys

* Per host, generated on the host, never committed or logged: `python3 -m hive.engine keygen`
  (default `~/.config/hive-engine/host.key`, 0600, 32 random bytes; `HIVE_ENGINE_KEY_FILE` overrides).
  `deploy/hive-engine-key.sh` does the same from the worker deploy and prints the public key id.
* The bus verifies with a copy per host under `HIVE_ENGINE_KEYS_DIR` (default `/etc/hive-bus/engine-keys/<host>.key`,
  0600, owned by the bus user). The envelope's `host` picks the file; its `key_id` must match.
  Distribution is a deploy step run by the orchestrator (`deploy/hive-engine-key.sh --export` on the host, piped over
  ssh into the bus host's keys directory); the key never appears in a log, a commit or a job result.

## Switches (all default OFF)

| switch | values | where | effect |
|---|---|---|---|
| `HIVE_REVIEW_ENGINE` | `off` / `shadow` / `on` | worker (`/etc/hive-worker-env`) | `shadow`: phase-1 path runs unchanged, the engine recomputes the facts, validates the verdict, verifies the pushed ref and attaches a signed `review_envelope` to the result (plus a `[review-engine shadow]` log line when it disagrees). `on`: the engine owns the review path. |
| `HIVE_REVIEW_ENGINE_CONTAINER` | `0` / `1` | worker | with `on`, run the pipeline in the `hive-review-engine` container (podman, else docker). |
| `HIVE_DELIVERY_ENGINE` | `off` / `shadow` / `on` | worker | `shadow`: compute the delivery facts after every authoring job, attach a signed `delivery_envelope`, log when the engine's outcome disagrees with the worker's `failure_reason`. `on`: on a failed row the engine's typed `failure_reason`/`error` replace the worker's. |
| `HIVE_ENGINE_GATE` | `off` / `dry_run` / `enforce` | bus | `dry_run`: verify every review child's envelope, write `review_envelope_check`, tally into `HIVE_ENGINE_GATE_STATS`. `enforce`: unsigned/invalid reviews never count as a verdict. |
| `HIVE_ENGINE_GATE_ENFORCE_SOURCES` | `[kind:]host[/lane],...` (empty = all) | bus | with `enforce`: only listed sources are refused; others are tally-only (`unsigned_source_exempt`). A listed source fails closed; a malformed list enforces everything. |
| `HIVE_ENGINE_GATE_ENFORCE_CLASSES` | class names (empty = all) | bus | with `enforce`: only these refusal classes are enforced (`stale_head`, `no_envelope`, ...); others are `class_not_enforced`. |
| `HIVE_ENGINE_GATE_COMMENT_POLICY` | `refuse` (default) / `accept` / `engine` | bus | zoder's `comment` against the engine's approve/request_changes word: refuse (today), accept as valid, or take the engine's word. |
| `HIVE_ENGINE_GATE_LOG` | path / `off` | bus | decision log (one JSON line per screened review; default `<stats>-decisions.jsonl`). |

Staged enforcement, the stale-head class, the per-source table and the projections: `docs/control-plane/ENGINE-GATE-ENFORCE-ROLLOUT.md`.
`python3 -m hive.engine gate-report` prints the projected reject rate per scope; `python3 -m hive.engine sign-review` signs a review a
non-engine submitter (seat daemon, script) ran, with a per-source key under `HIVE_ENGINE_KEYS_DIR`.

## Container

`deploy/images/hive-engine.Containerfile` (python3, git, ssh and the wheel installed `--no-deps`: the engine is
stdlib only), one of the four product images. The worker runs it rootless with the job
workspace mounted at `/work`, the host key read-only at `/run/hive-engine/host.key`, host network (localhost MCP and the
private remote). Build all four images from one wheel: `deploy/images/build.sh --out <dir>` (it runs
`python3 -m hive.engine selftest` in the engine image and keeps no image when that fails).
