# Deterministic review engine (addendum to LOOP-ARCHITECTURE-20261110)

Status: proposed (operator 2026-11-10: "Should we build a deterministic mcp based containerized engine the agent can
interact with to run tooling, such as the way we built ic-engine using hmac contract for review flow"). To be reviewed
before phase 2 starts; phase 1 (below) is already approved.

## 1. The pattern we are copying: ic-engine

ic-engine (ARGONAS `ic-engine.git`, `src/ic_engine/runtime/envelope.py`, README "how it works") answers financial
questions without letting the model invent numbers:

1. a deterministic pipeline computes every section;
2. the result is a versioned envelope: `schema_version`, `generated_at`, `sections`, `section_meta`,
   `failed_sections`, `ic_result {hmac, engine_version, command, run_id}`;
3. `sign_envelope` = HMAC-SHA256 over the canonical JSON (`sort_keys=True`, `separators=(",", ":")`) with
   `ic_result.hmac` blanked; `validate_envelope` checks the schema version and required fields, then
   `hmac.compare_digest`;
4. a strict narrator receives only the signed envelope and the question, quotes from it, refuses to fabricate;
5. served to agents over MCP-HTTP (`localhost:18090`); sections have TTL caches.

## 2. The same contract for reviews

A container per review job (`hive-review-engine`, MCP-HTTP on the worker host) owns every verifiable step; the
reviewer model supplies only judgement through one tool.

| Step | Owner | Deterministic output |
|---|---|---|
| checkout exact head, merge-base with the base branch | engine | `base_sha`, `head_sha` |
| diff, empty-diff decision, generated-file excludes, chunk plan | engine | `diff_sha256`, `diff_stats`, `chunks` |
| tests / lint / suite on the head (verify jobs) | engine | `tests {passed, failed, summary}` |
| judgement | reviewer model via MCP `submit_verdict(verdict, findings[])` | schema-validated verdict |
| no-fabrication check: every finding's file:line must exist in the diff | engine | `findings_located` |
| served-model record (from the provider response, not the model's claim) | engine | `served_model` per chunk |
| verdict artifact write + push to `review/<branch>-<job>` + remote SHA check | engine | `remote_ref`, `remote_sha`, `remote_verified` |
| sign | engine | `review_result.hmac` |

Envelope (`schema_version: "hive-review/v1"`):
`{generated_at, job_id, repo, base_sha, head_sha, diff_sha256, sections: {diff_stats, chunks, tests, verdict,
findings_located, served_models}, section_meta, failed_sections, review_result: {hmac, engine_version, command,
run_id}}`, signed exactly like ic-engine (canonical JSON, hmac blanked, HMAC-SHA256, per-host key).

The bus and control plane accept a review only when `validate_review_envelope` passes: schema version, required
fields, `compare_digest` against the host key, `head_sha` equal to the row's delivered head, and the verdict's
model a named, non-author-family reviewer.

## 3. What it removes (all seen on 2026-11-10)

- reviewer models that answered but never wrote/pushed the verdict file ("review skipped: the author turn produced
  no changes", the largest failure class): the engine writes it;
- empty-diff confusion ("no review chunks were generated" read as a dead reviewer): decided by the engine first;
- mixed-model refusals and model identity drift: the engine records the served model per chunk and signs it;
- rubber-stamp / fabricated approvals: an approval cannot exist without a signed envelope bound to the diff hash,
  and findings that cite lines not in the diff are rejected;
- host-to-host drift: one versioned image instead of per-host copies of the logic.

## 4. Phases

1. **Approved, in progress:** the worker runs review jobs with `zoder review --scope branch --base <merge-base>` and
   publishes the verdict artifact itself from the structured JSON (same result fields the bus already reads:
   `review_evidence` -> `review_record.apply`, `remote_ref`, `remote_sha`, `remote_verified`, `base_sha`,
   `files_changed`). No container yet.
2. Move that logic into `hive-review-engine` behind MCP tools; add the signed envelope; the bus records whether each
   review carried a valid signature (dry_run: accept unsigned, count them).
3. Enforce: unsigned or invalid reviews do not count as approval. Extend the engine to verify jobs and to the
   delivery gates of authoring jobs (tests, diff, push), with authoring itself staying agentic.

## 5. Costs

Container runtime and image distribution on every worker host (the forky build containers are a start); HMAC key
distribution and rotation on the existing per-host key pattern; a few seconds of container start per review.
