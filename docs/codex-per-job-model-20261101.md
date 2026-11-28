# One Codex worker, per-job model (2026-11-01)

Operator, 2026-11-01: **"Codex should be able to run 6.1 Luna, Terra, sol as
dispatched."**

Before this change a Codex worker was pinned to its `CODEX_MODEL` (default
`gpt-6-luna`). A job whose `preferred_models` named a different `gpt-*` model
failed outright with `codex_model_mismatch` — the gpt-6-sol job died with
`wanted=gpt-6-sol host=gpt-6-luna`. The bus does not route by model, and it
does not need to: **one** Codex worker now runs whichever model **the job**
names.

## Resolution order (`resolve_codex_model(job)`)

`preferred_models` is a ranked list, so its **first `gpt-*` entry** is the
model the submitter ranked highest among the Codex rungs. Entries are
normalised: surrounding whitespace stripped, an `openai/` prefix removed,
case-insensitive.

| job's first `gpt-*` entry | runs |
| --- | --- |
| `gpt-6-luna`, `gpt-6.1-terra`, `gpt-6.2-sol`, or legacy `gpt-6-sol` (`CODEX_ALLOWED_MODELS`) | that model |
| `gpt-6.2-astra` or legacy `gpt-6-astra` with matching `codex_model_authorization` | the authorized version |
| either Astra version without matching authorization | `unknown_codex_model` |
| any other `gpt-*` name | **fails**: `unknown_codex_model` |
| no `gpt-*` entry at all (or only non-`gpt` names such as `deepseek-flash`) | `CODEX_MODEL`, the host default |

There is **never** a silent substitution: an unknown or unauthorised model
fails the job loudly with the model the job asked for, the allowed list and a
human-readable `error_detail` on the row. Nothing falls back to the host
default once the job has named a `gpt-*` model.

The automatic ladder runs from `gpt-6-luna` through `gpt-6.1-terra` to
`gpt-6.2-sol`. In-flight jobs may still name `gpt-6-sol` or explicitly
authorize `gpt-6-astra`. Each Astra authorization must name the requested
version. Both Astra versions are excluded from review pools and worker defaults.

## How the model reaches codex

The resolved model is passed as `-m <model>` to `codex exec`
(`codex_exec_args(..., model=...)` / `codex_invocation(...)`), the same flag
the worker already used for `CODEX_MODEL`. Nothing else about the invocation
changed (sandbox, `--cd`, `--skip-git-repo-check`, network access).

## Provenance

* `result["models"]["author"]` — the model that actually ran (reviewer model
  fields unchanged, still parsed from the review verdict).
* the agent heartbeat's `metadata.current_model` — the model this worker is
  running **right now**; `null` between jobs. Set from the command the worker
  built, cleared in `run_job`'s `finally`.
* the agent **registration** keeps `model` = the host default (`CODEX_MODEL`),
  because that is what a job naming no model will actually get.

## No auto-escalation

The worker never climbs the ladder by itself. If a luna run ends unresolved,
the job simply fails as before; the doctor/orchestrator redispatches it with
`gpt-6.1-terra` or `gpt-6.2-sol` (see `hive/workers/doctor.py`'s needs-review
sweep; the review-side ladder itself is `hive/cp/reviewer.py`, documented under
the strong-review ladder in `docs/DOCTOR_REMEDIATION.md`).

## Why not a bus route

Routing by model in the bus would need every host to advertise every rung and
would split capacity per model. Because the model is a per-job `codex exec`
flag, the existing claim path ("one worker, one job") is enough: any Codex
worker can serve any allowed model, and a job that asks for one this worker
cannot run is refused loudly instead of being quietly downgraded.

## Tests

`tests/test_codex_per_job_model_20261101.py` pins each model, `gpt-6.2-astra`
with and without authorization, the unnamed job, a mixed list with
non-`gpt` entries before the `gpt` one, uppercase and `openai/`-prefixed
forms, the loud failure for unknown and unauthorised models, that the `-m`
flag reaches a (fake) codex process's argv, the heartbeat `current_model`,
the row's `models.author`, and this document.
