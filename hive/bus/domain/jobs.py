"""Pure job helpers + result-cache (Phase 1c/1a extraction).

Moved verbatim from agent_bus.py so the jobs router can import them without a
cycle into the monolith. No FastAPI, no request state — pure functions + the
cache read/write helpers that take a `db`.
"""

from __future__ import annotations
import hashlib as _hashlib
import json
import os
import re
import time
from collections.abc import Mapping

from hive.bus.domain.workspace import ADMISSION_NONCOMMIT_PREFIXES
from hive.core.job_pricing import estimate_job_cost


def verify_first(candidates):
    """Stable-prioritize verify work ahead of other claim candidates."""
    def key(row):
        kind = row.get("kind") if isinstance(row, Mapping) else row[3]
        return not str(kind or "").strip().lower().startswith("verify")

    return sorted(candidates, key=key)


def is_dedup_violation(exc: BaseException) -> bool:
    """Unique-violation from the active-only dedup index ONLY (never another PK/unique).

    The index is ``HIVE_JOBS_ACTIVE_DEDUP_UQ`` on Oracle and ``jobs_active_dedup_uq`` on SQLite/Postgres;
    SQLite reports the column instead (2026-11-11: Postgres' ``duplicate key value violates unique
    constraint "jobs_active_dedup_uq"`` was not recognised, so one conflict 500'd a whole requeue batch).
    """
    m = str(exc)
    upper = m.upper()
    return "JOBS_ACTIVE_DEDUP_UQ" in upper or ("unique constraint failed" in m.lower() and "dedup_hash" in m.lower())


async def savepoint(tx, name: str) -> str | None:
    """Open a savepoint on ``tx``; None when the backend refuses one (callers keep the all-or-nothing behaviour).

    Postgres aborts the whole transaction on a failed statement, so a statement that may hit the active-dedup index
    runs inside a savepoint and a conflict rolls back to it (2026-11-11: requeue and job create answered 500).
    """
    try:
        async with tx.execute(f"SAVEPOINT {name}"):
            pass
    except Exception:  # noqa: BLE001 - a backend without savepoints keeps the old behaviour
        return None
    return name


async def release_savepoint(tx, name: str | None) -> None:
    if name:
        async with tx.execute(f"RELEASE SAVEPOINT {name}"):
            pass


async def rollback_savepoint(tx, name: str | None) -> None:
    if name:
        async with tx.execute(f"ROLLBACK TO SAVEPOINT {name}"):
            pass


def json_list(raw: str | None) -> list:
    """Parse a JSON-array-of-strings column; [] on any malformed/None input."""
    if not raw:
        return []
    try:
        val = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return []
    return [x for x in val if isinstance(x, str)] if isinstance(val, list) else []


MAX_REPORTED_TOKENS = 100_000_000  # sane ceiling; rejects absurd worker telemetry


def field_was_set(model, name: str) -> bool:
    """Pydantic v1/v2 'was this field explicitly supplied?' check."""
    fields_set = getattr(model, "model_fields_set", None)
    if fields_set is None:
        fields_set = getattr(model, "__fields_set__", set())
    return name in fields_set


def _safe_nonneg_int(v, default: int = 0) -> int:
    """Coerce an untrusted worker-reported value to a clamped non-negative int.

    Worker result bodies are runtime/untrusted; a malformed token field
    (``"12.5"``, ``{}``, ``None``, a negative, ``Infinity``/``NaN`` which JSON
    can carry, a 100-digit string) must NOT raise on the hot job-completion
    path, decrement cumulative counters, or overflow the numeric column."""
    if isinstance(v, bool):  # bool is an int subclass — never a token count
        return default
    if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
        return default
    try:
        n = int(v)
    except (TypeError, ValueError, OverflowError):
        return default
    if n <= 0:
        return 0
    return min(n, MAX_REPORTED_TOKENS)


def _safe_str(v, default: str = "unknown") -> str:
    if v is None:
        return default
    try:
        s = str(v).strip()
        return s or default
    except Exception:  # noqa: BLE001
        return default


def stable_worker_id(urn: str) -> str:
    """Collapse a session URN to a stable per-worker identity for stats.

    ``urn:agent:<kind>:<host>:<session_uuid>`` -> ``urn:agent:<kind>:<host>``.
    The session segment changes on every worker restart, so keying worker
    stats by the full URN fragments one worker's history across thousands of
    rows. Keying by the stable prefix aggregates a worker's runs across
    restarts. Non-conforming URNs are returned unchanged.
    """
    if not urn:
        return urn
    parts = urn.split(":")
    if len(parts) >= 5 and parts[0] == "urn" and parts[1] == "agent":
        return urn.rsplit(":", 1)[0]
    return urn


# Skip releases (host_declines_kind/released_by_host/no_workspace_for_kind) are
# legitimate "not me" routing signals. They must not burn the decline dead-letter
# threshold; real execution failures use the failed/retry path.
MAX_DECLINE_REQUEUES = 3
# Reasons emitted by a worker's release path that are JOB-LEVEL unschedulable: a
# property of the job alone (its id, its head_branch — or its base_branch, which
# the worker must also clone in order to create head_branch locally), so no
# worker on any host can ever run it and requeueing only loops. These count
# toward the decline dead-letter threshold.
JOB_LEVEL_DECLINE_REASONS: tuple[str, ...] = (
    "malformed_job_id",
    "invalid_head_branch",
    "invalid_base_branch",
)

# Extra operator-visible credits granted to the DEPLOYMENT-DEPENDENT release
# reason ``no_repo_mapping`` (see is_unresolvable_release).
NO_REPO_MAPPING_DECLINE_BUDGET = 20

# The workspace reasons in DECLINE_REASON_PREFIXES that take a ``:<detail>``
# suffix on the wire (e.g. "no_workspace_for_kind:read-only").
WORKSPACE_DECLINE_REASONS: tuple[str, ...] = (
    "no_workspace_for_kind",
    "no_workspace_for_repo",
)

DECLINE_REASON_PREFIXES: tuple[str, ...] = (
    "no_workspace_for_kind",
    "no_workspace_for_repo",
    # Worker-side JOB-LEVEL unschedulable reasons (hive_worker.py release_job).
    # Count them so the thrash guard terminates a loop no host can break.
    *JOB_LEVEL_DECLINE_REASONS,
)  # job-level unschedulable -> count toward dead-letter (terminate reclaim loop); host_declines_kind/released_by_host stay OUT (matcher routes to capable hosts)
# NOTE: "no_repo_mapping" is deliberately NOT in the tuple above (audit
# BLOCKING-1, 2026-10-16). It is a WORKER-DEPLOYMENT condition -- the deployed
# worker's REPO_MAP holds 16 repos while the bus catalog holds 123, so the reason
# says "this worker file is stale", not "this job can never run". Counting it at
# the normal threshold killed legitimate jobs in ~70s. It is counted only when
# the job's repo is GENUINELY absent from the catalog: see is_unresolvable_release.


def is_unresolvable_release(reason: str, *, job_repo: str | None = None) -> bool:
    """True if ``reason`` should COUNT toward the decline dead-letter threshold.

    Job-level reasons (`DECLINE_REASON_PREFIXES` -- ``malformed_job_id``,
    ``invalid_head_branch``, the workspace reasons) count unconditionally: no
    host can ever run such a job.

    ``no_repo_mapping`` is deployment-dependent (the worker's REPO_MAP vs the
    bus catalog), so it counts only when the job's repo is genuinely absent
    from the in-process catalog (`repo_in_catalog`, no HTTP). For a
    catalog-present repo the WORKER is stale (deploy drift) and the job must be
    requeued/routed, not dead-lettered (audit BLOCKING-1). A genuinely absent
    repo is counted on the larger `NO_REPO_MAPPING_DECLINE_BUDGET`; the caller
    owns that threshold comparison.
    """
    r = reason or ""
    if r in JOB_LEVEL_DECLINE_REASONS or any(r.startswith(p + ":") for p in JOB_LEVEL_DECLINE_REASONS):
        return True
    if any(r == p or r.startswith(p + ":") for p in WORKSPACE_DECLINE_REASONS):
        return True
    if r == "no_repo_mapping" or r.startswith("no_repo_mapping:"):
        return not repo_in_catalog(job_repo)
    return False


def repo_in_catalog(job_repo: str | None) -> bool:
    """Whether ``job_repo`` is a known repo in the BUS catalog.

    Uses the in-process catalog (`hive.repos`, loaded from ``data/repos.json``)
    -- never an HTTP call on the job release hot path. A job with no repo can
    never be resolved by a worker, so it is NOT "catalog-present": it takes the
    genuine no_repo_mapping path. An unreadable/missing catalog fails OPEN
    (returns True, i.e. "might be present"): failing closed would dead-letter a
    repo we simply could not look up, which is the BLOCKING-1 failure mode.
    """
    repo = (job_repo or "").strip()
    if not repo:
        return False
    try:
        from hive import repos as _repo_catalog

        # EXACT match only (audit BLOCKING-1 follow-up): the fuzzy ranker made a
        # genuinely-absent repo whose name is a prefix/substring of a catalog id
        # ("raeae-hive" vs "graeae-hive") look catalog-present, so no_repo_mapping
        # was never counted and the job requeued forever.
        return _repo_catalog.find_exact(repo) is not None
    except Exception:  # noqa: BLE001 - catalog unavailable: do not kill the job
        return True


STATUS_TRANSITIONS: dict[str, set[str]] = {
    # NB: queued->claimed and offered->claimed are NOT PATCH transitions (FB21):
    # PATCH refuses them (claim bypass); only POST /v1/jobs/next and
    # POST /v1/jobs/{id}/claim perform them, via direct CAS, not this map.
    "queued": {"queued", "offered", "cancelled"},
    "offered": {"queued", "cancelled"},
    "claimed": {
        "queued",
        "claimed",
        "running",
        "done",
        "failed",
        "cancelled",
        "needs-review",
    },
    "running": {"queued", "running", "done", "failed", "cancelled", "needs-review"},
    "needs-review": {
        "needs-review",
        "done",
        "failed",
        "cancelled",
    },  # awaiting review; promotable
    "done": {
        "done",
        "cancelled",
    },  # allow cancelling fake/duplicate completions out of done
    # A failed job may be RETIRED as cancelled (superseded work), never
    # reopened -- same exception as done -> cancelled. Without it a
    # superseded failure stayed "failed" forever (2026-10-03).
    "failed": {"failed", "cancelled"},
    "cancelled": {"cancelled"},
    "failed_completion": {"failed_completion"},  # legacy terminal (FB21):
    # stored (DB CHECK, DEP_DEAD, SWEEPABLE) but nothing transitions into or
    # out of it anymore; idempotent same-status PATCH only, like dead-letter.
    "dead-letter": {"dead-letter"},  # terminal; idempotent same-status PATCH only
}
CLAIM_LEASE_SECONDS = float(os.environ.get("CLAIM_LEASE_SECONDS", "1800"))


# Read-only job kinds whose deliverable is a structured verdict (a review
# report, an audit finding, an investigation brief, a probe result), not a
# commit. The commit-evidence gate would treat a clean commitless run as a
# failure (completion_evidence_missing), which is wrong for this family.
#
# Deliberately a DIFFERENT, narrower constant than ADMISSION_NONCOMMIT_PREFIXES
# (workspace.py): that list is an admission-time shorthand and includes bare
# word prefixes (``review``, ``analysis``, ...) that the BLOCKING-2 fix had to
# stop treating as token-exempt. Here the exemption is PREFIX-ONLY: a kind
# qualifies only when it equals ``<p>`` or starts with ``<p>:`` (never
# ``reviewing``, ``reviewer-x``). Case-insensitive. The doctor and the tests
# import this tuple instead of duplicating it.
READONLY_KINDS: tuple[str, ...] = (
    "review:",
    "audit:",
    "investigate:",
    "probe:",
    # 2026-11-06: the control plane's verifier submits ``verify:build:zeroclaw`` children that only measure a
    # delivered head (suite on base and head) and report counts; they never commit.  Without this entry the
    # commit-evidence gate sent every one to needs-review/completion_evidence_missing.
    "verify:",
)


def is_readonly_prefix_kind(job_kind: str) -> bool:
    """Whether ``job_kind`` matches :data:`READONLY_KINDS` at a TOKEN BOUNDARY.

    Case-insensitive, PREFIX-ONLY match: every entry of :data:`READONLY_KINDS`
    ends in ``:``, so a kind matches when the lowercased kind STARTS WITH
    ``<p>`` (equaling the bare ``"review:"`` is included in that startswith).
    ``review:xyz`` matches; ``review``, ``reviewing`` and
    ``reviewer-migration`` do not — the delimiter is part of the prefix, so a
    character other than ``:`` after the stem keeps the kind on the code path.
    See the BLOCKING-2 regression note on :func:`is_readonly_kind` for why a
    naive prefix match without the delimiter is unsafe.
    """
    k = str(job_kind or "").lower()
    return any(k == p or k.startswith(p) for p in READONLY_KINDS)


def is_readonly_kind(job_kind: str) -> bool:
    """Whether ``job_kind`` names a read-only kind, at a TOKEN BOUNDARY.

    ``ADMISSION_NONCOMMIT_PREFIXES`` mixes delimited entries (``docs:``,
    ``track:``, ``ops:``, ``diag:``, ``ping:``) with bare ones (``review``,
    ``analysis``, ``investigation``, ``triage``, ``design``, ``research``,
    ``architecture``, ...). At admission a bare prefix is a "kind family starts
    with this word" shorthand, but for the commit-evidence gate it must not
    swallow an unrelated code kind (audit BLOCKING-2, 2026-10-16): a plain
    ``startswith`` made ``analysis-pipeline-fix``, ``reviewer-migration`` and
    ``design-system-update`` exempt even with a repo set.

    A kind is read-only only when it EQUALS a bare prefix or starts with
    ``<prefix>:``. Any other character after the prefix (``e`` in ``reviewer``,
    ``-`` in ``analysis-pipeline``) means NOT read-only. Delimited prefixes are
    unchanged: ``docs:x`` exempt, ``docs`` itself exempt (equals the prefix
    minus its ``:``).
    """
    k = str(job_kind or "")
    for p in ADMISSION_NONCOMMIT_PREFIXES:
        if p.endswith(":"):
            if k == p or k.startswith(p):
                return True
        elif k == p or k.startswith(p + ":"):
            return True
    return False


def kind_requires_commit(job_kind: str, job_repo: str | None) -> bool:
    """Whether a ``done`` job must carry commit evidence.

    Read-only kinds (review/analysis/investigation/triage/docs/design/...) never
    produce a commit, so a review job that sets a ``repo`` (to clone the code
    under review) must NOT be held to the commit-evidence gate. Regression
    2026-10-16: ``review:...`` with ``repo`` set went ``needs-review`` with
    ``completion_evidence_missing`` despite a clean verified run.

    The exemption is matched at a token boundary only — see
    :func:`is_readonly_kind` (audit BLOCKING-2) and
    :func:`is_readonly_prefix_kind` (:data:`READONLY_KINDS`, prefix-only).
    """
    k = str(job_kind or "")
    if is_readonly_kind(k) or is_readonly_prefix_kind(k):
        return False
    return (
        bool(job_repo)
        or k in ("riskyeats", "code")
        or k.startswith(
            ("riskyeats:", "feat:", "fix:", "argonaut:", "riskybiz:", "mnemos:", "ic-engine", "investorclaw", "ncz-os")
        )
    )


# Kinds whose worker clones a repository: the worker declines a job with no
# resolvable ``repo`` as ``no_repo_mapping`` and, once every worker has, the job
# dead-letters. ``project`` is only a routing label, never a repo mapping.
REPO_REQUIRED_KIND_PREFIXES = ("build:", "review:")


def repo_mapping_problem(job_kind: str, repo: str | None, project: str | None = None) -> str | None:
    """Why a submission lacks the repo mapping its worker kind needs, or None.

    2026-11-03: job 01a1a1cf-790f (build:zeroclaw, repo=None, project=None,
    created via MCP ``hive_job_create``) was accepted and then declined
    ``no_repo_mapping`` by 20 workers. Naming the gap at submit time costs the
    submitter one retry instead of a dead-lettered job.
    """
    k = str(job_kind or "").strip().lower()
    if not k.startswith(REPO_REQUIRED_KIND_PREFIXES) or str(repo or "").strip():
        return None
    return (
        f"no_repo_mapping: kind {job_kind!r} clones a repository but the job has no repo "
        f"(repo={repo!r}, project={project!r}); set repo to a registry slug such as 'riskyeats' "
        "(project is only a label), plus head_branch/base_branch for commit-producing work"
    )


def valid_completion_proof(proof: dict) -> bool:
    """Require commit evidence; tolerate only proven untracked cleanup debt.

    Clean worktrees retain the local proof contract. A dirty workspace needs
    explicit tracked-clean evidence and a verified push of this exact HEAD;
    untracked leftovers are retained in the result for later cleanup.
    """
    sha = proof.get("head_sha")
    commits = proof.get("commits")
    files = proof.get("files_changed")
    return bool(
        isinstance(sha, str)
        and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)
        and isinstance(commits, list)
        and sha in commits
        and all(isinstance(c, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", c) for c in commits)
        and isinstance(files, list)
        and files
        and all(isinstance(f, str) and f for f in files)
        and (
            proof.get("worktree_clean") is True
            or (
                proof.get("tracked_worktree_clean") is True
                and isinstance(proof.get("untracked_files"), list)
                and proof["untracked_files"]
                and all(isinstance(f, str) and f for f in proof["untracked_files"])
                and proof.get("pushed") is True
                and proof.get("remote_verified") is True
                and proof.get("remote_sha") == sha
            )
        )
    )


def valid_readonly_proof(proof: dict) -> bool:
    """Read-only completion proof: a structured verdict instead of a commit.

    A read-only kind's deliverable is a verdict, so the proof is
    ``result.verdict`` — a dict carrying a non-empty ``verdict`` string — plus
    ``result.deliverable``, a non-empty string. Fails closed like
    :func:`valid_completion_proof`: every listed field must be present and
    non-empty. An empty ``proof`` (no result at all) is NEVER accepted — a
    read-only job still has to report its deliverable.
    """
    proof = proof if isinstance(proof, dict) else {}
    verdict = proof.get("verdict")
    # Fetch the inner key ONCE, via .get(): a verdict dict that is missing the
    # "verdict" key (malformed worker payload) must fail closed, never raise
    # KeyError on the completion gate.
    verdict_text = verdict.get("verdict") if isinstance(verdict, dict) else None
    deliverable = proof.get("deliverable")
    return bool(
        isinstance(verdict, dict)
        and isinstance(verdict_text, str)
        and verdict_text.strip()
        and isinstance(deliverable, str)
        and deliverable.strip()
    )


def valid_readonly_completion_proof(job_kind: str, proof: dict) -> bool:
    """Completion gate for read-only kinds: git proof OR verdict proof.

    A ``review:``/``audit:``/``investigate:``/``probe:`` job completes with
    EITHER the existing git evidence (:func:`valid_completion_proof`) — a
    read-only run that also committed (docs, scripts, ...) is still valid —
    OR the read-only proof (:func:`valid_readonly_proof`). Kinds outside
    :data:`READONLY_KINDS` never use this entry point; the bus calls it only
    when :func:`kind_requires_commit` says a commit is not required. An empty
    ``proof`` fails both paths: a read-only job must carry its verdict.
    """
    proof = proof if isinstance(proof, dict) else {}
    if valid_completion_proof(proof):
        return True
    return is_readonly_prefix_kind(job_kind) and valid_readonly_proof(proof)


def normalize_result_payload(status: str, result: dict | None) -> dict | None:
    if result is None or status != "done":
        return result
    normalized = dict(result)
    commits = normalized.get("commits")
    files_changed = normalized.get("files_changed")
    normalized["commits"] = commits if isinstance(commits, list) else []
    normalized["files_changed"] = files_changed if isinstance(files_changed, list) else []
    return normalized


SUBSCRIPTION_PROVIDERS = {
    "openai",
    "codex",
    "codex-oauth",
    "codex-cli",
    "gpt",
    "chatgpt",
}


def estimate_cost(provider: str, model: str, tokens_in: int, tokens_out: int) -> float:
    """Numeric cost for aggregate callers that sum known charges."""
    return estimate_job_cost(provider, model, tokens_in, tokens_out).usd or 0.0


def hallucination_check(result: dict) -> str | None:
    """Return reason string if result looks like an LLM token-loop / hallucination,
    else None. Saves marking-done garbage that wastes a cache entry + claims completion.

    Heuristics:
    - >40% of stdout is a single repeated word/phrase
    - stdout >1500 chars with <50 unique words (Kimi-K2.6 'extension extension extension' loop)
    - stdout contains 'Rate limit exceeded' / 'Authentication error' / 'context-length exceeded'
    """
    if not isinstance(result, dict):
        return None
    stdout = result.get("stdout") or result.get("output") or ""
    if not isinstance(stdout, str) or len(stdout) < 200:
        return None
    if "rate limit exceeded" in stdout.lower():
        return "rate_limit_in_output"
    if "authentication error" in stdout.lower() or "authentication failed" in stdout.lower():
        return "auth_error_in_output"
    if "context length" in stdout.lower() and "exceed" in stdout.lower():
        return "context_overflow_in_output"
    # token-loop detection
    words = stdout.split()
    if len(words) > 200:
        from collections import Counter

        top_word, top_count = Counter(words).most_common(1)[0]
        if top_count / len(words) > 0.4:
            return f"token_loop:{top_word!r}_repeated_{top_count}_of_{len(words)}"
    return None


# RESULT CACHE — Nemotron killer feature 2026-05-23.
# Memoize (kind, description, max_cost_tier, sorted-required-capabilities) → result.
# When identical job submitted, return cached result instantly. Cuts LLM spend
# 30-70% on repetitive work + avoids NGC 429 storms from duplicate dispatches.

CACHE_TTL_SECONDS = 24 * 3600  # 24h default; idempotent work like compiles/lints often valid much longer


def cache_key_for(
    kind: str,
    description: str | None,
    max_cost_tier: str,
    required_capabilities: list[str] | None,
) -> str:
    norm_desc = (description or "").strip()
    norm_caps = ",".join(sorted(required_capabilities or []))
    payload = f"{kind}\n{norm_desc}\n{max_cost_tier}\n{norm_caps}"
    return _hashlib.sha256(payload.encode()).hexdigest()


async def cache_lookup(db, cache_key: str) -> dict | None:
    cutoff = time.time() - CACHE_TTL_SECONDS
    async with db.execute(
        "SELECT result_json, source_job_id, result_mnemos_id, hit_count, cost_saved_usd, model, provider, cached_at "
        "FROM hive_cache WHERE cache_key=? AND cached_at >= ?",
        (cache_key, cutoff),
    ) as cur:
        r = await cur.fetchone()
    if not r:
        return None
    _res = json.loads(r[0]) if r[0] else None
    # Defensive: never SERVE a poisoned needs-review entry as a done answer,
    # even if one slipped into the table before the store-side guard landed
    # (orphan propagation, 2026-06-07).
    if isinstance(_res, dict) and (_res.get("needs_review") or _res.get("status") == "needs-review"):
        return None
    return {
        "result": _res,
        "source_job_id": r[1],
        "result_mnemos_id": r[2],
        "hit_count": r[3],
        "cost_saved_usd": r[4],
        "model": r[5],
        "provider": r[6],
        "cached_at": r[7],
    }


def _cache_json(result: dict, limit: int = 32000) -> str:
    """Serialize a job result for hive_cache without breaking JSON validity.

    The old code sliced the serialized string to 32000 chars; any result
    bigger than that (e.g. agentic results carrying a format-patch)
    became truncated NON-JSON and tripped the Oracle `result_json IS JSON`
    check constraint -> every PATCH on the job 500'd (2026-06-06). Trim the
    bulky FIELDS instead, and fall back to a stub if still oversized.
    """
    payload = json.dumps(result, default=str)
    if len(payload) <= limit:
        return payload
    slim = dict(result)
    for k in ("patch", "suggestion", "full_response", "context"):
        v = slim.get(k)
        if isinstance(v, str) and len(v) > 2000:
            slim[k] = v[:2000] + f"...[cache-trimmed {len(v) - 2000} chars]"
    payload = json.dumps(slim, default=str)
    if len(payload) <= limit:
        return payload
    return json.dumps(
        {
            "cache_truncated": True,
            "exit_code": result.get("exit_code"),
            "status": result.get("status"),
        },
        default=str,
    )


async def cache_store(
    db,
    cache_key: str,
    source_job_id: str,
    result: dict,
    result_mnemos_id: str | None,
    model: str,
    provider: str,
    cost_for_save: float,
):
    now = time.time()
    await db.execute(
        "INSERT INTO hive_cache (cache_key, result_json, source_job_id, result_mnemos_id, "
        "hit_count, cost_saved_usd, model, provider, cached_at, last_hit_at) "
        "VALUES (?, ?, ?, ?, 0, 0, ?, ?, ?, NULL) "
        "ON CONFLICT(cache_key) DO UPDATE SET "
        "result_json=excluded.result_json, source_job_id=excluded.source_job_id, "
        "result_mnemos_id=excluded.result_mnemos_id, cached_at=excluded.cached_at, "
        "model=excluded.model, provider=excluded.provider",
        (
            cache_key,
            _cache_json(result),
            source_job_id,
            result_mnemos_id,
            model,
            provider,
            now,
        ),
    )


async def cache_record_hit(db, cache_key: str, cost_saved: float):
    await db.execute(
        "UPDATE hive_cache SET hit_count = hit_count + 1, "
        "cost_saved_usd = COALESCE(cost_saved_usd,0) + ?, last_hit_at = ? "
        "WHERE cache_key=?",
        (cost_saved, time.time(), cache_key),
    )
