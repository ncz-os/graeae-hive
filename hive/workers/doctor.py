#!/usr/bin/env python3
"""
GRAEAE Hive Mind — PYTHIA zeroclaw doctor worker.

Registers as kind=doctor + runtime=doctor (RUNTIME_KIND_MAP entry added 2026-05-26).
Claims triage:* jobs from the hive queue and processes them by invoking
the local Codex CLI tool through ChatGPT subscription auth.

Doctor authority (GRAEAE-validated consultation 2026-05-26):
  • Read hive bus HTTP API to gather failed-job context.
  • Run codex exec with structured prompt requesting JSON action.
  • Execute allowlisted playbook actions: restart_service | resubmit_jobs |
    cancel_jobs | dispatch_codex_fix | no_action | escalate.
  • PATCH triage job to done with summary; auto-clean failed-queue entries.

Constraints:
  • One in-flight triage job per process.
  • No raw shell from LLM output — LLM emits a JSON action, doctor maps to
    a hardcoded playbook function.
  • Allowlisted services + hosts for restart actions.
  • Anthropic FORBIDDEN as agentic provider (CLAUDE.md directive #5).
  • Together AI FORBIDDEN for doctor (too expensive per hive rules).

Env:
  HIVE_URL                   bus base URL. NO DEFAULT: unset disables the doctor's
                             bus features with one log line (see docs/ENVIRONMENT.md)
  ZEROCLAW_BIN               /usr/local/bin/zeroclaw
  DOCTOR_AGENT_ALIAS         hive_doctor (must exist in ~/.zeroclaw/config.toml)
  AGENT_HOST                 PYTHIA
  POLL_INTERVAL              30 seconds idle wait
  HEARTBEAT_INTERVAL         15 seconds
  ZEROCLAW_TIMEOUT           900 seconds per LLM call
  MAX_SSH_PER_HOUR           3
  MIN_HOST_COOLDOWN          1800 seconds
  DRY_RUN                    "1" to disable real actions (default 0)
  DOCTOR_TRIAGE_MODEL        diagnose/classify phase model (default cerberus-reviewer)
  DOCTOR_REVIEW_MODEL        adversarial-review phase model (default cerberus-reviewer)
  DOCTOR_FIX_MODEL           in-doctor fix phase model (default qwen38)
  DOCTOR_OPENWEIGHT_BASE_URL OpenAI-compatible base for the triage/review phases
                             and unknown phases. NO DEFAULT: unset disables model
                             calls (set it to the CERBERUS llama-server base)
  DOCTOR_FIX_BASE_URL        base for the fix phase. NO DEFAULT: set it to the
                             TYDEUS base that serves qwen38
  DOCTOR_OPENWEIGHT_MODEL    model id for the open-weight path (default gpt-oss-20b)
  DOCTOR_OPENWEIGHT_API_KEY  key for open-weight path (falls back to config.toml deepseek)
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re  # noqa: F401  # the scenario-sweep fact readers (_remote_head, _commit_exists, ...) load this BY NAME
import signal
import subprocess  # noqa: F401  # the scenario-sweep git probe (_scenario_git) shells out by name
import sys
import threading
import time  # timestamps the triage attempt block (note_attempt, _waiting rows) and every sweep's `now`
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

# Fleet addresses come from operator config (HIVE_FLEET_INVENTORY), never source.
from hive import review_policy, review_queue, review_verdict
from hive.core import doctor_core, fleet_inventory

# SOP phase 3 (2026-10-22): durable safety state and the destructive-action rails.
# Both are stdlib-only siblings, importable without the hive package, so the
# container still runs this module standalone.
from hive.review_queue import pick_reviewers
from hive.workers import (
    board_snapshot,
    doctor_author_gap,
    doctor_autonomy,
    doctor_closure,
    doctor_disk,
    doctor_elastic,
    doctor_gates,
    doctor_head_match,
    doctor_idle,
    doctor_models,
    doctor_proactive,
    doctor_remediation,
    doctor_retire,  # per-sweep kill switches for hooks a live loop covers (HCP-02)
    doctor_review,
    doctor_rules,
    doctor_scenarios,
    doctor_status,  # live activity record on the heartbeat (dashboard)
    doctor_v2,
    loop_outcome,
    retention,
    route_breaker,
)
from hive.workers import doctor_decline_paths as decline_paths
from hive.workers.doctor_state import DurableStateStore

#: ``approved["basis"]`` that marks an approve signed at a VERDICT-ONLY
#: descendant of the delivered head (see hive/workers/doctor_head_match.py).
BASIS_VERDICT_ONLY = doctor_head_match.VERDICT_ONLY

HIVE_URL = os.environ.get("HIVE_URL", "")
# No baked-in bus address (operator rule 2026-10-29): a literal address in source
# goes stale without anybody noticing. Unset means this doctor cannot reach the
# bus, so every bus-backed feature is disabled with one log line rather than
# crash-looping on a relative URL.
if not HIVE_URL:
    fleet_inventory.warn_once(
        "doctor.HIVE_URL",
        "HIVE_URL is not set: this doctor cannot reach the bus, so claims, "
        "heartbeats and job updates are disabled (set HIVE_URL in its service env)",
    )
# C1: bus transport auth bearer token (env-sourced). The doctor SUBMITS jobs
# (dispatch_codex_fix), so this token must satisfy the bus admin tier if one is
# configured (HIVE_BUS_ADMIN_TOKEN); otherwise worker-tier auth suffices.
HIVE_BUS_TOKEN = os.environ.get("HIVE_BUS_TOKEN", "")
HIVE_BUS_ADMIN_TOKEN = os.environ.get("HIVE_BUS_ADMIN_TOKEN", "")
ZEROCLAW_BIN = os.environ.get("ZEROCLAW_BIN", "/usr/local/bin/zeroclaw")
DOCTOR_AGENT_ALIAS = os.environ.get("DOCTOR_AGENT_ALIAS", "hive_doctor")

# The module logger must exist BEFORE the first ``_env_int`` call below. Those
# calls run at import time and their warning branches read ``log``; a later
# binding meant a malformed env var raised ``NameError: name 'log' is not
# defined`` at import -- the exact crash loop ``_env_int`` exists to prevent
# (review 2026-10-31, high). This is the ONLY binding: ``getLogger`` is
# idempotent, so a second assignment further down was dead duplication.
log = logging.getLogger("doctor")


def _env_int(name: str, default: int, *, minimum: int | None = None, maximum: int | None = None) -> int:
    """``os.environ[name]`` as an int, defensively: default, bounds, one warning.

    A bare ``int(os.environ.get(...))`` at module scope raises on a typo
    (``HIVE_DOCTOR_REVIEW_SUBMIT_MAX=three``) and takes the WHOLE doctor down at
    import, which is a crash loop, not a config error. An unset or unparsable
    value falls back to the default with a logged warning; ``minimum``/
    ``maximum`` clamp a real value (the warning names it when they do), and a
    clamped ``minimum=0`` cap is how "never submit" is spelled (review
    2026-10-31, high).
    """
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        log.warning("doctor: %s=%r is not an integer; using the default %d", name, raw, default)
        return default
    if minimum is not None and value < minimum:
        log.warning("doctor: %s=%r is below the minimum %d; using %d", name, raw, minimum, minimum)
        return minimum
    if maximum is not None and value > maximum:
        log.warning("doctor: %s=%r is above the maximum %d; using %d", name, raw, maximum, maximum)
        return maximum
    return value

AGENT_HOST = doctor_core.AGENT_HOST  # moved (piece 7b); doctor reads stay on this alias
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "30"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "15"))
ZEROCLAW_TIMEOUT = _env_int("ZEROCLAW_TIMEOUT", 900)
MAX_SSH_PER_HOUR = doctor_core.MAX_SSH_PER_HOUR
SSH_RATE_WINDOW_SEC = doctor_core.SSH_RATE_WINDOW_SEC
MIN_HOST_COOLDOWN = doctor_core.MIN_HOST_COOLDOWN
DRY_RUN = doctor_core.DRY_RUN  # moved (piece 7c-i); patch sites read this alias
# Loop-detection: per-job-id (re)fail counter. If the same job_id keeps
# coming back to the doctor (because we released it and some broken worker
# re-failed it), we escalate instead of releasing it again.
_seen_job_attempts: dict[str, list[float]] = {}
LOOP_WINDOW_SEC = doctor_core.LOOP_WINDOW_SEC  # 30 min
LOOP_ESCALATE_THRESHOLD = doctor_core.LOOP_ESCALATE_THRESHOLD

# ── Per-phase model selection (2026-06-02) ──
# The doctor runs in phases; each phase picks its model independently.
#   triage  = diagnose/classify a failure cluster -> local open-weight reviewer
#   review  = adversarial review/verify of a fix  -> local open-weight reviewer
#   fix     = implement a code fix                -> local coder; the
#             implementation is normally DISPATCHED to zoder workers via
#             action_dispatch_codex_fix(eligible_kinds=["zeroclaw"]); this knob
#             only governs any in-doctor model call labelled "fix".
# Value is a model id sent to the OpenAI-compatible path
# (DOCTOR_<PHASE>_BASE_URL / DOCTOR_OPENWEIGHT_*). A codex/gpt alias is a
# config error (Codex never runs unattended) and uses DOCTOR_OPENWEIGHT_MODEL.
# LOCAL brain (operator 2026-10-15): the orchestrator reasons on on-prem models.
# Defaults (2026-10-26, matching the live PYTHIA quadlet env): triage + review
# use the CERBERUS role id ``cerberus-reviewer``; the in-doctor fix phase uses
# TYDEUS ``qwen38`` on its own base (DOCTOR_FIX_BASE_URL); the open-weight
# fallback model id is ``gpt-oss-20b`` (a CERBERUS alias).
# HYDRA (.78) / ACHILLES (.11) expose ROCm llama-server — usable as a LIGHT
# orchestration model via DOCTOR_TRIAGE_BASE_URL / DOCTOR_OPENWEIGHT_BASE_URL.
# NEVER the retired :4100.
DOCTOR_TRIAGE_MODEL = os.environ.get("DOCTOR_TRIAGE_MODEL", doctor_models.DEFAULT_TRIAGE_MODEL).strip().lower()
DOCTOR_REVIEW_MODEL = os.environ.get("DOCTOR_REVIEW_MODEL", doctor_models.DEFAULT_REVIEW_MODEL).strip().lower()
DOCTOR_FIX_MODEL = os.environ.get("DOCTOR_FIX_MODEL", doctor_models.DEFAULT_FIX_MODEL).strip().lower()
_PHASE_MODELS = {
    "triage": DOCTOR_TRIAGE_MODEL,
    "review": DOCTOR_REVIEW_MODEL,
    "fix": DOCTOR_FIX_MODEL,
}
# OpenAI-compatible local endpoint: CERBERUS llama-server (the durable brain).
DOCTOR_OPENWEIGHT_BASE_URL = os.environ.get("DOCTOR_OPENWEIGHT_BASE_URL", "").rstrip("/")
DOCTOR_OPENWEIGHT_MODEL = os.environ.get("DOCTOR_OPENWEIGHT_MODEL", "gpt-oss-20b")
DOCTOR_OPENWEIGHT_API_KEY = os.environ.get("DOCTOR_OPENWEIGHT_API_KEY", "")
DOCTOR_OPENWEIGHT_TIMEOUT = doctor_core._env_int("DOCTOR_OPENWEIGHT_TIMEOUT", 120, minimum=1)
# Per-phase bases. Triage and review default to CERBERUS (DOCTOR_OPENWEIGHT_BASE_URL);
# the fix phase defaults to TYDEUS, where qwen38 is served — a phase model id
# is sent to its phase base, so the two must agree. Override any phase to a
# LIGHT model on HYDRA/ACHILLES (e.g. DOCTOR_TRIAGE_BASE_URL=<hydra>:8080/v1).
# No baked-in address for either phase: DOCTOR_FIX_BASE_URL must say where qwen38
# is served. Unset disables the fix phase's model call with one log line.
DOCTOR_FIX_DEFAULT_BASE_URL = doctor_core.DOCTOR_FIX_DEFAULT_BASE_URL
DOCTOR_TRIAGE_BASE_URL = os.environ.get("DOCTOR_TRIAGE_BASE_URL", DOCTOR_OPENWEIGHT_BASE_URL).rstrip("/")
DOCTOR_REVIEW_BASE_URL = os.environ.get("DOCTOR_REVIEW_BASE_URL", DOCTOR_OPENWEIGHT_BASE_URL).rstrip("/")
DOCTOR_FIX_BASE_URL = os.environ.get("DOCTOR_FIX_BASE_URL", DOCTOR_FIX_DEFAULT_BASE_URL).rstrip("/")
_PHASE_BASE_URLS = {
    "triage": DOCTOR_TRIAGE_BASE_URL,
    "review": DOCTOR_REVIEW_BASE_URL,
    "fix": DOCTOR_FIX_BASE_URL,
}

# ── Failover chain (2026-10-17) ──
# HYDRA (.78) and ACHILLES (.11) are BUILD hosts: their arm-orchestrator UNLOADS
# the model while compiling, so whichever phase base points at one of them is
# routinely down. DOCTOR_FALLBACK_BASE_URLS is a comma list tried in order after
# the phase base, with DOCTOR_FALLBACK_MODELS a parallel list of model ids (the
# CERBERUS rung serves a different model than the ROCm rungs, so the base and
# its model must travel together). LOCAL ONLY: every default is an on-prem
# llama-server; there is deliberately no remote/paid rung.
DOCTOR_FALLBACK_BASE_URLS: list[str] = [
    u.strip().rstrip("/")
    for u in os.environ.get(
        "DOCTOR_FALLBACK_BASE_URLS",
        "",
    ).split(",")
    if u.strip()
]
DOCTOR_FALLBACK_MODELS: list[str] = [
    m.strip()
    for m in os.environ.get("DOCTOR_FALLBACK_MODELS", "gemma4-e2b,gemma4-e2b").split(",")
    if m.strip()
]

# Doctor v2 runs beside the existing doctor first.  Enforcing it is an
# explicit operator switch after the side-by-side report has been reviewed.
DOCTOR_V2_MODE = os.environ.get("DOCTOR_V2_MODE", "shadow").strip().lower()
if DOCTOR_V2_MODE not in {"shadow", "enforce"}:
    # Only "enforce" enforces; anything else (a typo like "enforced") runs shadow.
    logging.getLogger("doctor").warning(
        "DOCTOR_V2_MODE=%r is not 'shadow' or 'enforce'; running v2 in shadow mode", DOCTOR_V2_MODE
    )
DOCTOR_V2_RULES_PATH = os.environ.get(
    "DOCTOR_V2_RULES_PATH",
    os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "docs", "doctor_v2_rules.toml"),
)
try:
    DOCTOR_V2_RULES = doctor_v2.load_rules(DOCTOR_V2_RULES_PATH)
except (OSError, RuntimeError, ValueError) as _rules_error:
    # v2 is then off (shadow and enforce alike) and the LLM path decides; say so,
    # or DOCTOR_V2_MODE=enforce with a bad rules path looks like it is enforcing.
    logging.getLogger("doctor").warning(
        "doctor v2 rules not loaded from %s (%s); v2 decisions are disabled", DOCTOR_V2_RULES_PATH, _rules_error
    )
    DOCTOR_V2_RULES = []


def _phase_model(phase: str) -> str:
    """_phase_model (doctor_core); forwards the module's globals."""
    return doctor_core._phase_model(phase, phase_models=_PHASE_MODELS, openweight_model=DOCTOR_OPENWEIGHT_MODEL)


def _fallback_rungs(phase_base: str, phase_model: str | None=None) -> list[tuple[str, str]]:
    """_fallback_rungs (doctor_core); forwards the module's globals."""
    return doctor_core._fallback_rungs(phase_base, phase_model, fallback_bases=DOCTOR_FALLBACK_BASE_URLS, fallback_models=DOCTOR_FALLBACK_MODELS, openweight_model=DOCTOR_OPENWEIGHT_MODEL)


# Why a single endpoint attempt failed. Only transport errors, HTTP 5xx and an
# empty completion are failover-eligible; a 4xx (bad model id, bad request) would
# fail identically everywhere and must surface instead of being masked.
_FAILOVER_ELIGIBLE_REASONS = doctor_core._FAILOVER_ELIGIBLE_REASONS


def _classify_attempt_failure(reason: str) -> str:
    """_classify_attempt_failure (doctor_core); forwards the module's globals."""
    return doctor_core._classify_attempt_failure(reason)


# ── Terminal-job retention (operator 2026-10-27, rewritten 2026-11-07) ──
# The doctor sweeps terminal rows on a bounded interval; the pure planner +
# snapshot helpers live in hive.workers.retention. 2026-11-07: dead-letter and
# lane B rows are never swept, nothing younger than RETENTION_MIN_AGE_S (24 h)
# or still referenced by an open row is swept, and failed / cancelled / report
# rows have separate caps (see hive.workers.retention).
RETENTION_DRY_RUN = os.environ.get("RETENTION_DRY_RUN", "0") == "1"
RETENTION_DEAD_TTL_SEC = float(
    os.environ.get("RETENTION_DEAD_TTL_SEC", "3600")
)  # failed/cancelled TTL (floored at min age)
RETENTION_TRIAGE_TTL_SEC = float(
    os.environ.get("RETENTION_TRIAGE_TTL_SEC", "600")
)  # report-row TTL (floored at min age)
RETENTION_MIN_AGE_S = float(retention.parse_env_settings()["min_age"])  # never purge a row younger than this
RETENTION_MAX_FAILED = _env_int("RETENTION_MAX_FAILED", retention.DEFAULT_MAX_FAILED, minimum=0)
RETENTION_MAX_CANCELLED = _env_int("RETENTION_MAX_CANCELLED", retention.DEFAULT_MAX_CANCELLED, minimum=0)
RETENTION_MAX_REPORT = _env_int("RETENTION_MAX_REPORT", retention.DEFAULT_MAX_REPORT, minimum=0)
#: Backward-compatible name for the failed cap (RETENTION_MAX_DEAD is no longer read).
RETENTION_MAX_DEAD = RETENTION_MAX_FAILED
RETENTION_SWEEP_INTERVAL = float(os.environ.get("RETENTION_SWEEP_INTERVAL", "600"))  # seconds between retention sweeps

# Self-triage scanner config
SCAN_INTERVAL = float(os.environ.get("SCAN_INTERVAL", "300"))  # seconds between failed-cluster scans
CLUSTER_THRESHOLD = _env_int("CLUSTER_THRESHOLD", 1, minimum=0)  # min failures of same base_kind to trigger a triage
CLUSTER_WINDOW_SEC = float(os.environ.get("CLUSTER_WINDOW_SEC", "21600"))  # only look at failures in last 6h
# To avoid re-triaging the same cluster repeatedly, we remember kinds we've already
# auto-triaged within this rolling window:
_recent_auto_triage: dict[str, float] = {}
AUTO_TRIAGE_COOLDOWN = float(os.environ.get("AUTO_TRIAGE_COOLDOWN", "3600"))  # 1h per base_kind
TRIAGE_SEEN_TTL_SEC = float(os.environ.get("TRIAGE_SEEN_TTL_SEC", str(30 * 86400)))  # 30 days

# ── Dead-letter queue (DLQ) remediation ─────────────────────────────────────
# Restored 2026-10-17: the Phase-2 refactor dropped the DLQ sweep that the
# pre-refactor doctor had (commit 5e720f8), so dead-lettered jobs accumulated
# with no automatic remediation.
DLQ_SCAN_INTERVAL = float(os.environ.get("DLQ_SCAN_INTERVAL", str(SCAN_INTERVAL)))
DLQ_APPLY = doctor_core.DLQ_APPLY  # moved (piece 7b)
DLQ_MAX_PER_CYCLE = _env_int("DLQ_MAX_PER_CYCLE", 20, minimum=0)
# The WORK one dead-letter cycle may do, counted in ATTEMPTS rather than in actions.
# `DLQ_MAX_PER_CYCLE` is a budget for progress: a refusal for want of an approval
# does not spend it, because a job the doctor was not allowed to act on is still a
# job the operator has to hear about. That left the work itself unbounded — every
# refused job in the queue was classified, attempted and broadcast on every cycle,
# which is one pass over the whole dead-letter queue per cycle for a queue that
# cannot drain. This bounds the pass. It is at least `DLQ_MAX_PER_CYCLE`, so the
# action budget still binds first whenever the doctor is actually making progress.
DLQ_MAX_ATTEMPTS_PER_CYCLE = max(DLQ_MAX_PER_CYCLE, _env_int("DLQ_MAX_ATTEMPTS_PER_CYCLE", 50, minimum=0))
# Once a dead-letter job has a logged decision, don't re-decide it every cycle.
_dlq_seen: dict[str, float] = {}
DLQ_SEEN_TTL = float(os.environ.get("DLQ_SEEN_TTL", "21600"))  # 6h
NEEDS_REVIEW_SCAN_INTERVAL = float(os.environ.get("NEEDS_REVIEW_SCAN_INTERVAL", "3600"))
NEEDS_REVIEW_OLDER_HOURS = float(os.environ.get("NEEDS_REVIEW_OLDER_HOURS", "24"))


def _env_seconds(name: str, default: float) -> float:
    """A float from the environment; a blank or malformed value is the default."""
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


# A needs-review row nobody has touched for this long, and for which the doctor has
# no automatic action, is announced ONCE on doctor.needs_review_stuck (and again only
# when its state changes). Zero or negative disables the message.
NEEDS_REVIEW_ESCALATE_SECONDS = _env_seconds("DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS", 1800.0)
# A first sweep over a long backlog must not flood the channel; the rest follow on
# the next sweeps (a row is only marked once its message went out).
NEEDS_REVIEW_ESCALATE_MAX_PER_SWEEP = 10

# ── Verdict-completion recovery for codex_delivery_failed rows ──────────────
# The codex delivery path can hold a row in needs-review with
# failure_reason ``codex_delivery_failed`` (e.g. "produced no workspace edits")
# even though the review itself SUCCEEDED: the structured verdict JSON is
# sitting in the row's own ``result.tail``. That completion is recoverable by
# pure parsing — no retry, no re-run. ``DOCTOR_VERDICT_COMPLETION_DRY_RUN=1``
# makes the pass log-and-return instead of PATCHing (the durable completion
# marker is still recorded, matching the DLQ dry-run semantics).
VERDICT_COMPLETION_DRY_RUN = os.environ.get("DOCTOR_VERDICT_COMPLETION_DRY_RUN", "0") == "1"
# Key prefix for the durable "completion was attempted/completed for this
# job" record in STATE. One attempt per row per process: a second pass in the
# same process sees the marker and stops; a new process re-attempts at most
# once (its own record starts empty), which is the intended semantics.
KEY_VERDICT_COMPLETION = doctor_core.KEY_VERDICT_COMPLETION  # moved (piece 7c-i)
# The completion is a one-time recovery of a past delivery: the marker only has
# to outlive the doctor process, not the row. The prefix is listed in
# doctor_state.COUNTER_TTLS so its records carry this exact window (an
# unlisted prefix would be pruned at the store's default TTL).
VERDICT_COMPLETION_TTL = doctor_core.VERDICT_COMPLETION_TTL  # moved (piece 7c-i)
# A FAILED PATCH must not burn the whole 24h window: it leaves a short backoff
# marker so the next sweep retries (and a restart retries almost immediately),
# while two sweeps within this window do not hammer a bus that is down.
# A distinct key avoids the TTL ambiguity of `seen()` — the success marker and
# the backoff marker are independent records.
VERDICT_COMPLETION_RETRY_TTL = 600  # 10 min
KEY_VERDICT_COMPLETION_RETRY = "verdict_completion_retry"
ORPHAN_RESUBMIT_TTL_SEC = 600
STALE_QUEUE_SEC = 900
MAX_BULK_RESUBMITS_PER_ACTION = doctor_core.MAX_BULK_RESUBMITS_PER_ACTION
DEFAULT_RELEASE_KINDS = doctor_core.DEFAULT_RELEASE_KINDS  # moved (piece 7b)
DOCTOR_MAX_SAME_SIGNATURE_RESUBMITS = doctor_v2.max_same_signature_resubmits()
SAME_SIGNATURE_RETRY_TTL = doctor_core.SAME_SIGNATURE_RETRY_TTL

# ── protection_violation remediation (operator 2026-10-27) ─────────────────
# A worker that modified another session's checkout fails with
# failure_reason=protection_violation ("driver modified another session's
# checkout: <path>"). The attempt delivered nothing, so the doctor handles the
# row deterministically — no LLM decision in the path: purge the empty failed
# row and re-dispatch the same work once on the remaining hosts, excluding the
# offending one. The cap and the markers are durable (STATE), so a restart
# never re-purges or re-dispatches the same original job id.
VIOLATION_MAX_RETRIES = _env_int("VIOLATION_MAX_RETRIES", 2, minimum=0)
PROTECTION_RETRY_TTL_SEC = 30 * 86400.0
PROTECTION_ERROR_RE = re.compile(r"driver modified another session's checkout:\s*(\S+)")

# ── needs-review follow-up (operator 2026-10-27) ───────────────────────────
# A needs-review row with no review performed (no result.review_evidence and no
# child review:* job) used to sit there forever — the triage that produced it
# had escalated into it with an unusable decision. The sweep now submits ONE
# read-only review job per such row, oldest first, capped per sweep so a
# big backlog cannot flood the queue. A row that HAS a review verdict is left
# for a human/orchestrator, and a needs-review row is never auto-purged:
# if it carries commits, those are delivered work.
REVIEW_FOLLOWUP_MAX_PER_SWEEP = _env_int("REVIEW_FOLLOWUP_MAX_PER_SWEEP", 3, minimum=0)
#: How many times an EXHAUSTED review row is re-armed (fresh attempt budget) before it parks
#: for its owner (operator 2026-11-01: grind until green, bounded). 0 switches it off.
REVIEW_REARM_MAX = _env_int("HIVE_DOCTOR_REVIEW_REARM_MAX", 2, minimum=0)
REVIEW_FOLLOWUP_TTL_SEC = doctor_core.REVIEW_FOLLOWUP_TTL_SEC  # moved (piece 7c-i)
REVIEW_FOLLOWUP_KIND_PREFIX = doctor_core.REVIEW_FOLLOWUP_KIND_PREFIX
REVIEW_FOLLOWUP_ELIGIBLE_KINDS = doctor_core.REVIEW_FOLLOWUP_ELIGIBLE_KINDS  # ANY reviewer family; scheduler owns capability matching
REVIEW_FOLLOWUP_PREFERRED_MODELS = doctor_core.REVIEW_FOLLOWUP_PREFERRED_MODELS  # moved (piece 7c-i)
REVIEW_FOLLOWUP_MAX_COST_TIER = doctor_core.REVIEW_FOLLOWUP_MAX_COST_TIER
# a review child is queued ahead of verifications and new work (operator 2026-11-07, hive/job_priority.py)
REVIEW_FOLLOWUP_PRIORITY = doctor_core.REVIEW_FOLLOWUP_PRIORITY


def _max_same_signature_resubmits() -> int:
    """_max_same_signature_resubmits (doctor_core); forwards the module's globals."""
    return doctor_core._max_same_signature_resubmits()


# Owner-protected dead-letter jobs (2026-10-17): another orchestrator asked that
# its jobs be reported, not remediated. A dead-letter job whose kind starts with
# one of these prefixes, or whose project is listed, is logged and left alone
# (no purge, requeue or reclassify). Comma-separated env lists.
DLQ_PROTECT_KIND_PREFIXES = tuple(
    p.strip() for p in os.environ.get("DLQ_PROTECT_KIND_PREFIXES", "").split(",") if p.strip()
)
DLQ_PROTECT_PROJECTS = frozenset(p.strip() for p in os.environ.get("DLQ_PROTECT_PROJECTS", "").split(",") if p.strip())


def dlq_protected(job: dict) -> bool:
    return doctor_core.dlq_protected(job, kind_prefixes=DLQ_PROTECT_KIND_PREFIXES, projects=DLQ_PROTECT_PROJECTS)


def retry_budget_exhausted(job: dict) -> bool:
    """The doctor must never requeue a job with no retry budget (doctor_core)."""
    return doctor_core.retry_budget_exhausted(job)


def _retry_budget_note(job: dict) -> str:
    return doctor_core.retry_budget_note(job)


# Job-level "permanently unschedulable" decline reasons -> remove. Mirrors
# hive.bus.domain.jobs.DECLINE_REASON_PREFIXES (kept literal: this module is
# stdlib-only so it can run in the container without the hive package).
DLQ_UNSCHEDULABLE_PREFIXES = (
    "no_workspace_for_kind",
    "no_workspace_for_repo",
    "no_repo_mapping",
    "malformed_job_id",
    "invalid_head_branch",
    "invalid_base_branch",
    "branch_not_found",
)
# Transient / infra failure signatures -> safe to fix & resubmit.
DLQ_TRANSIENT_RE = re.compile(
    r"timed?\s*out|timeout|rate.?limit|\b429\b|too many requests|"
    r"oom|out of memory|killed|signal\s*9|\b137\b|"
    r"connection (reset|refused|aborted)|broken pipe|"
    r"temporar|unavailable|\b50[0-9]\b|bad gateway|gateway time",
    re.IGNORECASE,
)

# ── Token-mismatch auto-fix (2026-05-27) ──
# When a worker fails with "no token for host" because its gateway-tokens.json
# 127.0.0.1 entry drifted away from the gateway's paired_tokens, the doctor
# auto-dispatches a codex fix without burning an LLM call.
# Rate-limit: max 3 fixes per host per hour to avoid loops.
_token_fix_attempts = doctor_core._token_fix_attempts
MAX_TOKEN_FIX_PER_HOST = doctor_core.MAX_TOKEN_FIX_PER_HOST
TOKEN_FIX_WINDOW_SEC = doctor_core.TOKEN_FIX_WINDOW_SEC
# SECURITY (review C2/H3): no baked-in default. The prior literal
# ('fleet-lan-token-2026-05-26') was a committed shared LAN secret embedded into
# generated gateway-token fix scripts. It is now env-only and compromised via git
# history — rotate the gateway paired_tokens on every fleet host and purge it from
# history. When unset, token-mismatch auto-fix escalates instead of emitting an
# empty/placeholder token into gateway config.
FLEET_LAN_TOKEN = os.environ.get("FLEET_LAN_TOKEN", "")
# Known failure signatures → automatic dispatch (no LLM needed)
KNOWN_FAILURE_SIGNATURES = doctor_core.KNOWN_FAILURE_SIGNATURES  # moved (piece 7c-ii-b)
# The full fleet — Mac hosts, Linux hosts and the password-auth ones — read from
# the operator's inventory (HIVE_FLEET_INVENTORY, see hive/core/fleet_inventory.py).
# There is no in-source table any more: the entries this replaced carried stale
# addresses (ULTRA, MEDUSA and PROTEUS were all wrong) and every clone of the repo
# carried them too. Empty inventory = no known host = the host-addressed actions
# refuse by name instead of dialling a guess.


def all_fleet_hosts() -> dict[str, dict]:
    """all_fleet_hosts (doctor_core); forwards the module's globals."""
    return doctor_core.all_fleet_hosts()


_running = True
_urn: str = ""
_session_id = str(uuid.uuid4())

# Rate-limit state for SSH restart actions. Both moved to the durable store
# (2026-10-22): a restart of the pod used to reset the SSH rate limiter, so the
# first post-restart restart action always looked like the first one.
_ssh_actions_log = doctor_core._ssh_actions_log  # moved (piece 7b): same deque object
_host_last_action = doctor_core._host_last_action  # moved (piece 7b)

# Allowlisted services for restart_service action
ALLOWED_SERVICE_RE = doctor_core.ALLOWED_SERVICE_RE

# Fleet hosts eligible for SSH restart actions (NOT PYTHIA itself, NOT ARGOS).
# DEPRECATED 2026-10-22: `doctor_gates.RESTART_TARGETS` is the one table now, and
# it also holds the connection spec and cixmini. This alias stays so the existing
# imports keep working, and `action_restart_service` no longer reads it.
FLEET_HOSTS = {
    name: entry.get("address", "") for name, entry in doctor_gates.RESTART_TARGETS.items() if entry.get("address")
}
# Hosts the doctor must NEVER restart — production-critical only.
# (User directive 2026-05-26: cixmini is one of our most powerful systems —
# DO NOT blacklist it. Fix config-side bugs instead.) Now the one frozenset in
# `doctor_gates`, which is also the one the decision SOP reads.
RESTART_BLOCKED_HOSTS = set(doctor_gates.RESTART_BLOCKED_HOSTS)
SSH_TIMEOUT = doctor_core.SSH_TIMEOUT

# ───────────────────────── Durable safety state ─────────────────────────
# Built once, at import. `doctor_state.state_store_from_env` picks the backend the
# environment asks for; auto/file use a persistent local file. The module-level dicts above
# and below stay as mirrors for the tests and for anything that reads them
# directly, but every *enforcement* path goes through the store.
STATE: DurableStateStore = doctor_core.STATE
# The tick_twice kit patches THIS module's names and drives hive/cp: register
# our globals so doctor_core resolves every doctor.* monkeypatch at call time.
doctor_core.bind_live_globals(globals())


def _state_cause() -> str:
    """`` (<why>)`` for a refusal that blames the durable store, or ``""`` (doctor_core)."""
    return doctor_core.state_cause(STATE)


APPROVALS = doctor_gates.ApprovalGate(STATE)

# Key prefixes, named once so the TTLs in `COUNTER_TTLS` and the keys the doctor
# writes cannot drift apart.
KEY_LOOP = doctor_core.KEY_LOOP
KEY_SSH = doctor_core.KEY_SSH  # moved (piece 7b)
KEY_HOST_COOLDOWN = doctor_core.KEY_HOST_COOLDOWN  # moved (piece 7b)
KEY_COOLDOWN = "cooldown"
KEY_DLQ = "dlq"

KEY_TOKEN_FIX = "token_fix"
KEY_PROTECTION = "protection"
KEY_REVIEW = doctor_core.KEY_REVIEW  # moved (piece 7c-i)


def reset_safety_state(state: DurableStateStore | None = None) -> None:
    """Clear every safety counter: the durable store AND the in-memory mirrors.

    Two callers, one function, because the two halves have to move together. A
    test that clears only the module dicts leaves the durable loop count in place
    and the next test escalates a job it never touched; an operator who has just
    changed a limit deliberately needs the same single call.

    NOT reachable from the job loop: nothing in `process_triage_job`,
    `handle_dead_letter_queue` or the SSH path calls this. Clearing a safety limit
    is a human action.

    One `clear()` rather than a `forget()` per key: the store's keys are the
    durable half and there can be hundreds of them, so per-key forgetting is a
    per-key round-trip to the backend (and, on a file backend, a full rewrite of
    the state file each time).
    """
    target = STATE if state is None else state
    target.clear()
    _seen_job_attempts.clear()
    _recent_auto_triage.clear()
    _dlq_seen.clear()
    _ssh_actions_log.clear()
    _host_last_action.clear()


def loop_attempts(job_id: str, window: float | None = None, at: float | None = None) -> list[float]:
    """Times the doctor has been handed this job inside the window (doctor_core).

    Durable, so a restart cannot give a job a fresh loop count. The in-memory
    `_seen_job_attempts` mirror is kept in step for the callers that read it.
    """
    return doctor_core.loop_attempts(
        job_id,
        LOOP_WINDOW_SEC if window is None else window,
        at,
        state=STATE,
        mirror=_seen_job_attempts,
    )


def record_ssh_action(host: str, at: float | None = None) -> None:
    """One SSH restart against the durable rate limiter (doctor_core)."""
    return doctor_core.record_ssh_action(
        host, at, state=STATE, mirror=_ssh_actions_log, last_mirror=_host_last_action
    )


def _ssh_rate_ok(host: str) -> bool:
    """The SSH rate cap and the per-host cooldown (doctor_core)."""
    return doctor_core.ssh_rate_ok(host, state=STATE)


def ssh_actions_in_window(host: str, window: float) -> int:
    """How many SSH actions this host has seen inside `window`, durably."""
    return len(STATE.timestamps(f"{KEY_SSH}:{host}", ttl=window))


def ssh_actions_total(window: float) -> int:
    """Fleet SSH actions inside `window` (doctor_core); forwards STATE."""
    return doctor_core.ssh_actions_total(window, state=STATE)


def host_in_cooldown(host: str, now: float | None = None) -> float:
    """Seconds since this host's last SSH action (doctor_core)."""
    return doctor_core.host_in_cooldown(host, now, state=STATE)


def cooldown_active(key: str, ttl: float) -> bool:
    """Whether a cooldown is in force, durably."""
    return STATE.seen(key, ttl=ttl)


def note_triage(kind: str, ttl: float | None = None, at: float | None = None) -> float:
    """Start the per-kind re-triage cooldown."""
    ttl = AUTO_TRIAGE_COOLDOWN if ttl is None else float(ttl)
    stamp = STATE.mark(f"{KEY_COOLDOWN}:{kind}", ttl=ttl, at=at)
    _recent_auto_triage[kind] = stamp
    return stamp


def triage_seen_key(base_kind: str) -> str:
    """Durable marker: the newest failure this base_kind was already triaged for."""
    return f"{KEY_COOLDOWN}:triage_seen:{base_kind}"


def triaged_through(base_kind: str, newest_failure: float) -> bool:
    """True when a triage already covers every failure up to ``newest_failure``.

    2026-10-27 (operator): the 1 h cooldown alone re-triaged the same old
    failures every hour, because a failed row stays in ``status=failed`` until
    somebody deletes it. The marker records the moment the triage was submitted,
    which is always at or after the newest failure it covered, so a second scan
    of unchanged failures is a no-op and a genuinely NEW failure (ended after
    the marker) still gets one triage.
    """
    seen = STATE.last_mark(triage_seen_key(base_kind))
    return seen is not None and seen >= float(newest_failure or 0)


def note_triage_seen(base_kind: str, at: float | None = None) -> float:
    """Record that every failure up to now for ``base_kind`` has been triaged."""
    return STATE.mark(triage_seen_key(base_kind), ttl=TRIAGE_SEEN_TTL_SEC, at=at)


def dlq_decided(job_id: str, ttl: float | None = None) -> bool:
    """Whether a dead-letter job has already been decided this cycle window.

    A READ. Recording is [`dlq_record_decision`]'s job, deliberately, because the
    two must not happen at the same moment: a combined "check and mark" marks a
    job the moment it is LOOKED at, so a job the per-cycle cap cuts off before it
    is reached is recorded as decided and then never decided again for the whole
    seen window. The base commit marked at the end of the loop, which is the order
    that matters, and this keeps it.
    """
    ttl = DLQ_SEEN_TTL if ttl is None else float(ttl)
    return STATE.seen(f"{KEY_DLQ}:{job_id}", ttl=ttl)


def dlq_record_decision(job_id: str, ttl: float | None = None, at: float | None = None) -> float:
    """Record that a dead-letter job has been DECIDED, durably.

    Called after the decision has been carried out — or after the job is recorded as
    one its owner handles — and never before. A refusal from the approval gate IS a
    decision (the doctor decided not to act), so that is recorded too; what must
    never be recorded is a job the doctor never reached.
    """
    ttl = DLQ_SEEN_TTL if ttl is None else float(ttl)
    stamp = STATE.mark(f"{KEY_DLQ}:{job_id}", ttl=ttl, at=at)
    _dlq_seen[job_id] = stamp
    return stamp


def _signal(signum, frame):
    global _running
    log.info("signal %s — shutting down after current job", signum)
    _running = False


# ───────────────────────── HTTP helpers ─────────────────────────
def _http(method: str, path: str, body: dict | None = None, timeout: float = 15.0) -> tuple[int, dict | None]:
    """One bus call. Inside a doctor cycle a plain board listing is answered
    from the cycle's ONE snapshot (:data:`BOARD`); any write invalidates it."""
    if method.upper() == "GET":
        hit = BOARD.serve(path)
        if hit is not None:
            return hit
    out = _http_send(method, path, body, timeout)
    if method.upper() != "GET":
        BOARD.invalidate()
    return out


#: The board snapshot (2026-11-02): ONE ``GET /v1/jobs`` per cycle shared by
#: every sweep. ``HIVE_DOCTOR_BOARD_SNAPSHOT=0`` restores per-sweep listings.
BOARD_SNAPSHOT_PAGE = 1000
BOARD = board_snapshot.BoardSnapshot(
    lambda: _http_send("GET", f"/v1/jobs?limit={BOARD_SNAPSHOT_PAGE}", None, 30.0),
    page=BOARD_SNAPSHOT_PAGE,
    enabled=os.environ.get("HIVE_DOCTOR_BOARD_SNAPSHOT", "1").strip().lower() not in ("0", "false", "no", "off"),
)


def _http_send(method: str, path: str, body: dict | None = None, timeout: float = 15.0) -> tuple[int, dict | None]:
    """One JSON call to the bus (the transport moved to doctor_core, 2026-11-12)."""
    return doctor_core.http_send(
        method,
        path,
        body,
        timeout,
        urn=_urn,
        url=HIVE_URL,
        token=HIVE_BUS_TOKEN,
        admin_token=HIVE_BUS_ADMIN_TOKEN,
    )


# ───────────────────────── Registration ─────────────────────────
def register() -> str:
    global _urn
    body = {
        "host": AGENT_HOST,
        "kind": "doctor",
        "runtime": "doctor",
        # Per-phase models (2026-06-02): triage model is the doctor's primary
        # diagnose model; review/fix models surfaced in metadata.phase_models.
        "model": DOCTOR_TRIAGE_MODEL,
        # Codex never runs unattended (operator 2026-10-10): a codex/gpt alias
        # is a config error and the doctor registers as its local open-weight
        # provider, matching what invoke_doctor_agent actually calls.
        "provider": "openai-compatible",
        "autonomy_level": "autonomous",
        "auth_method": "subscription",
        "capabilities": [
            "triage",
            "diagnose",
            "fix-agents",
            "fix-code",
            "dispatch-codex",
            "resubmit-jobs",
            "restart-services",
            "bus-http-read",
            "bus-http-write",
        ],
        "version": "zeroclaw-doctor/1.0",
        "metadata": {
            "agent_alias": DOCTOR_AGENT_ALIAS,
            "session_id": _session_id,
            "dry_run": DRY_RUN,
            "daemon": "zeroclaw_doctor.py",
            "phase_models": dict(_PHASE_MODELS),
        },
    }
    for attempt in range(1, 11):
        code, resp = _http("POST", "/v1/agents/register", body)
        if code in (200, 201) and resp and resp.get("urn"):
            _urn = resp["urn"]
            log.info("registered urn=%s alias=%s", _urn, DOCTOR_AGENT_ALIAS)
            return _urn
        log.warning("register attempt %d failed code=%s resp=%s", attempt, code, str(resp)[:200])
        time.sleep(min(30, 5 * attempt))
    log.error("could not register doctor after 10 attempts — exiting")
    sys.exit(1)


# Codes that mean "the bus does not know this URN (any more) — re-register".
# 404 is the historic answer; the bus now returns 409 for an unknown agent URN
# (so workers self-heal, 2026-10-16). Both are self-heal signals, not errors.
REREGISTER_CODES = (404, 409)


def _emit_light_model_alert() -> dict:
    """Broadcast ``doctor.light_model_needed`` from the heartbeat, ONCE.

    The ledger decides when a crossing happened (``CallLedger._alerted_reason``
    de-duplicates per hour, and a quiet hour re-arms it); the heartbeat is the
    one place that can broadcast without a model call issuing a second request.
    """
    try:
        summary = _model_call_ledger().counter()
    except Exception as exc:  # noqa: BLE001 -- telemetry never fails a heartbeat
        log.warning("doctor model-call counter unavailable: %s", exc)
        return {}
    if summary.get("alert"):
        log.warning(
            "doctor %s reason=%s calls=%s slot_taken=%s",
            doctor_rules.ALERT_TOPIC,
            summary.get("alert_reason"),
            summary.get("calls_last_hour"),
            summary.get("slot_taken_last_hour"),
        )
        try:
            broadcast_doctor_message(
                doctor_rules.ALERT_TOPIC,
                {
                    "host": AGENT_HOST,
                    "reason": summary.get("alert_reason"),
                    "calls_last_hour": summary.get("calls_last_hour"),
                    "slot_taken_last_hour": summary.get("slot_taken_last_hour"),
                },
            )
        except Exception as exc:  # noqa: BLE001 -- telemetry never fails a heartbeat
            log.warning("doctor %s broadcast failed: %s", doctor_rules.ALERT_TOPIC, exc)
    return summary


def heartbeat():
    # Alert telemetry is best effort: a bus outage is exactly when an alert
    # fires, and it must never cost the doctor its heartbeat. `_emit_...`
    # already isolates what it can; this is the belt for the rest.
    try:
        _emit_light_model_alert()
    except Exception as exc:  # noqa: BLE001 -- never let telemetry fail a heartbeat
        log.warning("doctor alert broadcast failed (heartbeat continues): %s", exc)
    code, _ = _http("POST", "/v1/agents/heartbeat", {"urn": _urn, "status": "online"})
    if code in REREGISTER_CODES:
        # Without this a ghost doctor (URN reaped after a stall, or bus restored)
        # gets a 409 on every heartbeat and spins forever: BLOCKING-3 in
        # docs/audit-3-fixes-20261016.md. 404 stays handled for older buses.
        log.warning("heartbeat %s (agent not registered) — re-registering", code)
        register()


# ───────────────────────── Job claim/patch ─────────────────────────
# CLAIM SCOPE (2026-10-17): the doctor only owns doctor/triage work. It used to
# claim whatever /v1/jobs/next offered (which includes any job whose
# eligible_kinds lists 'doctor'), then failed it in 0s because process_triage_job
# is not an executor — observed as fix:singularity-shell-about-graphic being
# failed instantly.
DOCTOR_CLAIM_KIND_PREFIXES = doctor_core.DOCTOR_CLAIM_KIND_PREFIXES  # moved (piece 7c-ii-b)
# Its own dispatch kind (action_dispatch_codex_fix) is worker work, never the
# doctor's to claim.
DOCTOR_CLAIM_KIND_EXCLUDE_PREFIXES = ("doctor:codex-fix:",)


def is_doctor_claimable(kind: str) -> bool:
    """True only for triage:<base_kind> and doctor:* jobs (minus its own fix
    dispatches). A normal worker job must never be claimed by the doctor."""
    k = (kind or "").strip()
    if not k:
        return False
    if any(k.startswith(p) for p in DOCTOR_CLAIM_KIND_EXCLUDE_PREFIXES):
        return False
    return any(k.startswith(p) for p in DOCTOR_CLAIM_KIND_PREFIXES)


def release_out_of_scope_job(job: dict) -> str:
    """Put a wrongly-claimed job straight back in the queue.

    Released with worker_error 'released_by_host' — a skip/decline signal, NOT
    a failure: the bus keeps it queued (no failed status, no dead-letter
    counting) and the matcher routes it to a host that can execute it."""
    job_id = (job or {}).get("id") or ""
    kind = (job or {}).get("kind") or ""
    body = {
        "status": "queued",
        "claimed_by": _urn,
        "result": {"worker_error": "released_by_host", "kind": kind},
    }
    code, resp = _http("PATCH", f"/v1/jobs/{job_id}", body)
    if code in (200, 201, 204):
        log.warning("released out-of-scope job %s kind=%s back to queue", job_id[:12], kind)
        return f"released {job_id[:12]} ({kind}) to queue (out of doctor scope)"
    log.error("could not release out-of-scope job %s kind=%s code=%s resp=%s", job_id[:12], kind, code, str(resp)[:200])
    return f"failed to release out-of-scope job {job_id[:12]} code={code}"


def claim_next_job() -> dict | None:
    code, resp = _http("POST", f"/v1/jobs/next?agent_urn={_urn}")
    if code == 204:
        return None
    if code in (200, 201) and resp:
        job = resp if isinstance(resp, dict) else None
        if job is not None and not is_doctor_claimable(job.get("kind", "")):
            # The bus claim endpoint cannot be kind-filtered per agent, so the
            # scope is enforced here: hand the job straight back, unfailed.
            release_out_of_scope_job(job)
            return None
        return job
    if code in REREGISTER_CODES:
        # Expected re-register signal (unknown URN / not online-idle), not an
        # error: the heartbeat loop heals it. Logging here warned every poll
        # (ADVISORY-2 in docs/audit-3-fixes-20261016.md).
        log.debug("claim_next %s — awaiting re-register", code)
        return None
    if code != 0:
        log.warning("claim_next %s: %s", code, str(resp)[:200])
    return None


def patch_job(job_id: str, status: str, result: dict | None = None):
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.patch_job(job_id, status, result, http=_http, urn=_urn, fetch_fn=fetch_needs_review_jobs, ensure_fn=ensure_review_followup, broadcast_fn=broadcast_doctor_message)


# ───────────────────────── Failure context (HTTP API) ─────────────────────────
# Use the bus HTTP API for job context so the doctor stays behind the same
# queue contract as the rest of the fleet.
def fetch_failed_jobs_for_kind(base_kind: str, limit: int = 10) -> list[dict]:
    """Recent failed jobs whose kind starts with base_kind, newest first (doctor_core)."""
    return doctor_core.fetch_failed_jobs_for_kind(base_kind, limit, http=_http)


def fetch_agent_registry_summary() -> dict:
    """Snapshot of agents grouped by kind / host / status via /v1/agents."""
    out = {"by_kind": {}, "by_host": {}, "by_status": {}}
    code, resp = _http("GET", "/v1/agents", timeout=10.0)
    if code != 200 or not resp:
        log.warning("fetch_agents http=%s", code)
        return out
    for a in resp.get("agents", []) or []:
        for col, key in (("kind", "by_kind"), ("host", "by_host"), ("status", "by_status")):
            v = a.get(col) or "(null)"
            out[key][v] = out[key].get(v, 0) + 1
    return out


# ───────────────────────── Doctor LLM prompt ─────────────────────────
DOCTOR_SYSTEM = doctor_core.DOCTOR_SYSTEM
# (DOCTOR_SYSTEM's later construction statement moved with the def to doctor_core; the alias above carries the final value)

#: The residue prompt's system text: short, and it names ONLY the classes.
#: The doctor asks a model for one enum value and a short reason, nothing else
#: (operator 2026-10-31) -- so the schema, the grammar and the prompt agree.
RESIDUE_SYSTEM = (
    "You classify ONE failed Hive job row. Answer with one JSON object and nothing else: "
    '{"action_type": <one of no_action | release_to_queue | escalate>, "confidence": <0..1>, '
    '"reason": <at most 140 characters>}. '
    "release_to_queue = the failure is transient and rerunning the SAME work is safe. "
    "no_action = the row needs nothing from the doctor. "
    "escalate = everything else, including anything you cannot quote from the evidence. "
    "Do not call tools; purges, restarts and code fixes are never yours to choose."
)


def build_residue_prompt(row: dict, cls: doctor_rules.RowClass | None=None) -> str:
    """build_residue_prompt (doctor_core); forwards the module's globals."""
    return doctor_core.build_residue_prompt(row, cls)


def _classify_triage_state(row: dict, base_kind: str = "") -> dict:
    """_classify_triage_state (doctor_core); forwards the module's globals."""
    return doctor_core._classify_triage_state(row=row, base_kind=base_kind, invoke_fn=invoke_doctor_agent, note_call_fn=_note_doctor_model_call)


DOCTOR_GATEWAY_HOST = os.environ.get("GATEWAY_HOST", "127.0.0.1").strip()
DOCTOR_GATEWAY_PORT = _env_int("GATEWAY_PORT", 42617, minimum=1, maximum=65535)
DOCTOR_GATEWAY_TIMEOUT = _env_int("DOCTOR_GATEWAY_TIMEOUT", 180, minimum=1)


def _invoke_gateway(prompt: str) -> tuple[bool, str]:
    """DEPRECATED / UNREACHABLE FROM THE DOCTOR LOOP (operator rule 2026-10-10).

    Codex never runs unattended: invoke_doctor_agent() no longer calls this for
    any alias — "gateway"/"codex"/"gpt" are treated as a config error and the
    open-weight chain is used instead. Kept only so an operator can post a
    manual, attended prompt to the local gateway.

    Reason via the LOCAL zeroclaw gateway codex chain — the SAME path the
    workers use. The gateway KNEMON-routes POST /webhook to codex/gpt over
    ChatGPT-OAuth ($0, no API key, not the codex CLI subprocess). This is the
    doctor's DEFAULT reasoning path per operator doctrine 2026-06-03
    (codex/OpenAI-OAuth first; open-weight only on a genuine gateway outage)."""
    full = DOCTOR_SYSTEM + "\n\n" + prompt
    url = f"http://{DOCTOR_GATEWAY_HOST}:{DOCTOR_GATEWAY_PORT}/webhook"
    data = json.dumps({"message": full}).encode()
    req = urllib.request.Request(url, data=data, method="POST", headers={"content-type": "application/json"})
    log.info("invoking gateway codex path %s prompt_chars=%d", url, len(full))
    try:
        with urllib.request.urlopen(req, timeout=DOCTOR_GATEWAY_TIMEOUT) as r:
            resp = json.loads(r.read())
        text = (resp.get("response") or resp.get("message") or "").strip()
        if text:
            return True, text
        return False, f"gateway empty response: {str(resp)[:300]}"
    except urllib.error.HTTPError as e:
        return False, f"gateway HTTP {e.code}: {e.read()[:300]!r}"
    except Exception as e:
        return False, f"gateway call failed: {e}"


def _gateway_failure_allows_fallback(reason: str) -> bool:
    """Only genuine gateway transport outages may fall back to open-weight."""
    text = (reason or "").lower()
    if re.search(r"gateway http (502|503|504)\b", text):
        return True
    if not text.startswith("gateway call failed:"):
        return False
    outage_markers = (
        "connection refused",
        "connection reset",
        "connection aborted",
        "timed out",
        "timeout",
        "network is unreachable",
        "no route to host",
        "temporarily unavailable",
    )
    return any(marker in text for marker in outage_markers)


def _openweight_api_key() -> str:
    """_openweight_api_key (doctor_core); forwards the module's globals."""
    return doctor_core._openweight_api_key()


def _invoke_openweight(prompt: str, model_alias: str, *, base_url: str | None=None, model: str | None=None, urlopen=None, structured: bool=False) -> tuple[bool, str]:
    """_invoke_openweight (doctor_core); forwards the module's globals."""
    return doctor_core._invoke_openweight(prompt, model_alias, base_url=base_url, model=model, urlopen=urlopen, structured=structured, api_key_fn=_openweight_api_key)


_CODEX_ALIASES = doctor_core._CODEX_ALIASES
# Emitted once per process: an operator who (re)introduces a Codex alias in
# DOCTOR_<PHASE>_MODEL gets a loud, single config-error line — not a silent
# per-job gateway call.
_codex_alias_warned = False


def _is_codex_alias(model_alias: str) -> bool:
    """_is_codex_alias (doctor_core); forwards the module's globals."""
    return doctor_core._is_codex_alias(model_alias)


def _chain():
    """The slot-aware chain for this call (doctor_core); forwards the
    module's own ``route_breakers`` so its alert sink survives."""
    return doctor_core._chain(breakers_fn=route_breakers)


_ROUTE_BREAKERS: route_breaker.Breakers | None = None


def route_breakers() -> route_breaker.Breakers:
    """The process-wide breakers, backed by the doctor's durable store."""
    global _ROUTE_BREAKERS
    if _ROUTE_BREAKERS is None or _ROUTE_BREAKERS.state is not STATE:
        _ROUTE_BREAKERS = route_breaker.Breakers(STATE, alert=broadcast_doctor_message)
    return _ROUTE_BREAKERS


def _rung_quota_reset(rung) -> float | None:
    """_rung_quota_reset (doctor_core); forwards the module's globals."""
    return doctor_core._rung_quota_reset(rung)


#: Re-exported so a caller/test can name the chain factory from this module.
chain_from_env = doctor_models.chain_from_env


def invoke_doctor_agent(prompt: str, phase: str = "triage") -> tuple[bool, str]:
    """invoke_doctor_agent (doctor_core); forwards the module's globals.

    chain_from_env (the legacy chain builder) is wired through the _chain
    seam: DOCTOR_MODEL_CHAIN unset means chain_from_env returns None and
    the legacy single-base-per-phase chain runs, exactly as before.
    """
    global _codex_alias_warned
    warned = [_codex_alias_warned]
    out = doctor_core.invoke_doctor_agent(
        prompt,
        phase,
        chain_fn=_chain,
        chain_from_env_fn=chain_from_env,
        openweight_fn=_invoke_openweight,
        phase_model_fn=_phase_model,
        rungs_fn=_fallback_rungs,
        record_call_fn=_record_model_call,
        reply_ok_fn=_reply_satisfies_schema,
        classify_failure_fn=_classify_attempt_failure,
        phase_models=_PHASE_MODELS,
        phase_bases=_PHASE_BASE_URLS,
        triage_model=DOCTOR_TRIAGE_MODEL,
        openweight_base=DOCTOR_OPENWEIGHT_BASE_URL,
        openweight_model=DOCTOR_OPENWEIGHT_MODEL,
        openweight_timeout=DOCTOR_OPENWEIGHT_TIMEOUT,
        system=DOCTOR_SYSTEM,
        alias_warned=warned,
    )
    _codex_alias_warned = warned[0]
    return out


_CODE_FENCE_RE = doctor_core._CODE_FENCE_RE
_JSON_RE = doctor_core._JSON_RE


def parse_doctor_response(text: str) -> dict | None:
    """parse_doctor_response (doctor_core); forwards the module's globals."""
    return doctor_core.parse_doctor_response(text)


def _reply_satisfies_schema(text: str) -> bool:
    """_reply_satisfies_schema (doctor_core); forwards the module's globals."""
    return doctor_core._reply_satisfies_schema(text)


def _model_chain_clock() -> float:
    """_model_chain_clock (doctor_core); forwards the module's globals."""
    return doctor_core._model_chain_clock()


def _ledger_urlopen():
    """_ledger_urlopen (doctor_core); forwards the module's globals."""
    return doctor_core._ledger_urlopen(record_fn=_record_model_call)


def _slots_report_full(slots: Any) -> bool:
    """_slots_report_full (doctor_core); forwards the module's globals."""
    return doctor_core._slots_report_full(slots)


#: What a replayed response reports when the real one carried no status.
_REPLAY_OK_STATUS = doctor_core._REPLAY_OK_STATUS


def _model_call_ledger() -> doctor_rules.CallLedger:
    """_model_call_ledger (doctor_core); forwards the module's globals."""
    return doctor_core._model_call_ledger()


_MODEL_CALL_LEDGER = doctor_core._MODEL_CALL_LEDGER


def _record_model_call(**entry) -> dict:
    """_record_model_call (doctor_core); forwards the module's globals."""
    return doctor_core._record_model_call(ledger_fn=_model_call_ledger, **entry)


def _note_doctor_model_call(phase: str, outcome: str, latency_ms: float=0.0, rung: str='') -> dict:
    """_note_doctor_model_call (doctor_core); forwards the module's globals."""
    return doctor_core._note_doctor_model_call(phase, outcome, latency_ms, rung, record_fn=_record_model_call)


def doctor_model_call_counter() -> dict:
    """doctor_model_call_counter (doctor_core); forwards the module's globals."""
    return doctor_core.doctor_model_call_counter(ledger_fn=_model_call_ledger)


def doctor_agent_status() -> dict:
    """The extra health payload the doctor status carries (heartbeat metadata)."""
    return {
        "model_calls": doctor_model_call_counter(),
        "doctor_state_loaded": bool(STATE.loaded_ok),
        "triage_scenarios": scenario_counters(),
    }


# ───────────────────── Stuck-row scenario catalog ─────────────────────
# Operator 2026-11-01: "we need to account for these scenarios better and
# automate". The catalog, its detectors and its decision shape live in
# hive/workers/doctor_scenarios.py; this section is only the thin call site:
# the switch, the counters, and one sweep that classifies the needs-review
# backlog and hands each decision to the executor. Detection is deterministic
# and offline; a model is consulted only for S4's arbitration, and only through
# invoke_doctor_agent (the doctor model chain, slot aware).
#
# Scope note for readers: everything in this section uses names defined in THIS
# module or the stdlib -- `log` (the module logger, bound at import), `DRY_RUN`
# (the doctor-wide switch every actuator honours), `_http`, `_row_result_dict`,
# `re`/`subprocess` (module-top imports the git probes load by name) and
# `doctor_scenarios.*` (the catalog, imported above). Nothing here is imported
# from another hive module inside the functions.

#: What the LAST sweep saw, per scenario: STUCK ROWS, not sweep-decisions (the
#: status and the triage line read it). A row waiting out its backoff, capped or
#: already escalated is logged but not counted, so repeated sweeps over the same
#: backlog report the same numbers instead of growing by the backlog each time.
_SCENARIO_COUNTERS: dict[str, Any] = {"total": 0, "acted": 0}
_SCENARIO_COUNTERS_LOCK = threading.Lock()


def scenarios_enabled(env: dict | None = None) -> bool:
    """``HIVE_DOCTOR_SCENARIOS`` (default ON); any of 0/off/false disables it."""
    source = os.environ if env is None else env
    value = _text_env(source.get("HIVE_DOCTOR_SCENARIOS"))
    return value.lower() not in ("0", "off", "false", "no")


def _text_env(value: Any) -> str:
    return str(value or "").strip()


#: Distinguishes "the caller did not pass served_models" from a real None.
_NOT_LOADED: Any = object()


def scenario_sweep_dry_run() -> bool:
    """Whether the scenario sweep may act.

    False by default -- the catalog is meant to RESOLVE stuck rows, so calling
    it and then refusing to act defeats it. Operators set
    ``HIVE_DOCTOR_SCENARIOS_DRY_RUN=1`` to log the decisions without acting.
    The actions themselves stay bounded: one structured log line per decision,
    ``HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP`` actions, the catalog's per-scenario
    cap/backoff, and the doctor-wide ``DRY_RUN`` switch that every actuator
    already honours.
    """
    return _text_env(os.environ.get("HIVE_DOCTOR_SCENARIOS_DRY_RUN")).lower() in ("1", "true", "yes")


def scenario_max_per_sweep() -> int:
    raw = _text_env(os.environ.get("HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP"))
    if not raw:
        return 5
    try:
        return max(0, int(raw))
    except ValueError:
        log.warning("HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP=%r is not an int; using 5", raw)
        return 5


#: The sweep-only counters: they describe the LAST sweep, never a running total
#: (see ``doctor_scenarios.sweep``'s summary for the same names).
#:
#: These keys ARE part of ``_SCENARIO_COUNTERS``' contract, not foreign entries
#: leaked into it (review round 6 read them as corruption). Two independent
#: readers depend on them being present and zeroed:
#:
#: * ``note_scenario`` does ``_SCENARIO_COUNTERS["acted"] += 1`` for an action
#:   the catalog carried out, so ``acted`` is a real key of this dict (the write
#:   is the last statement of its counted branch; review round 1 of 2026-11-03
#:   read it as missing -- pinned by
#:   ``test_a_live_sweep_that_carried_out_an_action_counts_it_as_acted``);
#: * the status payload is the whole dict (``doctor_agent_status`` ->
#:   ``"triage_scenarios": scenario_counters()``) and
#:   ``doctor_scenarios.format_counter_line`` reads ``total`` and ``acted`` off
#:   it. Resetting to ``{"total": 0, "acted": 0}`` alone would leave the line's
#:   other keys absent until the first sweep wrote them.
#:
#: Keeping them here means a reset restores exactly the shape a sweep produces,
#: so a status read before and after a sweep has the same keys.
_SWEEP_COUNTERS = ("acted", "recorded", "capped", "no_op", "errors", "unclassified", "rows")


def _empty_scenario_counters() -> dict[str, Any]:
    """The counters as they stand before any sweep: every key zeroed.

    ``total`` plus the per-scenario names are added as each sweep decides a row;
    the :data:`_SWEEP_COUNTERS` keys are present from the start (see above).
    """
    counts: dict[str, Any] = {"total": 0}
    counts.update({name: 0 for name in _SWEEP_COUNTERS})
    return counts


def reset_scenario_counters() -> None:
    """Clear the per-scenario counters (tests and a fresh process)."""
    with _SCENARIO_COUNTERS_LOCK:
        _SCENARIO_COUNTERS.clear()
        _SCENARIO_COUNTERS.update(_empty_scenario_counters())


def scenario_counters() -> dict:
    with _SCENARIO_COUNTERS_LOCK:
        return dict(_SCENARIO_COUNTERS)


def note_scenario(decision: Any, *, acted: bool = False, counted: bool = True) -> None:
    """Count one decision (the sweep calls this; a detector does not).

    ``counted`` is False for a decision that did not describe a row on this
    sweep: the catalog re-classifies the backlog on every run, so a row waiting
    out its backoff or already escalated is decided again by every sweep while
    nothing about it changes. Counting those made ``total`` and the per-scenario
    counts grow by the WHOLE backlog each sweep -- operators read the scale of
    each scenario off numbers that were really "sweeps x stuck rows"
    (cross-family follow-up on the review of a03c2cf, 2026-11-03). Such a
    decision is still logged by the catalog; it is only kept out of the
    counters.
    """
    scenario = getattr(decision, "scenario", None)
    if not scenario:
        return
    if not counted:
        # Still name the scenario so a status read lists it, but with a zero:
        # a waiting row is not backlog this sweep.
        with _SCENARIO_COUNTERS_LOCK:
            _SCENARIO_COUNTERS.setdefault(scenario, 0)
        return
    with _SCENARIO_COUNTERS_LOCK:
        _SCENARIO_COUNTERS[scenario] = int(_SCENARIO_COUNTERS.get(scenario) or 0) + 1
        _SCENARIO_COUNTERS["total"] = int(_SCENARIO_COUNTERS.get("total") or 0) + 1
        if acted:
            _SCENARIO_COUNTERS["acted"] = int(_SCENARIO_COUNTERS.get("acted") or 0) + 1


#: Timeout for ONE read-only git probe: a sweep runs it per row, so an
#: unreachable remote costs seconds, not the doctor's heartbeat.
SCENARIO_GIT_TIMEOUT = 20


def _scenario_git(job: dict, args: list[str]) -> tuple[int, str] | None:
    """Run one read-only git command against the row's repo, or None.

    The repo is resolved through the job catalog (``resolve_remote_url``:
    unambiguous ids only, validated URL) and opened as a bare repo on a LOCAL
    path -- the same door ``branch_merged_into_base`` uses, never a shell. A
    remote URL, a missing repo or a timeout all answer None, which every helper
    below reads as "could not say", never as a fact.
    """
    try:
        from hive.bus.domain import branch_admission as ba

        url = ba.resolve_remote_url((job or {}).get("repo"))
        if not url or not url.startswith("/"):
            return None
        proc = subprocess.run(
            ["git", f"--git-dir={url}", *args],
            capture_output=True,
            text=True,
            env=ba._probe_env(),
            timeout=SCENARIO_GIT_TIMEOUT,
            check=False,
            shell=False,
        )
        return proc.returncode, proc.stdout or ""
    except Exception:  # noqa: BLE001 - evidence is best effort
        return None


def _scenario_yn(job: dict, args: list[str]) -> bool | None:
    """A git predicate: True on exit 0, False on exit 1, None when it did not run.

    ``merge-base --is-ancestor`` and ``cat-file -e`` answer through the exit code
    alone, so 1 is a definite NO -- the one answer a detector must not mistake
    for a probe that never happened.
    """
    result = _scenario_git(job, args)
    if result is None or result[0] not in (0, 1):
        return None
    return result[0] == 0


def _remote_head(job: dict, branch: str) -> str | None:
    """The sha ``refs/heads/<branch>`` points at in the repo, or None."""
    try:
        from hive.bus.domain import branch_admission as ba

        if not ba.valid_branch_name(str(branch or "")):
            return None
    except Exception:  # noqa: BLE001
        return None
    result = _scenario_git(job, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"])
    sha = (result[1] if result else "").strip()
    return sha if result and result[0] == 0 and re.fullmatch(r"[0-9a-f]{40}", sha, re.I) else None


def _prefix_of_branch_on_remote(job: dict, sha: str) -> bool | None:
    """Whether ``sha`` reached the head branch (ancestor of, or equal to, its tip).

    False is what S7 acts on: the reviewed head exists but never reached the
    ref. None keeps S7 silent -- an unpushed head must be proven, not assumed.
    """
    head = str(sha or "")
    branch = str((job or {}).get("head_branch") or "")
    if not branch or not re.fullmatch(r"[0-9a-f]{7,40}", head, re.IGNORECASE):
        return None
    return _scenario_yn(job, ["merge-base", "--is-ancestor", head, f"refs/heads/{branch}"])


def _commit_exists(job: dict, sha: str) -> bool | None:
    """Whether the commit ``sha`` exists in the repo (None when it cannot say)."""
    ref = str(sha or "")
    if not re.fullmatch(r"[0-9a-f]{7,40}", ref, re.IGNORECASE):
        return None
    return _scenario_yn(job, ["cat-file", "-e", f"{ref}^{{commit}}"])


def _commits_ahead_of(job: dict) -> int | None:
    """How many target-branch commits an approval predates (S19), or None.

    The approved head is what the review saw; its distance from the CURRENT base
    tip is how stale the approval is. No approval, no base, or a probe that
    cannot answer all leave the fact out, so S19 stays silent.
    """
    try:
        state = _row_result_dict(job).get("review_state")
        approved = state.get("approved") if isinstance(state, dict) else None
        approved_head = str((approved or {}).get("head_sha") or "")
        base_head = _remote_head(job, str(job.get("base_branch") or ""))
        if not approved_head or not base_head:
            return None
        result = _scenario_git(job, ["rev-list", "--count", f"{approved_head}..{base_head}"])
        text = (result[1] if result else "").strip()
        return int(text) if result and result[0] == 0 and text.isdigit() else None
    except Exception:  # noqa: BLE001 - a stale-approval fact is best effort
        return None


def _row_run_history(job: dict) -> list[list[str]] | None:
    """The row's per-run failing-test lists (S20), or None when it recorded none.

    ``result.runs`` is the list the worker appends one entry to per identical
    run; an entry is either the failing test names or a dict carrying them. No
    history means no evidence of flakiness, so the fact is simply absent.
    """
    runs = _row_result_dict(job).get("runs")
    if not isinstance(runs, list) or not runs:
        return None
    history: list[list[str]] = []
    for run in runs:
        names = (run.get("failing_tests") or run.get("failed") or []) if isinstance(run, dict) else run
        history.append([str(n) for n in names if str(n or "").strip()] if isinstance(names, (list, tuple)) else [])
    return history


def _scenario_facts(job: dict) -> dict:
    """The git and run facts the catalog's detectors read, from the row + probes.

    Every probe is read-only and answers None when it cannot say; a None fact is
    OMITTED rather than defaulted, because each detector treats a missing fact
    as "not enough evidence" (S7/S12/S18/S19 stay silent) while a wrong False
    would cancel a row that is merely unreadable.

    * ``branch_merged`` (S12) -- the doctor's existing cancellation gate;
    * ``head_on_ref``/``reviewed_head_on_ref`` (S7) -- the author's commits and
      the reviewed head actually reached the head branch;
    * ``branch_equals_branch_head``/``result_head_exists``/``base_head`` (S18)
      -- the branch was force-moved onto the base, wiping the result head;
    * ``target_commits_ahead`` (S19) -- how stale an approval is;
    * ``flaky_runs`` (S20) -- the same tests failing and passing across
      identical runs.
    """
    result = _row_result_dict(job)
    merged = branch_merged_into_base(job)
    facts: dict = {"branch_merged": merged is True if merged is not None else False}
    if merged is None:
        facts["branch_merged_unknown"] = True
    # S7's reviewed head is where the author's commits must end up; the row's
    # delivered head is the fallback when the review recorded none.
    commits = [str(c) for c in result.get("commits") or [] if str(c or "").strip()]
    if commits:
        facts["commits"] = commits
    head = str(result.get("head_sha") or job.get("head_sha") or "")
    if head:
        facts.setdefault("branch_head", head)
    branch_head = facts.get("branch_head")
    if branch_head:
        on_ref = _prefix_of_branch_on_remote(job, branch_head)
        reviewed = commits[-1] if commits else branch_head
        reviewed_on_ref = on_ref if reviewed == branch_head else _prefix_of_branch_on_remote(job, reviewed)
        if on_ref is not None:
            facts["head_on_ref"] = on_ref
        if reviewed_on_ref is not None:
            facts["reviewed_head_on_ref"] = reviewed_on_ref
    # S18: the branch's CURRENT tip against the base's tip, and whether the
    # result head the row recorded still exists in the repo.
    branch_now = _remote_head(job, str(job.get("head_branch") or ""))
    base_head = _remote_head(job, str(job.get("base_branch") or ""))
    if base_head:
        facts["base_head"] = base_head
    if branch_now or base_head:
        facts["branch_equals_branch_head"] = bool(branch_now and base_head and branch_now == base_head)
    result_head = str(result.get("head_sha") or "").strip()
    if result_head:
        facts["result_head"] = result_head
        exists = _commit_exists(job, result_head)
        if exists is not None:
            facts["result_head_exists"] = exists
    ahead = _commits_ahead_of(job)
    if ahead is not None:
        facts["target_commits_ahead"] = ahead
    flaky_runs = _row_run_history(job)
    if flaky_runs is not None:
        facts["flaky_runs"] = flaky_runs
    # A row that recorded a merge conflict made it fail the same way before the
    # conflict cleared: keep the fact so the catalog re-reads it (S8).
    if result.get("conflict") is True:
        facts["conflict"] = True
    return facts


def _served_models() -> list[str] | None:
    """Every reviewer model the zoder roster serves, or None when it cannot say.

    S3 validates a reviewer id against this BEFORE the queue submits it: an id no
    provider serves is unroutable, and retrying it burns the row's budget. None
    means the roster could not be READ, which must not be mistaken for "nothing
    is served": the detector then stays silent instead of requeueing every row
    off a transient read failure. A roster that reads but lists no routes is a
    configuration bug, not a transient one -- that returns [] and S3 fires with
    a warning, because every id really is unservable.
    """
    try:
        roster = review_queue.load_roster()
    except Exception as exc:  # noqa: BLE001 -- a config read never stops the sweep
        log.warning("doctor.scenarios: reviewer roster unreadable: %s", exc)
        return None
    models = [str(entry.get("model_id") or "") for entry in roster if isinstance(entry, dict)]
    served = [m for m in models if m]
    if not served:
        log.warning("doctor.scenarios: reviewer roster lists no routes; every reviewer id is unroutable")
    return served


def _scenario_context(job: dict, *, served_models: Any = _NOT_LOADED) -> dict:
    """The data a detector needs that the row does not carry.

    ``served_models`` is the zoder roster (S3); ``child_limit`` is the review
    queue's own per-row cap (S15). Either may be absent, and a detector that
    cannot see its context stays silent instead of guessing.

    The roster is read ONCE per sweep and passed in: it is the same file for
    every row, and re-reading it per row meant a stat() per row across a
    ~1000-row backlog for no new information.
    """
    context: dict = {"child_limit": REVIEW_FOLLOWUP_MAX_PER_SWEEP}
    served = _served_models() if served_models is _NOT_LOADED else served_models
    if served is not None:
        context["served_models"] = served
    return context


def _scenario_children(job: dict) -> list[dict]:
    """The row's review children, or [] when the bus cannot list them.

    S4 (false findings), S6 (review overreach) and S15 (children past the limit)
    decide from the children, so a failed lookup must not be read as "no
    children": that would silently downgrade every one of those scenarios.
    """
    try:
        return _needs_review_child_review_jobs(job)
    except Exception as exc:  # noqa: BLE001 -- one row's lookup never stops the sweep
        log.warning("doctor.scenarios: child lookup failed job=%s: %s", str(job.get("id") or "")[:12], exc)
        return []


def _scenario_counts_as_row(decision: Any, wait: Any) -> bool:
    """Whether a decision this sweep took is a STUCK ROW worth counting.

    The catalog re-classifies the whole backlog on every sweep, so a row that is
    waiting (``wait`` set: skipped, capped, declined, failed) or that already
    carries the decision ``_with_history`` gave it (``skip_reason`` set: "already
    escalated" or "already decided N time(s)") is decided again on every pass
    while nothing about it changes. Counting those made ``total`` and the
    per-scenario counts in the doctor status and the triage line grow by the
    whole backlog per sweep (cross-family follow-up on the review of a03c2cf,
    2026-11-03). They are still LOGGED and still counted in the sweep summary,
    which is what "what did this sweep decide" means; the counters mean "how
    many stuck rows are in this scenario".

    The ``skip_reason`` half is deliberately a plain truth test, NOT a match on
    the "already escalated" prefix or on ``action == "escalate"``: ``sweep``
    sets ``wait`` on every skip_reason path it takes, so today this half only
    has to agree with it for a caller that passes ``wait=None`` explicitly.
    Reading any skip_reason as "not a new row" is what keeps that agreement if
    a future branch forgets to set ``wait`` -- the narrower check left an
    already-decided row countable through that hole.
    """
    if wait is not None:
        return False
    return not (getattr(decision, "skip_reason", "") or "")


def run_scenario_sweep(*, rows: list[dict] | None = None, dry_run: bool | None = None) -> dict:
    """Classify the needs-review backlog and execute bounded actions.

    Writes ``result.triage`` on each classified row (in dry-run mode too, so the
    classification is visible), then executes at most
    ``HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP`` actions unless it is a dry run.
    Every decision is logged once by the catalog; only the decisions that
    describe a row this sweep can still act on are COUNTED, so the status and
    the triage line report stuck rows rather than sweep-decisions.
    """
    if not scenarios_enabled():
        return {"enabled": False}
    if rows is None:
        rows = fetch_needs_review_jobs()
    entries = []
    served_models = _served_models()
    for job in rows or []:
        if not isinstance(job, dict) or not job:
            continue
        entries.append(
            {
                "job": job,
                "children": _scenario_children(job),
                "facts": _scenario_facts(job),
                "context": _scenario_context(job, served_models=served_models),
            }
        )
    if dry_run is None:
        dry_run = scenario_sweep_dry_run()
    dry_run = bool(dry_run)
    # The executor is the catalog's only actuator, and every path in it is a
    # bounded doctor action (the same functions the playbooks call). With
    # dry_run the catalog logs each decision and executes none.
    summary = doctor_scenarios.sweep(
        entries,
        act=_scenario_executor,
        now=time.time(),
        dry_run=dry_run,
        cap=scenario_max_per_sweep(),
        # The ONE attempt counter for this action is written by sweep() into the
        # row; this is where it reaches the BUS. Without it the counter lived
        # only in memory, every sweep re-fetched attempt 0 / acted_at None, and
        # the cap and backoff in _with_history could never advance -- a
        # requeueable row (S1) was requeued on every sweep, unbounded.
        persist=_persist_triage_attempt,
        # The decisions ride back with the summary. classify_all() again would
        # be a SECOND pass over rows sweep() has already mutated, so it would
        # decide against state the one pass just wrote (the cross-family round
        # on 3586689). The summary also says how each decision landed
        # (``wait``/``recorded``), which is what decides whether it counts.
        keep_decisions=True,
        # HCP-02: scenarios a live loop resolves (HIVE_DOCTOR_SCENARIOS_OFF):
        # labelled and logged, never acted on or paged by the doctor.
        handed_over=doctor_retire.disabled_scenarios(),
    )
    jobs_by_id = {str(e["job"].get("id") or ""): e["job"] for e in entries}
    # The counters describe THIS sweep: they are the count of stuck rows, so
    # they are replaced, never accumulated. Keeping a running total over a
    # process that re-classifies the same backlog every few minutes reported
    # "sweeps x stuck rows" as the scale of each scenario (cross-family
    # follow-up on the review of a03c2cf, 2026-11-03).
    reset_scenario_counters()
    for item in summary.get("decisions", []):
        # dry_run records the decision on the row too, so an operator can see
        # what it WOULD have done; an acting sweep already wrote the block in
        # the executor (note_attempt), and writing it again would double the
        # attempt. Persisting is always OFF in a dry run: the row is not
        # touched at all.
        job = jobs_by_id.get(str(item.get("job_id") or ""))
        if job is not None and dry_run:
            _write_triage_block(job, item["decision"])
        # A row waiting out its backoff, already escalated, capped, declined or
        # failed is decided again by EVERY sweep while nothing about it changes.
        # Those are sweep-decisions, not stuck rows: counting them inflated
        # ``total`` and the per-scenario counts by the whole backlog per sweep.
        # ``acted`` comes from the catalog's own count (the decision is either
        # carried out or it is not); a dry run carries nothing out.
        note_scenario(
            item["decision"],
            acted=bool(item.get("acted")) and not dry_run,
            counted=_scenario_counts_as_row(item.get("decision"), item.get("wait")),
        )
    summary["dry_run"] = dry_run
    summary["counters"] = scenario_counters()
    return summary


#: Actions whose own PATCH moves the row (a status transition, a resubmit that
#: hands the row back to the queue), so the follow-up attempt record must be
#: built from the row the action LEFT BEHIND instead of the row it started
#: from. ``cancel`` writes ``cancelled`` and ``requeue`` writes the field fix
#: onto a row that is no longer needs-review; restating the pre-action status
#: and the pre-action result undoes both -- the cancel is reopened, and the
#: requeue's review_state/failure_reason fix is overwritten and the row parked
#: back on needs-review, every sweep, until the cap escalates it.
_STATUS_WRITING_ACTIONS = frozenset({"cancel", "requeue"})


def _persist_triage_attempt(decision: Any, row: dict) -> bool:
    """Write the attempt block sweep() just recorded onto the row's bus record.

    The block is what the NEXT sweep reads through ``attempts_of``/
    ``last_action_at``, so it must survive the process that wrote it: a
    triage attempt kept only in memory lets the same row be requeued on every
    sweep, ignoring both the cap and the backoff.

    The DEFAULT record is the row as it stood before the action: a
    non-mutating decision (escalate/require_fix/defer) or an actuator that
    writes on the same row leaves ``needs-review`` in place -- triage never
    changes a row's status there -- and its ``claimed_by`` is echoed back only
    when it had one, because the bus's ownership check refuses a PATCH that
    names a different claimant.

    A ``_STATUS_WRITING_ACTIONS`` member is the exception, and the rule keys on
    the ACTION, not on the row's own status (a guard reading the status stops
    working the moment the row moves):

    * ``cancel`` PATCHes a cancelled status WITH a reason (2026-11-09 21:20Z:
      the bus refuses an abort without one) and the executor mirrors it
      onto the row; the record must not carry a status at all, or it wrote the
      STALE needs-review back over the cancel and reopened the row every sweep.
    * ``requeue`` submits a corrected row and leaves THIS one out of the
      needs-review backlog. The in-memory row is not updated (the executor
      cannot know what the bus accepted), so the record RE-READS the row and
      carries THAT status and result. Echoing the pre-requeue status with the
      whole pre-fix result -- only ``triage`` added -- undid the requeue: the
      row came back to needs-review with the field fix dropped. A re-read that
      fails refuses the write rather than falling back to the stale row, which
      is the defect itself.

    Returns whether the bus accepted it (a refused write is logged, never
    raised: one row's bookkeeping must not abort the sweep).
    """
    jid = str((row or {}).get("id") or "")
    if not jid:
        return False
    block = _row_result_dict(row).get("triage")
    if not isinstance(block, dict) or not block:
        return False
    action = str(getattr(decision, "action", "") or "")
    if action == "requeue":
        return _reconcile_requeue_attempt(jid, row, block)
    body: dict = {"result": {**_row_result_dict(row), "triage": block}}
    if action not in _STATUS_WRITING_ACTIONS:
        body["status"] = str(row.get("status") or "needs-review")
    if row.get("claimed_by"):
        body["claimed_by"] = row["claimed_by"]
    try:
        code, _ = _http("PATCH", f"/v1/jobs/{jid}", body)
    except Exception as exc:  # noqa: BLE001 -- bookkeeping never fails the sweep
        log.warning("doctor.scenarios: triage write failed job=%s: %s", jid[:12], exc)
        return False
    if code not in (200, 201, 204):
        log.warning("doctor.scenarios: triage write refused job=%s http=%s", jid[:12], code)
        return False
    return True


def _reconcile_requeue_attempt(jid: str, row: dict, block: dict) -> bool:
    """Record the attempt on the row a requeue left behind (see the caller).

    The row is re-read and the attempt block is merged onto ITS result: the
    status is whatever the bus now holds (never the pre-requeue one, which the
    resubmit already replaced) and the result keeps the field fix the requeue
    wrote. ``expected_result_fields`` pins the ``triage`` block this decision
    just read, so a concurrent sweep's annotation is refused (409) instead of
    being silently replaced. An absent row (404) is not an error: there is
    nothing left to reconcile.
    """
    try:
        code, current = _http("GET", f"/v1/jobs/{jid}", timeout=10.0)
    except Exception as exc:  # noqa: BLE001 -- bookkeeping never fails the sweep
        log.warning("doctor.scenarios: post-requeue re-read failed job=%s: %s", jid[:12], exc)
        return False
    if code == 404:
        return False
    if code != 200 or not isinstance(current, dict):
        log.warning("doctor.scenarios: post-requeue re-read failed job=%s http=%s", jid[:12], code)
        return False
    current_result = _row_result_dict(current)
    body: dict = {"result": {**current_result, "triage": block}}
    status = str(current.get("status") or "")
    if status:
        body["status"] = status
    # The bus refuses a PATCH that names a DIFFERENT claimant; echo only the
    # row's OWN claimant, never the pre-action one.
    if current.get("claimed_by"):
        body["claimed_by"] = current["claimed_by"]
    body["expected_result_fields"] = {"triage": current_result.get("triage")}
    try:
        code, _ = _http("PATCH", f"/v1/jobs/{jid}", body)
    except Exception as exc:  # noqa: BLE001 -- bookkeeping never fails the sweep
        log.warning("doctor.scenarios: triage write failed job=%s: %s", jid[:12], exc)
        return False
    if code not in (200, 201, 204):
        log.warning("doctor.scenarios: triage write refused job=%s http=%s", jid[:12], code)
        return False
    # Mirror what the bus accepted, so the rest of this sweep (and the report
    # built from this listing) describes the row the action left behind.
    if isinstance(row, dict):
        if status:
            row["status"] = status
        row["result"] = body["result"]
        if body.get("claimed_by"):
            row["claimed_by"] = body["claimed_by"]
    return True


#: Scenarios whose safe action is "hand the row back to the review queue": the
#: queue owns awaiting_review rows and resumes them under its OWN durable
#: backoff and per-route concurrency cap, so this cannot loop and cannot
#: oversubscribe a reviewer. S1 (reviewer could not answer), S2 (review budget
#: scaled with the diff), S3 (the bad reviewer id is recorded as tried) and S13
#: (the real head replaces the composite baseline) all end here.
#:
#: S16 (a host pin that already failed the job) is NOT one of them: the fix is
#: to hand the row back WITHOUT that pin so a different host may claim it, which
#: is a fresh submit, not a review-queue resumption.
_REQUEUE_TO_REVIEW_QUEUE = frozenset({"S1", "S2", "S3", "S13", "S16"})

#: The requeue scenarios whose field fix lands review state on the row.
_REQUEUE_REVIEW_STATE = frozenset({"S1", "S2", "S3", "S13"})


def _scenario_executor(action: str, decision: Any, row: dict) -> str:
    """Carry out ONE catalog decision. Returns a one-line outcome.

    Only the actions whose actuator already exists and is idempotent are wired;
    a scenario whose actuator needs a human (or a continuation job that does
    not exist yet) reports ``escalate`` from the catalog and never reaches
    here. The row's triage block is written by ``note_attempt`` so the attempt
    counter and the backoff advance with the action.
    """
    scenario = str(getattr(decision, "scenario", "") or "")
    jid = str(row.get("id") or "")
    if not jid:
        raise doctor_scenarios.NoOpAction("no job id")
    if not doctor_retire.scenario_enabled(scenario):
        # HCP-02: a live loop resolves this scenario; the doctor still labels
        # the row (result.triage) but takes no action (declined: no attempt).
        raise doctor_scenarios.NoOpAction(
            f"{scenario} handed to {doctor_retire.scenario_owner(scenario)} ({doctor_retire.SCENARIOS_OFF_ENV})"
        )
    if action == "requeue":
        if scenario not in _REQUEUE_TO_REVIEW_QUEUE:
            raise doctor_scenarios.NoOpAction(f"requeue not wired for {scenario}")
        # A None is a REAL instruction -- S16's {"host_pin": None} is the whole
        # fix, because it clears the pin that failed the job. Only an ABSENT key
        # means "nothing to patch"; filtering None out made S16 a permanent
        # no-op and the row was reclassified every sweep, forever.
        field_fix = getattr(decision, "field_fix", None) or {}
        if not isinstance(field_fix, dict):
            # Decision.field_fix is typed dict, so this is a bug in a detector,
            # not a bad row. Decline instead of letting dict() raise TypeError:
            # sweep() counts a NoOpAction as "declined" (no attempt, no backoff,
            # not an error), whereas a TypeError lands in the generic handler
            # and is reported as a FAILED action against the row.
            raise doctor_scenarios.NoOpAction(f"{scenario}: field_fix is {type(field_fix).__name__}, not a dict")
        fields = dict(field_fix)
        if not fields:
            raise doctor_scenarios.NoOpAction(f"{scenario}: nothing to patch")
        if scenario in _REQUEUE_REVIEW_STATE and isinstance(fields.get("review_state"), dict):
            # The queue resumes the row on its next pass.
            row["review_state"] = fields["review_state"]
        outcome = _resubmit_job_once(row, fields, f"doctor scenario {scenario}")
        text = str(outcome.get("stdout") or "")[:160]
    elif action == "cancel":
        # S12 superseded: the branch is merged, the row has nothing left to do.
        # S15 over-limit: the row itself is fine; only the EXTRA review children
        # past the limit are cancelled, so the stuck row survives to be triaged
        # and the over-limit children stop consuming reviewers. Cancelling the
        # parent (the old behaviour) lost the row and left the children live.
        # Cancelling a needs-review row is a status transition, never a purge.
        # Two switches gate it: the doctor-wide DRY_RUN that every actuator
        # honours, and the sweep's own HIVE_DOCTOR_SCENARIOS_DRY_RUN. sweep()
        # already skips the executor in a scenario dry run, so honouring the
        # sweep switch here too keeps a direct call from acting when an
        # operator asked the catalog not to.
        children = _cancel_targets(decision)
        if DRY_RUN or scenario_sweep_dry_run():
            text = f"DRY_RUN: would cancel {', '.join(c[:12] for c in children) or jid[:12]} ({decision.reason})"
        elif not children:
            code, resp = _http(
                "PATCH",
                f"/v1/jobs/{jid}",
                {"status": "cancelled", "reason": f"doctor-scenario:{decision.reason}"},
            )
            if code not in (200, 201, 204):
                # A refused cancel (409 claimed_by mismatch, 5xx transient) did
                # NOT happen. Returning normally made sweep() count it as an
                # action, so the budget, the attempt and the backoff advanced
                # while the row was still live -- and the row escalated for
                # having "tried" an action the bus rejected.
                raise doctor_scenarios.ActionFailed(f"cancel {jid[:12]} refused code={code}")
            # The row is now cancelled; the attempt record follows it there
            # instead of restating the status it had a moment ago.
            if isinstance(row, dict):
                row["status"] = "cancelled"
            text = f"cancelled {jid[:12]}"
        else:
            done, failed = [], []
            for child_id in children:
                code, _ = _http(
                    "PATCH",
                    f"/v1/jobs/{child_id}",
                    {"status": "cancelled", "reason": f"doctor-scenario:{decision.reason}"},
                )
                if code in (200, 201, 204):
                    done.append(child_id)
                else:
                    failed.append(f"{child_id} code={code}")
            text = (
                f"cancelled {len(done)}/{len(children)} extra review child(ren) of {jid[:12]} "
                f"({', '.join(c[:12] for c in children)})"
            )
            if failed:
                # Same rule for the children: a partial cancel is reported, and
                # an all-refused one is not an action. The parent row is left
                # alone either way (S15 cancels children, never the row).
                text += f"; failed {', '.join(f[:20] for f in failed)}"
                if not done:
                    raise doctor_scenarios.ActionFailed(text)
    elif action == "submit_review":
        new_id, _spec, note = _submit_review_followup(row, rereview_reason=decision.reason)
        text = f"submitted review {str(new_id or '')[:12]} ({note or 'no note'})"
    else:
        # A scenario whose action has no actuator here must NOT be recorded as
        # acted: that would burn an attempt on an action that never happened and
        # drive the row to its cap for the wrong reason. Raise so sweep() counts
        # it as an error and the log says so.
        raise NotImplementedError(f"{scenario}: action {action} has no executor")
    # The attempt counter is written by doctor_scenarios.sweep AFTER this returns:
    # writing it here too would count one action twice and halve the backoff.
    log.info("doctor.scenarios: executed %s %s on %s: %s", scenario, action, jid[:12], text)
    return text


def _cancel_targets(decision: Any) -> list[str]:
    """The children a cancel decision names, or [] when it names none.

    S15's fix is ``{"cancel_children": [...]}``: those are the ids to cancel and
    the row itself must be left alone. Every other cancel scenario supersedes
    the ROW, so an empty list keeps the pre-existing behaviour.
    """
    fix = getattr(decision, "field_fix", None) or {}
    ids = fix.get("cancel_children") if isinstance(fix, dict) else None
    if not isinstance(ids, (list, tuple)):
        return []
    return [str(cid) for cid in ids if str(cid or "").strip()]


def _write_triage_block(job: dict, decision: Any) -> None:
    """Put ``result.triage`` on the row (the row is the bus payload)."""
    result = _row_result_dict(job)
    block = dict(doctor_scenarios.triage_block(job))
    block.update(decision.as_dict())
    block.setdefault("attempt", 0)
    block.setdefault("acted_at", None)
    result["triage"] = block
    job["result"] = result


# ───────────────────────── Playbook actions ─────────────────────────




def action_restart_service(target_host: str | None, service: str | None) -> str:
    """Restart a fleet service (doctor_core); forwards STATE/DRY_RUN/APPROVALS."""
    return doctor_core.action_restart_service(
        target_host, service, state=STATE, dry_run=DRY_RUN, approvals=APPROVALS
    )


def action_resubmit_jobs(
    base_kind: str | None,
    max_resubmits: int = MAX_BULK_RESUBMITS_PER_ACTION,
    exclude_ids: set[str] | None = None,
) -> str:
    """Requeue failed jobs of a base kind (doctor_core)."""
    return doctor_core.action_resubmit_jobs(
        base_kind, max_resubmits, exclude_ids, http=_http, dry_run=DRY_RUN,
        dlq_fn=dlq_protected, broadcast_fn=broadcast_doctor_message,
        retry_budget_fn=retry_budget_exhausted,
    )


def _children_of(parent_ids: list[str], limit: int = 200) -> list[str]:
    """Child job ids of `parent_ids` (doctor_core)."""
    return doctor_core.children_of(parent_ids, limit, http=_http, dlq_fn=dlq_protected)


def _unknown_signature_decision(job: dict, reason: str) -> dict | None:
    """_unknown_signature_decision (doctor_core); forwards the module's globals."""
    return doctor_core._unknown_signature_decision(job=job, reason=reason, state=STATE, release_fn=apply_release)


def action_cancel_jobs(base_kind: str | None, max_cancels: int = 20) -> str:
    """Cancel failed jobs of a base kind (doctor_core)."""
    return doctor_core.action_cancel_jobs(
        base_kind, max_cancels, http=_http, dry_run=DRY_RUN, dlq_fn=dlq_protected,
        approvals=APPROVALS, broadcast_fn=broadcast_doctor_message,
    )


# Fleet harness kinds (hive/harness/base.py:46) minus non-workers. Codex runs
# only on explicit request, never as a default target, and 'doctor' must never
# be here: a doctor-eligible job would be re-claimed by this same pool and loop.
# This is an ALLOWLIST of worker kinds, so an LLM-supplied job kind
# ("fix:hive-one") or "doctor" cannot leave the job queued with nothing able
# to claim it.



# Failures no retry can fix: the submitter has to create the branch or map the
# repo first. Escalated without an LLM call.
# NOTE: no_repo_mapping is NOT here. It is deployment-dependent (the worker's
# REPO_MAP vs the bus catalog), so it is classified per job below via
# hive.bus.domain.jobs.is_unresolvable_release -- escalating every occurrence
# would kill jobs a stale worker merely declined (audit BLOCKING-1).
_UNSCHEDULABLE_RE = doctor_core._UNSCHEDULABLE_RE  # moved (piece 7c-ii-b)


def _repo_catalog_filter():
    """_repo_catalog_filter (doctor_core); forwards the module's globals."""
    return doctor_core._repo_catalog_filter()


repo_in_catalog = doctor_core.repo_in_catalog  # moved (piece 7c-ii-b)


def _is_unschedulable(failed: list[dict]) -> str | None:
    """_is_unschedulable (doctor_core); forwards the module's globals."""
    return doctor_core._is_unschedulable(failed=failed, catalog_fn=repo_in_catalog)


def _release_job(job_id: str, release_eligible_kinds: list | None) -> tuple[str, bool]:
    """Release a claimed job to the queue (doctor_core -> hive.cp.stuck_claim)."""
    return doctor_core.release_job(
        job_id, release_eligible_kinds, http=_http, urn=_urn, dry_run=DRY_RUN
    )


def action_release_to_queue(job_id: str, release_eligible_kinds: list | None) -> str:
    """Return the claimed job back to the regular queue (doctor_core)."""
    return doctor_core.action_release_to_queue(
        job_id, release_eligible_kinds, http=_http, urn=_urn, dry_run=DRY_RUN, release_fn=_release_job
    )




def apply_release(
    job_id: str, is_explicit_triage: bool, base_kind: str, release_eligible_kinds: list | None
) -> tuple[str, bool]:
    """Carry out a release_to_queue decision (doctor_core)."""
    return doctor_core.apply_release(
        job_id, is_explicit_triage, base_kind, release_eligible_kinds,
        resubmit_fn=action_resubmit_jobs, http=_http, urn=_urn, dry_run=DRY_RUN,
        release_fn=_release_job,
    )


# The agent kinds that claim and run jobs; the sweeps below share this set.
_WORKER_KINDS = ("zeroclaw", "codex", "opencode")


def _online_worker_kinds() -> set[str] | None:
    """Kinds of the worker agents online now, or None when the bus cannot say."""
    code, resp = _http("GET", "/v1/agents?status=online&limit=500", timeout=15.0)
    agents = resp.get("agents") if code == 200 and isinstance(resp, dict) else None
    if not isinstance(agents, list):
        return None
    return {
        str(a.get("kind") or "") for a in agents if isinstance(a, dict) and str(a.get("kind") or "") in _WORKER_KINDS
    }


def _kinds_claimable(job: dict, live_kinds: set[str]) -> bool:
    """False when the row names eligible kinds and none has an online worker."""
    kinds = job.get("eligible_kinds")
    if isinstance(kinds, str):
        try:
            kinds = json.loads(kinds)
        except ValueError:
            return False  # corrupt eligibility: leave the row for a human, never loop it
    if not kinds:
        return True  # unset eligibility is claimable by any kind
    if not isinstance(kinds, list):
        return False  # malformed eligibility: same as corrupt, never loop it
    return bool({str(k) for k in kinds} & live_kinds)


LOOP_REQUEUE_TTL_SEC = 7 * 24 * 3600
LOOP_PARK_TTL_SEC = 30 * 24 * 3600


def _memoize(fn):
    """Call ``fn`` at most once per sweep pass (a health probe, not per row)."""
    box: list = []

    def wrapper():
        if not box:
            box.append(fn())
        return box[0]

    return wrapper


def _loop_requeue_count(job_id: str) -> int:
    """How many automatic requeues this job has had (durable, one mark per requeue)."""
    return sum(
        1
        for n in range(1, loop_outcome.MAX_AUTO_REQUEUES + 1)
        if STATE.seen(f"loop_requeue:{job_id}:{n}", LOOP_REQUEUE_TTL_SEC)
    )


def _loop_requeue_record(job_id: str) -> None:
    n = _loop_requeue_count(job_id) + 1
    STATE.mark(f"loop_requeue:{job_id}:{n}", ttl=LOOP_REQUEUE_TTL_SEC)


def _since_failure(job: dict) -> float | None:
    """Seconds since ``job`` ended (its failure), or None when it records no end time."""
    try:
        ended = float(job.get("ended_at") or 0)
    except (TypeError, ValueError):
        return None
    return max(0.0, time.time() - ended) if ended > 0 else None


def _park_for_review(job: dict, cls: str, detail: str = "") -> None:
    """Move a row that automation cannot fix to needs-review, once per failure, with the cause.

    Once per FAILURE, not once per row (live 2026-11-03, 01a1a037): the park at
    08:17:39 was overtaken by a rerun claimed a second later, which failed again
    at 09:12:45 -- and the row then sat ``failed`` for good, because the marker
    said it was already parked. A row whose ``ended_at`` is newer than its park
    marker failed again after the park and is parked again.
    """
    jid = str(job.get("id") or "")
    if not jid:
        return
    if STATE.seen(f"loop_park:{jid}", LOOP_PARK_TTL_SEC):
        # ``DurableStateStore.last_mark`` is the time the marker was written
        # (``seen`` reads the same value, so it is never None here). A
        # successful reclassify below re-marks it with the current time, so a
        # re-parked failure is parked once, not on every pass.
        parked_at = STATE.last_mark(f"loop_park:{jid}") or 0.0
        try:
            ended = float(job.get("ended_at") or 0)
        except (TypeError, ValueError):
            ended = 0.0
        if ended <= parked_at:
            return
    reason = f"loop-outcome:{cls}{detail}"
    if DRY_RUN:
        log.info("DRY_RUN: would park %s as needs-review (%s)", jid[:12], reason)
        return
    code, _resp = _http(
        "POST",
        "/v1/admin/jobs/reclassify",
        {"job_ids": [jid], "status": "needs-review", "reason": reason},
        timeout=15.0,
    )
    if code in (200, 201):
        STATE.mark(f"loop_park:{jid}", ttl=LOOP_PARK_TTL_SEC)
        broadcast_doctor_message(
            "doctor.needs-review",
            {"host": AGENT_HOST, "job_ids": [jid], "reason": reason},
        )
        log.info("parked %s as needs-review (%s)", jid[:12], reason)
    else:
        log.warning("could not park %s as needs-review (http=%s)", jid[:12], code)


def sweep_orphan_failures(max_bases: int = 5) -> dict:
    """Resubmit failed rows that nothing else will ever look at.

    2026-10-27/28 (operator, twice: "triage queue has a loop_unresolved"): a
    failed row reaches the resubmit path only through a ``triage:`` wrapper, and
    the wrapper is suppressed for a base_kind already triaged inside the marker
    window. A failure that appears after that window, or a wrapper that was
    never created, therefore sat in ``failed`` forever with nobody acting on it -
    which is exactly the triage pile-up the operator kept seeing.

    This sweep closes that loop deterministically, without the LLM: for every
    distinct base_kind among failed rows that have no parent and are not
    protected, call the resubmit action (idempotent per original id, one
    generation only). Bounded per pass and marked per base_kind so a pass cannot
    spin.
    """
    code, resp = _http("GET", "/v1/jobs?status=failed&limit=200", timeout=15.0)
    if code != 200 or not resp:
        log.warning("orphan-failure sweep: could not list failed rows (http=%s)", code)
        return {"scanned": 0, "error": f"http={code}"}
    failed = resp.get("jobs", []) or []
    # A row the infrastructure classifier PARKED sits in status=queued, not
    # failed, so a sweep that only reads failed rows never sees it - and with
    # max_retries 0 the bus will never claim it again. That is what the operator
    # reported as "P76 in the queue is not being claimed". Read the parked rows
    # too and treat them as work to re-dispatch.
    pcode, presp = _http("GET", "/v1/jobs?status=queued&limit=200", timeout=15.0)
    parked = []
    if pcode == 200 and presp:
        for j in presp.get("jobs", []) or []:
            res = j.get("result") or {}
            if res.get("infrastructure_parked"):
                parked.append(j)
    failed = failed + parked
    # 2026-10-29 (operator: "Codex is at quota for several days, so jobs should
    # not go to codex"): a row only some worker KIND can take (eligible_kinds
    # ["codex"]) was requeued every pass into a pool with no live worker of that
    # kind, or into one that fails it at once. Skip rows whose eligible kinds have
    # no online agent; they resume on their own when such a worker comes back.
    live_kinds = _online_worker_kinds()
    # 2026-10-29 (operator: "if it knows the failure outcome then the doctor should
    # be able to act on it better and we shouldn't be filling up the queue"): act
    # on WHY the loop failed, not only THAT it did. Rows whose cause is outside the
    # job (reviewer down) wait for the cause to clear instead of burning a retry;
    # rows that need a human are parked once; the rest requeue as before.
    reviewer_probe = _memoize(loop_outcome.reviewer_healthy)
    excluded: set[str] = set()
    requeue_marks: list[str] = []
    outcome_notes: dict[str, str] = {}
    class_counts: dict[str, int] = {}
    bases: dict[str, int] = {}
    base_ids: dict[str, list[str]] = {}
    for j in failed:
        if j.get("parent_job_id") or dlq_protected(j):
            continue
        if live_kinds is not None and not _kinds_claimable(j, live_kinds):
            continue
        jid = str(j.get("id") or "")
        cls = loop_outcome.classify(j)
        class_counts[cls] = class_counts.get(cls, 0) + 1
        local_only = cls == loop_outcome.KILLED_BY_SIGNAL and loop_outcome.has_local_only_commits(j)
        verdict = loop_outcome.decide(
            cls,
            _loop_requeue_count(jid),
            reviewer_probe,
            local_commits_only=local_only,
            since_failure=_since_failure(j),
        )
        if cls != loop_outcome.UNKNOWN:
            outcome_notes[jid[:12]] = f"{cls}->{verdict}"
        if verdict in ("hold", "skip"):
            excluded.add(jid)
            continue
        if verdict == "needs_review":
            excluded.add(jid)
            detail = ":local_commits_only" if local_only else ""
            if cls == loop_outcome.EMPTY_DIFF:
                detail = ": " + loop_outcome.EMPTY_DIFF_REASON
            _park_for_review(j, cls, detail)
            continue
        if verdict == "requeue":
            requeue_marks.append(jid)
        kind = re.sub(r"\s*\[.*?\]\s*$", "", str(j.get("kind") or "")).strip()
        if not kind:
            continue
        bases[kind] = bases.get(kind, 0) + 1
        base_ids.setdefault(kind, []).append(jid)
    acted, skipped = {}, []
    for base_kind in sorted(bases, key=lambda k: -bases[k])[: max(0, int(max_bases))]:
        # 2026-10-29: this is a COOLDOWN, so ask `seen(key, ttl)`. `last_mark()` returns when the key was
        # last marked and never expires: with `is not None` the first requeue of a base_kind suppressed every
        # later failure of that kind (operator: the triage backlog was never serviced).
        # 2026-10-29 (operator: "triage queue is ballooning, why isn't the doctor addressing"):
        # the cooldown was per base_kind, so ONE requeue held back every other failure of that
        # kind for the whole window. Key it on the SET of failed rows instead: the same rows
        # inside the window are still skipped (no requeue loop), but a row that failed since
        # the last pass changes the set and is acted on at once.
        set_key = (
            "orphan_resubmit:"
            + base_kind
            + ":"
            + hashlib.sha1(",".join(sorted(base_ids.get(base_kind, []))).encode()).hexdigest()[:12]
        )
        if STATE.seen(set_key, ORPHAN_RESUBMIT_TTL_SEC):
            skipped.append(base_kind)
            continue
        try:
            text = action_resubmit_jobs(base_kind, exclude_ids=excluded)
        except Exception as exc:  # noqa: BLE001 - a sweep must not kill the loop
            text = f"error: {type(exc).__name__}: {exc}"
        acted[base_kind] = text
        # Mark ONLY a definitive outcome. A refusal, a transport failure or an
        # exception must leave the base_kind unmarked so the next pass retries;
        # marking those is what made a real failure look "handled" for the TTL
        # (2026-10-28: the first sweep marked after a refused submit).
        # action_resubmit_jobs reports a bus requeue as "requeued N jobs of ...
        # (api=<code>)": leaving that unmarked re-ran the same requeue every pass
        # (2026-10-29, build:codex requeued once a minute). Only a 200/201 is a
        # requeue that happened; any other code failed and must be retried, the
        # same test the triage release path applies to this text.
        if (
            text.startswith(("resubmitted ", "no failed jobs"))
            or re.match(r"requeued \d+ jobs .*\(api=20[01]\)", text)
            or "already a replacement" in text
        ):
            STATE.mark(set_key, ttl=ORPHAN_RESUBMIT_TTL_SEC)
            for jid in requeue_marks:
                _loop_requeue_record(jid)
    if acted:
        log.info("orphan-failure sweep: %s", acted)
    if outcome_notes:
        log.info("orphan-failure sweep outcomes: %s", outcome_notes)
    if class_counts:
        log.info("orphan-failure sweep class_counts: %s", class_counts)
    return {
        "scanned": len(failed),
        "bases": len(bases),
        "acted": acted,
        "skipped": skipped,
        "outcomes": outcome_notes,
        "class_counts": class_counts,
    }


def sweep_unclaimable_queued(max_rows: int = 3) -> dict:
    """Re-dispatch a queued row that no worker can ever claim.

    2026-10-28 (orchestrator coordination on the bus): a build job pinned to
    ``eligible_hosts: ["hydra"]`` sat queued for hours. HYDRA runs no zeroclaw
    worker unit at all, so no agent could ever match it - and a queued row is
    invisible to every other sweep, which is why it looked like "the claim path
    is stalled". The claim path was fine; the eligibility was unsatisfiable.

    For each queued, unclaimed, non-parked row older than STALE_QUEUE_SEC whose
    eligible hosts contain no host with an active worker agent, submit a
    replacement with the host restriction removed (a runner is chosen by the
    claim gate), parented to the original, and mark the row so one pass cannot
    submit it twice.
    """
    code, resp = _http("GET", "/v1/jobs?status=queued&limit=200", timeout=15.0)
    if code != 200 or not resp:
        log.warning("unclaimable-queued sweep: could not list queued rows (http=%s)", code)
        return {"scanned": 0, "error": f"http={code}"}
    acode, aresp = _http("GET", "/v1/agents?status=online&limit=500", timeout=15.0)
    if acode != 200 or not aresp:
        log.warning("unclaimable-queued sweep: could not list agents (http=%s)", acode)
        return {"scanned": 0, "error": f"agents http={acode}"}
    worker_hosts = {
        str(a.get("host") or "").lower()
        for a in (aresp.get("agents") or [])
        if str(a.get("kind") or "") in _WORKER_KINDS
    }
    now = time.time()
    acted, skipped = {}, []
    for j in resp.get("jobs", []) or []:
        if len(acted) >= max(0, int(max_rows)):
            break
        res = j.get("result") or {}
        if j.get("claimed_by") or res.get("infrastructure_parked") or dlq_protected(j):
            continue
        if now - float(j.get("started_at") or now) < STALE_QUEUE_SEC:
            continue
        hosts = j.get("eligible_hosts")
        if isinstance(hosts, str):
            try:
                hosts = json.loads(hosts)
            except ValueError:
                hosts = None
        if not hosts:
            continue  # unset eligibility is claimable by anyone
        if {str(h).lower() for h in hosts} & worker_hosts:
            continue  # a live worker host can still take it
        key = "unclaimable_queued:" + str(j.get("id"))
        if STATE.last_mark(key) is not None:
            skipped.append(j.get("id"))
            continue
        payload = {
            "kind": j.get("kind"),
            "description": (j.get("description") or "")
            + "\n\nRE-DISPATCHED (doctor 2026-10-28): the original was pinned to "
            + ",".join(str(h) for h in hosts)
            + ", which runs no worker, so nothing could ever claim it. Host restriction removed.",
            "priority": j.get("priority") or 0,
            "project": j.get("project"),
            "repo": j.get("repo"),
            "head_branch": j.get("head_branch"),
            "base_branch": j.get("base_branch"),
            "eligible_kinds": j.get("eligible_kinds"),
            "max_retries": 2,
            "parent_job_id": j.get("id"),
            "idempotency_key": f"doctor-unclaimable-{j.get('id')}",
            "result": {"resubmitted_from": j.get("id"), "resubmitted_reason": "unclaimable_eligible_hosts"},
        }
        payload = {k: v for k, v in payload.items() if v not in (None, "", [])}
        code3, resp3 = _http("POST", "/v1/jobs", payload)
        if code3 in (200, 201) and isinstance(resp3, dict) and resp3.get("id"):
            acted[j.get("id")] = resp3["id"]
            STATE.mark(key, ttl=ORPHAN_RESUBMIT_TTL_SEC)
        else:
            acted[j.get("id")] = f"submit http={code3}"
    if acted:
        log.warning("unclaimable-queued sweep: %s", acted)
    return {"scanned": len(resp.get("jobs", []) or []), "acting": acted, "skipped": skipped}


def action_dispatch_codex_fix(codex_task: str | None, parent_job_id: str) -> str:
    """Submit a codex fix sub-job (doctor_core); forwards the module's globals."""
    return doctor_core.action_dispatch_codex_fix(
        codex_task, parent_job_id, http=_http, urn=_urn, dry_run=DRY_RUN, approvals=APPROVALS
    )


# ── Token-mismatch auto-fix (2026-05-27) ──
def _extract_host_from_job(job: dict, failed_jobs: list[dict]) -> str:
    """_extract_host_from_job (doctor_core); forwards the module's globals."""
    return doctor_core._extract_host_from_job(job, failed_jobs)


def _check_token_fix_rate_limit(host: str) -> bool:
    """_check_token_fix_rate_limit (doctor_core); forwards the module's globals."""
    return doctor_core._check_token_fix_rate_limit(host)


def _record_token_fix_attempt(host: str):
    """_record_token_fix_attempt (doctor_core); forwards the module's globals."""
    return doctor_core._record_token_fix_attempt(host)


def _build_token_fix_codex_task(offending_host: str) -> str:
    """_build_token_fix_codex_task (doctor_core); forwards the module's globals."""
    return doctor_core._build_token_fix_codex_task(offending_host)


def _match_known_signature(job: dict, base_kind: str, failed: list[dict]) -> dict | None:
    """_match_known_signature (doctor_core); forwards the module's globals."""
    return doctor_core._match_known_signature(job=job, base_kind=base_kind, failed=failed, urn=_urn, unsched_fn=_is_unschedulable)


# ───────────────────────── Failed-cluster scanner (self-triage) ─────────────────────────
def _base_kind(kind: str) -> str:
    return doctor_core.strip_kind_tag(kind)


def scan_for_failure_clusters() -> list[dict]:
    """Inspect /v1/jobs?status=failed; return clusters of N+ failures of same base_kind
    within CLUSTER_WINDOW_SEC, that haven't been auto-triaged within AUTO_TRIAGE_COOLDOWN.
    Returns list of {base_kind, count, sample_job_id}."""
    code, resp = _http("GET", "/v1/jobs?status=failed&limit=500", timeout=20.0)
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "failed-clusters", "http_status": code})
        raise RuntimeError("failed-clusters incomplete listing http=" + str(code))
    cutoff = time.time() - CLUSTER_WINDOW_SEC
    counts: dict[str, list[dict]] = {}
    for j in resp.get("jobs", []) or []:
        if (j.get("ended_at") or 0) < cutoff:
            continue
        # protection_violation is handled deterministically, here and now — no
        # LLM triage in the path. It must not also become a triage cluster.
        if is_protection_violation(j):
            handle_protection_violation(j)
            continue
        bk = _base_kind(j.get("kind", ""))
        if not bk or bk.startswith("triage:") or bk.startswith("doctor:"):
            continue
        # Owners who handle their own failures (DLQ_PROTECT_*) are left alone
        # here too, not only in the dead-letter sweep.
        if dlq_protected(j):
            continue
        counts.setdefault(bk, []).append(j)
    clusters = []
    for bk, jobs in counts.items():
        if len(jobs) < CLUSTER_THRESHOLD:
            continue
        # A cluster whose every failure has a known loop outcome is handled
        # deterministically by the orphan sweep; an LLM triage job for it only
        # fills the queue (events are not fetched here: result/text only).
        if loop_outcome.cluster_is_infrastructure(
            [loop_outcome.classify(j, events_fetcher=lambda _id: None) for j in jobs]
        ):
            continue
        # Durable since 2026-10-22: the cooldown lived in a module dict, so a pod
        # restart let every kind be re-triaged immediately.
        if cooldown_active(f"{KEY_COOLDOWN}:{bk}", AUTO_TRIAGE_COOLDOWN):
            continue
        # 2026-10-27: a completed triage must not be repeated for the SAME
        # failures. Only a failure that ended after the last triage re-arms it.
        newest_failure = max((j.get("ended_at") or 0) for j in jobs)
        if triaged_through(bk, newest_failure):
            continue
        # Also skip if an active triage:<bk> already exists in queued/running
        if _active_triage_exists(bk):
            continue
        clusters.append(
            {
                "base_kind": bk,
                "count": len(jobs),
                "sample_job_id": jobs[0].get("id", ""),
            }
        )
    return clusters


def _active_triage_exists(base_kind: str) -> bool:
    """True if a triage:<base_kind> job is currently queued or running."""
    for status in ("queued", "running"):
        code, resp = _http("GET", f"/v1/jobs?status={status}&limit=200", timeout=10.0)
        if code != 200 or not resp:
            continue
        target = f"triage:{base_kind}"
        for j in resp.get("jobs", []) or []:
            if (j.get("kind") or "").startswith(target):
                # Also check it includes "doctor" in eligible_kinds OR is unrestricted
                ek = j.get("eligible_kinds") or []
                if not ek or "doctor" in ek:
                    return True
    return False


def submit_auto_triage(base_kind: str, count: int, sample_job_id: str) -> str | None:
    """Submit a triage:<base_kind> job targeting eligible_kinds=['doctor']."""
    body = {
        "kind": f"triage:{base_kind}",
        "description": (
            f"HIVE AUTO-TRIAGE — {count} fails of base_kind={base_kind} in last "
            f"{int(CLUSTER_WINDOW_SEC / 3600)}h.\n"
            f"Sample failed job id: {sample_job_id}\n\n"
            f"Doctor: analyze failure pattern, diagnose root cause, dispatch fix "
            f"(codex sub-job, service restart, or resubmit) and clear the failed cluster."
        ),
        "submitter_urn": _urn,
        "priority": 90,
        "eligible_kinds": ["doctor"],
        "max_cost_tier": "B",
        "required_capabilities": ["triage"],
    }
    if DRY_RUN:
        log.info("DRY_RUN: would auto-submit triage:%s (count=%d)", base_kind, count)
        return None
    note_triage(base_kind)
    note_triage_seen(base_kind)
    if not STATE.loaded_ok or not STATE.persist_ok:
        log.warning("auto-triage refused: cooldown could not be persisted%s", _state_cause())
        return None
    code, resp = _http("POST", "/v1/jobs", body, timeout=15.0)
    if code in (200, 201) and resp:
        jid = resp.get("id", "")
        log.info("auto-triage submitted id=%s base_kind=%s count=%d", jid[:12], base_kind, count)
        return jid
    log.warning("auto-triage submit failed code=%s base_kind=%s resp=%s", code, base_kind, str(resp)[:200])
    return None


def broadcast_doctor_message(topic: str, payload: dict) -> bool:
    """Leave a message on the hive bus so other Claudes/agents can see what
    the doctor is doing. Non-blocking; failures logged but ignored.

    topic examples:
      'doctor.scan'    — completed a cluster scan
      'doctor.triage'  — taking action on a triage job
      'doctor.fix'     — dispatched a codex fix
      'doctor.resubmit' — resubmitted jobs
    """
    return doctor_core.broadcast_message(topic, payload, http=_http, urn=_urn)


# ───────────────────────── Terminal-job retention sweep ─────────────────────────
def _fetch_retention_rows() -> list[dict] | None:
    """Fetch every row the sweep may look at: the terminal statuses, ``done``
    (for ``triage:*`` work orders) and the OPEN statuses (their ``depends_on``
    and ``parent_job_id`` protect the rows they name). Returns None when ANY
    listing fails, and when an open-status listing is truncated: a missing open
    row could hide a reference, so the sweep must not run on that picture."""
    jobs: list[dict] = []
    terminal = (*retention.DEAD_STATUSES, "done")
    for status in (*terminal, *sorted(retention.PROTECTED_ACTIVE_STATUSES)):
        code, resp = _http("GET", f"/v1/jobs?status={status}&limit=1000", timeout=20.0)
        if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
            log.warning("retention sweep: listing %s failed code=%s — skipping sweep", status, code)
            return None
        rows = resp.get("jobs", []) or []
        total = resp.get("total")
        if status not in terminal and isinstance(total, int) and total > len(rows):
            log.warning("retention sweep: listing %s truncated (%d of %d) — skipping sweep", status, len(rows), total)
            return None
        jobs.extend(rows)
    return jobs


def _retention_recheck(row: dict, open_refs: set[str]) -> str | None:
    """Re-apply the protections to a candidate re-read just before the purge."""
    return retention.protection_reason(row, now=time.time(), min_age=RETENTION_MIN_AGE_S, referenced=open_refs)


def run_retention_sweep() -> dict:
    """One terminal-job retention sweep: fetch → plan → re-read → snapshot →
    purge → verify → announce.

    Protected rows (dead-letter, lane B, younger than RETENTION_MIN_AGE_S,
    referenced by an open row, active statuses, non-triage ``done``) are never
    touched. Each class (failed / cancelled / report) has its own cap. A
    snapshot is written BEFORE any deletion and a failed snapshot aborts the
    sweep (no purge without a snapshot).

    Returns the report dict — including a report when nothing was planned or
    purged. An error report with scanned=None marks an incomplete listing.
    ``RETENTION_DRY_RUN=1`` plans and reports without calling the purge
    endpoint."""
    rows = _fetch_retention_rows()
    if rows is None:
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "retention", "error": "incomplete listing"})
        return {"error": "incomplete listing", "scanned": None, "purged": 0}
    plan = retention.plan_retention_sweep(
        rows,
        dead_ttl=RETENTION_DEAD_TTL_SEC,
        triage_ttl=RETENTION_TRIAGE_TTL_SEC,
        max_failed=RETENTION_MAX_FAILED,
        max_cancelled=RETENTION_MAX_CANCELLED,
        max_report=RETENTION_MAX_REPORT,
        min_age=RETENTION_MIN_AGE_S,
    )
    purge_ids: list[str] = plan["purge_ids"]
    open_refs = retention.open_references(rows)

    # Re-read each candidate immediately before deleting: never purge a job
    # another code path may still be writing (row vanished, moved active,
    # moved to dead-letter, or is now protected for any other reason).
    to_purge: list[str] = []
    skipped = 0
    for jid in purge_ids:
        code, row = _http("GET", f"/v1/jobs/{jid}", timeout=15.0)
        if code != 200 or not isinstance(row, dict) or not row:
            skipped += 1
            continue
        why = _retention_recheck(row, open_refs)
        if why is not None:
            log.info("retention sweep: %s now protected (%s), skipped", jid, why)
            skipped += 1
            continue
        to_purge.append(jid)
    keep = set(to_purge)
    entries = [e for e in plan["entries"] if e.get("id") in keep]

    # Snapshot BEFORE delete — a failed audit write refuses the purge.
    snap_path: str | None = None
    snapshot_error: str | None = None
    if entries and not RETENTION_DRY_RUN:
        try:
            p = retention.write_retention_snapshot(retention.default_snapshot_dir(), entries)
        except Exception as exc:  # noqa: BLE001 - any audit failure refuses the purge
            p = None
            snapshot_error = f"{type(exc).__name__}: {exc}"
        if p is None:
            snapshot_error = snapshot_error or "snapshot writer returned no file"
        else:
            snap_path = str(p)
    if snapshot_error is not None:
        log.error("retention sweep: snapshot failed (%s); purge REFUSED for %d rows", snapshot_error, len(to_purge))
        broadcast_doctor_message(
            "doctor.sweep_error",
            {"sweep": "retention", "error": "snapshot failed; purge refused", "detail": snapshot_error[:300]},
        )
        return {"error": "snapshot failed", "detail": snapshot_error, "scanned": len(rows), "purged": 0}

    purged = 0
    if to_purge and not RETENTION_DRY_RUN:
        # ALL candidates go in ONE explicit-ids purge call (the plan order is
        # oldest first per class; the purge endpoint's own active guard is the
        # second line).
        code, resp = _http(
            "POST", "/v1/jobs/purge", {"ids": to_purge, "reason": "doctor-retention-sweep"}, timeout=30.0
        )
        purged = int((resp or {}).get("deleted", 0) or 0)
        if code not in (200, 201, 204):
            log.warning("retention sweep: purge failed code=%s resp=%s", code, str(resp)[:200])

    ages = [e.get("age_sec") for e in entries if isinstance(e.get("age_sec"), (int, float))]
    report = {
        "dry_run": RETENTION_DRY_RUN,
        "would_purge": len(purge_ids) if RETENTION_DRY_RUN else 0,
        "purged": 0 if RETENTION_DRY_RUN else purged,
        "skipped": skipped,
        "counts_by_reason": {},
        "classes": plan.get("classes", {}),
        "protected": plan.get("protected", {}),
        "dead_after_sweep": None,
        "invariant_satisfied": False,
        "snapshot_file": snap_path,
        "oldest_purged_sec": None,
        "newest_purged_sec": None,
    }
    for r in plan["reasons"].values():
        report["counts_by_reason"][r] = report["counts_by_reason"].get(r, 0) + 1
    report["counts_by_reason"] = {k: v for k, v in report["counts_by_reason"].items() if v}
    if ages:
        report["oldest_purged_sec"] = max(ages)
        report["newest_purged_sec"] = min(ages)

    # One summary line per class (operator brief 2026-11-07).
    mode = "dry-run" if RETENTION_DRY_RUN else "sweep"
    for klass, c in report["classes"].items():
        log.info(
            "retention %s class=%s total=%d eligible=%d cap=%d ttl=%.0fs planned=%d over_cap_after=%d",
            mode,
            klass,
            c.get("total", 0),
            c.get("eligible", 0),
            c.get("cap", 0),
            c.get("ttl", 0.0),
            c.get("purge", 0),
            c.get("over_cap_after", 0),
        )

    # Post-sweep recount on the LIVE bus (read-only, every sweep). The
    # invariant now is per class: no class is over its cap with an eligible
    # row left (protected rows may keep a class over its cap, by design).
    counts_by_status: dict[str, int] = {}
    recount = _fetch_retention_rows()
    if recount is not None:
        for j in recount:
            st = j.get("status") or "(null)"
            counts_by_status[st] = counts_by_status.get(st, 0) + 1
        report["dead_after_sweep"] = sum(1 for j in recount if j.get("status") in retention.DEAD_STATUSES)
        report["invariant_satisfied"] = all(
            c.get("over_cap_after", 0) == 0 or c.get("purge", 0) >= c.get("eligible", 0)
            for c in report["classes"].values()
        )
    report["counts_by_status"] = counts_by_status

    log.info(
        "retention sweep: %s planned=%d purged=%d skipped=%d protected=%s dead_after=%s",
        mode,
        len(purge_ids),
        report["purged"],
        skipped,
        report["protected"],
        report["dead_after_sweep"],
    )

    broadcast_doctor_message(
        "doctor.retention",
        {
            "host": AGENT_HOST,
            "dry_run": RETENTION_DRY_RUN,
            "purged": report["purged"],
            "skipped": skipped,
            "counts_by_reason": report["counts_by_reason"],
            "counts_by_status": report["counts_by_status"],
            "classes": report["classes"],
            "protected": report["protected"],
            "dead_after_sweep": report["dead_after_sweep"],
            "invariant_satisfied": report["invariant_satisfied"],
            "max_dead": RETENTION_MAX_FAILED,
            "min_age_s": RETENTION_MIN_AGE_S,
            "oldest_purged_sec": report["oldest_purged_sec"],
            "newest_purged_sec": report["newest_purged_sec"],
            "snapshot_file": snap_path,
        },
    )
    return report


def _job_result_dict(job: dict) -> dict:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.job_result_dict(job)


# ───────────────────────── protection_violation remediation ─────────────────
# (operator 2026-10-27) A worker that modified another session's checkout fails
# with failure_reason=protection_violation; the attempt delivered nothing. The
# doctor handles the row deterministically — no LLM decision in the path:
# purge the empty failed row and re-dispatch the same work excluding the
# offending host, capped by VIOLATION_MAX_RETRIES per original job id, tracked
# durably in STATE so a restart never re-purges or re-dispatches.

PROTECTION_FAILURE_REASON = "protection_violation"


def is_protection_violation(job: dict) -> bool:
    """Detection predicate, row-level, no model call.

    True when ``failure_reason == "protection_violation"`` anywhere on the row
    (top-level or in result) OR any error-ish text on the row contains the
    token. The 2026-10-27 incident row carried it both ways:
    result.failure_reason and result.error.

    Thin wrapper (2026-11-10): the predicate lives in :mod:`hive.cp.dlq_sweep`."""
    from hive.cp import dlq_sweep

    return dlq_sweep.is_protection_violation(job)


def protection_offending_path(job: dict) -> str:
    """The checkout path named in "driver modified another session's checkout: <path>", or ''."""
    res = _job_result_dict(job)
    for text in (job.get("error"), res.get("error"), res.get("stderr"), res.get("stdout"), res.get("note")):
        text = str(text or "")
        m = PROTECTION_ERROR_RE.search(text)
        if m:
            return m.group(1)
    return ""


def protection_offending_host(job: dict) -> str:
    """Map the violation to a host: the host encoded in the claimant's URN
    (urn:agent:<kind>:<host>:<session>), or ''. When the row names no claimant
    (claimed_by/submitter_urn empty or absent), the host is unparseable and the
    caller must not re-dispatch — it quarantines and flags needs_operator."""
    for urn in (job.get("claimed_by"), job.get("submitter_urn")):
        urn = str(urn or "")
        if not urn:
            continue
        m = re.search(r"urn:agent:[^:]+:([^:/]+)", urn)
        if m:
            return m.group(1).lower()
    return ""


def _host_from_registry(host: str, registry: dict | None) -> dict:
    """The live agent row that declares this host, from the registry snapshot."""
    for agent in (registry or {}).get("agents") or []:
        if str(agent.get("host") or "").lower() == host.lower():
            return agent
    return {}


def protection_violation_retried(job_id: str) -> bool:
    """Whether this original job id was already re-dispatched, durably.

    A READ. Recording is done only after a successful submit, deliberately, for
    the same reason as the DLQ seen-set: marking a job the moment it is looked
    at would hide it from every later sweep for the whole window when the
    submit failed and the work still needs a retry."""
    return STATE.seen(f"{KEY_PROTECTION}:retried:{job_id}", ttl=PROTECTION_RETRY_TTL_SEC)


def protection_violation_record_retry(job_id: str, at: float | None = None) -> None:
    """Persist that this original job id has now been re-dispatched once."""
    STATE.mark(f"{KEY_PROTECTION}:retried:{job_id}", ttl=PROTECTION_RETRY_TTL_SEC, at=at)


def _violation_retry_idempotency_key(job_id: str) -> str:
    """Stable per original job id: the bus refuses a second submit with the same
    key, so the durable marker and the bus agree on "handled once"."""
    return f"protection-violation-retry:{job_id}"


def _build_retry_spec(job: dict, offending_host: str, retry_note: str) -> dict:
    """The copy of a failed job's spec for one re-dispatch.

    Kind gets a -retry suffix; the description carries a one-line note naming the
    violation and the excluded host; repo/head_branch/base_branch/project/
    priority/eligible_kinds/preferred_models/max_cost_tier are copied. eligible_hosts
    is the original set minus the offending host — when that becomes empty, ALL
    non-offending build hosts (the fleet build lanes minus the offender), so the
    work still runs and is never pinned to a host that has already proven the
    violation. Returns {} when nothing can be copied (no kind)."""
    kind = str(job.get("kind") or "").strip()
    if not kind:
        return {}
    desc = str(job.get("description") or "").strip()
    body = {
        "kind": f"{kind}-retry",
        "description": (desc + f"\n\n[doctor re-dispatch] {retry_note}").strip(),
        "priority": job.get("priority") or 0,
        "repo": job.get("repo"),
        "head_branch": job.get("head_branch"),
        "base_branch": job.get("base_branch"),
        "project": job.get("project"),
        "eligible_kinds": list(job.get("eligible_kinds") or []),
        "preferred_models": list(job.get("preferred_models") or []),
        "max_cost_tier": job.get("max_cost_tier"),
        "idempotency_key": _violation_retry_idempotency_key(job.get("id") or ""),
    }
    hosts = [str(h) for h in (job.get("eligible_hosts") or []) if str(h).strip()]
    offenders = {offending_host.lower()}
    remaining = [h for h in hosts if h.lower() not in offenders]
    if not remaining:
        # The original set was empty, or it only named the offending host:
        # fall back to every non-offending build host in the live registry.
        remaining = [h for h in _all_build_hosts() if h not in offenders]
    body["eligible_hosts"] = remaining
    return body


def submit_job_spec(spec: dict) -> tuple[int, dict | None]:
    return doctor_core.submit_job_spec(spec, http=_http, urn=_urn)


def _all_build_hosts() -> list[str]:
    """Every host in the live registry, for the empty-eligible_hosts fallback."""
    out = set()
    code, resp = _http("GET", "/v1/agents", timeout=10.0)
    if code == 200 and resp:
        for agent in resp.get("agents", []) or []:
            h = str(agent.get("host") or "").strip().lower()
            if h:
                out.add(h)
    return sorted(out)


def _cancel_failed_job(job_id: str) -> str:
    """The fallback when the purge route refuses: mark the row cancelled."""
    code, resp = _http(
        "PATCH",
        f"/v1/jobs/{job_id}",
        {"status": "cancelled", "reason": "doctor-remediate:purge refused, fallback cancel"},
    )
    if code in (200, 201, 204):
        return f"marked cancelled {job_id[:12]} (purge refused, fallback)"
    return f"cancel FAILED {job_id[:12]} code={code} resp={str(resp)[:160]}"


def handle_protection_violation(job: dict) -> str:
    """Carry out the deterministic protection-violation remediation for one row.

    A row that DID deliver commits is left entirely alone — no purge, no
    re-dispatch (the commits are real work somebody must look at) — and is
    flagged needs_operator. Otherwise: (1) purge the empty failed row via the
    admin purge path (or mark cancelled if refused); (2) re-dispatch the same
    work once, excluding the offending host, at most VIOLATION_MAX_RETRIES
    times per original job id, tracked durably. Each step is recorded in the
    row's result/reason and the doctor.protection_violation message. No LLM
    decision anywhere in this path. Returns a one-line outcome string."""
    jid = str(job.get("id") or "")
    if not jid:
        return "no job id"
    result = _job_result_dict(job)
    commits = result.get("commits") or []
    if commits:
        # Delivered work: do not purge, do not re-dispatch. The row's commits
        # are real and somebody must look at them.
        steps = ["SKIPPED entirely: row carries commits (delivered work)"]
        reason = "protection_violation; " + "; ".join(steps)
        try:
            _http(
                "PATCH",
                f"/v1/jobs/{jid}",
                {
                    "status": job.get("status") or "failed",
                    "result": {**result, "doctor_reason": reason, "needs_operator": True},
                },
            )
        except Exception:
            log.warning("protection violation: could not annotate row %s", jid[:12])
        broadcast_doctor_message(
            "doctor.protection_violation",
            {
                "host": AGENT_HOST,
                "job_id": jid,
                "kind": job.get("kind"),
                "offending_host": protection_offending_host(job) or None,
                "offending_path": protection_offending_path(job) or None,
                "steps": steps,
                "needs_operator": True,
            },
        )
        return reason

    steps: list[str] = []
    needs_operator = False
    if not STATE.loaded_ok or not STATE.persist_ok:
        steps.append("purge REFUSED: safety state unavailable" + _state_cause())
        needs_operator = True
    else:
        path, body = doctor_gates.purge_request("dlq_remove", [jid], "doctor-protection-violation")
        code, resp = _http("POST", path, body)
        outcome = doctor_gates.purge_result("dlq_remove", resp, [jid]) if code == 200 else None
        if outcome is not None and outcome["removed"]:
            steps.append(f"purged {jid[:12]} via admin purge")
        else:
            cancel = _cancel_failed_job(jid)
            steps.append(f"purge refused code={code}; {cancel}")

    offending_host = protection_offending_host(job)
    offending_path = protection_offending_path(job)
    note = f"protection_violation on original {jid[:12]}" + (
        f" (checkout {offending_path} on {offending_host})" if offending_host else " (offending host unparseable)"
    )

    re_dispatched = False
    if offending_host:
        # The durable marker counts how many times this original job id has
        # ALREADY been re-dispatched. Re-dispatch while that count is strictly
        # below the cap, then record this attempt — so a cap of 2 permits up to
        # two re-dispatches (one per failed attempt) across restarts.
        used = 1 if protection_violation_retried(jid) else 0
        if used >= VIOLATION_MAX_RETRIES:
            steps.append(f"re-dispatch SKIPPED: {used}/{VIOLATION_MAX_RETRIES} retries already used")
            needs_operator = True
        else:
            spec = _build_retry_spec(job, offending_host, note)
            code, resp = submit_job_spec(spec)
            new_id = (resp or {}).get("id") if isinstance(resp, dict) else None
            if code in (200, 201) and new_id:
                protection_violation_record_retry(jid)
                re_dispatched = True
                steps.append(
                    f"re-dispatched {new_id[:12]} excluding host={offending_host} (retry {used + 1}/{VIOLATION_MAX_RETRIES})"
                )
            else:
                steps.append(f"re-dispatch FAILED code={code} resp={str(resp)[:160]}")
                needs_operator = True
    else:
        steps.append("re-dispatch SKIPPED: offending host unparseable")
        needs_operator = True

    reason = "protection_violation; " + "; ".join(steps)
    try:
        _http(
            "PATCH",
            f"/v1/jobs/{jid}",
            {
                "status": job.get("status") or "failed",
                "result": {**result, "doctor_reason": reason, "needs_operator": needs_operator},
            },
        )
    except Exception:
        log.warning("protection violation: could not annotate row %s", jid[:12])
    payload = {
        "host": AGENT_HOST,
        "job_id": jid,
        "kind": job.get("kind"),
        "offending_host": offending_host or None,
        "offending_path": offending_path or None,
        "steps": steps,
        "needs_operator": needs_operator,
    }
    if re_dispatched:
        payload["re_dispatched"] = True
    broadcast_doctor_message("doctor.protection_violation", payload)
    return reason


# ───────────────────────── needs-review follow-up ───────────────────────────
# (operator 2026-10-27) A needs-review row with no review performed (no
# result.review_evidence and no child review:* job) must get a review
# immediately. The sweep submits ONE read-only review job per such row,
# oldest first, capped by REVIEW_FOLLOWUP_MAX_PER_SWEEP. A row with a review
# verdict is left for a human/orchestrator. A needs-review row is NEVER
# auto-purged: if it carries commits, those are delivered work.


def review_followup_row_has_verdict(job: dict) -> bool:
    """True when a verdict exists or a review submission is already recorded.

    A submission marker prevents duplicate work; it does not prove completion.
    """
    res = _job_result_dict(job)
    if res.get("review_evidence") or res.get("verdict"):
        return True
    return bool(str(res.get("auto_review_job_id") or "").strip())


def awaiting_review_entry(job: dict) -> dict | None:
    """The row's ``result.review_state`` (review queue) block, or None.

    Operator rule 2026-10-31: a loop that finished authoring without a review
    is QUEUED work, not failed. There is no separate queue table: the review
    queue IS the needs-review listing, and ``review_state.state ==
    'awaiting_review'`` marks where a row is inside it. This helper is how the
    sweep tells "waiting for a reviewer" from "waiting for a human".
    """
    return review_queue.review_state({"result": _job_result_dict(job)})


def is_awaiting_review(job: dict) -> bool:
    """True while the review queue still owes this row a review."""
    return awaiting_review_entry(job) is not None


def _awaiting_review_state_key(job: dict) -> str:
    """Which of the dashboard buckets an awaiting_review row belongs in."""
    state = awaiting_review_entry(job) or {}
    if state.get("approved"):
        return "approved"
    if state.get("request_changes"):
        return "request_changes"
    if review_queue.is_parked(state):
        return "parked"
    if _review_queue_exhausted(state, in_flight=_review_is_in_flight(job)):
        return "exhausted"
    if review_queue.in_backoff(state):
        return "backoff"
    return "queued"


def needs_review_queue_counts(jobs: list[dict], result_key: str = "needs_review_result") -> dict:
    """Counts for the dashboard/report: queued, parked, exhausted and unreviewed rows."""
    counts = {
        "total": 0,
        "queued": 0,
        "backoff": 0,
        "parked": 0,
        "exhausted": 0,
        "rearmed": 0,
        "approved": 0,
        "request_changes": 0,
        "unreviewed": 0,
    }
    for job in jobs:
        if not isinstance(job, dict):
            continue
        counts["total"] += 1
        if is_awaiting_review(job):
            counts[_awaiting_review_state_key(job)] += 1
        else:
            counts["unreviewed"] += 1
    counts["awaiting_review"] = counts["queued"] + counts["backoff"] + counts["parked"] + counts["exhausted"]
    counts[result_key] = dict(counts)
    return counts


# The parent-id guard is pure and lives in hive.core.doctor_core.
_child_listing_parent = doctor_core.child_listing_parent


# The child-listing readers and the review-chain walker live in
# hive.core.doctor_core (the BusExecutor's read side). These wrappers keep the
# doctor's own seam: they resolve _http at call time, so every caller and every
# test monkeypatching doctor._http keeps working unchanged.
def _needs_review_child_review_jobs(job: dict) -> list[dict]:
    """Review children of this row (doctor_core)."""
    return doctor_core.needs_review_child_review_jobs(job, http=_http)


def _needs_review_child_jobs(job: dict) -> list[dict]:
    """EVERY child job of this row (doctor_core)."""
    return doctor_core.needs_review_child_jobs(job, http=_http)


def _chain_job(jid: str) -> dict | None:
    """One row for the review-chain walk (doctor_core)."""
    return doctor_core.chain_job(jid, http=_http)


#: The switch: `off` hands review submission to the cp reviewer loop when it
#: is live (operator decision 2026-11-05: "have review loop replace old path").
REVIEW_DISPATCH_ENV = doctor_core.REVIEW_DISPATCH_ENV  # moved (piece 7c-i)
#: The reviewer loop's mode is read from the bus at most this often (seconds).
REVIEWER_MODE_TTL_S = doctor_core.REVIEWER_MODE_TTL_S  # moved (piece 7c-i)
_REVIEWER_MODE_CACHE = doctor_core._REVIEWER_MODE_CACHE  # moved (piece 7c-i); shared object


def review_dispatch_enabled(env: dict | None = None) -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_dispatch_enabled(env)


def reviewer_loop_live() -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.reviewer_loop_live(http=_http)


def _review_dispatch_handed_over() -> str:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._review_dispatch_handed_over(http=_http)


def _review_child_refusal(job: dict) -> str:
    return doctor_core.review_child_refusal(job, chain=_chain_job)


def _review_author_branch(job: dict, result: dict | None = None) -> str:
    return doctor_core.review_author_branch(job, result)


def _submit_review_followup(job: dict, *, rereview_reason: str = "") -> tuple[str, dict | None, str]:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.submit_review_followup(job, rereview_reason=rereview_reason, dispatch_fn=_review_dispatch_handed_over, child_refusal_fn=_review_child_refusal, author_branch_fn=_review_author_branch, submit_fn=submit_job_spec)


def _mark_review_submitted(jid: str, now: float | None = None, head: str = "") -> None:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._mark_review_submitted(jid, now=now, head=head, state=STATE)


def _record_auto_review(job: dict, review_job_id: str, *, rereview_reason: str = "", now: float | None = None) -> None:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._record_auto_review(job, review_job_id, rereview_reason=rereview_reason, now=now, http=_http, state=STATE, broadcast_fn=broadcast_doctor_message)


def _rereview_key(job_id: str, head: str) -> str:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._rereview_key(job_id, head)


#: Every TERMINAL status a review child may hold. ``_review_child_outcome``
#: returns None for anything outside this set (the child has not finished) and
#: reads only result fields for a member of it; nothing else in the queue
#: treats a non-terminal child as settled.
_REVIEW_CHILD_TERMINAL = doctor_core.REVIEW_CHILD_TERMINAL

#: The only child statuses whose verdict the review queue reads. Any other
#: terminal status is a reviewer failure, whatever verdict it carries (the
#: guard in ``_review_child_outcome`` sits after the empty-evidence guard, so
#: a child with no proof at all is ``review_empty`` before this gate).
_REVIEW_CHILD_VERDICT_STATUSES = frozenset({"done", "needs-review"})


def _commit_shas(result: dict) -> list[str]:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._commit_shas(result)


def _final_round_had_no_reviewer(job: dict, result: dict) -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._final_round_had_no_reviewer(job, result)


def review_evidence_gap(job: dict, result: dict | None = None) -> str | None:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_evidence_gap(job, result)


def review_followup_submitted(job_id: str) -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_followup_submitted(job_id, state=STATE)


def execute_sop_decision(job: dict) -> dict:
    """Interpret the versioned decision envelope (doctor_core)."""
    return doctor_core.execute_sop_decision(
        job, http=_http, urn=_urn, state=STATE, dry_run=DRY_RUN, dlq_fn=dlq_protected,
        approvals=APPROVALS, broadcast_fn=broadcast_doctor_message,
        resubmit_fn=action_resubmit_jobs, remove_fn=remediate_dead_letter,
        retry_budget_fn=retry_budget_exhausted,
        cancel_fn=action_cancel_jobs, restart_fn=action_restart_service,
        dispatch_fn=action_dispatch_codex_fix, release_queue_fn=action_release_to_queue,
    )


def _doctor_v2_decision(job: dict, base_kind: str, failed: list[dict]) -> doctor_v2.Decision | None:
    """_doctor_v2_decision (doctor_core); forwards the module's globals."""
    return doctor_core._doctor_v2_decision(job=job, base_kind=base_kind, failed=failed, v2_mode=DOCTOR_V2_MODE, v2_rules=DOCTOR_V2_RULES, resubmits_fn=_signature_resubmits, max_fn=_max_same_signature_resubmits)


# The per-signature resubmit counter lives in hive.core.doctor_core (the
# BusExecutor internals); these names stay as the doctor's own seam and read
# the module's STATE at call time.
_same_signature_retry_key = doctor_core.same_signature_retry_key
_legacy_same_signature_retry_key = doctor_core.legacy_same_signature_retry_key


def _signature_resubmits(base_kind: str, signature: str) -> list[float]:
    """_signature_resubmits (doctor_core); forwards the module's globals."""
    return doctor_core._signature_resubmits(base_kind=base_kind, signature=signature, state=STATE)


def _record_signature_resubmit(base_kind: str, signature: str) -> None:
    """_record_signature_resubmit (doctor_core); forwards the module's globals."""
    return doctor_core._record_signature_resubmit(base_kind=base_kind, signature=signature, state=STATE)


def process_triage_job(job: dict) -> dict:
    """process_triage_job (doctor_core); forwards the module's globals."""
    return doctor_core.process_triage_job(job=job, state=STATE, protected_fn=dlq_protected, attempts_fn=loop_attempts, fetch_failed_fn=fetch_failed_jobs_for_kind, decline_fn=_handle_decline_job, v2_fn=_doctor_v2_decision, known_fn=_match_known_signature, unknown_fn=_unknown_signature_decision, unsched_fn=_is_unschedulable, classify_fn=_classify_triage_state, release_fn=apply_release, dispatch_fn=action_dispatch_codex_fix, sop_fn=execute_sop_decision, broadcast_fn=broadcast_doctor_message, resubmits_fn=_signature_resubmits, record_fn=_record_signature_resubmit, max_fn=_max_same_signature_resubmits, v2_mode=DOCTOR_V2_MODE)


# ───────────────────────── Main loop ─────────────────────────
# ───────────────────── dead-letter queue remediation ─────────────────────
# Scalar keys that never ride on a decline-resubmit JobCreate: identity,
# terminal state, and the decline evidence of the original row.
_RESUBMIT_BODY_EXCLUDES = doctor_core._RESUBMIT_BODY_EXCLUDES  # moved (piece 7c-ii-b)


def _resubmit_job_once(job: dict, fields: dict, note: str, *, drop: tuple[str, ...] = ()) -> dict:
    """_resubmit_job_once (doctor_core); forwards the module's globals."""
    return doctor_core._resubmit_job_once(job=job, fields=fields, note=note, drop=drop, resubmits_fn=_signature_resubmits, record_fn=_record_signature_resubmit, dry_run=DRY_RUN, http=_http)


def _handle_decline_job(job: dict, base_kind: str) -> dict | None:
    """_handle_decline_job (doctor_core); forwards the module's globals."""
    return doctor_core._handle_decline_job(job=job, base_kind=base_kind, state=STATE, broadcast_fn=broadcast_doctor_message, resubmit_fn=_resubmit_job_once)


def fetch_dead_letter_jobs(limit: int = 200) -> list[dict]:
    """Jobs in the terminal dead-letter queue, newest first."""
    code, resp = _http("GET", f"/v1/jobs?status=dead-letter&limit={int(limit)}", timeout=15.0)
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "fetch_dead_letter", "http_status": code})
        raise RuntimeError("fetch_dead_letter incomplete listing http=" + str(code))
    jobs = resp.get("jobs", []) or []
    jobs.sort(key=lambda j: j.get("ended_at") or 0, reverse=True)
    return jobs


def classify_dead_letter(job: dict) -> tuple[str, str]:
    """Decide remediation for one dead-letter job.

    Returns ``(decision, reason)`` with decision in {resubmit, remove, needs-review}.

    Thin wrapper (2026-11-10): the classifier lives in :mod:`hive.cp.dlq_sweep`
    (the control-plane sweep); this module's literals and seams are threaded
    through so its tests keep patching the same globals."""
    from hive.cp import dlq_sweep

    return dlq_sweep.classify(
        job,
        result=_job_result_dict(job),
        unschedulable=DLQ_UNSCHEDULABLE_PREFIXES,
        transient=DLQ_TRANSIENT_RE,
        budget_exhausted=retry_budget_exhausted,
        budget_note=_retry_budget_note,
    )


def remediate_dead_letter(job: dict, decision: str, reason: str, *, apply: bool | None = None) -> str:
    """Carry out a DLQ decision (doctor_core); forwards the module's globals."""
    return doctor_core.remediate_dead_letter(
        job, decision, reason, apply=apply, http=_http, state=STATE, dry_run=DRY_RUN,
        dlq_fn=dlq_protected, approvals=APPROVALS, broadcast_fn=broadcast_doctor_message,
        retry_budget_fn=retry_budget_exhausted, followup_fn=ensure_review_followup,
        dlq_apply=DLQ_APPLY,
    )


def handle_dead_letter_queue() -> dict:
    """Scan the dead-letter queue, classify each not-yet-seen job, and remediate
    (dry-run unless DLQ_APPLY=1). Broadcasts a doctor.dlq message per decision."""
    now = time.time()
    # The DLQ-seen set is durable since 2026-10-22: it lived in a module dict, so a
    # restart re-decided every dead-letter job the doctor had already decided. The
    # dict below is now only the pre-existing in-process mirror — `dlq_decided()`
    # answers from the store and nothing reads the mirror — so it is trimmed and
    # kept in step, not rehydrated from the store on every cycle.
    for k in [k for k, t in _dlq_seen.items() if now - t > DLQ_SEEN_TTL]:
        _dlq_seen.pop(k, None)
    jobs = fetch_dead_letter_jobs()
    summary = {"scanned": len(jobs), "resubmit": 0, "remove": 0, "needs-review": 0, "skipped_seen": 0}
    acted = 0
    # Two counters, because a cycle has two things to bound: how much it GETS DONE
    # (`acted`) and how much work it DOES (`attempts`). Counting only actions left a
    # DLQ full of refused jobs unbounded — `acted` never advanced, so one cycle
    # classified, attempted and broadcast every job in the queue, forever.
    attempts = 0
    for index, job in enumerate(jobs):
        jid = job.get("id", "")
        if not jid:
            continue
        if dlq_decided(jid, ttl=DLQ_SEEN_TTL):
            summary["skipped_seen"] += 1
            continue
        # protection_violation is a deterministic path: handled here, not by the
        # classifier. It is not recorded as a DLQ decision: it IS handled, and the
        # durable protection markers own the dedupe. (A protection-violation
        # worker never lands commits, so the row is safe to purge and the work
        # is re-dispatched once on the remaining hosts — no LLM decision.)
        if is_protection_violation(job):
            handle_protection_violation(job)
            summary["protection_violation"] = summary.get("protection_violation", 0) + 1
            continue
        if dlq_protected(job):
            # Its owner's job: REPORTED, never remediated — which is why it is not
            # recorded as decided. A protected job produces no decision, so
            # recording it would mean the owner stops hearing about it after one
            # cycle, for the whole seen window. The base commit recorded it, which
            # made "reported" mean "reported once".
            summary["protected"] = summary.get("protected", 0) + 1
            log.info(
                "dlq %s kind=%s project=%s -> left for its owner (protected)",
                jid[:12],
                job.get("kind", "?"),
                job.get("project") or "-",
            )
            continue
        if acted >= DLQ_MAX_PER_CYCLE or attempts >= DLQ_MAX_ATTEMPTS_PER_CYCLE:
            # The cap, not a decision: BREAK WITHOUT RECORDING, so the job is
            # decided on a later cycle instead of being marked decided and then
            # never reached again for the whole seen window. `deferred` counts
            # EVERY job this cycle did not reach, so the summary carries the size of
            # the backlog behind the cap rather than the fact that one was hit.
            summary["deferred"] = summary.get("deferred", 0) + (len(jobs) - index)
            break
        attempts += 1
        decision, reason = classify_dead_letter(job)
        outcome = remediate_dead_letter(job, decision, reason)
        summary[decision] = summary.get(decision, 0) + 1
        # Only a real action spends the cycle's budget. Counting refusals against
        # `DLQ_MAX_PER_CYCLE` lets twenty unapproved purges crowd out every job
        # behind them, so the cap measures progress rather than attempts.
        if not outcome.startswith("REFUSED:"):
            acted += 1
        # Recorded AFTER the work, which is the whole ordering — and NOT recorded when
        # the work was REFUSED for want of an approval. A refusal is not a decision:
        # the doctor wanted to act and was not allowed to, and the operator's
        # approval is a future event, so recording it would hide the job from every
        # later cycle for the whole seen window and the operator would approve
        # something that never came back round.
        #
        # A `DLQ_DRY_RUN` IS a decision — the doctor classified the job and chose an
        # action; DLQ_APPLY=0 is the configured behaviour, not a refusal — so it is
        # recorded, which is what stops every cycle re-deciding the same dead-letter
        # jobs when the apply switch is off.
        if not outcome.startswith("REFUSED:"):
            dlq_record_decision(jid, at=now)
        log.info("dlq %s kind=%s -> %s (%s): %s", jid[:12], job.get("kind", "?"), decision, reason, outcome)
        broadcast_doctor_message(
            "doctor.dlq",
            {
                "host": AGENT_HOST,
                "job_id": jid,
                "kind": job.get("kind"),
                "decision": decision,
                "reason": reason,
                "apply": DLQ_APPLY,
                "outcome": outcome,
            },
        )
    return summary


def _dlq_sweep_dry_run() -> bool:
    """The item-4 sweep's kill switch: DLQ_SWEEP_DRY_RUN=1 or the doctor-wide DRY_RUN."""
    return DRY_RUN or os.environ.get("DLQ_SWEEP_DRY_RUN", "0").strip().lower() in {"1", "true", "yes", "on"}


def run_dead_letter_sweep(*, dry_run: bool | None = None) -> dict:
    """One sweep over the WHOLE dead-letter queue (operator 2026-11-09 21:20Z item 4).

    Every scanned row leaves the sweep with an ACTION (reclassify -> needs-review,
    requeue, or purge -- each carrying its reason on the wire) or an explicit
    EXPLANATION (owner-protected, an approval refusal, an id-less row, or the
    recorded dry-run disposition). Nothing sits in dead-letter unexplained: the
    summary's ``unexplained`` list is the proof and is empty by construction --
    every branch below records what happened to the row.

    Differences from the per-cycle :func:`handle_dead_letter_queue` this
    replaces at the call site: no per-cycle caps (one sweep covers the queue,
    bounded by the fetch limit) and remediation APPLIES by default -- that is
    the operator order; the kill switches are ``dry_run=True`` here or
    ``DLQ_SWEEP_DRY_RUN=1`` / the doctor-wide ``DRY_RUN`` in the environment.
    The hard-delete purge still waits behind the approval gate like every
    destructive action, and its refusal is itself the row's explanation.
    """
    now = time.time()
    dry = _dlq_sweep_dry_run() if dry_run is None else bool(dry_run)
    for k in [k for k, t in _dlq_seen.items() if now - t > DLQ_SEEN_TTL]:
        _dlq_seen.pop(k, None)
    jobs = fetch_dead_letter_jobs()
    summary = {
        "scanned": len(jobs),
        "acted": 0,
        "explained": 0,
        "already_decided": 0,
        "protected": 0,
        "refused": 0,
        "malformed": 0,
        "errors": 0,
        "dry_run": dry,
        "by_decision": {},
        "acted_or_explained": 0,
        "unexplained": [],
    }

    def _broadcast(jid: str, decision: str, reason: str, outcome: str) -> None:
        broadcast_doctor_message(
            "doctor.dlq",
            {
                "host": AGENT_HOST,
                "sweep": "dead_letter_sweep",
                "job_id": jid,
                "decision": decision,
                "reason": reason,
                "apply": not dry,
                "outcome": outcome,
            },
        )

    for job in jobs:
        jid = str(job.get("id") or "")
        if not jid:
            summary["malformed"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            _broadcast("", "malformed", "dead-letter row has no id", "left in place: cannot remediate an id-less row")
            continue
        if dlq_decided(jid, ttl=DLQ_SEEN_TTL):
            # decided earlier in the window: its decision IS the explanation
            summary["already_decided"] += 1
            summary["acted_or_explained"] += 1
            continue
        if is_protection_violation(job):
            # The deterministic path (like the per-cycle handler: it is NOT
            # recorded as a DLQ decision -- the durable protection markers own
            # its dedupe). Under dry-run it is not called at all: it purges,
            # cancels and re-dispatches, which is exactly what a dry-run must
            # not do (review findings 2026-11-09).
            if dry:
                summary["explained"] += 1
                summary["acted_or_explained"] += 1
                _broadcast(
                    jid,
                    "protection_violation",
                    "deterministic protection-violation path",
                    "DLQ_DRY_RUN: would run the protection-violation handler",
                )
                continue
            try:
                outcome = handle_protection_violation(job)
            except Exception as exc:  # noqa: BLE001 - one bad row must not abort the sweep
                summary["errors"] += 1
                summary["explained"] += 1
                summary["acted_or_explained"] += 1
                _broadcast(jid, "error", f"protection handler raised {type(exc).__name__}", str(exc)[:300])
                log.warning("dlq-sweep protection %s raised %s: %s", jid[:12], type(exc).__name__, exc)
                continue
            summary["acted"] += 1
            summary["acted_or_explained"] += 1
            _broadcast(jid, "protection_violation", "deterministic protection-violation path", outcome)
            continue
        if dlq_protected(job):
            reason = f"owner-protected kind={job.get('kind') or '?'} project={job.get('project') or '-'}"
            summary["protected"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            _broadcast(jid, "protected", reason, "left for its owner; reported, never remediated")
            continue
        try:
            decision, reason = classify_dead_letter(job)
            summary["by_decision"][decision] = summary["by_decision"].get(decision, 0) + 1
            outcome = remediate_dead_letter(job, decision, reason, apply=not dry)
        except Exception as exc:  # noqa: BLE001 - one bad row must not abort the sweep
            summary["errors"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            _broadcast(jid, "error", f"remediation raised {type(exc).__name__}", str(exc)[:300])
            log.warning("dlq-sweep %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        if outcome.startswith("REFUSED:"):
            # the refusal (approval, safety state) IS the row's explanation
            summary["refused"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            _broadcast(jid, decision, reason, outcome)
            continue
        if outcome.startswith("DLQ_DRY_RUN:"):
            # a dry-run disposition is an EXPLANATION, never a decision
            # (review finding 2026-11-09): recording it would hide the row from
            # the live sweep for the whole seen window, so flipping the switch
            # after a dry-run pass would leave the queue sitting unremediated.
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            _broadcast(jid, decision, reason, outcome)
            continue
        summary["acted"] += 1
        summary["acted_or_explained"] += 1
        # recorded AFTER the work, and never for a REFUSED row (same order the
        # per-cycle handler keeps: a refusal is not a decision)
        dlq_record_decision(jid, at=now)
        _broadcast(jid, decision, reason, outcome)
        log.info("dlq-sweep %s kind=%s -> %s (%s): %s", jid[:12], job.get("kind", "?"), decision, reason, outcome)
    return summary


def fetch_needs_review_jobs(limit: int = 1000) -> list[dict]:
    """Fetch review backlog for the report-only sweep (doctor_core)."""
    return doctor_core.fetch_needs_review_jobs(limit, http=_http, broadcast_fn=broadcast_doctor_message)


def _row_result_dict(job: dict) -> dict:
    return doctor_core.row_result_dict(job)


def _is_verdict_completion_candidate(job: dict) -> bool:
    """Whether the row is a stuck codex-delivery row the verdict pass may heal.

    The row must be needs-review with ``result.failure_reason ==
    codex_delivery_failed`` (or an error that says the driver produced no
    workspace edits — the same delivery failure described from the other
    side). Read-only review rows fail this way even though their verdict is
    already present in the tail; code-kind rows that genuinely produced
    nothing are not completed here (their tail has no verdict JSON).
    """
    if (job or {}).get("status") != "needs-review" or review_followup_protected(job):
        return False
    result = _row_result_dict(job)
    failure = str(result.get("failure_reason") or "").strip()
    error = str(result.get("error") or "").strip()
    return failure == "codex_delivery_failed" or "produced no workspace edits" in error.lower()


def extract_verdict_from_tail(tail: str) -> dict | None:
    """The LAST JSON object with a ``verdict`` key in a driver tail.

    Tolerates leading prose (log lines before the JSON) and trailing noise
    (the driver's final "N tokens used" line). Parses the whole stream first,
    then walks every ``{`` with ``JSONDecoder.raw_decode`` and keeps the LAST
    object that actually carries a ``verdict`` key — not merely the last
    ``{``, which inside pretty-printed output is some nested findings object.
    Returns ``None`` when there is no such object (malformed JSON included);
    never raises.
    """
    text = str(tail or "").strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict) and "verdict" in parsed:
            return parsed
    except (TypeError, ValueError):
        pass
    decoder = json.JSONDecoder()
    last: dict | None = None
    idx = text.find("{")
    while idx != -1:
        try:
            obj, end = decoder.raw_decode(text[idx:])
        except ValueError:
            idx = text.find("{", idx + 1)
            continue
        if isinstance(obj, dict) and "verdict" in obj:
            last = obj
        idx = text.find("{", idx + max(end, 1))
    return last


def build_verdict_completion_result(job: dict, verdict_obj: dict, finished_at: float) -> dict:
    """The exact result payload for a verdict-completed ``done`` PATCH.

    ``summary`` reports the verdict's model/verdict/confidence/head;
    ``deliverable`` is the parsed JSON object itself; ``head_sha``/``commits``
    are carried ONLY when the verdict's ``head`` is a 40/64-char hex SHA; the
    other fields are fixed for a read-only review (no workspace edits by
    definition).
    """
    v = verdict_obj if isinstance(verdict_obj, dict) else {}
    head = v.get("head")
    head_sha = None
    commits: list[str] = []
    if isinstance(head, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head.lower()):
        head_sha = head.lower()
        commits = [head_sha]
    result: dict = {
        "summary": {
            "model": v.get("model"),
            "verdict": v.get("verdict"),
            "confidence": v.get("confidence"),
            "head": head,
        },
        "deliverable": verdict_obj,
        "files_changed": ["(none: read-only review)"],
        "worktree_clean": True,
        "verdict": v,
        "verdict_json": json.dumps(verdict_obj, sort_keys=True),
        "delivery_note": (
            "verdict extracted from result.tail by the doctor verdict-completion "
            "pass; the run was read-only and produced no workspace edits"
        ),
        "finished_at": finished_at,
    }
    if head_sha is not None:
        result["head_sha"] = head_sha
        result["commits"] = commits
    return result


def complete_verdict_job(job: dict, *, now: float | None = None) -> tuple[bool, str]:
    """Complete ONE stuck needs-review row whose tail already holds the verdict.

    Returns ``(completed, detail)``. ``completed`` is True when the row was
    PATCHed (or, in dry-run, was eligible and the marker recorded). Never
    purges: no parseable verdict means no action at all, and a row that already
    has ``result.verdict`` is left alone (idempotent).

    The durable completion marker (full ``VERDICT_COMPLETION_TTL``) is written
    only AFTER the bus accepted the PATCH; a failed PATCH leaves only the short
    ``VERDICT_COMPLETION_RETRY_TTL`` backoff, so a transient bus error cannot
    block recovery across restarts for the whole TTL.
    """
    jid = (job or {}).get("id", "")
    now = now if now is not None else time.time()
    if not _is_verdict_completion_candidate(job):
        return False, "not a codex_delivery_failed needs-review row"
    result = _row_result_dict(job)
    if result.get("verdict") is not None:
        # Already completed by an earlier pass (or by the worker itself):
        # the completion marker is what stops a second attempt in-process.
        return False, "already has result.verdict"
    tail = result.get("tail")
    if not isinstance(tail, str) or not tail.strip():
        return False, "no result.tail to parse"
    verdict_obj = extract_verdict_from_tail(tail)
    if not isinstance(verdict_obj, dict):
        return False, "no parseable verdict object in tail"
    claimed_by = job.get("claimed_by")
    body: dict = {
        "status": "done",
        "result": build_verdict_completion_result(job, verdict_obj, now),
    }
    if claimed_by:
        # The bus ownership check (PATCH /v1/jobs) requires claimed_by to match
        # the current claimant; an unclaimed row carries no claimed_by and is
        # completed as-is.
        body["claimed_by"] = claimed_by
    if VERDICT_COMPLETION_DRY_RUN:
        # Dry-run is a decision, not a bus outcome: the marker is still
        # recorded (matching the DLQ dry-run semantics) so the row is not
        # re-announced on every pass.
        log.info("verdict-completion DRY_RUN: would PATCH %s -> done", jid[:12])
        STATE.mark(KEY_VERDICT_COMPLETION + ":" + jid, VERDICT_COMPLETION_TTL, at=now)
        return True, "dry-run"
    code, resp = _http("PATCH", f"/v1/jobs/{jid}", body, timeout=15.0)
    if code in (200, 201, 204):
        # Durable SUCCESS marker, written only after the bus accepted the
        # completion: this is what stops a second attempt in this process and
        # any later process for the full TTL.
        STATE.mark(KEY_VERDICT_COMPLETION + ":" + jid, VERDICT_COMPLETION_TTL, at=now)
        broadcast_doctor_message(
            "doctor.verdict_completed",
            {
                "host": AGENT_HOST,
                "job_id": jid,
                "kind": job.get("kind"),
                "head_sha": body["result"].get("head_sha"),
                "verdict": (body["result"].get("verdict") or {}).get("verdict"),
            },
        )
        log.info("verdict-completed %s kind=%s", jid[:12], job.get("kind"))
        return True, f"patched {code}"
    log.warning(
        "verdict-completion PATCH %s failed code=%s resp=%s",
        jid[:12],
        code,
        str(resp)[:200],
    )
    # A failed PATCH leaves only a SHORT backoff marker under a SEPARATE key —
    # never the success marker — so the next sweep (in this process or a fresh
    # one) retries instead of skipping the row for the whole TTL.
    STATE.mark(KEY_VERDICT_COMPLETION_RETRY + ":" + jid, VERDICT_COMPLETION_RETRY_TTL, at=now)
    return False, f"patch failed code={code}"


def complete_stuck_verdict_jobs(jobs: list[dict]) -> dict:
    """One needs-review pass over the verdict-completion rows.

    A row whose durable completion marker is still live is skipped without any
    further work (idempotency across passes and across restarts). The marker
    itself is written by ``complete_verdict_job`` only after the bus accepted
    the PATCH; a failed PATCH leaves only the short retry backoff, so the next
    sweep retries. The report-only classification sweep keeps running over the
    same rows regardless.
    """
    now = time.time()
    summary = {"scanned": len(jobs or []), "completed": 0, "skipped": 0, "no_action": 0}
    for job in jobs or []:
        jid = (job or {}).get("id", "")
        if not jid:
            continue
        key = KEY_VERDICT_COMPLETION + ":" + jid
        if STATE.seen(key, ttl=VERDICT_COMPLETION_TTL):
            summary["skipped"] += 1
            continue
        # A previous attempt failed and its backoff has not lapsed: skip for
        # now, the next sweep (or a fresh process) will retry.
        if STATE.seen(KEY_VERDICT_COMPLETION_RETRY + ":" + jid, ttl=VERDICT_COMPLETION_RETRY_TTL):
            summary["skipped"] += 1
            continue
        if not _is_verdict_completion_candidate(job):
            continue
        if _row_result_dict(job).get("verdict") is not None:
            # Idempotent: already carries its verdict; one durable record keeps
            # this process from re-attempting it, no bus traffic at all.
            STATE.mark(key, VERDICT_COMPLETION_TTL, at=now)
            summary["skipped"] += 1
            continue
        completed, detail = complete_verdict_job(job, now=now)
        if completed:
            summary["completed"] += 1
        else:
            summary["no_action"] += 1
        log.info("verdict-completion %s -> %s (%s)", jid[:12], "done" if completed else "no action", detail)
    return summary


# ── needs-review evidence (docs/NEEDS_REVIEW_POLICY.md, step 1: report only) ──
# Every function here is read-only and fail-soft: an evidence source that is
# missing, slow or wrong yields "unknown", never an exception and never a write.
UNKNOWN = "unknown"
_SUPERSEDING_STATUSES = ("running", "done")


def branch_merged_into_base(job: dict) -> bool | None:
    """Whether the row's head branch is already merged into its base branch.

    True/False when the answer is certain, None when it cannot be known. The
    repo is resolved through the catalog (``resolve_remote_url``: unambiguous
    ids only, validated URL). A bare repo on a local path answers with
    ``merge-base --is-ancestor``; any other remote can only prove the trivial
    case (head sha == base sha) through ``git ls-remote``, otherwise None.
    """
    try:
        from hive.bus.domain import branch_admission as ba

        head = str(job.get("head_branch") or "")
        base = str(job.get("base_branch") or "")
        if not (ba.valid_branch_name(head) and ba.valid_branch_name(base)):
            return None
        url = ba.resolve_remote_url(job.get("repo"))
        if not url:
            return None
        env = ba._probe_env()
        if url.startswith("/"):
            proc = subprocess.run(
                ["git", f"--git-dir={url}", "merge-base", "--is-ancestor", f"refs/heads/{head}", f"refs/heads/{base}"],
                capture_output=True,
                text=True,
                env=env,
                timeout=20,
                check=False,
                shell=False,
            )
            return {0: True, 1: False}.get(proc.returncode)
        shas = {}
        for name in (head, base):
            proc = subprocess.run(
                ["git", "ls-remote", "--heads", url, f"refs/heads/{name}"],
                capture_output=True,
                text=True,
                env=env,
                timeout=20,
                check=False,
                shell=False,
            )
            line = (proc.stdout or "").split()
            if proc.returncode != 0 or len(line) < 2:
                return None
            shas[name] = line[0]
        return True if shas[head] == shas[base] else None
    except Exception:  # noqa: BLE001 - evidence is best effort
        return None


def _make_branch_jobs_fetcher():
    """A once-per-sweep lister of jobs (any status) for ``head_branch`` lookups.

    The API has no head_branch filter, so one unfiltered listing is fetched
    lazily and reused for every row. Raises on a failed fetch (the caller maps
    that to "unknown").
    """
    cache: list[list[dict]] = []

    def fetch(job: dict) -> list[dict]:
        if not cache:
            code, response = _http("GET", "/v1/jobs?limit=1000&include_result=false", timeout=15.0)
            if code != 200 or not isinstance(response, dict) or not isinstance(response.get("jobs"), list):
                raise RuntimeError(f"job listing unavailable http={code}")
            cache.append(list(response["jobs"]))
        branch = job.get("head_branch")
        return [j for j in cache[0] if j.get("head_branch") == branch]

    return fetch


def _as_float(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def needs_review_superseder(job: dict, branch_jobs: list[dict]) -> str | None:
    """Id of the newest job on the same head branch (same repo when both name
    one) created after ``job`` that is running or done; None when there is none."""
    created = _as_float(job.get("created_at"))
    if created is None:
        return None
    newer = [
        j
        for j in branch_jobs
        if j.get("id")
        and str(j.get("id")) != str(job.get("id"))
        and j.get("head_branch") == job.get("head_branch")
        and j.get("status") in _SUPERSEDING_STATUSES
        and (_as_float(j.get("created_at")) or 0.0) > created
        and not (job.get("repo") and j.get("repo") and job.get("repo") != j.get("repo"))
    ]
    if not newer:
        return None
    newer.sort(key=lambda j: ((_as_float(j.get("created_at")) or 0.0), str(j.get("id"))))
    return str(newer[-1]["id"])


def gather_needs_review_evidence(job: dict, *, merged_fn, branch_jobs_fn, state=None, now: float | None = None) -> dict:
    """Read-only evidence for one needs-review row; any field may be "unknown"."""
    state = STATE if state is None else state
    now = time.time() if now is None else now
    jid = str(job.get("id") or "")
    head = job.get("head_branch")
    evidence: dict = {"job_id": jid, "head_branch": head, "base_branch": job.get("base_branch")}
    if not head:
        evidence["merged"] = False
        evidence["superseded_by"] = None
    else:
        try:
            merged = merged_fn(job)
            evidence["merged"] = merged if isinstance(merged, bool) else UNKNOWN
        except Exception:  # noqa: BLE001
            evidence["merged"] = UNKNOWN
        try:
            evidence["superseded_by"] = needs_review_superseder(job, list(branch_jobs_fn(job)))
        except Exception:  # noqa: BLE001
            evidence["superseded_by"] = UNKNOWN
    try:
        parked_at = state.last_mark(f"loop_park:{jid}") if jid else None
    except Exception:  # noqa: BLE001
        parked_at = UNKNOWN
    if parked_at == UNKNOWN:
        evidence["doctor_parked"] = UNKNOWN
        evidence["parked_age_sec"] = UNKNOWN
    else:
        evidence["doctor_parked"] = parked_at is not None
        evidence["parked_age_sec"] = max(0.0, now - float(parked_at)) if parked_at is not None else None
    return evidence


def needs_review_suggestion(evidence: dict) -> str:
    """The suggested (never executed) action for one row's evidence."""
    if evidence.get("merged") is True:
        return "merged: safe to cancel"
    superseded_by = evidence.get("superseded_by")
    if superseded_by not in (None, UNKNOWN):
        return f"superseded by {superseded_by}: safe to cancel"
    if not evidence.get("head_branch"):
        return "needs a human: row has no head branch to check"
    gaps = [name for name in ("merged", "superseded_by") if evidence.get(name) == UNKNOWN]
    if gaps:
        return "needs a human: evidence unknown (" + ", ".join(gaps) + ")"
    reason = "not merged and not superseded"
    if evidence.get("doctor_parked") is True:
        age = evidence.get("parked_age_sec")
        reason += (
            f"; parked by the doctor {int(age // 3600)}h ago" if isinstance(age, float) else "; parked by the doctor"
        )
    return f"needs a human: {reason}"


def needs_review_evidence_fn(*, merged_fn=None, branch_jobs_fn=None):
    """Bind the evidence sources (looked up at call time, so tests can inject)."""
    merged_fn = merged_fn or branch_merged_into_base
    branch_jobs_fn = branch_jobs_fn or _make_branch_jobs_fetcher()
    now = time.time()
    return lambda job: gather_needs_review_evidence(job, merged_fn=merged_fn, branch_jobs_fn=branch_jobs_fn, now=now)


_NEEDS_REVIEW_LOGGED: dict[str, tuple] = {}


def reset_needs_review_report_state() -> None:
    """Forget what the report-only sweep already logged (tests; a restart does it too)."""
    _NEEDS_REVIEW_LOGGED.clear()


def _log_report_row_once(row: dict) -> bool:
    """Log a report-only row only when its (classification, evidence summary) changed.

    The same row used to be logged on every scan for as long as it existed. The
    first sight of a row, and every change to what the line says, still log.
    """
    jid = str(row.get("job_id") or "")
    state = (row.get("classification"), row.get("evidence_summary"))
    if _NEEDS_REVIEW_LOGGED.get(jid) == state:
        return False
    _NEEDS_REVIEW_LOGGED[jid] = state
    log.info("needs-review report-only: %s", row)
    return True


def _row_touched_at(job: dict) -> float | None:
    return doctor_core._row_touched_at(job)


def review_followup_blocker(job: dict) -> str | None:
    """Why the review follow-up will NOT act on this needs-review row (None: it will).

    Read-only and without a bus call, so it can say "stuck" without a listing per
    row: it mirrors the order of ``ensure_review_followup``. A non-None reason is
    the reason a human is needed.
    """
    if str(job.get("kind") or "").startswith("triage:"):
        return "a triage report: it needs a human, not a code review"
    if is_awaiting_review(job):
        # Queued work, not a row a human must chase: the review queue retries
        # with backoff (see review_queue_stuck_owned).
        kind = _awaiting_review_state_key(job)
        if kind == "parked":
            return "awaiting review in the review queue (parked: no cross-family reviewer)"
        if kind == "exhausted":
            return "awaiting review in the review queue (review attempts exhausted)"
        return "awaiting review in the review queue (queued for the next cross-family reviewer)"
    result = _job_result_dict(job)
    if result.get("verdict"):
        return "the row already carries a verdict"
    jid = str(job.get("id") or "")
    if STATE.seen(KEY_VERDICT_COMPLETION + ":" + jid, ttl=VERDICT_COMPLETION_TTL):
        return "verdict completion was already attempted"
    if review_followup_submitted(jid):
        return "a review was already submitted and has not produced a verdict"
    if not result.get("review_evidence"):
        if result.get("auto_review_job_id"):
            return "a review job is recorded and has not produced a verdict"
        return None
    gap = review_evidence_gap(job, result)
    if gap is None:
        return "its review evidence covers the delivered head"
    head = review_verdict.delivered_head(job, result) or ""
    if result.get("re_review_head") == head or STATE.seen(_rereview_key(jid, head), ttl=REVIEW_FOLLOWUP_TTL_SEC):
        return f"already re-reviewed for this head ({gap})"
    return None


def escalate_stuck_needs_review(jobs: list[dict], *, evidence_fn, now: float | None = None) -> list[str]:
    """ONE ``doctor.needs_review_stuck`` message per row that is stuck, until it changes.

    Stuck: needs-review, not a triage report or protected lane, untouched for more than
    ``DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS``, and the review follow-up has nothing
    to do for it. The message names the row, its classification and the reason. The
    (classification, evidence, blocker) the message was sent for is kept durably
    (``review:stuck:<id>:<state hash>``), so the next sweep, and a restarted doctor, stay quiet
    until that state changes. Protected lanes and routing signals are never
    announced. Returns the ids announced.
    """
    if NEEDS_REVIEW_ESCALATE_SECONDS <= 0:
        return []
    now = time.time() if now is None else now
    classified = {
        str(r.get("job_id")): r
        for r in doctor_v2.sweep_needs_review(
            jobs, now=now, older_than_hours=0, summarize=review_verdict.evidence_summary
        )
    }
    sent: list[str] = []
    for job in jobs:
        jid = str(job.get("id") or "")
        row = classified.get(jid)
        if not jid or row is None or review_followup_protected(job):
            continue
        if str(job.get("kind") or "").startswith("triage:"):
            continue  # a triage report is meant to wait for a human; one message each would be noise
        exhausted = False
        if is_awaiting_review(job) and not review_queue.is_resolved(awaiting_review_entry(job)):
            # Operator rule 2026-10-31: an awaiting-review row is QUEUED work for
            # the review queue (it retries with backoff), not a row a human must
            # chase -- until its attempts are spent. Then only the owner can act,
            # and the row is escalated to them once like any other stuck row.
            if review_queue_stuck_owned(job, now=now):
                # An awaiting-review row is the QUEUE's: it retries with backoff
                # and only becomes the owner's once attempts are spent (the
                # `exhausted` branch above). Announcing it here would page the
                # owner for a row the queue still owns, and it would page again
                # on every backoff window.
                continue
            exhausted = True
        touched = _row_touched_at(job)
        if touched is None or now - touched <= NEEDS_REVIEW_ESCALATE_SECONDS:
            continue
        if exhausted:
            entry = awaiting_review_entry(job) or {}
            blocker = (
                f"cross-family review attempts exhausted ({int(entry.get('attempt') or 0)} tried, "
                f"last failure {entry.get('last_failure') or 'unknown'}): waiting for the owner"
            )
        else:
            blocker = review_followup_blocker(job)
        if blocker is None:
            continue
        state = "|".join([str(row["classification"]), str(row["evidence_summary"]), blocker])
        key = f"{KEY_REVIEW}:stuck:{jid}:{hashlib.sha1(state.encode()).hexdigest()[:12]}"
        # Deduped on the REPORT's clock, not the store's: the caller stamps `now`
        # (a sweep driven by an explicit time, or a test's fake clock), and the
        # store's `seen()`/`mark(at=)` are judged against the store's own clock.
        # Those two clocks can disagree by years -- a marker stamped `at=now` in
        # the past is expired by `_is_live` on the next read, and one in the
        # future reads as "just now" forever. So the marker's VALUE is the
        # caller's `now`, written with the store's clock for liveness: the
        # comparison is always caller-clock against caller-clock.
        last = STATE.value(key)
        if isinstance(last, (int, float)) and not isinstance(last, bool) and now - last <= REVIEW_FOLLOWUP_TTL_SEC:
            continue
        if len(sent) >= NEEDS_REVIEW_ESCALATE_MAX_PER_SWEEP:
            break
        suggestion = needs_review_suggestion(evidence_fn(job))
        broadcast_doctor_message(
            "doctor.needs_review_stuck",
            {
                "host": AGENT_HOST,
                "job_id": jid,
                "kind": job.get("kind"),
                "classification": row["classification"],
                "reason": f"{suggestion}; no automatic action: {blocker}",
                "evidence_summary": row["evidence_summary"],
                "idle_seconds": int(now - touched),
            },
        )
        # Marked with the REPORT's clock: the caller stamps ``now``, so a marker
        # written with the wall clock would not dedupe the next sweep at
        # ``now + d`` and the owner would be paged on every pass.
        STATE.set_value(key, now, ttl=REVIEW_FOLLOWUP_TTL_SEC)
        sent.append(jid)
    return sent


def report_needs_review_sweep() -> dict:
    """Classify old needs-review jobs without cancelling, deleting, or retagging,
    and complete the stuck ``codex_delivery_failed`` rows whose verdict JSON is
    already in ``result.tail`` (one ``doctor.verdict_completed`` message per
    row, dry-run via ``DOCTOR_VERDICT_COMPLETION_DRY_RUN=1``)."""
    jobs = fetch_needs_review_jobs()
    # The review queue IS this listing: awaiting_review rows are advanced
    # BEFORE the report so the row it prints is the state the sweep just left
    # (submitted / parked / approved / backoff), never a stale one.
    try:
        # The sweep records each outcome on the row object it was handed, so
        # the report below reads the post-sweep state without a second fetch.
        review_queue_summary = run_review_queue_sweep(rows=jobs)
    except Exception as exc:  # noqa: BLE001 -- the report still has to run
        log.error("review queue sweep failed: %s", exc)
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "review-queue", "error": str(exc)})
        review_queue_summary = {"errors": 1}
    rows = doctor_v2.sweep_needs_review(
        jobs, older_than_hours=NEEDS_REVIEW_OLDER_HOURS, summarize=review_verdict.evidence_summary
    )
    # Step 1 of docs/NEEDS_REVIEW_POLICY.md: evidence and a suggested action per
    # row, report only. The only write below is the once-per-state stuck message
    # (escalate_stuck_needs_review), which marks STATE after it was broadcast.
    by_id = {str(j.get("id")): j for j in jobs if j.get("id")}
    rows = [dict(row) for row in rows]
    evidence_fn = needs_review_evidence_fn()
    for row in rows:
        evidence = evidence_fn(by_id.get(str(row.get("job_id")), {"id": row.get("job_id")}))
        row["evidence"] = evidence
        row["suggested_action"] = needs_review_suggestion(evidence)
    for row in rows:
        job = by_id.get(str(row.get("job_id")))
        if job is not None:
            # The review queue's view of the row (reason, next_attempt_at,
            # attempts) and "not stale while the queue still owns it".
            _gate_review_queue_stuck(row, job, None)
        _log_report_row_once(row)
        broadcast_doctor_message("doctor.needs_review", {"host": AGENT_HOST, **row})
    seen_ids = {str(r.get("job_id")) for r in rows}
    for jid in [k for k in _NEEDS_REVIEW_LOGGED if k not in seen_ids]:
        del _NEEDS_REVIEW_LOGGED[jid]  # a row that left the report is logged afresh if it returns
    verdicts = complete_stuck_verdict_jobs(jobs)
    log.info("needs-review verdict completion: %s", verdicts)
    escalated = escalate_stuck_needs_review(jobs, evidence_fn=evidence_fn)
    return {
        "scanned": len(rows),
        "rows": rows,
        "verdict_completion": verdicts,
        "escalated": escalated,
        "review_queue": review_queue_summary,
    }


def run_needs_review_sweep() -> dict:
    """One combined needs-review sweep: the report-only classification plus the
    review follow-up.

    The report half is unchanged (classify old rows, never cancel/delete/retag).
    The follow-up half submits ONE read-only review job for every row that
    has no review performed yet (no result.review_evidence and no child
    review:* job), oldest first, capped by REVIEW_FOLLOWUP_MAX_PER_SWEEP. A row
    that already has a verdict is left for a human/orchestrator, and a
    needs-review row is never auto-purged — a row with commits carries
    delivered work, and a row without commits is still reviewable."""
    report = report_needs_review_sweep()
    followup = run_review_followup_sweep()
    report["review_followup"] = followup
    # Last, on the same listing: name the scenario of every stuck row and take
    # the bounded, safe action (operator 2026-11-01, docs/TRIAGE_SCENARIOS.md).
    try:
        report["triage_scenarios"] = run_scenario_sweep()
    except NameError:
        # A name that does not resolve is a defect in this file (a missing
        # import or a forward reference), not a stuck row: swallowing it as
        # {"errors": 1} would turn a NameError into a quiet nightly "sweep
        # error" that masks the bug and repeats forever. Let it fail loudly
        # here so the suite (and the operator) sees it.
        # Deliberately NOT AttributeError/ImportError: those can also come from
        # a runtime condition (an optional dependency or a bus client changing
        # shape), and containing those is the whole point of the handler below.
        raise
    except Exception as exc:  # noqa: BLE001 -- triage never stops the sweep
        log.error("scenario sweep failed: %s", exc)
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "triage-scenarios", "error": str(exc)})
        report["triage_scenarios"] = {"errors": 1}
    # ``report["review_queue"]`` is the review-queue half (awaiting_review rows
    # advanced on this same listing); the follow-up half only sees rows the
    # queue does not own.
    return report


def run_review_followup_sweep(now: float | None = None) -> dict:
    """Submit review jobs for needs-review rows that have no review performed.

    ``now`` is the pass's clock for every durable marker it writes; the wall
    clock is the default.
    """
    now = time.time() if now is None else float(now)
    rows = fetch_needs_review_jobs(limit=1000)
    # Oldest first: the per-sweep cap must drain the longest-stuck rows first.
    rows.sort(key=lambda j: j.get("ended_at") or j.get("started_at") or j.get("last_update_at") or 0)
    summary = {"scanned": len(rows), "submitted": 0, "skipped_verdict": 0, "skipped_marker": 0, "deferred": 0}
    for job in rows:
        jid = str(job.get("id") or "")
        if not jid:
            continue
        try:
            outcome = ensure_review_followup(
                job, allow_submit=summary["submitted"] < REVIEW_FOLLOWUP_MAX_PER_SWEEP, now=now
            )
            summary[outcome] = summary.get(outcome, 0) + 1
        except Exception as exc:
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("review followup failed job=%s: %s", jid, exc)
            broadcast_doctor_message(
                "doctor.sweep_error", {"sweep": "review-followup", "job_id": jid, "error": str(exc)}
            )
    return summary


# ── Remediation sweep (the doctor FIXES rows, it does not only report) ──────


def fetch_remediable_rows(limit: int = 300) -> list[dict]:
    """The failed / needs-review / dead-letter rows the remediation sweep reads.

    A failed listing is a HARD error, not an empty list: an unreadable bus must
    never read as "nothing left to fix"."""
    rows: list[dict] = []
    for status in doctor_remediation.SCAN_STATUSES:
        code, resp = _http("GET", f"/v1/jobs?status={status}&limit={int(limit)}", timeout=20.0)
        if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
            broadcast_doctor_message(
                "doctor.sweep_error", {"sweep": "remediation", "status": status, "http_status": code}
            )
            raise RuntimeError(f"remediation listing incomplete status={status} http={code}")
        rows.extend(j for j in resp["jobs"] if isinstance(j, dict))
    return rows


def _remediate_apply_fields(jid: str, changes: dict, reason: str) -> tuple[int, Any]:
    """Write the changed fields onto the row (the audit trail rides along).

    The route takes a field repair only as part of a status move
    (``ReclassifyRequest.status`` is required), and merges it only when the row
    stays out of the queue. ``needs-review`` is the doctor's own holding state:
    the real status move that follows (requeue or hand-over) is a separate call.
    """
    body = {
        "job_ids": [jid],
        "status": "needs-review",
        "fields": {name: change.get("after") for name, change in changes.items()},
    }
    return _http("POST", "/v1/admin/jobs/reclassify", {**body, "reason": f"doctor-remediate:{reason}"}, timeout=20.0)


def _remediate_reclassify(jid: str, status: str, reason: str, override: bool, override_reason: str) -> tuple[int, Any]:
    """Move the row through the EXISTING admin reclassify path."""
    return doctor_core.remediate_reclassify(jid, status, reason, override, override_reason, http=_http)


def _remediate_escalate(job: dict, why: str) -> None:
    """Escalate a row past the attempt cap (never a verdict, never a merge) (doctor_core)."""
    doctor_core.remediate_escalate(job, why, notify=broadcast_doctor_message, host=AGENT_HOST)


def run_remediation_sweep(*, dry_run: bool | None = None, now: float | None = None) -> dict:
    """Classify and FIX the triage backlog: one thin call site for the module.

    All the decision logic lives in :mod:`hive.workers.doctor_remediation` (so
    the sibling review-adoption branch merges cleanly); this function only wires
    the doctor's bus access and safety state to it. Disabled by
    ``HIVE_DOCTOR_REMEDIATE=0``."""
    if not doctor_remediation.REMEDIATE_ENABLED:
        # The board's DIAGNOSIS is not an action: with remediation off and
        # HIVE_DOCTOR_LABELS_WHEN_DISABLED=1 the closure pass still runs -- dry,
        # one key per row -- because a row nobody owns is how the backlog rot
        # starts (cycle 150). Every other half stays refused.
        if not _closure_labels_only(enabled=False):
            return {"enabled": False, "applied": 0, "reason": "HIVE_DOCTOR_REMEDIATE=0"}
        if not STATE.loaded_ok or not STATE.persist_ok:
            raise RuntimeError("labels-only refused: durable state unavailable" + _state_cause())
        summary = {"enabled": False, "applied": 0, "reason": "labels_only", "labels_only": True}
        try:
            summary["closure"] = run_closure_sweep(obsolete={}, dry_run=True, now=now, labels_only=True)
        except Exception as exc:  # noqa: BLE001 -- one pass never stops the loop
            summary["closure"] = {"errors": 1, "error": str(exc)}
            log.error("labels-only closure failed: %s", exc)
        return summary
    # The durable store is checked BEFORE the bus is read: every guard in the
    # module is durable, so without the store a sweep would re-fix the same row
    # forever -- and a refused sweep must not have listed the board first.
    if not STATE.loaded_ok or not STATE.persist_ok:
        raise RuntimeError("remediation refused: durable state unavailable" + _state_cause())
    rows = fetch_remediable_rows()
    # 2026-11-03: an ENOSPC failure is retried only once its host has room again.
    doctor_remediation.HOST_FREE_GB = _host_free_gb_reader()
    roster = review_queue.load_roster()
    if not roster:
        # The classifier would read an empty roster as "no route serves this
        # model" and switch rows onto a route that does not exist. On a host
        # where the roster file is missing that is every row, so an unreadable
        # roster is a refused sweep, not an empty one (same rule as the store).
        raise RuntimeError("remediation refused: reviewer roster unavailable")
    summary = doctor_remediation.sweep(
        rows,
        state=STATE,
        apply_fields=_remediate_apply_fields,
        reclassify=_remediate_reclassify,
        escalate=_remediate_escalate,
        advance_review=lambda job: ensure_review_followup({**job, "status": "needs-review"}),
        # The real reviewer roster and the doctor's own route-health view: a
        # capped/down route is only visible through the probe, so leaving both
        # unset would have the sweep classify rows against a roster nobody
        # checked and switch them to a model that cannot serve them.
        roster=roster,
        health=_review_route_health(),
        dry_run=bool(DRY_RUN) or (doctor_remediation.DRY_RUN if dry_run is None else dry_run),
        now=now,
        # Only for the review_job escalation note: is the reviewed work row settled?
        job_lookup=_chain_job,
        # An unchanged row is answered with its last no_change outcome (2026-11-03 churn).
        skip=EVAL_SKIP,
        skip_extra=doctor_remediation.remediation_revision,
    )
    # The flag is read from the switch, never stamped ``True``: the sweep the
    # operator reads must say "disabled" when ``HIVE_DOCTOR_REMEDIATE`` says
    # so. It is read twice on purpose -- here, to decide whether to run the
    # merged-row half, and again once the pass is over (below), because the
    # switch can be turned off while the pass runs. A value captured once and
    # reported at the end describes a moment, not the pass.
    summary["enabled"] = bool(doctor_remediation.REMEDIATE_ENABLED)
    # The merged-row half (operator rule 2026-10-31, live 2026-11-02): a
    # delivered row whose every commit is already an ancestor of its base
    # branch was merged by the orchestrator. It spends no remediation attempt
    # (the row is finished, not broken), has its own per-sweep cap and is
    # killed by the same switch -- the guard above already returned when off,
    # and this half is skipped here too rather than trusting that guard.
    # Its own try/except: a mirror that cannot answer must not cost the
    # field-fix half its result.
    if not summary["enabled"]:
        # A normal disabled state, not an error: report it and touch nothing.
        summary["merged_settle"] = {"enabled": False, "refused": "HIVE_DOCTOR_REMEDIATE=0"}
    elif not doctor_retire.enabled("settle_merged_sweep"):
        # HCP-02: the disposition loop closes merged rows (superseded_by_merged).
        summary["merged_settle"] = {"enabled": False, "refused": doctor_retire.refusal("settle_merged_sweep")}
        doctor_status.ACTIVITY.note_skipped("settle_merged_sweep")
    else:
        try:
            summary["merged_settle"] = doctor_remediation.settle_merged_sweep(
                rows,
                state=STATE,
                apply_fields=_remediate_apply_fields,
                reclassify=_remediate_reclassify,
                mirror_probe=merged_mirror_probe(),
                default_branch=_row_settle_default,
                dry_run=bool(DRY_RUN) or (doctor_remediation.DRY_RUN if dry_run is None else dry_run),
                now=now,
                # A sibling row of the repo that moved re-decides the others at once.
                skip=EVAL_SKIP,
                skip_extra=_repo_epoch_of(rows),
            )
        except Exception as exc:  # noqa: BLE001 -- the field-fix half already ran
            summary["merged_settle"] = {"errors": 1, "error": str(exc)}
            log.error("merged settle sweep failed: %s", exc)
    # The obsolete-delivery half (operator 2026-11-02): a row whose work is
    # already in the repo's REAL target, was superseded by a merged rebase, or
    # delivered only WIP-preserve commits. Same switch, store and dry run; its
    # own cap; its own try/except so a mirror failure costs nothing else.
    if summary["enabled"]:
        try:
            # A FRESH listing: the merged settle above may already have
            # cancelled some of the rows read at the top of this sweep.
            fresh = fetch_remediable_rows()
            summary["obsolete_settle"] = doctor_remediation.settle_obsolete_sweep(
                [r for r in fresh if str(r.get("status") or "") in doctor_remediation.MERGED_SETTLE_STATUSES],
                state=STATE,
                apply_fields=_remediate_apply_fields,
                reclassify=_remediate_reclassify,
                cancel_with_fields=_remediate_cancel_with_fields,
                # Re-read before every write: the proof is about the LISTED delivery.
                job_lookup=_chain_job,
                mirror_probe=obsolete_mirror_probe(),
                dry_run=bool(DRY_RUN) or (doctor_remediation.DRY_RUN if dry_run is None else dry_run),
                now=now,
                skip=EVAL_SKIP,
                skip_extra=_repo_epoch_of(fresh),
            )
        except Exception as exc:  # noqa: BLE001 -- the other halves already ran
            summary["obsolete_settle"] = {"errors": 1, "error": str(exc)}
            log.error("obsolete settle sweep failed: %s", exc)
    # The review-driven half: request_changes -> continuation job -> re-review
    # (operator 2026-11-01). Same kill switch and store; the global DRY_RUN
    # also holds it back, because submitting a job is a write.
    try:
        # A FRESH listing: the settle halves above may have cancelled rows read
        # at the top of this sweep, and a continuation must never be started
        # for a row that is already settled (round-6 review).
        summary["continuations"] = run_continuation_sweep(
            fetch_remediable_rows(),
            roster=roster,
            dry_run=bool(DRY_RUN) or (doctor_remediation.DRY_RUN if dry_run is None else dry_run),
            now=now,
        )
    except Exception as exc:  # noqa: BLE001 -- the field-fix half already ran
        summary["continuations"] = {"errors": 1, "error": str(exc)}
        log.error("continuation sweep failed: %s", exc)
    _note_evals(summary, now=now)
    # The closure half (operator 2026-11-02): strong review on every delivered
    # row, merge_ready for the merge pass, doctor_next on every row that is not
    # moving, and the backlog SLO watchdog. Last, so it sees what the settle
    # halves left.
    labels_only = _closure_labels_only(enabled=bool(summary["enabled"]))
    if summary["enabled"] or labels_only:
        try:
            obsolete = (summary.get("obsolete_settle") or {}).get("verdicts") or {}
            summary["closure"] = run_closure_sweep(
                obsolete=obsolete,
                # labels_only NEVER acts: it forces the dry run alongside the
                # single-key write, so a switched label pass cannot dispatch.
                dry_run=bool(DRY_RUN) or (doctor_remediation.DRY_RUN if dry_run is None else dry_run) or labels_only,
                now=now,
                labels_only=labels_only,
            )
        except Exception as exc:  # noqa: BLE001 -- the other halves already ran
            summary["closure"] = {"errors": 1, "error": str(exc)}
            log.error("closure sweep failed: %s", exc)
    # RECOMPUTE, do not carry: the value read before the halves ran described
    # the state at that instant. An operator who turns the switch off while the
    # pass is in flight must see the summary say so, and the merged-row half's
    # own report must agree with it -- a half that ran under an enabled switch
    # but is read after it was killed says ``enabled: False`` with what it did.
    summary["enabled"] = bool(doctor_remediation.REMEDIATE_ENABLED)
    merged = summary.get("merged_settle")
    if isinstance(merged, dict) and not summary["enabled"]:
        merged.setdefault("ran_enabled", bool(merged.get("enabled")))
        merged["enabled"] = False
    broadcast_doctor_message("doctor.remediation", {"host": AGENT_HOST, **summary})
    return summary


# ── Idle capacity (2026-11-03): churn guard and utilisation ─────────────────

#: Process-wide: an unchanged row's last ``no_change`` answer (HIVE_DOCTOR_EVAL_SKIP).
EVAL_SKIP = doctor_core.EVAL_SKIP
#: Slot use over 15 min, evaluations skipped vs acted, why each idle slot idles.
UTILIZATION = doctor_idle.Utilization()


#: What the last closure pass could not do for want of budget (the proactive bonus signal).
_PROACTIVE_LAST: dict[str, int] = {"capped": 0, "refused": 0}


def _host_free_gb_reader():
    """``host -> srv_free_gb`` from the bus's ``/v1/hosts`` (one read per sweep, lazily)."""
    cache: dict[str, Any] = {}

    def free(host: str) -> float | None:
        if "hosts" not in cache:
            code, resp = _http("GET", "/v1/hosts", timeout=10.0)
            hosts = resp.get("hosts") if code == 200 and isinstance(resp, dict) else None
            cache["hosts"] = {
                str(h.get("host") or ""): h.get("srv_free_gb") for h in hosts or [] if isinstance(h, dict)
            }
        got = cache["hosts"].get(str(host or ""))
        return float(got) if isinstance(got, (int, float)) and not isinstance(got, bool) else None

    return free


def _repo_epoch_of(rows: list[dict]):
    epochs = doctor_idle.repo_epochs(rows)
    return lambda row: epochs.get(str(row.get("repo") or row.get("project") or ""), "")


def _children_revision(row: dict) -> str:
    """Every child of the row, (id, status, ended): a new verdict or verify result changes it (doctor_core)."""
    return doctor_core.children_revision(row, http=_http)


def _note_evals(summary: dict, *, now: float | None) -> None:
    """This sweep's evaluations (evaluated / skipped unchanged / acted) for the utilisation line."""
    counts = EVAL_SKIP.take_counts()
    halves = [summary, *(summary.get(k) for k in ("merged_settle", "obsolete_settle", "continuations"))]
    acted = sum(int(h.get(doctor_remediation.APPLIED) or 0) for h in halves if isinstance(h, dict))
    UTILIZATION.note_evals(
        evaluated=sum(c.get("evaluated", 0) for c in counts.values()),
        skipped=sum(c.get("skipped", 0) for c in counts.values()),
        acted=acted,
        now=now,
    )


# ── Closure: strong review, merge_ready, doctor_next, backlog SLO (2026-11-02) ──


def _closure_pick_factory():
    """``pick(row) -> routes`` for the strong-review closure, with ONE roster/health/load read per sweep.

    The existing cross-family pick: never the author's family (the closure
    then keeps only strong reviewers)."""
    roster = review_queue.load_roster()
    health = _review_route_health()
    load = review_queue_load_reader()

    def pick(row: dict) -> list[dict]:
        author = doctor_closure.author_of(row)
        if not author or not roster:
            return []
        lane = _review_lane(row, _row_result_dict(row), roster)
        return _pick_routes(author, row, roster, health, load, [], lane=lane)

    return pick


def _remediate_cancel_with_fields(
    jid: str,
    fields: dict,
    reason: str,
    expected: dict | None = None,
    *,
    expected_status: str | None = None,
    expected_retry_count: int | None = None,
) -> tuple[int, Any]:
    """Cancel a row and merge ``fields`` into its result in ONE admin reclassify (doctor_core)."""
    return doctor_core.remediate_cancel_with_fields(
        jid,
        fields,
        reason,
        expected,
        expected_status=expected_status,
        expected_retry_count=expected_retry_count,
        http=_http,
    )


def _closure_submit(row: dict, route: dict, attempt: int) -> str:
    return doctor_core.closure_submit(row, route, attempt, submit=_review_queue_submit)


def _patch_row_result(row: dict, updates: dict) -> bool:
    """Merge ``updates`` into a needs-review row's result (same PATCH as ``_patch_review_state``).

    Only a ``needs-review`` row is written: a PATCH of a terminal row stamps a
    new ``ended_at``, and the closure never moves a row's status."""
    return doctor_core.patch_row_result(row, updates, http=_http, chain=_chain_job, notify=broadcast_doctor_message)


def fetch_triage_rows(limit: int = 1000) -> tuple[list[dict], int]:
    """The failed + needs-review rows for the closure, and the bus's TOTAL count.

    The bus has no offset paging; the closure reads up to the bus maximum per
    status and the backlog size is taken from ``total``, so a board larger than
    one page still alarms (round-5 review)."""
    rows: list[dict] = []
    total = 0
    for status in ("failed", "needs-review"):
        code, resp = _http("GET", f"/v1/jobs?status={status}&limit={int(limit)}", timeout=30.0)
        if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
            raise RuntimeError(f"closure listing incomplete status={status} http={code}")
        page = [j for j in resp["jobs"] if isinstance(j, dict)]
        rows.extend(page)
        reported = resp.get("total")
        total += int(reported) if isinstance(reported, int) and reported >= len(page) else len(page)
        if isinstance(reported, int) and reported > len(page):
            log.warning("closure: %s listing truncated (%d of %d rows)", status, len(page), reported)
    return rows, total


def _list_agents() -> list[dict]:
    code, resp = _http("GET", "/v1/agents?include_offline=true", timeout=10.0)
    if code != 200:
        raise RuntimeError(f"agent listing failed http={code}")
    agents = resp.get("agents") if isinstance(resp, dict) else resp
    return [a for a in agents or [] if isinstance(a, dict)]


def _list_all_jobs(limit: int = 1000, *, timeout: float = 30.0) -> list[dict]:
    """Every row the bus lists (all statuses): the sibling search of round 2."""
    code, resp = _http("GET", f"/v1/jobs?limit={int(limit)}", timeout=float(timeout))
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        raise RuntimeError(f"job listing failed http={code}")
    jobs = [j for j in resp["jobs"] if isinstance(j, dict)]
    total = resp.get("total")
    if isinstance(total, int) and total > len(resp["jobs"]):
        # Codex round 2: a truncated board can hide the sibling already redoing
        # the task; a sibling decision on it would open a duplicate. Fail closed.
        raise RuntimeError(f"job listing truncated ({len(resp['jobs'])} of {total}); no sibling decision")
    return jobs


def _advance_facts(row: dict) -> dict:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._advance_facts(row, git_base=GIT_BASE, git_cache_root=GIT_CACHE_ROOT)


def _autonomy_mirror(row: dict) -> str | None:
    """The read-only mirror for a round-2 decision, target refreshed (once per interval).

    A never-pushed head is not on the git host, so the mirror is asked for a
    commit that is: the pushed part of the branch, else the row's base."""
    if not GIT_BASE or not GIT_CACHE_ROOT:
        return None
    res = _row_result_dict(row)
    tip = doctor_remediation.delivered_head(row)
    if doctor_closure.not_pushed(row):
        tip = str(res.get("remote_sha") or res.get("base_sha") or "").strip().lower()
    if not doctor_head_match.is_full_sha(tip):
        return None
    return doctor_head_match.mirror_checkout(
        str(row.get("repo") or row.get("project") or ""),
        tip,
        None,
        base=GIT_BASE,
        cache_root=GIT_CACHE_ROOT,
        refresh=True,
    )


def _autonomy_factory(rows: list[dict], *, dry_run: bool, now: float | None, budget: Any = None):
    """``autonomy(row)`` for :func:`doctor_closure.closure_sweep`: one budget and listing per sweep."""
    budget = budget if budget is not None else doctor_autonomy.Budget(doctor_autonomy.MAX_PER_SWEEP)
    open_heads = {str(r.get("head_branch") or "") for r in rows if r.get("head_branch")}
    cache: dict[str, list[dict]] = {}

    def all_rows() -> list[dict]:
        if "rows" not in cache:
            cache["rows"] = _list_all_jobs()
        return cache["rows"]

    def autonomy(row: dict) -> dict | None:
        return doctor_autonomy.decide(
            row,
            state=STATE,
            mirror=_autonomy_mirror,
            all_rows=all_rows,
            job_lookup=_chain_job,
            submit=submit_job_spec,
            cancel=_remediate_cancel_with_fields,
            open_heads=open_heads - {str(row.get("head_branch") or "")},
            budget=budget,
            now=time.time() if now is None else float(now),
            dry_run=dry_run,
        )

    return autonomy


#: Doctor-owned strong reviews (operator 2026-11-02). ``0`` keeps the Hive review-job path.
DOCTOR_OWNED_REVIEW = os.environ.get("HIVE_DOCTOR_OWNED_REVIEW", "1").strip().lower() not in ("0", "false", "no", "off")
_DOCTOR_REVIEWER: doctor_review.DoctorReviewer | None = None


def _review_routes(row: dict) -> list[dict]:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_routes(row)


def _review_target(row: dict) -> str:
    """The branch the delivered head is reviewed against (the merge_ready target rule)."""
    base = str(row.get("base_branch") or "").strip()
    return (
        base
        if base and not doctor_remediation.is_work_branch(base)
        else (doctor_remediation.integration_target(row) or base)
    )


def _review_mirror(row: dict, head: str) -> str | None:
    if not GIT_BASE or not GIT_CACHE_ROOT:
        return None
    return doctor_head_match.mirror_checkout(
        str(row.get("repo") or row.get("project") or ""),
        head,
        None,
        base=GIT_BASE,
        cache_root=GIT_CACHE_ROOT,
        refresh=True,
    )


def doctor_reviewer() -> doctor_review.DoctorReviewer | None:
    """The process-wide doctor-owned reviewer, or None when switched off."""
    global _DOCTOR_REVIEWER
    if not DOCTOR_OWNED_REVIEW:
        return None
    if _DOCTOR_REVIEWER is None or _DOCTOR_REVIEWER.state is not STATE:
        _DOCTOR_REVIEWER = doctor_review.DoctorReviewer(
            routes=_review_routes,
            state=STATE,
            breakers=route_breakers(),
            mirror=_review_mirror,
            target_of=_review_target,
            on_complete=record_direct_completion,
        )
    return _DOCTOR_REVIEWER


def record_direct_completion(row_id: str, ticket_id: str) -> bool:
    """Record a FINISHED doctor-owned review on its row now, not on the next sweep.

    Runs on the review's own worker thread. The row is read FRESH and folded
    with the closure's own rule (:func:`doctor_closure.absorb_direct`: the
    verdict counts only for the head it was asked for AND the head the row
    still delivers), then written with the closure's compare-and-set PATCH
    (re-read, ``expected_result_fields``): a concurrent sweep or a second
    completion can never double-record or lose an update -- one write wins,
    the other is refused and re-decided. ``True``: nothing is left to record
    for this ticket; ``False``: retry (the next sweep drains it)."""
    direct = _DOCTOR_REVIEWER
    if direct is None or direct.closing or DRY_RUN or doctor_remediation.DRY_RUN:
        return False
    try:
        row = _chain_job(row_id)
    except Exception as exc:  # noqa: BLE001 -- unreadable: retried by the next sweep's drain
        log.info("doctor.review completion: re-read of %s failed: %s", row_id[:12], exc)
        return False
    if not isinstance(row, dict) or str(row.get("status") or "") != "needs-review":
        return True  # the row left needs-review: there is nothing to record on it
    sr = doctor_closure.review_state_of(row).get(doctor_closure.STRONG_REVIEW_KEY)
    if not isinstance(sr, dict) or str(sr.get("job_id") or "") != ticket_id:
        # Not (yet) the row's pending review: the sweep that enqueued it has not
        # written it, or a newer one replaced it. The closure absorbs it then.
        return True
    absorbed = doctor_closure.absorb_direct(row, direct, now=time.time())
    if absorbed is None:
        return True
    return _patch_row_result(row, {"review_state": absorbed})


def _author_gap_descends(row: dict, old: str, new: str) -> bool | None:
    """Whether ``old`` is an ancestor of ``new`` in the row's repo (read-only mirror); None = unknown.

    A proven answer is cached for the process (commits never change ancestry)."""
    return doctor_core.author_gap_descends(row, old, new, git_base=GIT_BASE, cache_root=GIT_CACHE_ROOT)


def _author_gap_routing() -> dict:
    """This sweep's routing facts: MiniMax Token Plan state, DeepSeek peak, the Codex gate."""
    return doctor_core.author_gap_routing()


def _author_gap_seams() -> dict:
    """The author-gap Runner's collaborators, read from this module's own globals
    at call time: every monkeypatch seam on the doctor's names survives (the
    shared core's hive.cp.author_gap.wire default set is doctor_core's)."""
    from hive.workers import doctor_remediation as dr
    from hive.workers import doctor_review

    return {
        "state": STATE,
        "children": _needs_review_child_jobs,
        "reviews": lambda row: [*_needs_review_child_review_jobs(row), *doctor_review.virtual_children(row)],
        "descends": _author_gap_descends,
        "job_lookup": _chain_job,
        "patch_result": _patch_row_result,
        "submit": submit_job_spec,
        "cancel": _remediate_cancel_with_fields,
        "reclassify": _remediate_reclassify,
        "routing": _author_gap_routing,
        "grind_gave_up": lambda row: dr._marked_within(
            STATE,
            dr.continuation_escalation_key(str(row.get("id") or "")),
            dr.ESCALATE_TTL_SEC,
            time.time(),
        ),
    }


def _continuation_seams() -> dict:
    """The continuation settle's collaborators, read from this module's own globals
    at call time: every monkeypatch seam on the doctor's names survives (the
    shared core's hive.cp.continuation_sweep.wire default set is doctor_core's)."""
    from hive.workers import doctor_remediation as dr  # noqa: F401  # GateProvider lives in the sweep's wire
    from hive.workers import doctor_review

    return {
        "state": STATE,
        "children": lambda row: [*_needs_review_child_review_jobs(row), *doctor_review.virtual_children(row)],
        # Deferred lookup: the captured callable must hit a later
        # ``doctor._verify_head_probe_for`` monkeypatch at CALL time
        # (the old wire closure did exactly this).
        "head_probe_for_row": lambda job: _verify_head_probe_for(job),
        "submit": submit_job_spec,
        "escalate": _remediate_escalate,
        "head_is_verdict_only": _continuation_verdict_only,
        "job_lookup": _chain_job,
        "add_followup": submit_job_spec,
        "integrity": integrity_on_mirror,
        "request_verify": submit_job_spec,
        "mark_mergeable": record_green_mergeable,
        "skip": EVAL_SKIP,
        "skip_extra": _children_revision,
    }


def _author_gap_runner(*, dry_run: bool, now: float | None) -> doctor_author_gap.Runner | None:
    """Thin seam over :func:`hive.cp.author_gap.wire` (the factory moved, 2026-11-10).

    The Runner and the valve release at construction live in the control-plane
    loop now; this wrapper keeps the doctor's tick (and the closure sweep's
    ``author_gap=`` seam) calling the same factory with the doctor's OWN
    collaborators (``_author_gap_seams``).
    """
    from hive.cp import author_gap as author_gap_cp

    return author_gap_cp.wire(now=now, dry_run=dry_run, seams=_author_gap_seams())


def _request_host_maintenance(host: str, body: dict) -> tuple[int, dict | None]:
    """Ask a host's Hive workers to reap and/or drain (``POST /v1/admin/hosts/{host}/maintenance``)."""
    return _http("POST", f"/v1/admin/hosts/{urllib.parse.quote(str(host), safe='')}/maintenance", body, timeout=15.0)


def run_disk_pass(*, dry_run: bool = False, now: float | None = None) -> dict:
    """Wire :mod:`doctor_disk` to the bus: heartbeats in, reap/drain requests and decisions out."""
    try:
        agents = _list_agents()
    except Exception as exc:  # noqa: BLE001 -- no listing, no evidence: nothing to act on
        return {"refused": f"agent listing failed: {exc}"}
    return doctor_disk.DiskPass(
        state=STATE,
        request=_request_host_maintenance,
        publish=broadcast_doctor_message,
        now=now,
        dry_run=bool(dry_run) or doctor_proactive.DRY_RUN,
    ).run(agents)


def _fetch_text(url: str) -> str:
    import urllib.request

    with urllib.request.urlopen(url, timeout=3.0) as resp:  # noqa: S310 -- configured fleet metrics URL
        return resp.read().decode("utf-8", "replace")


def refresh_model_load() -> None:
    """Running jobs per model, read from the bus (one cheap listing a sweep); a failure keeps the last reading."""
    code, resp = _http("GET", "/v1/jobs?status=claimed&limit=500", timeout=15.0)
    if code != 200 or not resp:
        return
    counts: dict[str, int] = {}
    for job in resp.get("jobs") or []:
        model = str(job.get("claimed_model") or "")
        if model and model != "none":
            counts[model] = counts.get(model, 0) + 1
    doctor_elastic.set_model_load(counts)
    doctor_elastic.refresh_backends(_fetch_text)


def _closure_labels_only(*, enabled: bool) -> bool:
    """Whether this pass runs the closure ONLY to write next-step labels.

    Cycle 150's question -- with remediation off, does the doctor still owe the
    board its diagnosis? -- is implemented INERT: off unless
    ``HIVE_DOCTOR_LABELS_WHEN_DISABLED`` is set, and only while remediation is
    off (an enabled doctor already labels every row on its live pass)."""
    return (not enabled) and doctor_closure.labels_when_disabled()


def run_closure_sweep(
    *,
    obsolete: dict | None = None,
    dry_run: bool = False,
    now: float | None = None,
    labels_only: bool = False,
) -> dict:
    """Wire :mod:`doctor_closure` to the bus: settle finished reports, then close every row.

    Reads the board AFTER the settle halves ran, so a row they just cancelled
    is not given a doctor_next. Same kill switch and durable store."""
    if not STATE.loaded_ok or not STATE.persist_ok:
        raise RuntimeError("closure refused: durable state unavailable" + _state_cause())
    direct = doctor_reviewer()
    if direct is not None and not dry_run:
        # Verdicts that finished since the last sweep and could not be written
        # at once (a lost compare-and-set, an unreadable row) are recorded first.
        direct.drain()
    rows, _total = fetch_triage_rows()
    refresh_model_load()
    reports = doctor_closure.settle_reports(
        rows,
        state=STATE,
        reclassify=_remediate_reclassify,
        # A verify row is settled with ONE compare-and-set on the result it was read from.
        cancel_with_fields=_remediate_cancel_with_fields,
        job_lookup=_chain_job,
        now=time.time() if now is None else now,
        dry_run=dry_run,
    )
    if reports.get("settled"):
        rows, _total = fetch_triage_rows()
    # Proactive capacity (2026-11-03): idle slots may take bounded extra work.
    proactive = doctor_proactive.Proactive(
        state=STATE,
        request_verify=submit_job_spec,
        publish=broadcast_doctor_message,
        now=now,
        dry_run=bool(dry_run) or doctor_proactive.DRY_RUN,
    )
    gap_runner = _author_gap_runner(dry_run=dry_run, now=now)
    free_reviews = doctor_review.max_concurrent() - direct.in_flight() if direct is not None else 0
    fixes_open = int(gap_runner.valve().get("open") or 0) if gap_runner is not None else doctor_author_gap.MAX_OPEN
    free_fixes = max(0, doctor_author_gap.MAX_OPEN - fixes_open)
    review_bonus = (
        proactive.review_bonus(
            free_slots=free_reviews,
            capped_last_sweep=_PROACTIVE_LAST["capped"],
            spend_ok=direct.spent_today() < direct.daily_budget(),
        )
        if direct is not None
        else 0
    )
    budget = doctor_proactive.CountingBudget(
        doctor_autonomy.MAX_PER_SWEEP
        + proactive.refresh_bonus(free_slots=free_fixes, refused_last_sweep=_PROACTIVE_LAST["refused"])
    )
    summary = doctor_closure.closure_sweep(
        rows,
        state=STATE,
        direct=direct,
        max_per_sweep=doctor_closure.CLOSURE_MAX_PER_SWEEP + review_bonus,
        children=_needs_review_child_jobs,
        pick=_closure_pick_factory(),
        submit=_closure_submit,
        patch_result=_patch_row_result,
        publish=broadcast_doctor_message,
        agents=_list_agents,
        obsolete=obsolete,
        head_is_verdict_only=_continuation_verdict_only,
        now=now,
        dry_run=dry_run,
        # Labels-only: the pass diagnoses and never acts (see doctor_closure).
        labels_only=labels_only,
        backlog_total=_total,
        # The grind's fixers, and the author-gap fixers, never approve their own commit.
        fixers=lambda row: [
            *list(doctor_remediation.grind_state(row, STATE).get("fixers") or []),
            *doctor_author_gap.fixer_models(STATE, str(row.get("id") or "")),
        ],
        # Round 2: stale-base and never-pushed heads get a continuation, not a review.
        autonomy=_autonomy_factory(rows, dry_run=dry_run, now=now, budget=budget),
        advance=_advance_facts,
        # 2026-11-02: no row waits on an author nobody runs (adopt a delivered
        # fix, dispatch a doctor fix, split_required, the age rule).
        author_gap=gap_runner,
        utilization=UTILIZATION,
    )
    summary["reports"] = reports
    _PROACTIVE_LAST["capped"] = int((summary.get("outcomes") or {}).get("strong_review_capped") or 0)
    _PROACTIVE_LAST["refused"] = budget.refused
    try:
        idle = free_reviews > 0 or free_fixes > 0
        summary["proactive"] = proactive.verify(rows, idle=idle)
    except Exception as exc:  # noqa: BLE001 -- proactive work never fails the closure
        log.warning("proactive: verify pass failed: %s", exc)
    try:
        # Proactive disk reaping (2026-11-03): uses no review/fix slot, bounded
        # by its own per-host interval and per-sweep cap (hive/workers/doctor_disk.py).
        summary["disk"] = run_disk_pass(dry_run=dry_run, now=now)
    except Exception as exc:  # noqa: BLE001 -- the disk pass never fails the closure
        log.warning("doctor.disk: pass failed: %s", exc)
    if direct is not None:
        # Every configured strong route whose conformance record is due is
        # probed, whether or not a row planned it this sweep (live 2026-11-03:
        # xai-direct had a key for 1.5 h and was never probed).
        try:
            started = direct.probe_sweep(dry_run=dry_run)
            if started:
                summary["probes_started"] = started
                log.info("doctor.review probe sweep started: %s", ",".join(started))
        except Exception as exc:  # noqa: BLE001 -- a probe sweep never fails the closure
            log.warning("doctor.review probe sweep failed: %s", exc)
    log.info("doctor stats: %s last_sweep=%ss", summary.get("stats_line"), WATCHDOG.last_seconds)
    return summary


def integrity_on_mirror(repo: str, *, base: str, head: str, **_kw: Any) -> dict:
    """Run the test-integrity guard on the read-only git mirror of ``repo`` (doctor_core)."""
    return doctor_core.integrity_on_mirror(
        repo, base=base, head=head, git_base=GIT_BASE, cache_root=GIT_CACHE_ROOT, **_kw
    )


def _continuation_verdict_only(row: dict, child: dict, tip: str, reviewed: str) -> bool:
    """Whether ``reviewed`` is a verdict-only descendant of ``tip``, proven on disk (doctor_core)."""
    return doctor_core.continuation_verdict_only(row, child, tip, reviewed, classify=classify_review_head)


def run_continuation_sweep(
    rows: list[dict], *, roster: list[dict] | None = None, dry_run: bool = False, now: float | None = None
) -> dict:
    """Settle completed fix rounds; the wiring lives in the control plane.

    Thin wrapper over :func:`hive.cp.continuation_sweep.run` (the wiring and
    the sweep moved there with the loop port, 2026-11-10), passing THIS
    module's own collaborator set (:func:`_continuation_seams`, resolved at
    call time -- every monkeypatch seam on these names survives). Children are
    this row's ``review:`` jobs; the continuation is submitted as the doctor;
    the escalation is the remediation one (``doctor.needs_review_stuck``).
    Refused, before any read, when the durable store is not durable: this pass
    CREATES jobs, and every guard on it is a durable record."""
    from hive.cp import continuation_sweep

    return continuation_sweep.run(
        rows, roster=roster, dry_run=dry_run, now=now, seams=_continuation_seams()
    )


def record_green_mergeable(row: dict, green: dict) -> bool:
    """Record a GREEN row ``approved_mergeable`` for the merge pass; never merge (doctor_core)."""
    return doctor_core.record_green_mergeable(
        row, green, patch_state=_patch_review_state, notify=broadcast_doctor_message, host=AGENT_HOST
    )


def review_followup_protected(job: dict) -> bool:
    return doctor_core.review_followup_protected(job, lane_b_row_fn=lane_b_row, dlq_protected_fn=dlq_protected, review_is_never_act_fn=decline_paths.review_is_never_act)


# ── lane B / RiskyEats: never the doctor's rows to review (2026-10-31) ──────
# The operator's lane-B work (RiskyEats, and the test/ refactor/ fix/ docs/
# perf/ ops/ feat/ branch families) has its own owner, as do two owner-wait
# chains whose jobs the operator is holding. The review queue must not adopt,
# submit for, or touch them: their verdict is the owner's.
LANE_B_JOB_ID_PREFIXES = decline_paths.LANE_B_JOB_ID_PREFIXES
LANE_B_BRANCH_PREFIXES = decline_paths.LANE_B_BRANCH_PREFIXES
LANE_B_PROJECTS = decline_paths.LANE_B_PROJECTS

# ONE definition, shared with the bus's review dispatch (audit F5): both callers
# must agree on what lane B is, or the one that disagrees touches the owner's
# rows. The vocabulary lives in the stdlib-only sibling the bus can import.
lane_b_row = decline_paths.lane_b_row


def _kind_is_verify(job: dict) -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._kind_is_verify(job)


def _settled_without_verdict(children, result: dict) -> bool:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._settled_without_verdict(children, result)


def _adopt_advanced_head(job: dict, result: dict) -> str:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core._adopt_advanced_head(job, result, http=_http, dry_run=DRY_RUN, advance_facts_fn=_advance_facts)


def ensure_review_followup(job: dict, *, allow_submit: bool = True, now: float | None = None) -> str:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.ensure_review_followup(job, allow_submit=allow_submit, now=now, dry_run=DRY_RUN, state=STATE, http=_http, needs_review_jobs_fn=_needs_review_child_review_jobs, child_refusal_fn=_review_child_refusal, dispatch_fn=_review_dispatch_handed_over, submit_fn=_submit_review_followup, broadcast_fn=broadcast_doctor_message, protect_fn=review_followup_protected, advance_facts_fn=_advance_facts)


# ── review queue inside the triage queue (operator 2026-10-31) ─────────────
# The review queue IS the triage queue: the Hive job rows in needs-review this
# sweep already reads. A row whose loop authored work but got no reviewer (the
# endpoint was busy, timed out, answered prose, or returned 503) is a
# needs-review row carrying result.review_state.state='awaiting_review' -- the
# worker puts it there instead of failing it. This sweep consumes those rows:
# it picks a CROSS-FAMILY reviewer from hive/core/reviewer-roster.json for the
# author's family, submits ONE read-only review job naming that reviewer,
# records the attempt on the same row, and on a structured APPROVE hands the
# row to the merge path, on request_changes back to the author path, and on a
# reviewer failure schedules the next attempt with exponential backoff bounded
# by a per-route concurrency cap. A row with no cross-family reviewer available
# stays awaiting_review (parked): never self-reviewed, never failed.

# ── route health ─────────────────────────────────────────────────────────────
# ``REVIEW_QUEUE_ROUTE_HEALTH`` is the doctor's view of each reviewer route by
# roster route id (``{"cerberus-reviewer": False}``): a route a HOST has marked
# down (or that failed its last probe) must not receive more work. It is
# process state the doctor's health loop fills; an UNLISTED route is unknown,
# not down -- a provider route has no local probe and rate limits are "busy",
# which the load/concurrency cap already models. Rows are matched on the route
# id, the model id and every role id the route serves.
#
# ``HIVE_REVIEW_ROUTE_UNHEALTHY`` (2026-11-05) is the operator's lever: a
# comma-separated list of route / model / role ids the review queue must not
# pick, read once at import. It exists because NOTHING in production wrote this
# map -- ``_review_route_health()`` therefore answered "healthy" for every route
# and the queue kept picking one whose provider had nothing left to give (live
# 2026-11-05: 13 rows cycling ``review_empty`` with MiniMax-M3 among the tried
# routes, while the operator's own rule said MiniMax was exhausted until
# 2026-11-06T00:01Z). A ledger-driven map (``hive/cp/routes.py`` burned/
# saturated windows) is the real fix; this is the lever that works today.
REVIEW_ROUTE_UNHEALTHY_ENV = doctor_core.REVIEW_ROUTE_UNHEALTHY_ENV  # moved (piece 7c-i)


def _review_route_health_from_env(value: str | None = None) -> dict:
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_route_health_from_env(value)


REVIEW_QUEUE_ROUTE_HEALTH: dict = doctor_core.REVIEW_QUEUE_ROUTE_HEALTH  # moved (piece 7c-i); shared object
# Override for the per-route load reader (a callable returning one); None uses
# the cached 30 s llama-server ``/slots`` / vLLM metrics probe over the roster.
REVIEW_QUEUE_ROUTE_LOAD = None
# Codex (operator 2026-10-31): the plan-usage probe the roster's quota guard
# reads. None means "no readable share", which the gate treats as fail-closed
# (``codex_usage_unknown``); a host with a probe overrides it with a callable
# returning ``{"remaining_pct": float}``. The doctor NEVER logs in, refreshes or
# reads the OAuth token for this: PYTHIA holds the master token and the confined
# codex worker spends it.
CODEX_REVIEW_USAGE = None


def _codex_worker_online() -> bool | None:
    """Whether a ``codex``-kind worker is online (``None``: the bus cannot say)."""
    kinds = _online_worker_kinds()
    if kinds is None:
        # Bus unreachable: not "offline", just unknown. The gate fails closed
        # either way, but the reason it reports must be the true one.
        return None
    return review_queue.CODEX_WORKER_KIND in kinds


def review_queue_codex_gate() -> dict:
    """The doctor's Codex gate: config switch + online worker + usage guard."""
    return review_queue.codex_gate(
        worker_online=_codex_worker_online(),
        usage=CODEX_REVIEW_USAGE,
    )


def _review_lane(job: dict, result: dict, roster: list[dict]) -> str:
    """The row's review lane: hard for architecture/security-sensitive work."""
    paths = result.get("files_changed") if isinstance(result.get("files_changed"), list) else []
    return review_queue.review_lane(
        repo=job.get("repo"),
        paths=[str(p) for p in paths if str(p).strip()],
        kind=str(job.get("kind") or ""),
    )


# ── adopting legacy rows (operator 2026-10-31) ──────────────────────────────
# The deployed worker line does not write ``result.review_state``, so every one
# of its needs-review rows was invisible to the queue above (production logged
# ``scanned=0 submitted=0`` while thirteen rows sat unapproved). With this
# switch ON (the default, operator 2026-10-31) the sweep ADOPTS such a row --
# builds its review_state from the row, status untouched -- and reviews it like
# any other queue row. ``HIVE_DOCTOR_ADOPT_DRY_RUN`` only logs what it would
# submit; the per-sweep cap bounds how many review jobs one pass sends.
HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS = os.environ.get("HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
HIVE_DOCTOR_REVIEW_SUBMIT_MAX = _env_int("HIVE_DOCTOR_REVIEW_SUBMIT_MAX", 3, minimum=0)


def review_submit_max() -> int:
    """Review jobs submitted per pass right now: the base scaled by the backlog (doctor_elastic)."""
    return doctor_elastic.scaled(
        int(HIVE_DOCTOR_REVIEW_SUBMIT_MAX), doctor_elastic.SUBMIT_PER, doctor_elastic.SUBMIT_CEIL
    )


HIVE_DOCTOR_ADOPT_DRY_RUN = os.environ.get("HIVE_DOCTOR_ADOPT_DRY_RUN", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)


def _review_route_health():
    """Moved to doctor_core (piece 7c-i); forwards doctor globals at call time."""
    return doctor_core.review_route_health(queue_route_health=REVIEW_QUEUE_ROUTE_HEALTH, breakers_fn=route_breakers)


def review_queue_load_reader():
    """The cached (30 s) per-route load reader ``pick_reviewers`` takes."""
    override = REVIEW_QUEUE_ROUTE_LOAD
    if override is None:
        return review_queue.route_load_fn()
    if callable(override):
        return lambda route: override(route) if override.__code__.co_argcount else override()
    return lambda route: override


def _review_children_by_key(job: dict, idempotency_key: str) -> list[dict]:
    return doctor_core.review_children_by_key(job, idempotency_key, child_reader=_needs_review_child_review_jobs)


def _review_children_for_head(job: dict) -> list[dict]:
    return doctor_core.review_children_for_head(job)


def _same_model(a: Any, b: Any) -> bool:
    return doctor_core._same_model(a, b)


def _author_model(job: dict, result: dict) -> str:
    return doctor_core._author_model(job, result)


def _review_head(job: dict, result: dict) -> str:
    return doctor_core.review_head(job, result)


def _excluded_families(author: str, *others: Any) -> set:
    return doctor_core._excluded_families(author, *others)


def interpret_review_outcome(raw: Any, *, head_sha: str | None=None, author_families: set | frozenset | None=None) -> dict:
    return doctor_core.interpret_review_outcome(raw, head_sha=head_sha, author_families=author_families)


def _descent_workspaces(job: dict, approved: dict) -> list[str]:
    """The checkouts that may hold ``approved_sha``: the row's, its in-flight child's, the APPROVING child's.

    Recording the approval clears ``review_job_id`` (the row is settled), so
    the in-flight lookup finds nothing afterwards; the approving child is the
    one ``approved["review_job_id"]`` names, read from the row's child listing
    (its recorded workdir) or by its id under the workspace root.
    """
    repos = [_head_branch_workspace(job), _child_workspace(_head_match_child(job) or {})]
    approver = str(approved.get("review_job_id") or "").strip()
    if approver:
        listed = None
        try:
            listed = next((c for c in _needs_review_child_review_jobs(job) if str(c.get("id") or "") == approver), None)
        except RuntimeError:
            listed = None
        repos.append(_child_workspace(listed or {"id": approver}))
    seen: list[str] = []
    for repo in repos:
        if repo and repo not in seen:
            seen.append(repo)
    return seen


def _descent_proof(job: dict, approved: dict) -> str:
    """Re-prove a recorded verdict-only descent against git: ``proven`` | ``refused`` | ``not_proven``.

    ``approved["basis"]`` is the PROOF-BEARING field: only the classifier writes
    it, and only after it has diffed ``T..R`` against git and found nothing but
    verdict artifacts. It is still never taken on trust: a workspace holding
    both commits must answer now, and every workspace consulted must agree (a
    code change in the descent -- a hand-edited row, a force-push rewriting it
    -- refuses the approve). ``verdict_only_descendant`` alone is a flag any
    writer can set and is not proof at all.

    No workspace holding both commits is ``not_proven``: head-match is an
    approval gate and fails CLOSED. A row whose checkout aged out is re-proved
    (or re-reviewed at its tip) -- it is never merged on a record alone.
    """
    if str(approved.get("basis") or "") != BASIS_VERDICT_ONLY:
        return "refused"
    tip = str(approved.get("head_sha") or "").strip()
    reviewed = str(approved.get("approved_sha") or "").strip()
    if not tip or not reviewed:
        return "refused"
    checked = False
    for repo in _descent_workspaces(job, approved):
        if repo and doctor_head_match.checkout_for(repo, tip, reviewed):
            checked = True
            if not doctor_head_match.verdict_only_between(repo, tip, reviewed):
                return "refused"
    if checked:
        return "proven"
    log.info(
        "head-match: no workspace holds %s..%s; the recorded verdict-only basis for %s is not proven",
        str(tip)[:12],
        str(reviewed)[:12],
        str(job.get("id") or "")[:12],
    )
    return "not_proven"


def _verdict_only_descendant_approval(job: dict, approved: dict) -> bool:
    """Whether ``approved`` names a REVIEWED commit PROVEN to descend from the delivered head by a verdict only."""
    return _descent_proof(job, approved) == "proven"


def merge_handoff(job: dict) -> str:
    """The merge path's verdict on a row: approved rows are ready to merge.

    ``doctor.review_approved`` names the row and the approving reviewers; the
    merge train (``hive/workers/merge_train.py``) consumes needs-review rows,
    so an approved row stays exactly where it was -- in the triage queue.
    """
    state = review_queue.review_state(job) or {}
    if not state:
        # ``review_state()`` only admits the IN-FLIGHT shape (``awaiting_review``);
        # a row the head-match rule already cleared carries ``approved_mergeable``
        # and would otherwise read as "never reviewed" -- the other half of the
        # critical the r2 review found (the doctor cleared the row, the merge
        # pass still refused to act). Read the block directly.
        raw = _row_result_dict(job).get("review_state")
        state = raw if isinstance(raw, dict) else {}
    approved = state.get("approved")
    if not isinstance(approved, dict) or not approved.get("reviewers"):
        approved = state.get("approved_mergeable")
    if not isinstance(approved, dict) or not approved.get("reviewers"):
        return "needs_review"
    if approved.get("head_sha") and not review_verdict.same_sha(
        approved["head_sha"], _review_head(job, _row_result_dict(job))
    ):
        return "stale_approval"
    # ONE descent proof per decision: asking git twice lets the workspace change
    # between the questions, so "refused" could be reported as "not proven" (or
    # the reverse). It is only asked when the reviewer signed a different commit.
    proof = (
        _descent_proof(job, approved)
        if approved.get("approved_sha") and not review_verdict.same_sha(approved["approved_sha"], approved["head_sha"])
        else "proven"
    )
    if proof != "proven":
        if proof == "not_proven":
            # A verdict-only basis no workspace can re-prove: not stale (nothing
            # says the head moved) and NOT mergeable -- the gate fails closed.
            return "approval_not_proven"
        # An approval recorded at a verdict-only DESCENDANT covers the delivered
        # head: ``approved.head_sha`` is that head (T) and ``approved_sha`` is the
        # commit the reviewer signed (R, T an ancestor of R, R..T diff touching
        # only verdict artifacts -- the classifier proved both before recording
        # it). Demanding approved_sha == head_sha here made EVERY such approval
        # read stale, which is the critical the r2 review found: the doctor
        # cleared the row and the merge pass still refused to act.
        #
        # ``approved.head_sha`` was checked against the CURRENT delivered head
        # just above, so a row rewritten since the approve (a new tip) is still
        # stale; the descendant exemption cannot hide that.
        return "stale_approval"
    if review_followup_protected(job):
        return "protected"
    return "ready_to_merge"


def _review_queue_rows(rows: list[dict]) -> list[dict]:
    """The rows the queue owns, oldest-owed first (adopted rows go last).

    A row with a complete review_state is advanced exactly as before. A LEGACY
    row (one the older worker line left without review_state) is admitted too:
    it is owed a review, and the operator's point is that the queue must do the
    reviewing (2026-10-31). Adopted rows are ordered LAST so a backlog of rows
    the queue already owns drains first, and so a single legacy backlog cannot
    starve them.
    """

    def _owed(row: dict) -> tuple:
        state = review_queue.usable_review_state(row)
        if state is not None:
            return (0, state.get("next_attempt_at") or 0)
        if _adoptable_row(row):
            return (1, row.get("ended_at") or row.get("started_at") or row.get("last_update_at") or 0)
        return (2, 0)

    ordered = [row for row in rows if review_queue.review_state(row) is not None or _adoptable_row(row)]
    return sorted(ordered, key=_owed)


def _adoptable_row(job: dict) -> bool:
    """True when this sweep must ACT on the row: adopt it, or advance it.

    A row still carrying a complete ``review_state`` is already the queue's
    (adopted by an earlier sweep, or written by the newer worker line): it is
    not adopted again, but its in-flight review, backoff, approve and retry
    bookkeeping still have to be advanced, so it stays in the pass.
    """
    if _adoption_for(job) is not None:
        return True
    return _review_state_row(job) is not None


def _review_state_row(job: dict) -> dict | None:
    """The complete review_state of a needs-review row this sweep may advance."""
    if not HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS or DRY_RUN or not doctor_remediation.REMEDIATE_ENABLED:
        return None
    if str(job.get("status") or "") != "needs-review":
        return None
    if str(job.get("kind") or "").startswith("triage:"):
        return None
    # A review job carrying a review_state (the remediation sweep wrote one on
    # PYTHIA 2026-11-01) is still never advanced: that is the review-of-review.
    if review_queue.is_review_kind(job):
        return None
    # Routing-only signals and DLQ-protected reasons are never acted on: they
    # say "this host would not take it" / "do not touch", not "queue a review".
    # A lane-B row is the same protection (audit F5).
    if review_followup_protected(job):
        return None
    return review_queue.usable_review_state(job)


def _adoption_for(job: dict) -> dict | None:
    """The review_state a legacy row would be adopted with, or None.

    Lane B / RiskyEats rows and the lane-B owner-wait chains are never adopted
    (operator 2026-10-31): another owner is already waiting on them.
    """
    if not HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS:
        return None
    if str(job.get("status") or "") != "needs-review":
        return None
    if str(job.get("kind") or "").startswith("triage:"):
        return None
    # A review job is never adopted: adopting it queues a review OF the review.
    if review_queue.is_review_kind(job):
        return None
    # Lane B / RiskyEats rows, and a row carrying only a routing signal or a
    # DLQ-protected reason, are never adopted (operator 2026-10-31; audit F5).
    if review_followup_protected(job):
        return None
    # A row whose delivered head already spent the ONE re-review per (row, head)
    # is not adopted either: adoption hands the queue a fresh attempt budget,
    # which would be a SECOND re-review of the same head -- exactly the cap the
    # follow-up path enforces. The row is the owner's, not the queue's.
    head = review_verdict.delivered_head(job, _job_result_dict(job)) or ""
    if head and (
        STATE.seen(_rereview_key(str(job.get("id") or ""), head), ttl=REVIEW_FOLLOWUP_TTL_SEC)
        or str(_job_result_dict(job).get("re_review_head") or "") == head
    ):
        return None
    return review_queue.adoption_review_state(job)


def _review_child_bus_state(job_id: str) -> tuple[bool, str]:
    """(present, status) of a recorded review child, from one bus GET.

    A 404 is ABSENCE: the child was purged (or never persisted), and trusting
    the id blocked the row for ever (live 2026-11-05: eleven rows, 4–23 h).
    Any other non-200 answer is UNKNOWN and counts as present with an empty
    status -- an unreadable bus is not permission to submit a second review.
    A 200 carries the child's status when the body is readable.
    """
    code, body = _http("GET", f"/v1/jobs/{job_id}", timeout=10.0)
    if code == 404:
        return False, ""
    status = ""
    if code == 200 and isinstance(body, dict):
        status = str(body.get("status") or "")
    return True, status


def _review_child_exists(job_id: str) -> bool:
    """Whether a recorded review child still exists on the bus.

    A 404 is ABSENCE: the child was purged (or never persisted), and trusting
    the id blocked the row for ever (live 2026-11-05: eleven rows, 4–23 h).
    Any other non-200 answer is UNKNOWN and counts as present -- an unreadable
    bus is not permission to submit a second review.
    """
    return _review_child_bus_state(job_id)[0]


def _in_flight_review_job_id(job: dict, result: dict) -> str:
    """The row's live review child id, or "" -- the guard before route picking.

    Two sources, both recorded on the row rather than in review_state: the
    worker's own ``result.auto_review_job_id`` and any ``review:`` child the
    bus still lists as non-terminal. A row whose review is already running is
    never submitted again (operator 2026-10-31: no duplicate review jobs).
    """
    recorded = str(result.get("auto_review_job_id") or "").strip()
    state = result.get("review_state")
    state = state if isinstance(state, dict) else {}
    if recorded and recorded != state.get("consumed_auto_review_job_id"):
        present, child_status = _review_child_bus_state(recorded)
        # A TERMINAL child is not a live review (item 46, live 01a1f620-f752:
        # a cancelled re-review child kept its parent "in flight" for hours).
        # Existence alone was the 2026-11-05 purged-child fix; status is the
        # same strand one step further. An unknown status (unreadable bus)
        # stays conservatively in flight.
        if present and child_status not in _REVIEW_CHILD_TERMINAL:
            return recorded
    try:
        children = _needs_review_child_review_jobs(job)
    except RuntimeError:
        # An unreadable listing is not "no review": the caller falls through to
        # its own in-flight handling, which reports the error.
        return ""
    for child in children:
        if str(child.get("status") or "") not in _REVIEW_CHILD_TERMINAL:
            return str(child.get("id") or "").strip()
    return ""


def _review_is_in_flight(job: dict, review_job_id: str = "") -> bool:
    """Whether a review child for this row is still queued/claimed (never re-adopt).

    ``review_job_id`` is the id the row RECORDS, and only that child can be "in
    flight": a finished child leaves its id on the row, and a different child of
    the same row being queued does not make this one pending (Muse review,
    2026-10-31, MEDIUM). No id given: any non-terminal child counts, which is
    what adoption wants.
    """
    try:
        children = _needs_review_child_review_jobs(job)
    except RuntimeError:
        # Cannot prove the row is unclaimed: treat it as in flight so a sweep
        # never submits a second review on an unreadable listing.
        return True
    wanted = str(review_job_id or "").strip()
    if wanted:
        children = [c for c in children if str(c.get("id") or "") == wanted]
    return any(str(c.get("status") or "") not in _REVIEW_CHILD_TERMINAL for c in children)


def adopt_legacy_review_row(job: dict, *, now: float | None = None) -> bool:
    """Give a legacy needs-review row the review_state the queue advances.

    The row's STATUS is not touched (still needs-review: the queue IS triage);
    only ``result.review_state`` is added, built from what the row already
    records. Returns True when the row now carries a state it did not before.
    """
    if review_queue.usable_review_state(job) is not None:
        return False
    if _review_is_in_flight(job):
        # A review child is already running: the row is not legacy, it is busy.
        return False
    state = _adoption_for(job)
    if state is None:
        return False
    result = _row_result_dict(job)
    result["review_state"] = state
    job["result"] = result
    return True


def _review_child_outcome(
    child: dict, *, head_sha: str = "", author_families: set | None = None, parent: dict | None = None
) -> dict | None:
    return doctor_core._review_child_outcome(child, head_sha=head_sha, author_families=author_families, parent=parent)


def _structured_verdict(raw: Any, *, author_families: set | frozenset | None=None) -> dict | None:
    return doctor_core._structured_verdict(raw, author_families=author_families)


def _tried_entry(entry: dict, failure: str, now: float) -> dict:
    return doctor_core._tried_entry(entry, failure, now)


def _patch_review_state(job: dict, state: dict, *, verdict: dict | None = None) -> bool:
    """Record the queue state on the SAME row (still needs-review: the queue IS triage) (doctor_core)."""
    return doctor_core.patch_review_state(
        job, state, verdict=verdict, http=_http, notify=broadcast_doctor_message
    )


def _resume_state(state: dict) -> dict:
    return doctor_core._resume_state(state)


def _escalation_order(routes: list[dict], *, lane: str = review_queue.LANE_BULK) -> list[dict]:
    """Local first, then the APIs (``review_queue.REVIEW_ORDER``); a route flagged ``slow`` last; stable.

    Operator 2026-11-09: "GPT-OSS, then gemini, then qwen, THEN APIs". This used to put every STRONG family (Muse,
    DeepSeek, MiniMax) ahead of the local routes. Every lane uses the same ladder (Astra 2026-11-09: the hard lane
    kept an earlier load sort that put Muse ahead of idle locals); the tier floor (``review_policy``) already
    removed the reviewers too weak for the work, so the cheapest eligible one is asked first."""
    del lane
    billing = review_policy.review_provider_billing() if review_policy.paid_review.admission_enabled() else {}
    return sorted(
        routes,
        key=lambda r: (
            review_policy.REVIEW_BILLING_RANK.get(billing.get(r.get("provider_id")), 3),
            1 if isinstance(r.get("flags"), dict) and r["flags"].get("slow") else 0,
            review_policy.route_order_key(r.get("id"), r.get("model_id") or r.get("id"))
            if review_policy.enabled()
            else review_queue.review_rank(r.get("model_id"), r.get("id")),
        ),
    )


def _advisory_strong_only(job: dict) -> bool:
    """Whether the row already has an advisory approve of its current head (2026-11-11).

    After a below-floor approve the row waits for a reviewer at or above the tier review floor; the next ask
    is that strong review, so no weak review is asked twice for the same head.
    """
    result = review_queue._result_dict(job.get("result"))
    evidence = result.get("review_evidence")
    if not isinstance(evidence, dict) or not evidence.get("advisory"):
        return False
    verdict = evidence.get("verdict") if isinstance(evidence.get("verdict"), dict) else {}
    if str(verdict.get("verdict") or "").strip().lower() != "approve":
        return False
    head = str(verdict.get("head") or "").strip()
    current = str(review_queue.legacy_effective_head(job, result) or "").strip()
    return bool(head) and head == current


def _pick_routes(
    author: str,
    job: dict | None,
    roster: list[dict],
    health,
    load,
    co_authors: list[str],
    *,
    lane: str = review_queue.LANE_BULK,
) -> list[dict]:
    """The cross-family pick, saturated routes last, never a blocked family.

    Every Codex pick is behind the roster gate (``review_queue_codex_gate``:
    config switch, online codex worker, plan usage, cooldown marker), so no
    cron or hook can start a Codex review without it; an UNSET
    ``CODEX_REVIEW_USAGE`` probe makes the gate refuse (fail closed).
    """
    job = job or {}
    cohort = _excluded_families(author, *co_authors)
    bounded_caps = frozenset()
    if review_policy.paid_review.admission_enabled() and any(review_policy.paid_review.roster_contract(r) for r in roster):
        from hive.cp.routes import live_seat_capabilities

        code, resp = _http("GET", "/v1/agents?status=online&limit=500", timeout=15.0)
        if code == 200 and isinstance(resp, dict):
            bounded_caps = live_seat_capabilities(resp.get("agents"), time.time())
    picked = pick_reviewers(
        author,
        roster,
        health=health,
        load=load,
        automatic=True,
        bounded_capabilities=bounded_caps,
        co_authors=[m for m in co_authors if str(m or "").strip()],
        repo=job.get("repo"),
        author_routes=[str(job.get("claimed_agent") or "")] if job.get("claimed_agent") else None,
        lane=lane,
        codex_worker_online=_codex_worker_online(),
        codex_usage=CODEX_REVIEW_USAGE,
        tier=review_policy.tier_of(job) if job else None,
        strong_only=_advisory_strong_only(job) if job else False,
    )
    return _escalation_order(
        [route for route in _sort_routes_by_family_load(picked, load) if route["family"] not in cohort], lane=lane
    )


def _review_kind_for(base_kind: str) -> str:
    date = time.strftime("%Y%m%d", time.gmtime())
    return f"review:{base_kind}-{date}" if base_kind else f"review:{date}"


def _review_ref_slug(branch: str | None) -> str:
    """The verdict-artifact branch part (``review_queue.review_ref_slug``, shared with the worker)."""
    return review_queue.review_ref_slug(branch)


def _review_queue_submit(
    job: dict, state: dict, reviewers: list[dict], *, now: float, key_prefix: str = "review-queue"
) -> tuple[str, dict]:
    return doctor_core.review_queue_submit(
        job, state, reviewers, now=now, key_prefix=key_prefix,
        refusal=_review_child_refusal, author_branch=_review_author_branch,
        head_of=_review_head, submit=submit_job_spec, children_by_key=_review_children_by_key,
        children_for_head=_review_children_for_head,
    )


# ── an approve at a verdict-only descendant covers the delivered head ───────
# Operator report 2026-10-31 (the doctor's exact-head rule): four production
# rows (01a19270 hv/bl-ct-dialect, 1007c484 hv/bl-ct-system, 01a1922a
# hv/zf-failure-contract-r3, 01a18fe6 hv/zc-master-prompt) had a review child
# with a structured approve from cerberus-reviewer and still sat needs-review
# with "approved, but the review job advanced the branch". The review job had
# committed its verdict artifact onto the AUTHOR's branch, so the head it
# approved was the author tip plus one json file. The classifier and its git
# questions live in hive/workers/doctor_head_match.py; this is the call site:
#
#   verdict_only    -> record approved_mergeable with the approved sha (status
#                      stays needs-review: the MERGE PASS acts, the doctor never
#                      merges);
#   code_descendant -> "approval covers newer work not on the head branch": push
#                      it only as a pure fast-forward from the review child's own
#                      workspace (the rescue path), else report the exact sha and
#                      a one-line action, and re-review at the tip;
#   overreach       -> a review that changed code on the author branch: its
#                      approval is NOT counted (review_overreach) and another
#                      reviewer is asked for the tip;
#   not_descendant  -> unchanged: head-exact, never an approval.
#
# Everything is still per-row, still bounded by one per-sweep cap, and
# HIVE_DOCTOR_VERDICT_DESCENDANT (default on) turns the descendant rule off.
HIVE_DOCTOR_VERDICT_DESCENDANT = doctor_head_match.env_switch("HIVE_DOCTOR_VERDICT_DESCENDANT", default=True)
HIVE_DOCTOR_HEAD_MATCH_DRY_RUN = doctor_head_match.env_switch("HIVE_DOCTOR_HEAD_MATCH_DRY_RUN", default=False)
HIVE_DOCTOR_HEAD_MATCH_MAX = _env_int("HIVE_DOCTOR_HEAD_MATCH_MAX", 25, minimum=0)

#: Every outcome a sweep can record per row (the phase-0 and phase-1 keys that
#: are merged into one report; ``scanned``/``adopted``/``submitted``/dry-run are
#: phase facts, not row outcomes).
_PER_ROW_OUTCOMES = frozenset(
    {
        "awaited",
        "deferred",
        "capacity",
        "parked",
        "exhausted",
        "rearmed",
        "approved",
        "request_changes",
        "review_failed",
        "resolved",
        "capped",
        "approved_mergeable",
        "review_overreach",
        "approval_not_on_head",
        "awaiting_review_after_rescue",
        "head_match_previewed",
        "head_match_capped",
        "strong_review_owned",
    }
)

#: The sweep outcome (and summary key) per non-covering verdict. ``overreach``
#: and a plain non-descendant head share "the approval is not counted"; the
#: code-descendant case names what an operator does about it.
_HEAD_MATCH_OUTCOMES = {
    doctor_head_match.OVERREACH: "review_overreach",
    doctor_head_match.CODE_DESCENDANT: "approval_not_on_head",
    doctor_head_match.NOT_DESCENDANT: "approval_not_on_head",
    doctor_head_match.NOT_PROVEN: "approval_not_on_head",
}

#: The per-sweep head-match budget: rows past the cap wait unchanged for the
#: next pass. Reset by ``run_review_queue_sweep``; a direct per-row call (a
#: test, a replay) is never capped.
_HEAD_MATCH_BUDGET = {"left": None, "capped": 0}


def reset_head_match_budget(limit: int | None = None) -> None:
    """Start a sweep's head-match budget (``None``: uncapped)."""
    _HEAD_MATCH_BUDGET["left"] = None if limit is None else int(limit)
    _HEAD_MATCH_BUDGET["capped"] = 0


def head_match_budget_capped() -> int:
    """How many rows the CURRENT pass skipped because the cap was spent."""
    return int(_HEAD_MATCH_BUDGET.get("capped") or 0)


def _head_match_budget_left() -> bool:
    """Spend one unit of the pass's head-match budget.

    A refusal is tallied here and ONLY here: the per-row caller has not looked
    at the row yet, so it returns the row UNCHANGED (not ``head_match_capped``)
    and ``run_review_queue_sweep`` records one cap for it. Counting both would
    report two capped rows for one budget.
    """
    left = _HEAD_MATCH_BUDGET.get("left")
    if left is None:
        return True
    if left <= 0:
        _HEAD_MATCH_BUDGET["capped"] = int(_HEAD_MATCH_BUDGET.get("capped") or 0) + 1
        return False
    _HEAD_MATCH_BUDGET["left"] = left - 1
    return True


#: The authoritative git host (``ssh://user@host/path`` or a local path) and the doctor's own
#: bare-mirror cache of it: where a review of a descendant commit is judged when no local
#: workspace holds both commits (the worker hosts' workspaces are never on the bus host).
GIT_BASE = doctor_core.GIT_BASE  # moved (piece 7c-i)
GIT_CACHE_ROOT = doctor_core.GIT_CACHE_ROOT  # moved (piece 7c-i)

#: The workspace a row's review child ran in, by kind (the worker's layout).
_WORKSPACE_ROOT = os.environ.get("HIVE_WORKSPACE_ROOT", os.path.expanduser("~/hive-workspaces"))

#: A worker workspace directory is named by its job id, a uuid.
_WORKSPACE_ID_RE = doctor_core.WORKSPACE_ID_RE


def _child_workspace(child: dict) -> str | None:
    """The review child's own checkout, derived from the id alone (doctor_core)."""
    return doctor_core.child_workspace(child, root=_WORKSPACE_ROOT)


def _verify_head_probe_for(row: dict):
    """``head_probe(stale_tip, current_tip) -> workspace | None`` for one row (doctor_core)."""
    return doctor_core.verify_head_probe_for(row, git_base=GIT_BASE, cache_root=GIT_CACHE_ROOT)


def _row_default_branch(row: dict) -> str | None:
    """The repo's default branch for one row, from the repo catalog (or None).

    The merged-row settle falls back to it when the row carries no
    ``base_branch``. An unknown repo, an unreadable catalog or an entry without
    a default all answer None: "unknown", which the settle reads as "not
    proven" and leaves the row alone."""
    repo_id = str(row.get("repo") or row.get("project") or "").strip()
    if not repo_id:
        return None
    try:
        import hive.repos as repos

        entry = repos.get_repo(repo_id)
    except Exception as exc:  # noqa: BLE001 -- an unreadable catalog proves nothing
        # WARNING, not debug: past this point the row is left unsettled, and an
        # operator reading the log has to be able to tell "the catalog is
        # unreadable" from "this row is genuinely not merged".
        log.warning("merged settle: repo catalog lookup failed for %s: %s", repo_id, exc)
        return None
    if not isinstance(entry, dict):
        # A catalog MISS (or a malformed entry) reads as no default branch. The
        # settle then falls back to the row's ``base_branch`` or leaves the row
        # alone: an unknown default is never a guess.
        log.warning("merged settle: no repo catalog entry for %s, no default branch", repo_id)
        return None
    branch = str(entry.get("default_branch") or "").strip()
    if not branch:
        log.warning("merged settle: catalog entry for %s has no default_branch", repo_id)
        return None
    return branch


def _row_settle_default(row: dict) -> str | None:
    """The settle default for a row with no ``base_branch``: the repo's
    configured integration target first, then the repo catalog.

    Live 2026-11-02 the doctor container had no catalog file at all
    (``/opt/zcworker/data/repos.json``), so every lookup failed; the
    integration target table (``doctor_remediation.integration_targets``) is
    configuration the doctor always has."""
    target = doctor_remediation.integration_target(row)
    if target:
        return target
    return _row_default_branch(row)


def obsolete_mirror_probe():
    """``mirror_probe(row, head) -> workspace | None`` for the obsolete-delivery settle.

    The same read-only mirror (and transport) as the merged-row settle; it is
    asked for the row's delivered HEAD, and the rule then proves everything
    else in that mirror. No ``HIVE_GIT_BASE`` means no mirror and no proof."""

    def mirror_probe(row: dict, head: str) -> str | None:
        if not GIT_BASE or not GIT_CACHE_ROOT or not str(head or "").strip():
            return None
        return doctor_head_match.mirror_checkout(
            str(row.get("repo") or row.get("project") or ""),
            str(head).strip(),
            None,
            base=GIT_BASE,
            cache_root=GIT_CACHE_ROOT,
            # The proof is about the TARGET branch, which moves: refresh it
            # (once per interval) even when the head is already held.
            refresh=True,
        )

    return mirror_probe


def merged_mirror_probe():
    """``mirror_probe(row, base) -> workspace | None`` for the merged-row settle.

    A ``needs-review``/``failed`` row whose every delivered commit is already
    an ancestor of its base branch was merged by the orchestrator and is
    finished (live 2026-11-02: 12 such rows had to be cancelled by hand). The
    proof comes from the same read-only mirror the head-match rule uses: the
    doctor runs on the bus host and the commits live on ARGONAS.

    The mirror is asked for the row's LAST delivered commit (the one that
    proves the delivery is reachable at all); the settle then checks every
    commit in it. No ``HIVE_GIT_BASE`` means no mirror, and no mirror means no
    proof -- never a path guess.

    ``base`` is the row's BASE BRANCH (the settle's proof target), which is not
    what ``mirror_checkout`` takes: there ``base`` is the git host root the
    mirror is cloned from (``<base>/<repo>.git``), which is always
    ``HIVE_GIT_BASE``. The branch itself is proved afterwards by the settle
    (``merge-base --is-ancestor <sha> <branch>`` in this mirror), so the probe
    only refuses early -- before any git work -- when the branch is unknown:
    a missing branch means "not proven", never a lookup against a guess.
    """
    import hive.workers.doctor_remediation as _dr

    def mirror_probe(row: dict, base: str) -> str | None:
        if not GIT_BASE or not GIT_CACHE_ROOT:
            return None
        if not str(base or "").strip():
            return None
        commits = _dr.delivered_commits(row)
        if not commits:
            return None
        return doctor_head_match.mirror_checkout(
            str(row.get("repo") or row.get("project") or ""),
            commits[-1],
            None,
            base=GIT_BASE,
            cache_root=GIT_CACHE_ROOT,
            refresh=True,  # the base branch moves; see obsolete_mirror_probe
        )

    return mirror_probe


def classify_review_head(
    job: dict, head_sha: str, reviewed: str, *, child: dict | None = None
) -> Any:
    """Classify an approval at ``reviewed`` against the row's delivered ``head_sha`` (doctor_core)."""
    return doctor_core.classify_review_head(
        job,
        head_sha,
        reviewed,
        child=child,
        child_of=_head_match_child,
        child_workspace_fn=_child_workspace,
        branch_workspace_fn=_head_branch_workspace,
        git_base=GIT_BASE,
        cache_root=GIT_CACHE_ROOT,
    )


def _head_branch_workspace(job: dict) -> str | None:
    """The row's own checkout under the configured root (doctor_core)."""
    return doctor_core.head_branch_workspace(job, root=_WORKSPACE_ROOT)


def _review_head_mismatch(outcome: dict, head: str) -> bool:
    return doctor_core._review_head_mismatch(outcome, head)


def _head_match_enabled(state: dict) -> bool:
    """Whether the descendant rule may judge this row (switch on, row not already resolved)."""
    if not HIVE_DOCTOR_VERDICT_DESCENDANT:
        return False
    # A row holding an approval (mergeable, or the legacy ``approved`` block) is
    # resolved: a later child of the SAME row can never replace that approval.
    return not state.get("approved") and not state.get("approved_mergeable")


def _head_match_evidence(result: doctor_head_match.HeadMatch, *, action: str, **extra) -> dict:
    """The one ``review_head_match`` record kept on the row (stable, idempotent)."""
    record = {**result.as_dict(), "action": action}
    record.update({k: v for k, v in extra.items() if v is not None})
    if action:
        record["action"] = " ".join(str(action).split())
    return record


def _head_match_path(
    job: dict,
    state: dict,
    child: dict,
    head: str,
    *,
    review_job_id: str,
    now: float,
    allow_work: bool = True,
    child_outcome: dict | None = None,
) -> tuple[str, dict, None]:
    """Judge an approve for a head other than the delivered one (the bug's four shapes).

    ``verdict_only`` -> ``approved_mergeable`` with the approved sha (status
    unchanged: the merge pass acts). ``overreach`` -> not counted, one retry
    at the tip. ``code_descendant`` -> rescue by pure fast-forward when the
    review child's workspace holds it, else report the exact sha and the
    one-line action, and re-review. ``not_descendant`` -> unchanged, head-exact.

    ``allow_work=False`` (the per-sweep cap is spent) returns ``head_match_capped``
    and writes nothing: the row is read again on the next pass.
    """
    reviewed = str((child_outcome or {}).get("head_sha") or "")
    result = classify_review_head(job, head, reviewed, child=child)
    if not allow_work:
        # The pass's budget is spent: the row is left EXACTLY as it was (its
        # state object, so nothing is re-PATCHed) and judged next sweep. The
        # budget itself counted the skip; the caller returns the outcome.
        return "head_match_capped", state, None
    recorded = str(_row_result_dict(job).get("auto_review_job_id") or "")
    if (
        not HIVE_DOCTOR_HEAD_MATCH_DRY_RUN
        and recorded
        and review_job_id == recorded
        and state.get("consumed_auto_review_job_id") != recorded
    ):
        # Persist consumption with the head-match disposition, including rows
        # classified before this marker existed. Force that one repair PATCH
        # past the same-evidence fast path; the record is rebuilt below.
        state = {**state, "consumed_auto_review_job_id": recorded}
        state.pop("review_head_match", None)
    if result.ok_for_tip and result.verdict == doctor_head_match.VERDICT_ONLY:
        if HIVE_DOCTOR_HEAD_MATCH_DRY_RUN:
            return "head_match_previewed", _record_head_match_preview(job, state, result, now=now), None
        return _approved_mergeable(job, state, result, child_outcome or {}, now=now)
    rescue = rescue_reviewed_head(job, reviewed, head, child=child) if result.newer_work else {}
    if rescue.get("action") in ("pushed", "would_push"):
        # The head branch now carries the reviewed commit: the row is re-reviewed
        # at the NEW tip next pass. Nothing is approved and no attempt is spent.
        record_state = _record_head_match_preview(
            job, state, result, now=now, action=_head_match_action(result, rescue), rescued=rescue
        )
        return "awaiting_review_after_rescue", record_state, None
    return _head_match_failure(job, state, result, now=now, rescue=rescue, reason=result.verdict)


def _record_head_match_preview(
    job: dict,
    state: dict,
    result: doctor_head_match.HeadMatch,
    *,
    now: float,
    action: str | None = None,
    rescued: dict | None = None,
) -> dict:
    """Write (or dry-run log) the head-match record without changing the row's disposition.

    ``rescued`` marks the fast-forward path: the child FINISHED (its slot is
    free, the row is re-reviewed at the new tip), so ``review_job_id`` is
    cleared. A dry run writes nothing at all.
    """
    action = action or (
        "merge pass may merge the delivered head" if result.ok_for_tip else _head_match_action(result, rescued or {})
    )
    record = _head_match_evidence(
        result,
        action=action,
        approved_sha=result.reviewed if result.ok_for_tip else None,
        rescued_sha=result.reviewed if rescued else None,
    )
    record["at"] = now
    if HIVE_DOCTOR_HEAD_MATCH_DRY_RUN:
        log.info(
            "DRY_RUN head-match: job=%s verdict=%s reviewed=%s tip=%s action=%s",
            str(job.get("id") or "")[:12],
            result.verdict,
            result.reviewed[:12],
            result.tip[:12],
            record["action"],
        )
        return {**state, "review_head_match": record}
    # ``at`` is bookkeeping, not evidence: two records that describe the same
    # git state are the SAME record, so a second pass over the row writes
    # nothing (idempotency is what keeps a sweep from re-PATCHing every row).
    if _same_head_match(state.get("review_head_match"), record):
        return state
    new_state = {
        **state,
        "review_head_match": record,
        "updated_at": now,
    }
    if result.ok_for_tip or rescued:
        # The review is settled (or its commits were fast-forwarded): the child
        # is closed out so the next pass reviews the new tip, not this child.
        new_state["review_job_id"] = None
    _patch_review_state(job, new_state)
    return new_state


def _same_head_match(recorded: Any, record: dict) -> bool:
    """Whether ``recorded`` already says exactly what ``record`` says (bar ``at``)."""
    if not isinstance(recorded, dict):
        return False
    left = {k: v for k, v in recorded.items() if k != "at"}
    right = {k: v for k, v in record.items() if k != "at"}
    return left == right


def _head_match_child(job: dict) -> dict | None:
    """The row's in-flight review child, from the listing the sweep already read (doctor_core)."""
    return doctor_core.head_match_child(job, child_reader=_needs_review_child_review_jobs)


def rescue_reviewed_head(job: dict, reviewed: str, tip: str, *, child: dict | None = None) -> dict:
    """Fast-forward the head branch to ``reviewed`` from the review child's workspace.

    Only a pure fast-forward the CHILD holds (``git push <sha>:refs/heads/<branch>``
    -- never a merge, never a force). Any other shape is refused and reported.
    """
    child = child if child is not None else (_head_match_child(job) or {})
    # DERIVED from the child's id, never read from its result (audit F5): the
    # doctor then runs git -- a push, with hooks -- only in its own workspace.
    repo = _child_workspace(child)
    branch = job.get("head_branch")
    if not repo or not os.path.isdir(repo):
        return {"action": "unavailable", "sha": reviewed, "old": tip, "reason": "no review workspace"}
    # The destination is COMPUTED from the configured base and the row's repo
    # name -- never ``remote.origin.url`` from the workspace, which the review
    # child controls (audit F5). No base configured: refuse, never guess.
    push_url = doctor_head_match.rescue_push_url(GIT_BASE, _rescue_repo_name(job))
    if not push_url:
        return {
            "action": "refused",
            "sha": reviewed,
            "old": tip,
            "reason": "no configured push base to compute the origin from",
        }
    return doctor_head_match.rescue_ff(
        repo,
        tip,
        reviewed,
        branch=branch,
        dry_run=HIVE_DOCTOR_HEAD_MATCH_DRY_RUN,
        push_url=push_url,
        allow_unset_destination=HIVE_DOCTOR_HEAD_MATCH_DRY_RUN,
    )


def _rescue_repo_name(job: dict) -> str:
    """The bare repo name a rescue pushes to (``owner/name`` -> ``name``).

    A NAME, never a path or a URL: :func:`doctor_head_match.rescue_push_url`
    validates it against the mirror's own name rule and refuses anything else.
    """
    raw = str(job.get("repo") or job.get("project") or "").strip()
    return raw.rsplit("/", 1)[-1] if raw else ""


def _head_match_action(result: doctor_head_match.HeadMatch, rescue: dict) -> str:
    """ONE line an operator (or the next pass) can act on."""
    short = doctor_head_match._shown
    if result.verdict == doctor_head_match.CODE_DESCENDANT:
        if rescue.get("action") in ("pushed", "would_push"):
            verb = "fast-forwarded" if rescue["action"] == "pushed" else "would fast-forward"
            return f"{verb} the head branch to {short(result.reviewed)}; re-review the new tip"
        return f"reviewed {short(result.reviewed)} is not on the head branch: {doctor_head_match.Actions.RESCUE_OR_CONFIRM}"
    if result.verdict == doctor_head_match.OVERREACH:
        return doctor_head_match.Actions.RE_REVIEW
    return doctor_head_match.Actions.RE_REVIEW_EXACT


def _head_match_failure(
    job: dict,
    state: dict,
    result: doctor_head_match.HeadMatch,
    *,
    now: float,
    rescue: dict | None = None,
    reason: str | None = None,
) -> tuple[str, dict, None]:
    """Record a non-covering approval and schedule the next review attempt.

    The approval is NOT counted: no ``approved`` block, the row stays
    ``awaiting_review`` and either a review is asked for the tip (overreach) or
    the new tip (code descendant). Idempotent: an unchanged verdict on the same
    head is not re-PATCHed.
    """
    record = {
        **result.as_dict(),
        "action": _head_match_action(result, rescue or {}),
        "at": now,
    }
    if rescue:
        record["rescue"] = rescue.get("action")
        if rescue.get("action") in ("pushed", "would_push"):
            record["rescued_sha"] = result.reviewed
    outcome = _HEAD_MATCH_OUTCOMES.get(result.verdict, "approval_not_on_head")
    # ``reason`` is the verdict ('overreach'/'code_descendant'/'not_descendant');
    # the row records the FAILURE kind, which is prefixed like the other ones.
    failure = reason or result.verdict
    if failure == doctor_head_match.OVERREACH:
        failure = "review_overreach"
    if failure == doctor_head_match.NOT_DESCENDANT:
        # A head that is not the delivered one and does not descend from it is
        # the plain head-exact refusal, and it keeps the name every operator
        # alert and dashboard already keys on. The descendant rule only ever
        # renames the cases it actually judges.
        failure = "review_head_mismatch"
    if _same_head_match(state.get("review_head_match"), record) and state.get("last_failure") == failure:
        return outcome, state, None
    tried = list(state.get("tried") or [])
    new_state = {
        **state,
        "review_job_id": None,
        # Explicit ``None`` on the row the rule judged: "this approval is NOT
        # mergeable" is a recorded fact, distinct from a row never judged.
        "approved_mergeable": None,
        "review_head_match": record,
        "last_failure": failure,
        "next_attempt_at": now + review_queue.backoff_seconds(int(state.get("attempt") or 0)),
        "updated_at": now,
    }
    _patch_review_state(job, new_state)
    broadcast_doctor_message(
        "doctor.review_approval_not_counted",
        {
            "host": AGENT_HOST,
            "job_id": job.get("id"),
            "verdict": result.verdict,
            "reviewed": result.reviewed,
            "head": result.tip,
            "action": record["action"],
            "tried": len(tried),
        },
    )
    return outcome, new_state, None


def _approved_mergeable(
    job: dict, state: dict, result: doctor_head_match.HeadMatch, outcome: dict, *, now: float
) -> tuple[str, dict, None]:
    """Record ``approved_mergeable`` with the approved sha; the merge pass acts.

    The row's STATUS stays needs-review (the review queue IS the triage queue):
    only the merge pass merges, never the doctor. ``approved.head_sha`` stays
    the DELIVERED tip and ``approved.approved_sha`` is the commit the reviewer
    signed, so the merge pass can prove one covers the other.
    """
    approved = {
        "reviewers": list(outcome.get("reviewers") or []),
        "head_sha": result.tip,
        "approved_sha": result.reviewed,
        "basis": result.verdict,
        "review_job_id": state.get("review_job_id"),
        "at": now,
    }
    if result.verdict == doctor_head_match.VERDICT_ONLY and result.reviewed != result.tip:
        approved["verdict_only_descendant"] = True
    record = {**result.as_dict(), "action": "merge pass may merge the delivered head", "at": now}
    new_state = {
        **state,
        "state": doctor_head_match.APPROVED_MERGEABLE,
        "review_job_id": None,
        "approved": approved,
        # The merge pass reads THIS key; ``approved`` is the legacy spelling that
        # makes the row resolvable to the queue (``is_resolved``). Both name the
        # same commit: the delivered tip, plus the sha the reviewer signed.
        "approved_mergeable": approved,
        "review_head_match": record,
        "last_failure": None,
        "next_attempt_at": None,
        "updated_at": now,
    }
    _patch_review_state(
        job,
        new_state,
        verdict={
            "reviewers": [{"model": m, "verdict": "approve"} for m in outcome.get("reviewers") or []],
            "head_sha": result.tip,
            "approved_sha": result.reviewed,
            "basis": result.verdict,
        },
    )
    broadcast_doctor_message(
        "doctor.review_approved",
        {
            "host": AGENT_HOST,
            "job_id": job.get("id"),
            "reviewers": outcome.get("reviewers"),
            "review_job_id": approved["review_job_id"],
            "head_sha": result.tip,
            "approved_sha": result.reviewed,
            "state": doctor_head_match.APPROVED_MERGEABLE,
            "merge": merge_handoff({**job, "result": {**_row_result_dict(job), "review_state": new_state}}),
        },
    )
    return "approved_mergeable", new_state, None


def process_awaiting_review_row(
    job: dict,
    *,
    now: float | None = None,
    health=None,
    load=None,
    roster: list[dict] | None = None,
    allow_submit: bool = True,
) -> tuple[str, dict | None, dict | None]:
    """Advance ONE awaiting_review row. Returns (outcome, new_state, verdict).

    Outcomes: ``skipped_status``/``skipped_triage``/``skipped_protected``,
    ``deferred`` (backoff not elapsed), ``awaited`` (a review job is in
    flight), ``submitted``, ``parked`` (no cross-family reviewer),
    ``exhausted`` (attempt budget spent: the row waits for an owner),
    ``approved``, ``request_changes`` and ``review_failed``.

    A LEGACY needs-review row (no complete review_state) is adopted first: the
    state is built from the row and recorded on it, status untouched. So the
    queue reviews what the older worker line left behind, not just what the new
    line tags (operator 2026-10-31). ``allow_submit=False`` spends no attempt:
    the row waits for the next sweep (the per-sweep submit cap).

    The row never leaves needs-review: there is no separate review status.
    """
    if DRY_RUN or not doctor_remediation.REMEDIATE_ENABLED:
        return "disabled", None, None
    if lane_b_row(job):
        return "skipped_protected", None, None
    now = time.time() if now is None else float(now)
    jid = str(job.get("id") or "")
    if not jid or job.get("status") != "needs-review":
        return "skipped_status", None, None
    if str(job.get("kind") or "").startswith("triage:"):
        return "skipped_triage", None, None
    # A review job is never itself reviewed, whatever review_state it carries
    # (PYTHIA 2026-11-01: the review-of-review chain).
    if review_queue.is_review_kind(job):
        return "skipped_review_job", None, None
    state = review_queue.usable_review_state(job)
    if state is None:
        adopt_legacy_review_row(job, now=now)
        state = review_queue.usable_review_state(job)
    if state is None:
        return "skipped_status", None, None
    if review_queue.is_resolved(state):
        return "resolved", state, None
    result = _row_result_dict(job)
    head = _review_head(job, result)
    if doctor_closure.strong_review_handoff(state, head):
        # The closure demoted an approval the merge-pass quorum refuses on this
        # head and owns its strong review (live 2026-11-02). Reading the old
        # weak child again would re-record the approval it just demoted.
        return "strong_review_owned", state, None
    if review_followup_protected(job):
        return "skipped_protected", None, None
    # A submitted review in flight: read its outcome, never submit a second one.
    in_flight = str(state.get("review_job_id") or "")
    if not in_flight:
        # An ADOPTED row can also carry the earlier worker's own review child
        # (``result.auto_review_job_id`` / a live review: child) with no
        # ``review_job_id`` in its state. Submitting again here would hand the
        # same job to two reviewers, so the live child is adopted as in-flight.
        in_flight = _in_flight_review_job_id(job, result)
    if in_flight:
        try:
            children = [c for c in _needs_review_child_review_jobs(job) if str(c.get("id")) == in_flight]
        except RuntimeError as exc:
            # An unreadable listing is not "the child is gone": it is not an
            # answer either, so the row waits and the sweep names the error.
            broadcast_doctor_message("doctor.sweep_error", {"sweep": "review-queue", "job_id": jid, "error": str(exc)})
            return "awaited", state, None
        child = next((c for c in children if str(c.get("id")) == in_flight), None)
        if child is None:
            # Cross-source head-gate adoption points at a review child whose
            # parent is another source row. Resolve that exact id so the adopted
            # child remains owned and cannot trigger a second submission.
            try:
                candidate = _chain_job(in_flight)
            except RuntimeError as exc:
                broadcast_doctor_message("doctor.sweep_error", {"sweep": "review-queue", "job_id": jid, "error": str(exc)})
                return "awaited", state, None
            if isinstance(candidate, dict) and str(candidate.get("kind") or "").startswith(REVIEW_FOLLOWUP_KIND_PREFIX):
                child = candidate
        if child is not None:
            outcome = _review_child_outcome(
                child,
                parent=job,
                head_sha=head,
                author_families=_excluded_families(
                    state.get("author") or _author_model(job, result), *(state.get("co_authors") or [])
                ),
            )
            if outcome is None:
                return "awaited", state, None
            if outcome["kind"] == "approve" and _review_head_mismatch(outcome, head):
                # THE BUG (production 2026-10-31): the approve names a head other
                # than the delivered tip. Before this, the exact-head rule turned
                # it into review_failed and the four rows never cleared. The
                # verdict-descendant rule judges it from the child's commits on
                # disk; with the switch off it is the old refusal, unchanged.
                if _head_match_enabled(state):
                    # ONE unit of the pass's budget, spent here and passed in:
                    # a plain exact-head approve never reaches this line, and a
                    # capped row leaves the state byte-identical (the sweep
                    # counts it exactly once).
                    allow_work = _head_match_budget_left()
                    held_outcome, held_state, _ = _head_match_path(
                        job,
                        state,
                        child,
                        head,
                        review_job_id=in_flight,
                        now=now,
                        allow_work=allow_work,
                        child_outcome=outcome,
                    )
                    if not allow_work:
                        # ``_head_match_path`` was refused: leave the row as it
                        # was and let the sweep record the cap.
                        return "head_match_capped", held_state, None
                    return held_outcome, held_state, None
                # Switch off: the pre-fix exact-head verdict, unchanged.
                failure = "review_head_mismatch"
                tried = list(state.get("tried") or [])
                catalog = roster or review_queue.load_roster()
                for model in outcome.get("reviewers") or []:
                    entry = next((r for r in catalog if _same_model(r.get("model_id"), model)), None)
                    tried.append(_tried_entry(entry or {"model_id": model}, failure, now))
                return _schedule_retry(job, state, tried, failure, now=now, review_job_id=in_flight)
            if outcome["kind"] == "approve":
                approved = {
                    "reviewers": outcome["reviewers"],
                    "head_sha": head,
                    "review_job_id": in_flight,
                    "at": now,
                }
                new_state = {**state, "review_job_id": None, "approved": approved, "updated_at": now}
                _patch_review_state(
                    job,
                    new_state,
                    verdict={
                        "reviewers": [{"model": m, "verdict": "approve"} for m in outcome["reviewers"]],
                        "head_sha": head,
                    },
                )
                broadcast_doctor_message(
                    "doctor.review_approved",
                    {
                        "host": AGENT_HOST,
                        "job_id": jid,
                        "reviewers": outcome["reviewers"],
                        "review_job_id": in_flight,
                        "merge": merge_handoff({**job, "result": {**result, "review_state": new_state}}),
                    },
                )
                return "approved", new_state, outcome
            if outcome["kind"] == "request_changes":
                changes = {
                    "reviewers": outcome["reviewers"],
                    "head_sha": outcome["head_sha"] or head,
                    "review_job_id": in_flight,
                    "at": now,
                }
                new_state = {**state, "review_job_id": None, "request_changes": changes, "updated_at": now}
                _patch_review_state(
                    job,
                    new_state,
                    verdict={
                        "reviewers": [{"model": m, "verdict": "request-changes"} for m in outcome["reviewers"]],
                        "head_sha": outcome["head_sha"] or head,
                    },
                )
                broadcast_doctor_message(
                    "doctor.review_request_changes",
                    {
                        "host": AGENT_HOST,
                        "job_id": jid,
                        "reviewers": outcome["reviewers"],
                        "review_job_id": in_flight,
                        "head_sha": outcome["head_sha"] or head,
                    },
                )
                return "request_changes", new_state, outcome
            failure = outcome.get("failure") or "review_no_reviewers"
            tried = list(state.get("tried") or [])
            catalog = roster or review_queue.load_roster()
            # The reviewer that failed, from this attempt only: ``tried`` is
            # grown below, so re-reading it here would record the same failure
            # twice (and inflate the backoff step).
            failing = list(outcome.get("reviewers") or [])
            for model in failing:
                entry = next((r for r in catalog if _same_model(r.get("model_id"), model)), None)
                tried.append(_tried_entry(entry or {"model_id": model}, failure, now))
            if not failing:
                # The reviewer route this attempt ran on, by the attempt record.
                launched = [
                    r
                    for r in catalog
                    if r["id"] == state.get("review_route") or r["model_id"] == state.get("review_model")
                ]
                if launched:
                    tried.append(_tried_entry(launched[0], failure, now))
            # The child answered (badly): clear it so the next attempt submits a new one.
            return _schedule_retry(job, state, tried, failure, now=now, review_job_id=in_flight)
        # The child is gone from the listing: fall through to a new attempt.
    if review_queue.attempts_remain(state) and review_queue.in_backoff(state, now=now):
        return "deferred", state, None
    if not review_queue.attempts_remain(state):
        return _park_exhausted(job, state, now)
    author = state.get("author") or _author_model(job, result)
    models = result.get("models") if isinstance(result.get("models"), dict) else {}
    co_authors = [
        *(models.get("reviewers") if isinstance(models.get("reviewers"), list) else []),
        *state.get("co_authors", []),
    ]
    roster = list(roster if roster is not None else review_queue.load_roster())
    health = health or _review_route_health()
    load = load or review_queue_load_reader()
    co_authors = [str(m) for m in co_authors if str(m or "").strip()]
    lane = _review_lane(job, result, roster)
    picked = _ordered_routes(_pick_routes(author, job, roster, health, load, co_authors, lane=lane), state)
    if not picked and _pick_routes(author, job, roster, health, lambda _route: 0, co_authors, lane=lane):
        # A cross-family reviewer EXISTS but every one is at its concurrency
        # cap (in-flight reviews included). That is not a park and costs no
        # attempt: the row waits unchanged for the next sweep.
        return "capacity", state, None
    if not picked:
        # Same count, more attempts spent: a parked row still ages toward the
        # owner instead of sitting at attempt 0 forever.
        attempts = int(state.get("attempt") or 0)
        new_state = {
            **_resume_state(state),
            "attempt": min(attempts + 1, int(state.get("max_attempts") or review_queue.MAX_REVIEW_ATTEMPTS)),
            "parked_reason": "no_cross_family_reviewer",
            # A retry is scheduled for a row that can still take one; a park
            # reason only survives while another pick is worth trying.
            "next_attempt_at": (
                now + review_queue.backoff_seconds(int(state.get("attempt") or 0))
                if review_queue.attempts_remain(state)
                else None
            ),
            "author": author,
            "author_family": review_queue.family_of(author),
            "updated_at": now,
        }
        _patch_review_state(job, new_state)
        broadcast_doctor_message(
            "doctor.review_queue_parked",
            {
                "host": AGENT_HOST,
                "job_id": jid,
                "author": author,
                "author_family": new_state["author_family"],
                "reason": "no_cross_family_reviewer",
            },
        )
        return "parked", new_state, None
    if not allow_submit:
        # The per-sweep submit cap is spent. Nothing is written: the row is
        # unchanged and the next sweep picks it up (no attempt is spent).
        return "capped", state, None
    if _review_child_refusal(job):
        # Past the review-chain depth guard (or the chain is unreadable): no
        # review child, no attempt spent, nothing written.
        return "skipped_review_chain", state, None
    if HIVE_DOCTOR_ADOPT_DRY_RUN:
        _record_dry_run_submission(job, {**state, "author": author}, picked, now=now)
        return "previewed", {**state, "author": author}, None
    try:
        review_id, spec = _review_queue_submit(job, {**state, "author": author}, picked, now=now)
    except RuntimeError as exc:
        reason = str(exc).split(":", 1)[0]
        if reason == "review_head_backoff":
            try:
                next_attempt = float(str(exc).split(":", 1)[1])
            except (IndexError, ValueError):
                next_attempt = now + review_queue.backoff_seconds(int(state.get("attempt") or 0))
            deferred = {**state, "next_attempt_at": next_attempt, "updated_at": now}
            _patch_review_state(job, deferred)
            return "deferred", deferred, {"rule": reason, "next_attempt_at": next_attempt}
        if reason == "review_head_exhausted":
            status, parked, _ = _park_exhausted(job, {**state, "review_job_id": None}, now, reason=reason)
            return status, parked, {"rule": reason}
        broadcast_doctor_message("doctor.sweep_error", {"sweep": "review-queue", "job_id": jid, "error": str(exc)})
        return _schedule_retry(
            job, state, list(state.get("tried") or []), "review_submit_failed", now=now, review_job_id=""
        )
    gate = spec.get("review_gate") if isinstance(spec, dict) else None
    if isinstance(gate, dict) and gate.get("decision") == "accepted":
        return "accepted", state, {"rule": "review_head_accepted", "review_job_id": review_id}
    if isinstance(gate, dict) and gate.get("decision") == "adopt":
        adopted = {**_resume_state(state), "review_job_id": review_id, "review_kind": spec["kind"],
                   "review_route": picked[0]["id"], "review_model": picked[0]["model_id"], "updated_at": now}
        _patch_review_state(job, adopted)
        return "adopted", adopted, {"rule": "review_child_adopted", "review_job_id": review_id}
    tried = list(state.get("tried") or []) + [_tried_entry(picked[0], "review_submitted", now)]
    new_state = {
        **_resume_state(state),
        "author": author,
        "author_family": review_queue.family_of(author),
        "tried": tried,
        "attempt": int(state.get("attempt") or 0) + 1,
        "review_job_id": review_id,
        "review_kind": spec["kind"],
        "review_route": picked[0]["id"],
        "review_model": picked[0]["model_id"],
        "next_attempt_at": None,
        "last_failure": None,
        "updated_at": now,
    }
    _patch_review_state(job, new_state)
    broadcast_doctor_message(
        "doctor.review_queue",
        {
            "host": AGENT_HOST,
            "job_id": jid,
            "review_job_id": review_id,
            "reviewers": [picked[0]["model_id"]],
            "author_family": new_state["author_family"],
        },
    )
    return "submitted", new_state, None


def _ordered_routes(routes: list[dict], state: dict) -> list[dict]:
    """Put the cross-family routes the row's own ``tried[]`` names at the back.

    The roster pairing is unchanged (``pick_reviewers`` already excluded the
    author's family and every saturated or unhealthy route). What this adds is
    least-tried-first, so a row that already spent attempts on the CERBERUS
    endpoint tries TYDEUS qwen38, MiniMax M3, Muse, DeepSeek or the EIH route
    before going back to the one that just failed.
    """
    tried = {
        str(entry.get("model_id") or "").strip().lower()
        for entry in state.get("tried") or []
        if isinstance(entry, dict)
    }
    # Operator 2026-11-03: a family that answered unsatisfactorily (truncated,
    # empty, prose, 503/timeout, unavailable...) is not asked again while
    # another eligible family has not been tried; only when every family
    # failed do they come back (tried last), and the attempt cap still parks.
    # ``tried`` keeps the newest 12 entries only, so the per-head ``burned``
    # ledger is read too: ``doctor_closure.burned_families`` is the one
    # definition, shared with the closure so the two layers agree.
    burned = set(doctor_closure.burned_families(state))
    if not tried and not burned:
        return list(routes)
    fresh = [route for route in routes if str(route.get("family") or "") not in burned]
    if fresh:
        routes = fresh
    # Tried routes last, and the roster order kept explicitly among the rest
    # (no reliance on sort stability).
    return [
        route
        for _, route in sorted(
            enumerate(routes),
            key=lambda item: (str(item[1].get("model_id") or "").strip().lower() in tried, item[0]),
        )
    ]


def _record_dry_run_submission(job: dict, state: dict, picked: list[dict], *, now: float) -> None:
    """Log what a real sweep would submit, writing nothing (``HIVE_DOCTOR_ADOPT_DRY_RUN``)."""
    log.info(
        "DRY_RUN: would submit review for %s at %s: reviewers=%s author=%s (%s)",
        str(job.get("id") or "")[:12],
        (_review_head(job, _row_result_dict(job)) or "unrecorded")[:12],
        ",".join(str(route.get("model_id") or "") for route in picked[:2]),
        state.get("author") or "unknown",
        state.get("author_family") or "unknown",
    )


def _sort_routes_by_family_load(routes: list[dict], load) -> list[dict]:
    """Least-loaded first WITHIN a priority tier; a lower tier is always later.

    The roster's ``flags.priority`` (EIH Nemotron is -10: 39 s for a one-word
    reply) and location class come first, so load can reorder routes of the
    same tier but never lift a slow route above a usable faster one. Ties keep
    ``pick_reviewers``' deterministic order.
    """

    def family_load(route):
        try:
            value = load(route)
        except Exception:  # noqa: BLE001
            return 1e9
        return value if review_queue.finite_load(value) else 1e9

    def key(item):
        index, route = item
        priority = int((route.get("flags") or {}).get("priority") or 0)
        location = {"local": 0, "provider": 1, "eih": 2}.get(str(route.get("location")), 3)
        return (-priority, location == "eih", family_load(route), index)

    return [route for _, route in sorted(enumerate(routes), key=key)]


def _schedule_retry(
    job: dict, state: dict, tried: list[dict], failure: str, *, now: float, review_job_id: str
) -> tuple[str, dict, None]:
    """Record a failed review attempt and schedule the next one.

    ``attempt`` is the SUBMISSION budget (it is spent when a review is sent, in
    the submit path, not here), so a failure records the failure and the
    backoff without spending a second attempt.
    """
    # The old worker keeps auto_review_job_id forever. Remember consumption in
    # the same durable PATCH as retry/rearm, without deleting its evidence.
    recorded = str(_row_result_dict(job).get("auto_review_job_id") or "")
    if recorded and review_job_id == recorded:
        state = {**state, "consumed_auto_review_job_id": recorded}
    attempt = int(state.get("attempt") or 0)
    if attempt >= int(state.get("max_attempts") or review_queue.MAX_REVIEW_ATTEMPTS):
        return _park_exhausted(job, {**state, "tried": tried, "last_failure": failure, "review_job_id": None}, now)
    new_state = {
        **_resume_state(state),
        "tried": tried,
        "last_failure": failure,
        # The failed child answered (badly) or was never created: it is not in
        # flight any more, so the next sweep after the backoff submits a NEW one.
        "review_job_id": None,
        "claimed_failure": failure,
        "next_attempt_at": now + review_queue.backoff_seconds(attempt),
        "updated_at": now,
    }
    _patch_review_state(job, new_state)
    broadcast_doctor_message(
        "doctor.review_retry",
        {
            "host": AGENT_HOST,
            "job_id": job.get("id"),
            "failure": failure,
            "attempt": attempt,
            "next_attempt_at": new_state["next_attempt_at"],
        },
    )
    return "review_failed", new_state, None


def _park_exhausted(job: dict, state: dict, now: float, *, reason: str = "") -> tuple[str, dict, None]:
    """Attempts spent: stay needs-review, with the owner-wait reason visible.

    Recorded once. A row already parked for its owner is left exactly as it
    is: rewriting it on every sweep would be a PATCH (and a broadcast) per row
    per pass for rows nobody can act on but the owner -- whom the needs-review
    escalation names.
    """
    rearms = state.get("rearm_count") if isinstance(state.get("rearm_count"), int) else 0
    # Re-arm BEFORE the already-parked early return: rows parked by the older
    # code (no rearm_count) are exactly the ones that need the grind.
    if not reason and rearms < REVIEW_REARM_MAX and not state.get("review_job_id"):
        # Grind until green, bounded: a fresh attempt budget, the audit trail
        # (tried[]) kept, and the picker now prefers STRONG families first.
        new_state = {
            **_resume_state(state),
            "attempt": 0,
            "rearm_count": rearms + 1,
            "parked_reason": None,
            "next_attempt_at": now,
            "last_failure": state.get("last_failure"),
            "updated_at": now,
        }
        _patch_review_state(job, new_state)
        broadcast_doctor_message(
            "doctor.review_rearmed",
            {"host": AGENT_HOST, "job_id": job.get("id"), "rearm_count": rearms + 1, "of": REVIEW_REARM_MAX},
        )
        return "rearmed", new_state, None
    if state.get("parked_reason") == "attempts_exhausted_owner_wait" and not state.get("review_job_id"):
        return "exhausted", state, None
    new_state = {
        **_resume_state(state),
        "parked_reason": "attempts_exhausted_owner_wait",
        **({"last_failure": reason} if reason else {}),
        "next_attempt_at": None,
        "updated_at": now,
    }
    _patch_review_state(job, new_state)
    broadcast_doctor_message(
        "doctor.review_queue_exhausted",
        {
            "host": AGENT_HOST,
            "job_id": job.get("id"),
            "reason": reason or "attempts_exhausted_owner_wait",
            "attempts": state.get("attempt"),
            "last_failure": state.get("last_failure"),
        },
    )
    return "exhausted", new_state, None


def run_review_queue_sweep(*, rows: list[dict] | None = None, now: float | None = None, **kwargs) -> dict:
    """The review-queue half of the needs-review sweep (one pass).

    Rows come from the SAME needs-review listing the triage report reads --
    there is no separate queue. Outcomes are counted per row so one bad row
    cannot stop the sweep; a listing failure is raised, never read as empty.

    Phase 0 ADOPTS the legacy rows in the listing (the older worker line never
    wrote ``result.review_state``, so without this the queue scanned 0 of them
    in production), then ONE pass advances every row the queue owns -- adopted
    and tagged alike -- under the per-sweep submit cap.
    """
    if DRY_RUN or not doctor_remediation.REMEDIATE_ENABLED:
        return {
            **{key: 0 for key in _PER_ROW_OUTCOMES},
            "scanned": 0,
            "adopted": 0,
            "submitted": 0,
            "would_submit": 0,
            "dry_run": DRY_RUN,
            "disabled": True,
        }
    now = time.time() if now is None else float(now)
    # The head-match (verdict-descendant) budget for THIS pass: bounded work per
    # sweep, and a row past it is simply read again next time. Reset BEFORE
    # phase 0 -- that phase advances rows through the same per-row path and
    # spends the same budget.
    reset_head_match_budget(int(HIVE_DOCTOR_HEAD_MATCH_MAX) if HIVE_DOCTOR_VERDICT_DESCENDANT else 0)
    caller_rows = rows is not None
    if rows is None:
        rows = fetch_needs_review_jobs(limit=1000)
    rows = [row for row in rows if not lane_b_row(row)]
    adoption = submit_adopted_reviews(rows=rows, now=now, **kwargs)
    handled = adoption.pop("_handled_rows", None)
    # The caller's own list (a test, a replay) is judged exactly as passed. The
    # full queue gate is for rows FETCHED from the bus, which carry every
    # needs-review job whatever its shape; a caller's list still has to be rows
    # the queue can advance.
    rows = [row for row in rows if review_queue.review_state(row)] if caller_rows else _review_queue_rows(rows)
    summary = {
        "scanned": len(rows),
        "adopted": adoption.get("adopted", 0),
        "submitted": adoption.get("submitted", 0),
        "would_submit": adoption.get("would_submit", 0),
        "dry_run": adoption.get("dry_run", False),
        "awaited": 0,
        "deferred": 0,
        "capacity": 0,
        "parked": 0,
        "exhausted": 0,
        "approved": 0,
        "request_changes": 0,
        "review_failed": 0,
        "resolved": 0,
        "capped": 0,
        "approved_mergeable": 0,
        "review_overreach": 0,
        "approval_not_on_head": 0,
        "awaiting_review_after_rescue": 0,
        "head_match_previewed": 0,
        "head_match_capped": 0,
        "strong_review_owned": 0,
    }
    # Phase 0 already ADVANCED every row it touched (it calls the same per-row
    # advance), so its outcomes are this pass's outcomes: leaving them out would
    # report "approved 0" for a pass that approved rows (the head-match and
    # overreach counts included).
    for key, value in adoption.items():
        if not key.startswith("_") and key in _PER_ROW_OUTCOMES and isinstance(value, int):
            summary[key] = summary.get(key, 0) + value
    if adoption.get("errors"):
        summary["errors"] = adoption["errors"]
    # Per-route concurrency cap across the whole pass: reviews already in
    # flight on the bus plus the ones this pass submits count against each
    # route's ``concurrency`` on top of the probed server load (a queued review
    # is not yet visible to the probe). Counting a running review twice errs
    # on the side of the cap; exceeding it is what overloaded CERBERUS.
    in_flight: dict[str, int] = {}
    for job in rows:
        state = review_queue.review_state(job) or {}
        if state.get("review_job_id") and state.get("review_route") and not review_queue.is_resolved(state):
            in_flight[str(state["review_route"])] = in_flight.get(str(state["review_route"]), 0) + 1
    base_load = kwargs.pop("load", None) or review_queue_load_reader()

    def load(route: dict):
        value = base_load(route)
        if not review_queue.finite_load(value):
            return value
        return value + in_flight.get(str(route.get("id")), 0)

    # The per-sweep submit cap is shared with the adoption phase; the review
    # jobs that phase already sent count against it.
    budget = max(0, review_submit_max() - summary["submitted"])
    if HIVE_DOCTOR_ADOPT_DRY_RUN:
        budget = 0
    for job in rows:
        if handled and id(job) in handled:
            continue  # phase 0 advanced (or capped) this legacy row already
        before = review_queue.review_state(job) or {}
        held = str(before.get("review_route") or "") if before.get("review_job_id") else ""
        try:
            outcome, new_state, _ = process_awaiting_review_row(
                job, now=now, load=load, allow_submit=budget > 0, **kwargs
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the sweep
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("review queue failed job=%s: %s", str(job.get("id"))[:12], exc)
            broadcast_doctor_message(
                "doctor.sweep_error", {"sweep": "review-queue", "job_id": job.get("id"), "error": str(exc)}
            )
            continue
        if held and outcome not in ("awaited", "strong_review_owned") and in_flight.get(held):
            in_flight[held] -= 1  # the child finished: its slot is free
        if outcome == "submitted" and new_state and new_state.get("review_route"):
            route_id = str(new_state["review_route"])
            in_flight[route_id] = in_flight.get(route_id, 0) + 1
            budget -= 1
        summary[outcome] = summary.get(outcome, 0) + 1
    # The budget's refusals are the rows this pass could not judge: phase 0's
    # rows were capped through the same budget, so the tally is the pass's.
    summary["head_match_capped"] = max(summary["head_match_capped"], head_match_budget_capped())
    return summary


def submit_adopted_reviews(
    *,
    rows: list[dict] | None = None,
    now: float | None = None,
    roster: list[dict] | None = None,
    health=None,
    load=None,
) -> dict:
    """Adopt the legacy needs-review rows and review them (one capped pass).

    This is the operator's point made real (2026-10-31): the triage queue is
    supposed to be REVIEWING. Rows the older worker line left without
    ``result.review_state`` are adopted and advanced exactly like queue rows --
    cross-family reviewer from ``hive/core/reviewer-roster.json``, retry
    backoff, owner-wait at the attempt cap -- with:

    * the row's STATUS untouched (still needs-review: the queue IS triage);
    * at most ``HIVE_DOCTOR_REVIEW_SUBMIT_MAX`` review jobs per pass;
    * ``HIVE_DOCTOR_ADOPT_DRY_RUN`` logging what it would submit, writing
      nothing;
    * lane B / RiskyEats rows and the lane-B owner-wait chains never touched.

    The doctor neither merges nor cancels anything here: a structured approve
    is RECORDED on the row (``review_state.approved`` with the reviewers named)
    for the operator-merge pass.
    """
    now = time.time() if now is None else float(now)
    summary = {
        "scanned": 0,
        "adopted": 0,
        "would_submit": 0,
        "submitted": 0,
        "awaited": 0,
        "deferred": 0,
        "capacity": 0,
        "capped": 0,
        "parked": 0,
        "exhausted": 0,
        "approved": 0,
        "request_changes": 0,
        "review_failed": 0,
        "resolved": 0,
        "skipped_status": 0,
        "skipped_triage": 0,
        "skipped_protected": 0,
        "previewed": 0,
        "dry_run": HIVE_DOCTOR_ADOPT_DRY_RUN,
    }
    if not HIVE_DOCTOR_ADOPT_LEGACY_REVIEWS or DRY_RUN or not doctor_remediation.REMEDIATE_ENABLED:
        # A disabled pass keeps the SAME report shape, all zero: the sweep
        # reads ``adopted``/``submitted``/``would_submit``/``_handled_rows``
        # off this summary unconditionally, so dropping them (or leaving the
        # caller to default a missing key) would make a switched-off phase
        # indistinguishable from a broken one.
        summary["disabled"] = True
        summary["_handled_rows"] = set()
        return summary
    if rows is None:
        rows = fetch_needs_review_jobs(limit=1000)
    # Every row this phase ADOPTS is claimed here, so the phase-1 pass over the
    # same listing cannot touch it a second time (it is already in flight).
    adoptable = {id(row) for row in rows if _adoptable_row(row)}
    claimed: set[int] = set()
    summary["_handled_rows"] = claimed
    summary["scanned"] = len(adoptable)
    # A dry run spends no real submit but previews up to the same cap; a real
    # pass allows one submission only while budget is left (never negative).
    budget = max(0, review_submit_max())
    in_flight: dict[str, int] = {}
    for row in rows:
        state = review_queue.review_state(row) or {}
        route = str(state.get("review_route") or "")
        if route and state.get("review_job_id") and not review_queue.is_resolved(state):
            in_flight[route] = in_flight.get(route, 0) + 1
    base_load = load or review_queue_load_reader()

    def capped_load(route):
        value = base_load(route)
        return value + in_flight.get(str(route.get("id")), 0) if review_queue.finite_load(value) else value

    for row in list(rows):
        jid = str(row.get("id") or "")
        if id(row) not in adoptable:
            continue
        claimed.add(id(row))
        try:
            adopted = adopt_legacy_review_row(row, now=now)
            if (
                adopted
                and not HIVE_DOCTOR_ADOPT_DRY_RUN
                and not _patch_review_state(row, review_queue.usable_review_state(row) or {})
            ):
                summary["errors"] = summary.get("errors", 0) + 1
                continue
            if adopted:
                summary["adopted"] += 1
                state = review_queue.usable_review_state(row) or {}
                log.info(
                    "adopted legacy needs-review row %s (%s, author %s/%s)",
                    jid[:12],
                    state.get("adopted_from"),
                    state.get("author") or "unknown",
                    state.get("author_family") or "unknown",
                )
            before = review_queue.review_state(row) or {}
            held = str(before.get("review_route") or "") if before.get("review_job_id") else ""
            outcome, _state, _verdict = process_awaiting_review_row(
                row,
                now=now,
                health=health,
                load=capped_load,
                roster=roster,
                allow_submit=budget > 0,
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the sweep
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("legacy review adoption failed job=%s: %s", jid[:12], exc)
            broadcast_doctor_message(
                "doctor.sweep_error", {"sweep": "adopt-legacy-reviews", "job_id": jid, "error": str(exc)}
            )
            continue
        if held and outcome not in ("awaited", "strong_review_owned") and in_flight.get(held):
            in_flight[held] -= 1
        if outcome == "submitted" and _state and _state.get("review_route"):
            route = str(_state["review_route"])
            in_flight[route] = in_flight.get(route, 0) + 1
        if outcome == "previewed":
            summary["would_submit"] += 1
        if outcome in ("submitted", "previewed"):
            budget -= 1
        summary[outcome] = summary.get(outcome, 0) + 1
    if summary["adopted"] and not HIVE_DOCTOR_ADOPT_DRY_RUN:
        broadcast_doctor_message(
            "doctor.review_adopted",
            {
                "host": AGENT_HOST,
                "adopted": summary["adopted"],
                "submitted": summary["submitted"],
                "would_submit": summary["would_submit"],
            },
        )
    return summary


def _review_queue_exhausted(state: dict | None, *, in_flight: bool=False) -> bool:
    return doctor_core._review_queue_exhausted(state, in_flight=in_flight)


def review_queue_triage_row(job: dict, now: float | None = None) -> dict | None:
    """The triage view of an awaiting_review row (reason, next_attempt_at, states)."""
    state = review_queue.review_state(job)
    if state is None:
        return None
    now = time.time() if now is None else float(now)
    reason = review_queue.awaiting_review_reason(job)
    if state.get("approved"):
        action = f"approved by {', '.join(state['approved'].get('reviewers') or [])}; hand to the merge path"
    elif state.get("request_changes"):
        action = f"changes requested by {', '.join(state['request_changes'].get('reviewers') or [])}; back to the author path"
    elif review_queue.is_parked(state):
        action = f"awaiting cross-family review: parked, no cross-family reviewer is available ({reason})"
    elif state.get("review_job_id") and _review_is_in_flight(job, str(state["review_job_id"])):
        # "In flight" is the recorded child still being QUEUED or CLAIMED --
        # never the mere presence of an id. Every terminal path leaves the id
        # behind, and reporting a finished review as in flight told the
        # operator to wait on a job nobody was running (Muse review, 2026-10-31).
        action = f"awaiting cross-family review: review job {str(state['review_job_id'])[:12]} in flight"
    elif _review_queue_exhausted(state, in_flight=_review_is_in_flight(job)):
        # No attempt budget left (whether or not a sweep already recorded it).
        action = f"review attempts exhausted: the owner must review or re-queue this row ({reason})"
    elif review_queue.in_backoff(state, now=now):
        action = f"awaiting cross-family review: next attempt scheduled ({reason})"
    else:
        action = f"awaiting cross-family review ({reason})"
    exhausted = _review_queue_exhausted(state, in_flight=_review_is_in_flight(job))
    view = {
        "review_state": review_queue.AWAITING_REVIEW,
        "review_reason": reason,
        "next_attempt_at": state.get("next_attempt_at"),
        "review_attempt": int(state.get("attempt") or 0),
        "review_parked": review_queue.is_parked(state),
        "review_exhausted": exhausted,
        "review_in_backoff": review_queue.in_backoff(state, now=now),
        "suggested_action": action,
        # Attempts remain (backoff not elapsed, a review in flight, or a parked
        # pick to retry): NOT stale, never escalated while the queue owns it.
        # Spent attempts with nothing in flight: stale, and the owner's move.
        "stale": exhausted,
    }
    if not review_queue.is_resolved(state):
        view["classification"] = "stale" if exhausted else review_queue.AWAITING_REVIEW
        attempts = (
            f"attempt {view['review_attempt']}/{int(state.get('max_attempts') or review_queue.MAX_REVIEW_ATTEMPTS)}"
        )
        view["orchestrator_note"] = (
            f"report-only needs-review sweep: review attempts exhausted ({attempts}), waiting for the owner"
            if exhausted
            else f"report-only needs-review sweep: awaiting cross-family review ({attempts})"
        )
    return view


def review_queue_stuck_owned(job: dict, now: float | None = None) -> bool:
    """Whether the review queue can still act on this row (so it is not stuck).

    Attempts remain (backoff running, a review child in flight, or a parked
    pick to retry) => the row ages inside the queue, never against the owner.
    """
    state = review_queue.review_state(job)
    if state is None or review_queue.is_resolved(state):
        return False
    # "In flight" is a RUNNING child, not the recorded ``review_job_id``: a
    # review that failed leaves the id behind, and the row is then the owner's.
    return not _review_queue_exhausted(state, in_flight=_review_is_in_flight(job))


def _gate_review_queue_stuck(row: dict, job: dict, now: float | None) -> None:
    """A triage row must not suggest an action for a row the queue still owns."""
    view = review_queue_triage_row(job, now=now)
    if view is None:
        return
    if "orchestrator_note" in view and row.get("evidence_summary"):
        view["orchestrator_note"] += f"; evidence={row['evidence_summary']}"
    row.update({k: v for k, v in view.items() if k != "suggested_action"})
    row["suggested_action"] = view["suggested_action"]


def remediation_startup_line() -> str:
    """The startup line for the remediation sweep: on/off, preview, cap.

    Read through the module (never cached here) so one line answers the three
    questions an operator has at start: is the doctor going to FIX rows, does
    that only preview, and how many rows can one pass touch."""
    state = "enabled" if doctor_remediation.REMEDIATE_ENABLED else "disabled"
    return (
        f"remediation {state} dry_run={doctor_remediation.DRY_RUN} "
        f"max_per_sweep={doctor_remediation.MAX_REMEDIATIONS_PER_SWEEP} "
        f"max_attempts_per_row={doctor_remediation.MAX_AUTO_REMEDIATIONS}"
    )


#: The self-watchdog (round 2): the loop stamps each sweep; a daemon thread
#: alarms on a stuck or silent sweep (see doctor_autonomy.SweepWatchdog).
#: "Silent" is judged against the loop's own cadence: never sooner than
#: HIVE_DOCTOR_SWEEP_SILENT_SEC, never sooner than two scan intervals.
WATCHDOG = doctor_autonomy.SweepWatchdog(
    silent_sec=max(doctor_autonomy.SWEEP_SILENT_SEC, 2 * NEEDS_REVIEW_SCAN_INTERVAL)
)


def _report_sweeps() -> None:
    """The report-only needs-review sweep and its two orphan sweeps (base interval)."""
    try:
        log.info("needs-review sweep: %s", run_needs_review_sweep())
    except Exception as e:
        log.warning("needs-review sweep error: %s", e)
    # The wrapper path is not the only way a failure must be acted
    # on: a failed row whose base_kind was already triaged inside the
    # marker window would otherwise sit forever (operator: "triage
    # queue has a loop_unresolved").
    try:
        log.info("orphan-failure sweep: %s", sweep_orphan_failures())
    except Exception as e:
        log.warning("orphan-failure sweep error: %s", e)
    try:
        log.info("unclaimable-queued sweep: %s", sweep_unclaimable_queued())
    except Exception as e:
        log.warning("unclaimable-queued sweep error: %s", e)


def _remediation_cycle() -> float:
    """One remediation sweep (the doctor FIXES the backlog it classified); returns the next interval.

    The kill switch (HIVE_DOCTOR_REMEDIATE=0) and the dry-run flag are
    honoured inside run_remediation_sweep, so the sweep is always called and
    reports which of the two applied; its own try/except keeps a failed
    listing or an unavailable durable store from stopping the loop."""
    if doctor_retire.enabled("prefetch_review_mirrors"):
        prefetch_review_mirrors()
    else:
        # HCP-02: switched off (its only consumer, remediation, is off live).
        doctor_status.ACTIVITY.note_skipped("prefetch_review_mirrors")
    WATCHDOG.begin("remediation")
    summary: dict | None = None
    try:
        summary = run_remediation_sweep()
        log.info("remediation sweep: %s", summary)
        stats = ((summary or {}).get("closure") or {}).get("stats_line") or ""
        WATCHDOG.end()
        WATCHDOG.heartbeat(broadcast_doctor_message, stats)
    except Exception as e:
        log.warning("remediation sweep error: %s", e)
    finally:
        WATCHDOG.end()
    return next_remediation_interval(summary, _DOCTOR_REVIEWER)


#: Adaptive tick (2026-11-02): the remediation sweep runs every TICK_MIN while
#: a row waits on a doctor-owned review (or one is queued / in flight / not
#: yet recorded), every TICK_MAX when the last sweep found nothing to do, and
#: at NEEDS_REVIEW_SCAN_INTERVAL (clamped to the bounds) otherwise.
ADAPTIVE_TICK = os.environ.get("HIVE_DOCTOR_ADAPTIVE_TICK", "1").strip().lower() not in ("0", "false", "no", "off")
TICK_MIN_SEC = max(1.0, float(os.environ.get("HIVE_DOCTOR_TICK_MIN_SEC", "15") or 15))
TICK_MAX_SEC = max(TICK_MIN_SEC, float(os.environ.get("HIVE_DOCTOR_TICK_MAX_SEC", "120") or 120))
#: Closure outcomes that mean "a doctor-owned review is pending for this row".
REVIEW_WAIT_OUTCOMES = (
    "awaiting_strong_review",
    "direct_review_started",
    "direct_review_waiting",
    "strong_review_capped",
)
#: Closure outcomes that mean "nothing for the doctor to do on this row now".
IDLE_OUTCOMES = frozenset(
    {
        "strong_approved",
        "strong_request_changes",
        "not_pushed",
        "too_large",
        "strong_review_backoff",
        "strong_review_exhausted",
        "all_reviewers_unavailable",
        "review_in_flight",
        "review_queue_owns",
        "upstream_pr_queue",
    }
)


def next_remediation_interval(summary: dict | None, reviewer: Any = None) -> float:
    """Seconds until the next remediation sweep (see :data:`ADAPTIVE_TICK`)."""
    if not ADAPTIVE_TICK:
        return NEEDS_REVIEW_SCAN_INTERVAL
    closure = (summary or {}).get("closure") if isinstance(summary, dict) else None
    closure = closure if isinstance(closure, dict) else {}
    outcomes = closure.get("outcomes") if isinstance(closure.get("outcomes"), dict) else {}
    busy = False
    if reviewer is not None:
        with reviewer._lock:
            busy = bool(reviewer.queue or reviewer.unrecorded)
        busy = busy or reviewer.in_flight() > 0
    if busy or any(outcomes.get(word) for word in REVIEW_WAIT_OUTCOMES):
        return TICK_MIN_SEC
    if (
        summary is not None
        and not closure.get("errors")
        and not closure.get("submitted")
        and not closure.get("patched")
        and all(word in IDLE_OUTCOMES for word, n in outcomes.items() if n)
    ):
        return TICK_MAX_SEC
    return min(TICK_MAX_SEC, max(TICK_MIN_SEC, NEEDS_REVIEW_SCAN_INTERVAL))


def idle_sleep(last: dict, now: float | None = None) -> float:
    """How long the idle loop sleeps: never past the next due sweep, never under a second."""
    now = time.time() if now is None else float(now)
    due = float(last.get("last_remediation", 0.0)) + float(last.get("remediation_interval", NEEDS_REVIEW_SCAN_INTERVAL))
    return max(1.0, min(POLL_INTERVAL, due - now))


def prefetch_review_mirrors() -> dict[str, bool]:
    """Refresh the git mirror of every repo with a delivered needs-review row, repos in parallel.

    Read from the cycle's board snapshot. The later per-row reads find each
    mirror fresh (its per-repo interval) and fetch nothing; a repo that fails
    is only that repo's rows failing closed, as before."""
    if not GIT_BASE or not GIT_CACHE_ROOT:
        return {}
    try:
        rows = fetch_needs_review_jobs()
    except Exception as exc:  # noqa: BLE001 -- the sweep's own reads fetch serially instead
        log.info("mirror prefetch skipped: %s", exc)
        return {}
    repos = {
        str(r.get("repo") or r.get("project") or "")
        for r in rows
        if isinstance(r, dict) and doctor_remediation.delivered_head(r)
    }
    return doctor_head_match.refresh_mirrors(repos, base=GIT_BASE, cache_root=GIT_CACHE_ROOT)


def doctor_loop_body(last: dict) -> None:
    """One pass of the loop's periodic (interval-gated) work.

    ``last`` is the loop's schedule (``last_hb``, ``last_scan``, ``last_dlq``,
    ``last_needs_review``, ``last_retention``): each interval block stamps its
    own key in place, so the cadence lives in the loop and not in this function.
    Extracted from ``main`` (operator 2026-11-01) so the ORDER of the sweeps is
    testable -- the remediation sweep had shipped without a call site and only a
    test of this body could have caught it.
    """
    now = time.time()
    if now - last["last_hb"] >= HEARTBEAT_INTERVAL:
        heartbeat()
        last["last_hb"] = now

    # Dead-letter remediation sweep (operator 2026-11-09 21:20Z item 4): one
    # sweep over the queue, every row actioned or explained (dry-run switches:
    # DLQ_SWEEP_DRY_RUN=1 / the doctor-wide DRY_RUN).
    if now - last["last_dlq"] >= DLQ_SCAN_INTERVAL:
        last["last_dlq"] = now
        try:
            s = run_dead_letter_sweep()
            log.info("dlq scan: %s", s)
        except Exception as e:
            log.warning("dlq scan error: %s", e)

    due_report = now - last["last_needs_review"] >= NEEDS_REVIEW_SCAN_INTERVAL
    due_remediation = now - float(last.get("last_remediation", 0.0)) >= float(
        last.get("remediation_interval", NEEDS_REVIEW_SCAN_INTERVAL)
    )
    if due_report or due_remediation:
        # ONE board listing for every sweep of this cycle (board_snapshot).
        BOARD.begin()
        try:
            if due_report:
                last["last_needs_review"] = now
                _report_sweeps()
            if due_remediation:
                last["last_remediation"] = now
                last["remediation_interval"] = _remediation_cycle()
            # The shadow LLM supervisor is retired (2026-11-07): it failed every pass on a truncated
            # job listing and no loop depends on it. The module remains for replay/investigation only.
        finally:
            board = BOARD.end()
            log.info("doctor cycle: board list calls=%s served=%s", board["list_calls"], board["served"])

    # Periodic failed-cluster scan — emit triage:* jobs targeting doctor.
    if now - last["last_scan"] >= SCAN_INTERVAL:
        last["last_scan"] = now
        try:
            clusters = scan_for_failure_clusters()
            if clusters:
                log.info("scan: %d failed-clusters above threshold", len(clusters))
                for c in clusters[:5]:  # cap to avoid burst-submit
                    submit_auto_triage(c["base_kind"], c["count"], c["sample_job_id"])
                broadcast_doctor_message(
                    "doctor.scan",
                    {
                        "host": AGENT_HOST,
                        "clusters_found": len(clusters),
                        "auto_triaged": min(5, len(clusters)),
                    },
                )
        except Exception as e:
            log.warning("scan error: %s", e)

    # Periodic terminal-job retention sweep (bounded interval — never
    # every tick): keeps the dead-job backlog at or under the cap.
    if now - last["last_retention"] >= RETENTION_SWEEP_INTERVAL:
        last["last_retention"] = now
        try:
            run_retention_sweep()
        except Exception as e:
            log.warning("retention sweep error: %s", e)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [doctor] %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )
    signal.signal(signal.SIGTERM, _signal)
    signal.signal(signal.SIGINT, _signal)
    if not HIVE_URL:
        # Fail closed, once: a doctor with no bus cannot claim, heartbeat or
        # report, so spinning here would be a silent crash loop (and a log flood).
        log.error(
            "HIVE_URL is not set: this doctor has no bus to serve, refusing to start "
            "(set HIVE_URL in the service environment — see docs/ENVIRONMENT.md)"
        )
        return 2
    log.info("starting on %s url=%s alias=%s dry_run=%s", AGENT_HOST, HIVE_URL, DOCTOR_AGENT_ALIAS, DRY_RUN)
    log.info("%s", remediation_startup_line())
    register()
    threading.Thread(
        target=WATCHDOG.run_forever,
        args=(broadcast_doctor_message, lambda: not _running),
        name="doctor-watchdog",
        daemon=True,
    ).start()
    doctor_status.install(sys.modules[__name__])  # never raises; HIVE_DOCTOR_STATUS=0 turns it off
    last = {
        "last_hb": time.time(),
        "last_scan": 0.0,
        "last_retention": 0.0,
        "last_dlq": 0.0,
        "last_needs_review": 0.0,
    }

    while _running:
        try:
            doctor_loop_body(last)

            job = claim_next_job()
            if not job:
                time.sleep(idle_sleep(last))
                continue

            job_id = job.get("id", "?")
            kind = job.get("kind", "?")
            log.info("claimed job %s kind=%s", job_id[:12], kind)
            patch_job(job_id, "running")
            broadcast_doctor_message(
                "doctor.triage",
                {
                    "host": AGENT_HOST,
                    "job_id": job_id,
                    "kind": kind,
                    "stage": "claimed",
                },
            )

            t0 = time.time()
            try:
                result = process_triage_job(job)
                dur = int(time.time() - t0)
                result.setdefault("duration_sec", dur)
                if result.get("released_to_queue"):
                    # Doctor already patched job back to queued via the action.
                    # Don't overwrite with done/failed; just log + broadcast.
                    status = "released"
                elif result.get("needs_review"):
                    status = "needs-review"
                    patch_job(job_id, status, result)
                else:
                    # Covers a release that reported False because the bus
                    # rejected it: without this PATCH the job would sit in
                    # 'running' until its claim lease expired and loop.
                    status = "done" if result.get("exit_code", 1) == 0 else "failed"
                    patch_job(job_id, status, result)
                log.info("job %s → %s in %ds: %s", job_id[:12], status, dur, result.get("stdout", "")[:200])
                broadcast_doctor_message(
                    "doctor.triage",
                    {
                        "host": AGENT_HOST,
                        "job_id": job_id,
                        "kind": kind,
                        "stage": "complete",
                        "status": status,
                        "action_type": (result.get("action") or {}).get("action_type"),
                        "summary": result.get("stdout", "")[:240],
                        "duration_sec": dur,
                    },
                )
            except Exception as e:
                log.exception("process_triage_job crashed")
                patch_job(
                    job_id,
                    "failed",
                    {
                        "exit_code": 99,
                        "error": f"{type(e).__name__}: {e}",
                    },
                )

        except KeyboardInterrupt:
            break
        except Exception as e:
            log.exception("loop error: %s", e)
            time.sleep(POLL_INTERVAL)

    if _DOCTOR_REVIEWER is not None:
        # Queued reviews are dropped; a call still running finishes or is
        # abandoned, and nothing is recorded after this point.
        log.info("doctor-owned reviews: %d queued dropped at shutdown", _DOCTOR_REVIEWER.shutdown())
    log.info("clean shutdown")


if __name__ == "__main__":
    main()
