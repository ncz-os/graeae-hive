"""Provider-family attribution for jobs and agents (dashboard visibility 2026-11-21).

Four DISTINCT things, never merged (operator 2026-11-21):

1. **Codex** — the TOOL (the Codex agent/worker; ChatGPT plan via OAuth, zero
   marginal cost per call, a weekly plan quota). Family ``codex``.
2. **GPT** — OpenAI API SPEND (API credit grants, metered). Family ``openai``.
3. **Claude** — the TOOL (Claude Code sessions and agents, including
   orchestrator sessions). Family ``claude-code``.
4. **Anthropic** — API SPEND (Claude API credit, metered, includes the
   orchestrator API routes). Family ``anthropic``.

The dashboard groups work by these families. This module carries the pure
helpers:

* :func:`map_job` — the READ-TIME mapping for old job rows. History is never
  rewritten; instead rows whose claim provenance says "local" but whose
  ``claimed_runtime`` reveals a Codex or Claude Code launch are attributed to
  the tool family they actually ran on.
* :func:`agent_family` — the registration-time family for an agent row:
  registered Codex workers report ``codex`` and registered claude-code agents
  report ``claude-code``, never ``local`` / ``google`` / ``unknown``.
* :func:`job_family` / :func:`agent_family_from_agent` — read-time family
  resolution used by the provider summary endpoint and the virtual host boxes.
"""

from __future__ import annotations

import json
from typing import Any

#: The canonical provider families shown on the dashboard cards and summary.
FAMILIES: tuple[str, ...] = (
    "codex",       # tool: the Codex worker (ChatGPT plan via OAuth)
    "openai",      # API: OpenAI API credit spend (GPT)
    "claude-code", # tool: Claude Code sessions/agents (Claude)
    "anthropic",   # API: Claude API credit spend (includes the orchestrator routes)
    "google",      # Gemini models (the Google seat reviewers; never counted as Claude)
    "alibaba",
    "minimax",
    "deepseek",
    "meta",
    "local",
    "other",
)

#: Runtimes that identify the Codex tool launch (provider family ``codex``).
CODEX_RUNTIME_PREFIXES = ("codex",)
#: Runtimes that identify the Claude Code tool launch (family ``claude-code``).
CLAUDE_CODE_RUNTIME_PREFIXES = ("claude-code", "claude-cli")

#: Families a registration should NOT keep when its runtime proves it is one of
#: the two tool families above. ``google`` is the mis-registration observed on
#: the bus (2026-11-21): claude-code agents registering provider ``google``.
_REPLACED_REGISTRATION_PROVIDERS = frozenset(
    {"local", "google", "gemini", "gemini-flash", "gemini-pro", "unknown", "claude", "claude-code", "codex"}
)


def _lower(value: Any) -> str:
    return str(value or "").strip().lower()


def _is_gemini_model(model: Any) -> bool:
    """A Gemini model id. Seat reviewers register as claude-code agents but run
    Gemini; the MODEL decides the family, never the launching tool."""
    return _lower(model).startswith("gemini")


def _family_from_provider(provider: Any) -> str:
    """Normalize a provider column into a family name.

    Canonical families (``codex``, ``openai``, ``claude-code``, ``anthropic``,
    ...) are kept as-is; anything else — including the registration
    placeholders ``local``, ``google`` / ``gemini*``, ``unknown`` and empty
    strings — is ``other``. This is the single source of truth shared by
    :func:`map_job`, :func:`agent_family` and :func:`agent_family_from_agent`.
    """
    prov = _lower(provider)
    if prov in FAMILIES:
        return prov
    if prov in ("gemini", "gemini-flash", "gemini-pro"):
        return "google"
    return "other"


def map_job(provider: Any, model: Any, runtime: Any) -> tuple[str, str | None]:
    """Read-time attribution for ONE job row; never mutates the stored values.

    Returns ``(provider_family, claimed_model)``. For rows whose runtime is a
    Codex or Claude Code launch but whose provider was recorded as ``local``
    (the registration placeholder), the tool family is reported instead:
    old Codex jobs stay readable as ``codex`` tool work and old claude-code
    jobs stay readable as ``claude-code`` tool work. Every other row keeps its
    stored provider; anything not in :data:`FAMILIES` (including the
    ``google`` mis-registration and empty values) is normalized to ``other``.
    The family is never ``None`` — callers can always display or compare it.
    """
    rt = _lower(runtime)
    model = _lower(model) or None
    if _is_gemini_model(model):
        return "google", model
    if rt.startswith(CODEX_RUNTIME_PREFIXES):
        return "codex", model
    if rt.startswith(CLAUDE_CODE_RUNTIME_PREFIXES):
        return "claude-code", model
    return _family_from_provider(provider), model


def job_family(row: Any) -> str | None:
    """The family of a job record (dict with claimed_* keys), or None.

    ``None`` only when the row itself is not a dict; a present row always
    resolves to a family name (``other`` when no provenance is present).
    """
    if not isinstance(row, dict):
        return None
    family, _ = map_job(row.get("claimed_provider"), row.get("claimed_model"), row.get("claimed_runtime"))
    return family


def agent_family(agent: Any) -> str | None:
    """The family of an agent record (dict with kind/runtime/provider keys).

    Returns ``None`` only when the record itself is missing; a present record
    always resolves to a family name (the runtime proves the tool family, and
    the remaining providers are normalized via :func:`_family_from_provider`).
    """
    if not isinstance(agent, dict):
        return None
    if _is_gemini_model(agent.get("model")):
        return "google"
    rt = _lower(agent.get("runtime")) or _lower(agent.get("kind"))
    if rt.startswith(CODEX_RUNTIME_PREFIXES):
        return "codex"
    if rt.startswith(CLAUDE_CODE_RUNTIME_PREFIXES):
        return "claude-code"
    return _family_from_provider(agent.get("provider"))


def registration_provider(runtime: Any, kind: Any, provider: Any) -> str:
    """The ``provider`` value a registration should persist.

    Codex workers register ``codex`` (the tool family, never ``local``) and
    claude-code / claude-cli agents register ``claude-code`` (matching the
    read-time mapping, which treats both runtimes as the Claude Code tool);
    every other runtime keeps its own provider (the API families ``openai``
    and ``anthropic`` keep theirs, and local models keep ``local``).
    """
    rt = _lower(runtime) or _lower(kind)
    if rt.startswith(CODEX_RUNTIME_PREFIXES):
        return "codex"
    if rt.startswith(CLAUDE_CODE_RUNTIME_PREFIXES):
        return "claude-code"
    return _lower(provider) or "unknown"


def agent_family_from_agent(kind: Any, runtime: Any, provider: Any, model: Any = None) -> str:
    """Read-time family for an agent ROW (kind/runtime/provider columns).

    Registration fixes the column at registration time; this mapping keeps
    old rows readable too: a row registered ``local`` with runtime ``codex``
    is still Codex tool work, and ``google`` / ``unknown`` with kind
    ``claude-code`` is Claude Code tool work. Uses the same provider
    normalization as :func:`agent_family` so both paths agree: ``unknown``
    (the registration placeholder) is ``other``, never a missing value. A Gemini
    ``model`` (the Google seat reviewers register as claude-code) is ``google``.
    """
    if _is_gemini_model(model):
        return "google"
    rt = _lower(runtime) or _lower(kind)
    if rt.startswith(CODEX_RUNTIME_PREFIXES):
        return "codex"
    if rt.startswith(CLAUDE_CODE_RUNTIME_PREFIXES):
        return "claude-code"
    return _family_from_provider(provider)


def metadata_host(agent: Any) -> str | None:
    """The physical host recorded in an agent's registration/heartbeat metadata.

    Orchestrator registrations (e.g. Claude Code) carry the workstation or
    build host in ``metadata.host`` / ``metadata.workstation`` /
    ``metadata.origin_host``. Returns None when the field is missing so the
    virtual box can say so on the card instead of guessing.
    """
    if not isinstance(agent, dict):
        return None
    meta = agent.get("metadata")
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except (ValueError, RecursionError):
            meta = None
    if not isinstance(meta, dict):
        return None
    for key in ("host", "workstation", "origin_host", "running_on"):
        value = meta.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None
