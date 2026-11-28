#!/usr/bin/env python3
"""Executor safety rails: exact approvals, purge contracts, restart targets.

Thin wrapper over :mod:`hive.cp.gates` (06:07Z program port 3): the semantics
live in the control plane now, where the surviving actors are (the deployer
loop, the live handlers). This module keeps the doctor's env knobs and every
historical name, so its callers and tests are unchanged. Every purge, restart
and delegated code-fix task requires a scoped approval. Legacy
gate_enabled/auto_approve constructor options are accepted for caller
compatibility but cannot authorize work. Approvals are refreshed from healthy
state before use; configuration flags and model output are never grants.
"""

from __future__ import annotations

import os

from hive.cp import gates

# Env read once per process, like the doctor's other configuration. The tests
# monkeypatch the module attributes.
GATE_DESTRUCTIVE = os.environ.get("DOCTOR_GATE_DESTRUCTIVE", "1") == "1"
AUTO_APPROVE_DESTRUCTIVE = os.environ.get("DOCTOR_AUTO_APPROVE_DESTRUCTIVE", "0") == "1"
APPROVAL_TTL_SECS = float(os.environ.get("DOCTOR_APPROVAL_TTL", "900"))
APPROVAL_PREFIX = gates.APPROVAL_PREFIX

# Privileged work includes delegated tasks, which can themselves restart/purge.
DESTRUCTIVE_ACTIONS = gates.DESTRUCTIVE_ACTIONS

action_digest = gates.action_digest


class ApprovalGate(gates.ApprovalGate):
    """The doctor's gate: :mod:`hive.cp.gates` semantics with the doctor's knobs.

    The defaults come from this module's attributes (read at construction), so
    a test or operator that flips ``DOCTOR_*`` here still drives this gate.
    """

    def __init__(self, store, gate_enabled: bool | None = None, auto_approve: bool | None = None, ttl: float | None = None):
        super().__init__(
            store,
            gate_enabled=GATE_DESTRUCTIVE if gate_enabled is None else bool(gate_enabled),
            auto_approve=AUTO_APPROVE_DESTRUCTIVE if auto_approve is None else bool(auto_approve),
            ttl=APPROVAL_TTL_SECS if ttl is None else float(ttl),
        )


PURGE_INTENTS = gates.PURGE_INTENTS
_as_id_list = gates._as_id_list
purge_request = gates.purge_request


def purge_result(intent: str, response, requested: list[str]) -> dict:
    """Doctor-gate purge contract (characterised in ``test_doctor_gates_characterisation_20261108.py``).

    The control plane moved the shared builder into :mod:`hive.cp.gates` and, on
    2026-11-10, folded the attributed shortfall into ``skipped`` there too. The
    doctor gate keeps its earlier pinned contract: ``skipped`` carries only the
    route's own ``skipped_not_dead_letter`` field, and the attributed shortfall
    stays in ``untouched``. Only the ``dlq_remove`` tail differs from
    ``gates.purge_result``; every other intent and branch is identical.
    """
    spec = PURGE_INTENTS[intent]
    removed_key = spec["removed_key"]
    if not isinstance(response, dict):
        return {"removed": 0, "skipped": list(requested), "partial": bool(requested), "attributed": True}
    if intent == "cancel_failed":
        return gates.purge_result(intent, response, requested)
    removed = response.get(removed_key)
    if isinstance(removed, int):
        removed_count, removed_ids = max(0, removed), []
    else:
        removed_ids = _as_id_list(removed)
        removed_count = len(removed_ids)
    skipped = _as_id_list(response.get("skipped_not_dead_letter"))
    not_found = _as_id_list(response.get("not_found"))
    if removed_ids:
        untouched = [job_id for job_id in requested if job_id not in removed_ids]
    else:
        shortfall = max(0, len(requested) - removed_count)
        untouched = requested[len(requested) - shortfall :] if shortfall else []
    return {
        "removed": removed_count,
        "skipped": skipped,
        "not_found": not_found,
        "untouched": untouched,
        "partial": bool(untouched),
        "attributed": not removed_ids and bool(requested),
    }

# -- one restart allowlist (owned by hive.cp.gates; the deployer reads it too) --
# ``_build_restart_targets`` runs the builder itself rather than copying the
# gates module constant by reference: a characterisation test reloads this
# module against a temporary ``HIVE_FLEET_INVENTORY`` to pin the merging
# behaviour, and a copied constant would still point at the import-time table.
_build_restart_targets = gates._build_restart_targets
RESTART_TARGETS = _build_restart_targets()
RESTART_BLOCKED_HOSTS = gates.RESTART_BLOCKED_HOSTS


def resolve_restart_target(host: str | None, env: dict | None = None) -> tuple[dict | None, str]:
    """``(target, reason)`` -- the connection spec, or why there isn't one.

    Identical to ``gates.resolve_restart_target`` except it reads this module's
    ``RESTART_TARGETS`` (rebuilt at import/reload from the live
    ``HIVE_FLEET_INVENTORY``) rather than the gates module's global, so the
    characterisation reload against a temporary inventory stays coherent.
    """
    env = dict(os.environ if env is None else env)
    name = (host or "").strip().lower()
    if not name:
        return None, "restart_service needs a target_host"
    if name in RESTART_BLOCKED_HOSTS:
        return None, f"{name} is in the restart blocklist (production or the doctor host) -- REFUSED"
    entry = RESTART_TARGETS.get(name)
    if entry is None:
        return None, (
            f"{name!r} is not a restart target; DOCTOR_SYSTEM must not offer it. "
            f"Known targets: {', '.join(sorted(RESTART_TARGETS))}"
        )
    address_env = entry.get("address_env")
    address = env.get(address_env, "") if address_env else entry.get("address", "")
    if not (address or "").strip():
        return None, (
            f"{name} is a restart target but has no recorded address; set "
            f"{address_env or 'the entry address'} before a restart can target it"
        )
    if entry.get("auth") == "password" and entry.get("password_env") and not env.get(entry["password_env"], ""):
        return None, f"restart_service refused: {name} needs {entry['password_env']} and it is not set"
    user = (env.get(entry["user_env"], "") if entry.get("user_env") else "") or entry.get("user", "")
    if not (user or "").strip():
        return None, (
            f"{name} is a restart target but no user is recorded for it; set "
            f"{entry.get('user_env') or 'the entry user'}"
        )
    return {
        "host": name,
        "address": address.strip(),
        "user": user.strip(),
        "auth": entry.get("auth", "key"),
    }, ""
def restart_target_names() -> list[str]:
    """The hosts a restart may actually be aimed at, for ``DOCTOR_SYSTEM``.

    Reads this module's ``RESTART_TARGETS`` (rebuilt at import/reload from the
    live ``HIVE_FLEET_INVENTORY``) so the prompt and the executor agree after a
    reload, not just against the gates module's import-time table.
    """
    return sorted(RESTART_TARGETS)
