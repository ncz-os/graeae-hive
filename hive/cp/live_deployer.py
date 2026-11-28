"""Opt-in local PYTHIA deploy adapter; approvals bind target and previous HEAD.

The operator supplies a staged bundle and local service configuration. Importing
this module performs no I/O. Live execution needs the loop allow-list, budget,
explicit enable switch, PYTHIA host identity and a fresh scoped approval.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import platform
import re
import shlex
import subprocess
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from hive.core.secrets import redact_values
from hive.cp import approvals, bus_client, deployer, gates, live_registry, restart_ledger, verify_deploy
from hive.cp.store import cp_connection

now = time.time


@dataclass(frozen=True)
class Runtime:
    config: deployer.DeployConfig
    runner: deployer.Runner


def approval_key(target: str, previous: str) -> str:
    if not all(re.fullmatch(r"[0-9a-f]{40}", sha) for sha in (target, previous)):
        raise live_registry.Refused("full_deploy_heads_required")
    return f"deploy:graeae-hive:{previous}:{target}"


async def approval(key: str, stamp: float) -> dict[str, Any] | None:
    async with cp_connection() as conn:
        active = await approvals.active(conn, stamp)
        return approvals.approval_at(active, key, now=stamp)


#: The ``HIVE_CP_DEPLOY_<NAME>`` settings a live deploy needs. ``doctor_service`` is
#: optional: the legacy zc-doctor was retired on 2026-11-08, so a deploy only
#: requires it while the unit still exists in the operator's configuration --
#: ``HIVE_CP_DEPLOY_DOCTOR_SERVICE`` unset means "no doctor to restart", not
#: "configuration incomplete".
DEPLOY_CONFIG_NAMES = ("checkout", "bus_url", "source", "backup_dir", "venv_python", "bus_service")
DEPLOY_OPTIONAL_NAMES = ("doctor_service",)


def get_runtime() -> Runtime:
    if os.environ.get("HIVE_CP_DEPLOY_ENABLED") != "1":
        raise live_registry.Refused("deploy_disabled")
    if platform.node().split(".")[0].lower() != "pythia":
        raise live_registry.Refused("deploy_requires_pythia")
    required = {
        name: os.environ.get(f"HIVE_CP_DEPLOY_{name.upper()}", "").strip()
        for name in DEPLOY_CONFIG_NAMES
    }
    if not all(required.values()) or not required["source"].endswith(".bundle"):
        raise live_registry.Refused("deploy_configuration_incomplete")
    for name in DEPLOY_OPTIONAL_NAMES:
        # kept in the config so the deployer's rollback step has a unit to name when one exists
        required[name] = os.environ.get(f"HIVE_CP_DEPLOY_{name.upper()}", "").strip()
    return Runtime(deployer.DeployConfig(**required), deployer.SubprocessRunner())


def _expiry_ok(approved: Mapping[str, Any] | None, stamp: float) -> bool:
    """Whether an approval row names an approver AND is still inside its window.

    An unreadable ``expires_at`` (missing, ``None``, a string that is not a
    number) is NOT a valid approval: the restart must stay refused rather than
    crash the tick on a ``float("...")``.
    """
    if not isinstance(approved, Mapping) or not str(approved.get("approved_by") or "").strip():
        return False
    try:
        expires = float(approved.get("expires_at") or 0.0)
    except (TypeError, ValueError):
        return False
    return expires > float(stamp)


async def prepare(conn, entries, *, now: float, rows=None):
    """Key every restart/deploy decision and lower its tier only for a current approval.

    A restart decision is already keyed on ``restart:<host>:<service>`` by the
    decider (:func:`hive.cp.verify_deploy.decide_restarts`); this re-derives the
    key from the entry's own inputs so a hand-written or replayed decision is
    bound to the same approval row, and records in ``outcome.evidence`` the
    allow-list verdict, the key and whether an approval row exists.

    The tier is lowered to ``automatic`` only for an allow-listed unit AND a
    current approval: the executor refuses anything else as ``tier:needs_approval``,
    and the handler refuses it again (``restart_not_allowed`` /
    ``restart_approval_required``). ``job_id`` is always the restart key, so the
    executor's cooldown and the approval link to the same unit.

    The input entries are NEVER mutated: a copy of each entry (and of its
    ``inputs`` / ``outcome`` / ``outcome.evidence``) is returned, so a caller
    that keeps its own decisions (the runner logs them, the intake step may
    re-read them) sees exactly what it passed in. Every entry this function
    returns carries a stated tier -- ``automatic`` only where this function
    granted it, the entry's own tier when it already had one, otherwise
    ``needs_approval`` -- so no downstream gate ever has to guess.

    ``rows`` is accepted (the runner's decider shape) and unused here: lane B is
    refused by the decider, by the executor's gate and by the handler, not by
    this keying step.
    """
    del rows
    active = await approvals.active(conn, now)
    out: list[dict[str, Any]] = []
    for original in entries:
        entry = _copy_entry(original)
        out.append(entry)
        if entry.get("action") == ACT_RESTART_SERVICE:
            inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
            host = str(inputs.get("target_host") or inputs.get("host") or "").strip().lower()
            service = str(inputs.get("service") or "").strip()
            if not host or not service:
                # a restart we cannot key is never granted: force needs_approval,
                # so a replayed decision claiming "automatic" cannot pass the
                # executor's tier gate on the strength of a claim alone.
                entry["tier"] = "needs_approval"
                continue
            key = restart_key(host, service)
            entry["job_id"] = key
            allowlisted = is_restart_allowed(host, service)
            approved = approvals.approval_at(active, key, now=now) if allowlisted else None
            contract = approval_contract_refusal(approved, now) if allowlisted else "restart_not_allowed"
            if not contract and await _approval_already_spent(conn, key, approved):
                contract = "restart_approval_spent"
            valid = allowlisted and not contract
            outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
            evidence = dict(outcome.get("evidence") or {}) if isinstance(outcome.get("evidence"), Mapping) else {}
            evidence.update(
                {
                    "restart_key": key,
                    "allowlisted": allowlisted,
                    "approval_present": approved is not None,
                    "approval_valid": valid,
                    "approved_by": approval_for(approved) if valid else "",
                    "approval_required": True,
                    "approval_refusal": contract,
                }
            )
            entry["outcome"] = {**outcome, "evidence": evidence}
            # the tier is always stated: automatic only for an allow-listed unit
            # WITH a current approval, needs_approval for everything else, so the
            # executor's gate never has to guess and a manual restart still links
            # its approval through the job_id set above.
            if valid:
                entry["tier"] = "automatic"
                inputs["approved_by"] = approval_for(approved)
            else:
                entry["tier"] = "needs_approval"
                inputs.pop("approved_by", None)
            continue
        if entry.get("action") != "deploy":
            # not this function's decision to key: state its tier so the
            # executor's gate reads a value rather than "unknown".
            entry["tier"] = entry.get("tier") or "needs_approval"
            continue
        inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
        entry["inputs"] = inputs
        try:
            key = approval_key(inputs["integrate_tip"], inputs["deployed_head"])
        except (live_registry.Refused, KeyError):
            entry["tier"] = entry.get("tier") or "needs_approval"
            continue
        entry["job_id"] = key
        approved = approvals.approval_at(active, key, now=now)
        if _expiry_ok(approved, now):
            entry["tier"] = "automatic"
            inputs["approved_by"] = approval_for(approved)
        else:
            entry["tier"] = "needs_approval"
            inputs.pop("approved_by", None)
    return out


async def _approval_already_spent(conn: Any, key: str, approved: Mapping[str, Any] | None) -> bool:
    """Whether a restart already consumed this approval; ``False`` when the ledger cannot be read.

    ``prepare`` only lowers a tier; the handler re-reads the ledger and refuses a
    spent approval itself (fail closed there), so an unreadable ledger here costs
    one refused attempt, never a second restart.
    """
    issued = _approved_at(approved)
    if conn is None or issued is None:
        return False
    try:
        await restart_ledger.ensure_schema(conn)
        return await restart_ledger.approval_spent(conn, key, issued)
    except Exception as exc:  # noqa: BLE001 - the handler is the fail-closed check
        LOGGER.warning("restart ledger not read in prepare: %s: %s", type(exc).__name__, exc)
        return False


def _copy_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    """A shallow copy of a decision whose nested mappings are copied too.

    ``prepare`` stamps ``job_id`` / ``tier`` / ``outcome.evidence`` /
    ``inputs.approved_by``; doing that on the caller's dict would rewrite the
    decisions the runner already recorded. One level of nesting is enough: the
    only keys this module writes inside an entry are ``inputs`` and
    ``outcome.evidence`` (``evidence`` is never a top-level decision field).
    """
    copied = dict(entry)
    for name in ("inputs", "outcome"):
        value = copied.get(name)
        if isinstance(value, Mapping):
            copied[name] = dict(value)
    outcome = copied.get("outcome")
    if isinstance(outcome, dict) and isinstance(outcome.get("evidence"), Mapping):
        outcome["evidence"] = dict(outcome["evidence"])
    return copied


def _requested_row(entry: Mapping[str, Any]) -> str:
    """The row this restart was requested for, agreeing with ``retirement.decision_row``.

    A whitespace-only ``row_id`` is not a row: strip before falling back, so the
    evidence names the same row the parity report attributes coverage to.
    """
    from hive.cp import retirement

    return retirement.decision_row(entry)


def _expiry_at(approved: Mapping[str, Any] | None) -> float:
    """``expires_at`` as a float, or ``0.0`` when it is absent or unparseable.

    The same reading :func:`_expiry_ok` uses, so a decision that passed the gate
    can never build its evidence from a differently-parsed number.
    """
    if not isinstance(approved, Mapping):
        return 0.0
    try:
        return float(approved.get("expires_at") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def approval_for(approved: Mapping[str, Any] | None) -> str:
    """The approver named on a validated approval row (``""`` when there is none)."""
    return str((approved or {}).get("approved_by") or "").strip()


async def deploy(client, entry, row):
    runtime = get_runtime()
    if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = entry.get("inputs") or {}
    target, previous = str(inputs.get("integrate_tip") or ""), str(inputs.get("deployed_head") or "")
    key = approval_key(target, previous)
    if entry.get("job_id") != key:
        raise live_registry.Refused("deploy_approval_scope_mismatch")
    stamp = now()
    if not verify_deploy.deploy_window_open(stamp):
        raise live_registry.Refused("deploy_window")
    approved = await approval(key, stamp)
    if not approved or not approved.get("approved_by") or float(approved.get("expires_at") or 0) <= stamp:
        raise live_registry.Refused("approval_required")
    from hive.cp import effect_journal

    intent = {"target": target, "previous": previous, "actor": approval_for(approved)}
    prior = effect_journal.inspect_hook("deploy", [key], intent)
    actual = await asyncio.to_thread(
        runtime.runner.run, ("git", "rev-parse", "HEAD"), cwd=runtime.config.checkout, timeout=30
    )
    if prior is not None:
        if prior.get("outcome") not in {"deployed", "noop"}:
            raise live_registry.Refused("deployment_requires_reconciliation")
        if actual.ok and actual.stdout.strip() == target:
            return prior
        raise live_registry.Refused("deployed_head_requires_reconciliation")
    if not actual.ok or actual.stdout.strip() != previous:
        raise live_registry.Refused("deployed_head_changed")
    state = deployer.DeployState(
        target,
        previous,
        deployer.Lane("graeae-hive", auto_deploy=True, production=True),
        datetime.fromtimestamp(stamp, UTC),
        bus_idle=False,
        job_id=key,
    )
    # Existing executor owns announce, backup, merge, imports, restart, health,
    # read probes and rollback. No shell or network runs in dry-run mode.
    dispatch_key, prior = effect_journal.reserve_hook("deploy", [key], intent)
    if prior is not None:
        # A peer completed between our initial inspection and reservation. Let the
        # next tick verify its receipt against a fresh checkout read.
        raise live_registry.Refused("deployed_head_changed")
    report = await asyncio.to_thread(
        deployer.run_deployer, state, runtime.config, runtime.runner, None, mode=deployer.Mode.LIVE, approved=True
    )
    if report.outcome == "refused":
        if dispatch_key:
            effect_journal.discard_pending(effect_journal.store(), dispatch_key, intent)
        raise live_registry.Refused(report.reason)
    answer = report.to_dict()
    effect_journal.finish_hook(dispatch_key, answer)
    if report.outcome not in {"deployed", "noop"}:
        raise RuntimeError(f"deployment {report.outcome}; inspect local rollback note")
    return answer


# ── playbook action: restart one allow-listed unit (DOCTOR-RETIREMENT row 32) ──
# The doctor's restart allowlist, approval gate and SSH rate caps, moved here.
# Nothing is restartable until the operator names the exact ``host:unit`` pair;
# the production hosts, the bus and control-plane units and every lane-B unit
# are refused whatever the list says; every restart needs a fresh, single-use,
# operator-named approval for exactly that unit; restarts are rate-capped
# fleet-wide and per host from a durable ledger reserved BEFORE the effect; and
# lane B is told before and after on the coordination topic. The SSH runner is
# an injectable port, so unit tests never touch a host.
ACT_RESTART_SERVICE = "restart_service"
#: The allow-list: comma-separated ``host:unit`` pairs (``hydra:zeroclaw-worker@2``).
RESTART_UNITS_ENV = "HIVE_CP_RESTART_ALLOWED_UNITS"
#: The retired cross-product form (every listed host x every listed service).
#: Read only so a refusal can say it is ignored; it never allows anything.
LEGACY_RESTART_HOSTS_ENV = "HIVE_CP_RESTART_ALLOWED_HOSTS"
LEGACY_RESTART_SERVICES_ENV = "HIVE_CP_RESTART_ALLOWED_SERVICES"
#: Fleet-wide restarts per rolling hour (the doctor's ``MAX_SSH_PER_HOUR``).
RESTART_MAX_PER_HOUR_ENV = "HIVE_CP_RESTART_MAX_PER_HOUR"
DEFAULT_RESTART_MAX_PER_HOUR = 3
#: Seconds between two restarts on one host, any unit (the doctor's ``MIN_HOST_COOLDOWN``).
RESTART_HOST_COOLDOWN_ENV = "HIVE_CP_RESTART_HOST_COOLDOWN_S"
DEFAULT_RESTART_HOST_COOLDOWN_S = 1800.0
#: An approval older than this (since it was issued) no longer authorises a
#: restart, whatever its ``expires_at`` says: the doctor's grants lived at most
#: 900 s, and a restart approval is for one restart now, not a standing window.
RESTART_APPROVAL_MAX_AGE_ENV = "HIVE_CP_RESTART_APPROVAL_MAX_AGE_S"
DEFAULT_RESTART_APPROVAL_MAX_AGE_S = 900.0
#: Only an operator approves a restart (the doctor's ``operator:<identity>`` rule).
RESTART_APPROVER_PREFIX = "operator:"
#: Who is told before and after: the coordination topic, naming lane B's session.
RESTART_NOTICE_TOPIC = deployer.ANNOUNCE_TOPIC
RESTART_NOTICE_SESSION_ENV = "HIVE_CP_RESTART_NOTICE_SESSION"
DEFAULT_RESTART_NOTICE_SESSION = "jasonperlow-0a"
#: Optional agent URNs that also get a direct copy of each notice.
RESTART_NOTICE_TO_URNS_ENV = "HIVE_CP_RESTART_NOTICE_TO_URNS"
#: ``ssh`` installs :class:`SshRestartPort`; anything else leaves no live restart path.
RESTART_PORT_ENV = "HIVE_CP_RESTART_PORT"
RESTART_WINDOW_S = 3600.0
# one source (MIGRATION.md: the restart allowlist moved to the deployer side)
RESTART_BLOCKED_HOSTS = gates.RESTART_BLOCKED_HOSTS
#: Units no restart may ever target, on any host: the bus and the control plane
#: restart only through the deployer's own announced deploy, never this action.
PROTECTED_UNIT_PREFIXES = ("graeae-hive", "hive-cp-runner", "agent-bus", "hive-bus")
_SERVICE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.@-]{0,120}$")

LOGGER = logging.getLogger("hive.cp.live_deployer")


class RestartPort(Protocol):
    def restart(self, host: str, service: str) -> Mapping[str, Any]: ...


_PORT: RestartPort | None = None


def set_port(port: RestartPort | None) -> None:
    """Install the restart port (tests); ``None`` falls back to :func:`configured_port`."""
    global _PORT
    _PORT = port


def configured_port(env: Mapping[str, str] | None = None) -> RestartPort | None:
    """The port an operator enabled (``HIVE_CP_RESTART_PORT=ssh``), else ``None``."""
    source = os.environ if env is None else env
    if str(source.get(RESTART_PORT_ENV) or "").strip().lower() == "ssh":
        return SshRestartPort()
    return None


def _env_number(source: Mapping[str, str], name: str, default: float) -> float:
    """A non-negative number from the env; unset or blank is the default, junk is 0 (fail closed)."""
    raw = str(source.get(name) or "").strip()
    if not raw:
        return float(default)
    try:
        value = float(raw)
    except ValueError:
        return 0.0
    # NaN, inf and negatives are junk too: fail closed (``int(inf)`` would raise)
    return value if math.isfinite(value) and value >= 0 else 0.0


def restart_caps(env: Mapping[str, str] | None = None) -> dict[str, float]:
    """The rate caps and the approval age limit in force.

    An unreadable value is the restrictive reading: a junk per-hour cap is 0
    (no restarts), a junk approval age is 0 (no approval is fresh enough). A
    host cooldown that cannot be read keeps its default rather than 0, because
    0 there would mean "no cooldown".
    """
    source = os.environ if env is None else env
    cooldown_raw = str(source.get(RESTART_HOST_COOLDOWN_ENV) or "").strip()
    try:
        cooldown = float(cooldown_raw) if cooldown_raw else DEFAULT_RESTART_HOST_COOLDOWN_S
    except ValueError:
        cooldown = DEFAULT_RESTART_HOST_COOLDOWN_S
    if not math.isfinite(cooldown) or cooldown < 0:
        cooldown = DEFAULT_RESTART_HOST_COOLDOWN_S
    max_age = min(_env_number(source, RESTART_APPROVAL_MAX_AGE_ENV, DEFAULT_RESTART_APPROVAL_MAX_AGE_S), 3600.0)
    return {
        "max_per_hour": int(_env_number(source, RESTART_MAX_PER_HOUR_ENV, DEFAULT_RESTART_MAX_PER_HOUR)),
        "host_cooldown_s": cooldown,
        "approval_max_age_s": max_age,
    }


def _unit_name(service: str) -> str:
    """A unit as the allow-list compares it: stripped, ``.service`` dropped."""
    unit = str(service or "").strip()
    return unit[: -len(".service")] if unit.endswith(".service") else unit


def allowed_units(env: Mapping[str, str] | None = None) -> frozenset[tuple[str, str]]:
    """The ``(host, unit)`` pairs the operator listed in ``HIVE_CP_RESTART_ALLOWED_UNITS``.

    A malformed entry (no ``:``, an empty half, an unsafe unit name) is dropped,
    never widened: ``hydra`` alone allows no unit on hydra.
    """
    source = os.environ if env is None else env
    out: set[tuple[str, str]] = set()
    for part in str(source.get(RESTART_UNITS_ENV) or "").split(","):
        host, sep, unit = part.strip().partition(":")
        host, unit = host.strip().lower(), _unit_name(unit)
        if sep and host and unit and _SERVICE_RE.match(unit):
            out.add((host, unit))
    return frozenset(out)


def protected_unit_reason(service: str, env: Mapping[str, str] | None = None) -> str:
    """Why no restart may target this unit on any host ("" = not protected).

    The bus and the control plane (``graeae-hive*``, ``hive-cp-runner*``, ...)
    restart only through the deployer's announced deploy. A unit whose name
    carries a lane-B repository (riskyeats, etlantis, calliope, plus whatever
    ``HIVE_CP_LIVE_EXCLUDE_REPOS`` adds) belongs to the owner's lane and is never
    restarted by the control plane -- a substring match on purpose: refusing a
    unit by mistake costs a human click, restarting lane B's does not.
    """
    base = _unit_name(service).lower()
    stem = base.split("@", 1)[0]
    for prefix in PROTECTED_UNIT_PREFIXES:
        if stem == prefix or stem.startswith(prefix + "-") or stem.startswith(prefix + "."):
            return f"{base} is a bus/control-plane unit (never restarted by restart_service)"
    for repo in sorted(bus_client.excluded_repos(env)):
        if repo and repo in base:
            return f"{base} belongs to lane B ({repo}); lane B units are never restarted"
    return ""


def restart_allowed(host: str, service: str, env: Mapping[str, str] | None = None) -> str:
    """Why a restart is refused by the allowlist ("" = allowed).

    In order: both names present, a unit name the host may be handed, the
    production blocklist, the protected units, then the exact ``host:unit``
    pair in ``HIVE_CP_RESTART_ALLOWED_UNITS``.
    """
    source = os.environ if env is None else env
    name = str(host or "").strip().lower()
    unit = str(service or "").strip()
    if not name or not unit:
        return "restart_service needs host and service"
    if not _SERVICE_RE.match(unit):
        return f"service {unit!r} is not a safe unit name"
    if name in RESTART_BLOCKED_HOSTS:
        return f"{name} is in the restart blocklist"
    protected = protected_unit_reason(unit, source)
    if protected:
        return protected
    if (name, _unit_name(unit)) not in allowed_units(source):
        legacy = ""
        if (
            str(source.get(LEGACY_RESTART_HOSTS_ENV) or "").strip()
            or str(source.get(LEGACY_RESTART_SERVICES_ENV) or "").strip()
        ):
            legacy = (
                f" ({LEGACY_RESTART_HOSTS_ENV}/{LEGACY_RESTART_SERVICES_ENV} are retired and ignored: "
                "list each host:unit pair)"
            )
        return f"{name}:{_unit_name(unit)} is not in {RESTART_UNITS_ENV}{legacy}"
    return ""


def is_restart_allowed(host: str, service: str, env: Mapping[str, str] | None = None) -> bool:
    """Whether the allow-list PERMITS restarting this unit.

    The explicit boolean form of :func:`restart_allowed` (which returns the
    refusal TEXT, ``""`` == allowed). Callers that ask "may I?" use this; the
    double negative ``not restart_allowed(...)`` was read as an inverted gate
    by three reviewers, so the intent is spelled out here once.
    """
    return not restart_allowed(host, service, env)


def restart_target(host: str | None, env: Mapping[str, str] | None = None) -> tuple[dict | None, str]:
    """The connection spec for one restart target, or why there is not one.

    The restart allowlist table (fleet inventory + cixmini) lives in
    :mod:`hive.cp.gates`; this is the deployer's own view of it, for a
    :class:`RestartPort` implementation that must reach the host and for
    handlers that want the resolution order the doctor used: the blocklist
    first, then the table, then each entry's own configuration.
    """
    return gates.resolve_restart_target(host, dict(env) if env is not None else None)


def safe_unit_name(service: str) -> bool:
    """Whether a unit name may be handed to the host at all (the handler's own rule)."""
    return bool(_SERVICE_RE.match(str(service or "").strip()))


def restart_key(host: str, service: str) -> str:
    return f"restart:{str(host or '').strip().lower()}:{str(service or '').strip()}"


def _approved_at(approved: Mapping[str, Any] | None) -> float | None:
    if not isinstance(approved, Mapping):
        return None
    try:
        value = float(approved.get("approved_at"))
    except (TypeError, ValueError):
        return None
    return value if value == value and value > 0 else None


def approval_contract_refusal(
    approved: Mapping[str, Any] | None, stamp: float, env: Mapping[str, str] | None = None
) -> str:
    """Why this approval row does NOT authorise a restart now ("" = it does).

    The contract (the doctor's scoped grant, on the cp approvals table): the
    row names an approver, is inside its window, was issued by an
    ``operator:<identity>`` and is no older than ``HIVE_CP_RESTART_APPROVAL_MAX_AGE_S``.
    Single use is the ledger's half (:func:`hive.cp.restart_ledger.approval_spent`).
    """
    if not _expiry_ok(approved, stamp):
        return "restart_approval_required"
    approver = approval_for(approved)
    if not approver.startswith(RESTART_APPROVER_PREFIX) or len(approver) <= len(RESTART_APPROVER_PREFIX):
        return "restart_approval_not_operator"
    issued = _approved_at(approved)
    if issued is None:
        return "restart_approval_required"
    if float(stamp) - issued > restart_caps(env)["approval_max_age_s"]:
        return "restart_approval_stale"
    return ""


def notice_session(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    return str(source.get(RESTART_NOTICE_SESSION_ENV) or "").strip() or DEFAULT_RESTART_NOTICE_SESSION


def notice_urns(env: Mapping[str, str] | None = None) -> list[str]:
    source = os.environ if env is None else env
    return [part.strip() for part in str(source.get(RESTART_NOTICE_TO_URNS_ENV) or "").split(",") if part.strip()]


def restart_notice(phase: str, evidence: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    """The payload lane B reads before (``phase='before'``) and after a restart."""
    return {
        "kind": "cp_restart_notice",
        "phase": phase,
        "notify_session": notice_session(),
        "loop": "deployer",
        "action": ACT_RESTART_SERVICE,
        "restart_key": evidence.get("restart_key"),
        "target_host": evidence.get("target_host"),
        "service": evidence.get("service"),
        "approved_by": evidence.get("approved_by"),
        "requested_by": evidence.get("requested_by"),
        **extra,
    }


def post_notice(client: Any, payload: Mapping[str, Any]) -> list[str]:
    """Publish one notice on the coordination topic (plus direct copies); return the message ids.

    Raises when the broadcast cannot be posted: the caller decides whether that
    stops the restart (before) or is only recorded (after).
    """
    publish = getattr(client, "publish_message", None)
    if not callable(publish):
        raise live_registry.Refused("restart_notice_unavailable")
    ids = []
    answer = publish(RESTART_NOTICE_TOPIC, dict(payload))
    ids.append(str((answer or {}).get("id") or "") if isinstance(answer, Mapping) else "")
    for urn in notice_urns():
        try:
            direct = publish(RESTART_NOTICE_TOPIC, dict(payload), to_urn=urn)
            ids.append(str((direct or {}).get("id") or "") if isinstance(direct, Mapping) else "")
        except Exception as exc:  # noqa: BLE001 - the broadcast is the notice; a direct copy is extra
            LOGGER.warning("restart notice copy to %s failed: %s: %s", urn, type(exc).__name__, exc)
    return ids


async def restart_budget_refusal(conn: Any, *, key: str, host: str, approved_at: float, now: float) -> str:
    """Why the durable ledger refuses this restart now ("" = within every cap)."""
    caps = restart_caps()
    await restart_ledger.ensure_schema(conn)
    if await restart_ledger.approval_spent(conn, key, approved_at):
        return "restart_approval_spent"
    if await restart_ledger.attempts_since(conn, float(now) - RESTART_WINDOW_S) >= caps["max_per_hour"]:
        return "restart_rate_capped"
    last = await restart_ledger.last_attempt_on_host(conn, host)
    if last is not None and float(now) - last < caps["host_cooldown_s"]:
        return "restart_host_cooldown"
    return ""


async def restart_service(client, entry, row):
    """Restart one allow-listed unit, with a scoped approval; never lane B.

    The gates, in order: lane B (the row's flag, the decision's flag, or the
    repo itself), the allow-list (exact ``host:unit``, production hosts and
    protected units blocked), the approval contract for THIS exact
    ``restart:<host>:<service>`` (operator-named, inside its window, fresh,
    not already spent), the durable rate caps (fleet per hour, per host), and a
    configured port. A refusal raises :class:`live_registry.Refused`, so the
    executor records it as a gate (no budget spent, no failure cooldown)
    instead of hammering the host.

    Then the effect, in order: a ledger reservation (committed), the "before"
    notice to lane B on the coordination topic (a notice that cannot be posted
    aborts the reservation and refuses the restart), the port call, the ledger
    settle, and the "after" notice (recorded, never fatal: the restart already
    happened). A port failure raises, so the executor records a failed call.
    The response carries the evidence an operator needs to audit the restart.
    """
    # ``entry`` is validated before any attribute is read from it: a malformed
    # decision must reach the gates as a Refused, not as an AttributeError the
    # executor would record as a handler failure.
    if not isinstance(entry, Mapping):
        raise live_registry.Refused("restart_malformed_decision")
    if (
        (isinstance(row, Mapping) and (row.get("lane_b_excluded") or bus_client.exclusion_reason(row)))
        or entry.get("lane_b_excluded")
        or bool(entry.get("mode_override"))
    ):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    host = str(inputs.get("target_host") or inputs.get("host") or "").strip().lower()
    service = str(inputs.get("service") or "").strip()
    if restart_allowed(host, service):
        raise live_registry.Refused("restart_not_allowed")
    stamp = now()
    key = restart_key(host, service)
    approved = await approval(key, stamp)
    expires_at = _expiry_at(approved)  # parsed ONCE: gate and evidence agree
    contract = approval_contract_refusal(approved, stamp)
    if contract:
        raise live_registry.Refused(contract)
    issued = float(_approved_at(approved) or 0.0)
    port = _PORT if _PORT is not None else configured_port()
    if port is None:
        raise live_registry.Refused("restart_port_unavailable")
    evidence = {
        "restart_key": key,
        "target_host": host,
        "service": service,
        "approved_by": approval_for(approved),
        "approval_issued_at": issued,
        "approval_expires_at": expires_at,
        "requested_by": _requested_row(entry),
        "notify_session": notice_session(),
    }
    from hive.cp import effect_journal

    intent = {"host": host, "service": service, "approval_at": issued}
    prior = effect_journal.inspect_hook("restart", [key, issued], intent)
    if prior is not None:
        return prior
    # Short-lived store connections on purpose (review 2026-11-11): the ledger
    # row is reserved and COMMITTED on one connection, which is closed before
    # the notice and the SSH call (up to SshRestartPort.timeout_s); the settle
    # opens its own. No connection or transaction is held across the effect.
    async with cp_connection() as conn:
        refusal = await restart_budget_refusal(conn, key=key, host=host, approved_at=issued, now=stamp)
        if refusal:
            raise live_registry.Refused(refusal)
        try:
            ledger_id = await restart_ledger.reserve(
                conn,
                restart_key=key,
                host=host,
                service=service,
                approved_by=evidence["approved_by"],
                approval_at=issued,
                now=stamp,
            )
        except Exception as exc:  # noqa: BLE001 - no durable reservation, no restart
            LOGGER.warning("restart ledger reservation failed: %s: %s", type(exc).__name__, exc)
            raise live_registry.Refused("restart_ledger_unavailable") from exc
    evidence["ledger_id"] = ledger_id
    try:
        evidence["notice_before"] = await asyncio.to_thread(post_notice, client, restart_notice("before", evidence))
    except Exception as exc:  # noqa: BLE001 - lane B must hear it first, or nothing happens
        await _settle(ledger_id, restart_ledger.PHASE_ABORTED, str(exc))
        if isinstance(exc, live_registry.Refused):
            raise
        raise live_registry.Refused("restart_notice_failed") from exc
    dispatch_key, prior = effect_journal.reserve_hook("restart", [key, issued], intent)
    if prior is not None:
        return prior
    try:
        result = await asyncio.to_thread(port.restart, host, service)
    except Exception as exc:
        detail = f"{type(exc).__name__}: {exc}"
        await _settle(ledger_id, restart_ledger.PHASE_FAILED, detail)
        await _notice_after(client, evidence, ok=False, detail=detail)
        raise
    ok = not (isinstance(result, Mapping) and result.get("ok") is False)
    detail = _result_detail(result)
    await _settle(ledger_id, restart_ledger.PHASE_DONE if ok else restart_ledger.PHASE_FAILED, detail)
    evidence["notice_after"] = await _notice_after(client, evidence, ok=ok, detail=detail)
    if not ok:
        raise RuntimeError(f"restart of {service} on {host} failed: {detail}")
    answer = (
        {**result, "evidence": evidence} if isinstance(result, Mapping) else {"result": result, "evidence": evidence}
    )
    effect_journal.finish_hook(dispatch_key, answer)
    return answer


async def _settle(ledger_id: str, phase: str, detail: str) -> None:
    """Settle one reserved ledger row on its own short-lived connection."""
    async with cp_connection() as conn:
        await restart_ledger.settle(conn, ledger_id, phase=phase, detail=detail, now=now())


def _result_detail(result: Any) -> str:
    if isinstance(result, Mapping):
        for name in ("error", "stderr_tail", "active", "detail"):
            if result.get(name):
                return str(result[name])[:300]
        return "ok" if result.get("ok") is not False else "failed"
    return str(result or "")[:300]


async def _notice_after(client: Any, evidence: Mapping[str, Any], *, ok: bool, detail: str) -> Any:
    """Post the "after" notice off the event loop; a failure is logged and returned as text, never raised."""
    try:
        return await asyncio.to_thread(post_notice, client, restart_notice("after", evidence, ok=ok, detail=detail))
    except Exception as exc:  # noqa: BLE001 - the restart already happened; record, do not raise
        LOGGER.warning("restart after-notice failed: %s: %s", type(exc).__name__, exc)
        return f"failed: {type(exc).__name__}: {exc}"


class SshRestartPort:
    """``sudo systemctl restart`` over SSH to one allow-listed target (the doctor's recipe).

    The target comes from :func:`gates.resolve_restart_target` (fleet inventory,
    blocklist first). Key auth runs ``ssh -o BatchMode=yes``; a password-auth
    target goes through ``sshpass -e`` with the password in the ``SSHPASS``
    environment, never on a command line. A sudo password, when one is needed,
    is written to the remote ``sudo -S`` on stdin. After the restart the unit's
    ``systemctl is-active`` state is read back and returned.
    """

    timeout_s = 90.0

    def __init__(self, runner: Any = None):
        self._run = runner or subprocess.run

    def restart(self, host: str, service: str) -> Mapping[str, Any]:
        if restart_allowed(host, service):  # the port re-checks: it is the last thing before the host
            return {"ok": False, "error": "restart_not_allowed"}
        target, refusal = gates.resolve_restart_target(host)
        if target is None:
            return {"ok": False, "error": refusal}
        entry = gates.RESTART_TARGETS.get(target["host"]) or {}
        unit = shlex.quote(service)
        env = dict(os.environ)
        stdin = ""
        if target["auth"] == "password":
            password_env = str(entry.get("password_env") or "").strip()
            password = os.environ.get(password_env, "") if password_env else ""
            if not password:
                return {
                    "ok": False,
                    "error": f"{target['host']} is a password-auth target and "
                    + (f"{password_env} is not set" if password_env else "records no password_env"),
                }
            env["SSHPASS"] = password
            prefix = ["sshpass", "-e", "ssh", "-o", "PubkeyAuthentication=no"]
            remote = f"sudo -S -p '' systemctl restart -- {unit} && systemctl is-active -- {unit}"
            stdin = password + "\n"
        else:
            prefix = ["ssh", "-o", "BatchMode=yes"]
            key_file = str(os.environ.get("HIVE_CP_RESTART_SSH_KEY") or "").strip()
            if key_file:
                prefix += ["-i", key_file]
            sudo_password = os.environ.get("HIVE_CP_RESTART_SUDO_PASSWORD") or os.environ.get("DOCTOR_SUDO_PASSWORD")
            if sudo_password:
                remote = f"sudo -S -p '' systemctl restart -- {unit} && systemctl is-active -- {unit}"
                stdin = sudo_password + "\n"
            else:
                remote = f"sudo -n systemctl restart -- {unit} && systemctl is-active -- {unit}"
        argv = [
            *prefix,
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "ConnectTimeout=10",
            f"{target['user']}@{target['address']}",
            remote,
        ]
        try:
            done = self._run(argv, input=stdin, capture_output=True, text=True, timeout=self.timeout_s, env=env)
        except subprocess.TimeoutExpired:
            return {"ok": False, "error": f"ssh timeout to {target['host']}"}
        except OSError as exc:
            return {"ok": False, "error": f"ssh to {target['host']} failed: {type(exc).__name__}"}
        # Redact both streams: stdout may contain echoed input or shell errors
        # when the remote command fails, rather than an is-active state.
        credential = stdin.removesuffix("\n")
        stdout = (done.stdout or "").strip().splitlines()
        return {
            "ok": done.returncode == 0,
            "returncode": done.returncode,
            "host": target["host"],
            "service": service,
            "active": redact_values(stdout[-1], credential) if stdout else "",
            "stderr_tail": redact_values(done.stderr or "", credential)[-300:],
        }


live_registry.register("deployer", "deploy", deploy)
live_registry.register("deployer", ACT_RESTART_SERVICE, restart_service)
