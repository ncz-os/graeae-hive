"""Pure delivery/deployment proposals from observed facts.

The runner uses live_verifier for read-only build submissions. This module's
legacy delivery-integrity proposal remains available to direct callers.
Deployment proposals stay needs_approval here; the runner's live_deployer
adapter binds them to both full SHAs and lowers the tier only for a current
recorded approval. The executor remains explicitly disabled by default.

The deployer proposes work only outside 07:30–08:30 and 18:00–19:00 ET and
when the observed integrate tip differs from the deployed head. Missing or
unreadable facts produce an explicit skipped-loop reason.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from hive.cp import heads

LOOP_VERIFIER = "verifier"
LOOP_DEPLOYER = "deployer"

ACT_VERIFY_DELIVERY = "verify_delivery"
ACT_ASK_HUMAN = "ask_human"
ACT_DEPLOY = "deploy"
ACT_WAIT = "wait"

TIER_AUTOMATIC = "automatic"
TIER_APPROVAL = "needs_approval"

RULE_DELIVERY_UNVERIFIED = "delivery_unverified"
RULE_DELIVERY_INTEGRITY = "delivery_integrity"
RULE_DEPLOY_AVAILABLE = "deploy_available"
RULE_DEPLOY_WINDOW = "deploy_window"

#: The legacy doctor's restart actuator, now a deployer-loop action (HCP-03, 2026-11-08).
ACT_RESTART_SERVICE = "restart_service"
RULE_RESTART_REQUESTED = "restart_requested"
RULE_RESTART_NOT_ALLOWED = "restart_not_allowed"

#: Lifecycle states whose row claims a delivery to verify. A queued or claimed
#: row has nothing delivered; a deployed/closed row is finished.
DELIVERED_STATES = frozenset(
    {"needs-review", "awaiting_review", "review_changes_requested", "merge_ready", "merged"}
)

#: The fleet's frozen windows, in minutes from midnight America/New_York.
DEPLOY_FROZEN_WINDOWS = ((7 * 60 + 30, 8 * 60 + 30), (18 * 60, 19 * 60))
NY_ZONE = ZoneInfo("America/New_York")


def _text(value: Any) -> str:
    return str(value or "").strip()


def deploy_window_open(now: float) -> bool:
    """Whether a deploy may start at ``now`` (False inside a frozen window)."""
    moment = datetime.fromtimestamp(float(now), tz=NY_ZONE)
    minutes = moment.hour * 60 + moment.minute
    return not any(start <= minutes < end for start, end in DEPLOY_FROZEN_WINDOWS)


def _decision(job_id: Any, rule: str, action: str, tier: str, inputs: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "job_id": job_id,
        "rule": rule,
        "action": action,
        "tier": tier,
        "inputs": dict(inputs),
        "outcome": {},
    }


def _facts(row: Mapping[str, Any], reader: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None) -> dict[str, Any]:
    """The facts for one row: the injected reader's answer, else the row's own.

    An unreadable reader is "no facts"; without a reader the projected facts
    answer instead (2026-11-11, INBOX item 24's gap): ``runner.delivered_run_facts``
    backfills ``remote_sha`` onto the lifecycle row, so the head-vs-remote arm
    no longer waits for a facts reader.
    """
    if reader is None:
        remote = _text(row.get("remote_sha")) if isinstance(row, Mapping) else ""
        return {"remote_sha": remote} if remote else {}
    try:
        value = reader(row)
    except Exception:  # noqa: BLE001 - a facts read never aborts the loop
        return {}
    return dict(value) if isinstance(value, Mapping) else {}


def decide_verifier(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float = 0.0,
    delivery_facts: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """The verifier's decisions; ``(decisions, None)`` (it never skips the loop).

    ``now`` is accepted for the tick call shape (nothing here is time-based).
    """
    del now  # the verifier's facts are all per-row
    out: list[dict[str, Any]] = []
    for row in rows:
        if _text(row.get("state")) not in DELIVERED_STATES:
            continue
        facts = _facts(row, delivery_facts)
        # the delivered head wins (hive.cp.heads, 2026-11-07): head_sha is the
        # tip a later push moved and may never be read as "the head delivered".
        head = _text(heads.judged_head(row) or facts.get("head_sha")).lower()
        remote = _text(facts.get("remote_sha")).lower()
        inputs: dict[str, Any] = {
            "head_sha": head or None,
            "remote_sha": remote or None,
            "repo": _text(row.get("repo")) or None,
            "branch": _text(row.get("head_branch")) or None,
            "status": _text(row.get("status")) or None,
            "evidence": "the row's own delivery facts",
        }
        if head and remote and head != remote:
            out.append(
                _decision(row.get("job_id"), RULE_DELIVERY_INTEGRITY, ACT_ASK_HUMAN, TIER_APPROVAL, inputs)
            )
            continue
        verified = row.get("delivered_remote_verified") is True or facts.get("remote_verified") is True
        if not verified:
            out.append(
                _decision(row.get("job_id"), RULE_DELIVERY_UNVERIFIED, ACT_VERIFY_DELIVERY, TIER_APPROVAL, inputs)
            )
    return out, None


def _blocked_hosts() -> frozenset[str]:
    from hive.cp import gates

    return gates.RESTART_BLOCKED_HOSTS


def _restart_evidence(
    host: str, service: str, allowed: bool, env: Mapping[str, str] | None
) -> dict[str, Any]:
    """What an operator needs to see on a restart decision, whatever its tier."""
    return {
        "target_host": host,
        "service": service,
        "restart_key": f"restart:{host}:{service}" if host else "",
        "allowlisted": allowed,
        "allowlist_env": "HIVE_CP_RESTART_ALLOWED_UNITS",
        "approval_required": True,
        "blocked_hosts": tuple(sorted(_blocked_hosts())),
    }


def decide_restarts(
    rows: Iterable[Mapping[str, Any]],
    *,
    env: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """One ``restart_service`` decision per row whose result ASKS for a restart.

    The legacy doctor's restart action (``action_restart_service``) was a
    playbook actuator the SOP called directly: allow-list the unit, require an
    operator approval, then SSH. It is now a loop decision, so the split is the
    same as every other action -- this function DECIDES, the ``restart_service``
    handler in :mod:`hive.cp.live_deployer` EXECUTES through its injectable
    port, and the executor's gates (tier, allow-list, lane B, cooldown, budget)
    apply unchanged.

    The request comes from the row itself: ``result.restart`` (or a
    ``restart_service`` / ``triage.restart`` block) naming ``target_host`` and
    ``service``. A pending ``doctor_next.reason == "restart_service"`` counts too.
    Nothing else is a restart request -- no row, no restart.

    The tier is ALWAYS ``needs_approval``: a restart is a privileged action and
    the decider never grants it. The executor therefore records the decision and
    does not run it; ``hive.cp.live_deployer.prepare`` lowers the tier to
    ``automatic`` only when the operator has allow-listed that exact
    ``host:unit`` pair (``HIVE_CP_RESTART_ALLOWED_UNITS``) AND a current,
    operator-named, unspent approval row exists for ``restart:<host>:<service>`` -- and the
    handler checks the allow-list and the approval row once more before it
    touches the port. A lane-B row is never a decision here (and would be
    refused by the executor and the handler too). Every decision carries its
    allow-list verdict, its key and the approval requirement in
    ``outcome.evidence``, plus a refusal reason when the unit is not allow-listed.
    """
    from hive.cp import live_deployer

    out: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        request = _restart_request(row)
        if request is None:
            continue
        host, service = request
        if _lane_b(row):
            continue
        # a unit name the host itself would refuse is never a decision: it would
        # build a job_id around a name no handler may execute.
        if not live_deployer.safe_unit_name(service):
            continue
        refusal = live_deployer.restart_allowed(host, service, env)  # "" == allow-listed
        job_id = live_deployer.restart_key(host, service) if host and service else str(row.get("job_id") or "")
        # The decider never grants a restart: the tier stays needs_approval and
        # ``hive.cp.live_deployer.prepare`` lowers it only for an allow-listed unit
        # WITH a current approval row (and the handler checks the row again).
        entry = _decision(
            job_id,
            RULE_RESTART_REQUESTED if not refusal else RULE_RESTART_NOT_ALLOWED,
            ACT_RESTART_SERVICE,
            TIER_APPROVAL,
            {"target_host": host, "service": service, "row_id": str(row.get("job_id") or row.get("id") or "")},
        )
        entry["outcome"] = {
            "evidence": {
                **_restart_evidence(host, service, not refusal, env),
                "requested_by": str(row.get("job_id") or row.get("id") or ""),
                "refusal": refusal,
            }
        }
        out.append(entry)
    return out


#: Where a row records that it wants a unit restarted.
_RESTART_KEYS = ("restart", "restart_service")


def _restart_request(row: Mapping[str, Any]) -> tuple[str, str] | None:
    """``(host, service)`` when the row asks for a restart, else ``None``."""
    result = row.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except (TypeError, ValueError):
            result = {}
    result = result if isinstance(result, Mapping) else {}
    triage = result.get("triage") if isinstance(result.get("triage"), Mapping) else {}
    for source in (result, triage):
        for key in _RESTART_KEYS:
            block = source.get(key) if isinstance(source, Mapping) else None
            if isinstance(block, Mapping):
                # the host is normalised (it is matched against a lower-cased
                # allow-list); the unit is NOT: a unit name is case-sensitive on
                # the host, so lowercasing it would address a different unit.
                host = _text(block.get("target_host") or block.get("host")).lower()
                service = _text(block.get("service"))
                if host and service:
                    return host, service
    nxt = result.get("doctor_next") if isinstance(result.get("doctor_next"), Mapping) else {}
    if _text(nxt.get("reason")) == ACT_RESTART_SERVICE:
        host = _text(nxt.get("target_host") or nxt.get("host")).lower()  # unit stays case-sensitive
        service = _text(nxt.get("service"))
        if host and service:
            return host, service
    return None


def _lane_b(row: Mapping[str, Any]) -> bool:
    """Whether the row belongs to a repository no live action may touch."""
    from hive.cp import bus_client

    return bool(row.get("lane_b_excluded")) or bus_client.exclusion_reason(row) == bus_client.LANE_B_REASON


def decide_deployer(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    deploy_facts: Callable[[], Mapping[str, Any]] | None = None,
    restart_env: Mapping[str, str] | None = None,
    ancestor_check: Callable[[str, str], bool] | None = None,
    restart_rows: Iterable[Mapping[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """The deployer's decisions: restarts the rows ask for, then the deploy proposal.

    ``restart_rows`` are the rows a restart request is read from (``result.restart``); unset, ``rows``. The
    tick passes the BUS rows (2026-11-12): its ``rows`` are lifecycle rows, which carry no ``result``, so a
    request on a job row was never seen there.

    A deploy is still needs_approval every time: the decision says "a deploy is
    available (or the window just closed)" and a human takes it. ``deploy_facts``
    is required by the runner to wire this decider at all; when it answers
    incomplete facts the loop reports why and decides nothing -- and, because a
    restart request is per row and not per lane, the restart decisions are
    still made on that path.

    ``deploy`` is proposed only when the tip holds commits the deployed head
    lacks (INBOX 24): proposing on mere inequality could revert a checkout that
    is ahead or diverged. The ancestry fact comes from ``ancestor_check(deployed,
    tip)`` when one is wired (the tick's git callable, same convention as
    disposition), else from the facts file's ``tip_has_new_commits`` flag (the
    timer runs git where the runner cannot), else the legacy ``tip != deployed``
    heuristic stands -- no signal at all keeps today's behaviour. A wired check
    that FAILS never authorises a deploy: unknown from a broken check is not
    the same as absent.
    """
    restarts = decide_restarts(rows if restart_rows is None else restart_rows, env=restart_env)
    try:
        value = deploy_facts() if deploy_facts is not None else {}
    except Exception:  # noqa: BLE001 - a facts read never aborts the loop
        value = {}
    facts = dict(value) if isinstance(value, Mapping) else {}
    tip = _text(facts.get("integrate_tip"))
    deployed = _text(facts.get("deployed_head"))
    if not tip or not deployed:
        return restarts, "deploy facts are incomplete (integrate_tip and deployed_head are both required)"
    if tip == deployed:
        return restarts, None
    advance: bool | None = None
    checked = False
    if ancestor_check is not None:
        checked = True
        try:
            advance = bool(ancestor_check(deployed, tip))
        except Exception:  # noqa: BLE001 - a broken check may never stand in for "yes"
            advance = None
    else:
        flag = facts.get("tip_has_new_commits")
        if isinstance(flag, bool):
            checked = True
            advance = flag
    if checked and advance is None:
        return restarts, "the ancestor check failed; deploy is not proposed"
    if advance is False:
        return restarts, "the tip has no commits the deployed head lacks"
    inputs = {
        "integrate_tip": tip,
        "deployed_head": deployed,
        "tip_has_new_commits": advance is not False,
        "window_open": deploy_window_open(now),
    }
    if not deploy_window_open(now):
        return [*restarts, _decision(None, RULE_DEPLOY_WINDOW, ACT_WAIT, TIER_AUTOMATIC, inputs)], None
    return [*restarts, _decision(None, RULE_DEPLOY_AVAILABLE, ACT_DEPLOY, TIER_APPROVAL, inputs)], None
