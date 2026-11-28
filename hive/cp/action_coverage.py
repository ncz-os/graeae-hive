"""Which control-plane actions can run, and which a loop can decide but nothing executes (2026-11-11).

The operator's audit that day ("we keep running into things not being marked")
found four loops whose decide functions emitted actions with no executor: the
disposition loop's ``deploy`` (1287 decisions over 266 merged rows in 24 h),
the placer's ``withhold``, every pool-manager action and the reviewer's
``mark_merge_ready``. Each one was recorded every tick and could never happen.

This module is the guard that keeps that class from recurring:

* :data:`NON_ACTIONS` -- the actions that are observations by design (a loop
  records them, nothing executes them, no allow-list names them);
* :data:`APPLIED_IN_TICK` -- the ``(loop, action)`` pairs whose effect is
  written by the decide itself or pulled by a consumer, each with that
  consumer named (the pool manager's capacity target, which the fleet-ops
  reconciler reads from ``GET /v1/cp/capacity/<host>``, is the main one);
* :data:`KNOWN_GAPS` -- the ratchet: the pairs that are still decided with no
  handler, each with the reason it is not fixed yet. The test fails on a gap
  that is not listed here AND on a listed gap that is closed, so the list
  can only shrink;
* :func:`emitted_actions` -- what each loop's decide CAN emit, read from the
  source (dict literals and keyword arguments naming an ``action``, the
  disposition engine's ``_auto`` owners, and the declared dynamic sites);
* :func:`gaps` -- emitted minus handlers minus the two classifications above.

``python3 -m hive.cp.action_coverage`` prints the table and exits 1 on an
unlisted gap; ``--db <cp.db>`` also checks every (loop, action) pair the store
has ever seen (``decision_keys``), so production can be audited read-only.
"""

from __future__ import annotations

import ast
import enum
import importlib
import inspect
import sqlite3
import sys
import textwrap
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

#: Observations by design: recorded, never executed, never on an allow-list.
#: ``wait``/``decided``/``decision_pending`` are the loops' own "nothing to do";
#: ``ask_human`` is a question to a person (``bus_client.RECORD_ONLY_ACTIONS``);
#: ``withhold`` is the placer's "not offered: any worker may pull it / no free
#: host" (the job stays queued and a worker claims it); ``observe`` is a
#: read-failure note; ``not_implemented`` the hourly heartbeat of a loop with no
#: decider; ``set_mode`` the loop-control change record; ``skipped``,
#: ``would_run`` and ``""`` older observation spellings the bus router and the
#: board already treat as idle.
NON_ACTIONS: frozenset[str] = frozenset(
    {
        "",
        "wait",
        "decided",
        "decision_pending",
        "ask_human",
        "withhold",
        "observe",
        "not_implemented",
        "set_mode",
        "skipped",
        "would_run",
    }
)

#: ``(loop, action)`` -> who applies it. These are decided AND applied, just not
#: through a live handler: the decide writes the ledger the consumer reads, or
#: the record is the product (a dashboard figure). The executor treats them as
#: observations (no ``action_not_allowed`` refusal per tick).
APPLIED_IN_TICK: Mapping[tuple[str, str], str] = {
    ("pool_manager", "set_target_workers"): (
        "the decide writes pool_host_ledger (save_pool_ledger, live loop mode); the fleet-ops reconciler "
        "(gitops/zeroclaw/hive_workers_count.py --from-bus) pulls GET /v1/cp/capacity/<host> and applies it "
        "only when authoritative (host in HIVE_CP_POOL_LIVE_HOSTS)"
    ),
    ("pool_manager", "quarantine"): (
        "the decide writes the host_caps ledger (runner.apply_pool_quarantine); the placer and the claim "
        "path (placer_bus.prepare_claim) read it"
    ),
    ("pool_manager", "release_quarantine"): "same ledger as quarantine (runner.apply_pool_quarantine)",
    # ``set_slot_target`` left this table on 2026-11-11 (DOCTOR-RETIREMENT row 25): it has a handler in
    # hive/cp/live_pool.py that writes pool_host_ledger.slot_target, the column GET /v1/cp/capacity serves.
    ("pool_manager", "hold_authoring"): (
        "advisory route reserve over the reviewer-route ledger; the binding per-engine review floor is the "
        "bus claim path (role_slots pool_reserve on the coder pool, HIVE_LOCAL_ROUTE_CAPS per local "
        "reviewer engine), so this record changes no claim"
    ),
    ("pool_manager", "resume_authoring"): "the release of hold_authoring (advisory, same as hold_authoring)",
    ("cp_notify", "renotify"): (
        "the alert pseudo-loop's record of a re-notification hive.cp.alerts already sent in the tick"
    ),
    ("deployer", "rollback"): (
        "a deploy report outcome recorded after live_deployer.deploy ran the rollback itself "
        "(deployer.record_report): the record, not a request"
    ),
}

#: The ratchet. ``(loop, action)`` -> why it is still decided with no handler.
#: Shrink it; never grow it without a reason a reviewer accepts.
KNOWN_GAPS: Mapping[tuple[str, str], str] = {
    ("disposition", "mark_superseded"): (
        "engine rule for Triage.SUPERSEDED (doctor triage, no proof): reachable only on disposition-owned "
        "states and never recorded in production decision_keys through 2026-11-11; a close needs the "
        "superseded proof close_with_evidence already requires"
    ),
    ("disposition", "rerun_on_other_host"): (
        "engine worker-owned rule (empty delivery, loop timeout/crash, review fix overdue) reachable on "
        "disposition-owned states; never recorded in production through 2026-11-11; remedy_tick maps it to "
        "requeue_elsewhere only for class-remedy rows"
    ),
    ("disposition", "rerun_with_other_model_family"): (
        "engine worker-owned rule (empty delivery, fix exhausted); a requeue that changes family needs the "
        "models to avoid, which RowFacts does not carry (families only); never recorded in production"
    ),
    ("disposition", "split_task"): "engine worker-owned rule (fix exhausted, large diff): a planner job, not a requeue",
}


@dataclass(frozen=True)
class Source:
    """Where a loop's decisions are built: a module, optionally narrowed to functions.

    ``functions`` empty means the whole module. ``positional`` maps a helper's
    name to the index of its ``action`` argument (``verify_deploy._decision``).
    ``dynamic`` names module attributes holding the actions a dynamic emission
    site can take (``author_gap.EXECUTABLE``): resolved at runtime, never typed
    twice.
    """

    module: str
    functions: tuple[str, ...] = ()
    positional: Mapping[str, int] = field(default_factory=dict)
    dynamic: tuple[str, ...] = ()
    scan: bool = True


#: Every loop the runner ticks, and the code that builds its decisions.
SOURCES: Mapping[str, tuple[Source, ...]] = {
    "disposition": (
        Source("hive.cp.runner", ("decide_disposition", "supervisor_question_decisions")),
        Source("hive.cp.review_timers"),
        Source("hive.cp.remedy_tick"),
        # the dead-letter, protection and redo decisions are built by engine
        # helpers that pass these constants through variables
        Source(
            "hive.cp.disposition",
            dynamic=(
                "ACT_RESUBMIT_DEAD_LETTER",
                "ACT_REMOVE_DEAD_LETTER",
                "ACT_DLQ_NEEDS_REVIEW",
                "ACT_REMEDIATE_PROTECTION",
                "ACT_REDO_SAME_BRANCH",
            ),
            scan=False,
        ),
        # the v2 table's actions come from its map, never from a literal in the module
        # (its prior-action records spell the doctor's own "release_to_queue")
        Source("hive.cp.v2_rules", dynamic=("ACTION_MAP", "_UNKNOWN_ACTION"), scan=False),
    ),
    "merge_train": (
        Source("hive.cp.runner", ("decide_merge_lanes",)),
        # merge_lanes.decide_retarget answers with the engine's action for the
        # merge_ready row (merge / retarget), the mismatch module adds its own
        Source("hive.cp.disposition", dynamic=("Action.MERGE", "Action.RETARGET"), scan=False),
        Source("hive.cp.target_mismatch", dynamic=("ACT_RETARGET", "ACT_REBASE", "ACT_REBASE_ONTO"), scan=False),
    ),
    "reviewer": (
        Source("hive.cp.runner", ("decide_reviewer", "reroute_stuck_reviews")),
        # HeadDecision / ConvergenceAction carry these through variables
        Source(
            "hive.cp.reviewer",
            dynamic=("ACT_SUBMIT_REVIEW", "ACT_MERGE_READY", "ACT_FIX_ROUND", "ACT_CLOSE_FIX_ROUND"),
        ),
        Source("hive.cp.reviewer", dynamic=("ACT_ACCEPT_LOW_FINDINGS",), scan=False),
        Source("hive.cp.review_writeback"),
    ),
    "placer": (
        Source("hive.cp.runner", ("decide_placer", "_claimed_requeues", "read_failure_decision")),
        # the doctor's unclaimable-queued sweep (row 10): convert_pin_to_requirement
        Source("hive.cp.pin_conversion", ("decision",)),
    ),
    "pool_manager": (
        Source("hive.cp.runner", ("decide_pool_manager", "read_failure_decision")),
        Source("hive.cp.pool", ("PoolManager",)),
        # the doctor's disk pass (row 24): request_reap / drain_host / the escalation question
        Source("hive.cp.disk_pressure", ("decide",), positional={"_entry": 2}),
    ),
    "verifier": (Source("hive.cp.live_verifier", ("decide_verifier",)),),
    "deployer": (Source("hive.cp.verify_deploy", ("decide_deployer",), positional={"_decision": 2}),),
    "dlq_sweep": (
        Source(
            "hive.cp.dlq_sweep",
            dynamic=("ACT_RESUBMIT_DEAD_LETTER", "ACT_REMOVE_DEAD_LETTER", "ACT_DLQ_NEEDS_REVIEW"),
        ),
    ),
    "closure_sweep": (Source("hive.cp.closure_sweep"),),
    "continuation_sweep": (Source("hive.cp.continuation_sweep"),),
    "author_gap": (Source("hive.cp.author_gap", dynamic=("EXECUTABLE",)),),
    "triage": (Source("hive.cp.triage"),),
    "escalation": (Source("hive.cp.escalation", dynamic=("EXECUTABLE",)),),
}

#: The disposition engine's owners whose actions the disposition loop records
#: (``runner.decide_disposition``): its own, and the two owners that are not a
#: control-plane loop (a worker re-run, a person). Any other owner's action is
#: recorded only when the disposition loop has a handler for it.
DISPOSITION_RECORDED_OWNERS = frozenset({"DISPOSITION", "WORKER", "HUMAN"})


def _action_text(value: Any) -> str | None:
    """The recorded spelling of an evaluated action: an enum's ``.value``, a plain str, else None.

    ``str(member)`` is NOT the recorded value for a ``(str, Enum)`` mixin (it is
    ``"Action.X"``), so an enum is always read through ``.value``.
    """
    if isinstance(value, enum.Enum):
        value = value.value
    if isinstance(value, str):
        return str.__str__(value)
    return None


def _resolve(node: ast.AST, namespace: Mapping[str, Any]) -> list[str] | None:
    """The action string(s) an expression names, or ``None`` when it is dynamic.

    A constant, a conditional of two resolvable branches, or a name/attribute
    chain the module namespace evaluates (``ACT_X``, ``Action.X``,
    ``Action.X.value``, ``engine.Action.X.value``); anything else -- a local
    variable, a call -- is dynamic.
    """
    if isinstance(node, ast.Constant):
        return [node.value] if isinstance(node.value, str) else None
    if isinstance(node, ast.IfExp):
        body, other = _resolve(node.body, namespace), _resolve(node.orelse, namespace)
        if body is None or other is None:
            return None
        return body + other
    if not isinstance(node, (ast.Name, ast.Attribute)):
        return None
    try:
        value = eval(compile(ast.Expression(node), "<action>", "eval"), dict(namespace))  # noqa: S307
    except Exception:  # noqa: BLE001 - a local variable: dynamic
        return None
    text = _action_text(value)
    return None if text is None else [text]


def _scan_tree(tree: ast.AST, namespace: Mapping[str, Any], positional: Mapping[str, int]) -> tuple[set[str], int]:
    found: set[str] = set()
    dynamic = 0

    def note(expr: ast.AST) -> None:
        nonlocal dynamic
        names = _resolve(expr, namespace)
        if names is None:
            dynamic += 1
        else:
            found.update(names)

    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=False):
                if isinstance(key, ast.Constant) and key.value == "action" and value is not None:
                    note(value)
        elif isinstance(node, ast.Call):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if name == "add_argument":
                continue  # argparse's action="append"
            for keyword in node.keywords:
                if keyword.arg == "action":
                    note(keyword.value)
            if name in positional and len(node.args) > positional[name]:
                note(node.args[positional[name]])
    return found, dynamic


def _function_nodes(tree: ast.Module, names: Iterable[str]) -> list[ast.AST]:
    wanted = set(names)
    out: list[ast.AST] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.name in wanted:
            out.append(node)
    missing = wanted - {getattr(n, "name", "") for n in out}
    if missing:
        raise LookupError(f"action_coverage: source functions not found: {sorted(missing)}")
    return out


def _enum_member(node: ast.AST, enum: str) -> bool:
    """``node`` spells ``<enum>.<MEMBER>`` (the engine's own ``Loop.X`` / ``Action.Y``)."""
    return isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == enum


def _disposition_engine_actions(has_handler) -> set[str]:
    """The engine actions the disposition loop records (see :data:`DISPOSITION_RECORDED_OWNERS`)."""
    engine = importlib.import_module("hive.cp.disposition")
    tree = ast.parse(inspect.getsource(engine))
    out: set[str] = {engine.Action.ASK_HUMAN.value}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "_auto" and len(node.args) >= 3):
            continue
        owner, action = node.args[1], node.args[2]
        if not (_enum_member(owner, "Loop") and _enum_member(action, "Action")):
            continue  # only ``_auto(f, Loop.X, Action.Y, ...)`` names a recorded pair
        member = getattr(engine.Action, action.attr, None)
        if member is None:
            raise LookupError(f"action_coverage: disposition names Action.{action.attr}, which does not exist")
        value = member.value
        if owner.attr in DISPOSITION_RECORDED_OWNERS or has_handler("disposition", value):
            out.add(value)
    return out


def emitted_actions(loops: Iterable[str] | None = None) -> dict[str, set[str]]:
    """``{loop: actions its decide can emit}``, read from the source."""
    from hive.cp import live_registry

    out: dict[str, set[str]] = {}
    for loop in loops or SOURCES:
        actions: set[str] = set()
        for source in SOURCES.get(loop, ()):
            module = importlib.import_module(source.module)
            if source.scan:
                tree = ast.parse(textwrap.dedent(inspect.getsource(module)))
                nodes = _function_nodes(tree, source.functions) if source.functions else [tree]
                for node in nodes:
                    found, _dynamic = _scan_tree(node, vars(module), source.positional)
                    actions |= found
            for attr in source.dynamic:
                value: Any = module
                for part in attr.split("."):
                    value = getattr(value, part)
                if isinstance(value, enum.Enum):
                    value = value.value
                if isinstance(value, str):
                    value = [value]
                elif isinstance(value, Mapping):
                    value = list(value.values())
                actions |= {str(item) for item in value}
        if loop == "disposition":
            actions |= _disposition_engine_actions(lambda name, verb: live_registry.handler_for(name, verb) is not None)
        out[loop] = actions
    return out


def classify(loop: str, action: str) -> str:
    """``non_action`` | ``handler`` | ``applied_in_tick`` | ``known_gap`` | ``gap``."""
    from hive.cp import live_registry

    if action in NON_ACTIONS:
        return "non_action"
    if live_registry.handler_for(loop, action) is not None:
        return "handler"
    if (loop, action) in APPLIED_IN_TICK:
        return "applied_in_tick"
    if (loop, action) in KNOWN_GAPS:
        return "known_gap"
    return "gap"


def is_observation(loop: str, action: str) -> bool:
    """True when the executor should treat ``action`` as an observation for ``loop``."""
    return action in NON_ACTIONS or (loop, action) in APPLIED_IN_TICK


def gaps(emitted: Mapping[str, Iterable[str]] | None = None) -> list[tuple[str, str]]:
    """Every ``(loop, action)`` a decide can emit that nothing executes and nothing documents."""
    table = emitted if emitted is not None else emitted_actions()
    return sorted(
        (loop, action) for loop, actions in table.items() for action in actions if classify(loop, action) == "gap"
    )


def closed_known_gaps(emitted: Mapping[str, Iterable[str]] | None = None) -> list[tuple[str, str]]:
    """Listed gaps that are no longer gaps (handled now, or no longer emitted): the ratchet's other side."""
    table = emitted if emitted is not None else emitted_actions()
    from hive.cp import live_registry

    out = []
    for loop, action in KNOWN_GAPS:
        if action not in set(table.get(loop, ())) or live_registry.handler_for(loop, action) is not None:
            out.append((loop, action))
    return sorted(out)


def store_gaps(db_path: str) -> list[tuple[str, str, int]]:
    """``(loop, action, count)`` from a cp store's ``decision_keys`` with no handler and no classification."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        rows = conn.execute("SELECT loop, action, SUM(count) FROM decision_keys GROUP BY 1, 2").fetchall()
    finally:
        conn.close()
    return [
        (str(loop), str(action), int(n or 0)) for loop, action, n in rows if classify(str(loop), str(action)) == "gap"
    ]


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", help="also audit a cp store's decision_keys (read-only)")
    args = parser.parse_args(argv)
    from hive.cp import live_registry  # noqa: F401  (registers every loop's handlers)

    emitted = emitted_actions()
    for loop in sorted(emitted):
        for action in sorted(emitted[loop]):
            print(f"{loop:20} {action:34} {classify(loop, action)}")
    bad = gaps(emitted)
    stale = closed_known_gaps(emitted)
    for loop, action in bad:
        print(f"GAP: {loop}/{action} is decided and nothing executes it", file=sys.stderr)
    for loop, action in stale:
        print(f"CLOSED: {loop}/{action} is listed in KNOWN_GAPS but is no longer a gap", file=sys.stderr)
    rc = 1 if bad else 0
    if args.db:
        for loop, action, count in store_gaps(args.db):
            print(f"STORE GAP: {loop}/{action} seen {count}x in decision_keys", file=sys.stderr)
            rc = 1
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
