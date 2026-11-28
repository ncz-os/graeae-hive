"""Replay stored rows through the disposition engine without acting.

A replay case is the shape an operator can read off one job row: the legacy
``status`` and review marker, the triage class, the minutes the row has sat
in its state, and any extra facts the engine takes (attempts, families,
rebase_clean, ...). ``replay_case`` turns that into ``RowFacts``, runs
``decide`` and reports the disposition next to the expected one. Nothing
here writes a lifecycle or decisions row; ``POST /v1/cp/replay`` is a pure
function of its input plus a read of the rows it is asked about.

The engine itself is work item 2 (``hive/cp/disposition.py``). Until that
module lands, :func:`load_engine` falls back to the tested prototype in
``docs/control-plane/prototype/disposition.py.txt`` and installs it under the
same import name with its ``hivecp.*`` imports renamed, so the endpoint and
the tests exercise exactly the rules the design was proven on.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
import types
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from hive.cp.lifecycle import REVIEW_STATES, STATUS_STATES, derive_lifecycle_state

ENGINE_MODULE = "hive.cp.disposition"
PROTOTYPE = Path(__file__).resolve().parents[2] / "docs" / "control-plane" / "prototype" / "disposition.py.txt"

#: RowFacts fields a case may set under ``facts`` (sets arrive as lists).
SET_FACTS = ("families_tried", "hosts_tried")
SCALAR_FACTS = (
    "attempts",
    "has_commits",
    "diff_lines",
    "review_rounds",
    "worst_open_severity",
    "rebase_clean",
    "delta_is_code",
    "repo_class",
    "budget_left",
    "other_family_available",
    "other_host_available",
    "submitter",
    "repo_owner",
)


def load_engine() -> types.ModuleType:
    """Return the disposition engine module, installing the prototype if needed."""
    try:
        return importlib.import_module(ENGINE_MODULE)
    except ModuleNotFoundError as exc:
        if exc.name != ENGINE_MODULE:
            raise
    source = PROTOTYPE.read_text(encoding="utf-8").replace("hivecp.", "hive.cp.")
    module = types.ModuleType(ENGINE_MODULE)
    module.__file__ = str(PROTOTYPE)
    # dataclasses resolves the defining module through sys.modules while the
    # class body runs, so the module is registered before it executes.
    sys.modules[ENGINE_MODULE] = module
    try:
        exec(compile(source, str(PROTOTYPE), "exec"), module.__dict__)  # noqa: S102 (vendored, reviewed prototype)
    except Exception:
        sys.modules.pop(ENGINE_MODULE, None)
        raise
    return module


def _state_for(case: Mapping[str, Any], engine: types.ModuleType):
    explicit = case.get("state")
    if explicit is not None:
        try:
            return engine.State(explicit)
        except ValueError as exc:
            raise ValueError(f"unknown lifecycle state: {explicit!r}") from exc
    status = case.get("status")
    review_state = case.get("review_state")
    if status not in STATUS_STATES:
        raise ValueError(f"unknown job status: {status!r}")
    if review_state not in REVIEW_STATES:
        raise ValueError(f"unknown review state: {review_state!r}")
    return engine.State(derive_lifecycle_state(status, review_state))


def facts_from_case(case: Mapping[str, Any]):
    """Build the engine's RowFacts from one replay case (raises ValueError on bad vocab)."""
    engine = load_engine()
    state = _state_for(case, engine)
    triage_name = case.get("triage_class") or "unknown"
    try:
        triage = engine.Triage(triage_name)
    except ValueError as exc:
        raise ValueError(f"unknown triage class: {triage_name!r}") from exc
    extra: dict[str, Any] = {}
    facts = case.get("facts") or {}
    if not isinstance(facts, Mapping):
        raise ValueError("facts must be an object")
    for key, value in facts.items():
        if key in SET_FACTS:
            extra[key] = frozenset(str(v) for v in (value or ()))
        elif key in SCALAR_FACTS:
            extra[key] = value
        else:
            raise ValueError(f"unknown fact: {key!r}")
    return engine.RowFacts(
        str(case.get("id") or "row"), state, triage, age_min=float(case.get("age_min") or 0.0), **extra
    )


def replay_case(case: Mapping[str, Any]) -> dict[str, Any]:
    """Decide one case; ``matches`` compares against ``expected`` when present."""
    engine = load_engine()
    facts = facts_from_case(case)
    d = engine.decide(facts)
    expected = case.get("expected") or {}
    result = {
        "id": facts.job_id,
        "logjam": case.get("logjam"),
        "state": facts.state.value,
        "triage_class": facts.triage.value,
        "age_min": facts.age_min,
        "owner": d.owner.value,
        "action": d.action.value,
        "tier": d.tier.value,
        "waiting_for": d.waiting_for,
        "escalate_at_min": d.escalate_at_min,
        "reason": d.reason,
        "question": d.question,
        "human": d.human,
        "evidence": d.evidence,
        "expected": dict(expected) if expected else None,
    }
    result["matches"] = all(result.get(k) == v for k, v in expected.items()) if expected else None
    return result


def replay_cases(cases: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    results = [replay_case(c) for c in cases]
    return {
        "v": 1,
        "dry_run": True,
        "count": len(results),
        "mismatches": sum(1 for r in results if r["matches"] is False),
        "results": results,
    }
