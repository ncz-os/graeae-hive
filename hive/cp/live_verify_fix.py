"""Verification fix round: a failed verification becomes ONE fix job (2026-11-11).

A review-approved row whose verification at its exact head fails more tests than its base
(``tests_head.failed > tests_base.failed``; the merge gate's standing refusal
``verification_not_passed`` in :mod:`hive.cp.approvals`) used to sit in ``merge_ready`` for ever:
nothing turned the measurement into work. On 2026-11-11 the orchestrator dispatched 17 such fix
jobs by hand. This module is that rule in the control plane, the verifier loop's
``submit_verify_fix`` decision and its live handler.

The decision (pure, :func:`decide`) is made only for a row that is

* ``merge_ready`` and approved the way the merge gate counts it (the runner injects the gate's own
  predicate: review evidence, tier quorum, not an advisory approve);
* verified at the head it is judged at, with a measured regression (``runner.suite_verdict``);
* not lane B, not a report row, and not held by another row of its branch (one open build row per
  work item, :mod:`hive.cp.branch_items`: a fix already writing the branch holds it).

It is idempotent and bounded:

* ONE fix job per (row, head): an executed submission for the pair in the durable decisions table
  (:func:`load_history`) holds later ticks while the child is live, delivered or unknown.
  An explicitly failed/cancelled/dead-letter child, or a done child without a new head, releases that hold; its replacement uses
  a stable retry key and still consumes the branch's fix budget;
* at most ``HIVE_VERIFY_FIX_MAX_ROUNDS`` (default 2) fix rounds per work item ``(repo, branch)``:
  each round pushes a new head, which the fix job itself delivers, so the cap is counted over the
  branch, never over one row; at the cap the row asks ONE question (``needs_approval``).

The job is a same-branch authoring job (``build:zeroclaw`` on the delivered branch, parent = the
row, base = the row's target). It names the tests failing on head and not on base
(``tests_head.failures`` minus ``tests_base.failures``) and asks for proof per test first: a test that
also fails on the base, or only because of the host, is not a regression. Routing is the existing
worker ladder (``HIVE_ZODER_LADDER``, local coder first; the MiniMax/MiMo/Muse/DeepSeek gates live
in the worker): a light or standard row's first round is unpinned, a heavy or critical row (or a
second round) starts on the first API rung (``HIVE_VERIFY_FIX_API_MODEL``, default
``MiniMax-M3.1-Flash``; the worker substitutes when MiniMax is held).

Inert until ``submit_verify_fix`` joins ``HIVE_CP_LIVE_ACTIONS_VERIFIER``. Kill switches:
``HIVE_VERIFY_FIX=0`` (no decision at all), ``HIVE_CP_LIVE_VERIFY_FIX=0`` (the handler refuses).
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from hive import review_policy
from hive.cp import bus_client, heads, live_registry

LOOP = "verifier"
ACT_VERIFY_FIX = "submit_verify_fix"

RULE_REGRESSION = "verification_regression"
RULE_SUBMITTED = "verify_fix_submitted"
RULE_CAP = "verify_fix_cap"
RULE_NOT_APPROVED = "verify_fix_awaits_approval"

DECIDE_ENV = "HIVE_VERIFY_FIX"
HANDLER_ENV = "HIVE_CP_LIVE_VERIFY_FIX"
MAX_ROUNDS_ENV = "HIVE_VERIFY_FIX_MAX_ROUNDS"
API_MODEL_ENV = "HIVE_VERIFY_FIX_API_MODEL"
#: The deployment's git remote base (e.g. an ssh URL ending in ``/git``); unset = the brief names no URL.
GIT_BASE_ENV = "HIVE_VERIFY_FIX_GIT_BASE"
DEFAULT_MAX_ROUNDS = 2
DEFAULT_API_MODEL = "MiniMax-M3.1-Flash"
#: How far back the durable history is read (a branch older than this has long left the merge train).
HISTORY_WINDOW_S = 14 * 86400.0
#: Marker in the job description (dashboards, the hand-dispatch audit).
MARKER = "[verify-fix]"
#: Tiers whose first fix round starts on the API rung instead of the local coder.
API_FIRST_TIERS = frozenset({review_policy.HEAVY, review_policy.CRITICAL})
#: Rows that deliver nothing are never fixed.
_REPORT_KINDS = ("review:", "verify:", "triage:")
_OFF = ("0", "off", "false", "no")
MAX_NAMES = 60


def _text(value: Any) -> str:
    return str(value or "").strip()


def _switch(name: str, env: Mapping[str, str] | None) -> bool:
    source = os.environ if env is None else env
    return _text(source.get(name, "1")).lower() not in _OFF


def enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_VERIFY_FIX`` (default on): off records no decision at all."""
    return _switch(DECIDE_ENV, env)


def handler_enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_CP_LIVE_VERIFY_FIX`` (default on; the allow-list is still the gate)."""
    return _switch(HANDLER_ENV, env)


def max_rounds(env: Mapping[str, str] | None = None) -> int:
    source = os.environ if env is None else env
    try:
        value = int(_text(source.get(MAX_ROUNDS_ENV)))
    except ValueError:
        return DEFAULT_MAX_ROUNDS
    return value if value >= 1 else DEFAULT_MAX_ROUNDS


def api_model(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    return _text(source.get(API_MODEL_ENV)) or DEFAULT_API_MODEL


def _same(left: Any, right: Any) -> bool:
    a, b = _text(left).lower(), _text(right).lower()
    if len(a) < 7 or len(b) < 7:
        return False
    return a.startswith(b) or b.startswith(a)


def _names(block: Any) -> list[str] | None:
    raw = block.get("failures") if isinstance(block, Mapping) else None
    if not isinstance(raw, list):
        return None
    return [_text(name) for name in raw if _text(name)]


def regression(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The measured regression at the row's judged head, or ``None``.

    A hard failure is a regression even without comparable counts. Otherwise both sides must be measured,
    the head must have run something, and it must have failed MORE than the base. The new failures are the head's failing names minus the
    base's; ``names_recorded`` is false when either list is missing (the job then diffs the sets itself).
    """
    head = heads.judged_head(row)
    if not head or not _same(row.get("verified_head"), head):
        return None
    base, tip = row.get("tests_base"), row.get("tests_head")
    if not isinstance(tip, Mapping):
        return None
    base = base if isinstance(base, Mapping) else {}
    try:
        base_failed, head_failed, head_passed = int(base["failed"]), int(tip["failed"]), int(tip["passed"])
    except (KeyError, TypeError, ValueError):
        if not tip.get("hard_failed"):
            return None
        base_failed = head_failed = head_passed = None
    if not tip.get("hard_failed") and (head_passed <= 0 or head_failed <= base_failed):
        return None
    base_names, head_names = _names(base), _names(tip)
    recorded = base_names is not None and head_names is not None
    new = sorted(set(head_names or []) - set(base_names or [])) if recorded else []
    return {
        "head": head.lower(),
        "base_counts": {"passed": base.get("passed"), "failed": base_failed},
        "head_counts": {"passed": head_passed, "failed": head_failed, "hard_failed": tip.get("hard_failed")},
        "new_failures": new,
        "names_recorded": recorded,
    }


@dataclass
class History:
    """What the durable decisions table says about executed fix submissions."""

    #: (job_id, head[:12]) -> the fix job id the bus answered
    by_row_head: dict[tuple[str, str], str] = field(default_factory=dict)
    #: (repo, branch) -> distinct (head, child) submissions, including terminal attempts
    by_branch: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    children: set[str] = field(default_factory=set)
    child_heads: dict[str, str] = field(default_factory=dict)

    def rounds(self, repo: str, branch: str) -> int:
        return len(self.by_branch.get((repo, branch), ()))


def _loads(text: Any) -> dict[str, Any]:
    if isinstance(text, Mapping):
        return dict(text)
    try:
        value = json.loads(text or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def history_from_records(records: Iterable[tuple[Any, Any, Any]]) -> History:
    """A :class:`History` from ``(job_id, inputs_json, outcome_json)`` of LIVE ``submit_verify_fix`` decisions.

    Only an executed submission counts (``executed: true``): a refusal or a failed call submitted nothing.
    """
    out = History()
    for job_id, inputs_json, outcome_json in records:
        outcome = _loads(outcome_json)
        if outcome.get("executed") is not True:
            continue
        inputs = _loads(inputs_json)
        response = outcome.get("response") if isinstance(outcome.get("response"), Mapping) else {}
        head = _text(inputs.get("head") or response.get("head")).lower()[:12]
        repo, branch = _text(inputs.get("repo")), _text(inputs.get("head_branch"))
        if not head:
            continue
        child = _text(response.get("id")) or "submitted"
        out.by_row_head[(_text(job_id), head)] = child
        out.children.add(child)
        out.child_heads[child] = head
        if repo and branch:
            out.by_branch.setdefault((repo, branch), set()).add(f"{head}:{_text(response.get('id'))}")
    return out


async def load_history(conn, *, now: float, window_s: float = HISTORY_WINDOW_S) -> History:
    """The executed fix submissions of the last ``window_s``; an unreadable table is an EMPTY history
    only for the decide's wait rules -- the bus idempotency key still holds a duplicate of an open job."""
    cursor = await conn.execute(
        "SELECT job_id, inputs_json, outcome_json FROM decisions WHERE loop = ? AND action = ? AND mode = 'live' "
        "AND created_at >= ? ORDER BY created_at, id",
        (LOOP, ACT_VERIFY_FIX, float(now) - float(window_s)),
    )
    fetched = cursor.fetchall()
    if hasattr(fetched, "__await__"):
        fetched = await fetched
    return history_from_records(list(fetched or []))


def terminal_children(history: History, rows: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """Release terminal attempts, including done children that delivered no new head."""
    child_heads = {**history.child_heads, **{child: head for (_, head), child in history.by_row_head.items()}}
    released = {}
    for row in rows:
        child = str(row.get("job_id") or row.get("id") or "")
        if child not in history.children and child not in child_heads:
            continue
        status = row.get("status")
        if status in {"failed", "cancelled", "dead-letter"}:
            released[child] = str(status)
        elif status == "done" and child in child_heads:
            result = row.get("result") if isinstance(row.get("result"), Mapping) else {}
            head = _text(row.get("delivered_head") or row.get("head_sha") or result.get("head_sha") or result.get("remote_sha"))
            if not head or _same(head, child_heads[child]):
                released[child] = "done_unchanged_head"
    return released


def route_models(tier: str, round_no: int, env: Mapping[str, str] | None = None) -> list[str] | None:
    """``preferred_models`` for the fix job: ``None`` (the worker ladder from the local coder) for a light or
    standard row's first round; the first API rung for a heavy/critical row or any later round."""
    if round_no > 1 or str(tier or "").strip().lower() in API_FIRST_TIERS:
        return [api_model(env)]
    return None


def _excluded(row: Mapping[str, Any]) -> bool:
    return row.get("lane_b_excluded") is True or bool(bus_client.exclusion_reason(row))


def _entry(
    job_id: str,
    inputs: dict[str, Any],
    rule: str,
    action: str = "wait",
    tier: str = "automatic",
    outcome: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "job_id": job_id,
        "rule": rule,
        "action": action,
        "tier": tier,
        "inputs": inputs,
        "outcome": dict(outcome or {}),
    }


def decide(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    history: History,
    approved: Callable[[Mapping[str, Any]], bool],
    holders: Mapping[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
    terminal_children: Mapping[str, str] | set[str] | None = None,
) -> list[dict[str, Any]]:
    """One entry per merge_ready row with a measured regression at its judged head (nothing for any other row)."""
    cap = max_rounds(env)
    holders = holders or {}
    out: list[dict[str, Any]] = []
    for row in rows:
        if _text(row.get("state")) != "merge_ready":
            continue
        if _text(row.get("kind")).startswith(_REPORT_KINDS) or _excluded(row):
            continue
        found = regression(row)
        if found is None:
            continue
        job_id = _text(row.get("job_id") or row.get("id"))
        repo, branch = _text(row.get("repo")), _text(row.get("head_branch"))
        target = _text(row.get("target_branch") or row.get("base_branch"))
        head = found["head"]
        tier = review_policy.tier_of(row)
        inputs: dict[str, Any] = {
            "repo": repo or None,
            "head_branch": branch or None,
            "base_branch": target or None,
            "head": head,
            "tier": tier,
            **{k: v for k, v in found.items() if k != "head"},
        }

        if not job_id or not repo or not branch or not target:
            continue
        submitted = history.by_row_head.get((job_id, head[:12]))
        if submitted and submitted not in (terminal_children or set()):
            out.append(_entry(job_id, inputs, RULE_SUBMITTED, outcome={"fix_job": submitted}))
            continue
        if submitted:
            inputs["retry_of"] = submitted
            if isinstance(terminal_children, Mapping):
                inputs["retry_reason"] = terminal_children.get(submitted)
        holder = holders.get(job_id)
        if holder is not None:
            inputs["holder"] = getattr(holder, "job_id", None)
            out.append(_entry(job_id, inputs, getattr(holder, "rule", "branch_held")))
            continue
        if not approved(row):
            # a weak or contradicted approve goes back to review first; a fix now would be reviewed twice
            out.append(_entry(job_id, inputs, RULE_NOT_APPROVED))
            continue
        done = history.rounds(repo, branch)
        inputs["round"] = done + 1
        inputs["max_rounds"] = cap
        if done >= cap:
            question = (
                f"{job_id}: verification of {head[:12]} on {branch} still has a regression against {target} "
                f"({found['head_counts']['failed']} vs {found['base_counts']['failed']}) after {done} fix round(s); "
                "fix by hand, close, or allow one more round?"
            )
            out.append(
                _entry(
                    job_id, inputs, RULE_CAP, "ask_human", "needs_approval", {"human": "operator", "question": question}
                )
            )
            continue
        inputs["preferred_models"] = route_models(tier, done + 1, env)
        out.append(_entry(job_id, inputs, RULE_REGRESSION, ACT_VERIFY_FIX))
    return out


RULES_TEXT = (
    "RULES: work only in your job workspace (~/hive-workspaces/<job_id>); never /tmp or any tmpfs; never touch existing "
    "clones; commit onto the HEAD BRANCH (already on ARGONAS) and push to ARGONAS only; no GitHub/GitLab/PR actions; "
    "commit as the repository's configured author; no AI attribution or Co-Authored-By; never --no-verify; never git add -A; "
    "never git stash. Run ruff on files you touch. Get a structured zoder review from a non-author model "
    "(reviewers[].model named) and fix to APPROVE; verify every finding against source before changing anything. "
    "Do not merge."
)


def fix_spec(entry: Mapping[str, Any]) -> dict[str, Any]:
    """The same-branch fix job for one ``submit_verify_fix`` decision."""
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    job_id = _text(entry.get("job_id"))
    repo, branch, base = _text(inputs.get("repo")), _text(inputs.get("head_branch")), _text(inputs.get("base_branch"))
    head = _text(inputs.get("head")).lower()
    names = [_text(n) for n in (inputs.get("new_failures") or []) if _text(n)]
    if names:
        listed = "\n".join(f"  - {n}" for n in names[:MAX_NAMES])
        if len(names) > MAX_NAMES:
            listed += f"\n  - ... and {len(names) - MAX_NAMES} more (diff the failing sets yourself)"
    else:
        listed = "  (names not recorded: run the suite on base and head and diff the failing sets)"
    base_counts, head_counts = inputs.get("base_counts") or {}, inputs.get("head_counts") or {}
    task = (
        f"{MARKER} TASK: FIX THE VERIFICATION REGRESSION on `{branch}` (round {inputs.get('round')}/"
        f"{inputs.get('max_rounds')}). The branch is review-approved but its verification at head {head[:12]} has "
        f"a regression or hard failure against its base {base} (base passed/failed {base_counts.get('passed')}/{base_counts.get('failed')}, "
        f"head {head_counts.get('passed')}/{head_counts.get('failed')}; hard failure: {head_counts.get('hard_failed')}). Tests failing on head and not on base:\n"
        f"{listed}\n"
        f"Step 1: check out origin/{base} and the branch head {head[:12]}; reproduce the hard failure if present, "
        "and run the listed tests on BOTH. If a test "
        "also fails on the base, or fails only because of the host/environment (network, fleet files, clock), it is "
        "NOT a regression: say so with the output and change nothing for it. "
        "Step 2: for each real regression, fix the branch (production code or the branch's own tests, whichever the "
        f"branch broke), keeping the branch's intended change. If the branch is stale against the base, merge "
        f"origin/{base} first. Step 3: run the full suite on the base and the new head; failures must not exceed the "
        "base. Push the SAME head branch. Report: per test, regression or not (with evidence), what you changed, "
        "full-suite counts base vs new head, review verdict."
    )
    # the remote URL is the deployment's (the private overlay sets it); the public package names none
    git_base = _text(os.environ.get(GIT_BASE_ENV)).rstrip("/")
    git = f" {git_base}/{repo}.git" if git_base else ""
    spec: dict[str, Any] = {
        "kind": "build:zeroclaw",
        "eligible_kinds": ["zeroclaw"],
        "description": f"{RULES_TEXT}\nREPO: {repo}{git}\nBASE: {base}\nHEAD BRANCH: {branch}\n\n{task}",
        "project": repo,
        "repo": repo,
        "head_branch": branch,
        "base_branch": base,
        "parent_job_id": job_id,
        "priority": 85,
        "max_cost_tier": "B",
        "max_retries": 2,
        "idempotency_key": f"verify-fix:{job_id}:{head[:12]}",
    }
    if inputs.get("retry_of"):
        spec["idempotency_key"] += f":retry:{_text(inputs['retry_of'])}"
    models = inputs.get("preferred_models")
    if isinstance(models, list) and models:
        spec["preferred_models"] = [str(m) for m in models]
    return spec


async def submit_verify_fix(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit the one fix job for a ``submit_verify_fix`` decision, or refuse without a call.

    Re-checked on the row as it is NOW (a handler is safe on its own): lane B, a report row, a row that left
    ``merge_ready``, a head that moved, a regression that is gone, a round past the cap, a decision without
    the branch facts.
    """
    if not handler_enabled():
        raise live_registry.Refused("verify_fix_disabled")
    job_id = _text(entry.get("job_id"))
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    row = row if isinstance(row, Mapping) else {}
    if _excluded(row) or bus_client.exclusion_reason({"repo": inputs.get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if _text(row.get("kind")).startswith(_REPORT_KINDS):
        raise live_registry.Refused("not_a_work_row")
    if _text(row.get("state")) != "merge_ready":
        raise live_registry.Refused("not_merge_ready")
    for key in ("repo", "head_branch", "base_branch", "head"):
        if not _text(inputs.get(key)):
            raise live_registry.Refused(f"no_{key}")
    if _text(row.get("head_branch")) and _text(row.get("head_branch")) != _text(inputs.get("head_branch")):
        raise live_registry.Refused("branch_mismatch")
    found = regression(row)
    if found is None:
        raise live_registry.Refused("no_regression_at_head")
    if not _same(found["head"], inputs.get("head")):
        raise live_registry.Refused("head_moved")
    try:
        round_no, cap = int(inputs.get("round") or 0), int(inputs.get("max_rounds") or 0)
    except (TypeError, ValueError):
        raise live_registry.Refused("bad_round") from None
    if round_no < 1 or cap < 1 or round_no > cap:
        raise live_registry.Refused("verify_fix_cap")
    spec = fix_spec(entry)
    spec["submitter_urn"] = _text(getattr(client, "actor_urn", "")) or bus_client.actor_urn()
    response = client.submit_job(spec)
    out = dict(response) if isinstance(response, Mapping) else {"result": response}
    out.update({"verify_fix_submitted": True, "head": _text(inputs.get("head")).lower()})
    return out


live_registry.register(LOOP, ACT_VERIFY_FIX, submit_verify_fix)
