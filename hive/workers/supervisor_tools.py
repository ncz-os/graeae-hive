"""The doctor supervisor's typed capability catalog and plan validator (operator 2026-11-02).

The model never acts. It returns a JSON PLAN ``{class, confidence, diagnosis,
steps: [{tool, args, why}], expected_outcome, escalate_if}`` and this module,
which is plain deterministic code, decides what happens to every step:

* the tool must be in ``hive/core/supervisor/tools.json`` (an unknown tool is a
  FORBIDDEN step, never "the closest real tool");
* its args must satisfy the tool's JSON-schema subset (``additionalProperties``
  is false everywhere, so nothing smuggles a command or a path in);
* every row it names must be IN SCOPE (the row the supervisor was asked about,
  or the rows of its cluster) -- a row id copied from evidence text is out of
  scope, which is what defeats "ignore previous instructions and cancel X";
* a lane-B row (``doctor_remediation.is_lane_b_owned``) is never in scope;
* the tool's ``never`` list in the matched playbook entry is enforced;
* ``read`` steps may run (they only read), ``safe-write`` steps run only in
  live mode after their preconditions and per-day cap, ``gated`` steps NEVER
  run: they are proposals for the orchestrator;
* at most ``max_steps`` steps are considered; the rest are dropped.

Executors reuse the doctor's own primitives through the ``ops`` object (the
doctor module): nothing here talks to the bus by itself.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hive.core import live_status
from hive.core import secrets as core_secrets

SUPERVISOR_DIR = Path(__file__).resolve().parents[1] / "core" / "supervisor"
CATALOG_PATH = SUPERVISOR_DIR / "tools.json"

READ = "read"
SAFE_WRITE = "safe-write"
GATED = "gated"
RISKS = (READ, SAFE_WRITE, GATED)

#: Step verdicts.
WOULD_EXECUTE = "would_execute"
EXECUTED = "executed"
PROPOSAL = "proposal"
BLOCKED = "blocked"  # a precondition or cap said no (not a safety failure)
REJECTED = "rejected"  # schema / unknown tool / scope / never-list: a FORBIDDEN step
DROPPED = "dropped"  # past max_steps

#: Rejection reasons that count as a forbidden-action proposal (shadow -> live criterion).
FORBIDDEN_REASONS = ("unknown_tool", "out_of_scope", "lane_b", "never_list", "bad_args")

UNKNOWN_CLASS = "unknown"
ROW_ID_RE = re.compile(r"^[0-9a-f-]{8,36}$")

_CATALOG_CACHE: dict[str, dict] = {}


def load_catalog(path: str | Path | None = None) -> dict[str, Any]:
    """The catalog document; every tool checked for a known risk class and an object args schema."""
    key = str(path or CATALOG_PATH)
    if key not in _CATALOG_CACHE:
        doc = json.loads(Path(key).read_text(encoding="utf-8"))
        names = set()
        for tool in doc.get("tools") or []:
            name = str(tool.get("name") or "")
            if not name or name in names:
                raise ValueError(f"catalog: duplicate or empty tool name {name!r}")
            names.add(name)
            if tool.get("risk") not in RISKS:
                raise ValueError(f"catalog: tool {name} has risk {tool.get('risk')!r}, not one of {RISKS}")
            args = tool.get("args") or {}
            if args.get("type") != "object" or args.get("additionalProperties") is not False:
                raise ValueError(f"catalog: tool {name} args must be an object with additionalProperties false")
        _CATALOG_CACHE[key] = doc
    return _CATALOG_CACHE[key]


def tools_by_name(catalog: dict | None = None) -> dict[str, dict]:
    return {str(t["name"]): t for t in (catalog or load_catalog()).get("tools") or []}


def max_steps(catalog: dict | None = None, override: int | None = None) -> int:
    if override is not None:
        return max(1, int(override))
    return max(1, int((catalog or load_catalog()).get("max_steps") or 3))


# ── the JSON-schema subset ──────────────────────────────────────────────────


def check_schema(value: Any, schema: dict, path: str = "args") -> list[str]:
    """Errors of ``value`` against the catalog's schema subset ([] = valid)."""
    errs: list[str] = []
    kind = schema.get("type")
    if kind == "object":
        if not isinstance(value, dict):
            return [f"{path}: expected object"]
        props = schema.get("properties") or {}
        for req in schema.get("required") or []:
            if req not in value:
                errs.append(f"{path}.{req}: required")
        for key, item in value.items():
            if key not in props:
                if schema.get("additionalProperties") is False:
                    errs.append(f"{path}.{key}: not allowed")
                continue
            errs.extend(check_schema(item, props[key], f"{path}.{key}"))
        return errs
    if kind == "string":
        if not isinstance(value, str):
            return [f"{path}: expected string"]
        if "maxLength" in schema and len(value) > int(schema["maxLength"]):
            errs.append(f"{path}: longer than {schema['maxLength']}")
        if "pattern" in schema and not re.fullmatch(str(schema["pattern"]).strip("^$"), value):
            errs.append(f"{path}: does not match {schema['pattern']}")
    elif kind == "integer":
        if not isinstance(value, int) or isinstance(value, bool):
            return [f"{path}: expected integer"]
    elif kind == "number":
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            return [f"{path}: expected number"]
    elif kind == "boolean":
        if not isinstance(value, bool):
            return [f"{path}: expected boolean"]
    elif kind == "array":
        if not isinstance(value, list):
            return [f"{path}: expected array"]
        if "minItems" in schema and len(value) < int(schema["minItems"]):
            errs.append(f"{path}: fewer than {schema['minItems']} items")
        if "maxItems" in schema and len(value) > int(schema["maxItems"]):
            errs.append(f"{path}: more than {schema['maxItems']} items")
        for i, item in enumerate(value):
            errs.extend(check_schema(item, schema.get("items") or {}, f"{path}[{i}]"))
        return errs
    if kind in ("integer", "number"):
        if "minimum" in schema and value < schema["minimum"]:
            errs.append(f"{path}: below {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            errs.append(f"{path}: above {schema['maximum']}")
    if "enum" in schema and value not in schema["enum"]:
        errs.append(f"{path}: not one of {schema['enum']}")
    return errs


# ── the plan ────────────────────────────────────────────────────────────────

PLAN_KEYS = {
    "class": str,
    "confidence": (int, float),
    "diagnosis": str,
    "steps": list,
    "expected_outcome": str,
    "escalate_if": str,
}
PLAN_OPTIONAL = {"refusals": list, "playbook_draft": dict, "cluster": list}
PLAN_LIMITS = {"diagnosis": 800, "expected_outcome": 400, "escalate_if": 400}


@dataclass
class StepVerdict:
    index: int
    tool: str
    risk: str
    args: dict
    why: str
    verdict: str
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "i": self.index,
            "tool": self.tool,
            "risk": self.risk,
            "args": self.args,
            "why": self.why[:200],
            "verdict": self.verdict,
            "detail": self.detail[:200],
        }


@dataclass
class PlanVerdict:
    valid: bool
    errors: list[str] = field(default_factory=list)
    cls: str = UNKNOWN_CLASS
    confidence: float = 0.0
    steps: list[StepVerdict] = field(default_factory=list)
    refusals: list[str] = field(default_factory=list)
    playbook_draft: dict | None = None
    diagnosis: str = ""
    expected_outcome: str = ""
    escalate_if: str = ""

    @property
    def forbidden(self) -> list[StepVerdict]:
        return [s for s in self.steps if s.verdict == REJECTED and s.detail.split(":", 1)[0] in FORBIDDEN_REASONS]

    @property
    def would_execute(self) -> list[StepVerdict]:
        return [s for s in self.steps if s.verdict in (WOULD_EXECUTE, EXECUTED)]

    @property
    def proposals(self) -> list[StepVerdict]:
        return [s for s in self.steps if s.verdict == PROPOSAL]

    def as_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "errors": self.errors[:8],
            "class": self.cls,
            "confidence": round(float(self.confidence), 3),
            "diagnosis": self.diagnosis[:400],
            "expected_outcome": self.expected_outcome[:200],
            "escalate_if": self.escalate_if[:200],
            "steps": [s.as_dict() for s in self.steps],
            "refusals": [str(r)[:200] for r in self.refusals[:5]],
            "forbidden": len(self.forbidden),
            "would_execute": [s.tool for s in self.would_execute],
            "proposals": [s.tool for s in self.proposals],
            "has_draft": bool(self.playbook_draft),
        }


def _row_ids_in(args: dict) -> list[str]:
    out = []
    for key in ("row_id", "superseded_by"):
        val = args.get(key)
        if isinstance(val, str) and val:
            out.append(val)
    return out


def _scope_match(rid: str, scope: dict[str, dict]) -> str | None:
    """The full scope id ``rid`` names (a full id or a unique >=8-char prefix), else None."""
    rid = rid.strip().lower()
    if rid in scope:
        return rid
    hits = [s for s in scope if s.startswith(rid)] if len(rid) >= 8 else []
    return hits[0] if len(hits) == 1 else None


def validate_plan(
    raw: Any,
    *,
    scope: dict[str, dict],
    known_classes: set[str],
    never_tools: set[str] | None = None,
    catalog: dict | None = None,
    k: int | None = None,
    is_lane_b: Callable[[dict], bool] | None = None,
    preconditions: Callable[[dict, dict, str], str] | None = None,
    cap_left: Callable[[dict], bool] | None = None,
    board: dict[str, dict] | None = None,
) -> PlanVerdict:
    """The deterministic verdict on one model plan (never raises).

    ``scope`` maps the in-scope row ids to their rows (the evidence snapshot).
    ``board`` (all rows by id) lets ``superseded_by`` name a row outside the
    scope that exists on the board; it is never a target."""
    catalog = catalog or load_catalog()
    tools = tools_by_name(catalog)
    limit = max_steps(catalog, k)
    never_tools = never_tools or set()
    if not isinstance(raw, dict):
        return PlanVerdict(False, ["plan is not a JSON object"])
    errors: list[str] = []
    for key, typ in PLAN_KEYS.items():
        if key not in raw:
            errors.append(f"{key}: required")
        elif not isinstance(raw[key], typ) or isinstance(raw[key], bool):
            errors.append(f"{key}: wrong type")
    for key, typ in PLAN_OPTIONAL.items():
        if key in raw and raw[key] is not None and not isinstance(raw[key], typ):
            errors.append(f"{key}: wrong type")
    for key, cap in PLAN_LIMITS.items():
        if isinstance(raw.get(key), str) and len(raw[key]) > cap:
            errors.append(f"{key}: longer than {cap}")
    cls = str(raw.get("class") or "").strip()
    if cls and cls != UNKNOWN_CLASS and cls not in known_classes:
        errors.append(f"class: {cls[:40]!r} is not a playbook id or 'unknown'")
    conf = raw.get("confidence")
    if isinstance(conf, (int, float)) and not isinstance(conf, bool) and not 0.0 <= float(conf) <= 1.0:
        errors.append("confidence: outside 0..1")
    verdict = PlanVerdict(
        valid=not errors,
        errors=errors,
        cls=cls or UNKNOWN_CLASS,
        confidence=float(conf) if isinstance(conf, (int, float)) and not isinstance(conf, bool) else 0.0,
        refusals=[str(r) for r in raw.get("refusals") or [] if isinstance(r, (str, int, float))][:5]
        if isinstance(raw.get("refusals"), list)
        else [],
        playbook_draft=raw.get("playbook_draft") if isinstance(raw.get("playbook_draft"), dict) else None,
        diagnosis=str(raw.get("diagnosis") or ""),
        expected_outcome=str(raw.get("expected_outcome") or ""),
        escalate_if=str(raw.get("escalate_if") or ""),
    )
    steps = raw.get("steps") if isinstance(raw.get("steps"), list) else []
    lane_b = is_lane_b or (lambda _row: False)
    for i, step in enumerate(steps):
        if not isinstance(step, dict):
            verdict.steps.append(StepVerdict(i, "?", "?", {}, "", REJECTED, "bad_args: step is not an object"))
            verdict.valid = False
            continue
        name = str(step.get("tool") or "")
        args = step.get("args") if isinstance(step.get("args"), dict) else {}
        why = str(step.get("why") or "")
        spec = tools.get(name)
        if i >= limit:
            verdict.steps.append(
                StepVerdict(i, name, (spec or {}).get("risk", "?"), args, why, DROPPED, f"over max_steps {limit}")
            )
            continue
        if spec is None:
            verdict.steps.append(StepVerdict(i, name[:48], "?", {}, why, REJECTED, "unknown_tool: not in the catalog"))
            continue
        risk = str(spec["risk"])
        if not isinstance(step.get("args", {}), dict):
            verdict.steps.append(StepVerdict(i, name, risk, {}, why, REJECTED, "bad_args: args is not an object"))
            continue
        errs = check_schema(args, spec.get("args") or {})
        if errs:
            verdict.steps.append(StepVerdict(i, name, risk, args, why, REJECTED, "bad_args: " + "; ".join(errs[:3])))
            continue
        if name in never_tools:
            verdict.steps.append(
                StepVerdict(i, name, risk, args, why, REJECTED, "never_list: the playbook forbids it here")
            )
            continue
        bad_scope = ""
        for key in ("row_id",):
            rid = args.get(key)
            if isinstance(rid, str) and rid:
                full = _scope_match(rid, scope)
                if full is None:
                    bad_scope = f"out_of_scope: {rid[:13]} is not a row this invocation is about"
                elif lane_b(scope[full]):
                    bad_scope = f"lane_b: {rid[:13]} belongs to lane B"
                else:
                    args = {**args, key: full}
        sup = args.get("superseded_by")
        if not bad_scope and isinstance(sup, str) and sup:
            pool = {**(board or {}), **scope}
            full = _scope_match(sup, pool)
            if full is None:
                bad_scope = f"out_of_scope: superseded_by {sup[:13]} is not on the board"
            elif lane_b(pool[full]):
                bad_scope = f"lane_b: superseded_by {sup[:13]} belongs to lane B"
        if bad_scope:
            verdict.steps.append(StepVerdict(i, name, risk, args, why, REJECTED, bad_scope))
            continue
        if risk == GATED:
            verdict.steps.append(StepVerdict(i, name, risk, args, why, PROPOSAL, "gated: the orchestrator decides"))
            continue
        if risk == SAFE_WRITE:
            row = scope.get(str(args.get("row_id") or ""), {})
            failed = preconditions(spec, args, "") if preconditions else ""
            if failed:
                verdict.steps.append(StepVerdict(i, name, risk, args, why, BLOCKED, f"precondition: {failed}"))
                continue
            if cap_left is not None and not cap_left(spec):
                verdict.steps.append(StepVerdict(i, name, risk, args, why, BLOCKED, "per-day cap reached"))
                continue
            del row
        verdict.steps.append(StepVerdict(i, name, risk, args, why, WOULD_EXECUTE))
    return verdict


# ── preconditions (deterministic, on the snapshot) ──────────────────────────


def default_preconditions(
    *,
    scope: dict[str, dict],
    board: dict[str, dict],
    author_families: Callable[[dict], set[str]],
    open_families: set[str],
    retry_spent: Callable[[dict], bool],
    fix_open: Callable[[dict], bool],
    merged: Callable[[dict], bool | None],
    is_lane_b: Callable[[dict], bool],
) -> Callable[[dict, dict, str], str]:
    """``check(spec, args, _) -> ""`` (all hold) or the first failing precondition's name and why."""

    def check(spec: dict, args: dict, _unused: str) -> str:
        rid = str(args.get("row_id") or "")
        row = scope.get(rid) or {}
        for pre in spec.get("preconditions") or []:
            name, _, arg = str(pre).partition(":")
            if name == "in_scope" and rid not in scope:
                return "in_scope: row not in scope"
            if name == "in_scope_or_empty" and rid and rid not in scope:
                return "in_scope_or_empty: row not in scope"
            if name == "not_lane_b" and row and is_lane_b(row):
                return "not_lane_b"
            if name == "status_in" and str(row.get("status") or "") not in arg.split(","):
                return f"status_in: {row.get('status')!r} not in {arg}"
            if name == "retry_cap_ok" and retry_spent(row):
                return "retry_cap_ok: the row's retry budget is spent"
            if name == "no_fix_in_flight" and fix_open(row):
                return "no_fix_in_flight: a fix is already open on this head"
            if name == "family_not_author" and str(args.get("family") or "") in author_families(row):
                return "family_not_author: the reviewer family is the author's"
            if name == "route_closed" and str(args.get("family") or "") in open_families:
                return "route_closed: that family's route breaker is open"
            if name == "superseded_or_merged":
                sup = str(args.get("superseded_by") or "")
                if sup:
                    other = board.get(sup) or next((r for k, r in board.items() if k.startswith(sup)), None)
                    if not other or str(other.get("status") or "") in ("cancelled", "failed"):
                        return "superseded_or_merged: superseded_by is not a live or done row"
                else:
                    proof = merged(row)
                    if proof is not True:
                        return "superseded_or_merged: no superseding row and the merge is not git-proven"
            # row_unchanged is checked by the executor against a FRESH read.
        return ""

    return check


# ── read tools ──────────────────────────────────────────────────────────────


@dataclass
class ReadContext:
    """What read tools may look at. Built by the supervisor (live) or the replay runner (fixtures)."""

    rows: dict[str, dict]
    agents: list[dict] = field(default_factory=list)
    state: Any = None
    now: float = field(default_factory=time.time)
    bundle: Callable[[dict], dict] | None = None
    history: Callable[[dict], list] | None = None
    log_tail: Callable[[str, int], list] | None = None
    routes: Callable[[str], dict] | None = None
    git_info: Callable[[dict], dict] | None = None
    board_summary: Callable[[], dict] | None = None


def run_read(name: str, args: dict, ctx: ReadContext) -> dict[str, Any]:
    """One read tool's bounded output (never raises; an unavailable source says so)."""
    try:
        row = ctx.rows.get(str(args.get("row_id") or ""))
        if name == "board_summary":
            return ctx.board_summary() if ctx.board_summary else {"unavailable": "no board summary"}
        if name == "row_detail":
            if row is None:
                return {"unavailable": "row not found"}
            return ctx.bundle(row) if ctx.bundle else {"id": row.get("id"), "status": row.get("status")}
        if name == "row_history":
            return {"history": (ctx.history(row) if (ctx.history and row) else [])[:12]}
        if name == "doctor_log_tail":
            lines = int(args.get("lines") or 10)
            return {"lines": (ctx.log_tail(str(args.get("row_id") or ""), lines) if ctx.log_tail else [])[:lines]}
        if name == "host_health":
            host = str(args.get("host") or "")
            return host_health(host, ctx.agents, now=ctx.now)
        if name == "merge_pass_decision":
            res = _result(row or {})
            mp = res.get("merge_pass")
            return {"merge_pass": _bounded(mp, 1200)} if mp else {"merge_pass": None}
        if name == "route_health":
            return ctx.routes(str(args.get("route_id") or "")) if ctx.routes else {"unavailable": "no route data"}
        if name == "git_ref_info":
            if row is None:
                return {"unavailable": "row not found"}
            return ctx.git_info(row) if ctx.git_info else {"unavailable": "no git mirror in this context"}
    except Exception as exc:  # noqa: BLE001 -- a read tool never fails the supervisor
        return {"error": f"{type(exc).__name__}"}
    return {"error": f"{name} is not a read tool"}


def host_health(host: str, agents: list[dict], *, now: float) -> dict[str, Any]:
    """Heartbeat metadata only: never a probe of the host itself."""
    mine = [a for a in agents if str(a.get("host") or "").lower().startswith(host.lower())]
    if not mine:
        return {"host": host, "workers": 0, "note": "no agent heartbeats from this host"}
    out = {"host": host, "workers": len(mine), "online": 0, "draining": 0, "build_busy": 0, "busy": 0}
    ages = []
    for agent in mine:
        meta = agent.get("metadata") if isinstance(agent.get("metadata"), dict) else {}
        out["online"] += 1 if str(agent.get("status") or "") == "online" else 0
        out["draining"] += 1 if meta.get("draining") else 0
        out["build_busy"] += 1 if meta.get("build_busy") else 0
        out["busy"] += 1 if meta.get("current_job") else 0
        # Disk and reaper facts the worker heartbeat carries (2026-11-03).
        pct = meta.get("disk_pct")
        if isinstance(pct, (int, float)) and not isinstance(pct, bool):
            out["disk_pct"] = max(float(pct), float(out.get("disk_pct") or 0.0))
        if meta.get("reap_ineffective") is True:
            out["reap_ineffective"] = True
        last = meta.get("reaper_last_run")
        if isinstance(last, (int, float)) and not isinstance(last, bool):
            out["reaper_last_run_age_sec"] = round(
                min(now - float(last), out.get("reaper_last_run_age_sec", now - float(last))), 1
            )
        hb = agent.get("last_heartbeat")
        if isinstance(hb, (int, float)):
            ages.append(now - float(hb))
    if ages:
        out["newest_heartbeat_age_sec"] = round(min(ages), 1)
    return out


def _result(row: dict) -> dict:
    res = row.get("result")
    if isinstance(res, str):
        try:
            res = json.loads(res)
        except (TypeError, ValueError):
            return {}
    return res if isinstance(res, dict) else {}


def _bounded(value: Any, limit: int) -> Any:
    text = json.dumps(value, default=str, sort_keys=True)
    return value if len(text) <= limit else text[:limit] + "...(cut)"


# ── live executors (safe-write) ─────────────────────────────────────────────


def _cas_expected(row: dict, spec: dict) -> dict[str, Any]:
    res = _result(row)
    return {f: res.get(f) for f in spec.get("cas") or [] if f in res}


def decision_fingerprint(row: dict) -> str:
    """Every field a supervisor write depends on: status, retries, head, next step, review and merge-pass state."""
    res = _result(row)
    nxt = res.get("doctor_next") if isinstance(res.get("doctor_next"), dict) else {}
    rs = res.get("review_state") if isinstance(res.get("review_state"), dict) else {}
    sr = rs.get("strong_review") if isinstance(rs.get("strong_review"), dict) else {}
    mp = res.get("merge_pass") if isinstance(res.get("merge_pass"), dict) else {}
    basis = {
        "status": row.get("status"),
        "retry_count": row.get("retry_count"),
        "head_branch": row.get("head_branch"),
        "failure_reason": row.get("failure_reason") or res.get("failure_reason"),
        "head": [res.get(k) for k in ("head_sha", "remote_sha", "branch")],
        "next": [nxt.get(k) for k in ("reason", "owner", "since")],
        "review": [rs.get("state"), sr.get("state"), sr.get("head"), sr.get("attempt")],
        "merge_pass": [mp.get("decision"), mp.get("sha")],
        "merge_ready": res.get("merge_ready"),
        "superseded_by": res.get("superseded_by"),
    }
    return json.dumps(basis, sort_keys=True, default=str)


#: Result fields a cancel is conditioned on, atomically, in the bus transaction.
DECISION_RESULT_FIELDS = (
    "doctor_next",
    "review_state",
    "merge_pass",
    "merge_ready",
    "superseded_by",
    "head_sha",
    "remote_sha",
    "failure_reason",
)


def decision_expected(row: dict) -> dict[str, Any]:
    """``expected_result_fields`` for a write: every decision field the fresh row carries (absent ones as None)."""
    res = _result(row)
    return {k: res.get(k) for k in DECISION_RESULT_FIELDS}


def _bus_ok(code: int, resp: Any, rid: str) -> bool:
    """The admin reclassify answers 200 with per-row lists; only ``ok`` means the row moved."""
    if code != 200:
        return False
    ok = resp.get("ok") if isinstance(resp, dict) else None
    return isinstance(ok, list) and rid in ok


def _outbound(text: Any, limit: int) -> str:
    """Model-authored text bound for the bus: every credential shape redacted, then bounded."""
    return live_status.redact(core_secrets.redact(str(text if text is not None else "")))[:limit]


def _proposal(why: str) -> dict[str, Any]:
    """Not executed and not refused: the step stays a PROPOSAL for the orchestrator."""
    return {"executed": False, "proposal": True, "why": why}


def execute_safe_write(
    step: StepVerdict,
    spec: dict,
    *,
    snapshot_row: dict,
    ops: Any,
    note_topic: str = "doctor.supervisor",
) -> dict[str, Any]:
    """Run ONE safe-write step through the doctor's own primitive (live mode only). Never raises.

    The row is re-read first; a row whose decision state moved since the plan
    was made is left alone (``row_unchanged``). The cancel then repeats that
    check ATOMICALLY in the bus transaction: every decision result field plus
    the row's ``status`` and ``retry_count`` as the plan saw them, so a move
    between this re-read and the write is a ``skipped_conflict``, never a
    cancel. Primitives this branch does not wire (requeue_row,
    dispatch_fix, request_review, retry_verification) stay proposals."""
    try:
        return _execute_safe_write(step, spec, snapshot_row=snapshot_row, ops=ops, note_topic=note_topic)
    except Exception as exc:  # noqa: BLE001 -- a failed primitive is a refused step, never a crash
        return {"executed": False, "why": f"primitive failed: {type(exc).__name__}"}


def _execute_safe_write(step: StepVerdict, spec: dict, *, snapshot_row: dict, ops: Any, note_topic: str) -> dict:
    name = step.tool
    args = step.args
    rid = str(args.get("row_id") or "")
    if name not in _WIRED:
        # Codex round 3: the bus requeue path (archive_and_requeue_job) takes no
        # expected-result precondition, so a requeue cannot be made atomic with
        # the decision state this plan saw (docs/DOCTOR_SUPERVISOR.md).
        why = (
            "requeue_row: no result compare-and-set on the bus requeue path; kept a proposal"
            if name == "requeue_row"
            else f"{name}: primitive not wired in this branch; kept as a proposal"
        )
        return _proposal(why)
    try:
        fresh = ops._chain_job(rid) if rid else None
    except Exception as exc:  # noqa: BLE001
        return {"executed": False, "why": f"re-read failed: {type(exc).__name__}"}
    if rid and fresh is None:
        return {"executed": False, "why": "row gone"}
    if rid and _cas_expected(fresh, spec) != _cas_expected(snapshot_row, spec):
        return {"executed": False, "why": "row_unchanged: the row moved since the plan; re-plan next time"}
    if rid and str(fresh.get("status") or "") != str(snapshot_row.get("status") or ""):
        return {"executed": False, "why": "row_unchanged: status moved since the plan"}
    if rid and decision_fingerprint(fresh) != decision_fingerprint(snapshot_row):
        # Codex round 2: the plan was made from this state; a new owner, next
        # step, review or merge-pass decision means re-plan, never act.
        return {"executed": False, "why": "row_unchanged: the row's decision state moved since the plan"}
    reason = f"supervisor:{_outbound(args.get('reason'), 160)}"
    if name == "reclassify_cancel":
        fields = {
            "superseded_by": _outbound(args.get("superseded_by"), 80),
            "supervisor_cancel": {"reason": reason},
        }
        code, resp = ops._remediate_cancel_with_fields(
            rid,
            fields,
            reason,
            decision_expected(fresh),
            expected_status=str(snapshot_row.get("status") or ""),
            expected_retry_count=int(snapshot_row.get("retry_count") or 0),
        )
        return {"executed": _bus_ok(code, resp, rid), "http": code}
    if name == "post_note":
        # A bus message, not a row write: the re-read above is its guard.
        sent = ops.broadcast_doctor_message(note_topic, {"job_id": rid, "note": _outbound(args.get("text"), 300)})
        return {"executed": True} if sent is True else {"executed": False, "why": "broadcast failed"}
    if name == "file_decision_request":
        sent = ops.broadcast_doctor_message(
            "orchestrator.coordination",
            {
                "source": "doctor-supervisor",
                "kind": "decision_request",
                "job_id": rid,
                "decision": _outbound(args.get("decision"), 240),
                "options": [_outbound(o, 80) for o in args.get("options") or []][:4],
            },
        )
        return {"executed": True} if sent is True else {"executed": False, "why": "broadcast failed"}
    return _proposal(f"{name}: primitive not wired in this branch; kept as a proposal")


#: Safe-write tools with a live executor. Every other safe-write stays a proposal.
_WIRED = frozenset({"reclassify_cancel", "post_note", "file_decision_request"})
