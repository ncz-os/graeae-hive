"""Merge lanes: the ``merge_lanes`` table, the merge-pass target table loader
and the retarget decision for merge_ready rows (control-plane work item 3).

A lane is one row per repository, migrated from the merge pass's TOML target
table (``[repos.<name>]`` sections). The retarget decision answers logjam 1:
a merge_ready row whose base branch is not the lane target used to be skipped
silently by the merge pass. Here every such row ends in one of three places:

* ``retarget``: the row's base is a merged ancestor of the lane target (git
  says ``merge-base --is-ancestor``) or an alias the lane lists as an older
  long-lived line; the row is retargeted onto the lane target. The decision
  is the prototype disposition engine's RETARGET (automatic);
* ``ask``: the base is neither, or the repo has no lane at all; one named
  human question (submitter, or the repo owner when the repo is not
  configured) through the engine's STALE_BASE / REPO_NOT_CONFIGURED rules;
* ``merge``: the base already is a lane target; the merge tier is the
  engine's, forced to needs_approval when the lane has ``apply = false``.

The lane's ``apply`` flag is the only merge gate. Kernel and image lanes used
to be forced to ``apply = false`` whatever the table said; the operator lifted
that on 2026-11-07, so a kernel- or image-class lane with ``apply = true``
merges like any other lane (``class`` stays, for reporting).

Merge policy (operator 2026-11-07, lifecycle review item 1). Each lane says who
may approve its merges, ``merge_policy`` in the table:

* ``never``: the train never merges into this lane, not even with a click;
* ``approval`` (the default): one recorded human approval per job
  (:mod:`hive.cp.approvals`, the 1 h window);
* ``auto``: a standing approval. A job that is review-approved at its exact
  delivered head, whose verification passed at that head and whose lane is
  ``apply = true`` merges without a click; anything short of that waits for a
  human exactly as under ``approval``. Only an ``auto`` lane may land a merge
  commit, and only after the MERGED tree passed its suite
  (:mod:`hive.cp.live_mergetrain`). ``merge_cap_per_hour`` caps the standing
  approval's merges per lane (default ``HIVE_CP_LANE_MERGE_CAP_PER_HOUR``).

Raising a stored policy to ``auto`` from the table is refused unless the lane
is named in ``allow_policy_auto`` (CLI ``--allow-policy-auto``), the same rule
as the apply flip; lowering it (the per-lane kill switch) always goes through.

Nothing here performs a git operation or a merge. The module writes at most
two things, both behind ``HIVE_MERGE_LANES_MODE`` (default ``dry_run``):
``merge_lanes`` rows from the TOML (``sync_lanes``) and
``lifecycle.target_branch`` for retargeted rows (``apply_retargets``). A
stored ``apply = false`` lane is switched to apply only when the caller names
it in ``allow_apply_flip`` (CLI ``--allow-apply-flip``); otherwise the sync
refuses the false-to-true flip and reports it.

The disposition engine is imported lazily from ``hive.cp.disposition`` (built
in parallel) so that this module imports without it; callers and tests may
pass any object with the same ``RowFacts`` / ``State`` / ``Triage`` /
``Action`` / ``Tier`` / ``decide`` surface as ``engine=``.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import sqlite3
import sys
import time
import tomllib
import uuid
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

from hive.cp.lifecycle import create_schema as _create_lifecycle_schema

MODE_ENV = "HIVE_MERGE_LANES_MODE"
MODES = ("dry_run", "live")
DEFAULT_MODE = "dry_run"
LOOP = "merge_train"
REPO_CLASSES = ("normal", "kernel", "image")
#: Who may approve a lane's merges: nobody, one human per job, or a standing approval.
POLICY_NEVER = "never"
POLICY_APPROVAL = "approval"
POLICY_AUTO = "auto"
POLICIES = (POLICY_NEVER, POLICY_APPROVAL, POLICY_AUTO)
DEFAULT_POLICY = POLICY_APPROVAL

DDL = """
CREATE TABLE IF NOT EXISTS merge_lanes (
  name TEXT PRIMARY KEY,
  project TEXT,
  repo TEXT,
  target TEXT,
  targets_json TEXT,
  aliases_json TEXT,
  kind TEXT,
  apply INTEGER,
  build_hosts_json TEXT,
  repo_class TEXT,
  repo_owner TEXT,
  updated_at REAL,
  merge_policy TEXT,
  merge_cap_per_hour INTEGER
);
"""

#: Columns added after the table first shipped (2026-11-07): ``ALTER TABLE ... ADD COLUMN`` on a stored table.
ADDED_COLUMNS = (
    ("merge_policy", "merge_policy TEXT"),
    ("merge_cap_per_hour", "merge_cap_per_hour INTEGER"),
)


def create_schema(connection: sqlite3.Connection) -> None:
    """Create the additive ``merge_lanes`` table on a SQLite connection (and add any newer column)."""
    connection.executescript(DDL)
    present = {str(row[1]) for row in connection.execute("PRAGMA table_info(merge_lanes)")}
    for name, fragment in ADDED_COLUMNS:
        if name not in present:
            connection.execute(f"ALTER TABLE merge_lanes ADD COLUMN {fragment}")
    connection.commit()


async def ensure_columns_async(conn: Any) -> None:
    """The same additive columns over an aiosqlite-style connection (the runner and the cp store)."""
    cursor = await conn.execute("PRAGMA table_info(merge_lanes)")
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    present = {str(row[1]) for row in rows or ()}
    if not present:
        return  # no table yet: the DDL that creates it carries every column
    for name, fragment in ADDED_COLUMNS:
        if name not in present:
            await conn.execute(f"ALTER TABLE merge_lanes ADD COLUMN {fragment}")


# ---- lanes -----------------------------------------------------------------------


@dataclass(frozen=True)
class Lane:
    """One merge lane: the ``[repos.<name>]`` section of the merge-pass table."""

    name: str
    target: str
    targets: tuple[str, ...]
    aliases: tuple[str, ...] = ()
    project: str | None = None
    repo: str | None = None
    kind: str | None = None
    apply: bool = False
    build_hosts: tuple[str, ...] = ()
    repo_class: str = "normal"
    repo_owner: str = "operator"
    merge_policy: str = DEFAULT_POLICY
    merge_cap_per_hour: int | None = None

    def is_target(self, branch: str) -> bool:
        """True when ``branch`` is a branch the lane merges into as-is."""
        return _matches_any(branch, self.targets)

    def is_alias(self, branch: str) -> bool:
        """True when ``branch`` is an older long-lived line of the target."""
        return _matches_any(branch, self.aliases)


def replace_lane(lane: Lane, **changes: Any) -> Lane:
    """A copy of ``lane`` with fields replaced (tests and operators tooling)."""
    return replace(lane, **changes)


def _matches_any(branch: str, patterns: Iterable[str]) -> bool:
    if not branch:
        return False
    for pattern in patterns:
        if pattern.endswith("*"):
            if branch.startswith(pattern[:-1]):
                return True
        elif branch == pattern:
            return True
    return False


def _check_pattern(value: Any, where: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{where}: branch names must be non-empty strings, got {value!r}")
    if "*" in value[:-1]:
        raise ValueError(f"{where}: only a trailing * glob is allowed, got {value!r}")
    return value


def _check_str_list(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError(f"{where} must be a list of strings, got {value!r}")
    out = []
    for item in value:
        if not isinstance(item, str) or not item:
            raise ValueError(f"{where} must be a list of non-empty strings, got {item!r}")
        out.append(item)
    return tuple(out)


def _lane_from_section(name: str, section: Mapping[str, Any]) -> Lane:
    where = f"[repos.{name}]"
    has_target = "target" in section
    has_targets = "targets" in section
    if has_target == has_targets:
        raise ValueError(f"{where}: give either target or targets, not both and not neither")
    if has_target:
        if not isinstance(section["target"], str):
            raise ValueError(f"{where}: target must be a string")
        target = _check_pattern(section["target"], f"{where}.target")
        if target.endswith("*"):
            raise ValueError(f"{where}: the lane target must be an exact name, got {target!r}")
        targets = (target,)
    else:
        raw = section["targets"]
        if not isinstance(raw, list) or not raw:
            raise ValueError(f"{where}: targets needs at least one entry")
        targets = tuple(_check_pattern(t, f"{where}.targets") for t in raw)
        # the first entry is the lane target; a glob-only lane (every entry ends in *) has no exact
        # branch to retarget onto, so its target is the first pattern and decide_retarget asks instead
        target = next((t for t in targets if not t.endswith("*")), targets[0])
    aliases = tuple(
        _check_pattern(a, f"{where}.aliases") for a in _check_str_list(section.get("aliases", []), f"{where}.aliases")
    )
    apply = section.get("apply", False)
    if not isinstance(apply, bool):
        raise ValueError(f"{where}: apply must be a boolean")
    build_hosts = _check_str_list(section.get("build_hosts", []), f"{where}.build_hosts")
    kind = section.get("kind")
    if kind is not None and not isinstance(kind, str):
        raise ValueError(f"{where}: kind must be a string")
    repo_class = section.get("class")
    if repo_class is None:
        repo_class = kind if kind in REPO_CLASSES else "normal"
    if repo_class not in REPO_CLASSES:
        raise ValueError(f"{where}: class must be one of {REPO_CLASSES}, got {repo_class!r}")
    for key in ("project", "repo", "owner"):
        if key in section and not isinstance(section[key], str):
            raise ValueError(f"{where}: {key} must be a string")
    policy = section.get("merge_policy", DEFAULT_POLICY)
    if policy not in POLICIES:
        raise ValueError(f"{where}: merge_policy must be one of {POLICIES}, got {policy!r}")
    cap = section.get("merge_cap_per_hour")
    if cap is not None and (isinstance(cap, bool) or not isinstance(cap, int) or cap < 0):
        raise ValueError(f"{where}: merge_cap_per_hour must be a non-negative integer, got {cap!r}")
    return Lane(
        name=name,
        target=target,
        targets=targets,
        aliases=aliases,
        project=section.get("project"),
        repo=section.get("repo"),
        kind=kind,
        apply=apply,
        build_hosts=build_hosts,
        repo_class=repo_class,
        repo_owner=section.get("owner") or "operator",
        merge_policy=policy,
        merge_cap_per_hour=cap,
    )


def load_lanes_toml_text(text: str) -> dict[str, Lane]:
    """Parse the merge-pass target table from TOML text."""
    data = tomllib.loads(text)
    repos = data.get("repos")
    if not isinstance(repos, dict) or not repos:
        raise ValueError("merge-pass table has no [repos.<name>] sections")
    lanes: dict[str, Lane] = {}
    for name, section in repos.items():
        if not isinstance(section, dict):
            raise ValueError(f"[repos.{name}] must be a table")
        lanes[name] = _lane_from_section(name, section)
    return lanes


def load_lanes_toml(path: str | Path) -> dict[str, Lane]:
    """Parse the merge-pass target table from a TOML file."""
    return load_lanes_toml_text(Path(path).read_text(encoding="utf-8"))


def forced_apply_false(lanes: Mapping[str, Lane]) -> list[str]:
    """Names of lanes whose class forces apply off: none since 2026-11-07 (kept for callers)."""
    return []


# ---- table sync ---------------------------------------------------------------------


def resolve_mode(mode: str | None = None) -> str:
    """The argument, else ``HIVE_MERGE_LANES_MODE``, else ``dry_run``."""
    value = mode if mode is not None else (os.environ.get(MODE_ENV) or DEFAULT_MODE)
    value = value.strip().lower()
    if value not in MODES:
        raise ValueError(f"{MODE_ENV} must be one of {MODES}, got {value!r}")
    return value


def _lane_to_row(lane: Lane) -> dict[str, Any]:
    return {
        "name": lane.name,
        "project": lane.project,
        "repo": lane.repo,
        "target": lane.target,
        "targets_json": json.dumps(list(lane.targets)),
        "aliases_json": json.dumps(list(lane.aliases)),
        "kind": lane.kind,
        "apply": 1 if lane.apply else 0,
        "build_hosts_json": json.dumps(list(lane.build_hosts)),
        "repo_class": lane.repo_class,
        "repo_owner": lane.repo_owner,
        "merge_policy": lane.merge_policy,
        "merge_cap_per_hour": lane.merge_cap_per_hour,
    }


_COLUMNS = (
    "name",
    "project",
    "repo",
    "target",
    "targets_json",
    "aliases_json",
    "kind",
    "apply",
    "build_hosts_json",
    "repo_class",
    "repo_owner",
    "merge_policy",
    "merge_cap_per_hour",
)


def normalise_policy(value: Any) -> str:
    """A stored policy; empty (a row from before the column) is the default, anything unknown is ``approval``.

    An unreadable policy never widens what a lane may do: ``approval`` still needs a human per job.
    """
    text = str(value or "").strip().lower()
    if not text:
        return DEFAULT_POLICY
    return text if text in POLICIES else POLICY_APPROVAL


def _cap_or_none(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        cap = int(value)
    except (TypeError, ValueError):
        return 0  # an unreadable cap stops the standing approval rather than lifting the cap
    return max(cap, 0)


def _row_to_lane(row: Mapping[str, Any]) -> Lane:
    return Lane(
        name=row["name"],
        target=row["target"],
        targets=tuple(json.loads(row["targets_json"] or "[]")),
        aliases=tuple(json.loads(row["aliases_json"] or "[]")),
        project=row["project"],
        repo=row["repo"],
        kind=row["kind"],
        apply=bool(row["apply"]),
        build_hosts=tuple(json.loads(row["build_hosts_json"] or "[]")),
        repo_class=row["repo_class"] or "normal",
        repo_owner=row["repo_owner"] or "operator",
        merge_policy=normalise_policy(row.get("merge_policy")),
        merge_cap_per_hour=_cap_or_none(row.get("merge_cap_per_hour")),
    )


#: Every reader selects all columns and maps them by name, so a table that has not been migrated yet (no
#: ``merge_policy`` column) still loads, with the default policy, instead of reading as "no lanes at all".
SELECT_LANES = "SELECT * FROM merge_lanes ORDER BY name"


def lanes_from_rows(description: Any, rows: Iterable[Any]) -> dict[str, Lane]:
    """Lanes from a ``SELECT *`` result: ``description`` is the cursor's, ``rows`` its tuples."""
    names = [str(column[0]) for column in description or ()]
    out: dict[str, Lane] = {}
    for row in rows:
        record = dict(zip(names, tuple(row), strict=True))
        out[str(record["name"])] = _row_to_lane(record)
    return out


def load_lanes(connection: sqlite3.Connection) -> dict[str, Lane]:
    """Read the lanes stored in ``merge_lanes``."""
    cursor = connection.execute(SELECT_LANES)
    return lanes_from_rows(cursor.description, cursor.fetchall())


def sync_lanes(
    connection: sqlite3.Connection,
    lanes: Mapping[str, Lane],
    mode: str | None = None,
    *,
    allow_apply_flip: Iterable[str] = (),
    allow_policy_auto: Iterable[str] = (),
) -> dict[str, Any]:
    """Upsert ``lanes`` into ``merge_lanes``; ``dry_run`` only plans.

    A stored ``apply = 0`` is raised to 1 only for the lanes named in
    ``allow_apply_flip`` (listed under ``apply_flipped``); any other
    false-to-true flip the TOML asks for is listed under ``apply_flip_refused``
    and the other columns still update. Lanes present in the table but absent
    from ``lanes`` are left alone (reported under ``stale``); nothing is
    deleted.

    ``merge_policy`` follows the same rule (2026-11-07): a lane reaches
    ``auto`` (inserted or raised) only when it is named in ``allow_policy_auto``
    (listed under ``policy_auto_raised``); otherwise the stored policy is kept
    (a new lane gets ``approval``) and the lane is listed under
    ``policy_auto_refused``. Lowering a policy always goes through.
    """
    mode = resolve_mode(mode)
    allowed = set(allow_apply_flip)
    unknown = sorted(allowed - set(lanes))
    if unknown:
        raise ValueError(f"allow_apply_flip names lanes the table does not have: {', '.join(unknown)}")
    allowed_auto = set(allow_policy_auto)
    unknown = sorted(allowed_auto - set(lanes))
    if unknown:
        raise ValueError(f"allow_policy_auto names lanes the table does not have: {', '.join(unknown)}")
    create_schema(connection)
    stored = {name: _lane_to_row(lane) for name, lane in load_lanes(connection).items()}
    plan: dict[str, Any] = {
        "mode": mode,
        "written": False,
        "insert": [],
        "update": [],
        "unchanged": [],
        "apply_flip_refused": [],
        "apply_flipped": [],
        "policy_auto_refused": [],
        "policy_auto_raised": [],
        "stale": sorted(set(stored) - set(lanes)),
        # the row each inserted/updated lane is (or, in dry_run, would be) written as: the EFFECTIVE values
        "rows": {},
    }
    writes: list[dict[str, Any]] = []
    for name in sorted(lanes):
        wanted = _lane_to_row(lanes[name])
        current = stored.get(name)
        stored_policy = current["merge_policy"] if current is not None else None
        if wanted["merge_policy"] == POLICY_AUTO and stored_policy != POLICY_AUTO:
            if name in allowed_auto:
                plan["policy_auto_raised"].append(name)
            else:
                plan["policy_auto_refused"].append(name)
                wanted = {**wanted, "merge_policy": stored_policy or DEFAULT_POLICY}
        if current is None:
            plan["insert"].append(name)
            plan["rows"][name] = wanted
            writes.append(wanted)
            continue
        if current["apply"] == 0 and wanted["apply"] == 1:
            if name in allowed:
                plan["apply_flipped"].append(name)
            else:
                plan["apply_flip_refused"].append(name)
                wanted = {**wanted, "apply": 0}
        if wanted == current:
            plan["unchanged"].append(name)
            continue
        plan["update"].append(name)
        plan["rows"][name] = wanted
        writes.append(wanted)
    if mode != "live":
        return plan
    now = time.time()
    with connection:
        for row in writes:
            columns = (*_COLUMNS, "updated_at")
            placeholders = ", ".join("?" for _ in columns)
            updates = ", ".join(f"{c}=excluded.{c}" for c in columns if c != "name")
            connection.execute(
                f"INSERT INTO merge_lanes ({', '.join(columns)}) VALUES ({placeholders}) "
                f"ON CONFLICT(name) DO UPDATE SET {updates}",
                tuple(row[c] for c in _COLUMNS) + (now,),
            )
    plan["written"] = True
    return plan


# ---- retarget decision -----------------------------------------------------------


@dataclass
class RetargetDecision:
    """What the merge train should do with one merge_ready row, and why."""

    job_id: str
    repo: str
    base_branch: str
    outcome: str  # retarget | merge | ask
    rule: str  # base_is_target | ancestor | alias | diverged | unknown_history | repo_not_configured
    action: str  # the engine's Action value
    tier: str  # the engine's Tier value
    reason: str
    lane: str | None = None
    target: str | None = None
    apply: bool | None = None
    human: str | None = None
    question: str | None = None
    engine_reason: str | None = None
    #: the lane's merge policy (never | approval | auto) and its standing-approval cap; None without a lane
    policy: str | None = None
    merge_cap_per_hour: int | None = None


DEFAULT_ENGINE = "hive.cp.disposition"


def _default_engine(name: str | None = None) -> Any:
    """The control-plane disposition engine, imported when first needed."""
    name = name or DEFAULT_ENGINE
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as exc:
        raise RuntimeError(f"disposition engine {name!r} is not importable; pass engine= explicitly") from exc


def _row_field(row: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        value = row.get(name)
        if value is not None and value != "":
            return value
    raise ValueError(f"merge_ready row is missing {names[0]}: {dict(row)!r}")


def _facts(engine: Any, row: Mapping[str, Any], job_id: str, triage: Any, lane: Lane | None, **extra: Any) -> Any:
    age = row.get("age_min")
    return engine.RowFacts(
        job_id=job_id,
        state=engine.State.MERGE_READY,
        triage=triage,
        age_min=float(age) if age is not None else 0.0,
        submitter=str(row.get("submitter") or "operator"),
        repo_owner=str(row.get("repo_owner") or (lane.repo_owner if lane else "operator")),
        repo_class=lane.repo_class if lane else "normal",
        **extra,
    )


def decide_retarget(row: Mapping[str, Any], lanes: Mapping[str, Lane], engine: Any = None) -> RetargetDecision:
    """Decide one merge_ready row against the lanes through the disposition engine."""
    engine = engine or _default_engine()
    job_id = str(_row_field(row, "id", "job_id"))
    repo = str(_row_field(row, "repo"))
    base = str(_row_field(row, "base_branch", "base"))
    merged = row.get("base_merged_into_target")
    lane = lanes.get(repo)

    if lane is None:
        d = engine.decide(_facts(engine, row, job_id, engine.Triage.REPO_NOT_CONFIGURED, None))
        return RetargetDecision(
            job_id,
            repo,
            base,
            "ask",
            "repo_not_configured",
            d.action.value,
            d.tier.value,
            reason=f"repo {repo!r} has no lane in the merge-pass table; one question to {d.human}",
            human=d.human,
            question=d.question,
            engine_reason=d.reason,
        )

    gate = "" if lane.apply else " (lane apply=false)"
    if lane.is_target(base):
        d = engine.decide(_facts(engine, row, job_id, engine.Triage.APPROVED_UNMERGED, lane))
        tier = d.tier.value
        reason = f"base {base!r} is a target of lane {lane.name!r}; {d.reason}"
        if not lane.apply and tier == engine.Tier.AUTO.value:
            tier = engine.Tier.APPROVAL.value
            reason += "; merge needs approval (lane apply=false)"
        reason += f"; merge_policy={lane.merge_policy}"
        return RetargetDecision(
            job_id,
            repo,
            base,
            "merge",
            "base_is_target",
            d.action.value,
            tier,
            reason,
            lane=lane.name,
            target=base,
            apply=lane.apply,
            engine_reason=d.reason,
            policy=lane.merge_policy,
            merge_cap_per_hour=lane.merge_cap_per_hour,
        )

    if lane.target.endswith("*"):
        # glob-only lane: there is no exact branch to retarget onto, so ask once
        d = engine.decide(_facts(engine, row, job_id, engine.Triage.STALE_BASE, lane, rebase_clean=False))
        question = (
            f"{job_id}: base {base!r} is not a target of lane {lane.name!r} and the lane only lists patterns "
            f"({', '.join(lane.targets)}); rebase onto one of those branches by hand, add {base!r} to the lane, or close?"
        )
        return RetargetDecision(
            job_id,
            repo,
            base,
            "ask",
            "no_exact_target",
            d.action.value,
            d.tier.value,
            reason=f"lane {lane.name!r} has no exact target to retarget onto; one question to {d.human}",
            lane=lane.name,
            target=None,
            apply=lane.apply,
            human=d.human,
            question=question,
            engine_reason=d.reason,
            policy=lane.merge_policy,
            merge_cap_per_hour=lane.merge_cap_per_hour,
        )

    if lane.is_alias(base):
        rule = "alias"
        why = f"base {base!r} is an older long-lived line of {lane.target!r} (lane alias)"
    elif merged is True:
        rule = "ancestor"
        why = f"base {base!r} is merged into {lane.target!r} (git merge-base --is-ancestor)"
    else:
        rule = "diverged" if merged is False else "unknown_history"
        d = engine.decide(_facts(engine, row, job_id, engine.Triage.STALE_BASE, lane, rebase_clean=False))
        state = "has diverged from" if merged is False else "is not known to be merged into"
        question = (
            f"{job_id}: base {base!r} is not a target of lane {lane.name!r} and {state} {lane.target!r}; "
            f"rebase onto {lane.target!r} by hand, add {base!r} to the lane allowlist, or close?"
        )
        return RetargetDecision(
            job_id,
            repo,
            base,
            "ask",
            rule,
            d.action.value,
            d.tier.value,
            reason=f"base {base!r} is neither a lane target nor a merged ancestor/alias; one question to {d.human}",
            lane=lane.name,
            target=None,
            apply=lane.apply,
            human=d.human,
            question=question,
            engine_reason=d.reason,
            policy=lane.merge_policy,
            merge_cap_per_hour=lane.merge_cap_per_hour,
        )

    d = engine.decide(_facts(engine, row, job_id, engine.Triage.TARGET_MISMATCH, lane))
    merge_tier = engine.Tier.APPROVAL.value if not lane.apply else engine.Tier.AUTO.value
    reason = f"{why}; retarget onto {lane.target!r} [{d.tier.value}]; merge after retarget: {merge_tier}{gate}"
    return RetargetDecision(
        job_id,
        repo,
        base,
        "retarget",
        rule,
        d.action.value,
        d.tier.value,
        reason,
        lane=lane.name,
        target=lane.target,
        apply=lane.apply,
        engine_reason=d.reason,
        policy=lane.merge_policy,
        merge_cap_per_hour=lane.merge_cap_per_hour,
    )


# ---- dry-run report --------------------------------------------------------------------


def dry_run_report(rows: Iterable[Mapping[str, Any]], lanes: Mapping[str, Lane], engine: Any = None) -> dict[str, Any]:
    """Decide every row; returns counts, per-rule totals and per-row reasoning."""
    engine = engine or _default_engine()
    decisions = [asdict(decide_retarget(row, lanes, engine)) for row in rows]
    outcomes = Counter(d["outcome"] for d in decisions)
    by_rule = Counter(d["rule"] for d in decisions)
    return {
        "dry_run": True,
        "loop": LOOP,
        "counts": {
            "rows": len(decisions),
            "retargeted": outcomes["retarget"],
            "questions": outcomes["ask"],
            "merge_pending": outcomes["merge"],
        },
        "by_rule": dict(by_rule),
        "decisions": decisions,
    }


def format_report(report: Mapping[str, Any]) -> str:
    """One line of reasoning per row plus the totals."""
    lines = [f"merge lanes dry_run: {report['counts']['rows']} merge_ready rows"]
    for d in report["decisions"]:
        arrow = f"{d['base_branch']} -> {d['target']}" if d["target"] else d["base_branch"]
        lines.append(
            f"  {d['job_id']:<8} {d['repo']:<12} {d['outcome']:<8} rule={d['rule']:<19} {d['action']} [{d['tier']}] {arrow}"
        )
        lines.append(f"           {d['reason']}")
        if d["question"]:
            lines.append(f"           question for {d['human']}: {d['question']}")
    c = report["counts"]
    lines.append(f"totals: retargeted={c['retargeted']} questions={c['questions']} merge_pending={c['merge_pending']}")
    lines.append("by rule: " + ", ".join(f"{k}={v}" for k, v in sorted(report["by_rule"].items())))
    return "\n".join(lines)


# ---- writes behind the mode -----------------------------------------------------------


def record_decisions(connection: sqlite3.Connection, report: Mapping[str, Any], mode: str | None = None) -> int:
    """Write one replayable ``decisions`` row per decision, tagged with the mode."""
    mode = resolve_mode(mode)
    _create_lifecycle_schema(connection)
    now = time.time()
    with connection:
        for d in report["decisions"]:
            inputs = {k: d[k] for k in ("repo", "base_branch", "lane", "apply")}
            outcome = {k: d[k] for k in ("outcome", "target", "reason", "human", "question", "engine_reason")}
            connection.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    uuid.uuid4().hex,
                    d["job_id"],
                    LOOP,
                    f"{d['outcome']}:{d['rule']}",
                    d["action"],
                    d["tier"],
                    mode,
                    json.dumps(inputs),
                    json.dumps(outcome),
                    now,
                ),
            )
    return len(report["decisions"])


def apply_retargets(
    connection: sqlite3.Connection, report: Mapping[str, Any], mode: str | None = None
) -> dict[str, Any]:
    """Set ``lifecycle.target_branch`` for retargeted rows; ``dry_run`` writes nothing.

    Only existing lifecycle rows are updated (a row without one is listed under
    ``skipped``), questions and merges are left alone, and ``merge_lanes.apply``
    is never touched.
    """
    mode = resolve_mode(mode)
    result: dict[str, Any] = {"mode": mode, "written": False, "retargeted": [], "skipped": []}
    if mode != "live":
        return result
    _create_lifecycle_schema(connection)
    now = time.time()
    with connection:
        for d in report["decisions"]:
            if d["outcome"] != "retarget" or not d["target"]:
                result["skipped"].append(d["job_id"])
                continue
            cursor = connection.execute(
                "UPDATE lifecycle SET target_branch = ?, updated_at = ? WHERE job_id = ?",
                (d["target"], now, d["job_id"]),
            )
            (result["retargeted"] if cursor.rowcount else result["skipped"]).append(d["job_id"])
    result["written"] = True
    return result


# ---- command line --------------------------------------------------------------------


def _load_rows(path: str | Path) -> list[dict[str, Any]]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    rows = data["rows"] if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise ValueError("rows file must be a JSON list or an object with a 'rows' list")
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Merge lanes: load the merge-pass table and report retarget decisions."
    )
    parser.add_argument("--toml", required=True, help="merge-pass target table (TOML with [repos.<name>] sections)")
    parser.add_argument("--rows", required=True, help="JSON file of merge_ready rows (list, or {'rows': [...]})")
    parser.add_argument(
        "--db", default=None, help="SQLite bus database: records decisions; live mode also syncs lanes and retargets"
    )
    parser.add_argument("--mode", default=None, choices=MODES, help=f"overrides {MODE_ENV} (default dry_run)")
    parser.add_argument(
        "--allow-apply-flip",
        action="append",
        default=[],
        metavar="LANE",
        help="raise this lane's stored apply=false to the table's apply=true (repeatable; live mode writes it)",
    )
    parser.add_argument(
        "--allow-policy-auto",
        action="append",
        default=[],
        metavar="LANE",
        help="let this lane's merge_policy become the table's 'auto' (repeatable; live mode writes it)",
    )
    parser.add_argument(
        "--engine", default=None, help=f"dotted path of the disposition engine module (default {DEFAULT_ENGINE})"
    )
    args = parser.parse_args(argv)
    mode = resolve_mode(args.mode)
    lanes = load_lanes_toml(args.toml)
    report = dry_run_report(_load_rows(args.rows), lanes, engine=_default_engine(args.engine))
    print(format_report(report))
    if args.db:
        connection = sqlite3.connect(args.db)
        try:
            plan = sync_lanes(
                connection,
                lanes,
                mode=mode,
                allow_apply_flip=args.allow_apply_flip,
                allow_policy_auto=args.allow_policy_auto,
            )
            print(
                f"lanes sync [{mode}]: insert={len(plan['insert'])} update={len(plan['update'])} "
                f"unchanged={len(plan['unchanged'])} apply_flipped={plan['apply_flipped']} "
                f"apply_flip_refused={plan['apply_flip_refused']} "
                f"policy_auto_raised={plan['policy_auto_raised']} policy_auto_refused={plan['policy_auto_refused']}"
            )
            for name, row in sorted(plan["rows"].items()):
                print(
                    f"  {name}: apply={bool(row['apply'])} merge_policy={row['merge_policy']} "
                    f"cap={row['merge_cap_per_hour']}"
                )
            n = record_decisions(connection, report, mode=mode)
            applied = apply_retargets(connection, report, mode=mode)
            print(f"decisions recorded: {n} [{mode}]; lifecycle retargeted: {len(applied['retargeted'])}")
        finally:
            connection.close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
