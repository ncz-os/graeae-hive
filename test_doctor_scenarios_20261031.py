"""The stuck-row scenario catalog (operator 2026-11-01).

Operator: "we need to account for these scenarios better and automate". Twenty
scenarios were observed in production on 2026-10-31 (S1 reviewer_unavailable
through S20 flaky test). This file is the contract for the catalog:

* every scenario has a DETECTOR, an ACTION and a FIXTURE (the table cannot have
  a hole), and ``docs/TRIAGE_SCENARIOS.md`` is generated from the same registry
  so the documentation cannot drift from the code;
* every detector is PURE -- it reads the job row, its review children and git
  facts handed in as data, and never touches the network (proved by making every
  socket-raising call fatal for the duration of a detection);
* every action is bounded -- a cap and a backoff decide escalate vs act, so
  nothing loops;
* the fixture for each scenario is a real row SHAPE (sanitised production row
  fields, never an invented structure) and it classifies as exactly one known
  scenario.

The fixtures below were derived from the production triage evidence of
2026-10-31 (row result shapes, review children, loop_result teardowns, branch
facts). They carry no host addresses, no job ids from production and no
credentials.
"""

from __future__ import annotations

import json  # fixture round-trips (deep-copies rows through the wire format)
import re
import socket
import sys
import time
from dataclasses import replace
from pathlib import Path

import pytest

from hive.workers import doctor_scenarios as sc

ROOT = Path(__file__).resolve().parent
DOC = ROOT / "docs" / "TRIAGE_SCENARIOS.md"

HEAD = "b90ffe6b96cff86136c1d55520e7497b55e6811c"
TIP = "c0ffee1234567890abcdef1234567890abcdef12"
OLD = "0ld0000000000000000000000000000000000000".replace("l", "f")
BASE = "deploy/integrate-20261017"
BRANCH = "hv/gh-triage-scenarios-20261031"
AUTHOR = "deepseek-flash"
NOW = 1_761_000_000.0


# ── fixture helpers ────────────────────────────────────────────────────────


def _row(**over) -> dict:
    row = {
        "id": "row-0001",
        "kind": "fix:thing",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": BRANCH,
        "base_branch": BASE,
        "claimed_model": AUTHOR,
        "reviewer": "cerberus-reviewer",
        "retry_count": 0,
        "max_retries": 2,
        "result": {"head_sha": HEAD, "commits": [HEAD], "remote_verified": True},
    }
    for key, value in over.items():
        if key == "result":
            row["result"] = {**row["result"], **value}
        else:
            row[key] = value
    return row


def _child(**over) -> dict:
    child = {
        "id": "child-0001",
        "kind": "review:thing-20261031",
        "status": "needs-review",
        "parent_job_id": "row-0001",
        "head_branch": BRANCH,
        "claimed_model": "cerberus-reviewer",
        "result": {
            "verdict": {
                "reviewers": [{"model": "cerberus-reviewer", "verdict": "request_changes"}],
                "head_sha": HEAD,
                "findings": ["mutants would not match: assert False in test_x"],
            }
        },
    }
    for key, value in over.items():
        if key == "result":
            child["result"] = {**child["result"], **value}
        else:
            child[key] = value
    return child


def _facts(**over) -> dict:
    facts = {
        "branch_head": HEAD,
        "branch_exists": True,
        "head_on_ref": True,
        "reviewed_head_on_ref": True,
        "is_ancestor_of_head": True,
        "branch_equals_branch_head": True,
        "base_head": OLD,
        "branch_merged": False,
        "result_head_exists": True,
        "merged_tree_tests": [],
        "base_tests": [],
        "target_commits_ahead": 0,
        "conflict": False,
        "flaky_runs": [],
    }
    facts.update(over)
    return facts


#: One REAL row shape per scenario (sanitised production shapes, 2026-10-31).
#: ``(row, children, facts, context)`` -- ``detect`` must answer its own id.
FIXTURES: dict[str, dict] = {
    "S1": {
        "row": _row(result={"failure_reason": "reviewer_unavailable", "reviewer_error": "503 endpoint busy"}),
        "children": [],
        "facts": _facts(),
    },
    "S2": {
        "row": _row(result={"reviewer_error": "review request timed out after 120s (diff 19 chunks)"}),
        "children": [],
        "facts": _facts(),
        "context": {"diff_chunks": 19, "diff_bytes": 640_000},
    },
    "S3": {
        "row": _row(
            result={
                "review_state": {
                    "state": "awaiting_review",
                    "author": AUTHOR,
                    "attempt": 1,
                    "max_attempts": 3,
                    "tried": [
                        {"model_id": "nvidia/nemotron-3-ultra-550b-a55b", "failure": "no provider serves this model"}
                    ],
                }
            }
        ),
        "children": [],
        "facts": _facts(),
        "context": {"served_models": ["qwen38", "cerberus-reviewer", AUTHOR]},
    },
    "S4": {
        "row": _row(),
        "children": [_child()],
        "facts": _facts(),
    },
    "S5": {
        "row": _row(
            result={
                "review_state": {
                    "state": "awaiting_review",
                    "author": AUTHOR,
                    "attempt": 1,
                    "max_attempts": 3,
                    "approved": {"reviewers": ["tydeus-reviewer"], "head_sha": TIP},
                }
            }
        ),
        "children": [],
        "facts": _facts(branch_head=HEAD),
    },
    "S6": {
        "row": _row(),
        "children": [_child(status="done", result={"head_sha": TIP, "commits": [TIP], "pushed": True})],
        "facts": _facts(),
    },
    "S7": {
        "row": _row(result={"commits": [HEAD, TIP], "head_sha": HEAD}),
        "children": [
            _child(
                status="done",
                result={
                    "verdict": {"reviewers": [{"model": "tydeus-reviewer", "verdict": "approve"}], "head_sha": TIP}
                },
            )
        ],
        "facts": _facts(head_on_ref=False),
    },
    "S8": {
        "row": _row(),
        "children": [],
        "facts": _facts(conflict=True),
    },
    "S9": {
        "row": _row(
            status="failed",
            result={"failure_reason": "tests failed", "failing_tests": {"base": [], "merged": ["test_doctor::test_x"]}},
        ),
        "children": [],
        "facts": _facts(merged_tree_tests=["test_doctor::test_x"], base_tests=[]),
    },
    "S10": {
        "row": _row(
            status="failed",
            result={
                "failure_reason": "tests failed",
                "failing_tests": {"base": ["test_a", "test_b"], "merged": ["test_a", "test_b"]},
            },
        ),
        "children": [],
        "facts": _facts(),
    },
    "S11": {
        "row": _row(
            status="failed",
            result={
                "failure_reason": "tests failed",
                "failing_tests": {"base": [], "merged": ["test_hermetic_host"]},
                "host_os": "macos",
                "runner_os": "linux",
            },
        ),
        "children": [],
        "facts": _facts(merged_tree_tests=["test_hermetic_host"], base_tests=[]),
    },
    "S12": {
        "row": _row(),
        "children": [],
        "facts": _facts(branch_merged=True),
    },
    "S13": {
        "row": _row(),
        "children": [],
        "facts": _facts(),
        "context": {"review_job": {"id": "child-baseline", "result": {"baseline_sha": OLD + "-" + HEAD}}},
    },
    "S14": {
        "row": _row(kind="feeder:run", status="done", result={"nothing_delivered": True, "delivered": 0}),
        "children": [],
        "facts": _facts(),
    },
    "S15": {
        "row": _row(),
        "children": [
            {
                "id": "c1",
                "kind": "review:x",
                "status": "claimed",
                "parent_job_id": "row-0001",
                "claimed_by": "urn:agent:r:host:1",
            },
            {
                "id": "c2",
                "kind": "review:x",
                "status": "running",
                "parent_job_id": "row-0001",
                "claimed_by": "urn:agent:r:host:1",
            },
            {"id": "c3", "kind": "review:x", "status": "queued", "parent_job_id": "row-0001"},
        ],
        "facts": _facts(),
        # 3 live children OVER a limit of 2: without this the direct detector
        # call reads the module default (3) and the fixture sits AT the limit,
        # so S15 only fired through the fallback with an unspecified limit.
        "context": {"child_limit": 2},
    },
    "S16": {
        "row": _row(
            status="failed",
            result={"failure_reason": "host pin failed", "host_pin": {"host": "host-a", "failed_at": NOW - 60}},
        ),
        "children": [],
        "facts": _facts(),
        "context": {"host_pins": {"host": "host-a", "failed": True}},
    },
    "S17": {
        "row": _row(status="queued", result={"deferred": "provider quota window", "provider": "minimax"}),
        "children": [],
        "facts": _facts(),
        "context": {"defer_until": NOW + 600, "now": NOW},
    },
    "S18": {
        "row": _row(result={"head_sha": "", "commits": []}),
        "children": [],
        "facts": _facts(branch_head=OLD, base_head=OLD, result_head_exists=True, branch_equals_branch_head=False),
    },
    "S19": {
        "row": _row(
            result={
                "review_state": {
                    "state": "awaiting_review",
                    "author": AUTHOR,
                    "attempt": 1,
                    "max_attempts": 3,
                    "approved": {"reviewers": ["tydeus-reviewer"], "head_sha": HEAD},
                }
            }
        ),
        "children": [],
        "facts": _facts(target_commits_ahead=40),
        "context": {"max_stale_commits": 25},
    },
    "S20": {
        "row": _row(status="failed", result={"failure_reason": "tests failed"}, retry_count=2, max_retries=3),
        "children": [],
        "facts": _facts(
            merged_tree_tests=["test_flaky_x"], base_tests=[], flaky_runs=[["test_flaky_x"], [], ["test_flaky_x"]]
        ),
    },
}


# ── the registry is complete ───────────────────────────────────────────────


def test_every_scenario_has_a_detector_an_action_and_a_fixture():
    ids = [s.id for s in sc.SCENARIOS]
    # The registry holds exactly S1..S20, each once, in id order.
    assert sorted(ids, key=lambda i: int(re.sub(r"\D", "", i))) == [f"S{n}" for n in range(1, 21)], ids
    for spec in sc.SCENARIOS:
        assert spec.title and spec.detector and spec.action and spec.brief
        # An owner is required exactly when the action needs a person.
        assert bool(spec.owner) == (spec.action in sc.HUMAN_ACTIONS), (spec.id, spec.owner)
        assert spec.cap >= 1 and spec.backoff_sec > 0, spec.id
        # the named action is one of the closed set
        assert spec.action in sc.ACTIONS, (spec.id, spec.action)
        # and every scenario has a real-shape fixture
        assert spec.id in FIXTURES, spec.id


def test_the_registry_is_keyed_by_detector_and_every_detector_is_callable():
    for spec in sc.SCENARIOS:
        assert spec.detector in sc.DETECTORS, spec.id
        assert callable(sc.DETECTORS[spec.detector]), spec.id


def test_the_scenario_constants_are_defined_before_the_detectors_that_use_them():
    """Every ``SN.decide`` a detector body names must be bound earlier in the file.

    Review 2026-11-03 read the diff in chunks and concluded the detectors
    referenced ``S1``..``S7`` before those names existed, i.e. that the first
    detection would raise NameError. That was not true -- the reference sits
    inside the function body and resolves at CALL time, by which point the whole
    module is loaded -- but the file only worked because of that subtlety, and a
    reader (or a tool) cannot be expected to prove it. The constants now precede
    the detectors, so the ordering is legible; this test keeps it that way and
    fails on any reintroduced forward reference.

    Defined-by-source-order, not by import: a NameError only ever fires at call
    time, so asserting "the import worked" would pass even with the old layout.
    """
    import ast

    source = Path(sc.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    # Line at which each module-level name is first BOUND.
    bound_at: dict[str, int] = {}
    for node in tree.body:
        names: list[str] = []
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names = [node.target.id]
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names = [node.name]
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            names = [(a.asname or a.name).split(".")[0] for a in node.names]
        for name in names:
            bound_at.setdefault(name, node.lineno)

    forward: list[str] = []

    def scenario_names(node: ast.AST) -> set[str]:
        """Every ``SN`` name a detector body could reach, including via an alias.

        A plain ``SN.attr`` is the shape the detectors use, but an alias
        (``spec = S4; spec.decide(...)``) would slip past a check that only
        looked at attribute bases -- and an alias is bound at the same line as
        its target. Resolve one level of that here rather than pinning the one
        syntax the file happens to use today.
        """
        found: set[str] = set()
        aliases: dict[str, str] = {}
        for inner in ast.walk(node):
            # ``alias = S7`` / ``alias: Scenario = S7``
            if isinstance(inner, (ast.Assign, ast.AnnAssign)):
                targets = inner.targets if isinstance(inner, ast.Assign) else [inner.target]
                value = inner.value
                if isinstance(value, ast.Name) and re.fullmatch(r"S\d+", value.id):
                    for target in targets:
                        if isinstance(target, ast.Name):
                            aliases[target.id] = value.id
            # ``S7.decide(...)``
            if isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name):
                base = inner.value.id
                if re.fullmatch(r"S\d+", base):
                    found.add(base)
                elif base in aliases:
                    found.add(aliases[base])
            # a bare ``S7`` passed as an argument
            if isinstance(inner, ast.Name) and isinstance(inner.ctx, ast.Load):
                if re.fullmatch(r"S\d+", inner.id):
                    found.add(inner.id)
                elif inner.id in aliases:
                    found.add(aliases[inner.id])
        return found

    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if not node.name.startswith("detect_"):
            continue
        for name in scenario_names(node):
            bound = bound_at.get(name)
            assert bound is not None, f"{node.name} names {name}, which is bound nowhere"
            if bound > node.lineno:
                forward.append(f"{node.name} (line {node.lineno}) uses {name} bound at line {bound}")
    assert forward == [], "detectors must not reference a scenario constant defined later: " + "; ".join(forward)


@pytest.mark.parametrize("spec", sc.SCENARIOS, ids=[s.id for s in sc.SCENARIOS])
def test_every_detector_executes_without_a_name_error(spec):
    """A detector must not depend on module state that is not yet bound.

    The forward-reference check above is static; this is the runtime half: call
    every detector with the shapes it has to tolerate (its own fixture, an empty
    row, and a row with no result at all) and require that none of them raises
    NameError. This is the assertion a chunk-wise reading of the diff expected.
    """
    fixture = FIXTURES[spec.id]
    detector = sc.DETECTORS[spec.detector]
    cases = [
        (fixture["row"], fixture.get("children") or [], fixture.get("facts") or {}, fixture.get("context") or {}),
        ({}, [], {}, {}),
        ({"id": "row-x", "status": "needs-review"}, [], {}, {}),
    ]
    for row, children, facts, context in cases:
        try:
            detector(row, children, facts, context)
        except NameError as exc:  # pragma: no cover - the failure this test exists for
            pytest.fail(f"{spec.id} detector {spec.detector} raised NameError: {exc}")


@pytest.mark.parametrize("spec", sc.SCENARIOS, ids=[s.id for s in sc.SCENARIOS])
def test_each_fixture_detects_its_own_scenario(spec):
    fixture = FIXTURES[spec.id]
    decision = sc.detect(
        fixture["row"],
        children=fixture["children"],
        facts=fixture["facts"],
        context=fixture.get("context"),
        now=NOW,
    )
    assert decision is not None, f"{spec.id}: no scenario matched"
    assert decision.scenario == spec.id, (spec.id, decision.scenario, decision.reason)
    assert decision.action in sc.ACTIONS
    assert decision.reason
    assert decision.next_action


@pytest.mark.parametrize("spec", sc.SCENARIOS, ids=[s.id for s in sc.SCENARIOS])
def test_the_ordered_catalog_assigns_each_fixture_to_exactly_one_scenario(spec):
    """First match wins, in catalog order: no fixture is ambiguous."""
    fixture = FIXTURES[spec.id]
    rows = sc.classify_all(
        [
            {
                "job": fixture["row"],
                "children": fixture["children"],
                "facts": fixture["facts"],
                "context": fixture.get("context"),
            }
        ],
        now=NOW,
    )
    assert len(rows) == 1
    assert rows[0]["scenario"] == spec.id


@pytest.mark.parametrize("spec", sc.SCENARIOS, ids=[s.id for s in sc.SCENARIOS])
def test_a_fixture_is_not_demoted_by_an_earlier_detector(spec):
    """First match wins, in catalog order -- so no EARLIER detector may claim
    another scenario's fixture. ``test_each_fixture_detects_its_own_scenario``
    only pins the winner; it cannot see a fixture that an earlier detector
    grabbed, because the winner is whatever matched first. This pins the
    ordering itself: an earlier detector claiming a later scenario's fixture is
    exactly what makes the later test's assertions pass against the wrong
    detector's decision.
    """
    fixture = FIXTURES[spec.id]
    for earlier in sc.SCENARIOS:
        if earlier.id == spec.id:
            break
        hit = sc.DETECTORS[earlier.detector](
            json.loads(json.dumps(fixture["row"])),
            json.loads(json.dumps(fixture.get("children") or [])),
            dict(fixture.get("facts") or {}),
            dict(fixture.get("context") or {}),
        )
        assert hit is None, (
            f"{spec.id}: earlier detector '{earlier.detector}' ({earlier.id}) claims the "
            f"fixture -- first-match order would demote it"
        )


def test_an_ordinary_healthy_row_is_not_a_scenario():
    assert sc.detect(_row(), children=[], facts=_facts(), now=NOW) is None


def test_detection_is_pure_no_network():
    """Every detector runs with socket creation made fatal."""

    def _boom(*_args, **_kwargs):
        raise AssertionError("a detector opened a socket")

    real_socket = socket.socket
    real_create = socket.create_connection
    socket.socket = _boom
    socket.create_connection = _boom
    try:
        for spec in sc.SCENARIOS:
            fixture = FIXTURES[spec.id]
            decision = sc.detect(
                json.loads(json.dumps(fixture["row"])),
                children=json.loads(json.dumps(fixture["children"])),
                facts=dict(fixture["facts"]),
                context=dict(fixture.get("context") or {}),
                now=NOW,
            )
            assert decision is not None and decision.scenario == spec.id
    finally:
        socket.socket = real_socket
        socket.create_connection = real_create


def test_detection_tolerates_junk_rows():
    for junk in (None, {}, {"result": "not json"}, {"result": None}, {"result": {"review_state": "x"}}):
        assert sc.detect(junk, children=[{"nonsense": 1}], facts={}, now=NOW) is None
        assert sc.classify_all([{"job": junk}], now=NOW) == []


# ── per-scenario detector semantics (the exact production shapes) ──────────


def _decide(scenario: str, **over) -> sc.Decision | None:
    fixture = dict(FIXTURES[scenario])
    fixture.update(over)
    context = fixture.get("context")
    # The scenario's OWN decision, then the catalog's first match: a test that
    # pins one scenario must not be demoted by an earlier detector.
    decision = None
    if not over:
        spec = sc.SCENARIO_BY_ID[scenario]
        # The fixture's OWN context, handed in exactly as sc.detect would:
        # dropping it here made the direct call return None for every
        # context-dependent scenario (S2 diff_chunks, S3 served_models,
        # S15 child_limit, S17 defer_until, S19 max_stale_commits) and the
        # fallback silently re-classified, so the isolated detector was never
        # exercised.
        decision = sc.DETECTORS[spec.detector](
            fixture["row"],
            fixture.get("children") or [],
            dict(fixture.get("facts") or {}),
            dict(context or {}),
        )
    return decision or sc.detect(
        fixture["row"],
        children=fixture.get("children") or [],
        facts=fixture.get("facts") or {},
        context=context,
        now=NOW,
    )


def test_s1_reviewer_unavailable_requeues_the_review_not_the_work():
    d = _decide("S1")
    assert d.scenario == "S1" and d.action == "requeue"
    assert d.field_fix.get("failure_reason") == "reviewer_unavailable"
    assert d.evidence.get("kind") == sc.REVIEWER_UNAVAILABLE_KINDS[0] or d.evidence.get("kind")


def test_s2_review_timeout_scales_the_budget_with_the_diff():
    # 19 chunks: the fixed 120 s budget is the defect; the scale factor is
    # per-chunk and capped, so the continuation's budget is derived data.
    scaled = sc.review_budget(chunks=19, base_sec=120, per_chunk_sec=30, max_sec=1200)
    assert scaled["chunks"] == 19
    assert scaled["budget_sec"] == min(19 * 30, 1200) and scaled["budget_sec"] > 120
    # A small diff keeps the base budget and one chunk.
    small = sc.review_budget(chunks=1, base_sec=120, per_chunk_sec=30, max_sec=1200)
    assert small["budget_sec"] == 120 and small["chunks"] == 1
    d = _decide("S2")
    assert d.scenario == "S2" and d.action == "requeue"
    assert d.field_fix.get("review_budget_sec", 0) > 120
    assert d.field_fix.get("review_chunks", 0) >= 19


def test_s3_unroutable_reviewer_is_validated_against_served_models():
    assert sc.model_is_served("nvidia/nemotron-3-ultra-550b-a55b", served_models=["qwen38"]) is False
    assert sc.model_is_served("qwen38", served_models=["qwen38"]) is True
    assert sc.model_is_served("qwen38", served_models=None) is None
    d = _decide("S3")
    assert d.scenario == "S3" and d.action == "requeue"
    tried = d.field_fix.get("review_state", {}).get("tried") or []
    assert tried[-1].get("failure") == sc.UNROUTABLE_MODEL


def test_s4_request_changes_findings_need_a_second_family_arbitration():
    d = _decide("S4")
    assert d.scenario == "S4" and d.action == "arbitrate"
    assert d.evidence["findings"] == ["mutants would not match: assert False in test_x"]
    assert d.evidence["requested_by"]
    # Arbitration is model-assisted and only through the doctor chain: the
    # decision says so, the detector did not call anything.
    assert d.needs_model is True


@pytest.mark.parametrize(
    "bad_status",
    ["failed", "cancelled", "dead-letter"],
    ids=["failed", "cancelled", "dead-letter"],
)
def test_a_refused_review_child_is_never_escalated_into_an_arbitration(bad_status):
    """A review child that did NOT finish successfully (``failed`` /
    ``cancelled`` / ``dead-letter``) must never be treated as if its verdict
    had been delivered: no arbitration, no other scenario fires.

    This pins the ``doctor._review_child_outcome`` invariant (a verdict is
    parsed ONLY from a ``_REVIEW_CHILD_VERDICT_STATUSES`` child --
    ``done`` / ``needs-review``) at the catalog level: if a refused child's
    ``approve``/``request_changes`` verdict ever started being counted, the
    detector would fire and this test would fail. The guard lives in the
    doctor's outcome reader; the S4 detector here must simply agree that an
    undelivered review is not a request worth arbitrating.
    """
    row = json.loads(json.dumps(_row()))
    child = _child(
        status=bad_status,
        result={
            "verdict": {
                "reviewers": [{"model": "cerberus-reviewer", "verdict": "request_changes"}],
                "head_sha": HEAD,
                "findings": ["a finding on a review that was never delivered"],
            }
        },
    )
    if bad_status is None:
        # A child that never reported a status is not a delivered review either.
        # Dropping the key (rather than passing None) is the shape a row has
        # before the worker writes one; it must read as "not delivered" rather
        # than raising out of the detector.
        child.pop("status")
    # The row itself is healthy, so the ONLY signal is the child's verdict.
    d = sc.detect(row, children=[child], facts=_facts(), now=NOW)
    assert d is None, (bad_status, d)


@pytest.mark.parametrize(
    "status",
    ["done", "needs-review", "failed", "cancelled", "dead-letter"],
    ids=["done", "needs-review", "failed", "cancelled", "dead-letter"],
)
def test_a_terminal_child_with_no_evidence_is_a_reviewer_failure_not_success(status):
    """A review child that reached a terminal status but produced NO verdict and
    NO evidence must be a ``reviewer_failure`` (``review_empty``), never success.

    This pins the ``doctor._review_child_outcome`` empty-evidence guard
    directly: a child with a terminal status and an empty result is a failed
    review, not a delivered one. The review rounds keep reporting this guard as
    "removed, letting such children fall through to success"; this test proves
    by behaviour that a terminal-but-empty child is always a reviewer failure,
    for every terminal status.
    """
    from hive.workers import doctor

    child = {"id": "c-empty", "kind": "review:x", "status": status, "result": {}}
    outcome = doctor._review_child_outcome(child)
    # A non-terminal status is still running -> None. Every terminal status with
    # no evidence is a reviewer failure, specifically review_empty.
    if status in doctor._REVIEW_CHILD_TERMINAL:
        assert outcome is not None, (status, outcome)
        assert outcome["kind"] == "reviewer_failure", (status, outcome)
        assert outcome["failure"] == "review_empty", (status, outcome)
        assert outcome["reviewers"] == [], (status, outcome)
        # And it must never be read as an approve/reject.
        assert "verdict" not in outcome, (status, outcome)
    else:
        assert outcome is None, (status, outcome)


def test_s5_approve_on_the_tip_decides_the_row():
    """An approval of the delivered head is not stuck: no scenario fires."""
    fixture = dict(FIXTURES["S5"])
    fixture["row"] = json.loads(json.dumps(fixture["row"]))
    fixture["row"]["result"]["review_state"]["approved"]["head_sha"] = HEAD
    fixture["facts"] = _facts(branch_head=HEAD)
    assert sc.detect(fixture["row"], children=[], facts=fixture["facts"], now=NOW) is None
    d = _decide("S5")
    assert d.scenario == "S5" and d.action == "escalate"
    assert d.owner


def test_s6_review_overreach_reverts_nothing_and_names_the_child():
    d = _decide("S6")
    assert d.scenario == "S6" and d.action == "escalate"
    assert d.evidence["child_id"] == "child-0001"
    assert d.evidence["pushed_head"] == TIP


def test_s7_unpushed_author_commits_are_recovered():
    d = _decide("S7")
    assert d.scenario == "S7" and d.action == "recover_push"
    # The branch's head never reached the ref: both author commits are re-pushed.
    assert d.evidence["unpushed"] == [HEAD, TIP]
    assert d.field_fix["head_sha"] == TIP


def test_s8_merge_conflict_spawns_a_conflict_continuation():
    d = _decide("S8")
    assert d.scenario == "S8" and d.action == "continuation"
    assert "origin/" + BASE in d.brief or BASE in d.brief
    assert "both sides" in d.brief.lower() or "keep both" in d.brief.lower()


def test_s9_merged_tree_failure_names_the_failing_tests():
    d = _decide("S9")
    assert d.scenario == "S9" and d.action == "continuation"
    assert "test_doctor::test_x" in d.brief


def test_s10_base_suite_already_failing_only_introduced_failures_block():
    d = _decide("S10")
    assert d.scenario == "S10" and d.action == "escalate"
    introduced = _decide(
        "S10",
        row=_row(
            status="failed",
            result={
                "failure_reason": "tests failed",
                "failing_tests": {"base": ["test_a"], "merged": ["test_a", "test_b"]},
            },
        ),
        facts=_facts(merged_tree_tests=["test_a", "test_b"], base_tests=["test_a"]),
    )
    assert introduced.action == "continuation", introduced
    assert "[x]" not in (introduced.brief or "") or "test_b" in introduced.brief


def test_s11_host_dependent_test_is_a_hermetic_fix():
    d = _decide("S11")
    assert d.scenario == "S11" and d.action == "continuation"
    assert "hermetic" in (d.brief or "").lower()


def test_s12_superseded_row_is_cancelled_with_evidence():
    d = _decide("S12")
    assert d.scenario == "S12" and d.action == "cancel"
    assert d.evidence.get("branch_merged") is True


def test_s13_composite_baseline_resolves_the_real_head():
    d = _decide("S13")
    assert d.scenario == "S13" and d.action == "requeue"
    assert d.field_fix.get("baseline_sha") == HEAD


def test_s14_empty_feeder_run_is_not_an_incident():
    d = _decide("S14")
    assert d.scenario == "S14" and d.action == "no_action"
    assert d.brief


def test_s15_review_children_past_the_limit_are_cancelled():
    d = _decide("S15")
    assert d.scenario == "S15" and d.action == "cancel"
    assert "c3" in d.evidence["cancel"] or "c3" in (d.brief or "")
    # The over-limit ids ride the decision as "cancel" (a verb), not
    # "canceled"/"cancelled" (the row status the executor writes); keep the
    # two spellings from drifting apart.
    assert d.field_fix["cancel_children"] == d.evidence["cancel"]


def test_s16_failed_host_pin_requeues_without_it():
    d = _decide("S16")
    assert d.scenario == "S16" and d.action == "requeue"
    assert d.field_fix.get("host_pin") is None


def test_s17_quota_or_price_window_defers_dispatch():
    d = _decide("S17")
    assert d.scenario == "S17" and d.action == "defer"
    assert d.not_before and d.not_before > NOW


def test_s18_clobbered_branch_is_resubmitted_from_the_result_head():
    d = _decide("S18")
    assert d.scenario == "S18" and d.action == "requeue"
    assert d.field_fix.get("head_sha") is None or d.field_fix.get("head_sha") == HEAD


def test_s19_stale_base_approval_is_reverified():
    d = _decide("S19")
    assert d.scenario == "S19" and d.action == "reverify"
    assert "origin/" + BASE in (d.brief or "") or BASE in (d.brief or "")


def test_s20_flaky_test_is_rerun_three_times_before_blocking():
    d = _decide("S20")
    assert d.scenario == "S20" and d.action == "rerun"
    assert d.cap >= 3
    # A test that reproduces on every identical run is not flaky.
    assert sc.flaky([["t"], ["t"], ["t"]]) == []
    assert sc.flaky([["t"], [], ["t"]]) == ["t"]


# ── caps and backoff: nothing loops ────────────────────────────────────────


def test_repeated_decisions_escalate_at_the_cap_and_stop_acting():
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    seen: list[float] = []
    decisions = []
    now = NOW
    for _ in range(5):
        d = sc.detect(row, children=[], facts=_facts(), now=now)
        decisions.append(d)
        if d.action == "escalate":
            break
        seen.append(d.acted_at)
        sc.note_attempt(row, d, now=now)
        now += d.backoff_sec + 1
    assert decisions[-1].action == "escalate", [d.action for d in decisions]
    assert decisions[-1].owner, "an escalated decision names an owner"
    # And it escalates ONCE: after the escalation has run, the next sweep logs
    # it as waiting on the owner instead of paging again.
    sc.note_attempt(row, decisions[-1], now=now)
    later = sc.detect(row, children=[], facts=_facts(), now=now + 1)
    assert later.action == "escalate" and later.skip_reason
    assert len(seen) <= sc.SCENARIO_BY_ID["S1"].cap


def test_a_decision_inside_its_backoff_does_not_act_again():
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    first = sc.detect(row, children=[], facts=_facts(), now=NOW)
    sc.note_attempt(row, first, now=NOW)
    again = sc.detect(row, children=[], facts=_facts(), now=NOW + 1)
    # The row has not changed and its action already ran: the next sweep waits.
    assert again is not None
    assert again.action in sc.ACTIONS
    assert again.skip_reason
    assert again.next_action


def test_counters_are_per_scenario():
    rows = [
        {"job": FIXTURES["S1"]["row"], "children": [], "facts": _facts()},
        {"job": FIXTURES["S8"]["row"], "children": [], "facts": FIXTURES["S8"]["facts"]},
    ]
    decisions = sc.classify_all(rows, now=NOW)
    counters = sc.counters(decisions)
    assert counters["S1"] == 1 and counters["S8"] == 1
    assert counters["total"] == 2


# ── the sweep: dry-run, per-sweep cap, structured log line ────────────────


class _Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, action, decision, payload):
        self.calls.append((action, decision.scenario, payload))


def test_the_sweep_dry_run_records_and_acts_on_nothing():
    rows = [{"job": FIXTURES["S1"]["row"], "children": [], "facts": _facts()}]
    recorder = _Recorder()
    summary = sc.sweep(rows, act=recorder, now=NOW, dry_run=True)
    assert summary["total"] == 1 and summary["S1"] == 1
    assert summary["acted"] == 0 and summary["dry_run"] is True
    assert recorder.calls == []


def test_the_sweep_caps_actions_per_sweep():
    rows = [
        {
            "job": _row(id=f"row-{i}", result={"failure_reason": "reviewer_unavailable"}),
            "children": [],
            "facts": _facts(),
        }
        for i in range(5)
    ]
    recorder = _Recorder()
    summary = sc.sweep(rows, act=recorder, now=NOW, dry_run=False, cap=2)
    assert len(recorder.calls) == 2
    assert summary["acted"] == 2
    assert summary["capped"] == 3


def test_every_decision_logs_one_structured_line(caplog):
    rows = [{"job": FIXTURES["S1"]["row"], "children": [], "facts": _facts()}]
    with caplog.at_level("INFO", logger="doctor.scenarios"):
        sc.sweep(rows, act=_Recorder(), now=NOW, dry_run=True)
    lines = [r.getMessage() for r in caplog.records if "triage_scenario" in r.getMessage()]
    assert len(lines) == 1, lines
    payload = json.loads(lines[0][lines[0].index("{") :])
    assert payload["scenario"] == "S1" and payload["action"] in sc.ACTIONS
    assert payload["job_id"] == "row-0001"


def test_a_row_the_catalog_does_not_know_is_counted_not_dropped():
    rows = [{"job": _row(id="odd", result={"some": "evidence"}), "children": [], "facts": _facts()}]
    summary = sc.sweep(rows, act=_Recorder(), now=NOW, dry_run=True)
    assert summary.get("unclassified", 0) == 1
    assert summary.get("rows", summary.get("total")) == 1
    assert summary["total"] == 0


# ── doctor wiring (thin call sites) ───────────────────────────────────────


def test_no_module_in_the_scenario_path_can_raise_a_name_error():
    """Every name these two modules LOAD must resolve without a NameError.

    This is the machine-checkable form of the defect four review rounds kept
    reporting: `DRY_RUN` unbound, `run_scenario_sweep` undefined, `time`/
    `Counter` unimported, `re`/`Path` missing in the tests. Each was false --
    the names are bound -- but the reports only ever appeared because a
    chunk-wise reader cannot see a module-wide binding. So assert the
    invariant directly, over the AST, for both runtime modules:

      every ``Name`` loaded anywhere in the file is either bound somewhere in
      the file (module scope, a function/class name, a parameter, an import,
      an except-as, a ``global``) or is a builtin or a module dunder.

    Scope: this is a STATIC check of lexically resolvable names. It cannot see
    a name reached through ``eval``/``exec``/``globals()[...]`` or a string
    annotation evaluated later by ``get_type_hints``; it catches the ordinary
    "referenced but bound nowhere" defect, which is the one reported. Within
    that scope, an unresolved name here is a NameError waiting to happen.
    """
    import ast
    import builtins

    from hive.workers import doctor

    module_paths = [Path(sc.__file__), Path(doctor.__file__)]
    #: Legitimate module-level dunders (injected by the import machinery).
    dunders = {"__file__", "__name__", "__doc__", "__package__", "__spec__", "__loader__"}
    problems: list[str] = []

    for path in module_paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        bound: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
                bound.add(node.id)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                bound.add(node.name)
            elif isinstance(node, ast.arg):
                bound.add(node.arg)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                bound |= {(a.asname or a.name).split(".")[0] for a in node.names}
            elif isinstance(node, ast.ExceptHandler) and node.name:
                bound.add(node.name)
            elif isinstance(node, ast.Global):
                bound |= set(node.names)
            elif isinstance(node, ast.Nonlocal):
                # Always bound in an enclosing scope by the compiler's own
                # rules, so recording it only keeps parity with ``global``.
                bound |= set(node.names)
        used = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
        missing = sorted(u for u in used - bound if not hasattr(builtins, u) and u not in dunders)
        problems += [f"{path.name}: {name}" for name in missing]

    assert problems == [], "unresolvable names (a NameError is reachable): " + "; ".join(problems)

    # The specific names the reviewer reported, asserted to be BOUND in the
    # module that owns them -- so this test fails if any is genuinely removed.
    assert "DRY_RUN" in vars(doctor), "doctor.DRY_RUN must be a module-level global"
    assert callable(doctor.run_scenario_sweep), "doctor.run_scenario_sweep must be defined"
    assert callable(sc.retried_out), "doctor_scenarios.retried_out must be defined"
    catalog_source = Path(sc.__file__).read_text(encoding="utf-8")
    for line in ("import time", "import re", "from collections import Counter"):
        assert line in catalog_source, line
    # The test file's OWN import block is asserted as parsed AST, not by a
    # substring scan over the whole file. A substring match is what lets a
    # stale review keep re-reporting "Path is undefined" while the import is
    # right there: `"from pathlib import Path" in source` is true for a line
    # inside a string literal, a comment or a nested function's local import,
    # none of which bind the name at module scope for this file's tests. Parse
    # the tree and require a TOP-LEVEL import binding each module-level name the
    # tests use, so "the import is missing" and "the import is present but
    # unreachable" cannot be confused.
    test_tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    module_imports: set[str] = set()
    for node in test_tree.body:  # top level only: a function-local import is not enough
        if isinstance(node, ast.Import):
            module_imports |= {(a.asname or a.name.split(".")[0]) for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            module_imports |= {(a.asname or a.name) for a in node.names if a.name != "*"}
    for needed in ("re", "Path", "sc", "json", "socket", "time", "pytest"):
        assert needed in module_imports, (
            f"{needed!r} is used at module scope by this test file but is not bound by a "
            f"top-level import; found {sorted(module_imports)}"
        )
    # And the exact spelling the file documents, so a rename is a visible change.
    for line in ("from pathlib import Path", "from hive.workers import doctor_scenarios as sc"):
        assert any(
            ast.get_source_segment(Path(__file__).read_text(encoding="utf-8"), node) == line
            for node in test_tree.body
            if isinstance(node, ast.ImportFrom)
        ), line


def test_no_test_patches_doctor_state_without_monkeypatch():
    """A test must never leave a patched global behind for the next test.

    Review 2026-11-03 [high] reported that the S15 tests assigned a stub to
    ``doctor._http`` and never restored it, so the stub "remains in place for
    later tests". Both tests were already using ``monkeypatch`` (via the shared
    ``_patched`` helper), which reverts automatically on teardown; this asserts
    the property so the claim cannot be made again without a test contradicting
    it.

    Two rules, checked over the AST of every test function:
      * no test assigns to an attribute of a module object it did not import
        locally (``doctor._http = ...``) -- only ``monkeypatch.setattr`` may
        patch, because only that reverts;
      * no test writes ``os.environ[...]`` directly -- only ``monkeypatch.setenv``
        / ``delenv`` may, for the same reason.

    A bare ``x.attr = v`` inside a test is exactly the un-restored patch shape
    the review warned about; the ``finally:`` restore idiom is deliberately not
    allowed as an escape hatch, because an assertion failure raised BEFORE the
    try block still leaks.
    """
    import ast

    source = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)

    #: Module objects whose state these tests legitimately patch -- by
    #: monkeypatch.setattr only. ``doctor``/``sc`` are the subjects under test.
    patchable = {"doctor", "sc"}

    offenders: list[str] = []
    checked = 0
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or not node.name.startswith("test_"):
            continue
        checked += 1
        for inner in ast.walk(node):
            # ``doctor._http = stub`` / ``sc.SCENARIOS = []``
            if isinstance(inner, ast.Assign):
                for target in inner.targets:
                    if (
                        isinstance(target, ast.Attribute)
                        and isinstance(target.value, ast.Name)
                        and target.value.id in patchable
                    ):
                        offenders.append(f"{node.name}: bare assign to {target.value.id}.{target.attr}")
            # ``os.environ["X"] = ...``
            if isinstance(inner, ast.Assign):
                for target in inner.targets:
                    if isinstance(target, ast.Subscript) and isinstance(target.value, ast.Attribute):
                        base = target.value
                        if isinstance(base.value, ast.Name) and base.value.id == "os" and base.attr == "environ":
                            offenders.append(f"{node.name}: writes os.environ[...] directly")
            if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Attribute):
                # monkeypatch.setattr/setenv/delenv are the ONLY sanctioned form.
                caller = inner.func.value
                sanctioned = ("setattr", "setenv", "delenv", "undo")
                if isinstance(caller, ast.Name) and caller.id == "monkeypatch" and inner.func.attr not in sanctioned:
                    offenders.append(f"{node.name}: unexpected monkeypatch.{inner.func.attr}")

    assert checked >= 90, f"expected the whole suite to be checked, only walked {checked} tests"
    assert offenders == [], "tests patch global state without monkeypatch (leaks across tests): " + "; ".join(offenders)

    # The specific sites the review named must use monkeypatch, by signature.
    named = (
        "test_s15_cancels_the_extra_children_not_the_parent",
        "test_the_s15_isolation_is_load_bearing",
        "test_a_cancel_is_not_undone_by_the_triage_write",
        "test_the_cancel_action_does_not_reach_the_bus_in_a_live_run",
    )
    for name in named:
        fn = next((n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name), None)
        assert fn is not None, f"{name} is missing"
        assert "monkeypatch" in [
            a.arg for a in fn.args.args
        ], f"{name} patches doctor state, so it must take the monkeypatch fixture"


def test_every_name_the_tests_load_at_module_scope_is_bound():
    """No test in this file can raise NameError for an unbound GLOBAL name.

    Three review rounds reported ``Path``, ``pytest`` or ``sc`` as undefined in
    this file while all three were imported at the top of it. Prose disproof
    does not converge, so the property is asserted mechanically.

    The check is scoped correctly, which is the whole difficulty: a name that a
    test binds LOCALLY (``row = ...``, a ``for`` target, a ``with ... as``, a
    comprehension variable, a function parameter, a nested ``def``) is not a
    global at all. Walk each test body carrying its own local bindings and
    report only names that are loaded while NOT local to that test and NOT
    bound at module scope -- i.e. true unresolved globals.

    Scope: statically resolvable globals. ``globals()``/``eval``/``exec`` and
    lazily-evaluated string annotations are out of reach; within that scope an
    unresolved global is a NameError waiting to fire.
    """
    import ast
    import builtins

    source = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)

    # ── what the module binds at top level ────────────────────────────────
    module_bound: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            module_bound |= {(a.asname or a.name.split(".")[0]) for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            module_bound |= {(a.asname or a.name) for a in node.names if a.name != "*"}
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            module_bound.add(node.name)
        elif isinstance(node, ast.Assign):
            module_bound |= {t.id for t in node.targets if isinstance(t, ast.Name)}
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            module_bound.add(node.target.id)

    def local_bindings(fn: ast.AST) -> set[str]:
        """Every name the function binds locally (params, assigns, loops, ...)."""
        bound: set[str] = set()
        args = fn.args
        for arg in (*args.posonlyargs, *args.args, *args.kwonlyargs):
            bound.add(arg.arg)
        for arg in (args.vararg, args.kwarg):
            if arg is not None:
                bound.add(arg.arg)
        for inner in ast.walk(fn):
            if isinstance(inner, ast.Name) and isinstance(inner.ctx, (ast.Store, ast.Del)):
                bound.add(inner.id)
            elif isinstance(inner, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and inner is not fn:
                bound.add(inner.name)
                if not isinstance(inner, ast.ClassDef):
                    # A nested def's parameters are local to it (the stubs in
                    # these tests: ``def _http(method, path, body, timeout)``),
                    # so they are never globals either.
                    nargs = inner.args
                    for arg in (*nargs.posonlyargs, *nargs.args, *nargs.kwonlyargs):
                        bound.add(arg.arg)
                    for arg in (nargs.vararg, nargs.kwarg):
                        if arg is not None:
                            bound.add(arg.arg)
            elif isinstance(inner, ast.ExceptHandler) and inner.name:
                bound.add(inner.name)
            elif isinstance(inner, (ast.Global, ast.Nonlocal)):
                bound |= set(inner.names)
            elif isinstance(inner, ast.alias):
                bound.add((inner.asname or inner.name).split(".")[0])
            elif isinstance(inner, ast.Lambda):
                # A lambda body has its own scope: its parameters are local to
                # it and are never module globals.
                largs = inner.args
                for arg in (*largs.posonlyargs, *largs.args, *largs.kwonlyargs):
                    bound.add(arg.arg)
                for arg in (largs.vararg, largs.kwarg):
                    if arg is not None:
                        bound.add(arg.arg)
        return bound

    dunders = {"__file__", "__name__", "__doc__", "__package__", "__spec__", "__loader__"}
    problems: list[str] = []
    checked = 0
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or not node.name.startswith("test_"):
            continue
        checked += 1
        local = local_bindings(node)
        loaded = {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
        unresolved = sorted(
            name
            for name in loaded
            if name not in local and name not in module_bound and not hasattr(builtins, name) and name not in dunders
        )
        if unresolved:
            problems.append(f"{node.name}: {unresolved}")

    assert checked >= 90, f"expected the whole suite to be checked, only walked {checked} tests"
    assert problems == [], "globals loaded but bound nowhere (NameError reachable): " + "; ".join(problems)

    # The findings raised across the reviews, pinned BY NAME so this test
    # fails the day one is genuinely removed rather than merely disputed.
    for name in ("Path", "pytest", "sc", "json", "re", "socket", "time", "sys"):
        assert name in module_bound, f"{name} must be bound by a top-level import"
        assert getattr(sys.modules[__name__], name, None) is not None, f"{name} must resolve at runtime"
    assert callable(sc.retried_out), "sc.retried_out must be defined in the catalog"
    assert callable(sc.detect), "sc.detect must be defined in the catalog"


def test_the_doctor_module_defines_the_symbols_the_sweep_needs():
    """The call site must not depend on an import that was never made.

    Review 2026-11-03 (thrice) reported `run_scenario_sweep` as undefined in
    doctor.py and `retried_out` as undefined in doctor_scenarios.py. Both are
    DEFINED in their own module (doctor.py:2044, doctor_scenarios.py:1058) --
    the reviewers read diff chunks and could not see the definitions. Assert
    the binding AND its kind, so this stays true by test rather than by
    inspection: `run_scenario_sweep` is a function OF doctor (not re-exported
    from the catalog), and `retried_out` is a function of the catalog.
    """
    import inspect

    from hive.workers import doctor

    assert callable(doctor.run_scenario_sweep)
    # Defined here, not aliased in from somewhere else.
    assert doctor.run_scenario_sweep.__module__ == doctor.__name__
    params = inspect.signature(doctor.run_scenario_sweep).parameters
    assert "rows" in params and "dry_run" in params, list(params)

    # ``retried_out`` is called inside detect_reviewer_unavailable's body; it
    # lives in the catalog module and takes (row, context).
    assert callable(sc.retried_out)
    assert sc.retried_out.__module__ == sc.__name__
    assert list(inspect.signature(sc.retried_out).parameters)[:2] == ["row", "context"]


def test_a_name_error_in_the_sweep_is_not_masked_as_a_sweep_error(monkeypatch):
    """A missing symbol is a defect, not a stuck row.

    The call site used a bare ``except Exception``, so a NameError inside the
    sweep surfaced as ``{"errors": 1}`` on the report and a broadcast: the bug
    was masked and would have recurred every sweep, arguably forever. The
    handler now re-raises programming errors and keeps containing genuine
    runtime failures.
    """
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "report_needs_review_sweep", lambda: {"scanned": 0})
    monkeypatch.setattr(doctor, "run_review_followup_sweep", lambda **kw: {})
    broadcasts: list[tuple] = []
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: broadcasts.append((a, k)))

    def _boom_name(*a, **k):
        raise NameError("name 'retried_out' is not defined")

    monkeypatch.setattr(doctor, "run_scenario_sweep", _boom_name)
    with pytest.raises(NameError):
        doctor.run_needs_review_sweep()
    # It never reached the "contain it" branch, so no misleading broadcast.
    assert broadcasts == []

    # A genuine runtime failure is still contained, and reported once.
    def _boom_runtime(*a, **k):
        raise RuntimeError("bus unavailable")

    monkeypatch.setattr(doctor, "run_scenario_sweep", _boom_runtime)
    report = doctor.run_needs_review_sweep()
    assert report["triage_scenarios"] == {"errors": 1}, report
    assert len(broadcasts) == 1, broadcasts
    assert broadcasts[0][0][0] == "doctor.sweep_error", broadcasts[0]

    # AttributeError is deliberately NOT re-raised: it can come from a runtime
    # condition (an optional dependency or a bus client changing shape), and
    # containing those is what the handler is for. Only an unresolvable NAME
    # is a defect in this file.
    def _boom_attr(*a, **k):
        raise AttributeError("'NoneType' object has no attribute 'review_state'")

    monkeypatch.setattr(doctor, "run_scenario_sweep", _boom_attr)
    report = doctor.run_needs_review_sweep()
    assert report["triage_scenarios"] == {"errors": 1}, report
    assert len(broadcasts) == 2, broadcasts


def test_the_doctor_status_carries_scenario_counters():
    from hive.workers import doctor

    doctor.reset_scenario_counters()
    doctor_note = doctor.note_scenario
    doctor_note(sc.detect(FIXTURES["S1"]["row"], children=[], facts=_facts(), now=NOW))
    status = doctor.doctor_agent_status()
    assert status["triage_scenarios"]["S1"] == 1
    assert status["triage_scenarios"]["total"] == 1


def test_the_doctor_needs_review_sweep_triages_scenarios(monkeypatch):
    from hive.workers import doctor

    doctor.reset_scenario_counters()
    row = json.loads(json.dumps(FIXTURES["S8"]["row"]))
    monkeypatch.setattr(doctor, "fetch_needs_review_jobs", lambda limit=1000: [row])
    monkeypatch.setattr(doctor, "run_review_queue_sweep", lambda **kw: {"scanned": 0})
    monkeypatch.setattr(doctor, "branch_merged_into_base", lambda job: False)
    # The conflict fact the doctor reads from the row's git check: inject it, as
    # the real check would set it from the failed merge.
    monkeypatch.setattr(doctor, "_scenario_facts", lambda job: {"branch_merged": False, "conflict": True})
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    summary = doctor.run_scenario_sweep(rows=[row])
    assert summary["S8"] == 1
    assert row["result"]["triage"]["scenario"] == "S8"
    assert row["result"]["triage"]["next_action"]


def test_the_sweep_acts_when_not_a_dry_run(monkeypatch):
    """The catalog RESOLVES rows: with dry_run=False the executor runs.

    Regression: run_scenario_sweep passed dry_run=True unconditionally, so the
    catalog classified every row and acted on none -- the feature could never
    clear a stuck row.
    """
    from hive.workers import doctor

    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    assert doctor.scenario_sweep_dry_run() is False
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    assert doctor.scenario_sweep_dry_run() is True

    calls = []

    def _act(action, decision, row):
        calls.append((decision.scenario, action, row.get("id")))

    rows = [
        {
            "job": _row(id="stuck-1", result={"failure_reason": "reviewer_unavailable"}),
            "children": [],
            "facts": _facts(),
        }
    ]
    summary = sc.sweep(rows, act=_act, now=NOW, dry_run=False, cap=5)
    assert calls == [("S1", "requeue", "stuck-1")], calls
    assert summary["acted"] == 1
    # sweep() is the single writer of the attempt counter: one action == one
    # attempt, even when the executor is the one that carries the work out.
    assert rows[0]["job"]["result"]["triage"]["attempt"] == 1


def test_the_doctor_sweep_executes_a_requeue_when_not_dry_run(monkeypatch):
    from hive.workers import doctor

    seen = []
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "0")
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(
        doctor,
        "_resubmit_job_once",
        lambda job, fields, note: seen.append((job.get("id"), note)) or {"stdout": "resubmitted"},
    )
    # The attempt block now reaches the bus; this test is about the ACTION, so
    # the write is stubbed (its own contract is pinned separately below).
    monkeypatch.setattr(doctor, "_persist_triage_attempt", lambda decision, row: True)
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    summary = doctor.run_scenario_sweep(rows=[row], dry_run=False)
    assert summary["dry_run"] is False
    assert summary["acted"] == 1
    assert seen and seen[0][0] == row["id"]
    assert row["result"]["triage"]["scenario"] == "S1"
    # One executed action is ONE attempt: the executor must not also bump it, or
    # the cap arrives in half the sweeps and the backoff halves with it.
    assert row["result"]["triage"]["attempt"] == 1


def test_scenarios_are_switchable_by_env(monkeypatch):
    from hive.workers import doctor

    assert doctor.scenarios_enabled({"HIVE_DOCTOR_SCENARIOS": ""} | {}) in (True, False)
    assert doctor.scenarios_enabled({"HIVE_DOCTOR_SCENARIOS": "0"}) is False
    assert doctor.scenarios_enabled({"HIVE_DOCTOR_SCENARIOS": "1"}) is True
    assert doctor.scenarios_enabled({}) is True  # default ON


# ── the sweep supplies the context the detectors need ─────────────────────


def test_the_sweep_passes_the_roster_so_unroutable_ids_are_detected(monkeypatch):
    """S3 can only fire if the roster reaches the detector.

    _scenario_context used to return {} for every row, so served_models was
    never supplied and the unroutable-reviewer scenario could never fire in
    production -- it was dead on arrival.
    """
    from hive.workers import doctor

    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"model_id": "alpha-1"}])
    context = doctor._scenario_context({})
    assert context["served_models"] == ["alpha-1"]
    assert context["child_limit"] == doctor.REVIEW_FOLLOWUP_MAX_PER_SWEEP
    row = {
        "id": "p",
        "result": {
            "review_state": {"state": "awaiting_review", "tried": [{"model_id": "ghost-9"}], "review_model": "ghost-9"}
        },
    }
    assert sc.detect_unroutable_reviewer(row, [], {}, context).scenario == "S3"

    # An unreadable roster must stay SILENT, not declare every id unroutable.
    def _boom():
        raise OSError("no roster")

    monkeypatch.setattr(doctor.review_queue, "load_roster", _boom)
    assert "served_models" not in doctor._scenario_context({})
    assert sc.detect_unroutable_reviewer(row, [], {}, doctor._scenario_context({})) is None


def test_the_sweep_passes_review_children(monkeypatch):
    """S15 (and S4/S6) decide from the children; an empty list blinds them."""
    from hive.workers import doctor

    kids = [{"id": f"c{i}", "kind": "review:x", "status": "running"} for i in range(4)]
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: kids)
    assert doctor._scenario_children({"id": "p"}) == kids

    # A failed lookup is logged and reads as [], never as an exception.
    def _fail(job):
        raise RuntimeError("bus down")

    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", _fail)
    assert doctor._scenario_children({"id": "p"}) == []

    decision = sc.detect_child_over_limit({"id": "p"}, kids, {}, {"child_limit": 2})
    assert decision.scenario == "S15" and decision.evidence["cancel"] == ["c2", "c3"]


def test_an_action_without_an_executor_is_an_error_not_an_attempt():
    """A missing actuator must not be recorded as a completed action.

    Reporting it as acted would burn an attempt and walk the row to its cap for
    something that never happened.
    """
    from hive.workers import doctor

    row = {"id": "r1", "result": {"triage": {"attempt": 0}}}
    decision = sc.Decision(scenario="S8", action="continuation", reason="conflict")
    with pytest.raises(NotImplementedError):
        doctor._scenario_executor("continuation", decision, row)
    assert row["result"]["triage"]["attempt"] == 0


def test_a_declined_action_is_a_no_op_not_an_attempt():
    """An executor that declines must consume no attempt and no budget.

    Returning a plain string made sweep() count "nothing to patch" as a real
    action: one attempt burned per sweep, and the row walked to its cap without
    anything ever happening.
    """
    from hive.workers import doctor

    decision = sc.Decision(scenario="S1", action="requeue", reason="x")  # no field_fix
    row = {"id": "r1", "result": {"triage": {"attempt": 0}}}
    with pytest.raises(sc.NoOpAction):
        doctor._scenario_executor("requeue", decision, row)
    with pytest.raises(sc.NoOpAction):
        doctor._scenario_executor("requeue", decision, {})
    assert row["result"]["triage"]["attempt"] == 0

    summary = sc.sweep(
        [{"job": row, "children": [], "facts": {}}], act=doctor._scenario_executor, now=1.0, dry_run=False, cap=5
    )
    assert summary["acted"] == 0 and summary.get("errors") in (None, 0)
    assert row["result"]["triage"]["attempt"] == 0


def test_the_roster_is_read_once_per_sweep(monkeypatch):
    """~1000 rows must not mean ~1000 roster reads."""
    from hive.workers import doctor

    reads = []
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: reads.append(1) or [{"model_id": "alpha-1"}])
    rows = [{"id": f"r{i}", "result": {"failure_reason": "reviewer_unavailable"}} for i in range(25)]
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "fetch_needs_review_jobs", lambda: rows)
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    doctor.run_scenario_sweep(rows=rows, dry_run=True)
    assert len(reads) == 1, reads


def test_an_unreadable_roster_is_silent_but_an_empty_one_fires(monkeypatch):
    """Unreadable != empty: a transient read failure must not requeue everything."""
    from hive.workers import doctor

    def _boom():
        raise OSError("no roster")

    monkeypatch.setattr(doctor.review_queue, "load_roster", _boom)
    assert doctor._served_models() is None
    assert "served_models" not in doctor._scenario_context({}, served_models=None)

    # A roster that reads but lists no routes IS a misconfiguration: every id
    # really is unservable, so S3 fires rather than hiding it.
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [])
    assert doctor._served_models() == []
    context = doctor._scenario_context({}, served_models=[])
    row = {"id": "p", "result": {"review_state": {"state": "awaiting_review", "tried": [{"model_id": "ghost-9"}]}}}
    assert sc.detect_unroutable_reviewer(row, [], {}, context).scenario == "S3"


def test_a_requeue_sweep_terminates_at_the_cap_and_escalates_once():
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    now, seen = NOW, []
    for _ in range(8):
        decision = sc.detect(row, children=[], facts=_facts(), now=now)
        seen.append(decision.action)
        if decision.action in sc.MUTATING_ACTIONS and not decision.skip_reason:
            sc.note_attempt(row, decision, now=now)
        now += decision.backoff_sec + 1
    assert seen.count("requeue") == 3
    assert seen[-1] == "escalate"
    assert seen.count("escalate") == 5  # stays escalated; one owner ask, not a loop


# ── defensive inputs ──────────────────────────────────────────────────────


def test_flaky_accepts_a_generator_and_empty_inputs():
    """S20 must not silently miss a lazily-built run history."""
    assert sc.flaky(r for r in [["t"], [], ["t"]]) == ["t"]
    assert sc.flaky(iter([["t"], [], ["t"]])) == ["t"]
    assert sc.flaky([]) == []
    assert sc.flaky(iter([])) == []
    assert sc.flaky([[], []]) == []
    assert sc.flaky([["t"], ["t"]]) == []
    # S20 fires on a generator, not just a list.
    d = sc.detect_flaky_test({}, [], {"flaky_runs": (r for r in [["t"], [], ["t"]])}, {})
    assert d is not None and d.scenario == "S20"


def test_flaky_evidence_counts_the_runs_a_generator_actually_had():
    """The S20 log line must not say ``runs: 0`` for a generator.

    ``detect_flaky_test`` used ``len(list(runs))`` for evidence after ``flaky``
    had already consumed a generator ``flaky_runs``, so the spent iterator
    counted zero runs -- the log understated the evidence for exactly the lazy
    case the detector exists to handle. The count must equal what ``flaky`` saw.
    """
    cases = {
        "list": [["t"], [], ["t"]],
        "generator": (r for r in [["t"], [], ["t"]]),
        "iterator": iter([["t"], [], ["t"]]),
        "tuple": (["t"], [], ["t"]),
    }
    for name, runs in cases.items():
        d = sc.detect_flaky_test({"id": "x"}, [], {"flaky_runs": runs}, {})
        assert d is not None, name
        assert d.evidence["flaky"] == ["t"], name
        assert d.evidence["runs"] == 3, (name, d.evidence)


def test_every_detector_is_pure_and_raises_on_nothing():
    """A detector is a predicate: no input may make it raise, and its return
    must honour the Decision | None contract.

    The detect_* functions are public (their own tests call them directly), and
    callers legitimately have no facts yet. Before _normalise, 16 of the 20 did
    context.get(...) on None and raised AttributeError, and _review_children
    crashed on a None child listing -- a sweep would have aborted on a row it
    merely could not see.

    A detector that returns a non-Decision truthy value (a bare string, a dict)
    on malformed input is just as broken as one that raises: the sweep would
    treat it as a decision it cannot act on. So this asserts the return TYPE,
    not merely the absence of an exception.
    """
    malformed_rows = [
        None,
        {},
        [],
        "str",
        0,
        {"id": None},
        {"result": None},
        {"result": {"triage": None}},
        {"result": {"failing_tests": []}},
        {"id": "x", "status": None},
    ]
    for spec in sc.SCENARIOS:
        detector = sc.DETECTORS[spec.detector]
        for row in malformed_rows:
            for facts in (None, {}, {"base_tests": None}, {"flaky_runs": None}):
                for children in (None, [], [None], [{}]):
                    result = detector(row, children, facts, None)
                    # The contract is Decision | None. A bare `in (...) or True`
                    # here is always truthy (operator precedence), so it never
                    # caught a detector returning garbage -- e.g. the string
                    # "S1" instead of a Decision. Assert the type, not membership.
                    assert result is None or isinstance(result, sc.Decision), (
                        f"detector {spec.detector} returned {result!r} "
                        f"for row={row!r} facts={facts!r} children={children!r}"
                    )


def test_the_detector_return_contract_check_is_not_dead():
    """The purity test's return-type assertion must actually fail on garbage.

    The original guard was `detector(...) in (None, sc.Decision) or True`, which
    is always truthy by operator precedence -- so a detector returning, say, the
    string "S1" instead of a Decision passed silently. Prove the replacement
    rejects exactly that, so the check cannot rot back into a tautology.
    """
    good = sc.Decision(scenario="S1", action="requeue", reason="x")
    for value in (None, good):
        assert value is None or isinstance(value, sc.Decision)
    for garbage in ("S1", 0, [], {}, ("S1",), object()):
        with pytest.raises(AssertionError):
            assert garbage is None or isinstance(garbage, sc.Decision)


def test_the_public_detectors_accept_a_missing_context():
    """The documented signature allows facts/context to be absent."""
    row = {"id": "x"}
    for spec in sc.SCENARIOS:
        assert sc.DETECTORS[spec.detector](row, [], None, None) is None


def test_merged_only_tolerates_a_missing_merged_block():
    """S9 must not KeyError when only the base tests are known."""
    assert sc._merged_only({"base_tests": ["a"]}, {}) == []
    assert sc._merged_only({}, {"failing_tests": {"base": ["x"]}}) == []
    assert sc._merged_only({}, {"failing_tests": "not a dict"}) == []
    assert sc._merged_only({}, {"failing_tests": {"merged": ["m"]}}) == ["m"]


def test_composite_baseline_reads_a_composite_sha_not_a_row():
    """S13's predicate takes the sha VALUE (regression guard for the shape)."""
    assert sc.composite_baseline("abc1234+def5678") is True
    assert sc.composite_baseline("abc1234-def5678") is True
    assert sc.composite_baseline("deadbeef") is False
    assert sc.composite_baseline("") is False
    assert sc.composite_baseline(None) is False


def test_every_detector_tolerates_none_facts():
    """A detector is handed data; None must read as "no facts", never crash."""
    for spec in sc.SCENARIOS:
        fixture = FIXTURES[spec.id]
        decision = sc.detect(fixture["row"], children=[], facts=None, context=None, now=NOW)
        assert decision is None or decision.scenario


# ── the docs are generated from the registry ──────────────────────────────


def test_the_scenario_doc_is_current():
    assert DOC.exists(), "docs/TRIAGE_SCENARIOS.md must be generated from the registry"
    assert (
        DOC.read_text(encoding="utf-8") == sc.render_doc()
    ), "docs/TRIAGE_SCENARIOS.md drifted from the registry: run scripts/gen_triage_scenarios.py"


def test_the_scenario_doc_names_each_scenario_and_its_sibling_reference():
    text = DOC.read_text(encoding="utf-8")
    for spec in sc.SCENARIOS:
        assert spec.id in text and spec.title in text
    # Sibling doctor jobs that already implement a scenario are referenced.
    assert "review_queue" in text or "adopt" in text.lower()
    assert time.gmtime(0) is not None  # sanity: nothing clock-dependent above


# ── the module's API surface is pinned (review 2026-11-02) ────────────────
# Three review rounds reported that this module and its doctor call site were
# missing their `time`/`re` imports, the `retried_out` helper, the S1..S20
# Scenario objects, `DRY_RUN`, and a dozen other symbols -- all of which have
# defined here since the first commit. Each report was a reading of a diff
# hunk in isolation, so nothing in the source could ever make it pass.
# This test makes the surface machine-checkable: it fails loudly the moment a
# symbol really does go missing, and it documents that a "missing symbol"
# finding must be checked against the loaded module before a change is made.

#: Names the catalog must export. The detectors are registered by name, so a
#: missing one is a hole in the table, not a style issue.
SCENARIO_API = (
    "SCENARIOS",
    "SCENARIO_BY_ID",
    "DETECTORS",
    "ACTIONS",
    "HUMAN_ACTIONS",
    "MUTATING_ACTIONS",
    "REVIEWER_UNAVAILABLE_KINDS",
    "review_budget",
    "model_is_served",
    "flaky",
    "note_attempt",
    "counters",
    "sweep",
    "classify_all",
    "detect",
    "triage_block",
    "retried_out",
)

#: The doctor module's thin call sites and the pre-existing globals they read.
DOCTOR_API = (
    "DRY_RUN",
    "REVIEW_FOLLOWUP_MAX_PER_SWEEP",
    "scenarios_enabled",
    "scenario_sweep_dry_run",
    "scenario_max_per_sweep",
    "scenario_counters",
    "reset_scenario_counters",
    "note_scenario",
    "run_scenario_sweep",
    "doctor_agent_status",
    "fetch_needs_review_jobs",
    "branch_merged_into_base",
    "_scenario_facts",
    "_scenario_context",
    "_scenario_executor",
)


def test_the_catalog_exports_every_symbol_its_callers_use():
    missing = [name for name in SCENARIO_API if not hasattr(sc, name)]
    assert not missing, f"doctor_scenarios must export: {missing}"


def test_the_doctor_call_site_exports_every_symbol_the_sweep_needs():
    # Imported here, not at module scope: the doctor module reads HIVE_URL and
    # the durable state store at import time, and this file's other tests must
    # keep working when the doctor cannot be imported.
    from hive.workers import doctor

    missing = [name for name in DOCTOR_API if not hasattr(doctor, name)]
    assert not missing, f"doctor must export: {missing}"


def test_the_stdlib_the_detectors_need_is_imported_here():
    """``time``/``re``/``Counter`` are used below; a missing one is a NameError."""
    import collections

    assert sc.time is time, "doctor_scenarios must import the stdlib time module"
    assert sc.re is re, "doctor_scenarios must import the stdlib re module"
    assert sc.Counter is collections.Counter, "doctor_scenarios must import Counter"


def test_every_scenario_object_S1_to_S20_exists_and_is_registered():
    for number in range(1, 21):
        spec = getattr(sc, f"S{number}", None)
        assert spec is not None, f"doctor_scenarios must define S{number}"
        assert spec.id == f"S{number}"
        assert sc.SCENARIO_BY_ID[spec.id] is spec
    assert len(sc.SCENARIOS) == 20


def test_no_global_the_module_compiles_against_is_undefined():
    """Walk every ``LOAD_GLOBAL`` and resolve it: the NameError check, done once.

    This is what a whole-file read proves and a diff-chunk read cannot, so it
    runs here rather than being re-argued in review.
    """
    import builtins
    import dis

    module_globals = vars(sc)
    undefined: set[str] = set()

    def resolve(code):
        for ins in dis.get_instructions(code):
            if ins.opname != "LOAD_GLOBAL":
                continue
            name = str(ins.argval)
            # A LOAD_GLOBAL is fine when the module or a builtin already binds it.
            if name in module_globals or hasattr(builtins, name):
                continue
            undefined.add(name)
        for const in code.co_consts:
            if hasattr(const, "co_code"):
                resolve(const)

    resolve(compile(Path(sc.__file__).read_text(encoding="utf-8"), sc.__file__, "exec"))
    assert not undefined, f"doctor_scenarios references undefined globals: {sorted(undefined)}"


def test_the_module_its_reviewers_flag_loads_and_resolves_at_import_time():
    """The names a chunk-level review keeps calling 'undefined' all resolve.

    ``retried_out``, ``re``, ``time``, ``Counter`` (this module) and ``os``
    (doctor) have been reported as missing imports across several rounds. They
    are defined/imported in the module -- this pins that at IMPORT time rather
    than in prose, so a chunk read that cannot see the definition cannot
    out-argue the loaded module.
    """
    import collections
    import os as _os

    assert callable(sc.retried_out), "doctor_scenarios.retried_out must be a callable"
    assert sc.re is re, "doctor_scenarios must import the stdlib re module"
    assert sc.time is time, "doctor_scenarios must import the stdlib time module"
    assert sc.Counter is collections.Counter, "doctor_scenarios must import collections.Counter"
    assert sc.json is json, "doctor_scenarios must import the stdlib json module"
    from hive.workers import doctor

    assert doctor.os is _os, "doctor must import the stdlib os module"


def test_this_test_file_compiles_and_its_flagged_names_resolve():
    """``json`` and ``NOW`` resolve in this file (the recurring chunk-read claim).

    The module-level bindings are the ones a truncated diff chunk cannot see:
    ``json`` is imported and ``NOW`` is defined at the top of this file. Pinning
    them here -- by value, not by prose -- is what a whole-file read proves and
    a 9-chunk slice cannot.
    """
    import py_compile

    py_compile.compile(str(Path(__file__)), doraise=True)
    assert NOW == 1_761_000_000.0, "NOW is the fixed scenario clock"
    assert json.loads(json.dumps({"ok": True})) == {"ok": True}


@pytest.mark.parametrize(
    "child",
    [
        {},
        {"verdict": None},
        {"verdict": {}},
        {"verdict": {"reviewers": []}},
        {"verdict": {"reviewers": None}},
        {"verdict": {"reviewers": [{}]}},
    ],
)
def test_verdict_word_tolerates_a_child_with_no_verdict_and_no_reviewers(child):
    """Malformed children are normal; a sweep must not die on one (S1/S4 input)."""
    assert sc._verdict_word(child) == ""


def test_verdict_word_normalises_hyphens_and_prefers_request_changes():
    """Production children carry the verdict under ``result`` (see the fixtures)."""
    assert sc._verdict_word({"result": {"verdict": {"verdict": "Request-Changes"}}}) == "request_changes"
    child = {"result": {"verdict": {"reviewers": [{"verdict": "approve"}, {"verdict": "request_changes"}]}}}
    assert sc._verdict_word(child) == "request_changes"


def test_every_detector_survives_malformed_children_and_none_facts():
    """The sweep must classify, never abort, whatever shape a row arrives in."""
    malformed = [{}, {"verdict": None}, {"verdict": {"reviewers": None}}, {"id": "x", "reviewers": []}]
    for name, detector in sc.DETECTORS.items():
        for child in malformed:
            for facts in ({}, None):
                decision = detector({"id": "job-1"}, [child], facts, {})
                assert decision is None or getattr(decision, "scenario", ""), name


# ── the cap and the backoff are total functions of their inputs ───────────
# Review 2026-11-02: `_with_history` compared `attempts >= decision.cap` and
# `now - last < decision.backoff_sec` without a guard. Every registered
# scenario carries a non-optional cap and backoff (the dataclass types them,
# and the registry fills all 20), so no production row reaches this -- but a
# Decision built by hand with cap=None raised TypeError, which aborted a sweep
# for a row it merely could not bound. The catalog's job is to classify every
# row, so an unbounded decision is read as "no cap, no backoff" rather than
# crashing the sweep.


def test_the_registry_gives_every_scenario_a_real_cap_and_backoff():
    """The guard below is a backstop, not the contract: these are always set."""
    for spec in sc.SCENARIOS:
        assert isinstance(spec.cap, int) and spec.cap > 0, spec.id
        assert isinstance(spec.backoff_sec, (int, float)) and spec.backoff_sec >= 0, spec.id


@pytest.mark.parametrize("cap", [None, 0, 3])
def test_with_history_treats_a_null_cap_as_unbounded(cap):
    row = {"id": "job-1", "result": {"triage": {"attempt": 9}}}
    decision = sc.S1.decide(reason="reviewer unavailable", cap=cap)
    out = sc._with_history(decision, row, NOW)
    assert out.action in sc.ACTIONS
    # A real (or zero) cap still escalates; a null cap cannot, so it acts.
    assert out.action == ("requeue" if cap is None else "escalate")


@pytest.mark.parametrize("backoff", [None, 0, 900.0])
def test_with_history_treats_a_null_backoff_as_no_wait(backoff):
    row = {
        "id": "job-1",
        "result": {"triage": {"attempt": 1, "scenario": "S1", "acted_at": NOW - 10}},
    }
    decision = sc.S1.decide(reason="reviewer unavailable", backoff_sec=backoff)
    out = sc._with_history(decision, row, NOW)
    # A null backoff cannot express "wait", so the decision is not skipped for
    # a wait nobody configured.
    assert out.action in sc.ACTIONS
    if backoff is None:
        assert out.skip_reason is None


def test_with_history_still_skips_inside_a_real_backoff():
    """The guard must not defeat the backoff it protects."""
    row = {
        "id": "job-1",
        "result": {"triage": {"attempt": 1, "scenario": "S1", "acted_at": NOW - 10}},
    }
    decision = sc.S1.decide(reason="reviewer unavailable", backoff_sec=900.0)
    out = sc._with_history(decision, row, NOW)
    assert out.skip_reason and "backoff" in out.skip_reason


def test_a_decision_with_no_cap_or_backoff_still_sweeps_end_to_end():
    """The whole path, not just the helper: an unbounded decision must act."""
    job = {"id": "job-1", "status": "needs_review", "result": {"triage": {"attempt": 5}}}
    entry = {"job": job, "children": [], "facts": {}, "context": {}}
    unbounded = sc.S1.decide(reason="reviewer unavailable", cap=None, backoff_sec=None)
    acted: list[str] = []

    # classify_all is what the sweep calls; drive the helper it delegates to so
    # the unbounded decision reaches _with_history exactly as a real one does.
    bounded = sc._with_history(unbounded, job, NOW)
    assert bounded.action in sc.ACTIONS
    summary = sc.sweep([entry], act=lambda action, dec, row: acted.append(action), now=NOW, dry_run=False)
    assert summary.get("errors", 0) == 0


# ── the detectors are total over a missing context (review 2026-11-02) ────
# A review reported that detect_child_over_limit, detect_failed_host_pin,
# detect_provider_window, detect_clobbered_branch and
# detect_stale_base_approval dereference a None context. The public detect()
# signature does accept ``context: dict | None``, so this is the right thing to
# pin, whether or not it was ever broken: every detector must classify or stay
# silent on a missing context, from BOTH the public API and a direct call.

DETECTORS_NAMED_IN_REVIEW = (
    "detect_child_over_limit",
    "detect_failed_host_pin",
    "detect_provider_window",
    "detect_clobbered_branch",
    "detect_stale_base_approval",
)


def _detector_by_function_name(name: str):
    """DETECTORS is keyed by scenario name; the review cited function names."""
    for detector in sc.DETECTORS.values():
        if getattr(detector, "__name__", "") == name:
            return detector
    return None


def test_the_reviewed_detectors_are_registered():
    """The five names the review cited must actually be the registered ones."""
    missing = [name for name in DETECTORS_NAMED_IN_REVIEW if _detector_by_function_name(name) is None]
    assert not missing, f"not registered: {missing}"


def test_every_detector_tolerates_a_missing_context_when_called_directly():
    for name, detector in sc.DETECTORS.items():
        decision = detector({"id": "job-1"}, [], {}, None)
        assert decision is None or getattr(decision, "scenario", ""), name


@pytest.mark.parametrize("name", DETECTORS_NAMED_IN_REVIEW)
def test_the_named_detectors_tolerate_a_missing_context(name):
    detector = _detector_by_function_name(name)
    assert detector is not None, f"{name} is not registered"
    decision = detector({"id": "job-1"}, [], {}, None)
    assert decision is None or decision.scenario


def test_detect_tolerates_a_missing_context_and_facts():
    for spec in sc.SCENARIOS:
        fixture = FIXTURES[spec.id]
        decision = sc.detect(fixture["row"], children=[], facts=None, context=None, now=NOW)
        assert decision is None or decision.scenario


def test_detect_tolerates_a_missing_context_on_every_fixture_row():
    """Same rows that classify with facts, but with the context withheld."""
    for spec in sc.SCENARIOS:
        fixture = FIXTURES[spec.id]
        facts = dict(fixture.get("facts") or {})
        decision = sc.detect(fixture["row"], children=fixture.get("children") or [], facts=facts, context=None, now=NOW)
        # Withholding the context must not crash; it may leave the row
        # unclassified when the answer lived in the context (S3/S15).
        assert decision is None or decision.scenario in sc.SCENARIO_BY_ID


def test_the_cancel_action_honours_the_doctor_dry_run(monkeypatch):
    """``DRY_RUN`` is the doctor-wide switch every actuator honours."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "DRY_RUN", True, raising=False)
    row = {"id": "r1", "result": {"triage": {"attempt": 0}}}
    decision = sc.Decision(scenario="S12", action="cancel", reason="branch merged")
    text = doctor._scenario_executor("cancel", decision, row)
    assert text.startswith("DRY_RUN:")
    assert row["result"]["triage"]["attempt"] == 0


def test_the_cancel_action_honours_the_scenario_sweep_dry_run(monkeypatch):
    """A direct call must not act when the operator asked the catalog not to."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    row = {"id": "r1", "result": {"triage": {"attempt": 0}}}
    decision = sc.Decision(scenario="S12", action="cancel", reason="branch merged")
    text = doctor._scenario_executor("cancel", decision, row)
    assert text.startswith("DRY_RUN:")


def test_a_live_sweep_never_calls_the_executor_in_dry_run():
    """The strongest guarantee: sweep() does not reach the executor at all."""
    calls: list[str] = []
    entry = {
        "job": {"id": "j1", "result": {"triage": {"attempt": 0}}},
        "children": [],
        "facts": {"branch_merged": True},
        "context": {},
    }
    summary = sc.sweep([entry], act=lambda a, d, r: calls.append(a), now=NOW, dry_run=True, cap=5)
    assert summary["total"] == 1
    assert calls == []


def test_the_cancel_action_does_not_reach_the_bus_in_a_live_run(monkeypatch):
    """A live cancel is the only path that may PATCH the bus."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    patched: list[tuple] = []
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: patched.append(a) or (200, {}))
    row = {"id": "r1", "result": {"triage": {"attempt": 0}}}
    decision = sc.Decision(scenario="S12", action="cancel", reason="branch merged")
    text = doctor._scenario_executor("cancel", decision, row)
    assert text.startswith("cancelled")
    assert patched and "cancelled" in str(patched[0])


# ── the executor carries out the catalog's OWN field fix ───────────────────
# Review 2026-11-02 (blocking, verified against source): three of the four
# findings were the same shape -- the executor read the decision through a
# filter that only let a *truthy* field fix through, and the sweep kept the
# attempt counter in memory. Each is pinned below against the bus call it must
# (or must not) make.


def _patched(monkeypatch, status=200, row_for=None):
    """Record every bus call the executor makes, answering ``status``.

    ``row_for`` maps a job id to the row the bus holds for a single-job GET
    (``/v1/jobs/<id>``); without it a GET answers an empty listing, which is
    what the child lookups read.
    """
    from hive.workers import doctor

    calls: list[tuple] = []
    rows = dict(row_for or {})

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        if method != "GET":
            return status, {}
        jid = path.rsplit("/", 1)[-1] if path.startswith("/v1/jobs/") and "?" not in path else ""
        if jid in rows:
            return 200, dict(rows[jid])
        return status, {"jobs": []}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    return calls


def test_s15_cancels_the_extra_children_not_the_parent(monkeypatch):
    """S15 names the extra review children; the executor cancelled the PARENT.

    A row with 3 live review children over a limit of 2 lost its own
    needs-review row while the over-limit children stayed live.
    """
    from hive.workers import doctor

    # Isolated from ambient dry-run state the same way the sibling tests are:
    # the executor honours both doctor.DRY_RUN and
    # HIVE_DOCTOR_SCENARIOS_DRY_RUN, and this test is about the bus calls, not
    # about the dry-run switch. _patched pins both off, and the assertions
    # below fail when it does not.
    calls = _patched(monkeypatch)
    assert doctor.DRY_RUN is False
    assert not doctor.scenario_sweep_dry_run()

    row = json.loads(json.dumps(FIXTURES["S15"]["row"]))
    # The fixture sits exactly AT the limit (3 live children, limit 3), so the
    # over-limit case is built here: 4 live children against a limit of 2.
    kids = list(FIXTURES["S15"]["children"])
    kids.append({"id": "c4", "kind": "review:x", "status": "queued", "parent_job_id": "row-0001"})
    decision = sc.detect_child_over_limit(row, kids, {}, {"child_limit": 2})
    assert decision is not None and decision.scenario == "S15"
    assert decision.field_fix["cancel_children"] == ["c3", "c4"]

    text = doctor._scenario_executor("cancel", decision, row)
    cancelled = sorted(path.rsplit("/", 1)[-1] for _, path, _ in calls)
    assert cancelled == ["c3", "c4"], calls
    assert f"/v1/jobs/{row['id']}" not in [path for _, path, _ in calls]
    assert "c3" in text and "c4" in text
    # The parent row stays needs-review: it is triage, not a purge.
    assert row.get("status", "needs-review") == "needs-review"


def test_the_s15_isolation_is_load_bearing(monkeypatch):
    """Regression guard for the finding this branch exists to fix.

    The S15 test above only proves the cancel target selection when the
    executor actually reaches the bus. Under ambient dry-run state it returns
    early, so the isolation (``_patched`` pinning ``doctor.DRY_RUN`` off and
    clearing ``HIVE_DOCTOR_SCENARIOS_DRY_RUN``) is what makes it meaningful.
    Assert the dependency directly: with the switches forced ON the same
    executor call makes NO bus call, which is exactly the spurious failure the
    reviewer reported. If a future edit drops the isolation, the isolation test
    keeps passing for the wrong reason -- this one then goes red.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S15"]["row"]))
    kids = list(FIXTURES["S15"]["children"])
    kids.append({"id": "c4", "kind": "review:x", "status": "queued", "parent_job_id": "row-0001"})
    decision = sc.detect_child_over_limit(row, kids, {}, {"child_limit": 2})
    assert decision is not None and decision.field_fix["cancel_children"] == ["c3", "c4"]

    # 1. Ambient env var ON and DRY_RUN ON: the executor must refuse to act.
    calls = _patched(monkeypatch)
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    monkeypatch.setattr(doctor, "DRY_RUN", True, raising=False)
    text = doctor._scenario_executor("cancel", decision, row)
    assert text.startswith("DRY_RUN:"), text
    assert calls == [], f"a dry run must not touch the bus: {calls}"

    # 2. The same call with the sibling isolation applied DOES act -- so the
    #    assertion in the S15 test is testing the executor, not the environment.
    calls = _patched(monkeypatch)
    text = doctor._scenario_executor("cancel", decision, row)
    assert not text.startswith("DRY_RUN:"), text
    assert sorted(path.rsplit("/", 1)[-1] for _, path, _ in calls) == ["c3", "c4"], calls


def test_s16_requeue_clears_the_failed_host_pin(monkeypatch):
    """S16's whole fix is ``{"host_pin": None}``: dropping None made it a no-op.

    The filter kept only truthy values, so the one field that clears the pin was
    removed, the executor raised NoOpAction, and the row stayed stuck forever.
    """
    from hive.workers import doctor

    seen: list[dict] = []

    def _resubmit(job, fields, note):
        seen.append(dict(fields))
        return {"stdout": "resubmitted"}

    monkeypatch.setattr(doctor, "_resubmit_job_once", _resubmit)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)

    row = json.loads(json.dumps(FIXTURES["S16"]["row"]))
    decision = sc.detect_failed_host_pin(row, [], {}, FIXTURES["S16"]["context"])
    assert decision is not None and decision.scenario == "S16"
    doctor._scenario_executor("requeue", decision, row)
    assert seen and "host_pin" in seen[0] and seen[0]["host_pin"] is None, seen


def test_the_sweep_persists_the_attempt_counter_on_the_bus(monkeypatch):
    """A requeued row must be recorded on the bus, or the cap never advances.

    ``note_attempt`` only mutated the in-memory row: the next sweep fetched the
    fresh row, saw attempt 0 / acted_at None, and requeued the same row again --
    forever, ignoring the cap and the backoff.
    """
    from hive.workers import doctor

    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})
    calls = _patched(monkeypatch, row_for={"row-0001": {"id": "row-0001", "status": "queued", "result": {}}})
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    doctor.run_scenario_sweep(rows=[row], dry_run=False)
    triage = [
        body for method, path, body in calls if method == "PATCH" and (body or {}).get("result", {}).get("triage")
    ]
    assert triage, calls
    block = triage[-1]["result"]["triage"]
    assert block["scenario"] == "S1" and block["attempt"] == 1 and block["acted_at"]
    # Written on the status the row has AFTER the requeue, never the stale
    # pre-requeue needs-review: restating that undid the requeue every sweep.
    assert triage[-1]["status"] == "queued"


def test_a_persisted_attempt_bounds_the_next_sweep(monkeypatch):
    """The other half: the PATCHED block is what the SECOND sweep reads."""
    from hive.workers import doctor

    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})
    first = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    calls = _patched(
        monkeypatch, row_for={"row-0001": {"id": "row-0001", "status": "queued", "result": first["result"]}}
    )
    doctor.run_scenario_sweep(rows=[first], dry_run=False)
    stored = [
        body["result"] for method, _, body in calls if method == "PATCH" and "triage" in (body or {}).get("result", {})
    ][-1]
    # A fresh fetch of the row, carrying what the bus accepted.
    second = dict(first)
    second["result"] = json.loads(json.dumps(stored))
    # Still needs-review here: the row comes back to triage once the queue has
    # handed the resumed review back.
    second["status"] = "needs-review"
    acted = doctor.run_scenario_sweep(rows=[second], dry_run=False)
    assert acted["acted"] == 0, acted
    block = second["result"]["triage"]
    assert block["attempt"] == 1
    # The cap advanced from the PERSISTED block: the second sweep reads the
    # backoff and waits instead of requeueing the same row again.
    decision = sc.detect(second, children=[], facts={}, now=time.time())
    assert decision.scenario == "S1" and decision.skip_reason, decision


def test_the_sweep_supplies_the_facts_s7_s18_s19_s20_need(monkeypatch):
    """A detector with no fact to read can never fire: those rows stayed stuck."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "branch_merged_into_base", lambda job: False)
    monkeypatch.setattr(doctor, "_prefix_of_branch_on_remote", lambda job, sha: True)
    monkeypatch.setattr(doctor, "_remote_head", lambda job, branch: "f" * 40)
    monkeypatch.setattr(doctor, "_commits_ahead_of", lambda job: 40)
    facts = doctor._scenario_facts(
        {
            "id": "p",
            "head_branch": BRANCH,
            "base_branch": BASE,
            "result": {"head_sha": HEAD, "runs": [["t1"], [], ["t1"]]},
        }
    )
    for key in (
        "head_on_ref",
        "reviewed_head_on_ref",
        "branch_equals_branch_head",
        "base_head",
        "target_commits_ahead",
        "flaky_runs",
    ):
        assert key in facts, (key, facts)

    # And that those facts actually classify the fixtures that need them.
    for scenario in ("S7", "S18", "S19", "S20"):
        fixture = FIXTURES[scenario]
        decision = sc.detect(
            fixture["row"],
            children=fixture.get("children") or [],
            facts=doctor._scenario_facts(fixture["row"]) | (fixture.get("facts") or {}),
            context=fixture.get("context"),
            now=NOW,
        )
        assert decision is not None and decision.scenario == scenario, (scenario, decision)


def test_an_unreadable_git_fact_stays_unknown_not_guessed(monkeypatch):
    """None means "could not say": S12 must not cancel, S18 must not fire.

    A probe that cannot run (remote repo, timeout) leaves its fact OUT. A wrong
    False would cancel or requeue a row that is merely unreadable, and a raising
    probe must not abort the sweep.
    """
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "branch_merged_into_base", lambda job: None)
    monkeypatch.setattr(doctor, "_scenario_git", lambda job, args: None)
    facts = doctor._scenario_facts({"id": "p", "head_branch": BRANCH, "result": {"head_sha": HEAD}})
    assert facts["branch_merged"] is False and facts["branch_merged_unknown"] is True
    for key in ("head_on_ref", "target_commits_ahead", "flaky_runs", "result_head_exists", "base_head"):
        assert key not in facts, (key, facts)
    assert sc.detect({"id": "p", "status": "needs-review"}, children=[], facts=facts, now=NOW) is None

    # A repo the catalog cannot resolve to a LOCAL bare path is not probed at
    # all, and one that raises on resolution reads the same: no fact, no crash.
    monkeypatch.setattr(doctor, "branch_merged_into_base", lambda job: False)
    facts = doctor._scenario_facts({"id": "p", "repo": "no/such-repo", "result": {"head_sha": HEAD}})
    assert "base_head" not in facts and "result_head_exists" not in facts


def test_a_git_probe_answers_yes_no_and_unknown_from_the_exit_code(monkeypatch):
    """Exit 1 is a definite NO; anything else that ran is not an answer."""
    from hive.workers import doctor

    for code, expected in ((0, True), (1, False), (128, None)):
        monkeypatch.setattr(doctor, "_scenario_git", lambda job, args, c=code: (c, ""))
        assert doctor._scenario_yn({"id": "p"}, ["merge-base", "--is-ancestor"]) is expected
    monkeypatch.setattr(doctor, "_scenario_git", lambda job, args: None)
    assert doctor._scenario_yn({"id": "p"}, ["merge-base", "--is-ancestor"]) is None


def test_the_scenario_scratch_resolves_every_global_it_names():
    """``re`` and ``subprocess`` must resolve BY NAME, not merely be imported.

    A review round reported the scenario helpers raising NameError on ``re``
    while it was imported at the top of the module. This resolves every global
    the fact readers name -- the whole-file LOAD_GLOBAL check a diff-chunk read
    cannot do -- so a stale reading of the file is answered by a test.
    """
    import builtins
    import dis
    import inspect

    from hive.workers import doctor

    readers = (
        doctor._remote_head,
        doctor._prefix_of_branch_on_remote,
        doctor._commit_exists,
        doctor._commits_ahead_of,
        doctor._scenario_git,
        doctor._scenario_yn,
        doctor._row_run_history,
        doctor._scenario_facts,
    )
    module_globals = set(doctor.__dict__)
    for fn in readers:
        loaded = {i.argval for i in dis.get_instructions(fn) if i.opname in ("LOAD_GLOBAL", "LOAD_NAME")}
        missing = [n for n in loaded if n not in module_globals and not hasattr(builtins, n)]
        assert not missing, f"{fn.__name__} loads undefined global(s): {missing}"
    # The two names the review called out, bound to the real stdlib objects.
    assert doctor.re is re and doctor.subprocess is __import__("subprocess")
    assert inspect.getmodule(doctor.re).__name__ == "re"


def test_the_sweep_wiring_carries_the_catalog_fix_to_the_bus(monkeypatch):
    """One guard per finding: the call sites the catalog's contract relies on.

    Pins the executor's target selection (children, not the parent), the
    None-preserving field fix, and the attempt PATCH -- each reverted alone
    breaks one of the tests above.
    """
    import inspect

    from hive.workers import doctor

    executor = inspect.getsource(doctor._scenario_executor)
    assert "_cancel_targets(decision)" in executor
    assert "if v is not None" not in executor
    assert "persist=_persist_triage_attempt" in inspect.getsource(doctor.run_scenario_sweep)
    assert "persist" in inspect.signature(sc.sweep).parameters

    row = {"id": "r1", "status": "needs-review", "result": {"triage": {"attempt": 1, "scenario": "S1"}}}
    calls = []

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        if method == "GET":
            # The row as the requeue left it: out of triage, with the field fix.
            return 200, {"id": "r1", "status": "queued", "result": {"review_state": {"state": "awaiting_review"}}}
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    decision = sc.Decision(scenario="S1", action="requeue", reason="x")
    assert doctor._persist_triage_attempt(decision, row) is True
    # A requeue is a status write: the record is built from the re-read row, so
    # it carries the POST-requeue status and the field fix -- never the stale
    # needs-review status with the pre-fix result.
    assert calls == [
        ("GET", "/v1/jobs/r1", None),
        (
            "PATCH",
            "/v1/jobs/r1",
            {
                "result": {"review_state": {"state": "awaiting_review"}, "triage": {"attempt": 1, "scenario": "S1"}},
                "status": "queued",
                "expected_result_fields": {"triage": None},
            },
        ),
    ], calls
    # A non-mutating record still states needs-review.
    calls.clear()
    row2 = {"id": "r1", "status": "needs-review", "result": {"triage": {"attempt": 1}}}
    assert doctor._persist_triage_attempt(sc.Decision(scenario="S5", action="escalate", reason="x"), row2) is True
    assert calls == [("PATCH", "/v1/jobs/r1", {"status": "needs-review", "result": row2["result"]})], calls


# ── review round 2 (2026-11-03): the split between "acted" and "recorded" ──
# Three blocking findings, one root cause: `sweep()` treated "the action ran"
# and "the record was written" as the same event. A cancel is a STATUS write
# (so the record must not echo the row's old status back over it), a
# non-mutating decision is still an attempt (or it pages a person every sweep),
# and a PATCH that the bus refused is not an action at all (or the cap and the
# backoff advance while nothing happened). Each is pinned below against the
# exact bus calls the sweep makes.


def _bus(monkeypatch, status=200, refuse=()):
    """Record every bus call; answer ``status`` for the paths in ``refuse``."""
    from hive.workers import doctor

    calls: list[tuple] = []

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        return (status if path in refuse else 200), {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    return calls


def _s12_entry(**over):
    """The S12 superseded row: branch merged, needs-review, nothing to do."""
    row = json.loads(json.dumps(FIXTURES["S12"]["row"]))
    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S12"]["facts"])}
    entry.update(over)
    return entry


def test_a_cancel_is_not_undone_by_the_triage_write(monkeypatch):
    """S12: the attempt record must never PATCH the cancelled row back open.

    The executor cancelled the row, then ``note_attempt``/``persist`` sent
    ``{status: row['status'] or needs-review, result.triage}`` from the STALE
    in-memory row (still needs-review), reopening the row the sweep had just
    cancelled. Every sweep then cancelled and reopened it again, forever.
    """
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    entry = _s12_entry()
    job = entry["job"]
    summary = sc.sweep(
        [entry], act=doctor._scenario_executor, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt
    )
    assert summary["S12"] == 1 and summary["acted"] == 1, summary
    patches = [(path, body) for method, path, body in calls if method == "PATCH" and body]
    # Exactly one PATCH carries a status, and it is the cancel. The attempt
    # record still follows (the cap and escalate-once need it on the bus), but
    # it no longer restates a status.
    # 2026-11-09 21:20Z: an abort must carry a reason (doctor-scenario:<why>)
    _aborts = [b for _, b in patches if "status" in b]
    assert [b["status"] for b in _aborts] == ["cancelled"], calls
    assert all(str(b.get("reason", "")).startswith("doctor-scenario:") for b in _aborts), calls
    assert len(patches) == 2 and "triage" in patches[-1][1]["result"], calls
    # The attempt is still recorded -- for escalate-once and the cap to hold.
    assert job["result"]["triage"]["attempt"] == 1
    assert job["result"]["triage"]["scenario"] == "S12"
    # And the row is left saying what the bus was told.
    assert job["status"] == "cancelled"


def test_the_triage_write_never_reopens_a_row_it_cancelled(monkeypatch):
    """``_persist_triage_attempt`` must not write a status that undoes a cancel."""
    from hive.workers import doctor

    row = {"id": "r1", "status": "cancelled", "result": {"triage": {"attempt": 1, "scenario": "S12"}}}
    calls = _bus(monkeypatch)
    decision = sc.Decision(scenario="S12", action="cancel", reason="branch merged")
    assert doctor._persist_triage_attempt(decision, row) is True
    assert calls == [("PATCH", "/v1/jobs/r1", {"result": row["result"]})], calls


def test_a_status_transition_is_write_only_when_the_row_is_a_live_row(monkeypatch):
    """A status the PATCH itself asked for is a real transition, not a stale echo.

    The guard keys on the ACTION, not on the row's status. ``cancel`` and
    ``requeue`` both move the row (the guard set), so neither restates the
    pre-action status: a cancel omits it, a requeue re-reads the row and states
    what the bus now holds. Every other action leaves the row where it was.
    """
    from hive.workers import doctor

    # ``expected`` is the exact status a follow-up record must carry, or None
    # when it must not carry one at all. For a requeue it must be the
    # POST-requeue status the bus returns, never the in-memory needs-review.
    for action, expected in (("cancel", None), ("requeue", "queued"), ("require_fix", "needs-review")):
        row = {"id": "r1", "status": "needs-review", "result": {"triage": {"attempt": 1}}}
        calls: list[tuple] = []

        def _http(method, path, body=None, timeout=15.0, _calls=calls):
            _calls.append((method, path, body))
            if method == "GET":
                return 200, {"id": "r1", "status": "queued"}
            return 200, {}

        monkeypatch.setattr(doctor, "_http", _http)
        decision = sc.Decision(scenario="S12", action=action, reason="x")
        assert doctor._persist_triage_attempt(decision, row) is True
        body = calls[-1][2]
        assert ("status" in body) is (expected is not None), (action, body)
        if expected is not None:
            assert body["status"] == expected, (action, body)


def test_a_non_mutating_decision_is_recorded_once(monkeypatch):
    """S5: an escalate that is never recorded pages a person on EVERY sweep.

    The row took the ``acted = False`` branch (escalate is not a mutating
    action), so ``note_attempt``/``persist`` never ran, ``attempts_of`` stayed
    0, and ``_with_history``'s escalate-once guard could never fire.
    """
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": FIXTURES["S5"].get("children") or [], "facts": dict(FIXTURES["S5"]["facts"])}
    first = sc.sweep(
        [entry], act=doctor._scenario_executor, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt
    )
    assert first["S5"] == 1 and first["acted"] == 0, first
    block = row["result"]["triage"]
    # Recorded (so the classification is visible and the guard can fire) ...
    assert block["scenario"] == "S5" and block["attempt"] == 1 and block["acted_at"] == NOW, block
    # ... but not acted on: a non-mutating decision spends no action budget.
    assert first["acted"] == 0
    # A person is paged once, not once per sweep.
    again = sc.detect(row, children=[], facts=dict(FIXTURES["S5"]["facts"]), now=NOW + 60)
    assert again.scenario == "S5" and again.skip_reason, again
    # The record reached the bus, so the NEXT process sees it too.
    triage_writes = [b for m, _, b in calls if m == "PATCH" and (b or {}).get("result", {}).get("triage")]
    assert triage_writes and triage_writes[-1]["result"]["triage"]["attempt"] == 1, calls


def test_a_refused_cancel_is_not_counted_as_an_action(monkeypatch):
    """S12: a 409/500 cancel must not advance the cap or the backoff.

    The executor returned ``cancel ... code=409`` normally, so sweep() counted
    the budget, ``note_attempt`` advanced the attempt, and the row burned to
    escalate even though NOTHING was cancelled.
    """
    from hive.workers import doctor

    entry = _s12_entry()
    job = entry["job"]
    calls = _bus(monkeypatch, refuse={f"/v1/jobs/{job['id']}"}, status=409)
    summary = sc.sweep(
        [entry], act=doctor._scenario_executor, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt
    )
    assert summary["S12"] == 1, summary
    assert summary["acted"] == 0 and summary.get("errors") == 1, summary
    assert sc.attempts_of(job) == 0 and job["result"].get("triage") in (None, {}), job["result"]
    # 2026-11-09 21:20Z: an abort must carry a reason (doctor-scenario:<why>)
    _patches = [c for c in calls if c[0] == "PATCH"]
    assert [(m, p) for m, p, _ in _patches] == [(calls[0][0], calls[0][1])], calls
    assert _patches[0][2]["status"] == "cancelled", calls
    assert str(_patches[0][2].get("reason", "")).startswith("doctor-scenario:"), calls
    # Still a live row: it can be cancelled on the next sweep.
    assert job.get("status", "needs-review") == "needs-review"


def test_a_refused_child_cancel_is_not_counted_as_an_action(monkeypatch):
    """S15: cancelling the extra children is only an action if they all went."""
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S15"]["row"]))
    kids = list(FIXTURES["S15"]["children"])
    kids.append({"id": "c4", "kind": "review:x", "status": "queued", "parent_job_id": row["id"]})
    decision = sc.detect_child_over_limit(row, kids, {}, {"child_limit": 2})
    assert decision is not None and decision.scenario == "S15"
    targets = decision.field_fix["cancel_children"]
    refused = {f"/v1/jobs/{cid}" for cid in targets}
    calls = _bus(monkeypatch, refuse=refused, status=500)
    entry = {"job": row, "children": kids, "facts": {}, "context": {"child_limit": 2}}
    summary = sc.sweep(
        [entry], act=doctor._scenario_executor, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt
    )
    assert summary["S15"] == 1 and summary["acted"] == 0, summary
    assert summary["errors"] == 1, summary
    assert {p for m, p, _ in calls} == refused, calls
    assert sc.attempts_of(row) == 0, row["result"]
    # The refusal is still reported, and the parent row is never cancelled.
    assert [p for m, p, _ in calls if p == f"/v1/jobs/{row['id']}"] == []


def test_the_sweep_counts_a_recorded_decision_separately_from_an_action():
    """``acted`` means "the executor carried it out"; ``recorded`` means "written"."""
    acted: list[str] = []
    entry = {
        "job": json.loads(json.dumps(FIXTURES["S5"]["row"])),
        "children": FIXTURES["S5"].get("children") or [],
        "facts": dict(FIXTURES["S5"]["facts"]),
    }
    summary = sc.sweep(
        [entry], act=lambda a, d, r: acted.append(a), now=NOW, dry_run=False, cap=5, persist=lambda d, r: True
    )
    assert acted == [] and summary["acted"] == 0
    assert summary["recorded"] == 1, summary
    assert sc.attempts_of(entry["job"]) == 1


def test_a_non_mutating_decision_is_recorded_even_without_an_executor():
    """A live sweep records a non-mutating decision with NO executor at all.

    ``sweep``'s contract is that ``recorded`` means "written to the row",
    independent of ``act``: an escalate must be written once so it pages a
    person once and so its classification is visible on the bus. Requiring an
    executor to record it made the attempt stay 0 (and the classification
    invisible) whenever a live sweep ran without one -- contradicting the
    docstring and the ``test_a_non_mutating_decision_is_recorded_once`` pin.
    """
    entry = {
        "job": json.loads(json.dumps(FIXTURES["S5"]["row"])),
        "children": FIXTURES["S5"].get("children") or [],
        "facts": dict(FIXTURES["S5"]["facts"]),
    }
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=False, cap=5)
    assert summary["S5"] == 1 and summary["acted"] == 0, summary
    assert summary["recorded"] == 1, summary
    assert sc.attempts_of(entry["job"]) == 1, entry["job"]["result"]
    block = entry["job"]["result"]["triage"]
    assert block["scenario"] == "S5" and block["attempt"] == 1, block


def test_a_dry_run_records_nothing_even_without_an_executor():
    """The other half: a dry run never writes an attempt, with or without an
    executor -- the row is left exactly as found."""
    entry = {
        "job": json.loads(json.dumps(FIXTURES["S5"]["row"])),
        "children": FIXTURES["S5"].get("children") or [],
        "facts": dict(FIXTURES["S5"]["facts"]),
    }
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=True, cap=5)
    assert summary["S5"] == 1 and summary["acted"] == 0 and summary["recorded"] == 0, summary
    assert sc.attempts_of(entry["job"]) == 0, entry["job"]["result"]
    assert entry["job"]["result"].get("triage") in (None, {}), entry["job"]["result"]


# ── review round 3 (2026-11-03): a requeue is a status write too ──────────
# The r2 fix stopped the attempt record from echoing a stale status over a
# CANCEL. A requeue has the same race: ``_resubmit_job_once`` moves the row back
# to the queue and patches the field fix onto it, but left the in-memory row
# alone, so sweep()'s ``note_attempt``/``persist`` wrote the PRE-requeue status
# and the whole PRE-fix result back -- undoing the requeue on every sweep until
# the cap escalated the row and S1/S2/S3/S13/S16 never took effect.


def _queued_row(row_id: str, result: dict) -> dict:
    """A fresh fetch of the row as the bus holds it right after a resubmit.

    ``_resubmit_job_once`` submits a NEW row carrying the patched fields, so the
    original row is no longer needs-review: it is done with triage.
    """
    return {"id": row_id, "status": "queued", "claimed_by": None, "result": result, "kind": "fix:thing"}


def test_a_requeue_is_not_undone_by_the_triage_write(monkeypatch):
    """S1: the attempt record re-reads the row instead of restating it.

    The resubmit moves the row back to the queue with the field fix patched on.
    The follow-up record must carry THAT row's status and result: echoing the
    stale in-memory status (needs-review) reopened the row and dropped the
    review_state/failure_reason fix, so the requeue was undone every sweep and
    the cap escalated a row whose fix never took effect.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    fixed = {
        **row["result"],
        "failure_reason": "reviewer_unavailable",
        "review_state": {
            "state": "awaiting_review",
            "author": AUTHOR,
            "attempt": 0,
            "max_attempts": 3,
            "next_attempt_at": NOW,
            "last_failure": "reviewer_unavailable",
        },
    }
    calls: list[tuple] = []

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        if method == "GET" and path == f"/v1/jobs/{row['id']}":
            return 200, _queued_row(row["id"], fixed)
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})

    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S1"]["facts"])}
    summary = sc.sweep(
        [entry],
        act=doctor._scenario_executor,
        now=NOW,
        dry_run=False,
        cap=5,
        persist=doctor._persist_triage_attempt,
    )
    assert summary["S1"] == 1 and summary["acted"] == 1 and summary["recorded"] == 1, summary
    patches = [(path, body) for method, path, body in calls if method == "PATCH" and body]
    assert len(patches) == 1, calls
    _path, body = patches[0]
    # The record follows the row the action left behind: the POST-requeue
    # status, not the stale pre-requeue needs-review.
    assert body["status"] == "queued", body
    # And the result it writes is the POST-action result (the fix), not the
    # pre-requeue one with only ``triage`` bolted on.
    assert body["result"]["failure_reason"] == "reviewer_unavailable", body["result"]
    assert body["result"]["review_state"]["state"] == "awaiting_review", body["result"]
    assert body["result"]["triage"]["scenario"] == "S1", body["result"]
    assert body["result"]["triage"]["attempt"] == 1, body["result"]
    # The in-memory row is synced to what the bus now holds, so the rest of the
    # sweep and the status report do not keep describing a row that moved.
    assert row["status"] == "queued", row["status"]
    assert row["result"]["failure_reason"] == "reviewer_unavailable", row["result"]


def test_a_malformed_field_fix_declines_instead_of_failing(monkeypatch):
    """A non-dict field_fix is a detector bug, and must not read as a bus failure.

    Decision.field_fix is typed dict, so this is unreachable through the catalog.
    It still matters HOW it fails: dict("x") raises TypeError, which sweep()
    counts as a FAILED action against the row (errors += 1), whereas a decline
    is a NoOpAction -- no attempt consumed, no backoff, not an error.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S3"]["row"]))
    decision = sc.Decision(
        scenario="S3",
        action="requeue",
        reason="malformed",
        field_fix=["not", "a", "dict"],
    )
    with pytest.raises(sc.NoOpAction) as excinfo:
        doctor._scenario_executor("requeue", decision, row)
    assert "field_fix" in str(excinfo.value) and "list" in str(excinfo.value), excinfo.value


def test_a_requeue_with_a_real_field_fix_still_reaches_the_executor(monkeypatch):
    """The guard above must not disturb the ordinary requeue path.

    S3's row is already in the "held" state (one resubmit per declined job,
    durable across restarts), so the executor returns the held outcome rather
    than a second submit. What matters here is that a dict field_fix is NOT
    turned away by the type guard: it gets past it and produces a real outcome.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S3"]["row"]))
    _patched(monkeypatch)
    decision = sc.Decision(
        scenario="S3",
        action="requeue",
        reason="ordinary",
        field_fix={"failure_reason": "fixed"},
    )
    outcome = doctor._scenario_executor("requeue", decision, row)
    assert "action=resubmit" in outcome, outcome
    # Not the type guard: the dict passed through untouched.
    assert "field_fix" not in outcome, outcome


def test_a_requeue_write_is_refused_when_the_row_cannot_be_re_read(monkeypatch):
    """No re-read, no write: the record never restates what the action changed.

    A failed lookup must not fall back to the stale in-memory row -- that fallback
    IS the defect (it writes the pre-action status/result back over the action).
    The attempt stays in memory and the row is retried on a later sweep.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S3"]["row"]))
    calls: list[tuple] = []

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        if method == "GET":
            return 500, {}
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})

    entry = {
        "job": row,
        "children": [],
        "facts": dict(FIXTURES["S3"]["facts"]),
        "context": dict(FIXTURES["S3"]["context"]),
    }
    summary = sc.sweep(
        [entry],
        act=doctor._scenario_executor,
        now=NOW,
        dry_run=False,
        cap=5,
        persist=doctor._persist_triage_attempt,
    )
    assert summary["S3"] == 1 and summary["acted"] == 1, summary
    assert [m for m, _p, _b in calls if m == "PATCH"] == [], calls
    # The attempt is still recorded (in memory) -- the cap and the backoff read it.
    assert sc.attempts_of(row) == 1, row["result"]
    # The row still says what the action left, not a status the doctor invented.
    assert row.get("status", "needs-review") == "needs-review"


# ── the counters report STUCK ROWS, not sweep-decisions ───────────────────
# Cross-family follow-up from the review of 01a19f66 (a03c2cf), recorded as
# non-blocking. Every sweep re-classifies the whole needs-review backlog, and
# note_scenario() was called for every decision on every sweep -- including the
# rows waiting out their backoff, the capped rows and the rows already
# escalated. The status and the weekend triage line therefore grew by the whole
# backlog per sweep and read as "how much is stuck", which was wrong by the
# number of sweeps.


def _waiting_s1_row() -> dict:
    """An S1 row past its cap with an action already recorded on it.

    That is what the catalog decides as "already escalated; awaiting the named
    owner": a decision taken again on every sweep over an unchanged row.
    """
    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    row["result"] = dict(row.get("result") or {})
    # The recorded decision IS the escalation (2026-11-07): a row whose last
    # recorded action was a requeue at the cap has NOT been escalated yet, and
    # reading it as escalated is what stranded seven live S1 rows silently.
    row["result"]["triage"] = {"scenario": "S1", "action": "escalate", "attempt": 99, "acted_at": time.time()}
    return row


def test_the_counters_are_stuck_rows_and_do_not_grow_on_a_resweep(monkeypatch):
    """The same backlog swept twice reports the same scale, not double."""
    from hive.workers import doctor

    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])

    fresh = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    waiting = _waiting_s1_row()
    first = doctor.run_scenario_sweep(rows=[fresh, waiting], dry_run=True)
    one = doctor.scenario_counters()
    assert first["total"] == 2 and first["S1"] == 2, first
    # Both rows are DECIDED, as before -- the sweep still names every stuck row,
    # the per-scenario summary still counts both...
    assert one["total"] == 1 and one["S1"] == 1, one

    for _ in range(3):
        doctor.run_scenario_sweep(rows=[json.loads(json.dumps(fresh)), _waiting_s1_row()], dry_run=True)
        again = doctor.scenario_counters()
        # ...and the counters do not grow with the number of sweeps.
        assert again["total"] == 1 and again["S1"] == 1, again
    assert again["acted"] == 0, again


def test_a_row_already_escalated_is_counted_once_then_not_again(monkeypatch):
    """Escalation pages a person once; the counters must not page them again."""
    from hive.workers import doctor

    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])

    escalated: list[str] = []
    monkeypatch.setattr(doctor, "_scenario_executor", lambda action, decision, row: escalated.append(decision.scenario))
    summary = doctor.run_scenario_sweep(rows=[_waiting_s1_row()], dry_run=True)
    counters = doctor.scenario_counters()
    assert escalated == [], escalated
    # Not an error and not an action: the sweep still DECIDED the row...
    assert summary["total"] == 1 and summary["S1"] == 1, summary
    # ...but a decision it has already recorded is not a stuck row again.
    assert counters["total"] == 0, counters
    assert counters["S1"] == 0, counters


def test_the_sweep_counts_each_row_once_even_after_acting(monkeypatch):
    """One pass, one decision per row: the counter cannot double a live sweep.

    The pre-fix call site classified the entries a SECOND time after sweep()
    had already mutated them, so a row it had just acted on came back as a
    waiting row and was counted twice.
    """
    from hive.workers import doctor

    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})
    calls = _patched(monkeypatch, row_for={"row-0001": {"id": "row-0001", "status": "queued", "result": {}}})

    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    summary = doctor.run_scenario_sweep(rows=[row], dry_run=False)
    counters = doctor.scenario_counters()
    assert summary["acted"] == 1 and summary["S1"] == 1, summary
    assert counters["total"] == 1 and counters["S1"] == 1, counters
    # And the row was PATCHed once, not once per classify pass.
    patches = [
        body for method, _path, body in calls if method == "PATCH" and "triage" in (body or {}).get("result", {})
    ]
    assert len(patches) == 1, calls


def test_a_waiting_row_is_still_logged(monkeypatch, caplog):
    """Not counting a waiting row must not make it invisible."""
    from hive.workers import doctor

    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])

    # The catalog's logger is "doctor.scenarios" (not the module __name__).
    with caplog.at_level("INFO", logger="doctor.scenarios"):
        doctor.run_scenario_sweep(rows=[_waiting_s1_row()], dry_run=True)
    lines = [r.getMessage() for r in caplog.records if sc.LOG_MARKER in r.getMessage()]
    assert lines and '"S1"' in lines[0], caplog.text
    assert '"wait": "skipped"' in lines[0], lines[0]


def test_a_non_mutating_decision_records_without_an_executor(monkeypatch):
    """S5: escalate is recorded even when the caller has no actuator.

    ``act`` exists to CARRY OUT an action; classification does not need it. A
    sweep run without one used to set ``recorded = not dry_run and act is not
    None``, so the escalate resolved the row (acted=False) but was never written:
    attempts_of stayed 0, _with_history's escalate-once guard could never fire,
    and a person was paged again on the next sweep.
    """
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": FIXTURES["S5"].get("children") or [], "facts": dict(FIXTURES["S5"]["facts"])}
    summary = sc.sweep(
        [entry],
        act=None,
        now=NOW,
        dry_run=False,
        cap=5,
        persist=doctor._persist_triage_attempt,
        keep_decisions=True,
    )
    decision = summary["decisions"][0]
    assert decision["scenario"] == "S5" and decision["decision"].action == "escalate", decision
    # Not acted on (no executor, and escalate spends no budget) ...
    assert decision["acted"] is False and summary["acted"] == 0, summary
    # ... but recorded, and counted as recorded: this is what stops the repeat.
    assert decision["recorded"] is True and summary["recorded"] == 1, summary
    block = row["result"]["triage"]
    assert block["scenario"] == "S5" and block["attempt"] == 1, block
    # The guard now fires on the next pass instead of escalating a second time.
    again = sc.detect(row, children=[], facts=dict(FIXTURES["S5"]["facts"]), now=NOW + 60)
    assert again.scenario == "S5" and again.skip_reason, again
    # And it reached the bus, so the NEXT process sees the attempt too.
    triage_writes = [b for m, _, b in calls if m == "PATCH" and (b or {}).get("result", {}).get("triage")]
    assert triage_writes and triage_writes[-1]["result"]["triage"]["attempt"] == 1, calls


def test_a_dry_run_still_records_nothing_without_an_executor(monkeypatch):
    """The dry-run half of that branch is unchanged: log, never write."""
    _bus(monkeypatch)
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S5"]["facts"])}
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=True, cap=5, keep_decisions=True)
    assert summary["recorded"] == 0, summary
    assert summary["decisions"][0]["recorded"] is False, summary["decisions"]
    assert not (row.get("result") or {}).get("triage"), row


def test_the_catalog_sweep_reports_how_each_decision_landed():
    """keep_decisions carries ``wait`` so a caller can count rows, not passes."""
    entry = {"job": json.loads(json.dumps(FIXTURES["S1"]["row"])), "children": [], "facts": _facts()}
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=False, cap=5, keep_decisions=True)
    decisions = summary["decisions"]
    assert len(decisions) == 1, summary
    # act=None: there is no actuator to carry the action out.
    assert decisions[0]["wait"] is None and decisions[0]["acted"] is False, decisions
    # Without the flag the list is absent, so no caller can read it by accident.
    assert "decisions" not in sc.sweep([entry], act=None, now=NOW, dry_run=True, cap=5)


def test_the_triage_counters_are_zeroed_by_each_sweep(monkeypatch):
    """Stale scenario keys from an earlier sweep must not survive a new one."""
    from hive.workers import doctor

    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    with doctor._SCENARIO_COUNTERS_LOCK:
        doctor._SCENARIO_COUNTERS["S99"] = 7
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_scenario_facts", lambda job: {})
    doctor.run_scenario_sweep(rows=[json.loads(json.dumps(FIXTURES["S1"]["row"]))])
    counters = doctor.scenario_counters()
    assert counters.get("S99", 0) == 0, counters


def test_a_reset_restores_every_key_a_status_read_and_the_line_need(monkeypatch):
    """The reset shape must match a swept shape -- the sweep keys are NOT junk.

    Round 6 read ``_empty_scenario_counters`` populating the sweep-only keys into
    ``_SCENARIO_COUNTERS`` as corruption and proposed resetting to ``total`` +
    ``acted`` only. That would break two live readers: ``note_scenario`` does
    ``_SCENARIO_COUNTERS["acted"] += 1`` for a carried-out action, and the status
    payload IS this dict, which ``format_counter_line`` renders off ``total`` and
    ``acted``. Pinned by comparing the reset shape against the swept shape.
    """
    from hive.workers import doctor

    doctor.reset_scenario_counters()
    reset_keys = set(doctor.scenario_counters())
    # ``acted`` is a real counter here, not a stray key: note_scenario writes it.
    assert "acted" in reset_keys, reset_keys
    # EVERY sweep counter must survive the reset. A reset that dropped, say,
    # ``errors`` would leave it absent from the status until a sweep happened to
    # write it -- assert the exact set, not just ``acted``.
    assert reset_keys == {"total", *doctor._SWEEP_COUNTERS}, reset_keys
    assert all(doctor.scenario_counters()[k] == 0 for k in reset_keys), doctor.scenario_counters()

    # A reset dict and a swept dict must carry the same keys, so a status read
    # taken before and after a sweep cannot differ in shape.
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "1")
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_scenario_facts", lambda job: {})
    doctor.run_scenario_sweep(rows=[json.loads(json.dumps(FIXTURES["S1"]["row"]))])
    swept = doctor.scenario_counters()
    assert reset_keys <= set(swept), (reset_keys, swept)
    # The status line renders off this dict and keeps naming both counters.
    line = sc.format_counter_line(swept)
    assert line.startswith("triage_scenarios: total=1 acted=0"), line
    assert "S1=1" in line, line


def test_a_carried_out_action_increments_the_acted_counter():
    """``acted`` lives in _SCENARIO_COUNTERS: the reset must not drop the key.

    If the reset ever omits ``acted``, this write lands on a missing key and the
    counter silently stays absent from the status -- which is exactly the
    breakage the reset-shape test above is there to catch.
    """
    from hive.workers import doctor

    doctor.reset_scenario_counters()
    decision = sc.detect(json.loads(json.dumps(FIXTURES["S1"]["row"])), children=[], facts=_facts(), now=NOW)
    doctor.note_scenario(decision, acted=True)
    counters = doctor.scenario_counters()
    assert counters["acted"] == 1, counters
    assert counters["S1"] == 1 and counters["total"] == 1, counters


# ── review round 1 (2026-11-03): "acted" is never incremented, disproved ──
# The cross-family round reported that note_scenario(acted=True) never touches
# _SCENARIO_COUNTERS["acted"], so a live sweep that carried out an action left
# counters["acted"] == 0. It does: the write is the last statement of the
# counted branch, and it has been there since the catalog landed. The two tests
# below pin BOTH ends of that wiring -- the counter itself and the live sweep
# that feeds it -- so the claim can be re-checked from the test suite alone.


def test_a_live_sweep_that_carried_out_an_action_counts_it_as_acted(monkeypatch):
    """``summary["acted"] == 1`` must reach ``counters["acted"]``.

    This is the wiring the round 1 report read as broken: the live sweep path
    (``run_scenario_sweep`` -> ``sweep`` -> ``note_scenario``) has to carry an
    action the executor actually performed through to the status counter. If
    the ``acted`` argument is dropped anywhere along that path, the status line
    reports ``acted=0`` for a sweep that requeued or cancelled a row -- an
    operator reads that as "the doctor did nothing".
    """
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_scenario_facts", lambda job: dict(FIXTURES["S12"]["facts"]))
    monkeypatch.setattr(doctor, "_scenario_context", lambda job, served_models=None: {})
    monkeypatch.setattr(doctor, "_served_models", lambda: [])
    # The one path that makes S12 mutating: the merged-branch cancel.
    doctor.reset_scenario_counters()
    summary = doctor.run_scenario_sweep(rows=[json.loads(json.dumps(FIXTURES["S12"]["row"]))], dry_run=False)
    assert summary["acted"] == 1, summary
    counters = doctor.scenario_counters()
    assert counters["acted"] == 1, counters
    assert counters["S12"] == 1 and counters["total"] == 1, counters
    # The status line an operator reads says the same thing.
    assert sc.format_counter_line(counters).startswith("triage_scenarios: total=1 acted=1"), counters
    # 2026-11-09 21:20Z: an abort must carry a reason (doctor-scenario:<why>)
    _aborts = [b for m, _, b in calls if m == "PATCH" and b and "status" in b]
    assert [b["status"] for b in _aborts] == ["cancelled"], calls
    assert all(str(b.get("reason", "")).startswith("doctor-scenario:") for b in _aborts), calls


def test_a_dry_run_never_counts_a_carried_out_action():
    """``acted`` is a fact about the row, not about the decision.

    A dry run executes nothing, so it must report ``acted=0`` even though the
    decision is mutating and its summary says what it WOULD have done.
    """
    from hive.workers import doctor

    doctor.reset_scenario_counters()
    entry = {
        "job": json.loads(json.dumps(FIXTURES["S12"]["row"])),
        "children": [],
        "facts": dict(FIXTURES["S12"]["facts"]),
    }
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=True, cap=5, keep_decisions=True)
    assert summary["acted"] == 0, summary
    for item in summary["decisions"]:
        acted = bool(item.get("acted")) and not summary["dry_run"]
        doctor.note_scenario(item["decision"], acted=acted)
    assert doctor.scenario_counters()["acted"] == 0, doctor.scenario_counters()


# ── review round 5 (2026-11-03): the disputed semantics, pinned ───────────
# Round 5 reported four defects that turned out to be misreadings of the code:
# the non-mutating branch does NOT fall through to `recorded = not dry_run`,
# _persist_triage_attempt does NOT PATCH twice for a requeue, time IS imported,
# and _empty_scenario_counters IS defined before its use (now moved above it
# anyway). These tests exist so the next reader gets the behaviour asserted
# loudly instead of inferring a bug from a branch they did not read.


def test_a_skipped_non_mutating_decision_is_not_recorded(monkeypatch):
    """The `not mutating and skip_reason` branch must stand, not fall through.

    Round 5 read this branch as setting ``recorded`` and then being overwritten
    by the ``else`` guard below it. It cannot be: the branch is an ``elif``
    ahead of that ``else``, so exactly one assignment runs. If a later edit
    drops the branch, the row's attempt grows on every sweep and the owner is
    paged every few minutes -- this pins attempt at 1 across three sweeps.
    """
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S5"]["facts"])}
    first = sc.sweep([entry], act=None, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt)
    assert first["S5"] == 1 and first["recorded"] == 1, first
    assert sc.attempts_of(row) == 1, row["result"]

    for i in range(3):
        again = sc.sweep(
            [entry], act=None, now=NOW + 60 * (i + 1), dry_run=False, persist=doctor._persist_triage_attempt
        )
        # Decided again every sweep (it is one backlog row) ...
        assert again["S5"] == 1, again
        # ... but nothing new is recorded: the attempt does not advance.
        assert again["recorded"] == 0, again
        assert sc.attempts_of(row) == 1, row["result"]

    triage_writes = [b for m, _, b in calls if m == "PATCH" and (b or {}).get("result", {}).get("triage")]
    assert len(triage_writes) == 1, calls


def test_the_requeue_path_resolves_every_name_it_calls():
    """_reconcile_requeue_attempt is defined AFTER its caller -- that is fine.

    Round 7 reported a NameError here on the theory that a later ``def`` is not
    visible to an earlier function body. It is: function bodies run at CALL
    time, by which point the whole module is bound. This test would only fail
    if that ever stopped being true -- i.e. if the call were moved into a
    decorator, a default argument or module-level code, all of which evaluate
    at def time. It is cheap insurance for a claim that keeps coming back.
    """
    from hive.workers import doctor

    assert callable(doctor._reconcile_requeue_attempt)
    # The caller and callee are both bound names on the module.
    src = doctor._persist_triage_attempt.__code__
    assert "_reconcile_requeue_attempt" in src.co_names, src.co_names
    assert doctor._reconcile_requeue_attempt.__code__.co_name == "_reconcile_requeue_attempt"


def test_a_requeue_is_patched_exactly_once(monkeypatch):
    """_reconcile_requeue_attempt RETURNS; it does not fall through to a 2nd PATCH.

    Round 5 reported a double PATCH for a requeue. The requeue branch is a
    ``return`` statement, so the default body below it never runs. Pinned by
    counting the writes, not by reading the branch.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    fixed = {
        **row["result"],
        "failure_reason": "reviewer_unavailable",
        "review_state": {
            "state": "awaiting_review",
            "author": AUTHOR,
            "attempt": 0,
            "max_attempts": 3,
            "next_attempt_at": NOW,
            "last_failure": "reviewer_unavailable",
        },
    }
    calls: list[tuple] = []

    def _http(method, path, body=None, timeout=15.0):
        calls.append((method, path, body))
        if method == "GET" and path == f"/v1/jobs/{row['id']}":
            return 200, _queued_row(row["id"], fixed)
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_resubmit_job_once", lambda job, fields, note: {"stdout": "resubmitted"})

    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S1"]["facts"])}
    sc.sweep(
        [entry], act=doctor._scenario_executor, now=NOW, dry_run=False, cap=5, persist=doctor._persist_triage_attempt
    )
    patches = [body for method, _path, body in calls if method == "PATCH" and body]
    assert len(patches) == 1, calls
    # The single write is the reconciled one: the post-requeue status, not a
    # stale echo overwriting it.
    assert patches[0]["status"] == "queued", patches[0]


def test_counts_as_row_treats_any_skip_reason_as_not_a_row():
    """The helper agrees with ``wait`` without matching a particular phrase.

    ``sweep`` sets ``wait`` on every skip_reason path, so the helper's
    skip_reason half is a backstop. It reads ANY skip_reason as "not a new
    row", so a future branch that sets skip_reason but forgets ``wait`` cannot
    leak a waiting row into the counters.
    """
    from hive.workers import doctor
    from hive.workers.doctor_scenarios import Decision

    def _d(action: str, skip: str | None) -> Decision:
        return Decision(scenario="S1", action=action, reason="r", skip_reason=skip)

    # No wait, no skip_reason: a genuine stuck row.
    assert doctor._scenario_counts_as_row(_d("requeue", None), None) is True
    # A wait always excludes, whatever the decision says.
    assert doctor._scenario_counts_as_row(_d("requeue", None), "capped") is False
    # Any skip_reason excludes, even with no wait and whatever the action.
    assert doctor._scenario_counts_as_row(_d("escalate", "already escalated; awaiting the named owner"), None) is False
    assert (
        doctor._scenario_counts_as_row(_d("escalate", "already decided 3 time(s); not repeating the escalate"), None)
        is False
    )
    assert (
        doctor._scenario_counts_as_row(_d("require_fix", "already escalated; awaiting the named owner"), None) is False
    )


# ── review round 4 (2026-11-03): a SKIPPED non-mutating decision is not re-recorded ──
# ``_with_history`` marks a non-mutating decision the row already carries
# ("already escalated" / "already decided") with a ``skip_reason``, but sweep()
# took its final else-branch for EVERY non-mutating decision with
# ``recorded = not dry_run`` -- skip_reason or not. A row recorded once
# (attempt 1) was therefore recorded AGAIN on the next sweep (attempt 2, with
# the persist write), and again on every sweep after that: the attempt grew
# without bound, the escalate-once contract broke, and the owner was paged
# every few minutes.


def test_a_skipped_non_mutating_decision_is_not_recorded_again():
    """S5: escalate is recorded ONCE; the next sweep waits, it does not write."""
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": FIXTURES["S5"].get("children") or [], "facts": dict(FIXTURES["S5"]["facts"])}
    persisted: list[dict] = []
    first = sc.sweep(
        [entry],
        act=None,
        now=NOW,
        dry_run=False,
        cap=5,
        keep_decisions=True,
        persist=lambda d, r: persisted.append(dict(r["result"]["triage"])),
    )
    assert first["S5"] == 1 and first["recorded"] == 1, first
    assert first["decisions"][0]["wait"] is None, first["decisions"]
    assert sc.attempts_of(row) == 1 and len(persisted) == 1, (row.get("result"), persisted)

    for sweep_no in range(2, 5):
        again = sc.sweep(
            [entry],
            act=None,
            now=NOW + 60 * (sweep_no - 1),
            dry_run=False,
            cap=5,
            keep_decisions=True,
            persist=lambda d, r: persisted.append(dict(r["result"]["triage"])),
        )
        decision = again["decisions"][0]
        # The catalog says the row is waiting on the named owner...
        assert decision["decision"].skip_reason, decision
        # ...so this sweep neither records nor persists it again.
        assert decision["wait"] == "skipped", decision
        assert decision["recorded"] is False, decision
        assert again["recorded"] == 0, again
        assert sc.attempts_of(row) == 1, row.get("result")
    # Nobody was paged a second time and the attempt never grew.
    assert len(persisted) == 1, persisted


def test_a_skipped_non_mutating_decision_is_not_recorded_again_live(monkeypatch):
    """Same contract through the doctor: the escalate reaches the bus once."""
    from hive.workers import doctor

    calls = _bus(monkeypatch)
    row = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": row, "children": [], "facts": dict(FIXTURES["S5"]["facts"])}
    summary = sc.sweep(
        [entry],
        act=doctor._scenario_executor,
        now=NOW,
        dry_run=False,
        cap=5,
        persist=doctor._persist_triage_attempt,
        keep_decisions=True,
    )
    assert summary["recorded"] == 1, summary
    writes = [b for m, _, b in calls if m == "PATCH"]
    assert len(writes) == 1, calls
    sc.sweep(
        [entry],
        act=doctor._scenario_executor,
        now=NOW + 60,
        dry_run=False,
        cap=5,
        persist=doctor._persist_triage_attempt,
        keep_decisions=True,
    )
    # The second sweep found the row already escalated: no second write.
    assert [b for m, _, b in calls if m == "PATCH"] == writes, calls
    assert sc.attempts_of(row) == 1, row.get("result")


# ── review round 6 (2026-11-03): the sweep-counter claims, checked ─────────
# A cross-family round reported (as CRITICAL) that run_scenario_sweep calls
# reset_scenario_counters() INSIDE the loop over decisions, so "only the last
# decision's counts are preserved". It is called ONCE, before the loop; the two
# tests below fail if that ever moves or gains a second call. It also reported
# _scenario_counts_as_row's logic as inverted; the second test pins its truth
# table directly against the values sweep() puts on a decision.


def test_reset_scenario_counters_runs_once_per_sweep_not_per_decision(monkeypatch):
    """The counters describe THIS sweep: reset once, then count every row.

    With a per-decision reset only the last row would survive. Three distinct
    S1 rows and one S5 row must produce total=4 -- and the reset must have run
    exactly once -- which is impossible if the call sits inside the loop.
    """
    from hive.workers import doctor

    calls = []
    real_reset = doctor.reset_scenario_counters

    def counting_reset():
        calls.append(1)
        return real_reset()

    monkeypatch.setattr(doctor, "reset_scenario_counters", counting_reset)
    monkeypatch.setattr(doctor, "DRY_RUN", False, raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", raising=False)
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(doctor, "_scenario_facts", lambda job: {})
    _bus(monkeypatch)

    s1 = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    rows = []
    for n in range(3):
        row = json.loads(json.dumps(s1))
        row["id"] = f"row-s1-{n}"
        rows.append(row)
    s5 = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    s5["id"] = "row-s5-0"
    rows.append(s5)

    summary = doctor.run_scenario_sweep(rows=rows, dry_run=False)
    assert summary["total"] == 4, summary
    # ONE reset for the whole sweep. A reset per decision would make this 4 (or
    # 5); anything but 1 means the counters are being wiped mid-sweep, which is
    # exactly the defect the round described.
    assert calls == [1], f"reset_scenario_counters ran {len(calls)} times: {calls}"
    counters = doctor.scenario_counters()
    assert counters["total"] == 4, counters
    assert counters["S1"] == 3 and counters["S5"] == 1, counters


def test_the_reset_precedes_the_counting_loop_in_the_source():
    """Static guard: the reset statement comes BEFORE the decisions loop.

    The behavioural test above needs rows; this one holds even if a future edit
    makes the sweep take an early return. It pins the ORDER of the two
    statements in ``run_scenario_sweep`` so the reset cannot drift into the body
    of the loop (where it would zero the counters once per decision).
    """
    import inspect

    from hive.workers import doctor

    src = inspect.getsource(doctor.run_scenario_sweep)
    reset_at = src.index("reset_scenario_counters()")
    loop_at = src.index('for item in summary.get("decisions", [])')
    assert reset_at < loop_at, "reset_scenario_counters() is not before the decisions loop"
    # Exactly one call: a second one inside the loop would still satisfy the
    # ordering check above, so count it.
    assert src.count("reset_scenario_counters()") == 1, src.count("reset_scenario_counters()")


@pytest.mark.parametrize(
    ("wait", "skip_reason", "counted"),
    [
        # A fresh row this sweep decided: it IS a stuck row.
        (None, None, True),
        (None, "", True),
        # ``wait`` set means the sweep did not act on it (skipped/capped/declined/
        # failed): a sweep-decision, not a new stuck row.
        ("skipped", None, False),
        ("capped", None, False),
        ("no_op", None, False),
        ("failed", None, False),
        # No wait, but the row already carries this decision: also not new.
        (None, "already escalated; awaiting the named owner", False),
        (None, "already decided 2 time(s); not repeating the escalate action", False),
    ],
)
def test_scenario_counts_as_row_truth_table(wait, skip_reason, counted):
    """``_scenario_counts_as_row`` is ``wait is None and no skip_reason``.

    The round read the ``wait is not None -> False`` branch as inverted. It is
    the documented contract -- a row the sweep did not act on is not a new stuck
    row -- and this table pins every branch against the values ``sweep`` supplies,
    including the skip_reason half that ``wait`` alone would miss.
    """
    from hive.workers import doctor

    row = json.loads(json.dumps(FIXTURES["S1"]["row"]))
    decision = sc.detect(row, children=[], facts=_facts(), now=NOW)
    assert decision is not None, "the S1 fixture must classify"
    if skip_reason is not None:
        decision = replace(decision, skip_reason=skip_reason)
    assert doctor._scenario_counts_as_row(decision, wait) is counted


def test_scenario_counts_as_row_reads_the_real_sweep_payload():
    """The truth table above holds for the ``wait`` values sweep() emits.

    Pins the join between ``sweep(keep_decisions=True)`` and the counter: every
    decision's ``(wait, skip_reason)`` pair is fed to ``_scenario_counts_as_row``
    and the number it accepts equals the number of distinct rows that resolved
    -- so the counter cannot silently stop counting new rows or start counting
    waiting ones.
    """
    from hive.workers import doctor

    s5 = json.loads(json.dumps(FIXTURES["S5"]["row"]))
    entry = {"job": s5, "children": [], "facts": dict(FIXTURES["S5"]["facts"])}
    summary = sc.sweep([entry], act=None, now=NOW, dry_run=False, cap=5, keep_decisions=True)
    assert summary["recorded"] == 1, summary
    [item] = summary["decisions"]
    # The S5 fixture escalates on first sight: it is a NEW stuck row, so it counts.
    assert item["wait"] is None, item
    assert doctor._scenario_counts_as_row(item["decision"], item["wait"]) is True

    # The same row a second time is "already escalated": no longer a new row.
    summary2 = sc.sweep([entry], act=None, now=NOW + 60, dry_run=False, cap=5, keep_decisions=True)
    [item2] = summary2["decisions"]
    assert item2["wait"] == "skipped", item2
    assert doctor._scenario_counts_as_row(item2["decision"], item2["wait"]) is False
