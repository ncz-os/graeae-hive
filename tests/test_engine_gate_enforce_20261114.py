"""Staged enforcement of the bus engine gate (lane A, 2026-11-14).

Pins: the stale-head class and counter, the comment-verdict policy, per-source / per-class enforcement with typed exempt
reasons (failing closed for a listed source and for a malformed list), the decision log, the report's projections, the
submitter signing path, and the reconcile's typed stale evidence on the real bus. ``test_mutants_are_killed`` re-runs the
scenarios against mutated copies of ``bus_gate.py``: each mutant must break at least one scenario.
"""

from __future__ import annotations

import json
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import engine_acceptance_fixtures as fx  # noqa: E402

from hive.engine import bus_gate, bus_sign, gate_report  # noqa: E402
from hive.engine import envelope as env_mod  # noqa: E402

OTHER = "d" * 40
WORKER = "urn:agent:zeroclaw:hydra:0a1b2c"
SEAT = "urn:agent:claude-code:studio:0a1b2c"


def child(*, head=fx.HEAD, verdict="approve", reported="approve", key=fx.TEST_KEY, **extra):
    env = fx.mint_review_envelope(head=head, verdict=verdict, key=key)
    out = fx.child_result(env)
    out["reviewer"]["verdict"] = reported
    out["review_direct"] = True
    out.update(extra)
    return out


def unsigned_child(**extra):
    out = fx.child_result(None)
    out.update(extra)
    return out


def run(bg, mode, kid, tmp, *, claimed_by=WORKER, reported=None, env_extra=None, delivered=fx.HEAD, child_id="c1"):
    """``screen`` with the given gate module; returns ``(verdict_out, check, stats_dict)``."""
    stats = Path(tmp) / "stats.json"
    env = {"HIVE_ENGINE_GATE": mode, **(env_extra or {})}
    sent = {"verdict": reported or (kid.get("reviewer") or {}).get("verdict") or "approve", "head": fx.HEAD}
    out = bg.screen(
        sent,
        kid,
        delivered_head=delivered,
        keys=fx.KEYS,
        env=env,
        stats_path=stats,
        claimed_by=claimed_by,
        child_id=child_id,
    )
    return out, kid.get(bg.CHECK_FIELD), json.loads(stats.read_text())


# ---- scenarios: each takes the gate module ``bg`` and a tmp dir, and asserts --------------------------------------


def scenario_stale_head(bg, tmp):
    for mode in ("dry_run", "enforce"):
        sub = Path(tmp) / f"stale-{mode}"
        sub.mkdir()
        out, check, stats = run(bg, mode, child(head=OTHER), sub)
        assert (out is None) == (mode == "enforce")
        assert check["class"] == "stale_head" and check["stale"] is True and check["valid"] is False
        assert check["reason"] == "envelope head_sha does not match the delivered head"
        assert check["envelope_head"] == OTHER
        # its own counter: not invalid
        assert stats["stale"] == 1 and stats["invalid"] == 0 and stats["valid"] == 0 and stats["signed"] == 1
        assert stats["by_class"] == {"stale_head": 1}
    # a request_changes of another head is not head-bound: still a valid verdict, not stale
    sub = Path(tmp) / "stale-rc"
    sub.mkdir()
    rc = child(head=OTHER, verdict="request_changes", reported="request_changes")
    out, check, _ = run(bg, "enforce", rc, sub)
    assert out is not None and check["valid"] is True and check["stale"] is False and check["class"] == "ok"


def scenario_stale_needs_a_valid_signature(bg, tmp):
    bad = child(head=OTHER)
    bad["review_envelope"]["sections"]["verdict"]["model"] = "tampered-model"  # after signing
    out, check, stats = run(bg, "enforce", bad, tmp)
    assert out is None and check["class"] == "bad_signature" and check["stale"] is False
    assert stats["invalid"] == 1 and stats["stale"] == 0


def scenario_head_invalid_is_not_stale(bg, tmp):
    for head in ("abc", "not-a-sha-at-all", ""):
        sub = Path(tmp) / f"hi-{len(head)}-{abs(hash(head)) % 999}"
        sub.mkdir()
        out, check, stats = run(bg, "enforce", child(head=head), sub)
        assert out is None and check["class"] == "head_invalid" and check["stale"] is False, head
        assert stats["invalid"] == 1 and stats["stale"] == 0


def scenario_comment_policy(bg, tmp):
    # zoder reported 'comment'; the signed engine word is approve (non-blocking findings)
    def go(name, policy, mode="enforce", **kw):
        sub = Path(tmp) / name
        sub.mkdir()
        extra = {"HIVE_ENGINE_GATE_COMMENT_POLICY": policy} if policy else {}
        if policy == "engine":
            extra["HIVE_CP_COMMENT_AS_APPROVE"] = "on"  # the engine policy is tied to the control plane's own switch
        kid = child(reported="comment", **kw.pop("child_kw", {}))
        return (*run(bg, mode, kid, sub, reported="comment", env_extra=extra, **kw), kid)

    out, check, _, _ = go("refuse-default", None)
    assert out is None and check["class"] == "comment_to_approve" and check["valid"] is False
    assert check["reason"] == "envelope verdict 'approve' differs from the reported verdict 'comment'"
    out, check, _, _ = go("refuse-explicit", "refuse")
    assert out is None
    out, check, _, _ = go("refuse-typo", "acept")  # an unknown policy value fails closed
    assert out is None
    out, check, _, _ = go("accept", "accept")
    assert out == {"verdict": "comment", "head": fx.HEAD} and check["valid"] is True
    assert check["class"] == "comment_to_approve" and check["comment_policy"] == "accept"
    out, check, stats, _ = go("engine", "engine")
    assert out == {"verdict": "approve", "head": fx.HEAD, "reported_verdict": "comment"}
    assert check["valid"] is True and check["verdict_rewrite"] == "approve" and stats["valid"] == 1
    # the engine policy is tied to HIVE_CP_COMMENT_AS_APPROVE: with that flag unset (prod) it is ignored and the comment
    # is refused like the default (a second switch with the effect of the first would turn comment-as-approve on)
    for flag in ({}, {"HIVE_CP_COMMENT_AS_APPROVE": "off"}, {"HIVE_CP_COMMENT_AS_APPROVE": "maybe"}):
        sub = Path(tmp) / f"engine-no-flag-{len(flag)}-{flag.get('HIVE_CP_COMMENT_AS_APPROVE', '')}"
        sub.mkdir()
        kid = child(reported="comment")
        out, check, _ = run(
            bg,
            "enforce",
            kid,
            sub,
            reported="comment",
            env_extra={"HIVE_ENGINE_GATE_COMMENT_POLICY": "engine", **flag},
        )
        assert out is None and check["valid"] is False and check["class"] == "comment_to_approve"
        assert check["comment_policy_ignored"] == "engine" and "verdict_rewrite" not in check
    # dry_run never rewrites
    out, _, _, _ = go("engine-dry", "engine", mode="dry_run")
    assert out == {"verdict": "comment", "head": fx.HEAD}
    # request_changes engine word: the same class family, the safe direction
    out, check, _, _ = go("rc-refuse", None, child_kw={"verdict": "request_changes"})
    assert out is None and check["class"] == "comment_to_request_changes"
    out, check, _, _ = go("rc-engine", "engine", child_kw={"verdict": "request_changes"})
    assert out["verdict"] == "request_changes" and out["reported_verdict"] == "comment"
    # a REAL contradiction (the unsigned child says approve over a signed request_changes) is never policy-accepted
    for policy in ("accept", "engine"):
        sub = Path(tmp) / f"contradiction-{policy}"
        sub.mkdir()
        kid = child(verdict="request_changes", reported="approve")
        out, check, _ = run(
            bg,
            "enforce",
            kid,
            sub,
            reported="approve",
            env_extra={"HIVE_ENGINE_GATE_COMMENT_POLICY": policy, "HIVE_CP_COMMENT_AS_APPROVE": "on"},
        )
        assert out is None and check["class"] == "verdict_disagreement", policy


def scenario_sources(bg, tmp):
    only_hydra = {"HIVE_ENGINE_GATE_ENFORCE_SOURCES": "zeroclaw:hydra/direct"}

    def go(name, kid, claimed_by, env_extra, mode="enforce"):
        sub = Path(tmp) / name
        sub.mkdir()
        return run(bg, mode, kid, sub, claimed_by=claimed_by, env_extra=env_extra)

    # unset: every source enforced, exactly as before the staging
    out, check, _ = go("unset", unsigned_child(), SEAT, {})
    assert out is None and check["enforced"] is True and "exempt" not in check
    # a listed source fails closed: unsigned and invalid both refused
    out, check, _ = go("listed-unsigned", unsigned_child(review_direct=True), WORKER, only_hydra)
    assert out is None and check["enforced"] is True and check["source"] == "zeroclaw:hydra/direct"
    out, check, _ = go("listed-invalid", child(head=OTHER), WORKER, only_hydra)
    assert out is None and check["class"] == "stale_head"
    # a source outside the list is tally-only, typed
    seat_kid = unsigned_child(via="seatreview")
    out, check, stats = go("seat-exempt", seat_kid, SEAT, only_hydra)
    assert out is not None and check["valid"] is False and check["enforced"] is False
    assert check["exempt"] == "unsigned_source_exempt" and check["source"] == "claude-code:studio/seat"
    assert stats["exempt"] == 1 and stats["refused"] == 0 and stats["by_exempt"] == {"unsigned_source_exempt": 1}
    assert stats["unsigned"] == 1 and stats["by_source"] == {"claude-code:studio/seat": {"no_envelope": 1}}
    # same listed host, another REPORTED lane: still enforced. The lane is the worker's own claim, so a ``/direct``
    # scope covers everything the claimant host reviews: a worker cannot leave it by reporting loop, seat or other
    # (lane B, 2026-11-14), nor by adding via / loop_result beside review_direct
    for name, kid in (
        ("lane-loop", unsigned_child(loop_result={"x": 1})),
        ("lane-seat", unsigned_child(via="seatreview")),
        ("lane-other", unsigned_child()),
        ("lane-direct-and-loop", unsigned_child(review_direct=True, loop_result={"x": 1})),
        ("lane-direct-and-seat", unsigned_child(review_direct=True, via="seatreview")),
    ):
        out, check, _ = go(name, kid, WORKER, only_hydra)
        assert out is None and check["enforced"] is True and "exempt" not in check, name
    # a non-direct lane pattern is matched on the reported lane (an explicit opt-in), and another host is still exempt
    out, check, _ = go(
        "seat-pattern", unsigned_child(via="seatreview"), SEAT, {"HIVE_ENGINE_GATE_ENFORCE_SOURCES": "*:*/seat"}
    )
    assert out is None and check["enforced"] is True
    out, check, _ = go(
        "seat-pattern-loop",
        unsigned_child(loop_result={"x": 1}),
        SEAT,
        {"HIVE_ENGINE_GATE_ENFORCE_SOURCES": "*:*/seat"},
    )
    assert out is not None and check["exempt"] == "unsigned_source_exempt" and check["lane"] == "loop"
    out, check, _ = go("other-host", unsigned_child(loop_result={"x": 1}), "urn:agent:zeroclaw:argos:1", only_hydra)
    assert out is not None and check["exempt"] == "unsigned_source_exempt" and check["lane"] == "loop"
    # a signed-but-invalid review from an unlisted source: invalid_source_exempt; a stale one: stale_source_exempt
    out, check, _ = go("bad-exempt", child(head="abc"), "urn:agent:zeroclaw:argos:1", only_hydra)
    assert out is not None and check["exempt"] == "invalid_source_exempt"
    out, check, _ = go("stale-exempt", child(head=OTHER), "urn:agent:zeroclaw:argos:1", only_hydra)
    assert out is not None and check["exempt"] == "stale_source_exempt"
    # a claimant that is not a URN is the unknown source: exempt under a list, enforced when unlisted, and by '*'
    out, check, _ = go("unknown-exempt", unsigned_child(), None, only_hydra)
    assert out is not None and check["source"] == "(unknown):(unknown)/other"
    out, check, _ = go("unknown-star", unsigned_child(), None, {"HIVE_ENGINE_GATE_ENFORCE_SOURCES": "*"})
    assert out is None
    out, check, _ = go("unknown-listed", unsigned_child(), "", {"HIVE_ENGINE_GATE_ENFORCE_SOURCES": "(unknown)"})
    assert out is None
    # a valid review from an exempt source is simply valid
    out, check, _ = go("valid-elsewhere", child(), "urn:agent:zeroclaw:argos:1", only_hydra)
    assert out is not None and check["valid"] is True and "exempt" not in check
    # dry_run enforces and exempts nothing
    out, check, stats = go("dry", unsigned_child(), SEAT, only_hydra, mode="dry_run")
    assert out is not None and check["enforced"] is False and "exempt" not in check and stats["exempt"] == 0


def scenario_malformed_lists_fail_closed(bg, tmp):
    for i, bad in enumerate(("zeroclaw:hy dra/direct", "zeroclaw:*x/direct", "hydra/direct/extra", "ach!lles")):
        sub = Path(tmp) / f"bad-{i}"
        sub.mkdir()
        out, check, _ = run(bg, "enforce", unsigned_child(), sub, env_extra={"HIVE_ENGINE_GATE_ENFORCE_SOURCES": bad})
        assert out is None and check["enforced"] is True, bad  # a typo never exempts a source
        assert "invalid source token" in check["scope_error"]
    sub = Path(tmp) / "bad-class"
    sub.mkdir()
    out, check, _ = run(bg, "enforce", unsigned_child(), sub, env_extra={"HIVE_ENGINE_GATE_ENFORCE_CLASSES": "stale"})
    assert out is None and "unknown class" in check["scope_error"]


def scenario_classes(bg, tmp):
    only_stale = {"HIVE_ENGINE_GATE_ENFORCE_CLASSES": "stale_head"}
    sub = Path(tmp) / "cls-stale"
    sub.mkdir()
    out, check, stats = run(bg, "enforce", child(head=OTHER), sub, env_extra=only_stale)
    assert out is None and check["enforced"] is True and stats["refused"] == 1
    sub = Path(tmp) / "cls-unsigned"
    sub.mkdir()
    out, check, stats = run(bg, "enforce", unsigned_child(), sub, env_extra=only_stale)
    assert (
        out is not None and check["exempt"] == "class_not_enforced" and stats["by_exempt"] == {"class_not_enforced": 1}
    )
    # a comment_to_* under ``engine`` is not rewritten when its class is not enforced
    sub = Path(tmp) / "cls-comment"
    sub.mkdir()
    kid = child(reported="comment")
    out, check, _ = run(
        bg,
        "enforce",
        kid,
        sub,
        reported="comment",
        env_extra={**only_stale, "HIVE_ENGINE_GATE_COMMENT_POLICY": "engine"},
    )
    assert out == {"verdict": "comment", "head": fx.HEAD}


def scenario_tally_invariant(bg, tmp):
    stats_path = Path(tmp) / "inv.json"
    cases = [
        child(),
        child(head=OTHER),
        unsigned_child(),
        child(head="abc"),
        child(reported="comment"),
        child(key=fx.OTHER_KEY),
    ]
    for kid in cases:
        bg.screen(
            {"verdict": kid["reviewer"]["verdict"], "head": fx.HEAD},
            kid,
            delivered_head=fx.HEAD,
            keys=fx.KEYS,
            env={"HIVE_ENGINE_GATE": "dry_run"},
            stats_path=stats_path,
            claimed_by=WORKER,
        )
    s = json.loads(stats_path.read_text())
    assert s["seen"] == 6 and s["seen"] == s["valid"] + s["invalid"] + s["stale"] + s["unsigned"]
    assert (s["valid"], s["stale"], s["unsigned"]) == (1, 1, 1) and s["invalid"] == 3
    assert sum(s["by_class"].values()) == 6 and s["by_class"]["stale_head"] == 1
    assert s["by_source"]["zeroclaw:hydra/direct"]["ok"] == 1 or s["by_source"]["zeroclaw:hydra/other"]["ok"] == 1


SCENARIOS = [
    scenario_stale_head,
    scenario_stale_needs_a_valid_signature,
    scenario_head_invalid_is_not_stale,
    scenario_comment_policy,
    scenario_sources,
    scenario_malformed_lists_fail_closed,
    scenario_classes,
    scenario_tally_invariant,
]


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda f: f.__name__)
def test_scenarios_on_the_real_gate(scenario, tmp_path):
    scenario(bus_gate, tmp_path)


# ---- mutants ------------------------------------------------------------------------------------------------------

SOURCE = Path(bus_gate.__file__).read_text(encoding="utf-8")

MUTANTS = {
    # a differing head is never classified stale
    "stale_never": ("if sha_like:", "if False:"),
    # any differing head (a one-character one included) is stale
    "stale_always": ("if sha_like:", "if True:"),
    # the head is judged before the signature: a forged envelope for another head reads as stale, not bad_signature
    "stale_before_signature": (
        'if answer["valid"] and bind_head and not loose_head:',
        'if bind_head and not loose_head and isinstance(envelope, dict) and envelope.get("head_sha"):',
    ),
    # stale counted as invalid again
    "stale_counts_as_invalid": ('elif answer.get("signed") and answer.get("stale"):', "elif False:"),
    # every disagreement is policy-acceptable
    "policy_accepts_all": ('if disagreement["class"] in POLICY_CLASSES and policy in (', "if policy in ("),
    # the engine word is never applied
    "policy_never_rewrites": ('disagreement["engine"] if policy == "engine" else None', "None"),
    # an unknown policy is read as accept
    "policy_typo_accepts": (
        'return value if value in COMMENT_POLICIES else "refuse"',
        'return value if value in COMMENT_POLICIES else "accept"',
    ),
    # the source list is ignored
    "sources_ignored": ("in_scope = source_in_scope(patterns, kind, host, lane)", "in_scope = True"),
    # everything listed is out of scope and everything else in
    "sources_inverted": (
        "in_scope = source_in_scope(patterns, kind, host, lane)",
        "in_scope = not source_in_scope(patterns, kind, host, lane)",
    ),
    # a listed source is not enforced when unsigned (fails open)
    "listed_fails_open": (
        'answer["enforced"] = current == "enforce" and in_scope and class_enforced',
        'answer["enforced"] = current == "enforce" and in_scope and class_enforced and answer["signed"]',
    ),
    # a malformed list exempts everything instead of enforcing everything
    "malformed_exempts": (
        'return None, f"invalid source token {token[:60]!r}"',
        'return [("-", "-", "-")], f"invalid source token {token[:60]!r}"',
    ),
    # the exempt reason is not typed
    "exempt_untyped": ('return "unsigned_source_exempt"', 'return "exempt"'),
    # the lane is not part of the source
    "lane_dropped": ('lane = lane or "*"', 'lane = "*"'),
    # classes ignored
    "classes_ignored": (
        '        or answer["class"] in classes\n',
        "        or True\n",
    ),
    # an unknown class name is silently dropped instead of failing closed
    "unknown_class_dropped": (
        'return None, f"unknown class {unknown[0][:40]!r}"',
        'return frozenset(t for t in tokens if t in KNOWN_CLASSES), ""',
    ),
    # the claimant is never parsed: every source is unknown
    "source_never_parsed": ('and parts[0] == "urn"', "and False"),
    # the by_source table is not written
    "no_by_source": ("if source:", "if False:"),
}


def _load_mutant(old: str, new: str) -> types.ModuleType:
    assert SOURCE.count(old) == 1, f"mutation anchor must match exactly once: {old[:60]!r}"
    module = types.ModuleType("bus_gate_mutant")
    module.__file__ = bus_gate.__file__
    exec(compile(SOURCE.replace(old, new), "bus_gate_mutant.py", "exec"), module.__dict__)  # noqa: S102
    return module


@pytest.mark.parametrize("name", sorted(MUTANTS))
def test_mutants_are_killed(name, tmp_path):
    mutant = _load_mutant(*MUTANTS[name])
    survived = []
    for i, scenario in enumerate(SCENARIOS):
        sub = tmp_path / f"{i}"
        sub.mkdir()
        try:
            scenario(mutant, sub)
        except (AssertionError, KeyError, TypeError):
            continue
        survived.append(scenario.__name__)
    assert len(survived) < len(SCENARIOS), f"mutant {name} survived every scenario"


def test_the_unmutated_module_passes_every_scenario(tmp_path):
    # guards the mutant test itself: the loader must produce a gate that passes when nothing is changed
    clean = _load_mutant("UNKNOWN_SOURCE = ", "UNKNOWN_SOURCE = ")
    for i, scenario in enumerate(SCENARIOS):
        sub = tmp_path / f"{i}"
        sub.mkdir()
        scenario(clean, sub)


# ---- parsing ------------------------------------------------------------------------------------------------------


def test_source_parsing_and_matching():
    assert bus_gate.source_of("urn:agent:zeroclaw:pool-pegasus:abc-def") == ("zeroclaw", "pool-pegasus")
    for bad in (None, "", "zeroclaw:hydra", "urn:agent:zeroclaw", "urn:agent::hydra:x"):
        assert bus_gate.source_of(bad) == ("(unknown)", "(unknown)")
    # review_direct wins: adding via / loop_result beside it does not change the lane
    assert bus_gate.lane_of({"via": "seatreview", "review_direct": True}) == "direct"
    assert bus_gate.lane_of({"loop_result": {"a": 1}, "review_direct": True}) == "direct"
    assert bus_gate.lane_of({"via": "seatreview"}) == "seat"
    assert bus_gate.lane_of({"loop_result": {"a": 1}}) == "loop"
    assert bus_gate.lane_of({"review_direct": True}) == "direct"
    assert bus_gate.lane_of({}) == "other" and bus_gate.lane_of(None) == "other"
    pats, err = bus_gate.parse_enforce_sources("hydra, zeroclaw:ultra/direct ; */seat")
    assert err == "" and pats == [("*", "hydra", "*"), ("zeroclaw", "ultra", "direct"), ("*", "*", "seat")]
    assert bus_gate.source_in_scope(pats, "zeroclaw", "hydra", "loop")
    assert bus_gate.source_in_scope(pats, "zeroclaw", "ultra", "direct")
    # a ``/direct`` pattern covers the whole claimant host (the lane is worker-reported); ``/seat`` is matched on the lane
    assert bus_gate.source_in_scope(pats, "zeroclaw", "ultra", "loop")
    assert bus_gate.source_in_scope(pats, "zeroclaw", "ultra", "seat")
    assert not bus_gate.source_in_scope(pats, "zeroclaw", "argos", "loop")
    assert not bus_gate.source_in_scope(pats, "claude-code", "ultra", "loop")  # kind is part of the match
    assert not bus_gate.source_in_scope(pats, "zeroclaw", "argos", "direct")
    assert bus_gate.source_in_scope(pats, "claude-code", "studio", "seat")
    assert bus_gate.parse_enforce_sources("") == (None, "")
    assert bus_gate.parse_enforce_sources("achilles,*") == (None, "")
    assert bus_gate.parse_enforce_classes("stale_head,no_envelope") == (frozenset({"stale_head", "no_envelope"}), "")
    assert bus_gate.parse_enforce_classes("")[0] is None and bus_gate.parse_enforce_classes("*")[0] is None


# ---- decision log and report ----------------------------------------------------------------------------------------


def test_decision_log_and_dedupe(tmp_path):
    stats = tmp_path / "engine-gate.json"
    env = {"HIVE_ENGINE_GATE": "dry_run"}
    for cid, kid in (("c1", child()), ("c1", child(head=OTHER)), ("c2", unsigned_child()), ("c3", child(head=OTHER))):
        bus_gate.screen(
            {"verdict": "approve", "head": fx.HEAD},
            kid,
            delivered_head=fx.HEAD,
            keys=fx.KEYS,
            env=env,
            stats_path=stats,
            claimed_by=WORKER,
            child_id=cid,
        )
    log = tmp_path / "engine-gate-decisions.jsonl"
    assert bus_gate.decisions_path(stats_path=stats, env={}) == log
    lines = [json.loads(x) for x in log.read_text().splitlines()]
    assert len(lines) == 4 and lines[0]["claimed_by"] == WORKER and lines[0]["child"] == "c1"
    assert "review_envelope" not in json.dumps(lines)  # no envelope bodies
    rows = gate_report.load_decisions(log)
    assert sorted(r["child"] for r in rows) == ["c1", "c2", "c3"]  # a re-reconciled child counts once, newest wins
    assert next(r for r in rows if r["child"] == "c1")["class"] == "stale_head"
    assert gate_report.load_decisions(log, since=lines[-1]["ts"] + 1) == []
    off = {"HIVE_ENGINE_GATE_LOG": "off"}
    assert bus_gate.decisions_path(stats_path=stats, env=off) is None
    (tmp_path / "x").mkdir()
    bus_gate.screen(
        {"verdict": "approve"},
        child(),
        delivered_head=fx.HEAD,
        keys=fx.KEYS,
        env={**env, **off},
        stats_path=tmp_path / "x" / "s.json",
    )
    assert not list((tmp_path / "x").glob("*.jsonl"))
    # garbage lines never raise
    log.write_text(log.read_text() + "not json\n[1]\n{}\n")
    assert len(gate_report.load_decisions(log)) == 3


def _rows(spec):
    """``{(source, class): n}`` as report rows."""
    out = []
    for (label, cls), n in spec.items():
        kind, host, lane = gate_report._split_source(label)
        out.append({"class": cls, "kind": kind, "host": host, "lane": lane, "n": n})
    return out


FLEET = {
    ("zeroclaw:achilles/direct", "ok"): 30,
    ("zeroclaw:achilles/direct", "stale_head"): 10,
    ("zeroclaw:achilles/direct", "comment_to_approve"): 10,
    ("zeroclaw:ultra/direct", "ok"): 18,
    ("zeroclaw:ultra/direct", "no_envelope"): 8,
    ("zeroclaw:ultra/direct", "stale_head"): 4,
    ("zeroclaw:typhon/direct", "ok"): 40,
    ("zeroclaw:typhon/direct", "family"): 1,
    ("zeroclaw:hydra/direct", "ok"): 12,
    ("claude-code:studio/seat", "no_envelope"): 50,
    ("zeroclaw:cerberus/loop", "no_envelope"): 30,
    ("zeroclaw:achilles/loop", "no_envelope"): 8,
}


def test_projection_per_scope():
    rows = _rows(FLEET)
    total = sum(FLEET.values())
    everything = gate_report.project(rows, comment_policy="refuse")
    refused = 10 + 10 + 8 + 4 + 1 + 50 + 30 + 8
    assert everything["reviews_total"] == total and everything["refused"] == refused
    assert everything["refused_pct"] == round(100 * refused / total, 1)
    # stale-only enforcement refuses just the stale rows, and none of it is excess
    stale = gate_report.project(rows, classes="stale_head")
    assert stale["refused"] == 14 and stale["stale"] == 14 and stale["excess"] == 0 and stale["excess_pct"] == 0.0
    # the signing hosts' direct lane, comment accepted: unsigned ultra + the typhon family refusal remain
    direct = ",".join(f"zeroclaw:{h}/direct" for h in ("achilles", "typhon", "hydra", "ultra"))
    scope = gate_report.project(rows, sources=direct, comment_policy="accept")
    # a ``/direct`` scope covers the claimant host whatever lane it reports: achilles' 8 unsigned loop-lane reviews are in
    assert scope["reviews_in_scope"] == 141 and scope["refused"] == 14 + 8 + 1 + 8
    assert scope["stale"] == 14 and scope["excess"] == 17 and scope["excess_pct"] == round(100 * 17 / 141, 1)
    assert scope["by_class"] == {"stale_head": 14, "no_envelope": 16, "family": 1}
    # the comment policy changes the refusal, nothing else
    refuse = gate_report.project(rows, sources=direct, comment_policy="refuse")
    assert refuse["excess"] == scope["excess"] + 10
    # stage table is the documented env, verbatim
    plan = {s["name"]: s["env"] for s in gate_report.stages()}
    assert plan["stage1_stale_typed"] == {
        "HIVE_ENGINE_GATE": "enforce",
        "HIVE_ENGINE_GATE_ENFORCE_CLASSES": "stale_head",
    }
    assert plan["stage2_signing_hosts"]["HIVE_ENGINE_GATE_ENFORCE_SOURCES"] == direct
    assert plan["stage2_signing_hosts"]["HIVE_ENGINE_GATE_COMMENT_POLICY"] == "accept"
    assert plan["stage3_plus_seats"]["HIVE_ENGINE_GATE_ENFORCE_SOURCES"] == direct + ",*:*/seat"
    assert plan["stage4_all"] == {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_GATE_COMMENT_POLICY": "accept"}


def test_report_gate_and_render():
    rep = gate_report.report(_rows(FLEET))
    by = {s["name"]: s for s in rep["stages"]}
    assert by["stage1_stale_typed"]["advance"] is True  # no excess at all
    assert by["stage2_signing_hosts"]["advance"] is False  # 17 of 141 excess is above 2%
    assert by["stage3_plus_seats"]["advance"] is False and by["stage4_all"]["advance"] is False
    thin = gate_report.report(_rows({("zeroclaw:hydra/direct", "ok"): 5}))
    assert all(not s["advance"] for s in thin["stages"] if s["reviews_in_scope"] < 20)  # no evidence is never a pass
    ghost = gate_report.report(_rows(FLEET), extra_scopes=[("typo", "zeroclaw:achiles/direct", None)])
    assert ghost["stages"][-1]["unmatched"] == ["zeroclaw:achiles/direct"]
    text = gate_report.render(rep)
    assert "stage2_signing_hosts" in text and "HOLD" in text and "ADVANCE" in text
    json.dumps(rep)  # machine-readable


def test_report_from_the_old_and_new_tally_and_from_jobs():
    old = {
        "seen": 1217,
        "by_reason": {
            "ok": 635,
            "no_envelope": 408,
            "envelope head_sha does not match the delivered head": 148,
            "envelope verdict 'approve' differs from the reported verdict 'comment'": 14,
            "envelope verdict 'request_changes' differs from the reported verdict '": 10,
            "reviewer family 'meta' is the author family or unknown": 2,
        },
    }
    rows, notes = gate_report.rows_from_stats(old)
    assert sum(r["n"] for r in rows) == 1217 and any("old tally" in n for n in notes)
    everything = gate_report.project(rows, comment_policy="refuse")
    assert everything["refused"] == 582 and everything["refused_pct"] == 47.8  # the operator's 48%
    after = gate_report.project(rows, comment_policy="accept")
    assert after["refused"] == 582 - 24 and after["stale"] == 148
    new = {"by_source": {"zeroclaw:hydra/direct": {"ok": 3, "no_envelope": 1}, "bad": "x"}}
    rows, _ = gate_report.rows_from_stats(new)
    assert sum(r["n"] for r in rows) == 4
    jobs = [
        {
            "status": "done",
            "kind": "review:x",
            "parent_job_id": "p",
            "id": "a",
            "claimed_by": WORKER,
            "result": child(),
        },
        {
            "status": "done",
            "kind": "review:x",
            "parent_job_id": "p",
            "id": "b",
            "claimed_by": SEAT,
            "result": {"via": "seatreview"},
        },
        {
            "status": "done",
            "kind": "review:x",
            "parent_job_id": "p",
            "id": "c",
            "claimed_by": WORKER,
            "result": child(reported="comment"),
        },
        {"status": "failed", "kind": "review:x", "parent_job_id": "p", "claimed_by": WORKER, "result": {}},
        {"status": "done", "kind": "fix:x", "parent_job_id": "p", "claimed_by": WORKER, "result": {}},
    ]
    rows, notes = gate_report.rows_from_jobs(jobs)
    assert [r["class"] for r in rows] == ["signed_unverified", "no_envelope", "comment_to_approve"]
    assert any("not verified" in n for n in notes)


def test_gate_report_cli(tmp_path, capsys):
    from hive.engine.__main__ import main

    stats = tmp_path / "engine-gate.json"
    for i in range(25):
        bus_gate.screen(
            {"verdict": "approve", "head": fx.HEAD},
            child() if i % 5 else child(head=OTHER),
            delivered_head=fx.HEAD,
            keys=fx.KEYS,
            env={"HIVE_ENGINE_GATE": "dry_run"},
            stats_path=stats,
            claimed_by="urn:agent:zeroclaw:achilles:x",
            child_id=f"c{i}",
        )
    assert main(["gate-report", "--stats", str(stats), "--json"]) == 0
    rep = json.loads(capsys.readouterr().out)
    stage2 = next(s for s in rep["stages"] if s["name"] == "stage2_signing_hosts")
    assert (
        stage2["reviews_in_scope"] == 25
        and stage2["stale"] == 5
        and stage2["excess"] == 0
        and stage2["advance"] is True
    )
    assert main(["gate-report", "--stats", str(stats)]) == 0
    assert "stage2_signing_hosts" in capsys.readouterr().out
    assert main(["gate-report", "--stats", str(tmp_path / "missing.json")]) == 2


# ---- the submitter signing path -----------------------------------------------------------------------------------


def test_a_seat_signs_and_the_bus_verifies(tmp_path):
    key = b"s" * 32
    keys_dir = tmp_path / "bus-keys"
    keys_dir.mkdir()
    (keys_dir / "seat-agy.key").write_bytes(key)
    (keys_dir / "seat-agy.key").chmod(0o600)
    envelope = bus_sign.sign_review(
        job_id="j1",
        repo="graeae-hive",
        source="seat-agy",
        key=key,
        head_sha=fx.HEAD,
        verdict="approve",
        model="gemini-3.8-flash",
    )
    assert envelope["host"] == "seat-agy" and envelope["review_result"]["command"] == "submitter-review"
    kid = {
        "reviewer": {"verdict": "approve", "model": "gemini-3.8-flash"},
        "review_envelope": envelope,
        "via": "seatreview",
    }
    env = {
        "HIVE_ENGINE_GATE": "enforce",
        "HIVE_ENGINE_KEYS_DIR": str(keys_dir),
        "HIVE_ENGINE_GATE_ENFORCE_SOURCES": "claude-code:studio/seat",
    }
    out = bus_gate.screen(
        {"verdict": "approve", "head": fx.HEAD},
        kid,
        delivered_head=fx.HEAD,
        env=env,
        stats_path=tmp_path / "s.json",
        claimed_by=SEAT,
        author_family="deepseek",
        family_of=fx.bus_family_of,
    )
    assert out is not None and kid[bus_gate.CHECK_FIELD]["valid"] is True
    assert (
        kid[bus_gate.CHECK_FIELD]["source"] == "claude-code:studio/seat"
        and kid[bus_gate.CHECK_FIELD]["host"] == "seat-agy"
    )
    # the same families / head / disagreement rules apply as for an engine host
    for edit, klass in (
        (lambda e: e.__setitem__("head_sha", OTHER), "bad_signature"),  # edited after signing
        (lambda e: e["sections"]["verdict"].__setitem__("verdict", "request_changes"), "bad_signature"),
    ):
        forged = json.loads(json.dumps(envelope))
        edit(forged)
        kid2 = {
            "reviewer": {"verdict": "approve", "model": "gemini-3.8-flash"},
            "review_envelope": forged,
            "via": "seatreview",
        }
        assert (
            bus_gate.screen(
                {"verdict": "approve"},
                kid2,
                delivered_head=fx.HEAD,
                env=env,
                stats_path=tmp_path / "s.json",
                claimed_by=SEAT,
            )
            is None
        )
        assert kid2[bus_gate.CHECK_FIELD]["class"] == klass
    stale = bus_sign.sign_review(
        job_id="j1", repo="r", source="seat-agy", key=key, head_sha=OTHER, verdict="approve", model="gemini-3.8-flash"
    )
    kid3 = {
        "reviewer": {"verdict": "approve", "model": "gemini-3.8-flash"},
        "review_envelope": stale,
        "via": "seatreview",
    }
    assert (
        bus_gate.screen(
            {"verdict": "approve"},
            kid3,
            delivered_head=fx.HEAD,
            env=env,
            stats_path=tmp_path / "s.json",
            claimed_by=SEAT,
        )
        is None
    )
    assert kid3[bus_gate.CHECK_FIELD]["stale"] is True


def test_sign_review_refuses_half_filled_envelopes_and_odd_sources(tmp_path):
    key = b"k" * 32
    good = {
        "job_id": "j",
        "repo": "r",
        "source": "seat-x",
        "key": key,
        "head_sha": fx.HEAD,
        "verdict": "approve",
        "model": "m",
    }
    assert bus_sign.sign_review(**good)["review_result"]["hmac"]
    for field, value in (
        ("head_sha", " "),
        ("verdict", ""),
        ("model", None),
        ("source", "../etc/passwd"),
        ("source", ".hidden"),
        ("source", ""),
    ):
        with pytest.raises(env_mod.EnvelopeError):
            bus_sign.sign_review(**{**good, field: value})
    env = {"HIVE_ENGINE_SOURCE_KEYS_DIR": str(tmp_path)}
    path, key_id = bus_sign.ensure_source_key("seat-x", env)
    assert path == tmp_path / "seat-x.key" and len(key_id) == 16
    assert bus_sign.load_source_key("seat-x", env) == path.read_bytes()
    assert bus_sign.ensure_source_key("seat-x", env) == (path, key_id)  # never overwritten
    with pytest.raises(env_mod.EnvelopeError):
        bus_sign.source_key_path("a/b", env)


def test_sign_review_cli(tmp_path, capsys):
    from hive.engine.__main__ import main

    env_dir = tmp_path / "k"
    env_dir.mkdir()
    keyfile = env_dir / "seat-agy.key"
    keyfile.write_bytes(b"c" * 32)
    keyfile.chmod(0o600)
    argv = [
        "sign-review", "--source", "seat-agy", "--key", str(keyfile), "--job-id", "j", "--repo", "r",
        "--head", fx.HEAD, "--verdict", "approve", "--model", "gemini-3.8-flash",
    ]  # fmt: skip
    assert main(argv) == 0
    envelope = json.loads(capsys.readouterr().out)
    env_mod.validate(envelope, b"c" * 32, expect_head=fx.HEAD)
