"""The bus review reconcile screens every child through hive.engine.bus_gate (REVIEW-ENGINE phase 2/3).

Default off: with ``HIVE_ENGINE_GATE`` unset the reconcile is unchanged. The hook sits between
``child_verdict`` and the "no usable verdict" branch, so ``enforce`` turns an unsigned or invalid
envelope into exactly that branch.
"""

from __future__ import annotations

import ast
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive import review_queue  # noqa: E402
from hive.engine import bus_gate  # noqa: E402
from hive.engine import envelope as env_mod  # noqa: E402

SOURCE = (ROOT / "hive" / "bus" / "domain" / "review_dispatch.py").read_text(encoding="utf-8")


def _reconcile() -> ast.AsyncFunctionDef:
    tree = ast.parse(SOURCE)
    return next(
        n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "reconcile_review_parent"
    )


def _calls(fn, attr: str) -> list[int]:
    return [
        n.lineno
        for n in ast.walk(fn)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == attr
    ]


def test_the_reconcile_screens_once_before_the_no_verdict_branch():
    fn = _reconcile()
    screens = _calls(fn, "screen")
    assert len(screens) == 1, screens
    child_verdicts = [
        n.lineno for n in ast.walk(fn) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "child_verdict"
    ]
    assert len(child_verdicts) == 1 and child_verdicts[0] < screens[0]
    # the first `if verdict is None` test comes after the screen
    none_tests = [
        n.lineno
        for n in ast.walk(fn)
        if isinstance(n, ast.If)
        and isinstance(n.test, ast.Compare)
        and getattr(n.test.left, "id", "") == "verdict"
        and any(isinstance(c, ast.Constant) and c.value is None for c in n.test.comparators)
    ]
    assert none_tests and min(none_tests) > screens[0]
    assert "from hive.engine import bus_gate as engine_gate" in SOURCE
    # the check is kept on the PARENT row (the reconcile persists the parent, never the child)
    assert "result[engine_gate.CHECK_FIELD] = child_result[engine_gate.CHECK_FIELD]" in SOURCE


def test_family_of_mapping_matches_the_hook():
    # the hook wraps review_queue.family_of so an unknown model answers None (the gate then refuses it)
    wrap = lambda name: None if review_queue.family_of(name).startswith("model:") else review_queue.family_of(name)  # noqa: E731
    assert wrap("deepseek-flash") == "deepseek"
    assert wrap("muse-spark-1.3-contributor") == "meta"
    assert wrap("nonsense-model-xyz") is None


def test_enforce_refuses_a_same_family_reviewer_with_the_real_family_table(tmp_path):
    key = b"g" * 32
    env = env_mod.new_envelope(job_id="j", repo="r", host="hydra", command="review", key_id=env_mod.key_id_for(key))
    env["head_sha"] = "a" * 40
    env_mod.set_section(env, "verdict", {"verdict": "approve", "model": "deepseek-flash"})
    env_mod.set_outcome(env, "done")
    env_mod.attach_hmac(env, key)
    child = {"reviewer": {"verdict": "approve", "model": "deepseek-flash"}, "review_envelope": env}
    wrap = lambda name: None if review_queue.family_of(name).startswith("model:") else review_queue.family_of(name)  # noqa: E731
    gate_env = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_GATE_STATS": str(tmp_path / "s.json")}
    verdict = {"verdict": "approve", "head": "a" * 40}
    assert (
        bus_gate.screen(
            verdict,
            child,
            delivered_head="a" * 40,
            author_family="deepseek",
            family_of=wrap,
            keys={"hydra": key},
            env=gate_env,
        )
        is None
    )
    assert child[bus_gate.CHECK_FIELD]["family_ok"] is False
    assert (
        bus_gate.screen(
            verdict,
            child,
            delivered_head="a" * 40,
            author_family="minimax",
            family_of=wrap,
            keys={"hydra": key},
            env=gate_env,
        )
        == verdict
    )
    # off: byte-for-byte the old behaviour, nothing recorded
    plain = {"reviewer": {"verdict": "approve", "model": "x"}}
    assert (
        bus_gate.screen(verdict, plain, delivered_head="a" * 40, keys={}, env={}) == verdict
        and bus_gate.CHECK_FIELD not in plain
    )


def test_the_gate_binds_to_the_judged_head_not_the_stale_parent_head():
    """First dry_run tally (2026-11-12): 5 of 12 signed envelopes read as head mismatches because the hook compared
    against result.head_sha while the reconcile judged the row at the moved branch tip."""
    fn = _reconcile()
    screens = _calls(fn, "screen")
    assert len(screens) == 1
    # judged_head_of_row is awaited exactly once, before the screen, and the screen binds to judged_head
    awaited = [
        n.lineno
        for n in ast.walk(fn)
        if isinstance(n, ast.Await)
        and isinstance(n.value, ast.Call)
        and getattr(n.value.func, "id", "") == "judged_head_of_row"
    ]
    assert len(awaited) == 1 and awaited[0] < screens[0], (awaited, screens)
    screen_call = next(n for n in ast.walk(fn) if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "screen")
    delivered = next(k for k in screen_call.keywords if k.arg == "delivered_head")
    assert isinstance(delivered.value, ast.Name) and delivered.value.id == "judged_head"
    assert 'delivered_head = judged_head or result.get("head_sha")' in SOURCE
