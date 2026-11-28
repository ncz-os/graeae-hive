"""NG-GH-07 (2026-11-12, T1 security): the review queue's verdict guard must reject placeholder reviewer
names and must not bind heads on 1-6 character sha prefixes.

Two holes lived in the queue's pure rules even though every other reader
(``hive.review_verdict.named_model``, ``hive.review_record._named``,
``hive.engine.envelope.same_head`` with its 7-char floor) already closed them:

* ``has_structured_verdict`` only required a non-empty ``reviewers[].model``
  string, so ``'(failed)'`` and ``'unknown'`` both answered "yes, there is a
  structured verdict" -- turning a failed or anonymous reviewer into proof that
  a review happened;
* ``same_head`` accepted ANY prefix length, so ``same_head('a', '<40-hex sha
  starting with a>')`` was True and ``Verdict.is_approve_of`` /
  ``_structured_approve_for_head`` / ``_approval_covers_head`` all let one
  character cover a delivery.

Acceptance (task): placeholder models make ``has_structured_verdict`` False;
``same_head`` matches only equal shas or prefixes of 7+ chars; the head-keyed
approval helpers and the cp ``Verdict`` follow; ``reviewer_failure_kind``
(deploy/hive_worker.py) still classifies a placeholder-only payload as a
failure kind, never None.
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import pytest  # noqa: E402

from hive.cp.reviewer import verdicts_from_evidence  # noqa: E402
from hive.review_queue import (  # noqa: E402
    _structured_approve_for_head,
    has_structured_verdict,
    same_head,
)

#: A full 40-hex delivery head for prefix tests.
HEAD = "a" * 40

PLACEHOLDER_MODELS = ("", "(failed)", "unknown", "none", "auto", "reviewer")


def _entry(model: str) -> dict:
    return {"model": model, "verdict": "approve"}


# ---------------------------------------------------------------------------
# has_structured_verdict: placeholder models are never a structured verdict.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_has_structured_verdict_placeholder_model_is_false(model: str):
    assert has_structured_verdict({"reviewers": [_entry(model)]}) is False


@pytest.mark.parametrize("model", ["(failed)", "unknown", "NONE", "Auto", "reviewer"])
def test_has_structured_verdict_placeholder_model_id_is_false(model: str):
    assert has_structured_verdict({"reviewers": [{"model_id": model, "verdict": "approve"}]}) is False


def test_has_structured_verdict_named_model_still_true():
    assert has_structured_verdict({"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]}) is True


def test_has_structured_verdict_all_placeholder_is_false_even_with_named_verdict_word():
    assert (
        has_structured_verdict(
            {
                "verdict": "approve",
                "reviewers": [{"model": "(failed)"}, {"model": "unknown"}, {"model": "auto"}],
            }
        )
        is False
    )


# ---------------------------------------------------------------------------
# same_head: equal shas and 7+ char prefixes only; 1-6 char prefixes never match.
# ---------------------------------------------------------------------------


def test_same_head_equal_full_shas_match():
    assert same_head(HEAD, HEAD) is True
    assert same_head(HEAD.upper(), HEAD) is True


@pytest.mark.parametrize("k", range(1, 7))
def test_same_head_short_prefix_k_below_7_is_false(k: int):
    assert same_head("a" * k, HEAD) is False
    # symmetric in either direction
    assert same_head(HEAD, "a" * k) is False


@pytest.mark.parametrize("k", range(7, 13))
def test_same_head_prefix_k_at_least_7_is_true(k: int):
    assert same_head("a" * k, HEAD) is True
    assert same_head(HEAD, "a" * k) is True


def test_same_head_short_prefix_of_different_sha_is_false():
    other = "b" * 39 + "c"
    assert same_head("a", other) is False
    assert same_head("aaaaaaa", other) is False


def test_same_head_empty_or_blank_is_false():
    assert same_head("", HEAD) is False
    assert same_head(None, HEAD) is False
    assert same_head("  ", HEAD) is False
    assert same_head(HEAD, "") is False


# ---------------------------------------------------------------------------
# _structured_approve_for_head follows the prefix floor.
# ---------------------------------------------------------------------------


def _approve_block(reviewed_head: str) -> dict:
    return {
        "head_sha": reviewed_head,
        "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}],
    }


@pytest.mark.parametrize("k", range(1, 7))
def test_structured_approve_for_head_short_prefix_k_below_7_is_false(k: int):
    result = _approve_block("a" * k)
    assert _structured_approve_for_head(result, HEAD) is False


def test_structured_approve_for_head_7char_prefix_is_true():
    result = _approve_block("a" * 7)
    assert _structured_approve_for_head(result, HEAD) is True


def test_structured_approve_for_head_exact_head_is_true():
    result = _approve_block(HEAD)
    assert _structured_approve_for_head(result, HEAD) is True


def test_structured_approve_for_head_different_head_is_false():
    result = _approve_block("b" * 40)
    assert _structured_approve_for_head(result, HEAD) is False


# ---------------------------------------------------------------------------
# cp Verdict.is_approve_of follows the prefix floor (head_sha from the block).
# ---------------------------------------------------------------------------


def test_verdict_is_approve_of_short_head_prefix_is_false():
    verdicts = verdicts_from_evidence(_approve_block("a"))
    assert verdicts, "a named-model approve with a block head should yield a verdict"
    assert verdicts[0].is_approve_of(HEAD) is False


def test_verdict_is_approve_of_7char_prefix_is_true():
    verdicts = verdicts_from_evidence(_approve_block("a" * 7))
    assert verdicts, "a named-model approve with a 7-char block head should yield a verdict"
    assert verdicts[0].is_approve_of(HEAD) is True


def test_verdict_is_approve_of_exact_head_is_true():
    verdicts = verdicts_from_evidence(_approve_block(HEAD))
    assert verdicts, "a named-model approve with the exact head should yield a verdict"
    assert verdicts[0].is_approve_of(HEAD) is True


def test_verdict_is_approve_of_entry_level_short_head_is_false():
    entry = {"model": "deepseek-flash", "verdict": "approve", "head_sha": "a"}
    verdicts = verdicts_from_evidence({"reviewers": [entry]})
    assert verdicts, "entry-level verdict should be produced"
    assert verdicts[0].head_sha == "a"
    assert verdicts[0].is_approve_of(HEAD) is False


def test_verdict_is_approve_of_entry_level_7char_head_is_true():
    entry = {"model": "deepseek-flash", "verdict": "approve", "head_sha": "a" * 7}
    verdicts = verdicts_from_evidence({"reviewers": [entry]})
    assert verdicts, "entry-level verdict should be produced"
    assert verdicts[0].head_sha == "a" * 7
    assert verdicts[0].is_approve_of(HEAD) is True


# ---------------------------------------------------------------------------
# verdicts_from_evidence drops placeholder-only payload verdicts.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_verdicts_from_evidence_placeholder_model_yields_no_verdict(model: str):
    assert verdicts_from_evidence({"reviewers": [_entry(model)]}) == []


# ---------------------------------------------------------------------------
# reviewer_failure_kind still classifies a placeholder-only payload (never None).
# ---------------------------------------------------------------------------


def _import_hive_worker():
    """Load ``deploy/hive_worker.py`` (cached) without shadowing the real ``hive`` package.

    The deploy worker imports fleet-local sibling modules (``hive_budget``,
    ``provenance`` ...) from the build host's fleet dir (``/opt/graeae``) and,
    under pytest, the workspace root is on ``sys.path`` before the deploy
    directory, so ``import hive_worker`` would bind the ``hive`` package.
    Load the file directly as ``deploy_hive_worker`` with the deploy dir and
    the fleet dir prepended. The loaded module is cached in ``sys.modules``.
    """
    import importlib.util

    module_name = "deploy_hive_worker"
    if module_name in sys.modules and hasattr(sys.modules[module_name], "reviewer_failure_kind"):
        return sys.modules[module_name]

    deploy_dir = str(REPO_ROOT / "deploy")
    fleet_dir = "/opt/graeae"
    old_path = list(sys.path)
    saved = {m: sys.modules.get(m) for m in ("hive", "provenance", "hive_budget", "hive_strip_msg")}
    sys.path.insert(0, deploy_dir)
    sys.path.insert(1, fleet_dir)
    try:
        # Avoid binding the workspace ``hive`` package for this exec only.
        sys.modules.pop("hive", None)
        spec = importlib.util.spec_from_file_location(module_name, REPO_ROOT / "deploy" / "hive_worker.py")
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path[:] = old_path
        for name, mod in saved.items():
            if mod is not None:
                sys.modules[name] = mod


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_reviewer_failure_kind_placeholder_only_payload_is_failure_kind(model: str):
    hive_worker = _import_hive_worker()
    payload = {"reviewers": [_entry(model)], "verdict": "approve"}
    kind = hive_worker.reviewer_failure_kind(payload)
    assert kind is not None
    assert isinstance(kind, str) and kind
