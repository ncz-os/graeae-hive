"""One normalization for the verdict word everywhere in the bus gate (Opus review notes, lane B 2026-11-13).

``_verdict_disagreement`` folds ``-`` to ``_`` but the NON_APPROVE_WORDS membership did not, so a signed
``request-changes`` for another head was head-bound and refused where it used to pass; and the empty-delivered-head
refusal fired only for the exact word ``approve``, so a signed ``approved`` / ``lgtm`` / ``''`` with a head hook and no
delivered head passed unbound.  Both now use the same normalized word, and every word that is not a known non-approve
word is treated as an approve.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import engine_acceptance_fixtures as fx  # noqa: E402

from hive.engine import bus_gate  # noqa: E402

OTHER = "d" * 40


def run(word, claimed=None, **kw):
    child = fx.child_result(fx.mint_review_envelope(verdict=word, head=OTHER))
    return bus_gate.check(child, keys=fx.KEYS, verdict={"verdict": claimed or word}, **kw)


def test_hyphenated_non_approve_word_is_not_head_bound():
    answer = run("request-changes", claimed="request_changes", delivered_head=fx.HEAD)
    assert answer["valid"] is True and answer["head_bound"] is False


def test_underscored_non_approve_word_is_not_head_bound():
    answer = run("request_changes", delivered_head=fx.HEAD)
    assert answer["valid"] is True and answer["head_bound"] is False


def test_approve_like_words_without_a_delivered_head_are_refused_when_a_hook_is_given():
    for word in ("approve", "approved", "lgtm", " Approve "):
        answer = run(word, delivered_head=None, head_matches=lambda envelope_head, delivered: True)
        assert answer["valid"] is False, word
        assert "delivered head" in answer["reason"], word


def test_non_approve_word_without_a_delivered_head_is_not_refused():
    answer = run("comment", delivered_head=None, head_matches=lambda envelope_head, delivered: True)
    assert answer["valid"] is True
