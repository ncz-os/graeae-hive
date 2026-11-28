"""Batched unmerged check: one ls-remote per repo per tick (2026-11-12).

Live cost: ``_delivered_unmerged_sync`` spent up to 40 keys a tick and for EACH ran
``current(repo, target)`` + ``current(repo, branch)`` + ``is_ancestor(...)`` -- three ssh round
trips re-reading the same target tip for every branch of a lane. One ``git ls-remote --heads``
returns every branch tip, and ancestry of two fixed shas never changes.

* 20 branches of one repo/target cost 1 ``heads()`` call plus at most 20 ``is_ancestor`` calls
  on the first tick, and 0 git calls on a second tick where no tip moved;
* ``SshMergePort.heads(repo)`` reads every tip with one ls-remote; the sync reads tips from a
  per-tick heads map and caches ``is_ancestor`` by ``(repo, branch_sha, target_sha)``;
* a ``heads()`` failure falls back to the per-branch reads with identical verdicts;
  ``PortUnavailable`` still ends the pass.
"""

from __future__ import annotations

import pytest

from hive.cp import live_mergetrain, runner

TARGET = "a" * 40


def _tips(n=20):
    tips = {"main": TARGET}
    for i in range(n):
        tips[f"b{i:02d}"] = TARGET if i == 0 else f"b{i:02d}".ljust(40, "0")[:40].replace("b", "b", 1)
    # distinct non-target shas for every other branch (``b00`` sits exactly on the target tip: merged)
    for i in range(1, n):
        tips[f"b{i:02d}"] = f"{i:038d}ab"[:40]
    return tips


class _CountingPort:
    """Fake batched port counting every git call."""

    def __init__(self, tips, *, fail_heads=False):
        self.tips = dict(tips)
        self.fail_heads = fail_heads
        self.heads_calls = 0
        self.current_calls = 0
        self.ancestor_calls = 0

    def heads(self, repo):
        self.heads_calls += 1
        if self.fail_heads:
            raise live_mergetrain.MergeConflict("no advertisement")
        assert repo == "demo"
        return dict(self.tips)

    def current(self, repo, ref):
        self.current_calls += 1
        try:
            return self.tips[ref]
        except KeyError:
            raise live_mergetrain.MergeConflict(f"unknown ref {ref}") from None

    def is_ancestor(self, repo, ancestor, descendant):
        self.ancestor_calls += 1
        return self.tips.get(ancestor.removeprefix("refs/heads/"), ancestor) == descendant


KEYS = [("demo", f"b{i:02d}", "main") for i in range(20)]


@pytest.fixture
def port(monkeypatch):
    p = _CountingPort(_tips())
    live_mergetrain.set_port(p)
    runner._UNMERGED_CACHE.clear()
    runner._CONTENT_LANDED.clear()
    runner._TARGET_TIPS.clear()
    runner._BRANCH_TIPS.clear()
    runner._ANCESTOR_CACHE.clear()
    monkeypatch.setattr(runner.obsolete_delivery, "content_landed", lambda *a, **k: None)
    yield p
    live_mergetrain.set_port(None)
    runner._UNMERGED_CACHE.clear()
    runner._CONTENT_LANDED.clear()
    runner._TARGET_TIPS.clear()
    runner._BRANCH_TIPS.clear()
    runner._ANCESTOR_CACHE.clear()


def test_twenty_branches_cost_one_heads_plus_ancestry_then_nothing(port):
    first = runner._delivered_unmerged_sync(KEYS, 1000.0)
    assert port.heads_calls == 1
    assert port.current_calls == 0, "tips come from the heads map, not per-branch reads"
    assert port.ancestor_calls <= 20
    assert first[("demo", "b00", "main")] == (False, ""), "the branch on the target tip is merged"
    assert first[("demo", "b01", "main")][0] is True
    assert first[("demo", "b01", "main")][1] == port.tips["b01"]

    second = runner._delivered_unmerged_sync(KEYS, 1010.0)
    assert second == first
    assert (port.heads_calls, port.current_calls, port.ancestor_calls) == (
        1,
        0,
        port.ancestor_calls,
    ), "a second tick where no tip moved makes no git calls at all"


def test_expired_verdicts_reuse_the_sha_pair_ancestry_cache(port):
    runner._delivered_unmerged_sync(KEYS, 1000.0)
    ancestor_calls = port.ancestor_calls
    assert ancestor_calls > 0
    out = runner._delivered_unmerged_sync(KEYS, 1000.0 + runner.UNMERGED_TTL_S + 1)
    assert port.heads_calls == 2, "expired verdicts re-read the tips with one heads call"
    assert port.ancestor_calls == ancestor_calls, "same sha pairs never re-check ancestry"
    assert out[("demo", "b00", "main")] == (False, "")
    assert out[("demo", "b01", "main")][0] is True


def test_heads_failure_falls_back_to_per_branch_reads_with_identical_verdicts(monkeypatch):
    batched = _CountingPort(_tips())
    live_mergetrain.set_port(batched)
    runner._UNMERGED_CACHE.clear()
    monkeypatch.setattr(runner.obsolete_delivery, "content_landed", lambda *a, **k: None)
    try:
        expected = runner._delivered_unmerged_sync(KEYS, 1000.0)
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
    assert batched.current_calls == 0

    fallback = _CountingPort(_tips(), fail_heads=True)
    live_mergetrain.set_port(fallback)
    try:
        got = runner._delivered_unmerged_sync(KEYS, 1000.0)
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
    assert got == expected
    assert fallback.heads_calls == 1
    assert fallback.current_calls > 0, "the fallback reads tips branch by branch"


def test_port_unavailable_still_ends_the_pass(port):
    port.fail_heads = True

    def _boom(repo, ref):
        raise live_mergetrain.PortUnavailable("ssh down")

    port.current = _boom  # type: ignore[method-assign]
    assert runner._delivered_unmerged_sync(KEYS, 1000.0) == {}


def test_the_sha_pair_cache_answers_a_pair_once(port):
    """The cache key is ``(repo, branch_sha, target_sha)``: ancestry of two fixed shas never changes, so a
    pair answered once (e.g. via the batched ``heads()`` map) is reused. The query names the shas (F1)."""
    runner._delivered_unmerged_sync([("demo", "b01", "main")], 1000.0)
    answered = port.ancestor_calls
    assert answered == 1
    assert runner._ancestor_cached(port, "demo", port.tips["b01"], TARGET) is False
    assert port.ancestor_calls == answered, "the same sha pair never re-checks"


def test_a_missing_ref_in_fallback_is_unknown_not_a_crash(port):
    """When ``heads()`` fails and a ref is gone, ``port.current()`` raises ``MergeConflict``: the key reads
    as unknown (absent from the answer), never a tick-wide crash."""
    port.fail_heads = True
    del port.tips["b19"]
    out = runner._delivered_unmerged_sync([("demo", "b00", "main"), ("demo", "b19", "main")], 1000.0)
    assert ("demo", "b19", "main") not in out
    assert out[("demo", "b00", "main")] == (False, "")
