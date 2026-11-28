"""F1 (2026-11-15): the ancestry cache is keyed and queried by the same immutable shas.

``runner._ancestor_cached`` keyed its cache by ``(repo, branch tip sha, target tip sha)`` but asked git
about the LIVE ref ``refs/heads/<branch>``. A branch that moved between the tick's tip read and the git call
stored the NEW tip's answer under the OLD tip's key, and the cache has no TTL, so the wrong verdict was
served for that sha pair from then on (it feeds the closure_sweep ``head_in_target`` / ``tree_equivalent``
supersession proofs).

These tests go through ``_delivered_unmerged_sync`` only, so they hold for the old and the new signature.
"""

from __future__ import annotations

import pytest

from hive.cp import live_mergetrain, runner

T1 = "1" * 40
T2 = "2" * 40
OLD = "a" * 40  # the branch tip the tick read
NEW = T1  # where the branch moves to mid-tick: exactly the target tip, so it IS an ancestor of T1
KEY = ("demo", "feat", "main")


class _RacePort:
    """A port whose live refs can move between the tip read and the git call.

    ``is_ancestor`` resolves ref names against the LIVE refs (as git does) and takes a sha as itself.
    ``move_after_heads`` moves refs right after ``heads()`` returns, i.e. between the tick's tip read and its
    ancestry query.
    """

    def __init__(self, refs, *, move_after_heads=None, ancestors=()):
        self.refs = dict(refs)
        self.move_after_heads = move_after_heads
        self.ancestors = set(ancestors)  # (older, newer) pairs that are real ancestors although not equal
        self.queries: list[tuple[str, str]] = []

    def heads(self, repo):
        snapshot = dict(self.refs)
        if self.move_after_heads:
            self.refs.update(self.move_after_heads)
        return snapshot

    def current(self, repo, ref):
        try:
            return self.refs[ref]
        except KeyError:
            raise live_mergetrain.MergeConflict(f"unknown ref {ref}") from None

    def _resolve(self, name):
        return self.refs.get(name.removeprefix("refs/heads/"), name)

    def is_ancestor(self, repo, ancestor, descendant):
        self.queries.append((ancestor, descendant))
        # the fake models a linear history: a commit is an ancestor of the target when it IS the target tip or
        # was registered in ``ancestors``
        a, d = self._resolve(ancestor), self._resolve(descendant)
        return a == d or (a, d) in self.ancestors


def _reset():
    for cache in (
        runner._UNMERGED_CACHE,
        runner._CONTENT_LANDED,
        runner._TARGET_TIPS,
        runner._BRANCH_TIPS,
        runner._ANCESTOR_CACHE,
    ):
        cache.clear()


@pytest.fixture
def install(monkeypatch):
    monkeypatch.setattr(runner.obsolete_delivery, "content_landed", lambda *a, **k: None)
    _reset()

    def _install(port):
        live_mergetrain.set_port(port)
        return port

    yield _install
    live_mergetrain.set_port(None)
    _reset()


def test_a_branch_that_moves_mid_tick_does_not_poison_the_old_tips_cache_entry(install):
    """The tick read ``feat`` at OLD (unmerged); the ref then moved onto the target tip. The verdict and the
    cache entry for OLD must describe OLD, not the commit the ref moved to."""
    port = install(_RacePort({"main": T1, "feat": OLD}, move_after_heads={"feat": NEW}))
    out = runner._delivered_unmerged_sync([KEY], 1000.0)
    assert out[KEY] == (True, OLD), "the tip read at tick start is not an ancestor of the target"
    assert runner._ANCESTOR_CACHE.get(("demo", OLD, T1)) is False, "the entry keyed by OLD holds OLD's answer"
    assert all(ancestor == OLD for ancestor, _ in port.queries), "git was asked about the keyed sha"


def test_the_stale_answer_is_not_served_after_the_branch_moved(install):
    """Second half of the race: after the move, a later tick asks about the sha the ref was read at and must
    not get the verdict of the commit the ref had moved to."""
    install(_RacePort({"main": T1, "feat": OLD}, move_after_heads={"feat": NEW}))
    runner._delivered_unmerged_sync([KEY], 1000.0)
    later = runner._delivered_unmerged_sync([KEY], 1000.0 + runner.UNMERGED_TTL_S + 1)
    # tick 2 reads feat at NEW (== target tip): merged. OLD's entry must still say unmerged.
    assert later[KEY] == (False, "")
    assert runner._ANCESTOR_CACHE[("demo", OLD, T1)] is False
    assert runner._ANCESTOR_CACHE[("demo", NEW, T1)] is True


def test_the_ancestry_query_names_shas_never_a_ref(install):
    port = install(_RacePort({"main": T1, "feat": OLD}))
    runner._delivered_unmerged_sync([KEY], 1000.0)
    assert port.queries == [(OLD, T1)], "the git call names the keyed shas, not refs/heads/feat or main"


def test_a_moved_target_is_a_new_cache_key_and_re_evaluates(install):
    """The branch tip is an ancestor of the target at T1; the target then moves to T2 (a rewind/force-move
    that drops it). The old pair's answer stays true for the old pair; the new pair is asked afresh."""
    port = install(_RacePort({"main": T1, "feat": T1}))
    first = runner._delivered_unmerged_sync([KEY], 1000.0)
    assert first[KEY] == (False, "")
    assert runner._ANCESTOR_CACHE[("demo", T1, T1)] is True

    port.refs["main"] = T2
    second = runner._delivered_unmerged_sync([KEY], 1000.0 + runner.UNMERGED_TTL_S + 1)
    assert second[KEY] == (True, T1), "against the moved target the same branch tip is not contained"
    assert runner._ANCESTOR_CACHE[("demo", T1, T2)] is False
    assert runner._ANCESTOR_CACHE[("demo", T1, T1)] is True, "the old pair keeps its (still true) answer"
    assert len(port.queries) == 2, "the new sha pair was asked once; the old pair was not asked again"


def test_an_unreadable_tip_is_unknown_and_never_queried_by_ref(install):
    """An absent target tip is unknown, never guessed: no ancestry call at all (the old fallback asked git
    about ``refs/heads/<branch>`` against an empty sha and read the failure as 'unmerged')."""

    class _NoTargetTip(_RacePort):
        def heads(self, repo):
            raise live_mergetrain.MergeConflict("no advertisement")

        def current(self, repo, ref):
            if ref == "main":
                return ""
            return super().current(repo, ref)

    port = install(_NoTargetTip({"main": T1, "feat": OLD}))
    out = runner._delivered_unmerged_sync([KEY], 1000.0)
    assert KEY not in out, "unknown, not a guessed 'unmerged'"
    assert port.queries == []
    assert KEY not in runner._UNMERGED_CACHE


class _UnknownPort(_RacePort):
    """A port with the three-valued ``ancestor_state``: the git call can fail (None) before it answers."""

    def __init__(self, refs, answers):
        super().__init__(refs)
        self.answers = list(answers)
        self.states: list[tuple[str, str]] = []

    def ancestor_state(self, repo, ancestor, descendant):
        self.states.append((ancestor, descendant))
        return self.answers.pop(0)


def test_a_git_error_is_unknown_never_cached_and_asked_again_next_tick(install):
    """F1 follow-up (Lane B check 3): an error from the ancestry call (exit 128, a lock, an unknown object) is not
    'not an ancestor'. The cache has no TTL, so storing it would pin a wrong verdict for the sha pair for ever."""
    port = install(_UnknownPort({"main": T1, "feat": OLD}, [None, False]))
    first = runner._delivered_unmerged_sync([KEY], 1000.0)
    assert KEY not in first, "unknown, not a guessed 'unmerged'"
    assert ("demo", OLD, T1) not in runner._ANCESTOR_CACHE
    assert KEY not in runner._UNMERGED_CACHE
    second = runner._delivered_unmerged_sync([KEY], 1000.0 + runner.UNMERGED_TTL_S + 1)
    assert second[KEY] == (True, OLD), "the next tick asked again and got the real answer"
    assert runner._ANCESTOR_CACHE[("demo", OLD, T1)] is False
    assert len(port.states) == 2


def test_the_real_port_maps_git_exit_codes_to_three_values(monkeypatch):
    port = live_mergetrain.SshMergePort.__new__(live_mergetrain.SshMergePort)
    seen = {}

    def run(repo, *args, input_text=None):
        seen["args"] = args
        return seen["code"], "", ""

    monkeypatch.setattr(port, "_run", run, raising=False)
    for code, want in ((0, True), (1, False), (128, None), (2, None), (255, None)):
        seen["code"] = code
        assert port.ancestor_state("demo", OLD, T1) is want, code
    assert seen["args"] == ("merge-base", "--is-ancestor", OLD, T1)


def test_a_real_ancestor_that_is_not_the_tip_is_contained_and_cached_by_its_sha_pair(install):
    """Containment, not mere equality: the branch tip T1 is a registered ancestor of the target tip T2."""
    port = install(_RacePort({"main": T2, "feat": T1}, ancestors={(T1, T2)}))
    out = runner._delivered_unmerged_sync([KEY], 1000.0)
    assert out[KEY] == (False, ""), "an ancestor of the target is merged"
    assert runner._ANCESTOR_CACHE[("demo", T1, T2)] is True
    assert port.queries == [(T1, T2)]
    # and the opposite direction is not contained: the target tip is not an ancestor of the older branch tip.
    # A fresh state: nothing the first half cached (tips, verdicts, ancestry) may answer for the second.
    _reset()
    port2 = install(_RacePort({"main": T1, "feat": T2}, ancestors={(T1, T2)}))
    out2 = runner._delivered_unmerged_sync([("demo", "feat", "main")], 1000.0)
    assert out2[("demo", "feat", "main")] == (True, T2)
    assert port2.queries == [(T2, T1)]
