"""The unmerged-check budget rotates through every branch key (2026-11-12).

Live: the runner tick lists ~2,100 rows and takes ~6 minutes, longer than ``UNMERGED_TTL_S`` (5 min), so
every cached verdict had expired by the next tick and the budget (``UNMERGED_CHECKS_PER_TICK`` = 40) always
went to the same first 40 keys. Keys past them were never read: done parents stayed ``merged`` for ever and
merge-ready rows lost their branch tip for six minutes in every eighteen (merge_ready -> awaiting_review ->
merge_ready, ~50 transitions an hour that were not flow).

* unchecked keys are read first, then the oldest verdict first, so N keys are all read within N/40 ticks;
* once the budget is spent a verdict younger than ``UNMERGED_STALE_MAX_S`` answers instead of "unknown";
* an older verdict, or a key never read, stays unknown (absent).
"""

from __future__ import annotations

import pytest

from hive.cp import live_mergetrain, runner


class _Port:
    def __init__(self):
        self.read = []
        self.names = {}

    def heads(self, repo):
        assert repo == "demo"
        tips = {"main": "a" * 40, **{f"b{i}": f"{i:040d}" for i in range(5)}}
        self.names = {sha: name for name, sha in tips.items()}  # the sha -> branch map comes from the same source
        return tips

    def current(self, repo, ref):
        raise AssertionError("batched reads serve every tip; per-branch reads must not run")

    def is_ancestor(self, repo, ancestor, descendant):
        # F1 (2026-11-15): the runner asks about the immutable tip sha, never refs/heads/<name>; an unknown sha is a
        # regression and fails the test loudly instead of being answered 'not an ancestor'
        assert ancestor in self.names, f"ancestry asked about a sha heads() never returned: {ancestor}"
        self.read.append(self.names[ancestor])
        return False


@pytest.fixture
def port(monkeypatch):
    p = _Port()
    live_mergetrain.set_port(p)
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    monkeypatch.setattr(runner, "UNMERGED_CHECKS_PER_TICK", 2)
    monkeypatch.setattr(runner.obsolete_delivery, "content_landed", lambda *a, **k: None)
    yield p
    live_mergetrain.set_port(None)
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()


KEYS = [("demo", f"b{i}", "main") for i in range(5)]


def test_every_key_is_read_within_keys_over_budget_ticks_even_when_the_ttl_lapses(port):
    now = 1000.0
    for _tick in range(3):
        runner._delivered_unmerged_sync(KEYS, now)
        now += runner.UNMERGED_TTL_S + 60  # the tick is longer than the TTL
    assert sorted(set(port.read)) == [f"b{i}" for i in range(5)]
    # 2 budget reads per tick, but each branch's ancestry is answered once: the sha pair never changes,
    # so the third tick's re-read of the two oldest verdicts reuses the cached ancestry answers (5 calls,
    # not 6) while the verdicts themselves are still refreshed from the per-tick heads map.


def test_a_spent_budget_answers_from_the_last_recent_verdict(port):
    runner._delivered_unmerged_sync(KEYS, 1000.0)
    runner._delivered_unmerged_sync(KEYS, 1000.0 + runner.UNMERGED_TTL_S + 1)
    out = runner._delivered_unmerged_sync(KEYS, 1000.0 + 2 * (runner.UNMERGED_TTL_S + 1))
    # b4 was read this tick, b0-b3 in the two before: every key has an answer
    assert set(out) == set(KEYS)
    assert all(flag is True for flag, _tip in out.values())


def test_a_verdict_past_the_stale_bound_is_unknown(port, monkeypatch):
    runner._delivered_unmerged_sync(KEYS[:1], 1000.0)
    later = 1000.0 + runner.UNMERGED_STALE_MAX_S + 1
    monkeypatch.setattr(runner, "UNMERGED_CHECKS_PER_TICK", 0)
    assert runner._delivered_unmerged_sync(KEYS[:1], later) == {}
