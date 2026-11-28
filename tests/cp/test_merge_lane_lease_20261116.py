"""Merged-tree lane lease (operator 2026-11-16: endless verification before a merge is wasteful).

Live evidence: with every approved job building its own candidate, a job was merged five to eight times and never
landed (each verification took minutes to an hour while the lane target moved every few minutes). Only one job per
(repo, target) may hold an open merged-tree verification; the others wait and submit nothing.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_mergetrain, live_registry

OLD = "a" * 40
HEAD = "b" * 40
HEAD2 = "d" * 40
CAND = "c" * 40
CAND2 = "e" * 40
TARGET = "deploy/integrate-20261017"
REPO = "graeae-hive"


class Port:
    """A merged-tree port: every job's candidate is unknown (no cached verdict) unless ``suites`` says otherwise."""

    def __init__(self, suites=None):
        # each delivered head is green on its own (the head gate); candidates are unknown until a test says so
        self.suites = {HEAD: True, HEAD2: True, OLD: True, **(suites or {})}
        self.target = OLD
        self.landed = []

    def current(self, repo, ref):
        return self.target if ref == TARGET else HEAD

    def is_ancestor(self, repo, ancestor, descendant):
        return False

    def suite_green(self, repo, tip):
        return self.suites.get(tip)

    def secrets_clean(self, repo, base, head):
        return True

    def merge_clean(self, repo, target_sha, head_sha):
        return True

    def merge_candidate(self, repo, ref, target_sha, head_sha, *, branch):
        return CAND if head_sha == HEAD else CAND2

    def land_candidate(self, repo, target, candidate, expected_old, *, ref):
        self.landed.append(candidate)
        self.target = candidate
        return candidate

    def drop_candidate(self, repo, ref, candidate):
        pass


class Client:
    actor_urn = "urn:agent:test"

    def __init__(self, rows=None):
        self.specs = []
        self.bus_job_rows = rows

    def submit_job(self, spec):
        self.specs.append(spec)
        return {"id": f"job-{len(self.specs)}"}


def _entry(job_id, repo=REPO, target=TARGET):
    return {
        "job_id": job_id,
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": repo,
            "base_branch": target,
            "lane": repo,
            "apply": True,
            "approved_by": "operator",
            "review_approved": True,
            "merge_policy": "auto",
            "standing_approval": False,
            "lane_merge_cap": 100,
            "lane_merges_1h": 0,
            "merged_verifications_24h": 0,
        },
        "outcome": {"target": target},
    }


def _row(job_id, head=HEAD):
    return {"job_id": job_id, "head_sha": head, "head_branch": f"hv/{job_id}"}


def _merge(port, client, job_id, head=HEAD, **kw):
    live_mergetrain.set_port(port)
    return asyncio.run(live_mergetrain.merge(client, _entry(job_id, **kw), _row(job_id, head)))


def _refused(port, client, job_id, head=HEAD, **kw):
    with pytest.raises(live_registry.Refused) as exc:
        _merge(port, client, job_id, head, **kw)
    return str(exc.value)


def test_missing_green_base_suite_blocks_target_write():
    port, client = Port({OLD: None}), Client()
    assert _refused(port, client, "j1") == "suite_unknown"
    assert not port.landed


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(live_mergetrain.LANE_LEASE_TTL_ENV, raising=False)
    live_mergetrain._LANE_LEASE.clear()
    yield
    live_mergetrain.set_port(None)
    live_mergetrain._LANE_LEASE.clear()


def _open_child(parent, *, status="claimed", repo=REPO, target=TARGET, marker=live_mergetrain.MERGED_VERIFY_MARKER):
    # a UUIDv7-shaped id whose leading 48 bits are "now" (milliseconds)
    import time

    ms = int(time.time() * 1000)
    stamp = f"{ms:012x}"
    return {
        "id": f"{stamp[:8]}-{stamp[8:12]}-7000-8000-000000000001",
        "status": status,
        "kind": "verify:build:zeroclaw",
        "repo": repo,
        "base_branch": target,
        "parent_job_id": parent,
        "description": f"{marker} read-only verification of {CAND}",
    }


def test_the_second_job_in_a_lane_waits_and_submits_nothing_while_the_first_verification_is_open():
    port, client = Port(), Client()
    first = _merge(port, client, "j1")
    assert first["merged_tree_verification_submitted"] is True and len(client.specs) == 1
    assert _refused(port, client, "j2", head=HEAD2) == "lane_candidate_busy"
    assert len(client.specs) == 1, "the waiting job queued no second verification"


def test_the_holder_keeps_its_own_path_and_other_lanes_are_not_blocked():
    port, client = Port(), Client()
    _merge(port, client, "j1")
    # another repo and another target are different lanes
    other_repo = _merge(Port(), client, "j9", repo="mnemos")
    other_target = _merge(Port(), client, "j8", target="master")
    assert other_repo["merged_tree_verification_submitted"] and other_target["merged_tree_verification_submitted"]
    # the holder asking again is never refused by its own lease (the bus coalesces its own duplicate)
    live_mergetrain.set_port(port)
    again = asyncio.run(live_mergetrain.merge(client, _entry("j1"), _row("j1")))
    assert again["merged_tree_verification_submitted"] is True


def test_the_lease_expires_after_the_ttl(monkeypatch):
    port, client = Port(), Client()
    _merge(port, client, "j1")
    monkeypatch.setenv(live_mergetrain.LANE_LEASE_TTL_ENV, "0.001")
    live_mergetrain._LANE_LEASE[(REPO, TARGET)] = (
        "j1",
        live_mergetrain.time.time() - 1,
        live_mergetrain.time.time() - 9999,
    )
    second = _merge(port, client, "j2", head=HEAD2)
    assert second["merged_tree_verification_submitted"] is True, "a stuck verification cannot wedge the lane"


def test_the_lease_is_released_when_the_holder_lands():
    port = Port()
    client = Client()
    _merge(port, client, "j1")
    port.suites[CAND] = True  # the verdict arrived green and the target has not moved
    landed = _merge(port, client, "j1")
    assert landed["merged_tree"] == "green" and port.landed == [CAND]
    assert (REPO, TARGET) not in live_mergetrain._LANE_LEASE
    port.target = OLD  # the next job's candidate is built on the (test) tip
    nxt = _merge(port, client, "j2", head=HEAD2)
    assert nxt["merged_tree_verification_submitted"] is True


def test_the_lease_is_released_when_the_holder_goes_red():
    port, client = Port(), Client()
    _merge(port, client, "j1")
    port.suites[CAND] = False
    out = _merge(port, client, "j1")
    assert out["merged_tree"] == "red"
    assert (REPO, TARGET) not in live_mergetrain._LANE_LEASE


def test_an_open_merged_verification_in_the_tick_snapshot_blocks_other_jobs():
    port = Port()
    client = Client(rows=[_open_child("j1")])
    assert _refused(port, client, "j2", head=HEAD2) == "lane_candidate_busy"
    assert client.specs == []


@pytest.mark.parametrize("status", ["done", "failed", "cancelled"])
def test_a_finished_merged_verification_does_not_block(status):
    port = Port()
    client = Client(rows=[_open_child("j1", status=status)])
    out = _merge(port, client, "j2", head=HEAD2)
    assert out["merged_tree_verification_submitted"] is True


def test_the_snapshot_only_counts_merged_tree_children_of_the_same_lane():
    port = Port()
    rows = [
        _open_child("j1", repo="mnemos"),
        _open_child("j1", target="master"),
        _open_child("j1", marker="[verify]"),
        _open_child("j2"),  # the asking job's own child
    ]
    out = _merge(port, Client(rows=rows), "j2", head=HEAD2)
    assert out["merged_tree_verification_submitted"] is True


def test_leases_can_be_switched_off(monkeypatch):
    monkeypatch.setenv(live_mergetrain.LANE_LEASE_TTL_ENV, "0")
    port, client = Port(), Client()
    _merge(port, client, "j1")
    second = _merge(port, client, "j2", head=HEAD2)
    assert second["merged_tree_verification_submitted"] is True


def test_a_busy_lane_does_not_count_against_the_per_job_verification_cap():
    port, client = Port(), Client()
    _merge(port, client, "j1")
    entry = _entry("j2")
    live_mergetrain.set_port(port)
    for _ in range(10):
        with pytest.raises(live_registry.Refused) as exc:
            asyncio.run(live_mergetrain.merge(client, entry, _row("j2", HEAD2)))
        assert str(exc.value) == "lane_candidate_busy"
    assert len(client.specs) == 1 and entry["inputs"]["merged_verifications_24h"] == 0


@pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter"])
def test_a_holder_whose_verification_died_stops_blocking_once_the_snapshot_can_show_it(status):
    """Lane A: a verify child that failed, was cancelled or died must not hold the lane for the whole TTL."""
    port = Port()
    now = live_mergetrain.time.time()
    # this process took the lease long ago; the bus snapshot now shows the holder's child terminal
    live_mergetrain._LANE_LEASE[(REPO, TARGET)] = ("j1", now + live_mergetrain.lane_lease_ttl(), now - 600)
    client = Client(rows=[_open_child("j1", status=status)])
    out = _merge(port, client, "j2", head=HEAD2)
    assert out["merged_tree_verification_submitted"] is True
    assert live_mergetrain._LANE_LEASE[(REPO, TARGET)][0] == "j2", "the lane passed to the waiting job"


def test_a_fresh_lease_still_covers_the_gap_before_the_snapshot_shows_the_child():
    port = Port()
    now = live_mergetrain.time.time()
    live_mergetrain._LANE_LEASE[(REPO, TARGET)] = ("j1", now + live_mergetrain.lane_lease_ttl(), now - 5)
    client = Client(rows=[])  # the tick snapshot does not hold the child just submitted yet
    assert _refused(port, client, "j2", head=HEAD2) == "lane_candidate_busy"


def test_without_a_readable_snapshot_the_in_process_lease_stands_until_the_ttl():
    port = Port()
    now = live_mergetrain.time.time()
    live_mergetrain._LANE_LEASE[(REPO, TARGET)] = ("j1", now + live_mergetrain.lane_lease_ttl(), now - 600)
    assert _refused(port, Client(rows=None), "j2", head=HEAD2) == "lane_candidate_busy"


def test_the_lease_is_released_when_landing_hits_a_cas_conflict():
    port, client = Port(), Client()
    _merge(port, client, "j1")
    port.suites[CAND] = True

    def conflict(*a, **k):
        raise live_mergetrain.MergeConflict("moved")

    port.land_candidate = conflict
    assert _refused(port, client, "j1") == "cas_conflict"
    assert (REPO, TARGET) not in live_mergetrain._LANE_LEASE, "a stale verdict must not hold the lane"


def test_a_child_id_from_the_future_does_not_block_forever():
    assert live_mergetrain._created_at({"id": "ffffffff-ffff-4000-8000-000000000000"}) <= live_mergetrain.time.time()
