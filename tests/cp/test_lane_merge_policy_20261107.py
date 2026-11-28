"""Lane merge policy (operator 2026-11-07, lifecycle review item 1).

41 approved, merge-ready changes waited up to 35 h: every merge needed a per-job human approval with a 1 h
window, and a clean branch that was not a straight fast-forward waited for ``HIVE_CP_MERGE_COMMIT`` (off).

* ``merge_lanes.merge_policy`` (never | approval | auto, default approval) says who approves a lane's merges;
* an ``auto`` lane's standing approval covers a job approved AND verified at its exact head on an applied lane;
* only an ``auto`` lane lands a merge commit, and only after the MERGED tree passed its suite; a conflict or a
  red merged tree never lands; the target moves by compare-and-swap only;
* kill switches: ``HIVE_CP_LANE_AUTO``, per-lane policy revert, a per-lane hourly cap, ``HIVE_CP_MERGE_COMMIT``,
  and a loop that is not live executes nothing.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
from pathlib import Path

import pytest

from hive.cp import approvals, live_mergetrain, live_registry, merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HEAD = "e" * 40
OLD = "a" * 40
NEW = "f" * 40
CAND = "c" * 40
CAND2 = "d" * 40
TARGET = "main"
FIXTURE = Path(__file__).parent / "fixtures" / "merge-pass-policy-20261107.toml"

AT_HEAD = {
    "base_branch": "main",
    "author_model": "qwen38",
    "review_model": "deepseek-flash",
    "structured_approve": True,
    "review_child_status": "done",
    "delivered_head": HEAD,
    "head_sha": HEAD,
    "head_branch": "hv/feature",
    "verdict_head": HEAD,
    "review_verdict": "approve",
    "verified_head": HEAD,
    "tests_base": {"passed": 10, "failed": 1},
    "tests_head": {"passed": 11, "failed": 1},
}


@pytest.fixture(autouse=True)
def _verify_kind(tmp_path, monkeypatch):
    """This synthetic repo has a suite: declare it, so the suite-table lookup does not call it suiteless."""
    path = tmp_path / "verification.json"
    path.write_text(
        json.dumps(
            {"repos": {name: {"kind": "python", "justification": "test repo"} for name in ("repo", "graeae-hive")}}
        )
    )
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    for name in (
        approvals.LANE_AUTO_ENV,
        approvals.AUTO_APPROVE_ENV,
        approvals.LANE_MERGE_CAP_ENV,
        live_mergetrain.MERGE_COMMIT_ENV,
        "HIVE_CP_MERGED_VERIFY_CAP_PER_DAY",
    ):
        monkeypatch.delenv(name, raising=False)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()
    yield
    live_mergetrain.set_port(None)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()


# ---- the table ------------------------------------------------------------------------------------


def test_policy_defaults_to_approval_and_parses_from_the_table():
    lanes = merge_lanes.load_lanes_toml_text(
        '[repos.a]\ntarget = "main"\n\n[repos.b]\ntarget = "main"\nmerge_policy = "auto"\nmerge_cap_per_hour = 2\n'
        '\n[repos.c]\ntarget = "main"\nmerge_policy = "never"\n'
    )
    assert lanes["a"].merge_policy == "approval" and lanes["a"].merge_cap_per_hour is None
    assert lanes["b"].merge_policy == "auto" and lanes["b"].merge_cap_per_hour == 2
    assert lanes["c"].merge_policy == "never"


@pytest.mark.parametrize(
    "body", ['merge_policy = "yes"', 'merge_policy = "AUTO"', "merge_cap_per_hour = -1", "merge_cap_per_hour = true"]
)
def test_a_bad_policy_or_cap_is_a_config_error(body):
    with pytest.raises(ValueError):
        merge_lanes.load_lanes_toml_text(f'[repos.a]\ntarget = "main"\n{body}\n')


def test_the_proposed_lane_table_says_what_the_operator_ordered():
    lanes = merge_lanes.load_lanes_toml(FIXTURE)
    policy = {name: lane.merge_policy for name, lane in lanes.items()}
    assert policy == {
        "zoder": "auto",
        "mnemos": "auto",
        "graeae-hive": "auto",
        "fleet-ops": "auto",
        "ncz-screensavers": "approval",
        "amd64-kernel-t2": "approval",
        "meta-cix": "approval",
        "cix-installer": "approval",
        "riskyeats": "approval",
    }
    assert all(lanes[n].apply for n in ("zoder", "mnemos", "graeae-hive", "fleet-ops", "ncz-screensavers"))
    assert not any(lanes[n].apply for n in ("amd64-kernel-t2", "meta-cix", "cix-installer", "riskyeats"))


def _old_table(conn):
    """The merge_lanes table as it shipped before the policy columns, with one stored lane."""
    conn.execute(
        "CREATE TABLE merge_lanes (name TEXT PRIMARY KEY, project TEXT, repo TEXT, target TEXT, targets_json TEXT, "
        "aliases_json TEXT, kind TEXT, apply INTEGER, build_hosts_json TEXT, repo_class TEXT, repo_owner TEXT, "
        "updated_at REAL)"
    )
    conn.execute(
        "INSERT INTO merge_lanes VALUES ('graeae-hive', NULL, NULL, 'main', '[\"main\"]', '[]', 'pytest', 1, '[]', "
        "'normal', 'operator', 1.0)"
    )
    conn.commit()


def test_an_unmigrated_table_still_loads_with_the_default_policy(tmp_path):
    path = str(tmp_path / "cp.db")
    conn = sqlite3.connect(path)
    _old_table(conn)
    assert merge_lanes.load_lanes(conn)["graeae-hive"].merge_policy == "approval"
    conn.close()

    async def work():
        async with runner.sqlite_connection(path) as aconn:
            before = await runner._load_lanes(aconn)
            await runner.ensure_schema(aconn)
            await aconn.commit()
            cur = await aconn.execute("PRAGMA table_info(merge_lanes)")
            cols = {row[1] for row in await cur.fetchall()}
            return before, cols

    before, cols = asyncio.run(work())
    assert before["graeae-hive"].apply is True, "an unmigrated table is not read as 'no lanes'"
    assert {"merge_policy", "merge_cap_per_hour"} <= cols, "the runner's schema step adds the columns"


def test_sync_refuses_auto_unless_the_lane_is_named_and_always_allows_lowering():
    conn = sqlite3.connect(":memory:")
    _old_table(conn)
    merge_lanes.create_schema(conn)
    auto = {"graeae-hive": merge_lanes.Lane("graeae-hive", "main", ("main",), apply=True, merge_policy="auto")}
    plan = merge_lanes.sync_lanes(conn, auto, mode="live")
    assert plan["policy_auto_refused"] == ["graeae-hive"]
    assert merge_lanes.load_lanes(conn)["graeae-hive"].merge_policy == "approval"
    plan = merge_lanes.sync_lanes(conn, auto, mode="dry_run", allow_policy_auto=["graeae-hive"])
    assert plan["policy_auto_raised"] == ["graeae-hive"] and plan["written"] is False
    assert merge_lanes.load_lanes(conn)["graeae-hive"].merge_policy == "approval", "dry_run writes nothing"
    merge_lanes.sync_lanes(conn, auto, mode="live", allow_policy_auto=["graeae-hive"])
    assert merge_lanes.load_lanes(conn)["graeae-hive"].merge_policy == "auto"
    # the per-lane kill switch: reverting to approval needs no flag
    back = {"graeae-hive": merge_lanes.replace_lane(auto["graeae-hive"], merge_policy="approval")}
    plan = merge_lanes.sync_lanes(conn, back, mode="live")
    assert plan["policy_auto_refused"] == [] and merge_lanes.load_lanes(conn)["graeae-hive"].merge_policy == "approval"
    with pytest.raises(ValueError):
        merge_lanes.sync_lanes(conn, auto, mode="live", allow_policy_auto=["nope"])


def test_a_new_lane_inserted_as_auto_needs_the_flag_too():
    conn = sqlite3.connect(":memory:")
    lanes = {"mnemos": merge_lanes.Lane("mnemos", "master", ("master",), apply=True, merge_policy="auto")}
    plan = merge_lanes.sync_lanes(conn, lanes, mode="live")
    assert plan["insert"] == ["mnemos"] and plan["policy_auto_refused"] == ["mnemos"]
    assert merge_lanes.load_lanes(conn)["mnemos"].merge_policy == "approval"


@pytest.mark.parametrize(("stored", "read"), [(None, "approval"), ("", "approval"), ("bogus", "approval")])
def test_an_unreadable_stored_policy_never_widens(stored, read):
    assert merge_lanes.normalise_policy(stored) == read


# ---- the decider: policy matrix ----------------------------------------------------------------------


def _prepare(path, *, repo="graeae-hive", policy="auto", apply=True, facts=None, cap=None, approved_by=None):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane(repo, TARGET, (TARGET,), apply=apply, merge_policy=policy, merge_cap_per_hour=cap)
        merge_lanes.sync_lanes(conn, {repo: lane}, mode="live", allow_policy_auto=[repo])
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        for job_id in ("j1", "j2", "j3"):
            conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
                "VALUES (?, 'merge_ready', ?, ?, ?, ?)",
                (job_id, NOW, TARGET, json.dumps({**AT_HEAD, "head_branch": f"hv/{job_id}", **(facts or {})}), NOW),
            )
            conn.execute("INSERT INTO lifecycle_repo VALUES (?, ?, ?)", (job_id, repo, NOW))
        conn.commit()
    finally:
        conn.close()

    if approved_by:

        async def approve():
            async with runner.sqlite_connection(path) as aconn:
                await approvals.record(aconn, job_id="j1", approved_by=approved_by, now=NOW)
                await aconn.commit()

        asyncio.run(approve())


def _decide(path, *, merges=0, lane="graeae-hive"):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for i in range(merges):
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES (?, ?, 'merge_train', 'base_is_target:merge', 'merge', 'automatic', 'live', "
                    "?, ?, ?)",
                    (
                        f"m{i}",
                        f"old{i}",
                        json.dumps({"lane": lane, "repo": lane}),
                        json.dumps({"executed": True, "response": {"ok": True, "sha": "9" * 40}}),
                        NOW - 60 * (i + 1),
                    ),
                )
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return {d["job_id"]: d for d in asyncio.run(work())[0]}


@pytest.mark.parametrize("apply", [True, False])
@pytest.mark.parametrize("human", [None, "jason"])
@pytest.mark.parametrize("policy", ["never", "approval", "auto"])
def test_policy_matrix(tmp_path, policy, human, apply):
    path = str(tmp_path / "cp.db")
    _prepare(path, policy=policy, apply=apply, approved_by=human)
    d = _decide(path)["j1"]
    inputs = d["inputs"]
    assert inputs["merge_policy"] == policy
    if policy == "never":
        assert (d["action"], d["rule"]) == ("wait", "merge_train:policy_never")
        assert inputs["approved_by"] is None and d["tier"] == "needs_approval", "never: not even a click"
    elif human:
        assert d["action"] == "merge" and d["tier"] == "automatic" and inputs["approved_by"] == "jason"
        assert inputs["standing_approval"] is False
    elif policy == "auto" and apply:
        assert d["action"] == "merge" and d["tier"] == "automatic"
        assert inputs["approved_by"] == approvals.STANDING_APPROVER and inputs["standing_approval"] is True
    else:
        # approval without a click, or auto on an unapplied lane: wait for a human
        assert d["tier"] == "needs_approval" and inputs["approved_by"] is None
        assert inputs["standing_approval"] is False
        if policy == "auto":
            assert inputs["standing_refused"] == "lane_not_applied"


@pytest.mark.parametrize(
    ("facts", "reason"),
    [
        ({"verdict_head": "1" * 40}, "review_not_at_head"),
        ({"review_verdict": "request_changes"}, "not_review_approved"),
        # ({"final_verdict": "blocked"}, "not_review_approved") SUPERSEDED 2026-11-11 (05:30Z): the
        # author loop's stale final_verdict never vetoes the child approve -- see
        # test_merge_ready_drain_20261111.py::test_the_author_loops_final_verdict_never_vetoes_the_child_approve
        ({"verified_head": "1" * 40}, "not_verified_at_head"),
        ({"verified_head": None}, "not_verified_at_head"),
        ({"tests_head": {"passed": 11, "failed": 2}}, "verification_not_passed"),
        ({"tests_head": {"passed": 0, "failed": 0}}, "verification_not_passed"),
        ({"tests_base": None}, "verification_not_passed"),
    ],
)
def test_the_standing_approval_needs_review_and_verification_at_the_exact_head(tmp_path, facts, reason):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts=facts)
    d = _decide(path)["j1"]
    assert d["inputs"]["approved_by"] is None
    assert d["inputs"]["standing_refused"] == reason
    if reason in runner.OWNED_STANDING_REFUSALS:
        # 2026-11-11: the verifier owns these facts (a verification at head, verify_fix), so the row waits
        # for it (an observation) instead of a ``merge`` the executor refuses ``tier:needs_approval`` every tick
        assert (d["action"], d["tier"]) == ("wait", "automatic") and d["rule"] == f"merge_train:standing_{reason}"
    else:
        assert d["action"] == "merge" and d["tier"] == "needs_approval", "the click path: a person may approve"


_MISSING_WORDING = {"review_verdict": None, "verdict_head": None}


def test_a_merge_ready_row_requires_explicit_review_evidence(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts=dict(_MISSING_WORDING))
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval"
    assert d["inputs"]["standing_refused"] == "not_review_approved"


def test_an_explicit_reject_wording_still_refuses_even_without_the_head_fact(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={**_MISSING_WORDING, "review_verdict": "request_changes"})
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval" and d["inputs"]["standing_refused"] == "not_review_approved"


def test_a_mismatched_verdict_head_still_refuses_without_the_wording_fact(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={**_MISSING_WORDING, "verdict_head": OLD})
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval" and d["inputs"]["standing_refused"] == "review_not_at_head"


def test_an_approve_word_for_an_older_head_still_refuses(tmp_path):
    """Review 2026-11-11 (merge-ready drain): the evidence check reads the approve WORD only, so the head
    comparison must still come from the standing gate -- an approve of a superseded head never merges."""
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_verdict": "approve", "verdict_head": OLD})
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval" and d["inputs"]["standing_refused"] == "review_not_at_head"


def test_an_approval_policy_lane_stays_on_the_click_whatever_the_facts(tmp_path):
    """The mnemos carve-out is its POLICY: an approval lane needs the click even fully at head."""
    path = str(tmp_path / "cp.db")
    _prepare(path, policy="approval", facts=dict(AT_HEAD))
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval" and d["inputs"]["approved_by"] is None
    assert d["inputs"]["standing_approval"] is False


def test_a_repo_with_no_verification_suite_gets_no_standing_approval(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_NO_SUITE_REPOS", "graeae-hive")
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"verified_head": None})
    assert _decide(path)["j1"]["inputs"]["standing_refused"] == "no_verification_suite"


def test_standing_approval_is_off_by_default(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_AUTO_MERGE")
    path = str(tmp_path / "cp.db")
    _prepare(path)
    decision = _decide(path)["j1"]
    assert decision["inputs"]["standing_refused"] == "auto_merge_off"
    assert decision["inputs"]["approved_by"] is None
    assert decision["tier"] == "needs_approval"


@pytest.mark.parametrize(
    ("env", "reason"), [(approvals.LANE_AUTO_ENV, "lane_auto_off"), (approvals.AUTO_APPROVE_ENV, "auto_approve_off")]
)
@pytest.mark.parametrize("value", ["0", "off", "false", "no"])
def test_the_kill_switches_stop_every_standing_approval(tmp_path, monkeypatch, env, reason, value):
    monkeypatch.setenv(env, value)
    path = str(tmp_path / "cp.db")
    _prepare(path)
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval" and d["inputs"]["standing_refused"] == reason


def test_lane_b_is_excluded_from_the_standing_approval(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="riskyeats")
    d = _decide(path, lane="riskyeats")["j1"]
    assert d["inputs"]["approved_by"] is None and d["inputs"]["standing_refused"] == "lane_b_excluded"


def test_the_hourly_cap_counts_durable_merges_and_this_ticks_allotment(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, cap=3)
    got = _decide(path, merges=1)
    merging = sorted(j for j, d in got.items() if d["action"] == "merge")
    waiting = sorted(j for j, d in got.items() if d["rule"] == "merge_train:lane_merge_cap")
    assert len(merging) == 2 and len(waiting) == 1, got
    assert got[merging[0]]["inputs"]["lane_merges_1h"] == 1 and got[merging[1]]["inputs"]["lane_merges_1h"] == 2
    assert got[waiting[0]]["action"] == "wait"


def test_the_env_cap_applies_when_the_lane_has_none_and_zero_stops_the_lane(tmp_path, monkeypatch):
    monkeypatch.setenv(approvals.LANE_MERGE_CAP_ENV, "0")
    path = str(tmp_path / "cp.db")
    _prepare(path)
    assert {d["rule"] for d in _decide(path).values()} == {"merge_train:lane_merge_cap"}


def test_a_human_approval_is_not_held_by_the_standing_cap(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, cap=0, approved_by="jason")
    got = _decide(path)
    assert got["j1"]["action"] == "merge" and got["j1"]["inputs"]["approved_by"] == "jason"
    assert got["j2"]["rule"] == "merge_train:lane_merge_cap"


def test_refreshes_and_merged_tree_verifications_are_not_merges():
    async def work():
        async with runner.sqlite_connection(":memory:") as conn:
            await runner.ensure_schema(conn)
            for i, response in enumerate(
                [
                    {"ok": True, "sha": "9" * 40},
                    {"ok": True, "refresh_submitted": True, "id": "r"},
                    {"ok": True, "merged_tree_verification_submitted": True, "candidate_sha": CAND, "id": "v"},
                ]
            ):
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES (?, ?, 'merge_train', 'r', 'merge', 'automatic', 'live', ?, ?, ?)",
                    (
                        f"d{i}",
                        f"j{i}",
                        json.dumps({"lane": "x"}),
                        json.dumps({"executed": True, "response": response}),
                        NOW,
                    ),
                )
            return await runner.lane_merges_last_hour(conn, now=NOW)

    assert asyncio.run(work()) == {"x": 1}


# ---- the handler ---------------------------------------------------------------------------------------


class CandidatePort:
    """A port with the merged-tree methods; ``suites`` maps a sha to its cached suite answer."""

    def __init__(self, *, suites=None, conflict=False, cas_loss=False, clean=True):
        self.calls = []
        self.target = OLD
        # The branch adds a required base-suite gate for write paths. Keep the
        # legacy handler fixtures green at the target tip unless a test opts out.
        self.suites = {HEAD: True, OLD: True, **(suites or {})}
        self.conflict = conflict
        self.cas_loss = cas_loss
        self.clean = clean
        self.candidates = {OLD: CAND, NEW: CAND2}

    def current(self, repo, ref):
        self.calls.append(("current", ref))
        return self.target if ref == TARGET else HEAD

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", ancestor, descendant))
        return False

    def suite_green(self, repo, tip):
        self.calls.append(("suite_green", tip))
        return self.suites.get(tip)

    def secrets_clean(self, repo, base, head):
        return True

    def merge_clean(self, repo, target_sha, head_sha):
        return self.clean

    def fast_forward(self, *a, **k):  # pragma: no cover - never a fast-forward here
        raise AssertionError("not a fast-forward")

    def merge_commit(self, *a, **k):  # pragma: no cover - the unverified writer is never used
        raise AssertionError("an unverified merge commit was written")

    def merge_candidate(self, repo, ref, target_sha, head_sha, *, branch):
        self.calls.append(("merge_candidate", ref, target_sha, head_sha))
        if self.conflict:
            raise live_mergetrain.MergeConflict("conflict")
        return self.candidates[target_sha]

    def auto_merge(self, repo, target, branch, new, old, head):
        if new == head:
            return self.fast_forward(repo, target, head, old)
        return self.land_candidate(repo, target, new, old, ref="hive-merge/j1")

    def drop_candidate(self, repo, ref, candidate):
        pass

    def land_candidate(self, repo, target, candidate, expected_old, *, ref):
        self.calls.append(("land_candidate", target, candidate, expected_old, ref))
        if self.cas_loss:
            raise live_mergetrain.MergeConflict("cannot lock ref: is at X but expected Y")
        self.target = candidate
        return candidate

    def drop_candidate(self, repo, ref, candidate):
        self.calls.append(("drop_candidate", ref, candidate))


class Client:
    actor_urn = "urn:agent:test"

    def __init__(self, coalesced=False):
        self.specs = []
        self.coalesced = coalesced

    def submit_job(self, spec):
        self.specs.append(spec)
        return {"id": f"job-{len(self.specs)}", **({"coalesced": True} if self.coalesced else {})}


def _entry(**inputs):
    base = {
        "repo": "graeae-hive",
        "base_branch": TARGET,
        "lane": "graeae-hive",
        "apply": True,
        "approved_by": approvals.STANDING_APPROVER,
        "review_approved": True,
        "merge_policy": "auto",
        "standing_approval": True,
        "lane_merge_cap": 6,
        "lane_merges_1h": 0,
        "merged_verifications_24h": 0,
    }
    base.update(inputs)
    return {
        "job_id": "j1",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": base,
        "outcome": {"target": TARGET},
    }


def _row(**facts):
    return {"job_id": "j1", "repo": "graeae-hive", **AT_HEAD, **facts}


def _merge(port, entry=None, client=None, row=None):
    live_mergetrain.set_port(port)
    client = client if client is not None else Client()
    return asyncio.run(live_mergetrain.merge(client, entry or _entry(), row or _row())), client


def _refused(port, entry=None, client=None, row=None):
    client = client if client is not None else Client()
    with pytest.raises(live_registry.Refused) as exc:
        _merge(port, entry, client, row)
    return str(exc.value), client


def _names(port):
    return [c[0] for c in port.calls]


def test_standing_merge_refuses_verified_pair_after_its_target_moves():
    port = CandidatePort()
    row = _row(verification_target_branch=TARGET, target_sha=NEW, verified_base=NEW)
    reason, client = _refused(port, row=row)
    assert reason == "not_verified_at_target"
    assert "merge" not in _names(port) and client.specs == []


def test_an_unverified_merged_tree_submits_one_verification_and_lands_nothing():
    port = CandidatePort()
    out, client = _merge(port)
    assert "land_candidate" not in _names(port)
    assert out["merged_tree_verification_submitted"] is True and out["candidate_sha"] == CAND
    (spec,) = client.specs
    assert spec["kind"] == "verify:build:zeroclaw" and spec["eligible_kinds"] == ["zeroclaw"]
    assert spec["head_branch"] == "hive-merge/j1" and spec["base_branch"] == TARGET
    assert spec["parent_job_id"] == "j1" and spec["idempotency_key"] == f"verify-merged:j1:{CAND[:12]}"
    assert f"verification of {CAND}" in spec["description"], "the worker reads the sha from this phrase"
    assert "[verify]" not in spec["description"], "the row's own verification facts must not read this child"
    assert runner._verification_children([{**spec, "id": "v", "status": "done"}]) == {}


@pytest.mark.parametrize("used", [live_mergetrain.MERGED_VERIFY_CAP_PER_DAY, None])
def test_merged_tree_verifications_are_capped_per_job(used):
    port = CandidatePort()
    reason, client = _refused(port, entry=_entry(merged_verifications_24h=used))
    assert reason == "merged_tree_verification_cap" and client.specs == []


def test_the_decider_asks_once_the_merged_tree_verification_cap_is_spent(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path)

    async def seed():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for i in range(live_mergetrain.MERGED_VERIFY_CAP_PER_DAY):
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES (?, 'j1', 'merge_train', 'r', 'merge', 'automatic', 'live', '{}', ?, ?)",
                    (
                        f"v{i}",
                        json.dumps({"executed": True, "response": {"merged_tree_verification_submitted": True}}),
                        NOW - 600 * (i + 1),
                    ),
                )
            await conn.commit()

    asyncio.run(seed())
    got = _decide(path)
    assert (got["j1"]["rule"], got["j1"]["action"]) == ("merge_train:merged_tree_verification_cap", "ask_human")
    assert "merge them by hand?" in got["j1"]["outcome"]["question"]
    assert got["j1"]["outcome"]["capped_rows"] == ["hv/j1"]
    assert got["j2"]["action"] == "merge" and got["j2"]["inputs"]["merged_verifications_24h"] == 0


# -- the merged-tree verification cap is env-configurable (operator 2026-11-12 "Raise cap") --------------------


@pytest.mark.parametrize(
    ("raw", "cap"),
    [(None, 6), ("", 6), ("  ", 6), ("12", 12), (" 20 ", 20), ("0", 0), ("-3", 0), ("abc", 6), ("7.5", 6)],
)
def test_the_merged_tree_verification_cap_reads_its_env(raw, cap):
    env = {} if raw is None else {"HIVE_CP_MERGED_VERIFY_CAP_PER_DAY": raw}
    assert live_mergetrain.merged_verify_cap(env) == cap
    # the code default is unchanged: nothing moves until the env is set
    assert live_mergetrain.DEFAULT_MERGED_VERIFY_CAP_PER_DAY == 6


def test_a_raised_cap_lets_the_handler_submit_past_six(monkeypatch):
    monkeypatch.setenv("HIVE_CP_MERGED_VERIFY_CAP_PER_DAY", "10")
    out, client = _merge(CandidatePort(), entry=_entry(merged_verifications_24h=6))
    assert out["merged_tree_verification_submitted"] is True and len(client.specs) == 1
    reason, client = _refused(CandidatePort(), entry=_entry(merged_verifications_24h=10))
    assert reason == "merged_tree_verification_cap" and client.specs == []


def test_a_lowered_cap_refuses_earlier(monkeypatch):
    monkeypatch.setenv("HIVE_CP_MERGED_VERIFY_CAP_PER_DAY", "2")
    reason, client = _refused(CandidatePort(), entry=_entry(merged_verifications_24h=2))
    assert reason == "merged_tree_verification_cap" and client.specs == []


def test_the_decider_reads_the_same_cap_as_the_handler(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _prepare(path)

    async def seed():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for i in range(6):
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES (?, 'j1', 'merge_train', 'r', 'merge', 'automatic', 'live', '{}', ?, ?)",
                    (
                        f"v{i}",
                        json.dumps({"executed": True, "response": {"merged_tree_verification_submitted": True}}),
                        NOW - 600 * (i + 1),
                    ),
                )
            await conn.commit()

    asyncio.run(seed())
    monkeypatch.setenv("HIVE_CP_MERGED_VERIFY_CAP_PER_DAY", "12")
    got = _decide(path)
    # six used of twelve: the row merges (its handler submits the next verification), nobody is asked
    assert got["j1"]["action"] == "merge" and got["j1"]["inputs"]["merged_verifications_24h"] == 6
    monkeypatch.setenv("HIVE_CP_MERGED_VERIFY_CAP_PER_DAY", "6")
    got = _decide(path)
    assert (got["j1"]["rule"], got["j1"]["action"]) == ("merge_train:merged_tree_verification_cap", "ask_human")
    assert "(6 per row in 24 h)" in got["j1"]["outcome"]["question"]


def test_a_bus_error_that_only_says_already_is_a_failed_call_not_an_open_verification():
    from hive.cp import bus_client

    class Failing(Client):
        def submit_job(self, spec):
            raise bus_client.BusCallError("POST /v1/jobs: already_merged parent")

    with pytest.raises(bus_client.BusCallError):
        _merge(CandidatePort(), client=Failing())

    class Duplicate(Client):
        def submit_job(self, spec):
            raise bus_client.BusCallError("POST /v1/jobs: duplicate idempotency_key")

    reason, _ = _refused(CandidatePort(), client=Duplicate())
    assert reason == "merged_tree_verification_open"


def test_a_malformed_decision_row_is_skipped_not_the_whole_count():
    async def work():
        async with runner.sqlite_connection(":memory:") as conn:
            await runner.ensure_schema(conn)
            for i, inputs in enumerate(['["not", "a", "mapping"]', json.dumps({"lane": "x"})]):
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES (?, ?, 'merge_train', 'r', 'merge', 'automatic', 'live', ?, ?, ?)",
                    (f"d{i}", f"j{i}", inputs, json.dumps({"executed": True, "response": {"sha": "9" * 40}}), NOW),
                )
            return await runner.lane_merges_last_hour(conn, now=NOW)

    assert asyncio.run(work()) == {"x": 1}


def test_the_sync_plan_reports_the_effective_policy_of_a_refused_raise():
    conn = sqlite3.connect(":memory:")
    lanes = {"mnemos": merge_lanes.Lane("mnemos", "master", ("master",), apply=True, merge_policy="auto")}
    plan = merge_lanes.sync_lanes(conn, lanes, mode="dry_run")
    assert plan["rows"]["mnemos"]["merge_policy"] == "approval"


def test_an_open_merged_tree_verification_is_a_refusal_not_a_second_job():
    reason, client = _refused(CandidatePort(), client=Client(coalesced=True))
    assert reason == "merged_tree_verification_open"


def test_a_green_merged_tree_lands_the_verified_candidate_by_compare_and_swap():
    port = CandidatePort(suites={CAND: True})
    out, client = _merge(port)
    assert ("land_candidate", TARGET, CAND, OLD, "hive-merge/j1") in port.calls
    assert out["sha"] == CAND and out["tree_verified"] is True and out["merge_commit"] is True
    assert out["target_sha"] == OLD and out["head_sha"] == HEAD and client.specs == []
    names = _names(port)
    assert names.index("suite_green") < names.index("merge_candidate") < names.index("land_candidate")


def test_a_red_merged_tree_never_lands_and_takes_the_refresh_path():
    """The semantic-conflict case: head green alone, target green alone, the merge red."""
    port = CandidatePort(suites={CAND: False})
    out, client = _merge(port)
    assert "land_candidate" not in _names(port)
    assert "drop_candidate" not in _names(port), "the red candidate is kept: the next tick re-reads its red"
    assert out["merged_tree"] == "red" and out["refresh_submitted"] is True
    (spec,) = client.specs
    assert spec["idempotency_key"] == f"refresh:j1:{OLD}"


def test_a_red_merged_tree_at_the_refresh_cap_is_refused_so_the_decider_asks():
    port = CandidatePort(suites={CAND: False})
    entry = _entry(refreshes_24h=live_mergetrain.REFRESH_CAP_PER_DAY)
    reason, client = _refused(port, entry=entry)
    assert reason == "refresh_cap" and client.specs == [] and "land_candidate" not in _names(port)


def test_a_conflict_while_building_the_candidate_never_lands():
    port = CandidatePort(conflict=True)
    out, client = _merge(port)
    assert out["merged_tree"] == "conflict" and out["refresh_submitted"] is True
    assert "land_candidate" not in _names(port)


def test_a_moved_target_is_a_cas_loss_and_the_next_tick_verifies_a_new_candidate():
    port = CandidatePort(suites={CAND: True}, cas_loss=True)
    reason, _ = _refused(port)
    assert reason == "cas_conflict"
    assert port.target == OLD, "nothing was overwritten"
    # the target moved: the next tick merges onto the new tip and must verify THAT tree first
    port.cas_loss = False
    port.target = NEW
    port.suites[NEW] = True
    live_mergetrain._CLEAN_CACHE.clear()
    out, client = _merge(port)
    assert ("merge_candidate", "hive-merge/j1", NEW, HEAD) in port.calls
    assert out["candidate_sha"] == CAND2 and out["merged_tree_verification_submitted"] is True
    assert [c for c in port.calls if c[0] == "land_candidate"] == [
        ("land_candidate", TARGET, CAND, OLD, "hive-merge/j1")
    ]


@pytest.mark.parametrize("policy", ["approval", None])
def test_only_an_auto_lane_takes_the_merged_tree_path(policy):
    port = CandidatePort(suites={CAND: True})
    entry = _entry(merge_policy=policy, standing_approval=False, approved_by="jason")
    reason, client = _refused(port, entry=entry)
    assert reason == "clean_merge_commit_off" and "merge_candidate" not in _names(port) and client.specs == []


@pytest.mark.parametrize("value", ["0", "off", "false", "no", "", "maybe"])
def test_the_merge_commit_switch_turns_the_auto_path_off(monkeypatch, value):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, value)
    reason, client = _refused(CandidatePort(suites={CAND: True}))
    assert reason == "clean_merge_commit_off" and client.specs == []


def test_the_merge_commit_switch_is_on_for_auto_lanes_when_unset_or_on(monkeypatch):
    assert live_mergetrain.merge_commit_allowed("auto") is True
    assert live_mergetrain.merge_commit_allowed("approval") is False
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    assert live_mergetrain.merge_commit_allowed("auto") is True
    assert live_mergetrain.merge_commit_allowed("never") is False


def test_a_repo_without_a_suite_never_lands_a_merge_commit(monkeypatch):
    monkeypatch.setenv("HIVE_CP_NO_SUITE_REPOS", "graeae-hive")
    port = CandidatePort(suites={CAND: True})
    reason, _ = _refused(port)
    assert reason == "no_verification_suite" and "merge_candidate" not in _names(port)


@pytest.mark.parametrize(
    ("inputs", "reason"),
    [
        ({"merge_policy": "never", "approved_by": "jason", "standing_approval": False}, "lane_policy_never"),
        ({"merge_policy": "approval"}, "no_approval"),  # a standing approver on a lane that is not auto
        ({"lane_merges_1h": 6}, "lane_merge_cap"),
        ({"lane_merges_1h": None}, "lane_merge_cap"),
        ({"lane_merges_1h": False}, "lane_merge_cap"),  # a bool is not a count
        ({"lane_merge_cap": True}, "lane_merge_cap"),
    ],
)
def test_the_handler_rechecks_the_policy_gates(inputs, reason):
    port = CandidatePort(suites={CAND: True})
    got, client = _refused(port, entry=_entry(**inputs))
    assert got == reason and port.calls == [] and client.specs == []


@pytest.mark.parametrize("repo", ["riskyeats", "etlantis", "calliope"])
def test_lane_b_never_reaches_the_port(repo):
    port = CandidatePort(suites={CAND: True})
    got, client = _refused(port, entry=_entry(repo=repo, lane=repo))
    assert got == "lane_b_excluded" and port.calls == [] and client.specs == []


def test_a_fast_forward_on_an_auto_lane_still_needs_the_heads_green_suite():
    class FF(CandidatePort):
        def is_ancestor(self, repo, ancestor, descendant):
            return ancestor == OLD and descendant == HEAD

        def fast_forward(self, repo, target, head, expected_old):
            self.calls.append(("fast_forward", head, expected_old))
            return head

    out, _ = _merge(FF())
    assert out["sha"] == HEAD
    reason, _ = _refused(FF(suites={HEAD: None}))
    assert reason == "suite_unknown"


# ---- a loop that is not live executes nothing ------------------------------------------------------


@pytest.mark.parametrize("mode", ["dry_run", "off", "live"])
def test_a_loop_that_is_not_live_never_calls_the_port(tmp_path, monkeypatch, mode):
    """``live`` is the control: the same entry through the same call does land, so the harness is not inert."""
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN", "merge")
    port = CandidatePort(suites={CAND: True})
    live_mergetrain.set_port(port)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, window_started_at, "
                "heartbeat_at, updated_at, changed_by, changed_at) VALUES ('merge_train', ?, 10, 0, ?, NULL, ?, "
                "'test', ?)",
                (mode, NOW, NOW, NOW),
            )
            await conn.commit()
            return await runner.execute_live(
                conn, "merge_train", [_entry()], [{"job_id": "j1", **_row()}], client=Client(), now=NOW
            )

    out = asyncio.run(work())
    if mode == "live":
        assert out["live_executed"] == 1 and "land_candidate" in _names(port)
    else:
        assert out["live_executed"] == 0 and port.calls == []


# ---- real git: the semantic-conflict fixture ----------------------------------------------------------


class _LocalPort(live_mergetrain.SshMergePort):
    """The SSH port with the ssh hop replaced by a local shell; its suite is run on the real tree."""

    def __init__(self, *, root, suite, on_candidate_suite=None):
        super().__init__(host="local", root=str(root))
        self._suite = suite
        self._on_candidate_suite = on_candidate_suite
        self.asked = []

    def _argv(self, command):
        # the repository host's forced command (tracked copy), exactly as production runs the port's lines
        shell = Path(__file__).resolve().parents[2] / "deploy" / "argonas" / "ncz-merge-port-shell"
        return ["env", f"SSH_ORIGINAL_COMMAND={command}", f"NCZ_MERGE_PORT_ROOT={self.root}", "sh", str(shell)]

    def suite_green(self, repo, tip):
        # stands in for the base-suite cache row a finished verification job writes for this sha
        self.asked.append(tip)
        green = self._suite(tip)
        if self._on_candidate_suite is not None and len(self.asked) > 1:
            self._on_candidate_suite()
        return green


def _git(cwd, *args, env=None):
    full = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", **(env or {})}
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True, env=full).stdout.strip()


IDENT = {
    "GIT_AUTHOR_NAME": "Test",
    "GIT_AUTHOR_EMAIL": "t@example.invalid",
    "GIT_COMMITTER_NAME": "Test",
    "GIT_COMMITTER_EMAIL": "t@example.invalid",
}

CHECK = """import importlib, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).parent))
for path in sorted(pathlib.Path(__file__).parent.glob("*.py")):
    if path.stem != "check":
        module = importlib.import_module(path.stem)
        getattr(module, "selftest", lambda: None)()
"""


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """main renames calc.total to calc.sum_all; the feature adds a caller of calc.total in a new file.

    Each side passes the suite alone, git merges them with no textual conflict, and the merged tree fails.
    """
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    root = tmp_path / "git"
    root.mkdir()
    _git(root, "init", "-q", "--bare", "-b", "main", "repo.git")
    work = tmp_path / "work"
    _git(tmp_path, "clone", "-q", str(root / "repo.git"), str(work))

    def commit(files, msg, branch):
        for name, text in files.items():
            (work / name).write_text(text)
            _git(work, "add", name)
        _git(work, "commit", "-q", "-m", msg, env=IDENT)
        _git(work, "push", "-q", "origin", f"HEAD:{branch}")
        return _git(work, "rev-parse", "HEAD")

    commit(
        {
            "check.py": CHECK,
            "calc.py": "def total(xs):\n    return sum(xs)\n\n\ndef selftest():\n    assert total([1, 2]) == 3\n",
        },
        "base",
        "main",
    )
    _git(work, "checkout", "-q", "-b", "feature")
    scratch = tmp_path / "suite"
    scratch.mkdir()

    def suite(sha):
        dest = scratch / sha
        dest.mkdir(exist_ok=True)
        archive = subprocess.run(
            ["git", "--git-dir", str(root / "repo.git"), "archive", sha], check=True, capture_output=True
        ).stdout
        subprocess.run(["tar", "-x", "-C", str(dest)], input=archive, check=True)
        done = subprocess.run(["python3", "-I", str(dest / "check.py")], capture_output=True, text=True)
        return done.returncode == 0

    return {"root": root, "work": work, "commit": commit, "suite": suite}


def _sha(repo, ref):
    return _git(repo["root"] / "repo.git", "rev-parse", ref)


def _feature_then_main(repo, feature_files):
    commit, work = repo["commit"], repo["work"]
    head = commit(feature_files, "feature", "feature")
    _git(work, "checkout", "-q", "main")
    commit(
        {"calc.py": "def sum_all(xs):\n    return sum(xs)\n\n\ndef selftest():\n    assert sum_all([1, 2]) == 3\n"},
        "rename total to sum_all",
        "main",
    )
    return head


def _real_merge(port, head):
    live_mergetrain.set_port(port)
    client = Client()
    entry = _entry(repo="repo", lane="repo")
    entry["outcome"]["target"] = "main"
    entry["inputs"]["base_branch"] = "main"
    row = _row(
        repo="repo", head_sha=head, head_branch="feature", delivered_head=head, verdict_head=head, verified_head=head
    )
    try:
        return asyncio.run(live_mergetrain.merge(client, entry, row)), client
    finally:
        live_mergetrain.set_port(None)


def test_semantic_conflict_both_sides_green_merged_red_never_lands(repo):
    head = _feature_then_main(
        repo, {"report.py": "import calc\n\n\ndef selftest():\n    assert calc.total([1, 2, 3]) == 6\n"}
    )
    old = _sha(repo, "main")
    assert repo["suite"](head) and repo["suite"](old), "each side is green alone"
    port = _LocalPort(root=repo["root"], suite=repo["suite"])
    assert port.merge_clean("repo", old, head) is True, "git merges them with no textual conflict"
    out, client = _real_merge(port, head)
    assert out["merged_tree"] == "red" and out["refresh_submitted"] is True
    assert _sha(repo, "main") == old, "a red merged tree never lands"
    assert repo["suite"](out["candidate_sha"]) is False, "the candidate really is the red merge"
    assert _sha(repo, "hive-merge/j1") == out["candidate_sha"], "the red candidate is kept for the next tick"
    assert [s["head_branch"] for s in client.specs] == ["feature"]
    # the next tick reuses that very candidate: no second merge commit, no verification job for it
    live_mergetrain._CLEAN_CACHE.clear()
    again, _ = _real_merge(port, head)
    assert again["merged_tree"] == "red" and again["candidate_sha"] == out["candidate_sha"], "same candidate"
    assert _sha(repo, "main") == old


def test_a_green_merged_tree_lands_exactly_the_verified_commit(repo):
    head = _feature_then_main(repo, {"notes.py": "NOTE = 'unrelated'\n"})
    old = _sha(repo, "main")
    port = _LocalPort(root=repo["root"], suite=repo["suite"])
    out, client = _real_merge(port, head)
    gd = repo["root"] / "repo.git"
    new = _sha(repo, "main")
    assert out["tree_verified"] is True and out["sha"] == new == out["candidate_sha"]
    assert _git(gd, "rev-parse", f"{new}^1") == old and _git(gd, "rev-parse", f"{new}^2") == head
    assert (
        _git(gd, "log", "-1", "--format=%an <%ae>|%s", new)
        == "Jason Perlow <jperlow@gmail.com>|Merge feature (merge train)"
    )
    assert port.asked == [old, head, new], "the target and head suites, then the merged tree's suite, before the write"
    assert _git(gd, "for-each-ref", "refs/heads/hive-merge") == "", "the candidate ref is gone once landed"
    assert client.specs == []


def test_a_target_that_moves_during_verification_is_never_overwritten_and_is_retried(repo):
    head = _feature_then_main(repo, {"notes.py": "NOTE = 'unrelated'\n"})
    work, commit = repo["work"], repo["commit"]
    raced = {}

    def race():
        if not raced:
            _git(work, "checkout", "-q", "main")
            raced["sha"] = commit({"late.txt": "late\n"}, "racing push", "main")

    port = _LocalPort(root=repo["root"], suite=repo["suite"], on_candidate_suite=race)
    with pytest.raises(live_registry.Refused) as exc:
        _real_merge(port, head)
    assert str(exc.value) == "cas_conflict"
    assert _sha(repo, "main") == raced["sha"], "the racing push is kept"
    # next tick: a NEW candidate on the new tip, verified, then landed
    live_mergetrain._CLEAN_CACHE.clear()
    out, _ = _real_merge(port, head)
    gd = repo["root"] / "repo.git"
    new = _sha(repo, "main")
    assert out["tree_verified"] is True and new == out["sha"]
    assert _git(gd, "rev-parse", f"{new}^1") == raced["sha"]


def test_the_candidate_is_reused_for_the_same_pair_and_never_touches_the_target(repo):
    head = _feature_then_main(repo, {"notes.py": "NOTE = 'unrelated'\n"})
    old = _sha(repo, "main")
    port = _LocalPort(root=repo["root"], suite=repo["suite"])
    first = port.merge_candidate("repo", "hive-merge/j9", old, head, branch="feature")
    again = port.merge_candidate("repo", "hive-merge/j9", old, head, branch="feature")
    assert first == again == _sha(repo, "hive-merge/j9") and _sha(repo, "main") == old
    with pytest.raises(live_mergetrain.MergeConflict):
        port.land_candidate("repo", "main", first, "0" * 40, ref="hive-merge/j9")
    assert _sha(repo, "main") == old


@pytest.mark.parametrize("override", ["holder", "refresh_cap"])
@pytest.mark.parametrize("refusal", ["verification", "strong_review"])
def test_existing_review_wait_survives_branch_overrides(tmp_path, monkeypatch, override, refusal):
    from hive.cp import branch_items

    facts = (
        {"verified_head": None}
        if refusal == "verification"
        else {"review_model": "tydeus-reviewer", "complexity": "heavy", "claimed_model": "qwen38"}
    )
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={**facts, "kind": "build:feature"})
    if refusal == "strong_review":
        monkeypatch.setattr(runner, "needs_strong_review", lambda row: True)
    if override == "holder":
        monkeypatch.setattr(
            branch_items, "holders", lambda rows, now: {"j1": branch_items.Holder("other", "building", True)}
        )
    else:

        async def history(conn, rows, *, now, window_s):
            return {
                branch_items.work_item_key(row): branch_items.RefreshHistory(
                    set(map(str, range(live_mergetrain.REFRESH_CAP_PER_DAY))), True
                )
                for row in rows
            }

        monkeypatch.setattr(branch_items, "refresh_history", history)
    decision = _decide(path)["j1"]
    assert decision["action"] == "wait"
    assert decision["rule"] == (
        "merge_train:standing_not_verified_at_head" if refusal == "verification" else "merge_train:needs_strong_review"
    )


@pytest.mark.parametrize("refusal_count", [0, 1, 2])
def test_refused_merge_releases_lane_slot_for_next_candidate(tmp_path, monkeypatch, refusal_count):
    path = str(tmp_path / "cp.db")
    _prepare(path, cap=1)
    calls = []

    async def handler(client, entry, row):
        calls.append(entry["job_id"])
        if len(calls) <= refusal_count:
            raise live_registry.Refused("test_refusal")
        return {"ok": True, "sha": NEW}

    monkeypatch.setattr(live_registry, "handler_for", lambda loop, action: handler if action == "merge" else None)
    monkeypatch.setattr(runner.bus_client, "live_actions", lambda **kwargs: {"merge"})

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('merge_train', 'live', 100, 0, ?)",
                (NOW,),
            )
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            decisions, _ = await runner.decide_merge_lanes(conn, rows, now=NOW)
            result = await runner.execute_live(conn, "merge_train", decisions, rows, client=object(), now=NOW)
            return result

    result = asyncio.run(work())
    assert len(calls) == refusal_count + 1, result
    assert result["live_executed"] == 1


@pytest.mark.parametrize("enable_wake", [True, False], ids=["verified-wake", "ordinary-cooldown-control"])
def test_exact_candidate_completion_wakes_standing_merge_in_cooldown(repo, tmp_path, monkeypatch, enable_wake):
    if not enable_wake:
        monkeypatch.setattr(live_mergetrain, "completed_candidate", lambda *args: False)
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN", "merge")
    monkeypatch.setenv("HIVE_CP_LIVE_COOLDOWN_S", "1800")
    old_head = _feature_then_main(repo, {"notes.py": "NOTE = 'unrelated'\n"})
    base = _sha(repo, "main")
    child_id = "job-1"

    class FixtureBus(runner.bus_client.HttpBusClient):
        def submit_job(self, spec):
            self.specs.append(spec)
            return {"id": child_id}

    client = FixtureBus(base_url="http://fixture.invalid", actor_urn="urn:fixture:cp", bus_job_rows=[])
    client.specs = []
    confirmed = {base, old_head}
    port = _LocalPort(root=repo["root"], suite=lambda sha: repo["suite"](sha) if sha in confirmed else None)
    live_mergetrain.set_port(port)
    row = _row(
        repo="repo",
        state="merge_ready",
        target_branch="main",
        head_branch="feature",
        delivered_head=old_head,
        head_sha=old_head,
        verdict_head=old_head,
        verified_head=old_head,
    )
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="repo", cap=1)

    async def tick(at):
        # Open a new control-plane connection each time; only durable submission evidence survives.
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR IGNORE INTO loop_control (loop,mode,actions_per_hour,actions_in_window,updated_at) "
                "VALUES ('merge_train','live',10,0,?)",
                (NOW,),
            )
            await conn.commit()
            decisions, _ = await runner.decide_merge_lanes(conn, [row], now=at)
            return await runner.execute_live(conn, "merge_train", decisions, [row], client=client, now=at)

    assert asyncio.run(tick(NOW))["live_executed"] == 1
    assert len(client.specs) == 1
    spec = client.specs[0]
    candidate = _sha(repo, spec["head_branch"])
    assert _sha(repo, "main") == base
    green = {
        "head_sha": candidate,
        "base_sha": base,
        "tests_base": {"passed": 1, "failed": 0},
        "tests_head": {"passed": 1, "failed": 0},
    }
    child = {**spec, "id": child_id, "status": "done", "ended_at": NOW + 119, "result": green}
    for mismatch in (
        {"status": "claimed"},
        {"ended_at": NOW - 1},
        {"description": "ordinary suite"},
        {"id": "another"},
        {"parent_job_id": "j2"},
        {"head_branch": "feature"},
        {"result": {**green, "head_sha": old_head}},
        {"result": {**green, "base_sha": old_head}},
        {"result": {**green, "tests_head": {"passed": 1, "failed": 1}}},
        {"result": {**green, "tests_head": {}}},
        {"result": {**green, "tests_head": {"passed": 1, "failed": -1}}},
    ):
        client.bus_job_rows = [{**child, **mismatch}]
        assert asyncio.run(tick(NOW + 120))["live_executed"] == 0
    client.bus_job_rows = [child]
    # Even a completed child cannot trigger work when the independent suite cache is unknown.
    assert asyncio.run(tick(NOW + 120))["live_executed"] == 0
    assert len(client.specs) == 1 and _sha(repo, "main") == base
    confirmed.add(candidate)
    bare_repo = repo["root"] / "repo.git"
    # A newer target, advanced source, or replaced verification ref must not start work.
    for branch, original, other in (
        ("main", base, old_head),
        ("feature", old_head, base),
        (spec["head_branch"], candidate, base),
    ):
        ref = f"refs/heads/{branch}"
        _git(bare_repo, "update-ref", ref, other, original)
        assert asyncio.run(tick(NOW + 150))["live_executed"] == 0
        assert _sha(repo, branch) == other and len(client.specs) == 1
        _git(bare_repo, "update-ref", ref, original, other)

    with sqlite3.connect(path) as db:
        db.execute("UPDATE loop_control SET actions_per_hour=1 WHERE loop='merge_train'")
    assert asyncio.run(tick(NOW + 160))["live_executed"] == 0
    with sqlite3.connect(path) as db:
        db.execute("UPDATE loop_control SET actions_per_hour=10 WHERE loop='merge_train'")
        db.execute(
            "INSERT INTO decisions (id,job_id,loop,rule,action,tier,mode,inputs_json,outcome_json,created_at) "
            "VALUES ('other','j1','merge_train','r','retarget','automatic','live','{}',?,?)",
            (json.dumps({"executed": True}), NOW + 1),
        )
    assert asyncio.run(tick(NOW + 170))["live_executed"] == 0
    with sqlite3.connect(path) as db:
        db.execute("DELETE FROM decisions WHERE id='other'")
    release = NOW + 180 if enable_wake else NOW + 1801
    if not enable_wake:
        assert asyncio.run(tick(NOW + 180))["live_executed"] == 0
        assert _sha(repo, "main") == base
    assert asyncio.run(tick(release))["live_executed"] == 1
    assert _sha(repo, "main") == candidate and len(client.specs) == 1
    assert _git(repo["root"] / "repo.git", "rev-list", "-1", "--parents", candidate).split() == [
        candidate,
        base,
        old_head,
    ]
    assert asyncio.run(tick(release + 60))["live_executed"] == 0
    with sqlite3.connect(path) as db:
        journal = db.execute("SELECT response_json FROM cp_effect_journal WHERE kind='git-landing'").fetchall()
        assert [json.loads(answer)["sha"] for (answer,) in journal] == [candidate]


@pytest.mark.parametrize("defer_siblings", [False, True], ids=["same-tick", "next-tick-cooldown"])
def test_acknowledged_refresh_yields_lane_slot_to_ready_fast_forward(repo, tmp_path, monkeypatch, defer_siblings):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN", "merge")
    monkeypatch.setenv("HIVE_CP_LIVE_COOLDOWN_S", "1800")
    conflict = _feature_then_main(repo, {"calc.py": "def total(xs):\n    return sum(xs) + 1\n"})
    target = _sha(repo, "main")
    _git(repo["work"], "checkout", "-qb", "ready", "main")
    ready = repo["commit"]({"ready.txt": "tested\n"}, "ready", "ready")
    _git(repo["work"], "checkout", "-qb", "extra", "main")
    extra = repo["commit"]({"extra.txt": "extra\n"}, "extra", "extra")
    live_mergetrain.set_port(_LocalPort(root=repo["root"], suite=repo["suite"]))

    class FixtureBus(runner.bus_client.HttpBusClient):
        def submit_job(self, spec):
            submitted.append(spec)
            return {"id": "refresh-child"}

    submitted = []
    client = FixtureBus(base_url="http://fixture.invalid", actor_urn="urn:fixture:cp", bus_job_rows=[])
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="repo", cap=1)
    rows = [
        _row(
            job_id=job,
            repo="repo",
            state="merge_ready",
            target_branch="main",
            head_branch=branch,
            head_sha=head,
            delivered_head=head,
            verdict_head=head,
            verified_head=head,
        )
        for job, branch, head in (("j1", "feature", conflict), ("j2", "ready", ready), ("j3", "extra", extra))
    ]

    async def tick(at, candidates):
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR IGNORE INTO loop_control (loop,mode,actions_per_hour,actions_in_window,updated_at) "
                "VALUES ('merge_train','live',10,0,?)",
                (NOW,),
            )
            await conn.commit()
            entries, _ = await runner.decide_merge_lanes(conn, candidates, now=at)
            return await runner.execute_live(conn, "merge_train", entries, candidates, client=client, now=at)

    if defer_siblings:
        assert asyncio.run(tick(NOW, rows[:1]))["live_executed"] == 1
        assert _sha(repo, "main") == target
    result = asyncio.run(tick(NOW + 60 if defer_siblings else NOW, rows))
    assert len(submitted) == 1 and submitted[0]["parent_job_id"] == "j1"
    assert _sha(repo, "main") == ready, result
    assert _sha(repo, "feature") == conflict and _sha(repo, "extra") == extra
    assert result["live_executed"] == (1 if defer_siblings else 2)
    assert asyncio.run(tick(NOW + 120, rows))["live_executed"] == 0
    with sqlite3.connect(path) as db:
        actual = db.execute("SELECT response_json FROM cp_effect_journal WHERE kind='git-landing'").fetchall()
        assert [json.loads(record)["sha"] for (record,) in actual] == [ready]


@pytest.mark.parametrize(
    ("scenario", "expected"),
    [
        ("valid", ["j2"]),
        ("duplicate_reserved", ["j2"]),
        ("wrong_branch", []),
        ("different_target", []),
        ("no_child", []),
        ("maybe_landed", []),
        ("verification_child", []),
        ("second_success", []),
        ("uncertain_failure", []),
        ("expired_failure_cooldown", []),
        ("unreadable_live", []),
        ("loop_budget_spent", []),
        ("other_repo", ["j3"]),
        ("other_target", ["j3"]),
        ("other_lane", ["j3"]),
    ],
)
def test_refresh_slot_transfers_only_with_exclusive_evidence_in_its_lane(tmp_path, monkeypatch, scenario, expected):
    path = str(tmp_path / "cp.db")
    _prepare(path, cap=1)
    actual = []
    receipt = {
        "ok": True,
        "refresh_submitted": True,
        "id": "refresh-1",
        "job_id": "j1",
        "repo": "graeae-hive",
        "branch": "hv/j1",
        "target": "main",
    }
    receipt.update(
        {
            "wrong_branch": {"branch": "hv/other"},
            "different_target": {"target": "stable"},
            "no_child": {"id": None},
            "maybe_landed": {"target_sha_after": NEW},
            "verification_child": {"merged_tree_verification_submitted": True},
        }.get(scenario, {})
    )

    async def handler(client, entry, row):
        actual.append(entry["job_id"])
        return {"ok": True, "sha": NEW}

    monkeypatch.setattr(live_registry, "handler_for", lambda loop, action: handler if action == "merge" else None)
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN", "merge")

    async def run():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop,mode,actions_per_hour,actions_in_window,window_started_at,updated_at) "
                "VALUES ('merge_train','live',?,?,?,?)",
                (1 if scenario == "loop_budget_spent" else 10, 1, NOW - 30, NOW),
            )

            async def record(ident, mode, outcome, at):
                await conn.execute(
                    "INSERT INTO decisions (id,job_id,loop,rule,action,tier,mode,inputs_json,outcome_json,created_at) "
                    "VALUES (?,'j1','merge_train','r','merge','automatic',?,'{}',?,?)",
                    (ident, mode, json.dumps(outcome), at),
                )

            await record("first", "live", {"executed": True, "response": receipt}, NOW - 1100)
            if scenario == "second_success":
                await record("other", "live", {"executed": True, "response": {}}, NOW - 20)
            if scenario == "expired_failure_cooldown":
                await record("uncertain", "dry_run", {"executed": False, "error": "timeout"}, NOW - 900)
            if scenario == "unreadable_live":
                await record("broken", "live", {"executed": True}, NOW - 20)
                await conn.execute("UPDATE decisions SET outcome_json='broken' WHERE id='broken'")
            if scenario == "uncertain_failure":
                await record("attempt", "dry_run", {"executed": False, "error": "lost acknowledgment"}, NOW - 20)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            entries, _ = await runner.decide_merge_lanes(conn, rows, now=NOW)
            if scenario == "duplicate_reserved":
                entries.insert(0, dict(entries[0]))
            if scenario.startswith("other_"):
                candidate = next(entry for entry in entries if entry["job_id"] == "j2")
                if scenario == "other_target":
                    candidate["outcome"]["target"] = candidate["_lane_candidate"]["outcome"]["target"] = "stable"
                else:
                    candidate["inputs"][{"other_repo": "repo", "other_lane": "lane"}[scenario]] = "independent"
            return await runner.execute_live(conn, "merge_train", entries, rows, client=object(), now=NOW)

    result = asyncio.run(run())
    assert actual == expected, result
    assert result["live_executed"] == len(expected)
