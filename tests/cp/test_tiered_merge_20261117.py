"""Tiered merge queue regressions with fake ports and disposable local Git fixtures."""

import asyncio

import pytest

from hive.cp import live_mergetrain as train
from hive.cp import live_registry
from tests.cp import test_merge_port_shell_20261111 as shell_tests
from tests.cp.test_merge_lane_lease_20261116 import (
    CAND,
    HEAD,
    OLD,
    REPO,
    TARGET,
    Client,
    Port,
    _entry,
    _row,
)
from tests.cp.test_merge_port_shell_20261111 import _HostPort, _shell


def run(awaitable):
    return asyncio.run(awaitable)


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.setenv("HIVE_CP_MERGE_VERIFY_MODE", "tiered")
    # Other fake ports reuse these synthetic SHAs for conflicting trees. Each test owns its cache.
    monkeypatch.setattr(train, "_LANE_LEASE", {})
    monkeypatch.setattr(train, "_CLEAN_CACHE", {})
    monkeypatch.setattr(train, "_REFRESH_SUBMITTED", {})
    monkeypatch.setattr(train, "_PORT", None)
    yield


def test_mode_defaults_off_and_requires_exact_value(monkeypatch):
    monkeypatch.delenv("HIVE_CP_MERGE_VERIFY_MODE")
    assert not train.tiered_enabled()
    monkeypatch.setenv("HIVE_CP_MERGE_VERIFY_MODE", "true")
    assert not train.tiered_enabled()


def test_changed_paths_use_merge_base_and_both_real_diff_sets():
    port = train.SshMergePort(host="unused")
    calls = []

    def git(repo, *args):
        calls.append(args)
        if args[0] == "merge-base":
            return OLD
        return "src/one.py\n" if args[-1] == HEAD else "src/two.py\n"

    port._git = git
    assert port.paths_disjoint(REPO, CAND, HEAD)
    assert calls == [
        ("merge-base", CAND, HEAD),
        ("diff", "--name-only", "--no-renames", OLD, HEAD),
        ("diff", "--name-only", "--no-renames", OLD, CAND),
    ]


def test_overlap_and_unknown_paths_never_fast_path():
    port = train.SshMergePort(host="unused")
    port._git = lambda repo, *args: OLD if args[0] == "merge-base" else "same.py"
    assert not port.paths_disjoint(REPO, CAND, HEAD)


def test_strict_review_rejects_missing_and_stale_evidence():
    assert not train.tiered_review_ok(_row("j1"))
    row = {
        "head_sha": HEAD,
        "verdict_head": OLD,
        "review_verdict": "approve",
        "author_model": "gpt-6.2-astra",
        "review_model": "gemini-4-argon",
    }
    assert not train.tiered_review_ok(row)


def test_fast_forward_does_not_create_verify_child_in_off_mode(monkeypatch):
    monkeypatch.setenv("HIVE_CP_MERGE_VERIFY_MODE", "off")
    port, client = Port(), Client()
    port.is_ancestor = lambda *a: True
    port.fast_forward = lambda repo, target, head, old: head
    train.set_port(port)
    assert run(train.merge(client, _entry("j1"), _row("j1")))["sha"] == HEAD
    assert client.specs == []


def test_protected_target_is_still_refused():
    train.set_port(Port())
    with pytest.raises(live_registry.Refused, match="protected_target"):
        run(train.merge(Client(), _entry("j1", target="rollout/prod"), _row("j1")))


def approved(job, head=HEAD):
    return {
        **_row(job, head),
        "repo": REPO,
        "base_branch": TARGET,
        "review_verdict": "approve",
        "verdict_head": head,
        "author_model": "gpt-6.2-astra",
        "review_model": "gemini-4-argon",
    }


class QueuePort(Port):
    def paths_disjoint(self, *args):
        return self.disjoint

    disjoint = False

    def batch_candidate(self, repo, ref, old, members):
        import hashlib

        candidate = hashlib.sha1((old + repr(members)).encode()).hexdigest()
        self.ancestry = getattr(self, "ancestry", set()) | {(old, candidate)}
        return candidate

    def is_ancestor(self, repo, old, head):
        return (old, head) in getattr(self, "ancestry", set())

    def fast_forward(self, repo, target, head, old):
        assert old == self.target
        self.landed.append(head)
        self.target = head
        return head


@pytest.fixture
def queue(monkeypatch):
    import copy

    from hive.cp import merge_queue as q

    state = {}

    async def load(client, repo, target):
        return copy.deepcopy(state)

    async def save(client, repo, target, value):
        state.clear()
        state.update(copy.deepcopy(value))

    monkeypatch.setattr(q, "load", load)
    monkeypatch.setattr(q, "save", save)
    monkeypatch.setattr(train, "tiered_review_ok", lambda row: row.get("review_verdict") == "approve")
    port, client = QueuePort(), Client(rows=[])
    train.set_port(port)
    return q, port, client, state


def batch_entry(n=3):
    entry = _entry("j0")
    entry["inputs"]["batch_members"] = [
        {"entry": _entry(f"j{i}"), "row": approved(f"j{i}", str(i + 1) * 40)} for i in range(n)
    ]
    return entry


def test_disjoint_fast_path_lands_with_zero_children(queue):
    q, port, client, state = queue
    port.disjoint = True
    out = run(train.merge(client, _entry("j1"), approved("j1")))
    assert out["sha"] and out["tiered_fast_path"]
    assert client.specs == [] and len(port.landed) == 1
    assert state["last"]["sha"] == out["sha"]


def test_three_overlapping_jobs_verify_once_land_once_and_resume(queue):
    q, port, client, state = queue
    entry = batch_entry()
    port.suites.update({str(i + 1) * 40: True for i in range(3)})
    out = run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert len(client.specs) == 1
    assert client.specs[0]["idempotency_key"].startswith(f"verify-merged-batch:{REPO}:{TARGET}:")
    assert out["verification_members"] == ["j0", "j1", "j2"]
    train._LANE_LEASE.clear()  # restart loses only process-local hints
    port.suites[out["candidate_sha"]] = True
    out = run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert out["merged_via_batch"] == ["j0", "j1", "j2"]
    assert len(port.landed) == 1 and len(client.specs) == 1


def test_red_batch_bisects_before_refreshing_member(queue):
    q, port, client, state = queue
    entry = batch_entry()
    port.suites.update({str(i + 1) * 40: True for i in range(3)})
    out = run(train.merge(client, entry, approved("j0", "1" * 40)))
    port.suites[out["candidate_sha"]] = False
    out = run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert out["verification_members"] == ["j0"]
    assert len(client.specs) == 2 and not port.landed


def test_unknown_member_cap_refuses_without_submission(queue):
    q, port, client, state = queue
    entry = batch_entry(1)
    entry["inputs"]["batch_members"][0]["entry"]["inputs"]["merged_verifications_24h"] = None
    port.suites["1" * 40] = True
    with pytest.raises(live_registry.Refused, match="verification_cap"):
        run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert not client.specs


def test_post_merge_debounce_and_red_hold(queue, monkeypatch):
    q, port, client, state = queue
    port.disjoint = True
    monkeypatch.setattr(q.time, "time", lambda: 1000)
    landed = run(train.merge(client, _entry("j1"), approved("j1")))
    assert run(q.post_merge(client, REPO, TARGET, now=1299))["debounced"]
    assert not client.specs
    out = run(q.post_merge(client, REPO, TARGET, now=1300))
    assert len(client.specs) == 1
    run(q.post_merge(client, REPO, TARGET, now=1301))
    assert len(client.specs) == 1
    port.suites[landed["sha"]] = False
    out = run(q.post_merge(client, REPO, TARGET, now=1302))
    assert out["lane_hold"] and out["suspect"]["members"] == ["j1"]
    assert out["question"]
    with pytest.raises(live_registry.Refused, match="post_merge_red"):
        run(train.merge(client, _entry("j2"), approved("j2")))


def test_fast_forward_is_not_blocked_by_exhausted_merged_verify_budget():
    port = Port()
    port.is_ancestor = lambda *a: True
    train.set_port(port)
    assert not train.needs_merged_verification(REPO, TARGET, approved("j1"))


def test_tiered_batch_rejects_an_old_standing_approval(queue):
    q, port, client, state = queue
    entry = batch_entry()
    port.suites.update({str(i + 1) * 40: True for i in range(3)})
    entry["inputs"]["batch_members"][0]["entry"]["inputs"]["standing_approval"] = True
    with pytest.raises(live_registry.Refused, match="standing_merge_requires_single_job"):
        run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert not client.specs


def test_post_merge_does_not_reuse_premerge_green_cache(queue):
    q, port, client, state = queue
    port.disjoint = True
    out = run(train.merge(client, _entry("j1"), approved("j1")))
    port.suites[out["sha"]] = True
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    assert run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 301))["verification_open"]
    assert "checked" not in state


def test_post_merge_red_emits_operator_ask_through_verifier_decider(queue, monkeypatch):
    q, port, client, state = queue
    state.update(
        last={"sha": CAND, "members": ["j1"]},
        hold={"lane_hold": True, "reason": "post_merge_red", "question": "Inspect j1?"},
    )

    class Repository:
        async def merge_queue_lanes(self, conn):
            return [(REPO, TARGET)]

    monkeypatch.setattr(q, "repository", lambda client: Repository())
    entries = run(q.post_decisions(None, now=1000))
    assert entries[0]["action"] == "ask_human"
    assert entries[0]["outcome"]["question"] == "Inspect j1?"


def test_post_merge_autorevert_defaults_off_and_is_guarded(queue, monkeypatch):
    q, port, client, state = queue
    state.update(last={"sha": CAND, "old": OLD, "members": ["j1"], "at": 1}, post={"sha": CAND, "submitted_at": 2})
    port.target = CAND
    port.suites[CAND] = False
    out = run(q.post_merge(client, REPO, TARGET, now=300))
    assert not port.landed
    state.pop("hold")
    monkeypatch.setenv("HIVE_CP_POST_MERGE_AUTOREVERT", "1")
    port.revert_candidate = lambda *a: "f" * 40
    port.ancestry = {(CAND, "f" * 40)}
    out = run(q.post_merge(client, REPO, TARGET, now=301))
    assert out["reverted_sha"] == "f" * 40 and state["hold"]


def test_repository_state_survives_new_client_and_rejects_stale_writer(tmp_path):
    from types import SimpleNamespace

    import aiosqlite

    from hive.cp import merge_queue as q
    from hive.persistence import get_hive_repository

    async def scenario():
        repository = get_hive_repository("sqlite", db_path=str(tmp_path / "unused.db"))
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            client = SimpleNamespace(merge_queue_connection=conn, merge_queue_repository=repository)
            state = await q.load(client, REPO, TARGET)
            state["hold"] = {"reason": "red"}
            await q.save(client, REPO, TARGET, state)
            await conn.commit()
            stale = dict(state)
            state["last"] = {"sha": CAND}
            await q.save(client, REPO, TARGET, state)
            await conn.commit()
            with pytest.raises(RuntimeError, match="concurrently"):
                await q.save(client, REPO, TARGET, stale)
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            client = SimpleNamespace(merge_queue_connection=conn, merge_queue_repository=repository)
            state = await q.load(client, REPO, TARGET)
            assert state["hold"]["reason"] == "red" and state["last"]["sha"] == CAND

    run(scenario())


def test_deterministic_candidate_bytes_ignore_clock_and_have_all_parents():
    port = train.SshMergePort(host="unused")
    bodies = []

    def command(repo, *args, input_text=None):
        import hashlib

        assert args == ("hash-object", "-t", "commit", "-w", "--stdin")
        bodies.append(input_text)
        return 0, hashlib.sha1(input_text.encode()).hexdigest(), ""

    port._run = command
    one = port.deterministic_commit(REPO, CAND, [OLD, HEAD], "batch")
    two = port.deterministic_commit(REPO, CAND, [OLD, HEAD], "batch")
    assert one == two
    assert f"parent {OLD}\nparent {HEAD}\n" in bodies[0]


# Use the real port through the forced-command parser on disposable test repositories.
@pytest.fixture
def bare(tmp_path, monkeypatch):
    return shell_tests.bare.__wrapped__(tmp_path, monkeypatch)


def test_real_changed_path_sets_and_deterministic_batch_restart(bare):
    root, old, head = bare["root"], bare["main"], bare["feature"]
    port = _HostPort(host="local", root=str(root))
    assert port.paths_disjoint("repo", old, head)
    ref = "hive-merge/batch-test"
    candidate = port.batch_candidate("repo", ref, old, [(head, "feature")])
    assert port._parents("repo", candidate) == [old, head]
    port.drop_candidate("repo", ref, candidate)
    resumed = _HostPort(host="local", root=str(root)).batch_candidate("repo", ref, old, [(head, "feature")])
    assert resumed == candidate
    assert port.current("repo", "main") == old


def test_real_overlapping_paths_are_not_disjoint(bare):
    root, old, head = bare["root"], bare["main"], bare["feature"]
    port = _HostPort(host="local", root=str(root))
    # Build two diverging commits with the same real changed-path set (main.txt).
    base = port._git("repo", "merge-base", old, head)
    tree = port._git("repo", "rev-parse", f"{old}^{{tree}}")
    left = port.deterministic_commit("repo", tree, [base], "left")
    right = port.deterministic_commit("repo", tree, [base], "right")
    assert not port.paths_disjoint("repo", left, right)


def test_hash_object_contract_rejects_arbitrary_types_and_options(bare):
    root = bare["root"]
    prefix = f"git --git-dir={root}/repo.git hash-object "
    for args in ("-t blob -w --stdin", "-t commit -w /etc/passwd", "--literally -t commit -w --stdin"):
        assert _shell(root, prefix + args).returncode == 126


def test_verification_counter_charges_members_once_not_waiters():
    import json

    from hive.cp import runner

    class Cursor:
        async def fetchall(self):
            return [
                (
                    "j1",
                    json.dumps(
                        {
                            "executed": True,
                            "response": {
                                "merged_tree_verification_submitted": True,
                                "verification_members": ["j1", "j2", "j2", "j3"],
                            },
                        }
                    ),
                ),
                ("waiter", json.dumps({"executed": False, "live_refused": "lane_candidate_busy"})),
            ]

    class Connection:
        async def execute(self, *a):
            return Cursor()

    assert run(runner.merged_verifications(Connection(), now=1000)) == {"j1": 1, "j2": 1, "j3": 1}


def test_strict_review_enforces_floor_and_non_author(monkeypatch):
    from hive import review_policy, review_queue

    row = approved("j1")
    monkeypatch.setattr(review_policy, "strength", lambda m: {"gemini-4-argon": 0.9, "gpt-6.2-astra": 0.95}.get(m))
    monkeypatch.setattr(review_policy, "tier_of", lambda r: "heavy")
    monkeypatch.setattr(review_queue, "family_of", lambda m: str(m))
    assert train.tiered_review_ok(row)
    row["review_model"] = "gpt-6.2-astra"
    assert not train.tiered_review_ok(row)
    row["review_model"] = "unknown"
    assert not train.tiered_review_ok(row)


def test_candidate_ancestry_must_be_proven_before_cas(queue):
    q, port, client, state = queue
    port.disjoint = True
    port.is_ancestor = lambda *a: False
    with pytest.raises(live_registry.Refused, match="candidate_ancestry_unproven"):
        run(train.merge(client, _entry("j1"), approved("j1")))
    assert not port.landed


def test_cas_conflict_clears_batch_for_rebuild_next_tick(queue):
    q, port, client, state = queue
    port.disjoint = True

    def conflict(*args):
        raise train.MergeConflict("target moved")

    port.fast_forward = conflict
    with pytest.raises(live_registry.Refused, match="cas_conflict"):
        run(train.merge(client, _entry("j1"), approved("j1")))
    assert "intent" not in state and "batch" not in state


def test_secret_gate_checks_actual_candidate(queue):
    q, port, client, state = queue
    port.disjoint = True
    port.secrets_clean = lambda repo, base, head: head == HEAD
    with pytest.raises(live_registry.Refused, match="secret_gate_not_clean"):
        run(train.merge(client, _entry("j1"), approved("j1")))
    assert not port.landed


def test_conflicting_batch_member_is_skipped_and_not_charged(queue):
    q, port, client, state = queue
    original = port.batch_candidate

    def candidate(repo, ref, old, members):
        if any(head == "2" * 40 for head, branch in members):
            raise train.MergeConflict("conflict")
        return original(repo, ref, old, members)

    port.batch_candidate = candidate
    port.suites.update({str(i + 1) * 40: True for i in range(3)})
    out = run(train.merge(client, batch_entry(), approved("j0", "1" * 40)))
    assert out["verification_members"] == ["j0", "j2"]


def test_post_merge_exact_child_green_completes_check(queue):
    q, port, client, state = queue
    port.disjoint = True
    out = run(train.merge(client, _entry("j1"), approved("j1")))
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    client.bus_job_rows = [
        {
            "id": state["post"]["child_id"],
            "status": "done",
            "result": {
                "head_sha": out["sha"],
                "tests_base": {"passed": 10, "failed": 0},
                "tests_head": {"passed": 10, "failed": 0},
            },
        }
    ]
    assert run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 301))["idle"]
    assert state["checked"] == out["sha"] and "post" not in state


def test_pending_batch_verdict_can_land_at_verification_cap(queue):
    q, port, client, state = queue
    entry = batch_entry(1)
    port.suites["1" * 40] = True
    first = run(train.merge(client, entry, approved("j0", "1" * 40)))
    member = entry["inputs"]["batch_members"][0]
    member["entry"]["inputs"]["merged_verifications_24h"] = train.merged_verify_cap()
    port.suites[first["candidate_sha"]] = True
    assert run(train.merge(client, entry, approved("j0", "1" * 40)))["sha"] == first["candidate_sha"]
    assert len(client.specs) == 1


def test_cap_decider_allows_reading_pending_batch_verdict(queue):
    q, port, client, state = queue
    state["batch"] = {"old": OLD, "groups": []}
    assert not run(train.verification_cap_blocks(None, REPO, TARGET, approved("j1")))


def test_batch_completes_every_open_member_with_batch_evidence(queue):
    q, port, client, state = queue
    entry = batch_entry(3)
    port.suites.update({str(i + 1) * 40: True for i in range(3)})
    for member in entry["inputs"]["batch_members"]:
        member["row"]["status"] = "needs-review"
    closed = []

    def close(ids, status, reason, **kwargs):
        closed.append((ids, status, kwargs))
        return {"ok": ids}

    client.reclassify = close
    first = run(train.merge(client, entry, approved("j0", "1" * 40)))
    port.suites[first["candidate_sha"]] = True
    run(train.merge(client, entry, approved("j0", "1" * 40)))
    assert [ids[0] for ids, _, _ in closed] == ["j0", "j1", "j2"]
    assert all(k["fields"]["merged_via_batch"] == ["j0", "j1", "j2"] for _, _, k in closed)


def test_post_merge_check_coalesces_new_landings_until_open_child_finishes(queue):
    q, port, client, state = queue
    port.disjoint = True
    first = run(train.merge(client, _entry("j1"), approved("j1")))
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    second_head = "d" * 40
    port.suites[second_head] = True
    run(train.merge(client, _entry("j2"), approved("j2", second_head)))
    assert run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))["verification_open"]
    assert len(client.specs) == 1
    assert state["post"]["sha"] == first["sha"]


@pytest.mark.parametrize("terminal", ["red", "failed"])
@pytest.mark.parametrize("legacy", [False, True])
def test_late_post_merge_failure_targets_original_landing(queue, monkeypatch, terminal, legacy):
    q, port, client, state = queue
    port.disjoint = True
    monkeypatch.setenv("HIVE_CP_POST_MERGE_AUTOREVERT", "1")
    first = run(train.merge(client, _entry("j1"), approved("j1")))
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    if legacy:
        state["post"] = {k: state["post"][k] for k in ("sha", "landing", "submitted_at", "child_id")}
    child_id = state["post"]["child_id"]
    second = run(train.merge(client, _entry("j2"), approved("j2", "d" * 40)))
    if terminal == "red":
        port.suites[first["sha"]] = False
    else:
        client.bus_job_rows = [{"id": child_id, "status": "failed"}]

    def unexpected_revert(*args):
        pytest.fail("a verification of the first landing tried to revert the second")

    port.revert_candidate = unexpected_revert
    hold = run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 301))
    assert hold["lane_hold"] and port.target == second["sha"]
    assert first["sha"] in hold["question"] and "j2" not in hold["question"]
    assert hold["suspect"]["members"] == ([] if legacy else ["j1"])

    class Repository:
        async def merge_queue_lanes(self, conn):
            return [(REPO, TARGET)]

    monkeypatch.setattr(q, "repository", lambda client: Repository())
    (decision,) = run(q.post_decisions(None, now=2000))
    assert decision["action"] == "ask_human"
    assert decision["job_id"] == (child_id if legacy else "j1")


def test_post_merge_red_at_different_checked_tip_cannot_revert_landing(queue, monkeypatch):
    q, port, client, state = queue
    port.disjoint = True
    monkeypatch.setenv("HIVE_CP_POST_MERGE_AUTOREVERT", "1")
    landed = run(train.merge(client, _entry("j1"), approved("j1")))
    external = "e" * 40
    port.target = external
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    # The external revision that the child tested is red. The lane has since returned to the landing.
    port.target = landed["sha"]
    port.suites[external] = False
    hold = run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 301))
    assert hold["lane_hold"] and hold["suspect"]["sha"] == landed["sha"]
    assert external in hold["question"]
    assert port.landed == [landed["sha"]]


def test_rename_source_is_in_the_real_changed_path_set(bare):
    root, work = bare["root"], bare["work"]
    port = _HostPort(host="local", root=str(root))
    base = port._git("repo", "merge-base", bare["main"], bare["feature"])
    git = shell_tests._git
    git(work, "checkout", "-q", "-b", "rename", base)
    (work / "a.txt").rename(work / "renamed.txt")
    git(work, "add", "-A")
    renamed = bare["commit"]("renamed.txt", "one\n", "rename")
    git(work, "push", "-q", "origin", "rename")
    git(work, "checkout", "-q", "-b", "edit", base)
    edited = bare["commit"]("a.txt", "changed\n", "edit")
    git(work, "push", "-q", "origin", "edit")
    assert port.merge_clean("repo", edited, renamed)
    assert not port.paths_disjoint("repo", edited, renamed)


def test_changed_path_output_preserves_significant_filename_whitespace(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(
        train.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(returncode=0, stdout=" leading.py\ntrailing.py \n", stderr=""),
    )
    port = train.SshMergePort(host="unused")
    code, output, error = port._run(REPO, "diff", "--name-only", "--no-renames", OLD, HEAD)
    assert code == 0 and output.splitlines() == [" leading.py", "trailing.py "]


@pytest.mark.parametrize("landing_sha", [HEAD, CAND])
def test_restart_after_target_cas_settles_without_relanding_or_reverification(queue, landing_sha):
    q, port, client, state = queue
    state["intent"] = {"sha": landing_sha, "old": OLD, "members": ["j1"], "at": 1}
    port.target = landing_sha
    port.ancestry = {(HEAD, landing_sha)}
    if landing_sha == CAND:
        port.suites[HEAD] = None  # verification can expire after a successful landing
    out = run(train.merge(client, _entry("j1"), approved("j1")))
    assert out["merged_settled"] and out["expected_old"] == landing_sha
    assert not port.landed and not client.specs


def test_failed_post_merge_child_holds_and_asks_instead_of_waiting_forever(queue):
    q, port, client, state = queue
    port.disjoint = True
    run(train.merge(client, _entry("j1"), approved("j1")))
    run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 300))
    client.bus_job_rows = [{"id": state["post"]["child_id"], "status": "failed"}]
    out = run(q.post_merge(client, REPO, TARGET, now=state["pending_since"] + 301))
    assert out["lane_hold"] and out["question"]
    assert out["reason"] == "post_merge_verification_failed"
