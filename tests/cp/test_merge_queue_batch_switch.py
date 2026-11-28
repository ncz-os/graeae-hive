import asyncio

from hive.cp import merge_queue
from hive.cp.merge_queue import train_batch_max, train_batch_mode


def test_train_batch_switch_defaults_off_and_rejects_unknown_values():
    assert train_batch_mode({}) == "off"
    assert train_batch_mode({"HIVE_CP_TRAIN_BATCH": "shadow"}) == "shadow"
    assert train_batch_mode({"HIVE_CP_TRAIN_BATCH": "live"}) == "live"
    assert train_batch_mode({"HIVE_CP_TRAIN_BATCH": "unexpected"}) == "off"


def test_train_batch_max_defaults_to_four_and_is_bounded():
    assert train_batch_max({}) == 4
    assert train_batch_max({"HIVE_CP_TRAIN_BATCH_MAX": "2"}) == 2
    assert train_batch_max({"HIVE_CP_TRAIN_BATCH_MAX": "1"}) == 2
    assert train_batch_max({"HIVE_CP_TRAIN_BATCH_MAX": "invalid"}) == 4


def test_live_batch_members_require_disjoint_files(monkeypatch):
    monkeypatch.setenv("HIVE_CP_TRAIN_BATCH", "live")

    class Port:
        def paths_disjoint(self, _repo, first, second):
            return {first, second} == {"head-a", "head-b"}

    port = Port()
    assert merge_queue.batch_member_disjoint(port, "repo", "ignored", "head-a", "head-b")
    assert not merge_queue.batch_member_disjoint(port, "repo", "ignored", "head-a", "head-overlap")


def test_shadow_mode_matches_off_handler_inputs_and_adds_annotation(monkeypatch):
    rows = [{"job_id": "j1"}, {"job_id": "j2"}]
    entries = [
        {
            "job_id": row["job_id"],
            "action": "merge",
            "tier": "automatic",
            "inputs": {"repo": "repo"},
            "outcome": {"target": "main"},
        }
        for row in rows
    ]
    monkeypatch.setattr(merge_queue.train, "is_standing_approval", lambda _inputs: False)
    monkeypatch.setattr(merge_queue.train, "tiered_review_ok", lambda _row: True)
    monkeypatch.setenv("HIVE_CP_TRAIN_BATCH", "off")
    off = merge_queue.group_entries([dict(e, inputs=dict(e["inputs"])) for e in entries], rows)
    monkeypatch.setenv("HIVE_CP_TRAIN_BATCH", "shadow")
    shadow = merge_queue.group_entries([dict(e, inputs=dict(e["inputs"])) for e in entries], rows)
    for off_entry, shadow_entry in zip(off, shadow):
        assert {k: v for k, v in shadow_entry["inputs"].items() if k != "train_batch_shadow_size"} == off_entry["inputs"]
        assert shadow_entry["inputs"]["train_batch_shadow_size"] == 2


def test_live_batch_overflow_gets_explicit_singleton_members(monkeypatch):
    rows = [{"job_id": f"j{i}"} for i in range(1, 6)]
    entries = [
        {
            "job_id": row["job_id"],
            "action": "merge",
            "tier": "automatic",
            "inputs": {"repo": "repo"},
            "outcome": {"target": "main"},
        }
        for row in rows
    ]
    monkeypatch.setattr(merge_queue.train, "is_standing_approval", lambda _inputs: False)
    monkeypatch.setattr(merge_queue.train, "tiered_review_ok", lambda _row: True)
    monkeypatch.setenv("HIVE_CP_TRAIN_BATCH", "live")
    monkeypatch.setenv("HIVE_CP_TRAIN_BATCH_MAX", "2")
    result = merge_queue.group_entries(entries, rows)
    assert [len(e["inputs"]["batch_members"]) for e in result] == [2, 2, 1, 1, 1]
    assert [m["entry"]["job_id"] for m in result[0]["inputs"]["batch_members"]] == ["j1", "j2"]
    assert [m["entry"]["job_id"] for m in result[2]["inputs"]["batch_members"]] == ["j3"]


def test_green_batch_verifies_once_then_fast_forwards(monkeypatch):
    calls = []

    class Port:
        def batch_candidate(self, _repo, _ref, _old, members):
            calls.append(("candidate", tuple(head for head, _ in members)))
            return "candidate-sha"

        def suite_green(self, _repo, _candidate):
            calls.append(("verify",))
            return True

    async def save(*_args):
        pass

    async def land(_client, _port, _repo, _target, _old, _candidate, members, _state, *, fast=False):
        calls.append(("ff", [m["entry"]["job_id"] for m in members], fast))
        return {"ok": True}

    monkeypatch.setattr(merge_queue, "save", save)
    monkeypatch.setattr(merge_queue, "land", land)
    members = [
        {"entry": {"job_id": f"j{i}"}, "row": {"head_sha": f"h{i}", "head_branch": f"b{i}"}}
        for i in (1, 2)
    ]
    state = {"batch": {"groups": [members]}}
    result = asyncio.run(merge_queue.verify_group(object(), Port(), "repo", "main", "old", state, members))
    assert result["ok"]
    assert calls.count(("verify",)) == 1
    assert calls[-1] == ("ff", ["j1", "j2"], False)


def test_red_singleton_records_breaking_row_for_one_at_a_time_fallback(monkeypatch):
    calls = []

    class Port:
        def batch_candidate(self, _repo, _ref, _old, _members):
            return "red-candidate"

        def suite_green(self, _repo, _candidate):
            calls.append("verify")
            return False

    async def save(*_args):
        pass

    def refresh(*_args, **kwargs):
        calls.append(kwargs["job_id"])
        return {"merged_tree": "red"}

    monkeypatch.setattr(merge_queue, "save", save)
    monkeypatch.setattr(merge_queue.train, "_submit_refresh", refresh)
    member = {"entry": {"job_id": "breaking-row", "inputs": {}}, "row": {"head_sha": "h", "head_branch": "b"}}
    state = {"batch": {"groups": [[member]]}}
    result = asyncio.run(merge_queue.verify_group(object(), Port(), "repo", "main", "old", state, [member]))
    assert result["merged_tree"] == "red"
    assert calls == ["verify", "breaking-row"]
    assert state["last_breaking_row"] == "breaking-row"
