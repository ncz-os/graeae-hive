"""S7: a run that recorded commits but never pushed them gets a same-branch redo (2026-11-07).

The doctor's lost-work continuation had no loop. The disposition rule decides
only on an explicit ``pushed: false`` with commits recorded; the executor
submits a fresh job on the SAME branch, never a sibling, lane B excluded,
and pins the redo to the recorded head.

Review 2026-11-08: the single-retry limit is STRUCTURED. The decision carries
``redo_head`` in its inputs and the handler counts the (job, head) redo
children from the tick's own ``GET /v1/jobs`` snapshot -- the job's
description text is rewritable, so it cannot carry the cap (a row edited to
lose the marker while keeping ``pushed: false`` must not chain redos).
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import disposition, live_continuations, live_registry, runner

HEAD = "a" * 40
#: the tip the git host still holds (live 01a1b7c4: remote b2afd4b2, lost head 9f4ec6f7)
REMOTE = "d" * 40
TASK = "Implement the widget and its tests."


def _original(**extra):
    """The original bus row: its task text and the remote tip the run recorded."""
    job = {
        "id": "j1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "main",
        "description": TASK,
        "result": {"pushed": False, "remote_verified": False, "remote_sha": REMOTE, "head_sha": HEAD},
    }
    job.update(extra)
    return job


def _row(**extra):
    row = {
        "job_id": "j1",
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "main",
        "head_sha": HEAD,
        "pushed": False,
        "has_commits": True,
        "kind": "build:zeroclaw",
    }
    row.update(extra)
    return row


def _entry(**extra):
    entry = {"job_id": "j1", "rule": disposition.RULE_UNPUSHED_HEAD, "inputs": {"redo_head": HEAD}}
    entry.update(extra)
    return entry


class Client:
    actor_urn = "urn:agent:test:cp"

    def __init__(self, jobs=None, original=None):
        self.specs = []
        self.bus_job_rows = {"jobs": [original or _original(), *(jobs or [])]}

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "redo-1"}


class ClientWithoutSnapshot:
    """A client that never reads the bus jobs (the port has no read)."""

    actor_urn = "urn:agent:test:cp"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "redo-1"}


def _redo_child(job_id="j1", head=HEAD, **extra):
    child = {
        "id": "redo-child",
        "parent_job_id": job_id,
        "idempotency_key": live_continuations.redo_key(job_id, head),
    }
    child.update(extra)
    return child


# ---------------------------------------------------------------------------
# The decision: explicit pushed=false with commits, lane B excluded, and no
# string match on the description (that text is rewritable and proves nothing).
# ---------------------------------------------------------------------------


def test_an_explicit_unpushed_head_is_a_redo():
    decision = disposition.unpushed_head_decision(_row())
    assert decision["action"] == disposition.ACT_REDO_SAME_BRANCH
    assert decision["rule"] == disposition.RULE_UNPUSHED_HEAD


@pytest.mark.parametrize("extra", [{"pushed": True}, {"pushed": None}, {"has_commits": False}, {"head_branch": ""}])
def test_only_an_explicit_false_with_commits_counts(extra):
    assert disposition.unpushed_head_decision(_row(**extra)) is None


@pytest.mark.parametrize(
    "repo",
    [
        "riskyeats",
        "etlantis",
        "calliope",
        "owner/riskyeats",
        "owner/riskyeats.git",
        "ssh://git@host/owner/calliope.git",
        "git@host:owner/etlantis.git",
        "https://gitlab.example/owner/riskyeats",
    ],
)
def test_lane_b_is_never_redo_however_the_repo_is_written(repo):
    assert disposition.unpushed_head_decision(_row(repo=repo)) is None


def test_lane_b_flag_still_excludes():
    assert disposition.unpushed_head_decision(_row(lane_b_excluded=True)) is None


def test_a_rewritable_description_cannot_carry_the_single_retry_limit():
    """The decision no longer reads the description: a row edited to lose the
    redo marker while keeping pushed=false / has_commits still DECIDES (the cap
    is enforced later, on the child's structured identity)."""
    row = _row(description="an unrelated delivery preamble")
    assert disposition.unpushed_head_decision(row) is not None
    row = _row(description="REDO on the same branch hv/x")
    assert disposition.unpushed_head_decision(row) is not None


def test_the_tick_emits_the_redo_decision(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [_row()], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    assert decisions and decisions[0]["action"] == disposition.ACT_REDO_SAME_BRANCH
    assert decisions[0]["rule"] == disposition.RULE_UNPUSHED_HEAD
    # the structured identity of the state being redone, carried in the inputs
    assert decisions[0]["inputs"]["redo_head"] == HEAD


# ---------------------------------------------------------------------------
# The handler: same branch, pinned head, one attempt per (job, head), lane B
# excluded, kill switch.
# ---------------------------------------------------------------------------


def test_the_handler_submits_on_the_same_branch_pinned_to_the_head():
    client = Client()
    assert asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row())) == {"id": "redo-1"}
    spec = client.specs[0]
    assert spec["head_branch"] == "hv/x"
    assert spec["base_branch"] == "main"
    assert spec["parent_job_id"] == "j1"
    # The redo is pinned to the recorded head: the spec carries it, and the
    # idempotency key ends in the full sha -- two events on different heads of
    # the same job never coalesce onto one slot.
    # The lost head is the state redone (the idempotency key names it), but the
    # git host never had it: the job starts from the remote tip the run
    # recorded, and the brief says so and carries the original task verbatim
    # (2026-11-11: "verify it is still at <lost head>" could only stop).
    assert spec["head_sha"] == REMOTE
    assert spec["idempotency_key"] == live_continuations.redo_key("j1", HEAD)
    assert HEAD in spec["description"] and REMOTE in spec["description"]
    assert spec["description"].endswith("Original task, verbatim:\n" + TASK)


@pytest.mark.parametrize(
    "jobs",
    [
        [],  # fresh: no child yet
        [_redo_child(job_id="j2")],  # a child of a DIFFERENT job is no proof
        [_redo_child(head="b" * 40)],  # a redo of a DIFFERENT head of the same job
        [{"id": "other", "parent_job_id": "j1", "idempotency_key": "verify:j1:x"}],  # a non-redo child
    ],
)
def test_the_handler_submits_when_no_child_of_this_state_exists(jobs):
    client = Client(jobs=jobs)
    assert asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row())) == {"id": "redo-1"}
    assert len(client.specs) == 1


def test_the_handler_refuses_when_a_redo_child_already_exists():
    """One same-branch retry per (job, head), proven by the child's structured
    identity (parent_job_id + idempotency key) -- not by any text on the row."""
    client = Client(jobs=[_redo_child()])
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "redo_already_attempted"
    assert client.specs == []


def test_the_handler_refuses_without_a_jobs_snapshot():
    client = ClientWithoutSnapshot()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "no_jobs_snapshot"
    assert client.specs == []


def test_a_missing_head_sha_is_refused_not_submitted():
    """Neither the row nor the decision may carry the head: the row's sha is
    the unpushed run's, and the decision's ``redo_head`` is what the cap
    counts by. Without it there is no state to pin the redo to."""
    client = Client()
    entry = {"job_id": "j1", "rule": disposition.RULE_UNPUSHED_HEAD, "inputs": {}}
    for extra in ({"head_sha": None}, {"head_sha": ""}):
        client.specs.clear()
        with pytest.raises(live_registry.Refused) as exc:
            asyncio.run(live_continuations.redo_same_branch(client, entry, _row(**extra)))
        assert str(exc.value) == "no_head_sha"
        assert client.specs == []


def test_a_disagreement_between_decision_and_row_head_is_refused():
    """The decision and the row must name the SAME state: two different heads
    mean the row moved (or the inputs are stale) and the redo cannot know
    which one to pin to."""
    client = Client()
    entry = _entry(inputs={"redo_head": "c" * 40})
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, entry, _row()))
    assert str(exc.value) == "head_mismatch"
    assert client.specs == []


def test_the_handler_refuses_lane_b_and_the_kill_switch(monkeypatch):
    client = Client()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row(repo="calliope")))
    assert str(exc.value) == "lane_b_excluded"
    monkeypatch.setenv("HIVE_CP_LIVE_REDO", "0")
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "redo_disabled"
    assert client.specs == []


def test_the_spec_refuses_without_a_head_sha():
    entry = {"job_id": "j1", "rule": disposition.RULE_UNPUSHED_HEAD, "inputs": {}}
    for extra in ({"head_sha": None}, {"head_sha": ""}):
        with pytest.raises(live_registry.Refused) as exc:
            live_continuations.redo_spec(entry, _row(**extra))
        assert str(exc.value) == "no_head_sha"


def test_redo_key_identifies_the_state():
    assert live_continuations.redo_key("j1", HEAD) == f"cp-redo:j1:{HEAD}"
    # a different head of the same job is a different state: a different key
    assert live_continuations.redo_key("j1", "b" * 40) != live_continuations.redo_key("j1", HEAD)
    assert live_continuations.redo_key("j2", HEAD) != live_continuations.redo_key("j1", HEAD)


def test_redo_attempts_counts_only_children_of_this_state():
    assert live_continuations.redo_attempts({"jobs": []}, "j1", HEAD) == 0
    assert live_continuations.redo_attempts({"jobs": [_redo_child()]}, "j1", HEAD) == 1
    assert live_continuations.redo_attempts({"jobs": [_redo_child(), _redo_child(id="x")]}, "j1", HEAD) == 2
    # a child of a different job, a different head, or a non-redo child: no count
    assert live_continuations.redo_attempts({"jobs": [_redo_child(job_id="j2")]}, "j1", HEAD) == 0
    assert live_continuations.redo_attempts({"jobs": [_redo_child(head="b" * 40)]}, "j1", HEAD) == 0
    assert (
        live_continuations.redo_attempts(
            {"jobs": [{"id": "other", "parent_job_id": "j1", "idempotency_key": "verify:j1:x"}]}, "j1", HEAD
        )
        == 0
    )
    # no snapshot: unknown, not zero
    assert live_continuations.redo_attempts(None, "j1", HEAD) is None
    assert live_continuations.redo_attempts({"jobs": "nope"}, "j1", HEAD) is None
    assert live_continuations.redo_attempts({"other": []}, "j1", HEAD) is None
    # the tick's snapshot (``BusReads.bus_job_rows``) IS a list: it counts too
    # (2026-11-11: reading only the mapping refused every live redo)
    assert live_continuations.redo_attempts([_redo_child()], "j1", HEAD) == 1


def test_the_handler_is_registered():
    assert live_registry.handler_for("disposition", disposition.ACT_REDO_SAME_BRANCH) is not None


# ---------------------------------------------------------------------------
# Kept from the integrate side of the merge (2026-11-08): the legacy-sibling
# guard, the runtime exclusion list, and the shared description prefix (the
# pinned-head text above still starts with it).
# ---------------------------------------------------------------------------


def test_the_redo_description_carries_the_shared_prefix():
    client = Client()
    assert asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row())) == {"id": "redo-1"}
    assert client.specs[0]["description"].startswith(disposition.REDO_DESCRIPTION_PREFIX)


def test_a_sibling_branch_is_not_redone():
    assert disposition.unpushed_head_decision(_row(head_branch="hv/x-r2")) is None


def test_the_runtime_exclusion_list_is_honored(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_EXCLUDE_REPOS", "customlane")
    assert disposition.unpushed_head_decision(_row(repo="customlane")) is None


# ---------------------------------------------------------------------------
# 2026-11-11 doctor port (retirement rows 8/23): the production client, the
# remote tip, the original task, the live sibling, and the doctor's predicate.
# ---------------------------------------------------------------------------


class SeamClient:
    """The production shape (``HttpBusClient``): a ``list_jobs`` read seam, no snapshot."""

    actor_urn = "urn:agent:test:cp"

    def __init__(self, children=None, original=None, fail=False):
        self.specs = []
        self.paths = []
        self.children = children or []
        self.original = original if original is not None else _original()
        self.fail = fail

    def list_jobs(self, path):
        self.paths.append(path)
        if self.fail:
            raise RuntimeError("bus down")
        if path.startswith("/v1/jobs?parent_job_id="):
            return {"jobs": list(self.children)}
        if path.startswith("/v1/jobs/"):
            return dict(self.original)
        return {}

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "redo-1"}


def test_the_production_client_redoes_through_its_read_seam():
    client = SeamClient()
    assert asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row())) == {"id": "redo-1"}
    assert "/v1/jobs?parent_job_id=j1&limit=200" in client.paths
    assert "/v1/jobs/j1" in client.paths
    assert client.specs[0]["head_sha"] == REMOTE


def test_the_production_client_counts_children_from_the_listing():
    client = SeamClient(children=[_redo_child()])
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "redo_already_attempted"
    assert client.specs == []


def test_an_unreadable_listing_refuses():
    client = SeamClient(fail=True)
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) in {"no_original_task", "no_jobs_snapshot"}
    assert client.specs == []


def test_a_redo_without_the_original_task_is_refused():
    client = SeamClient(original=_original(description=""))
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "no_original_task"


def test_no_remote_tip_leaves_the_head_unpinned():
    original = _original(result={"pushed": False})
    spec = live_continuations.redo_spec(_entry(), _row(), original)
    assert "head_sha" not in spec
    assert "only up to its base main" in spec["description"]
    # a remote that already holds the head is not a tip to start from
    original = _original(result={"remote_sha": HEAD})
    assert "head_sha" not in live_continuations.redo_spec(_entry(), _row(), original)


def test_a_live_job_on_the_same_branch_holds_the_redo():
    sibling = {"id": "j9", "kind": "build:zeroclaw", "status": "running", "repo": "graeae-hive", "head_branch": "hv/x"}
    client = Client(jobs=[sibling])
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row()))
    assert str(exc.value) == "live_job_on_branch:j9"
    # a review child or a finished job on the branch is no sibling
    for other in (dict(sibling, kind="review:build:zeroclaw"), dict(sibling, status="done")):
        client = Client(jobs=[other])
        assert asyncio.run(live_continuations.redo_same_branch(client, _entry(), _row())) == {"id": "redo-1"}


@pytest.mark.parametrize(
    "extra",
    [{"kind": "review:build:zeroclaw"}, {"kind": "verify:graeae-hive"}, {"status": "cancelled"}, {"status": "done"}],
)
def test_reports_and_closed_rows_are_never_redone(extra):
    assert disposition.unpushed_head_decision(_row(**extra)) is None


def test_needs_review_and_an_unrecorded_status_still_decide():
    assert disposition.unpushed_head_decision(_row(status="needs-review")) is not None
    assert disposition.unpushed_head_decision(_row(status="")) is not None


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"pushed": False}, False),
        ({"pushed": True, "remote_verified": False}, True),
        ({"remote_verified": False}, False),  # the doctor's not_pushed predicate
        ({"remote_verified": "false"}, False),
        ({"remote_verified": True}, None),
        ({}, None),
    ],
)
def test_the_pushed_fact_follows_the_doctor_predicate(result, expected):
    assert runner.pushed_fact(result) is expected


@pytest.mark.parametrize(
    "extra",
    [
        {"head_merged_into_target": True},
        {"newer_row_landed": True, "superseded_by_landed_job": "j9"},
        {"newer_row_state": "merged", "superseded_by_job": "j9"},
        {"newer_row_state": "authoring", "superseded_by_job": "j9"},
        {"newer_row_state": "awaiting_review", "superseded_by_job": "j9"},
    ],
)
def test_work_a_newer_row_carries_is_never_redone(extra):
    """The doctor superseded (merged sibling) or waited (open sibling) instead of redoing."""
    assert disposition.unpushed_head_decision(_row(**extra)) is None


def test_a_newer_row_that_is_itself_closed_does_not_hold_the_redo():
    assert disposition.unpushed_head_decision(_row(newer_row_state="closed", superseded_by_job="j9")) is not None
