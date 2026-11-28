"""A real delivery labelled ``delivery_integrity_check_failed`` is relabelled, through the loops (2026-11-12).

The worker line misread 27 real deliveries (bus, 2026-11-12: 105 failed rows,
37 ``delivery_integrity_check_failed``, 27 with exit 0): the zoder author
committed and pushed itself, the finalizer had nothing to do, and the integrity
check read the finalizer's empty commit list against the evidence commits as a
contradiction. The fixture row ``01a1cc3a-fad6`` is that shape, reduced and
anonymised (``tests/cp/fixtures/failed_backlog_20261111.json``); the other
delivery_integrity rows of the fixture exited 20/50 and are the negatives the
real backlog carries.

What is pinned: the shape alone never relabels; the shape plus the merge port
proving the head branch's remote tip IS the evidence commit (descending from
the base) relabels; a port that cannot answer relabels nothing; the handler is
one compare-and-set on the bus; a replayed tick relabels once.
"""

from __future__ import annotations

import copy

import pytest

from hive.cp import bus_client, failure_classes, live_mergetrain, live_registry, matrix, orphan_failures
from tests.cp.test_failed_backlog_disposition_20261111 import JOBS, LANE_B, NOW, by_job, job, life_row, parents_of, tick

REAL = job("01a1cc3a-fad6")
SHA = REAL["result"]["head_sha"]
BASE_SHA = REAL["result"]["base_sha"]
BRANCH = REAL["head_branch"]


@pytest.fixture(autouse=True)
def _fresh_port_state():
    orphan_failures._PROOF_CACHE.clear()
    live_mergetrain.set_port(None)
    yield
    orphan_failures._PROOF_CACHE.clear()
    live_mergetrain.set_port(None)


class Port:
    """A merge port over a dict of refs (``current``) and a set of (ancestor, descendant) pairs."""

    def __init__(
        self, tips: dict[str, str], ancestry: set[tuple[str, str]] | None = None, *, fail: Exception | None = None
    ):
        self.tips = tips
        self.ancestry = ancestry if ancestry is not None else set()
        self.fail = fail
        self.reads = 0

    def current(self, repo: str, ref: str) -> str:
        self.reads += 1
        if self.fail is not None:
            raise self.fail
        if ref not in self.tips:
            raise live_mergetrain.MergeConflict(f"unknown ref {ref}")  # rev-parse of a missing ref
        return self.tips[ref]

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        self.reads += 1
        if self.fail is not None:
            raise self.fail
        return (ancestor, descendant) in self.ancestry


def proving_port(sha: str = SHA, base: str = BASE_SHA, branch: str = BRANCH) -> Port:
    return Port({branch: sha}, {(base, sha)})


def with_result(row: dict, **fields) -> dict:
    out = copy.deepcopy(row)
    out["result"].update(fields)
    return out


# ---------------------------------------------------------------------------
# (1) the shape, read from the real row
# ---------------------------------------------------------------------------


def test_the_real_row_has_the_false_failure_shape_and_names_its_evidence_commit():
    assert failure_classes.false_integrity_evidence(REAL) == SHA
    assert REAL["result"]["exit_code"] == 0
    assert REAL["result"]["finalizer"]["commits"] == []
    assert REAL["result"]["attribution"]["status"] == "nothing_delivered"


@pytest.mark.parametrize(
    "mutation",
    [
        pytest.param({"exit_code": 20}, id="non-zero exit"),
        pytest.param({"exit_code": None}, id="no exit recorded"),
        pytest.param({"commits": []}, id="no commits on the row"),
        pytest.param({"delivery_integrity_errors": []}, id="no integrity error"),
        pytest.param(
            {
                "delivery_integrity_errors": [
                    "integrity contradiction: attribution=nothing_delivered; evidence commits=[], finalizer commits=[]"
                ]
            },
            id="no evidence commits",
        ),
        pytest.param(
            {
                "delivery_integrity_errors": [
                    f"integrity contradiction: attribution=nothing_delivered; evidence commits=['{SHA}'], "
                    f"finalizer commits=['{BASE_SHA}']"
                ]
            },
            id="the finalizer did commit",
        ),
        pytest.param(
            {
                "delivery_integrity_errors": REAL["result"]["delivery_integrity_errors"]
                + [f"invalid commit subject for {SHA}: 'review: independent verdict'"]
            },
            id="another finding beside the contradiction",
        ),
        pytest.param({"delivery_integrity_errors": [f"worktree dirty after delivery: {SHA}"]}, id="dirty-tree finding"),
        pytest.param({"worktree_clean": False}, id="worktree not clean"),
        pytest.param({"untracked_files": ["scratch.txt"]}, id="untracked files"),
        pytest.param(
            {
                "attribution": {
                    **REAL["result"]["attribution"],
                    "violations": [{"sha": SHA, "trailer": "Co-Authored-By"}],
                }
            },
            id="attribution violation",
        ),
        pytest.param(
            {"attribution": {**REAL["result"]["attribution"], "status": "clean"}},
            id="attribution not nothing_delivered",
        ),
        pytest.param(
            {"finalizer": {**REAL["result"]["finalizer"], "commits": [BASE_SHA]}}, id="finalizer commits recorded"
        ),
        pytest.param({"head_sha": BASE_SHA}, id="head_sha is another commit"),
        pytest.param({"remote_sha": BASE_SHA}, id="remote_sha is another commit"),
        pytest.param({"commits": [BASE_SHA]}, id="commits name another commit"),
        pytest.param({"failure_reason": "finalizer_error"}, id="another failure reason"),
    ],
)
def test_any_other_finding_or_contradiction_is_not_the_shape(mutation):
    assert failure_classes.false_integrity_evidence(with_result(REAL, **mutation)) == ""


def test_the_fixtures_other_delivery_integrity_rows_exited_non_zero_and_are_not_the_shape():
    others = [
        j
        for j in JOBS
        if j["result"].get("failure_reason") == "delivery_integrity_check_failed" and j["id"] != REAL["id"]
    ]
    assert len(others) == 5
    for row in others:
        assert failure_classes.false_integrity_evidence(row) == "", row["id"]
        if row["id"] not in LANE_B:
            assert (
                orphan_failures.orphan_failure_decision(row, now=NOW, branch_proof=lambda _j, _s: True)["action"]
                == "wait"
            )


# ---------------------------------------------------------------------------
# (2) the cause needs the shape AND the remote proof
# ---------------------------------------------------------------------------


def test_the_real_row_relabels_when_the_remote_tip_is_the_evidence_commit():
    port = proving_port()
    proof = orphan_failures.budgeted_branch_proof(port=port, now=NOW)
    decision = orphan_failures.orphan_failure_decision(REAL, now=NOW, branch_proof=proof)
    assert decision["action"] == orphan_failures.ACT_RELABEL == "relabel_delivered"
    assert decision["rule"] == "orphan_failure:false_integrity_failure:relabel"
    assert decision["tier"] == "automatic"
    evidence = decision["evidence"]
    assert evidence["loop_class"] == "false_integrity_failure"
    assert evidence["evidence_commit"] == SHA
    assert evidence["evidence_commits"] == [SHA]
    assert evidence["relabelled_from"] == "delivery_integrity_check_failed"
    assert evidence["proof"] == "remote_tip_equals_evidence"
    assert evidence["head_branch"] == BRANCH
    assert evidence["base_ref"] == BASE_SHA  # the run's recorded base, not the branch name
    assert port.reads == 2  # one rev-parse, one merge-base --is-ancestor


def test_without_a_proof_callable_the_row_keeps_the_r3_leave():
    decision = orphan_failures.orphan_failure_decision(REAL, now=NOW)
    assert decision["action"] == "wait"
    assert decision["rule"] == "orphan_failure:delivery_integrity_check_failed:leave"
    assert orphan_failures.cause_of(REAL) == "delivery_integrity_check_failed"


def test_a_remote_tip_that_is_not_the_evidence_commit_does_not_relabel():
    moved = Port({BRANCH: BASE_SHA}, {(BASE_SHA, SHA)})
    assert orphan_failures.port_branch_proof(REAL, SHA, port=moved, now=NOW) is False
    decision = orphan_failures.orphan_failure_decision(
        REAL, now=NOW, branch_proof=orphan_failures.budgeted_branch_proof(port=moved, now=NOW)
    )
    assert decision["action"] == "wait"
    assert decision["rule"] == "orphan_failure:delivery_integrity_check_failed:leave"


def test_an_evidence_commit_that_does_not_descend_from_the_base_does_not_relabel():
    unrelated = Port({BRANCH: SHA}, set())
    assert orphan_failures.port_branch_proof(REAL, SHA, port=unrelated, now=NOW) is False
    decision = orphan_failures.orphan_failure_decision(
        REAL, now=NOW, branch_proof=orphan_failures.budgeted_branch_proof(port=unrelated, now=NOW)
    )
    assert decision["action"] == "wait"


@pytest.mark.parametrize(
    "fail",
    [
        pytest.param(live_mergetrain.PortUnavailable("ssh: connection refused"), id="transport"),
        pytest.param(live_mergetrain.PortRefused("refused: rev-parse"), id="host refused the command"),
        pytest.param(live_mergetrain.MergeConflict("unknown revision"), id="missing ref"),
    ],
)
def test_a_port_that_cannot_answer_relabels_nothing(fail):
    port = Port({}, fail=fail)
    assert orphan_failures.port_branch_proof(REAL, SHA, port=port, now=NOW) is None
    decision = orphan_failures.orphan_failure_decision(
        REAL, now=NOW, branch_proof=orphan_failures.budgeted_branch_proof(port=port, now=NOW)
    )
    assert decision["action"] == "wait"
    assert decision["rule"] == "orphan_failure:delivery_integrity_check_failed:leave"
    assert orphan_failures._PROOF_CACHE == {}  # unknown is never cached


def test_the_default_port_with_no_repository_host_is_unknown(monkeypatch):
    monkeypatch.delenv(live_mergetrain.MERGE_SSH_HOST_ENV, raising=False)
    assert orphan_failures.port_branch_proof(REAL, SHA, now=NOW) is None


def test_a_missing_branch_ref_on_the_remote_is_unknown():
    port = Port({"some/other-branch": SHA}, {(BASE_SHA, SHA)})
    assert orphan_failures.port_branch_proof(REAL, SHA, port=port, now=NOW) is None


def test_the_proof_falls_back_to_the_base_branch_when_the_run_recorded_no_base_sha():
    row = with_result(REAL, base_sha=None)
    assert orphan_failures.proof_base_ref(row) == f"refs/heads/{BRANCH}"
    port = Port({BRANCH: SHA}, {(f"refs/heads/{BRANCH}", SHA)})
    assert orphan_failures.port_branch_proof(row, SHA, port=port, now=NOW) is True


def test_a_definite_proof_is_cached_and_the_per_tick_budget_bounds_the_reads():
    port = proving_port()
    proof = orphan_failures.budgeted_branch_proof(limit=1, port=port, now=NOW)
    assert proof(REAL, SHA) is True
    assert proof(REAL, SHA) is True  # cached: free
    assert port.reads == 2
    other = {**REAL, "head_branch": "hv/other"}
    assert proof(other, SHA) is None  # the budget is spent: unknown this tick
    assert port.reads == 2
    stale = orphan_failures.budgeted_branch_proof(limit=1, port=port, now=NOW + orphan_failures.PROOF_TTL_S + 1)
    assert stale(REAL, SHA) is True
    assert port.reads == 4  # the TTL passed: read again


def test_lane_b_is_never_relabelled():
    riskyeats = job("01a1bb0d-465e")
    assert riskyeats["id"] in LANE_B
    assert orphan_failures.orphan_failure_decision(riskyeats, now=NOW, branch_proof=lambda _j, _s: True) is None


# ---------------------------------------------------------------------------
# (3) the handler: one compare-and-set on the bus
# ---------------------------------------------------------------------------


class Client:
    def __init__(self, response):
        self.response = response
        self.calls: list[tuple] = []

    def reclassify(self, job_ids, status, reason, **kwargs):
        self.calls.append(("reclassify", list(job_ids), status, reason, kwargs))
        return self.response


def _entry(decision: dict, job_id: str = REAL["id"]) -> dict:
    return {
        "job_id": job_id,
        "rule": decision["rule"],
        "action": decision["action"],
        "tier": decision["tier"],
        "inputs": {"repo": REAL["repo"], "status": "failed", "kind": REAL["kind"]},
        "outcome": {"evidence": decision["evidence"]},
    }


def _decision() -> dict:
    return orphan_failures.orphan_failure_decision(
        REAL, now=NOW, branch_proof=orphan_failures.budgeted_branch_proof(port=proving_port(), now=NOW)
    )


def test_the_handler_reclassifies_to_needs_review_with_the_proof_by_compare_and_set():
    client = Client({"ok": [REAL["id"]], "not_found": [], "skipped_conflict": []})
    entry = _entry(_decision())
    life = {"job_id": REAL["id"], "status": "failed", "repo": REAL["repo"], "head_branch": BRANCH}
    live_registry.relabel_delivered(client, entry, life)
    kind, ids, status, reason, kwargs = client.calls[0]
    assert (kind, ids, status) == ("reclassify", [REAL["id"]], "needs-review")
    assert reason == entry["rule"]
    assert kwargs["expected_status"] == "failed"
    assert kwargs["expected"] == {"failure_reason": "delivery_integrity_check_failed"}
    fields = kwargs["fields"]
    assert fields["delivered"] is True
    assert fields["head_sha"] == SHA
    assert fields["failure_reason"] is None
    assert fields["closure_evidence"] == {
        "relabelled_from": "delivery_integrity_check_failed",
        "proof": "remote_tip_equals_evidence",
        "head_sha": SHA,
        "head_branch": BRANCH,
        "base_ref": BASE_SHA,
        "by": "disposition/orphan_failure/relabel_delivered",
    }


def test_a_row_the_bus_did_not_move_is_a_failed_call():
    client = Client({"ok": [], "not_found": [], "skipped_conflict": [REAL["id"]]})
    with pytest.raises(live_registry.NotMoved) as exc:
        live_registry.relabel_delivered(client, _entry(_decision()), {"job_id": REAL["id"], "status": "failed"})
    assert exc.value.bucket == "skipped_conflict"


def test_the_handler_refuses_a_row_that_is_no_longer_failed_lane_b_and_an_entry_without_the_proof():
    entry = _entry(_decision())
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.relabel_delivered(Client({}), entry, {"job_id": REAL["id"], "status": "needs-review"})
    assert str(exc.value) == "not_failed:needs-review"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.relabel_delivered(
            Client({}), entry, {"job_id": REAL["id"], "status": "failed", "repo": "riskyeats"}
        )
    assert str(exc.value) == "lane_b_excluded"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.relabel_delivered(
            Client({}), entry, {"job_id": REAL["id"], "status": "failed", "lane_b_excluded": True}
        )
    assert str(exc.value) == "lane_b_excluded"
    unproven = copy.deepcopy(entry)
    unproven["outcome"]["evidence"]["proof"] = "guessed"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.relabel_delivered(Client({}), unproven, {"job_id": REAL["id"], "status": "failed"})
    assert str(exc.value) == "no_relabel_proof"
    short = copy.deepcopy(entry)
    short["outcome"]["evidence"]["evidence_commit"] = SHA[:12]
    with pytest.raises(live_registry.Refused):
        live_registry.relabel_delivered(Client({}), short, {"job_id": REAL["id"], "status": "failed"})


def test_the_action_is_registered_for_the_disposition_loop_and_off_until_the_operator_allows_it(monkeypatch):
    assert live_registry.handler_for("disposition", "relabel_delivered") is live_registry.relabel_delivered
    listed = "close_with_evidence,requeue_elsewhere,resubmit_orphan_failure"
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", listed)
    assert not bus_client.loop_allows("relabel_delivered", loop="disposition")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", listed + ",relabel_delivered")
    assert bus_client.loop_allows("relabel_delivered", loop="disposition")
    key = matrix.decision_key(
        "disposition", "orphan_failure:false_integrity_failure:relabel", "relabel_delivered", "automatic"
    )
    assert key == "disposition:orphan_failure:relabel_delivered:automatic"
    assert matrix.BY_KEY[key]["doc_anchor"] == "docs/control-plane/DISPOSITION.md"


# ---------------------------------------------------------------------------
# (4) the tick: the R3 park yields to the proven relabel, once
# ---------------------------------------------------------------------------


def _r3_rows() -> list[dict]:
    return [
        j
        for j in JOBS
        if j["result"].get("failure_reason") == "delivery_integrity_check_failed" and j["id"] not in LANE_B
    ]


def test_the_tick_relabels_the_proven_row_and_keeps_the_r3_park_for_the_rest(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_SUPERSEDED_FROM_PORT", "1")
    # the recorded backlog has older attempts of one parent: the superseded-attempt stage (pinned on its own)
    monkeypatch.setenv("HIVE_CP_FAILED_SUPERSEDE", "0")
    port = proving_port()
    live_mergetrain.set_port(port)
    rows = [life_row(j) for j in JOBS]
    decisions = by_job(tick(tmp_path, rows, JOBS + parents_of(JOBS)))
    mine = decisions[REAL["id"]]
    assert mine["action"] == "relabel_delivered"
    assert mine["rule"] == "orphan_failure:false_integrity_failure:relabel"
    assert mine["tier"] == "automatic"
    assert mine["outcome"]["evidence"]["evidence_commit"] == SHA
    assert mine["inputs"]["loop_class"] == "false_integrity_failure"
    for other in _r3_rows():
        if other["id"] != REAL["id"]:
            assert decisions[other["id"]]["rule"] == "R3", other["id"]
    assert port.reads == 2  # one proof read for the one row with the shape


def test_without_the_port_switch_the_tick_proves_nothing_and_every_r3_park_stands(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_CP_SUPERSEDED_FROM_PORT", raising=False)
    port = proving_port()
    live_mergetrain.set_port(port)
    decisions = by_job(tick(tmp_path, [life_row(j) for j in JOBS], JOBS + parents_of(JOBS)))
    assert decisions[REAL["id"]]["rule"] == "R3"
    assert port.reads == 0


def test_a_replayed_tick_relabels_once(tmp_path, monkeypatch):
    """Tick, let the bus move the row as the handler asks, tick again: one relabel, then nothing."""
    monkeypatch.setenv("HIVE_CP_SUPERSEDED_FROM_PORT", "1")
    live_mergetrain.set_port(proving_port())
    jobs = copy.deepcopy(JOBS)
    rows = [life_row(j) for j in jobs]
    first = by_job(tick(tmp_path, rows, jobs + parents_of(jobs)))
    assert first[REAL["id"]]["action"] == "relabel_delivered"
    # the same tick replayed over unchanged rows derives the same one decision (the recorder's dedup key)
    again = by_job(tick(tmp_path, rows, jobs + parents_of(jobs)))
    assert (again[REAL["id"]]["rule"], again[REAL["id"]]["action"]) == (
        first[REAL["id"]]["rule"],
        first[REAL["id"]]["action"],
    )
    # the bus applies the handler's move: status needs-review, the result fields merged
    client = Client({"ok": [REAL["id"]]})
    live_registry.relabel_delivered(client, first[REAL["id"]], {"job_id": REAL["id"], "status": "failed"})
    _kind, _ids, status, _reason, kwargs = client.calls[0]
    moved = next(j for j in jobs if j["id"] == REAL["id"])
    moved["status"] = status
    moved["result"].update(kwargs["fields"])
    assert moved["status"] == "needs-review"
    assert moved["result"]["failure_reason"] is None
    assert moved["result"]["delivered"] is True
    # the relabelled row left the failed population: no second relabel, and no failed-row decision at all
    assert orphan_failures.orphan_failure_decision(moved, now=NOW, branch_proof=lambda _j, _s: True) is None
    assert failure_classes.false_integrity_evidence(moved) == ""
    rows = [{**life_row(j), "status": j["status"]} for j in jobs]
    second = by_job(tick(tmp_path, rows, jobs + parents_of(jobs)))
    later = second.get(REAL["id"])
    assert later is None or later["action"] != "relabel_delivered"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.relabel_delivered(
            Client({}), first[REAL["id"]], {"job_id": REAL["id"], "status": moved["status"]}
        )
    assert str(exc.value) == "not_failed:needs-review"
