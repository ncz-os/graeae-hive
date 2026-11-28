"""Characterisation pins for the ``hive/core/doctor_core`` move (2026-11-12).

The 19:58Z/22:26Z orders: the doctor builders the sweeps call move from
``hive.workers.doctor`` into ``hive.core.doctor_core`` as BusExecutor
internals, "with characterisation tests pinning behaviour FIRST". This suite
IS that first step: every pin below records the EXACT behaviour of the named
helpers as ``hive/cp`` reaches them today, so each later move piece must keep
these green (the same oracle role the decision-log replay plays for the sweep
migrations). Nothing here changes production code.

The last test is the exit-test ratchet: ``hive/cp``'s import surface of
``hive.workers.doctor`` (the main module) is pinned to the recorded set. The
move shrinks those lists deliberately; a NEW importer fails here immediately.
Exit test when the lists are empty: hive/cp suite green with
``hive.workers.doctor`` not importable from ``hive/cp``. Shrinks so far:
**runner.py (move piece 1, 2026-11-12)** -- its only use, ``doctor.STATE``,
moved to ``doctor_core.STATE`` (the store's new home).
"""

from __future__ import annotations

import ast
import pathlib
import types

import pytest

from hive.core import doctor_core
from hive.workers import doctor, doctor_closure

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]


# ── _state_cause: the store-cause suffix every refusal reads ────────────────


def test_the_state_cause_is_empty_when_the_store_offers_no_reason(monkeypatch):
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=True))
    assert doctor._state_cause() == ""


def test_the_state_cause_names_the_stores_reason(monkeypatch):
    monkeypatch.setattr(
        doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=True, unavailable_reason="save failed")
    )
    assert doctor._state_cause() == " (save failed)"


def test_an_empty_reason_string_reads_as_no_cause(monkeypatch):
    monkeypatch.setattr(
        doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=True, unavailable_reason="")
    )
    assert doctor._state_cause() == ""


# ── the child-listing readers (beyond the empty-id pins of 2026-11-11) ─────


class _Http:
    def __init__(self, answer):
        self.calls: list[tuple[str, str]] = []
        self.answer = answer

    def __call__(self, method, path, *args, **kwargs):
        self.calls.append((method, path))
        return self.answer


@pytest.fixture
def http(monkeypatch):
    fake = _Http((200, {"jobs": [], "total": 0}))
    monkeypatch.setattr(doctor, "_http", fake)
    return fake


def test_review_child_jobs_filter_to_review_kind_children_only(http):
    http.answer = (
        200,
        {
            "jobs": [
                {"id": "k1", "kind": "review:build:zeroclaw-20261112"},
                {"id": "k2", "kind": "build:zeroclaw"},
                {"id": "k3", "kind": "review:"},
                {"id": "k4", "kind": "verify:build:zeroclaw"},
            ],
            "total": 4,
        },
    )
    kids = doctor._needs_review_child_review_jobs({"id": "01parent-0000"})
    assert [k["id"] for k in kids] == ["k1", "k3"]
    assert http.calls == [("GET", "/v1/jobs?parent_job_id=01parent-0000&limit=50")]


@pytest.mark.parametrize("answer", [(500, {"jobs": []}), (200, {"jobs": "not-a-list"}), (200, "not-a-dict")])
def test_review_child_lookup_failures_raise_instead_of_answering_empty(http, answer):
    http.answer = answer
    with pytest.raises(RuntimeError, match="review child lookup failed"):
        doctor._needs_review_child_review_jobs({"id": "01parent-0000"})


def test_child_jobs_refuse_a_truncated_listing(http):
    http.answer = (200, {"jobs": [{"id": "k1"}], "total": 2})
    with pytest.raises(RuntimeError, match="child listing truncated"):
        doctor._needs_review_child_jobs({"id": "01parent-0000"})


@pytest.mark.parametrize("answer", [(500, {"jobs": []}), (200, {"jobs": 7})])
def test_child_lookup_failures_raise_instead_of_answering_empty(http, answer):
    http.answer = answer
    with pytest.raises(RuntimeError, match="child lookup failed"):
        doctor._needs_review_child_jobs({"id": "01parent-0000"})


def test_chain_job_maps_a_missing_row_to_none_and_an_error_to_an_exception(http):
    http.answer = (404, {"detail": "nope"})
    assert doctor._chain_job("01gone-0000") is None
    http.answer = (500, {})
    with pytest.raises(RuntimeError, match="review chain lookup failed"):
        doctor._chain_job("01row-0000")
    http.answer = (200, {"id": "01row-0000"})
    assert doctor._chain_job("01row-0000") == {"id": "01row-0000"}


# ── _verify_head_probe_for: the read-only mirror seam ──────────────────────


def test_the_head_probe_forwards_the_row_repo_and_both_tips_to_the_mirror(monkeypatch):
    seen: list[tuple] = []

    def fake_mirror(repo, stale, current, *, base, cache_root):
        seen.append((repo, stale, current, base, cache_root))
        return "workspace-1"

    monkeypatch.setattr(doctor.doctor_head_match, "mirror_checkout", fake_mirror)
    probe = doctor._verify_head_probe_for({"repo": "graeae-hive"})
    assert probe("  abc  ", " def ") == "workspace-1"
    assert seen == [("graeae-hive", "abc", "def", doctor.GIT_BASE, doctor.GIT_CACHE_ROOT)]


def test_the_head_probe_falls_back_to_the_project_name_and_passes_none_through(monkeypatch):
    seen: list[str] = []
    monkeypatch.setattr(
        doctor.doctor_head_match, "mirror_checkout", lambda repo, stale, current, *, base, cache_root: seen.append(repo) or None
    )
    probe = doctor._verify_head_probe_for({"project": "mnemos"})
    assert probe("x", "y") is None
    assert seen == ["mnemos"]


# ── the submit builders ────────────────────────────────────────────────────


def test_closure_submit_delegates_strong_review_attempts_to_the_review_queue_builder(monkeypatch):
    captured: dict = {}

    def fake_submit(job, state, reviewers, *, now, key_prefix):
        captured.update(job=job, state=state, reviewers=reviewers, key_prefix=key_prefix)
        return "job-9", {"id": "job-9"}

    monkeypatch.setattr(doctor, "_review_queue_submit", fake_submit)
    monkeypatch.setattr(doctor.doctor_closure, "author_of", lambda row: "alice")
    monkeypatch.setattr(doctor.review_queue, "family_of", lambda author: "fam-a")
    assert doctor._closure_submit({"id": "01row-0000"}, {"id": "m1"}, 3) == "job-9"
    assert captured["state"] == {"author": "alice", "author_family": "fam-a", "attempt": 3}
    assert captured["reviewers"] == [{"id": "m1"}]
    assert captured["key_prefix"] == "strong-review"


def test_review_queue_submit_refuses_before_submitting_anything(monkeypatch):
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "a review of a review")
    submitted = []
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: submitted.append(spec) or (201, {"id": "x"}))
    with pytest.raises(RuntimeError, match="refused review child: a review of a review"):
        doctor._review_queue_submit({"id": "01row-0000"}, {}, [], now=1.0, key_prefix="p")
    assert submitted == []


def test_review_queue_submit_pins_the_spec_contract(monkeypatch):
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: None)
    monkeypatch.setattr(doctor, "_review_author_branch", lambda job, res: "feat/x")
    monkeypatch.setattr(doctor, "_review_head", lambda job, res: None)
    captured: dict = {}
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: captured.update(spec=spec) or (201, {"id": "new1"}))
    job = {"id": "01row-0000", "kind": "triage:build:zeroclaw", "base_branch": "main"}
    job_id, spec = doctor._review_queue_submit(
        job, {"author": "alice", "author_family": "fam-a", "attempt": 2}, [{"id": "m1"}], now=1.0, key_prefix="strong-review"
    )
    assert job_id == "new1"
    assert spec["kind"].startswith("review:build:zeroclaw-") and spec["kind"][-8:].isdigit()
    assert spec["parent_job_id"] == "01row-0000"
    # the unrecorded-head fallback and its idempotency family are the retry's
    # identity: a second attempt for the same row/head must name the same key
    assert spec["idempotency_key"] == "strong-review:01row-0000:2:unrecorded"
    desc = spec["description"]
    assert desc.startswith("READ-ONLY review.")
    assert "Never commit, push or amend anything on the author branch feat/x" in desc
    assert doctor.review_queue.review_ref_prefix("feat/x") in desc


def test_review_queue_submit_names_the_recorded_head_in_the_idempotency_key(monkeypatch):
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: None)
    monkeypatch.setattr(doctor, "_review_author_branch", lambda job, res: "feat/x")
    monkeypatch.setattr(doctor, "_review_head", lambda job, res: "abc123def4567890")
    captured: dict = {}
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: captured.update(spec=spec) or (201, {"id": "new2"}))
    doctor._review_queue_submit({"id": "01row-0001", "kind": "triage:build:zeroclaw"}, {"attempt": 0}, [{"id": "m1"}], now=1.0)
    assert captured["spec"]["idempotency_key"] == "review-queue:01row-0001:0:abc123def456"


# ── process_triage_job: the early exits before any model call ──────────────


def test_a_dlq_protected_job_is_escalated_without_a_state_read(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: True)
    monkeypatch.setattr(
        doctor,
        "STATE",
        types.SimpleNamespace(loaded_ok=False, persist_ok=False, unavailable_reason="must not be read"),
    )
    assert doctor.process_triage_job({"id": "01row-0000", "kind": "build:x"}) == {
        "exit_code": 0,
        "stdout": "protected lane: escalated",
        "action": {"action_type": "escalate"},
    }


def test_doctor_execute_refuses_when_the_safety_state_is_not_durable(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(
        doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=False, unavailable_reason="save failed")
    )
    out = doctor.process_triage_job({"id": "01row-0000", "kind": "doctor:execute"})
    assert out["exit_code"] == 1
    assert out["stdout"] == "REFUSED: safety state unavailable (save failed)"


def test_loop_detect_escalates_before_any_model_call(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=True))
    monkeypatch.setattr(doctor, "loop_attempts", lambda job_id, window, at: list(range(100)))
    monkeypatch.setattr(
        doctor,
        "fetch_failed_jobs_for_kind",
        lambda *a, **k: pytest.fail("the loop-detect exit must not fetch failed jobs"),
    )
    out = doctor.process_triage_job({"id": "01row-0000", "kind": "triage:build:zeroclaw"})
    assert out["exit_code"] == 0
    assert out["action"] == {"action_type": "escalate", "confidence": 1.0, "reason": "loop-detect 100 attempts"}
    assert out["base_kind"] == "build:zeroclaw"
    assert out["loop_detected"] is True
    assert out["stdout"].startswith("action=escalate; conf=1.00; reason=loop-detect")


# ── loop-state + listings (move piece 7a): the loop counter and the fetchers ─


class _Touch:
    """A durable-store double capturing the loop-counter calls."""

    def __init__(self, stamps=None):
        self.stamps = list(stamps or [])
        self.calls: list[tuple] = []

    def touch(self, key, ttl=None, at=None):
        self.calls.append((key, ttl, at))
        return list(self.stamps)


def test_loop_attempts_records_durable_stamps_and_syncs_the_mirror(monkeypatch):
    store = _Touch([1.0, 2.0])
    monkeypatch.setattr(doctor, "STATE", store)
    monkeypatch.setattr(doctor, "_seen_job_attempts", {})
    assert doctor.loop_attempts("01row-0000", window=5.0, at=3.0) == [1.0, 2.0]
    assert store.calls == [("loop:01row-0000", 5.0, 3.0)]
    assert doctor._seen_job_attempts == {"01row-0000": [1.0, 2.0]}


def test_loop_attempts_reads_the_patched_store_and_mirror(monkeypatch):
    store = _Touch([9.0])
    mirror: dict = {}
    monkeypatch.setattr(doctor, "STATE", store)
    monkeypatch.setattr(doctor, "_seen_job_attempts", mirror)
    doctor.loop_attempts("01row-0001", window=2.0, at=7.0)
    assert mirror == {"01row-0001": [9.0]}
    assert store.calls == [("loop:01row-0001", 2.0, 7.0)]


def test_the_core_loop_attempts_reads_the_same_store_and_mirror():
    store = _Touch([4.0, 5.0])
    mirror: dict = {}
    assert doctor_core.loop_attempts("01row-0002", window=5.0, at=3.0, state=store, mirror=mirror) == [4.0, 5.0]
    assert store.calls == [("loop:01row-0002", 5.0, 3.0)]
    assert mirror == {"01row-0002": [4.0, 5.0]}


def test_the_core_loop_attempts_defaults_the_window_to_the_core_constant():
    store = _Touch([])
    doctor_core.loop_attempts("01row-0003", at=1.0, state=store, mirror={})
    assert store.calls == [("loop:01row-0003", doctor_core.LOOP_WINDOW_SEC, 1.0)]


def test_fetch_failed_jobs_for_kind_matches_the_prefix_and_strips_tags(monkeypatch):
    rows = [
        {"id": "a", "kind": "build:zeroclaw [fix]", "ended_at": 5},
        {"id": "b", "kind": "build:zeroclaw", "ended_at": 9},
        {"id": "c", "kind": "test:widget", "ended_at": 7},
    ]
    monkeypatch.setattr(doctor, "_http", lambda method, path, body=None, timeout=15.0: (200, {"jobs": rows}))
    assert [j["id"] for j in doctor.fetch_failed_jobs_for_kind("build:zeroclaw", limit=10)] == ["b", "a"]


def test_the_core_fetch_failed_jobs_for_kind_uses_the_http_seam():
    rows = [
        {"id": "a", "kind": "build:zeroclaw [fix]", "ended_at": 5},
        {"id": "b", "kind": "build:zeroclaw", "ended_at": 9},
        {"id": "c", "kind": "test:widget", "ended_at": 7},
    ]

    def http(method, path, body=None, timeout=15.0):
        return 200, {"jobs": rows}

    assert [j["id"] for j in doctor_core.fetch_failed_jobs_for_kind("build:zeroclaw", limit=10, http=http)] == ["b", "a"]


def test_fetch_needs_review_jobs_sorts_oldest_first(monkeypatch):
    rows = [{"id": "new", "created_at": 20.0}, {"id": "old", "created_at": 1.0}]
    monkeypatch.setattr(doctor, "_http", lambda method, path, body=None, timeout=15.0: (200, {"jobs": rows}))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor_closure, "row_started_at", lambda j: j.get("created_at"))
    assert [j["id"] for j in doctor.fetch_needs_review_jobs()] == ["old", "new"]


def test_fetch_needs_review_jobs_reports_a_truncated_backlog(monkeypatch):
    rows = [{"id": "a", "created_at": 1.0}]
    monkeypatch.setattr(
        doctor, "_http", lambda method, path, body=None, timeout=15.0: (200, {"jobs": rows, "total": 5})
    )
    sent: list = []
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, payload: sent.append((topic, payload)) or True)
    monkeypatch.setattr(doctor_closure, "row_started_at", lambda j: j.get("created_at"))
    assert [j["id"] for j in doctor.fetch_needs_review_jobs()] == ["a"]
    assert [t for t, _ in sent] == ["doctor.sweep_error"]


def test_fetch_needs_review_jobs_raises_on_an_incomplete_listing(monkeypatch):
    monkeypatch.setattr(doctor, "_http", lambda method, path, body=None, timeout=15.0: (500, None))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="fetch_needs_review incomplete listing"):
        doctor.fetch_needs_review_jobs()


def test_the_core_fetch_needs_review_runs_the_same_listing_through_its_seams(monkeypatch):
    rows = [{"id": "new", "created_at": 20.0}, {"id": "old", "created_at": 1.0}]
    sent: list = []
    monkeypatch.setattr(doctor_closure, "row_started_at", lambda j: j.get("created_at"))

    def http(method, path, body=None, timeout=15.0):
        return 200, {"jobs": rows, "total": 3}

    got = doctor_core.fetch_needs_review_jobs(
        http=http, broadcast_fn=lambda topic, payload: sent.append((topic, payload)) or True
    )
    assert [j["id"] for j in got] == ["old", "new"]
    assert [t for t, _ in sent] == ["doctor.sweep_error"]


def test_the_core_fetch_needs_review_raises_on_an_incomplete_listing():
    with pytest.raises(RuntimeError, match="fetch_needs_review incomplete listing"):
        doctor_core.fetch_needs_review_jobs(http=lambda *a, **k: (500, None), broadcast_fn=lambda *a, **k: None)


# ── the exit-test ratchet: hive/cp's import surface of the doctor family ──

#: Every ``hive/cp`` module importing ``hive.workers.doctor`` (the main
#: module) today. The doctor_core move SHRINKS this list piece by piece; the
#: exit test is this list empty. A new importer fails here immediately.
MAIN_MODULE_IMPORTERS = frozenset()  # EXIT (piece 7c-ii-b, 2026-11-13)

#: The rest of the family, per importer (informational surface: growth fails
#: the same way; later move pieces re-point these at ``doctor_core`` too).
FAMILY_IMPORTERS = {
    "alerts.py": ["hive.workers.doctor_closure"],
    "author_gap.py": [
        "hive.workers.doctor_author_gap",
        "hive.workers.doctor_closure",
        "hive.workers.doctor_remediation",
        "hive.workers.doctor_review",
    ],
    "closure_sweep.py": [
        "hive.workers.doctor_author_gap",
        "hive.workers.doctor_closure",
    ],
    "continuation_sweep.py": [
        "hive.workers.doctor_remediation",
        "hive.workers.doctor_review",
    ],
    "decision_logic.py": ["hive.workers.doctor_models"],
    "disk_pressure.py": ["hive.workers.doctor_disk"],
    "dlq_resubmit.py": ["hive.workers.doctor_decline_paths"],
    "merge_train.py": ["hive.workers.doctor_autonomy", "hive.workers.doctor_remediation"],
    "review_writeback.py": ["hive.workers.doctor_closure"],
    "reviewer.py": ["hive.workers.doctor_head_match"],
    "v2_rules.py": ["hive.workers.doctor_v2"],
}

#: Dynamic (``importlib``) doctor-family loads, as literal strings.
DYNAMIC_IMPORTS = {("runner.py", "hive.workers.doctor_decline_paths")}


def _cp_import_surface():
    static: dict[str, set[str]] = {}
    dynamic: set[tuple[str, str]] = set()
    for path in sorted((REPO_ROOT / "hive" / "cp").glob("*.py")):
        tree = ast.parse(path.read_text())
        names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("hive.workers"):
                names.update(f"{node.module}.{a.name}" for a in node.names)
            elif isinstance(node, ast.Import):
                names.update(a.name for a in node.names if a.name.startswith("hive.workers"))
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "import_module"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and str(node.args[0].value).startswith("hive.workers")
            ):
                dynamic.add((path.name, str(node.args[0].value)))
        if names:
            static[path.name] = names
    return static, dynamic


def test_the_doctor_import_surface_of_hive_cp_is_exactly_the_recorded_set():
    static, dynamic = _cp_import_surface()
    doctor_family = {f: sorted(n for n in names if n.startswith("hive.workers.doctor")) for f, names in static.items()}
    doctor_family = {f: names for f, names in doctor_family.items() if names}
    assert doctor_family == FAMILY_IMPORTERS
    assert dynamic == DYNAMIC_IMPORTS
    main = {f for f, names in static.items() if "hive.workers.doctor" in names}
    assert main == MAIN_MODULE_IMPORTERS
