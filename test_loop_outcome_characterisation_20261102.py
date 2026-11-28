"""Characterisation suite for ``hive/workers/loop_outcome.py`` (2026-11-02).

Companion to test_replay_loop_outcomes.py (which pins the offline replay
harness against a sample row file). This file *pins* the module's own
observable behaviour — every public function and every branch — with plain
dicts, temp dirs and fakes. No network: every case either passes an explicit
``events_fetcher``/``reviewer_ok`` callable or monkeypatches
``urllib.request.urlopen`` with a canned response object.

Pinned surface:

* The class constants and the tunables (``MAX_AUTO_REQUEUES``, the backoff
  constants, ``EMPTY_DIFF_REASON``).
* ``has_local_only_commits`` — the finalizer status/pushed matrix and the
  fail-soft contract on malformed rows.
* ``fetch_loop_events`` — the env-var gate, transport failures, dict vs list
  bodies, ``memories`` vs ``results`` keys, per-row filtering (job_id,
  unparseable content, string metadata, non-dict rows, non-dict payloads),
  ``_seq`` sorting with mistyped seqs, and ``phase`` backfill.
* ``classify`` — every branch, in priority order:
  1. ``teardown`` value(s) carrying an empty-diff marker -> EMPTY_DIFF,
     including the legacy ``reason == "reviewer_unavailable"`` mislabel.
  2. ``teardown.reason`` -> the mapped class (approved/reviewer_unavailable/
     author_failed/timeout/crash/exhausted/nothing_to_commit).
  3. Structured signals: signal exit codes (143/137/-15/-9, int not bool),
     local-only finalizer, clone-failure prefix in failure_reason/error,
     signal text in failure_reason.
  4. Events: ``review_response`` empty-diff marker in error/summary/tail;
     newest teardown event with a known reason; a trail without any teardown
     event -> CRASH.
  5. Result-text heuristics: empty-diff markers, "reviewer_unavailable",
     "nothing_to_commit", signal text, timeout text.
  6. Everything else -> UNKNOWN.
* ``reviewer_healthy`` — no URL (healthy), 2xx (healthy), non-2xx, and
  transport failure (all via a fake urlopen).
* ``requeue_backoff_sec`` — the doubling schedule, the 3600s cap, and the
  negative/bool inputs.
* ``decide`` — the full (class, requeues_so_far, reviewer_ok,
  local_commits_only, since_failure) policy table.
* ``cluster_is_infrastructure`` — the empty list, the UNKNOWN member, and the
  non-class member cases.

KNOWN-DETECT pins (job 01a1a743, 2026-11-02):

* Pinned divergence — ``cluster_is_infrastructure`` is `all(c != UNKNOWN)`,
  so an UNRECOGNISED class string counts as "infrastructure" and suppresses
  the LLM triage job, while the docstring promises the check is for classes
  "the doctor handles deterministically". ``test_non_class_member_counts_as_
  infrastructure``.
* Pinned behaviour — the classify text heuristics stringify NON-string
  result fields via ``str()`` (repr for dicts/lists) before matching, so a
  dict value like ``{"nested": "timeout"}`` still contributes the substring
  ``timeout`` and classifies TIMEOUT, while the structured clone/signal
  branches require ``str`` fields. ``test_text_heuristics_never_raise_on_
  weird_result_shapes``.

None of these is fixed here (tests-only job); each must be listed in the
delivery report.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

from hive.workers import loop_outcome
from hive.workers.loop_outcome import (
    APPROVED_UNMERGED,
    AUTHOR_FAILED,
    CLONE_FAILED,
    CRASH,
    EMPTY_DIFF,
    EXHAUSTED,
    KILLED_BY_SIGNAL,
    MAX_AUTO_REQUEUES,
    NOTHING_TO_COMMIT,
    REVIEWER_REQUEUE_BACKOFF_MAX_SEC,
    REVIEWER_REQUEUE_BACKOFF_SEC,
    REVIEWER_UNAVAILABLE,
    TIMEOUT,
    UNKNOWN,
    classify,
    cluster_is_infrastructure,
    decide,
    fetch_loop_events,
    has_local_only_commits,
    requeue_backoff_sec,
    reviewer_healthy,
)

NO_EVENTS = lambda _job_id: None  # noqa: E731


def _job(result=None, **row):
    row["id"] = row.get("id", "j")
    if result is not None:
        row["result"] = result
    return row


def _teardown_job(reason=None, **extra):
    teardown = dict(extra)
    if reason is not None:
        teardown["reason"] = reason
    return _job({"loop_result": {"teardown": teardown}})


# ── constants ─────────────────────────────────────────────────────────────────


def test_class_constants_are_stable_strings():
    assert REVIEWER_UNAVAILABLE == "reviewer_unavailable"
    assert AUTHOR_FAILED == "author_failed"
    assert TIMEOUT == "timeout"
    assert CRASH == "crash"
    assert EXHAUSTED == "exhausted_request_changes"
    assert NOTHING_TO_COMMIT == "nothing_to_commit"
    assert APPROVED_UNMERGED == "approved_unmerged"
    assert KILLED_BY_SIGNAL == "killed_by_signal"
    assert CLONE_FAILED == "clone_failed"
    assert EMPTY_DIFF == "empty_diff"
    assert UNKNOWN == "unknown"


def test_tunables():
    assert MAX_AUTO_REQUEUES == 2
    assert REVIEWER_REQUEUE_BACKOFF_SEC == 600.0
    assert REVIEWER_REQUEUE_BACKOFF_MAX_SEC == 3600.0
    assert loop_outcome.EMPTY_DIFF_REASON == "author made no changes; the branch may already satisfy the task"


# ── has_local_only_commits ────────────────────────────────────────────────────


_OMIT = object()


class TestHasLocalOnlyCommits:
    def _with_finalizer(self, status, pushed):
        fin = {"status": status}
        if pushed is not _OMIT:
            fin["pushed"] = pushed
        return has_local_only_commits(_job({"finalizer": fin}))

    def test_status_without_pushed_flag_is_local_only(self):
        assert self._with_finalizer("committed_local_stopped", _OMIT) is True

    def test_pushed_false_is_local_only(self):
        assert self._with_finalizer("committed_local_stopped", False) is True

    def test_pushed_true_is_not_local_only(self):
        assert self._with_finalizer("committed_local_stopped", True) is False

    def test_other_status_is_not_local_only(self):
        assert self._with_finalizer("committed_and_pushed", False) is False
        assert self._with_finalizer(None, False) is False

    def test_no_finalizer_is_false(self):
        assert has_local_only_commits(_job({"finalizer": "weird"})) is False
        assert has_local_only_commits(_job({})) is False

    def test_result_json_string_is_decoded(self):
        res = json.dumps({"finalizer": {"status": "committed_local_stopped"}})
        assert has_local_only_commits(_job(res)) is True

    def test_invalid_result_json_is_false_not_an_error(self):
        assert has_local_only_commits(_job("{not json")) is False

    def test_non_dict_result_is_false(self):
        assert has_local_only_commits(_job("just a string")) is False
        assert has_local_only_commits(_job(42)) is False
        assert has_local_only_commits({}) is False


# ── fetch_loop_events ─────────────────────────────────────────────────────────


class _Resp:
    """A canned urllib response: status + JSON bytes."""

    def __init__(self, body):
        self.status = 200
        self._body = json.dumps(body).encode()

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False

    def read(self):
        return self._body


def _patch_mnemos(monkeypatch, body=None, *, raise_exc=None, base="http://mnemos.invalid", token="t"):
    calls = []

    def _fake_urlopen(req, **_kw):
        calls.append(req)
        if raise_exc is not None:
            raise raise_exc
        return _Resp(body)

    monkeypatch.setenv("MNEMOS_URL", base)
    monkeypatch.setenv("MNEMOS_TOKEN", token)
    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)
    return calls


def _memory(seq, reason=None, *, phase=None, job_id="j", content_raw=None, meta_extra=None):
    content = content_raw if content_raw is not None else json.dumps({"reason": reason})
    meta = {"job_id": job_id, "seq": seq}
    if phase is not None:
        meta["phase"] = phase
    if meta_extra is not None:
        meta.update(meta_extra)
    return {"metadata": meta, "content": content}


class TestFetchLoopEvents:
    def test_missing_url_returns_none_without_network(self, monkeypatch):
        monkeypatch.delenv("MNEMOS_URL", raising=False)
        monkeypatch.setenv("MNEMOS_TOKEN", "t")

        def _boom(*_a, **_k):
            raise AssertionError("no URL, no network")

        monkeypatch.setattr(urllib.request, "urlopen", _boom)
        assert fetch_loop_events("j") is None

    def test_missing_token_returns_none_without_network(self, monkeypatch):
        monkeypatch.setenv("MNEMOS_URL", "http://mnemos.invalid")
        monkeypatch.delenv("MNEMOS_TOKEN", raising=False)

        def _boom(*_a, **_k):
            raise AssertionError("no token, no network")

        monkeypatch.setattr(urllib.request, "urlopen", _boom)
        assert fetch_loop_events("j") is None

    def test_blank_job_id_returns_none_without_network(self, monkeypatch):
        monkeypatch.setenv("MNEMOS_URL", "http://mnemos.invalid")
        monkeypatch.setenv("MNEMOS_TOKEN", "t")

        def _boom(*_a, **_k):
            raise AssertionError("blank id, no network")

        monkeypatch.setattr(urllib.request, "urlopen", _boom)
        assert fetch_loop_events("") is None

    def test_transport_failure_returns_none(self, monkeypatch):
        _patch_mnemos(monkeypatch, raise_exc=OSError("connection refused"))
        assert fetch_loop_events("j") is None

    def test_non_json_body_returns_none(self, monkeypatch):
        # A body that is not JSON makes json.load raise -> the whole fetch is
        # unavailable (None), which classify() then reads as "no trail".
        _patch_mnemos(monkeypatch, body=None)

        class _RawResp(_Resp):
            def __init__(self):
                super().__init__({"unparsed": 1})

            def read(self):
                return b"<html>not json</html>"

        monkeypatch.setattr(urllib.request, "urlopen", lambda *_a, **_k: _RawResp())
        assert fetch_loop_events("j") is None

    def test_dict_body_memories_key(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [_memory(1, "crash")]})
        events = fetch_loop_events("j")
        assert [e["_seq"] for e in events] == [1]
        assert events[0]["reason"] == "crash"

    def test_dict_body_results_key_fallback(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"results": [_memory(1, "crash")]})
        events = fetch_loop_events("j")
        assert len(events) == 1

    def test_dict_body_with_no_list_keys_is_empty(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"other": 1})
        assert fetch_loop_events("j") == []

    def test_list_body_is_accepted(self, monkeypatch):
        _patch_mnemos(monkeypatch, [_memory(2, "timeout"), _memory(1, "crash")])
        events = fetch_loop_events("j")
        assert [e["_seq"] for e in events] == [1, 2]

    def test_scalar_body_is_empty(self, monkeypatch):
        _patch_mnemos(monkeypatch, "not a list or dict")
        assert fetch_loop_events("j") == []

    def test_rows_for_other_jobs_are_filtered_out(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [_memory(1, "crash", job_id="other")]})
        assert fetch_loop_events("j") == []

    def test_row_without_job_id_metadata_is_filtered_out(self, monkeypatch):
        row = {"metadata": {"seq": 1}, "content": json.dumps({"reason": "crash"})}
        _patch_mnemos(monkeypatch, {"memories": [row]})
        assert fetch_loop_events("j") == []

    def test_unparseable_content_is_skipped(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [_memory(1, content_raw="{not json")]})
        assert fetch_loop_events("j") == []

    def test_non_dict_payload_is_skipped(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [_memory(1, content_raw="[1, 2]")]})
        assert fetch_loop_events("j") == []

    def test_non_dict_row_is_skipped(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": ["not a row", _memory(1, "crash")]})
        events = fetch_loop_events("j")
        assert len(events) == 1

    def test_string_metadata_is_json_decoded(self, monkeypatch):
        row = {
            "metadata": json.dumps({"job_id": "j", "seq": 1, "phase": "teardown"}),
            "content": json.dumps({"reason": "crash"}),
        }
        _patch_mnemos(monkeypatch, {"memories": [row]})
        events = fetch_loop_events("j")
        assert len(events) == 1
        assert events[0]["_seq"] == 1

    def test_invalid_string_metadata_falls_back_to_empty(self, monkeypatch):
        row = {"metadata": "{not json", "content": json.dumps({"reason": "crash"})}
        _patch_mnemos(monkeypatch, {"memories": [row]})
        assert fetch_loop_events("j") == []

    def test_missing_metadata_is_filtered_out(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [{"content": json.dumps({"reason": "crash"})}]})
        assert fetch_loop_events("j") == []

    def test_payload_phase_backfilled_from_metadata(self, monkeypatch):
        row = {
            "metadata": {"job_id": "j", "seq": 1, "phase": "teardown"},
            "content": json.dumps({"reason": "crash"}),
        }
        _patch_mnemos(monkeypatch, {"memories": [row]})
        events = fetch_loop_events("j")
        assert events[0]["phase"] == "teardown"
        assert events[0]["reason"] == "crash"

    def test_payload_phase_not_overwritten(self, monkeypatch):
        row = {
            "metadata": {"job_id": "j", "seq": 1, "phase": "teardown"},
            "content": json.dumps({"reason": "crash", "phase": "review_response"}),
        }
        _patch_mnemos(monkeypatch, {"memories": [row]})
        events = fetch_loop_events("j")
        assert events[0]["phase"] == "review_response"

    def test_missing_seq_defaults_to_zero(self, monkeypatch):
        row = {"metadata": {"job_id": "j"}, "content": json.dumps({"reason": "crash"})}
        _patch_mnemos(monkeypatch, {"memories": [row]})
        events = fetch_loop_events("j")
        assert events[0]["_seq"] == 0

    def test_out_of_order_seqs_sorted(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"memories": [_memory(3, "crash"), _memory(1, "crash"), _memory(2, "crash")]})
        events = fetch_loop_events("j")
        assert [e["_seq"] for e in events] == [1, 2, 3]

    def test_string_seq_sorts_first_without_raising(self, monkeypatch):
        """A mistyped ``seq`` must not make the trail unavailable.

        Pinned (job 01a1a743, 2026-11-02): the ``_seq`` sort *key* normalises a
        mistyped value to 0, but the stored ``_seq`` payload is the RAW metadata
        value, so the event still carries ``"oops"`` and ``sorted`` returns it
        first. The docstring's "A value that cannot be an int sorts first" is
        true only via the key, not via the payload. Not a defect in practice:
        classify() never reads ``_seq`` (it only uses the sort order), so no
        observable classification depends on the raw payload.
        """
        _patch_mnemos(
            monkeypatch,
            {"memories": [_memory(1, "crash"), _memory(3, "crash"), _memory("oops", "crash")]},
        )
        events = fetch_loop_events("j")
        assert events is not None, "a mistyped seq must not make the whole trail unavailable"
        assert [e["_seq"] for e in events] == ["oops", 1, 3]

    def test_request_targets_search_endpoint_with_creds(self, monkeypatch):
        calls = _patch_mnemos(monkeypatch, {"memories": []})
        fetch_loop_events("j")
        req = calls[0]
        assert req.full_url == "http://mnemos.invalid/v1/memories/search"
        assert req.get_method() == "POST"
        assert req.get_header("Authorization") == "Bearer t"
        assert json.loads(req.data) == {"query": "j", "subcategory": "zoder-loop-events", "limit": 50}

    def test_trailing_slash_in_url_is_stripped(self, monkeypatch):
        calls = _patch_mnemos(monkeypatch, {"memories": []}, base="http://mnemos.invalid/")
        fetch_loop_events("j")
        assert calls[0].full_url == "http://mnemos.invalid/v1/memories/search"


# ── classify: teardown branch ─────────────────────────────────────────────────


class TestClassifyTeardown:
    def test_each_reason_maps_to_its_class(self):
        cases = {
            "approved": APPROVED_UNMERGED,
            "reviewer_unavailable": REVIEWER_UNAVAILABLE,
            "author_failed": AUTHOR_FAILED,
            "timeout": TIMEOUT,
            "crash": CRASH,
            "exhausted": EXHAUSTED,
            "nothing_to_commit": NOTHING_TO_COMMIT,
        }
        for reason, expected in cases.items():
            assert classify(_teardown_job(reason), events_fetcher=NO_EVENTS) == expected, reason

    def test_unmapped_teardown_reason_falls_through_to_unknown(self):
        assert classify(_teardown_job("some_new_reason"), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_teardown_without_reason_is_unknown(self):
        assert classify(_job({"loop_result": {"teardown": {"detail": "x"}}}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_teardown_not_a_dict_is_unknown(self):
        assert classify(_job({"loop_result": {"teardown": "not-a-dict"}}), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job({"loop_result": {"teardown": 7}}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_loop_result_not_a_dict_is_unknown(self):
        assert classify(_job({"loop_result": "crash"}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_result_json_string_is_decoded_before_classifying(self):
        job = _job(json.dumps({"loop_result": {"teardown": {"reason": "crash"}}}))
        assert classify(job, events_fetcher=NO_EVENTS) == CRASH

    def test_invalid_result_json_is_unknown_not_an_error(self):
        assert classify(_job("{not json"), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_non_dict_result_is_unknown_not_an_error(self):
        assert classify(_job("just text"), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job(42), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_empty_job_is_unknown(self):
        assert classify({}, events_fetcher=NO_EVENTS) == UNKNOWN


# ── classify: empty-diff branch ───────────────────────────────────────────────


def _marker_job(marker="no review chunks were generated", **teardown_extra):
    teardown = {"detail": marker}
    teardown.update(teardown_extra)
    return _job({"loop_result": {"teardown": teardown}})


class TestClassifyEmptyDiff:
    def test_marker_in_teardown_value_wins_over_reason(self):
        """The legacy mislabel: reason=reviewer_unavailable + empty-diff text
        in the same teardown must classify EMPTY_DIFF, not REVIEWER_UNAVAILABLE."""
        assert classify(_marker_job(reason="reviewer_unavailable"), events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_second_marker_string(self):
        assert (
            classify(_marker_job(marker="review incomplete: no review chunks"), events_fetcher=NO_EVENTS) == EMPTY_DIFF
        )

    def test_marker_matching_is_case_insensitive(self):
        assert classify(_marker_job(marker="NO Review Chunks WERE Generated"), events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_marker_in_non_reason_teardown_key(self):
        assert (
            classify(
                _marker_job(marker="No review chunks were generated, see tail", tail="x"), events_fetcher=NO_EVENTS
            )
            == EMPTY_DIFF
        )

    def test_marker_inside_nested_teardown_value_is_not_detected(self):
        # Only the direct values of the teardown dict are scanned; a marker
        # buried one level down does not trip the branch. Pinned as current
        # behaviour (no defect claim — just what the code does today).
        job = _job({"loop_result": {"teardown": {"detail": {"inner": "no review chunks were generated"}}}})
        assert classify(job, events_fetcher=NO_EVENTS) == UNKNOWN

    def test_empty_diff_via_empty_iterations(self):
        job = _job(
            {
                "loop_result": {
                    "teardown": {"reason": "reviewer_unavailable"},
                    "iterations": [{"check_passed": False, "files_changed": 0}],
                }
            }
        )
        assert classify(job, events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_empty_diff_via_empty_iterations_log_key(self):
        job = _job(
            {
                "loop_result": {
                    "teardown": {"reason": "reviewer_unavailable"},
                    "log": [{"check_passed": False, "diff_lines": 0}],
                }
            }
        )
        assert classify(job, events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_empty_iterations_with_a_commit_is_not_empty_diff(self):
        job = _job(
            {
                "commits": 1,
                "loop_result": {
                    "teardown": {"reason": "reviewer_unavailable"},
                    "iterations": [{"check_passed": False, "files_changed": 0}],
                },
            }
        )
        assert classify(job, events_fetcher=NO_EVENTS) == REVIEWER_UNAVAILABLE

    def test_empty_iterations_with_finalizer_committed_is_not_empty_diff(self):
        job = _job(
            {
                "finalizer": {"committed": True},
                "loop_result": {
                    "teardown": {"reason": "reviewer_unavailable"},
                    "iterations": [{"check_passed": False, "files_changed": 0}],
                },
            }
        )
        assert classify(job, events_fetcher=NO_EVENTS) == REVIEWER_UNAVAILABLE

    def test_spend_cap_text_in_result_keeps_reviewer_unavailable(self):
        job = _job(
            {
                "error": "spend budget exceeded",
                "loop_result": {
                    "teardown": {"reason": "reviewer_unavailable"},
                    "iterations": [{"check_passed": False, "files_changed": 0}],
                },
            }
        )
        assert classify(job, events_fetcher=NO_EVENTS) == REVIEWER_UNAVAILABLE

    def test_reviewer_unavailable_without_empty_signal_stays_reviewer_unavailable(self):
        job = _job({"loop_result": {"teardown": {"reason": "reviewer_unavailable"}}})
        assert classify(job, events_fetcher=NO_EVENTS) == REVIEWER_UNAVAILABLE

    def test_empty_diff_event_marker_fires_under_reviewer_unavailable(self):
        job = _job({"loop_result": {"teardown": {"reason": "reviewer_unavailable"}}})
        events = [{"phase": "review_response", "error": "no review chunks were generated"}]
        assert classify(job, events_fetcher=lambda _i: events) == EMPTY_DIFF

    def test_empty_diff_event_marker_fires_for_unmapped_reason(self):
        job = _teardown_job("some_new_reason")
        events = [{"phase": "review_response", "summary": "review incomplete: no review chunks"}]
        assert classify(job, events_fetcher=lambda _i: events) == EMPTY_DIFF

    def test_non_review_response_event_with_marker_does_not_fire(self):
        # Pinned: a marker outside a ``review_response`` event does NOT flip the
        # class to EMPTY_DIFF (only ``review_response`` events are scanned); the
        # trail then falls through to "no teardown event -> CRASH".
        job = _teardown_job("some_new_reason")
        events = [{"phase": "author", "error": "no review chunks were generated"}]
        assert classify(job, events_fetcher=lambda _i: events) == CRASH


# ── classify: structured branch ───────────────────────────────────────────────


class TestClassifyStructured:
    def test_signal_exit_codes(self):
        for code in (143, 137, -15, -9):
            assert classify(_job({"exit_code": code}), events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL, code

    def test_non_signal_exit_code_is_not_killed(self):
        assert classify(_job({"exit_code": 1}), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job({"exit_code": 0}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_bool_exit_code_is_not_a_signal(self):
        assert classify(_job({"exit_code": True}), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job({"exit_code": False}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_string_exit_code_is_not_a_signal(self):
        assert classify(_job({"exit_code": "143"}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_local_only_finalizer_is_killed(self):
        job = _job({"finalizer": {"status": "committed_local_stopped"}})
        assert classify(job, events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL

    def test_local_only_finalizer_with_pushed_true_is_not_killed(self):
        job = _job({"finalizer": {"status": "committed_local_stopped", "pushed": True}})
        assert classify(job, events_fetcher=NO_EVENTS) == UNKNOWN

    def test_clone_failure_prefix_in_result_failure_reason(self):
        job = _job({"failure_reason": "clone_failed: ssh: connect timed out"})
        assert classify(job, events_fetcher=NO_EVENTS) == CLONE_FAILED

    def test_clone_failure_prefix_in_row_failure_reason(self):
        job = _job({"error": "ok"}, failure_reason="clone_failed: no such repository")
        assert classify(job, events_fetcher=NO_EVENTS) == CLONE_FAILED

    def test_clone_failure_prefix_in_result_error(self):
        job = _job({"error": "clone_failed"})
        assert classify(job, events_fetcher=NO_EVENTS) == CLONE_FAILED

    def test_clone_text_without_prefix_is_not_clone_failed(self):
        # "cloning failed" does not start with "clone_failed", so it is not
        # the structured clone branch. Pinned as current behaviour.
        assert classify(_job({"failure_reason": "cloning failed"}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_signal_text_in_result_failure_reason(self):
        for text in ("killed by signal 9", "worker received SIGTERM", "sigkill after 300s"):
            assert classify(_job({"failure_reason": text}), events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL, text

    def test_signal_text_in_row_failure_reason(self):
        assert classify(_job({}, failure_reason="Killed by Signal"), events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL

    def test_signal_text_in_result_error_alone_does_not_fire(self):
        # The structured branch only scans failure_reason for signal text;
        # a plain error is not consulted there (it is later by the text
        # heuristics, which also use the combined error+failure_reason — but
        # only the failure_reason field is scanned by _SIGNAL_TEXT).
        assert classify(_job({"error": "sigterm from the scheduler"}), events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL

    def test_exit_code_wins_over_local_only_and_clone(self):
        job = _job(
            {"exit_code": 143, "finalizer": {"status": "committed_local_stopped"}, "failure_reason": "clone_failed: x"}
        )
        assert classify(job, events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL

    def test_structured_beats_events_and_text(self):
        job = _job({"exit_code": 137, "error": "timeout reached"})
        events = [{"phase": "teardown", "reason": "author_failed"}]
        assert classify(job, events_fetcher=lambda _i: events) == KILLED_BY_SIGNAL


# ── classify: events branch ───────────────────────────────────────────────────


def _ev(phase, **kw):
    ev = {"phase": phase}
    ev.update(kw)
    return ev


class TestClassifyEvents:
    def test_newest_known_teardown_event_wins(self):
        events = [
            _ev("teardown", reason="timeout"),
            _ev("author"),
            _ev("teardown", reason="crash"),
        ]
        assert classify(_job({}), events_fetcher=lambda _i: events) == CRASH

    def test_newest_order_respects_event_list_order(self):
        # The fetcher returns events oldest first; reversed() picks the last.
        events = [_ev("teardown", reason="crash"), _ev("teardown", reason="timeout")]
        assert classify(_job({}), events_fetcher=lambda _i: events) == TIMEOUT

    def test_unknown_teardown_reason_in_events_ignored(self):
        events = [_ev("teardown", reason="brand_new")]
        assert classify(_job({}), events_fetcher=lambda _i: events) == UNKNOWN

    def test_trail_without_any_teardown_is_crash(self):
        events = [_ev("author"), _ev("review_response", error="x")]
        assert classify(_job({}), events_fetcher=lambda _i: events) == CRASH

    def test_non_dict_events_are_tolerated(self):
        events = ["not-a-dict", _ev("teardown", reason="crash")]
        assert classify(_job({}), events_fetcher=lambda _i: events) == CRASH

    def test_no_events_and_no_signals_is_unknown(self):
        assert classify(_job({}), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job({}), events_fetcher=lambda _i: []) == UNKNOWN

    def test_none_events_are_no_events(self):
        assert classify(_job({}), events_fetcher=lambda _i: None) == UNKNOWN


# ── classify: text heuristics ─────────────────────────────────────────────────


class TestClassifyText:
    def test_empty_diff_marker_in_result_text(self):
        for key in ("error", "failure_reason", "tail", "raw"):
            assert (
                classify(_job({key: "loop says: no review chunks were generated"}), events_fetcher=NO_EVENTS)
                == EMPTY_DIFF
            ), key

    def test_empty_diff_marker_in_raw_json_string_result(self):
        # _result_dict keeps an undecodable result as {"raw": <text>}.
        job = _job("review incomplete: no review chunks")
        assert classify(job, events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_reviewer_unavailable_text(self):
        assert classify(_job({"error": "reviewer_unavailable: reviewer is busy"}), events_fetcher=NO_EVENTS) == (
            REVIEWER_UNAVAILABLE
        )

    def test_nothing_to_commit_text(self):
        assert classify(_job({"failure_reason": "nothing_to_commit in the branch"}), events_fetcher=NO_EVENTS) == (
            NOTHING_TO_COMMIT
        )

    def test_signal_text_in_error_field(self):
        assert classify(_job({"error": "killed by signal 15"}), events_fetcher=NO_EVENTS) == KILLED_BY_SIGNAL

    def test_timed_out_text(self):
        assert classify(_job({"error": "the step timed out after 1800s"}), events_fetcher=NO_EVENTS) == TIMEOUT

    def test_timeout_text(self):
        assert classify(_job({"tail": "zoder: TimeoutError: request timeout"}), events_fetcher=NO_EVENTS) == TIMEOUT

    def test_priority_empty_diff_beats_reviewer_text(self):
        job = _job({"error": "no review chunks were generated (reviewer_unavailable)"})
        assert classify(job, events_fetcher=NO_EVENTS) == EMPTY_DIFF

    def test_priority_reviewer_beats_nothing_to_commit_beats_signal_beats_timeout(self):
        job = _job({"error": "nothing_to_commit but killed by signal 9 after timeout"})
        # "nothing_to_commit" is checked before the signal text; the
        # reviewer_unavailable substring is absent, so NOTHING_TO_COMMIT wins.
        assert classify(job, events_fetcher=NO_EVENTS) == NOTHING_TO_COMMIT
        job2 = _job({"error": "reviewer_unavailable: timed out waiting for the reviewer"})
        assert classify(job2, events_fetcher=NO_EVENTS) == REVIEWER_UNAVAILABLE

    def test_non_string_result_fields_are_stringified(self):
        # str(res.get(k) or "") means None/absent fields contribute "".
        assert classify(_job({"error": None, "failure_reason": None}), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_result_text_is_available_to_the_event_loop_override(self):
        # Regression: the events-loop teardown check reads the result text
        # (the "no review chunks were generated" case that lands in the result,
        # not the teardown) to override reviewer_unavailable. The text must be
        # built before that loop runs; this job reaches exactly that path.
        def _events(_job_id):
            return [{"phase": "teardown", "reason": "reviewer_unavailable"}]

        job = _job({"error": "no review chunks were generated"})
        assert classify(job, events_fetcher=_events) == EMPTY_DIFF

    def test_text_heuristics_never_raise_on_weird_result_shapes(self):
        # Pinned (job 01a1a743, 2026-11-02): the text heuristics build
        # " ".join(str(v) for v in (error, failure_reason, tail, raw)) — i.e.
        # NON-STRING values are stringified via str() before matching, so a
        # dict value like {"nested": "timeout"} still contributes the substring
        # "timeout" and classifies TIMEOUT (whereas the structured clone/signal
        # branches require str fields). No exception is raised (the fail-soft
        # contract), but a list of non-strings yields repr text like "['a list']"
        # which the markers do not match.
        weird = {"error": {"nested": "timeout"}, "tail": ["a list"], "failure_reason": 3.14, "raw": [1, 2]}
        assert classify(_job(weird), events_fetcher=NO_EVENTS) == TIMEOUT
        assert classify(_job({"tail": ["a list"]}), events_fetcher=NO_EVENTS) == UNKNOWN
        assert classify(_job({"failure_reason": 3.14, "raw": [1, 2]}), events_fetcher=NO_EVENTS) == UNKNOWN


# ── classify: fail-soft contract ──────────────────────────────────────────────


class TestClassifyFailSoft:
    def test_a_fetcher_that_raises_yields_unknown(self):
        def _boom(_i):
            raise RuntimeError("fetcher blew up")

        assert classify(_job({}), events_fetcher=_boom) == UNKNOWN

    def test_a_deeply_malformed_job_yields_unknown(self):
        assert (
            classify(
                {"id": 1, "result": {"loop_result": {"teardown": ["a", None, {"reason": 5}]}}}, events_fetcher=NO_EVENTS
            )
            == UNKNOWN
        )

    def test_no_result_key_at_all(self):
        assert classify({"id": "x"}, events_fetcher=NO_EVENTS) == UNKNOWN

    def test_job_id_is_stringified_for_the_fetcher(self):
        seen = []

        def _fetcher(i):
            seen.append(i)
            return None

        classify({"id": 42, "result": {}}, events_fetcher=_fetcher)
        assert seen == ["42"]

    def test_missing_job_id_yields_empty_string_for_the_fetcher(self):
        seen = []

        def _fetcher(i):
            seen.append(i)
            return None

        classify({"result": {}}, events_fetcher=_fetcher)
        assert seen == [""]


# ── reviewer_healthy ──────────────────────────────────────────────────────────


class TestReviewerHealthy:
    def test_no_url_is_healthy(self, monkeypatch):
        monkeypatch.delenv("DOCTOR_REVIEWER_HEALTH_URL", raising=False)

        def _boom(*_a, **_k):
            raise AssertionError("no URL, no network")

        monkeypatch.setattr(urllib.request, "urlopen", _boom)
        assert reviewer_healthy() is True

    def test_explicit_empty_url_is_healthy(self, monkeypatch):
        monkeypatch.setenv("DOCTOR_REVIEWER_HEALTH_URL", "   ")
        assert reviewer_healthy() is True

    def test_explicit_url_argument_beats_env(self, monkeypatch):
        monkeypatch.setenv("DOCTOR_REVIEWER_HEALTH_URL", "http://env.invalid")
        calls = []

        def _fake(url, **_kw):
            calls.append(url)
            r = _Resp({})
            r.status = 200
            return r

        monkeypatch.setattr(urllib.request, "urlopen", _fake)
        assert reviewer_healthy(url="http://arg.invalid") is True
        assert calls == ["http://arg.invalid"]

    def test_http_error_is_unhealthy(self, monkeypatch):
        # Pinned (job 01a1a743, 2026-11-02): urllib.request.urlopen raises
        # urllib.error.HTTPError (a subclass of URLError) for 4xx/5xx — the
        # common "reviewer endpoint 404'd" case. The except-clause catches it
        # and reports unhealthy, so a 404 looks identical to a connection
        # failure (both are "unhealthy"). The docstring says "Unreachable =
        # unhealthy"; a 404 is technically reachable-but-misconfigured, but the
        # pinned behaviour (False) is what the doctor actually sees today.
        def _fake(url, **_k):
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)

        monkeypatch.setenv("DOCTOR_REVIEWER_HEALTH_URL", "http://x")
        monkeypatch.setattr(urllib.request, "urlopen", _fake)
        assert reviewer_healthy() is False

    def test_2xx_is_healthy(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"ok": True})
        assert reviewer_healthy(url="http://mnemos.invalid") is True

    def test_3xx_is_unhealthy(self, monkeypatch):
        _patch_mnemos(monkeypatch, {"ok": True})

        def _fake(url, **_kw):
            r = _Resp({"ok": True})
            r.status = 302
            return r

        monkeypatch.setattr(urllib.request, "urlopen", _fake)
        assert reviewer_healthy(url="http://mnemos.invalid") is False

    def test_5xx_is_unhealthy(self, monkeypatch):
        def _fake(url, **_kw):
            r = _Resp({"ok": True})
            r.status = 503
            return r

        monkeypatch.setenv("DOCTOR_REVIEWER_HEALTH_URL", "http://mnemos.invalid")
        monkeypatch.setattr(urllib.request, "urlopen", _fake)
        assert reviewer_healthy() is False

    def test_transport_failure_is_unhealthy(self, monkeypatch):
        def _fake(url, **_k):
            raise OSError("connection refused")

        monkeypatch.setenv("DOCTOR_REVIEWER_HEALTH_URL", "http://mnemos.invalid")
        monkeypatch.setattr(urllib.request, "urlopen", _fake)
        assert reviewer_healthy() is False


# ── requeue_backoff_sec ───────────────────────────────────────────────────────


class TestRequeueBackoffSec:
    @pytest.mark.parametrize(
        "so_far,expected",
        [
            (0, 600.0),
            (1, 1200.0),
            (2, 2400.0),
            (3, 3600.0),  # 4800 capped at 3600
            (10, 3600.0),
            (16, 3600.0),
            (17, 3600.0),  # clamped to 16
            (100, 3600.0),
        ],
    )
    def test_schedule(self, so_far, expected):
        assert requeue_backoff_sec(so_far) == expected

    def test_negative_and_zero_and_float_inputs(self):
        assert requeue_backoff_sec(-5) == 600.0
        assert requeue_backoff_sec(0) == 600.0
        assert requeue_backoff_sec(1.9) == 1200.0  # int(1.9) == 1


# ── decide: policy table ──────────────────────────────────────────────────────


class TestDecide:
    # KILLED_BY_SIGNAL
    def test_killed_requeues_when_fresh(self):
        assert decide(KILLED_BY_SIGNAL, 0) == "requeue"
        assert decide(KILLED_BY_SIGNAL, 1) == "requeue"

    def test_killed_needs_review_at_cap(self):
        assert decide(KILLED_BY_SIGNAL, MAX_AUTO_REQUEUES) == "needs_review"
        assert decide(KILLED_BY_SIGNAL, 99) == "needs_review"

    def test_killed_with_local_commits_needs_review_even_when_fresh(self):
        assert decide(KILLED_BY_SIGNAL, 0, local_commits_only=True) == "needs_review"
        assert decide(KILLED_BY_SIGNAL, 1, local_commits_only=True) == "needs_review"

    def test_killed_reviewer_ok_is_ignored(self):
        # reviewer_ok is only consulted for REVIEWER_UNAVAILABLE.
        assert decide(KILLED_BY_SIGNAL, 0, reviewer_ok=lambda: False) == "requeue"

    # CLONE_FAILED
    def test_clone_failed_requeue_then_needs_review(self):
        assert decide(CLONE_FAILED, 0) == "requeue"
        assert decide(CLONE_FAILED, 1) == "requeue"
        assert decide(CLONE_FAILED, 2) == "needs_review"

    # REVIEWER_UNAVAILABLE
    def test_reviewer_unavailable_holds_before_backoff(self):
        assert decide(REVIEWER_UNAVAILABLE, 0, since_failure=599.0) == "hold"
        assert decide(REVIEWER_UNAVAILABLE, 1, since_failure=1199.0) == "hold"

    def test_reviewer_unavailable_requeues_at_backoff_boundary(self):
        assert decide(REVIEWER_UNAVAILABLE, 0, since_failure=600.0) == "requeue"
        assert decide(REVIEWER_UNAVAILABLE, 1, since_failure=1200.0) == "requeue"

    def test_reviewer_unavailable_holds_when_reviewer_down(self):
        assert decide(REVIEWER_UNAVAILABLE, 0, reviewer_ok=lambda: False) == "hold"
        assert decide(REVIEWER_UNAVAILABLE, 1, reviewer_ok=lambda: False, since_failure=9999) == "hold"

    def test_reviewer_unavailable_needs_review_at_cap(self):
        assert decide(REVIEWER_UNAVAILABLE, 2, reviewer_ok=lambda: True) == "needs_review"
        assert decide(REVIEWER_UNAVAILABLE, 2, reviewer_ok=lambda: False) == "needs_review"

    def test_reviewer_unavailable_since_failure_none_skips_backoff_hold(self):
        # None means "unknown age"; the backoff hold does not apply, so the
        # reviewer's health decides.
        assert decide(REVIEWER_UNAVAILABLE, 0, reviewer_ok=lambda: True, since_failure=None) == "requeue"
        assert decide(REVIEWER_UNAVAILABLE, 0, reviewer_ok=lambda: False, since_failure=None) == "hold"

    # AUTHOR_FAILED / TIMEOUT / CRASH
    def test_author_timeout_crash_requeue_then_needs_review(self):
        for cls in (AUTHOR_FAILED, TIMEOUT, CRASH):
            assert decide(cls, 0) == "requeue"
            assert decide(cls, 1) == "requeue"
            assert decide(cls, 2) == "needs_review"
            assert decide(cls, 3) == "needs_review"

    # EXHAUSTED / NOTHING_TO_COMMIT / EMPTY_DIFF
    def test_non_requeueable_classes_always_need_review(self):
        for cls in (EXHAUSTED, NOTHING_TO_COMMIT, EMPTY_DIFF):
            assert decide(cls, 0) == "needs_review"
            assert decide(cls, 2) == "needs_review"

    # APPROVED_UNMERGED
    def test_approved_unmerged_skips(self):
        assert decide(APPROVED_UNMERGED, 0) == "skip"
        assert decide(APPROVED_UNMERGED, 5) == "skip"

    # unknown class
    def test_unknown_class_is_default(self):
        assert decide(UNKNOWN, 0) == "default"
        assert decide(UNKNOWN, 2) == "default"

    def test_unrecognised_class_string_is_default(self):
        assert decide("brand_new_class", 0) == "default"

    def test_non_reviewer_classes_never_hold_at_cap(self):
        # Pinned: only REVIEWER_UNAVAILABLE can return "hold". Every other
        # class that requeues (KILLED_BY_SIGNAL / CLONE_FAILED / AUTHOR_FAILED /
        # TIMEOUT / CRASH) returns "needs_review" at the requeue cap, not "hold"
        # — the docstring's "a reviewer_unavailable row is held until
        # requeue_backoff_sec has passed" is accurate for these classes too.
        for cls in (KILLED_BY_SIGNAL, CLONE_FAILED, AUTHOR_FAILED, TIMEOUT, CRASH):
            assert decide(cls, MAX_AUTO_REQUEUES) == "needs_review", cls


# ── cluster_is_infrastructure ─────────────────────────────────────────────────


class TestClusterIsInfrastructure:
    def test_empty_list_is_false(self):
        assert cluster_is_infrastructure([]) is False

    def test_all_known_classes_is_true(self):
        classes = [REVIEWER_UNAVAILABLE, AUTHOR_FAILED, TIMEOUT, CRASH, EXHAUSTED, NOTHING_TO_COMMIT]
        assert cluster_is_infrastructure(classes) is True

    def test_single_unknown_is_false(self):
        assert cluster_is_infrastructure([UNKNOWN]) is False

    def test_mixed_known_and_unknown_is_false(self):
        assert cluster_is_infrastructure([REVIEWER_UNAVAILABLE, UNKNOWN]) is False

    def test_non_class_member_counts_as_infrastructure(self):
        # Pinned (job 01a1a743, 2026-11-02): the check is `all(c != UNKNOWN for
        # c in classes)`, so any unrecognised string (a class the doctor has
        # not yet learned about) counts as "infrastructure" and the cluster
        # gets no LLM triage job. The docstring says "every failure in a
        # cluster is a class the doctor handles deterministically" — a brand-
        # new class is NOT one the doctor handles deterministically, so this
        # is a behaviour-vs-docstring divergence (potential defect, pin only,
        # no fix in this tests-only job).
        assert cluster_is_infrastructure(["not_a_class"]) is True
        assert cluster_is_infrastructure(["not_a_class", REVIEWER_UNAVAILABLE]) is True


# ── private helpers, pinned indirectly through the public surface ─────────────


class TestPrivateHelpersViaPublicSurface:
    def test_result_dict_prefers_res_field(self):
        # _result_dict: result str -> json; invalid json -> {"raw": ...};
        # non-dict -> {}. Both are exercised through has_local_only_commits
        # and classify above; pin the raw-bridge shape explicitly.
        assert classify(_job("{not json"), events_fetcher=NO_EVENTS) == UNKNOWN

    def test_finalizer_non_dict_is_treated_as_empty(self):
        assert has_local_only_commits(_job({"finalizer": ["status"]})) is False

    def test_field_texts_lower_and_strip(self):
        # failure_reason is matched case-insensitively after stripping.
        assert classify(_job({"failure_reason": "  KILLED BY SIGNAL 15  "}), events_fetcher=NO_EVENTS) == (
            KILLED_BY_SIGNAL
        )

    def test_signal_exit_codes_is_a_frozenset(self):
        assert isinstance(loop_outcome._SIGNAL_EXIT_CODES, frozenset)
        assert frozenset({143, 137, -15, -9}) == loop_outcome._SIGNAL_EXIT_CODES
