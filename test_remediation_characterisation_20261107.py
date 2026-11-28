"""Characterisation tests for ``hive/workers/remediation.py`` (2026-11-07).

The module (573 lines) is the bounded, code-only path for failures the
classifier has never seen. The one existing test file,
``test_remediation_unknown_signatures.py``, pins the WIRING through
``doctor.process_triage_job``; this file pins the module itself:

* ``failure_signature`` — the normaliser: volatile spans (ids, numbers,
  timestamps, paths, hosts, quoted payloads) are stripped to stable labels,
  while the stable stems a manifest row keys on (``finalizer=...``,
  ``exit code``, ``signal``, ...) are preserved verbatim;
* ``signature_job_kind`` — the bounded kind for gap work items;
* ``record_failure`` / ``get_signature_row`` / ``count_within_window`` /
  ``all_signature_rows`` — the durable signature table: row shape, sample and
  handler caps, eviction to the bound (tombstoned), corrupt-value recovery;
* ``unknown_policy`` — branches (a) delivered / (b) retried / (c) needs-review,
  the durable retry counter, the per-signature+job budget, and the
  no-job-id / empty-reason edge cases;
* ``check_gap_promotion`` / ``signature_is_handled`` — promotion at the
  threshold, the handled-signature guard, hook-failure semantics, and the
  dedup behaviour;
* ``coverage_report`` / ``coverage_due`` / ``mark_coverage_done`` /
  ``handle_coverage_request`` — the report file, top-N caps, per-signature
  status, the interval bookkeeping, and the on-demand path.

Every state-dependent test uses a fresh in-memory ``DurableStateStore`` (the
same store class the doctor runs on) at the live store clock; every
time-dependent assertion is written against that clock, so the tests are
deterministic without freezing the clock. File I/O goes to a scratch
directory under the workspace (never /tmp) which the fixture removes after
each test. No network, no live bus, no production code changes.

One behaviour that looks like a defect is pinned with ``xfail(strict=True)``:

* ``check_gap_promotion`` documents the gap job as "durably deduped (at most
  one per signature per 7 d)" (module docstring line 22, function docstring
  line 432). The dedup mark is written with the caller's ``now``
  (``state.mark(gap_key, ttl=UNKNOWN_PROMOTE_WINDOW_SEC, at=now)``) and read
  back with ``state.seen(gap_key, ttl=UNKNOWN_PROMOTE_WINDOW_SEC)``.
  ``seen`` compares against the store's wall clock: when ``now`` is more than
  ``UNKNOWN_PROMOTE_WINDOW_SEC`` in the past, the mark is outside the window
  by the time it is read, ``seen`` returns False, and the same signature
  re-promotes — the "durably deduped" contract is broken for any caller that
  passes an explicit ``now``. Production (``doctor.py``) never passes an
  explicit ``now`` to ``check_gap_promotion``, so the defect is latent there;
  the wall-clock path dedups correctly (pinned by
  ``test_gap_promotion_dedup_within_window_at_store_clock``). Pinned, not
  fixed: production code is out of scope for this job.
"""

from __future__ import annotations

import json
import shutil
import time
from pathlib import Path

import pytest

from hive.workers import remediation as r
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

# A failure shape no manifest row claims: the unknown policy owns it.
UNKNOWN_REASON = "fuzz: widget exploded at /mnt/argonas/x 2026-10-27T12:00:00Z on host-studio.example.com:5005"
UNKNOWN_SIG = r.failure_signature(UNKNOWN_REASON)

# A second unhandled shape, distinct after normalisation.
OTHER_REASON = "fuzz: other shape 1 at /a/b 2026-01-01T00:00:00Z on h.example.com:1"
OTHER_SIG = r.failure_signature(OTHER_REASON)

# A shape a manifest row claims (``no token for host`` prefix).
KNOWN_REASON = "no token for host studio-192-168-207-10-5005"
KNOWN_SIG = r.failure_signature(KNOWN_REASON)

# A third unhandled shape, for the promoted-status tests.
PROMOTED_REASON = "fuzz: unclaimed 42 at /a/b 2026-01-01T00:00:00Z on q.example.com:1"
PROMOTED_SIG = r.failure_signature(PROMOTED_REASON)


def fresh_state() -> DurableStateStore:
    """A clean in-process store — the same class the doctor runs on."""
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def _job(jid: str = "job-1", kind: str = "fix:hive-x") -> dict:
    return {"id": jid, "kind": kind}


def _seed_signature(state, signature, n, reason="raw shape", action="needs-review"):
    for i in range(n):
        r.record_failure(state, signature, f"job-{i}", f"{reason} {i}", action)


@pytest.fixture
def scratch_dir():
    """A scratch directory under the workspace (never /tmp) for the coverage
    report file; removed after each test so the worktree stays clean."""
    path = Path(__file__).resolve().parent / "_scratch_char_20261107"
    path.mkdir(exist_ok=True)
    yield path
    shutil.rmtree(path, ignore_errors=True)


# ═══════════════════════════════════════════════════════════════════════════
# 1. failure_signature — the normaliser
# ═══════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize(
    "raw",
    ["", "   ", "\n\t", None],
    ids=["empty", "spaces", "newlines", "none"],
)
def test_failure_signature_empty_inputs_are_empty_reason(raw):
    assert r.failure_signature(raw) == "empty_reason"


def test_failure_signature_is_lowercase_and_idempotent_on_output():
    assert r.failure_signature("UPPER CASE Test") == "upper case test"
    sig = r.failure_signature("Fuzz: Widget 9 at /a/b 2026-10-27T12:00:00Z on h.example.com:1")
    # Re-normalising an already normalised string must not change it.
    assert r.failure_signature(sig) == sig


def test_failure_signature_strips_decimal_numbers_to_n():
    assert r.failure_signature("job 12345 failed at 2026-10-27 12:00:00") == "job <n> failed at <ts>"
    assert r.failure_signature("job 99999 failed at 2026-10-27T12:00:00Z") == "job <n> failed at <ts>"
    assert r.failure_signature("100% done") == "<n> done"
    assert r.failure_signature("number 1,000 and 1.5") == "number <n> and <n>"


def test_failure_signature_strips_hex_ids_ge_seven_chars_only():
    assert r.failure_signature("widget abcdef1234567890abcdef1234567890abcdef1234 failed") == "widget <id> failed"
    assert r.failure_signature("widget abc123 failed") == "widget abc123 failed"


def test_failure_signature_strips_uuids():
    assert r.failure_signature("uuid 550e8400-e29b-41d4-a716-446655440000 lost") == "uuid <uuid> lost"


def test_failure_signature_strips_timestamps_to_ts():
    assert r.failure_signature("job 12345 failed at 2026-10-27 12:00:00") == "job <n> failed at <ts>"
    assert r.failure_signature("job 12345 failed at 2026-10-27T12:00:00Z") == "job <n> failed at <ts>"
    assert r.failure_signature("sunday 5, 2026 backup") == "<ts> backup"


def test_failure_signature_bare_date_is_not_a_timestamp():
    # Pinned current behaviour: _TIMESTAMP_RE requires a time component, so a
    # bare YYYY-MM-DD is NOT a timestamp — the normaliser splits it into three
    # decimals and the underscores become spaces. The manifest row
    # "budget_exceeded" therefore never matches a normalised signature
    # ("budget exceeded ..."); that is the current behaviour, pinned here.
    assert r.failure_signature("budget_exceeded on 2026-10-27") == "budget exceeded on <n> <n> <n>"


def test_failure_signature_strips_absolute_paths_and_hosts():
    assert r.failure_signature("permission denied: /var/lib/hive") == "permission denied <path>"
    assert r.failure_signature("no such file: /etc/hive/thing") == "no such file <path>"
    assert r.failure_signature("host studio-1.example.com:5005 down") == "host <host> down"
    assert r.failure_signature("host studio-1.example.com down") == "host <host> down"


def test_failure_signature_strips_quoted_payloads():
    assert r.failure_signature('payload "the quick brown fox" dropped') == "payload <payload> dropped"
    assert r.failure_signature("payload 'the quick brown fox' dropped") == "payload <payload> dropped"


def test_failure_signature_unit_numbers_become_single_n():
    assert r.failure_signature("elapsed 10m and 5s") == "elapsed <n> and <n>"
    assert r.failure_signature("42.5s budget") == "<n> budget"
    assert r.failure_signature("timed out after 600s") == "timed out after <n>"


def test_failure_signature_preserves_protected_stems_and_lowercases_the_rest():
    # The protected stems (finalizer=..., exit code, signal, ...) survive the
    # stripping pass; everything else — including the words inside a stem's
    # surroundings, e.g. SIGKILL — is lowercased. "verbatim" is therefore the
    # stem text as it appears after the initial lowercase.
    assert (
        r.failure_signature("finalizer=push_failed: remote rejected (128)")
        == "finalizer=push_failed remote rejected <n>"
    )
    assert (
        r.failure_signature("finalizer=push_failed: remote rejected (128) by 4096")
        == "finalizer=push_failed remote rejected <n> by <n>"
    )
    assert r.failure_signature("exit code 128") == "exit code <n>"
    assert r.failure_signature("exit code 1") == "exit code <n>"
    assert r.failure_signature("signal 9 (SIGKILL) received") == "signal <n> sigkill received"
    assert r.failure_signature("signal SIGKILL received") == "signal sigkill received"
    assert r.failure_signature("not found") == "not found"
    assert r.failure_signature("pushed to origin") == "pushed to origin"
    assert r.failure_signature("dirty worktree detected") == "dirty worktree detected"


def test_failure_signature_punctuation_collapses_and_stems_protected_from_decimal_rule():
    assert r.failure_signature("finalizer=push_failed, finalizer=exit_1") == "finalizer=push_failed finalizer=exit_1"
    assert (
        r.failure_signature("mixed: Finalizer=Push_Failed exit code 7") == "mixed finalizer=push_failed exit code <n>"
    )
    assert r.failure_signature("port 5005:42") == "port <n> <n>"
    assert r.failure_signature("  spaced   out  ") == "spaced out"


def test_failure_signature_same_shape_same_signature_different_volatile_parts():
    a = r.failure_signature("job 12345 failed at 2026-10-27 12:00:00")
    b = r.failure_signature("job 99999 failed at 2026-10-28 01:02:03")
    assert a == b == "job <n> failed at <ts>"


def test_failure_signature_manifest_prefix_alignment():
    """The normaliser keeps the stable stems a manifest row keys on, so the
    prefixes in remediation_manifest.SIGNATURE_HANDLERS are reachable. The
    full normalised signatures are pinned exactly, not just the prefix."""
    from hive.workers.remediation_manifest import handler_for_signature

    cases = {
        "finalizer=push_failed: remote rejected": "finalizer=push_failed remote rejected",
        "timed out after 600s": "timed out after <n>",
        "no token for host studio-192-168-207-10-5005": "no token for host studio <n> <n> <n> <n> <n>",
        "host_declines_kind: refused": "host declines kind refused",
        "released_by_host: studio": "released by host studio",
        "protection_violation: guard": "protection violation guard",
    }
    for raw, expected_sig in cases.items():
        sig = r.failure_signature(raw)
        assert sig == expected_sig, f"{raw!r} -> {sig!r} != {expected_sig!r}"
        assert handler_for_signature(sig) is not None, f"{raw!r} -> {sig!r} unclaimed"


# ═══════════════════════════════════════════════════════════════════════════
# 2. signature_job_kind
# ═══════════════════════════════════════════════════════════════════════════


def test_signature_job_kind_sanitises_and_bounds():
    assert r.signature_job_kind("a-b_c.d=e<>f xyz") == "classifier-gap:a-b-c-d-e-f-xyz"


def test_signature_job_kind_empty_is_unknown():
    assert r.signature_job_kind("!!") == "classifier-gap:unknown"
    assert r.signature_job_kind("") == "classifier-gap:unknown"


def test_signature_job_kind_bounded_to_64_chars():
    long_sig = "a" * 100
    kind = r.signature_job_kind(long_sig)
    assert kind == "classifier-gap:" + "a" * 64
    assert len(kind) == len("classifier-gap:") + 64


def test_signature_job_kind_real_signature():
    assert r.signature_job_kind(UNKNOWN_SIG) == "classifier-gap:fuzz-widget-exploded-at-path-ts-on-host"


# ═══════════════════════════════════════════════════════════════════════════
# 3. The durable signature table
# ═══════════════════════════════════════════════════════════════════════════


def test_record_failure_first_observation_shape():
    state = fresh_state()
    row = r.record_failure(state, "sigA", "j1", "raw one", "retried")
    assert row["count"] == 1
    assert row["first_seen"] == row["last_seen"]
    assert row["sample_job_ids"] == ["j1"]
    assert row["sample_reasons"] == ["raw one"]
    assert row["last_action"] == "retried"
    assert row["handlers_seen"] == ["retried"]
    # The row is persisted in the durable store under the sig: key.
    assert state.value(f"{r.KEY_SIGNATURE}:sigA") == row


def test_record_failure_accumulates_and_appends_handlers():
    state = fresh_state()
    r.record_failure(state, "sigA", "j1", "raw one", "retried")
    row = r.record_failure(state, "sigA", "j2", "raw two", "needs-review")
    assert row["count"] == 2
    # first_seen keeps the first observation; last_seen moves forward.
    assert row["last_seen"] > row["first_seen"]
    assert row["sample_job_ids"] == ["j1", "j2"]
    assert row["sample_reasons"] == ["raw one", "raw two"]
    assert row["last_action"] == "needs-review"
    assert row["handlers_seen"] == ["retried", "needs-review"]


def test_record_failure_duplicate_job_and_reason_not_reappended():
    state = fresh_state()
    r.record_failure(state, "sigA", "j1", "raw one", "retried")
    row = r.record_failure(state, "sigA", "j1", "raw one", "retried")
    assert row["count"] == 2
    assert row["sample_job_ids"] == ["j1"]
    assert row["sample_reasons"] == ["raw one"]
    assert row["handlers_seen"] == ["retried"]


def test_record_failure_sample_job_ids_capped_at_5_most_recent():
    state = fresh_state()
    row = None
    for i in range(7):
        row = r.record_failure(state, "cap", f"job{i}", f"reason{i}", "retried")
    assert row["sample_job_ids"] == ["job2", "job3", "job4", "job5", "job6"]
    assert row["sample_reasons"] == ["reason2", "reason3", "reason4", "reason5", "reason6"]
    assert row["count"] == 7


def test_record_failure_empty_job_id_and_reason_not_added_to_samples():
    state = fresh_state()
    row = r.record_failure(state, "empty", "", "", "retried")
    assert row["sample_job_ids"] == []
    assert row["sample_reasons"] == []
    assert row["count"] == 1


def test_record_failure_reasons_truncated_to_cap():
    state = fresh_state()
    long = "x" * 500
    row = r.record_failure(state, "long", "j", long, "retried")
    assert row["sample_reasons"] == [long[: r._REASON_CAP]]
    assert len(row["sample_reasons"][0]) == 200


def test_record_failure_handlers_seen_capped_at_8_most_recent():
    state = fresh_state()
    row = None
    for i in range(10):
        row = r.record_failure(state, "h", "j", "r", f"action{i}")
    assert row["handlers_seen"] == [f"action{i}" for i in range(2, 10)]
    assert row["last_action"] == "action9"


def test_record_failure_recovers_a_corrupt_non_dict_row():
    state = fresh_state()
    state.set_value(f"{r.KEY_SIGNATURE}:sigB", "corrupt-string", ttl=r.SIGNATURE_TTL_SEC)
    row = r.record_failure(state, "sigB", "j9", "x", "promoted")
    # A non-dict record is treated as a fresh row.
    assert row["count"] == 1
    assert row["last_action"] == "promoted"


def test_record_failure_uses_store_clock_when_at_is_none():
    state = fresh_state()
    before = time.time()
    row = r.record_failure(state, "live", "j", "r", "retried")
    assert before <= row["first_seen"] <= time.time()


def test_get_signature_row_returns_dict_or_none():
    state = fresh_state()
    assert r.get_signature_row(state, "nope") is None
    state.set_value(f"{r.KEY_SIGNATURE}:introw", 123, ttl=r.SIGNATURE_TTL_SEC)
    assert r.get_signature_row(state, "introw") is None
    state.set_value(f"{r.KEY_SIGNATURE}:listrow", [1, 2], ttl=r.SIGNATURE_TTL_SEC)
    assert r.get_signature_row(state, "listrow") is None
    r.record_failure(state, "real", "j", "r", "retried")
    assert r.get_signature_row(state, "real") == state.value(f"{r.KEY_SIGNATURE}:real")


def test_all_signature_rows_keys_by_signature_and_skips_non_dicts():
    state = fresh_state()
    state.set_value(f"{r.KEY_SIGNATURE}:garbagex", [1, 2], ttl=r.SIGNATURE_TTL_SEC)
    r.record_failure(state, "real", "j", "r", "retried")
    rows = r.all_signature_rows(state)
    assert list(rows) == ["real"]
    assert rows["real"]["count"] == 1


def test_all_signature_rows_includes_evicted_then_rerecorded(monkeypatch):
    state = fresh_state()
    monkeypatch.setattr(r, "SIGNATURE_MAX_ENTRIES", 3)
    for i in range(5):
        r.record_failure(state, f"sig{i}", "j", "r", "retried")
    assert list(r.all_signature_rows(state)) == ["sig2", "sig3", "sig4"]
    # An evicted signature can be re-recorded: the write supersedes the
    # tombstone, and the row comes back FRESH (count 1), not resurrected.
    r.record_failure(state, "sig0", "j", "r", "retried")
    row = r.all_signature_rows(state)["sig0"]
    assert row["count"] == 1
    assert state.value(f"{r.KEY_SIGNATURE}:sig0") == row


@pytest.mark.parametrize(
    "row,window,now,want",
    [
        (None, 100.0, 1000.0, 0),
        ({"count": 0, "last_seen": 100.0}, 100.0, 1000.0, 0),
        ({"count": 5, "last_seen": 0.0}, 100.0, 1000.0, 0),
        ({"count": 5}, 100.0, 1000.0, 0),
        ({"count": 5, "last_seen": 10.0}, 100.0, 2000.0, 0),  # stale
        ({"count": 5, "last_seen": 900.0}, 100.0, 1000.0, 5),  # edge: exactly window old
        ({"count": 5, "last_seen": 950.0}, 100.0, 1000.0, 5),  # inside window
    ],
    ids=["none", "zero-count", "zero-last", "missing-last", "stale", "edge", "inside"],
)
def test_count_within_window_bounds(row, window, now, want):
    assert r.count_within_window(row, window, now) == want


# ═══════════════════════════════════════════════════════════════════════════
# 4. Eviction to the bound
# ═══════════════════════════════════════════════════════════════════════════


def test_eviction_keeps_newest_and_tombstones_evicted(monkeypatch):
    state = fresh_state()
    monkeypatch.setattr(r, "SIGNATURE_MAX_ENTRIES", 3)
    for i in range(5):
        r.record_failure(state, f"sig{i}", "j", "r", "retried")
    # The two oldest rows are gone from the live table...
    assert list(r.all_signature_rows(state)) == ["sig2", "sig3", "sig4"]
    # ...and their keys are tombstoned in the durable store, not just absent.
    for i in (0, 1):
        key = f"{r.KEY_SIGNATURE}:sig{i}"
        assert key in state.keys("")  # the tombstone record is still listed
        assert state.value(key) is None
        # The tombstone makes the record non-dict: get_signature_row reports None.
        assert r.get_signature_row(state, f"sig{i}") is None


def test_eviction_corrupt_record_counts_as_oldest(monkeypatch):
    """A non-dict record has no recency evidence, so it is evicted first."""
    state = fresh_state()
    monkeypatch.setattr(r, "SIGNATURE_MAX_ENTRIES", 2)
    state.set_value(f"{r.KEY_SIGNATURE}:corrupt", "garbage", ttl=r.SIGNATURE_TTL_SEC)
    r.record_failure(state, "fresh", "j", "r", "retried")
    r.record_failure(state, "newer", "j", "r", "retried")
    assert list(r.all_signature_rows(state)) == ["fresh", "newer"]


# ═══════════════════════════════════════════════════════════════════════════
# 5. unknown_policy — branches (a) delivered / (b) retried / (c) needs-review
# ═══════════════════════════════════════════════════════════════════════════


def test_unknown_policy_branch_a_delivered():
    state = fresh_state()
    d = r.unknown_policy(state, _job(), UNKNOWN_REASON, commits_reachable_from_origin=True)
    assert d["action"] == "delivered"
    assert d["needs_review"] is False
    assert d["signature"] == UNKNOWN_SIG
    assert d["reason"] == UNKNOWN_REASON
    assert d["job_id"] == "job-1"
    assert d["result"]["status_note"] == "dirty_worktree/unknown_signature: commits are on origin; treated as delivered"
    assert d["result"]["dirty_worktree"] is True
    assert d["result"]["unknown_signature"] == UNKNOWN_SIG
    assert d["result"]["base_kind"] == "fix:hive-x"
    assert d["result"]["count"] == 1
    row = r.get_signature_row(state, UNKNOWN_SIG)
    assert row["last_action"] == "delivered"


def test_unknown_policy_branch_a_does_not_consume_retry_budget():
    state = fresh_state()
    job = _job()
    r.unknown_policy(state, job, UNKNOWN_REASON, commits_reachable_from_origin=True)
    key = f"{r.KEY_UNKNOWN_RETRY}:{UNKNOWN_SIG}:job-1"
    assert state.timestamps(key, ttl=r.SIGNATURE_TTL_SEC) == []
    # With reachability unknown (None) the budget is still intact: retry.
    d = r.unknown_policy(state, job, UNKNOWN_REASON)
    assert d["action"] == "retried"
    assert d["result"]["attempts_used"] == 1


def test_unknown_policy_branch_b_retries_once():
    state = fresh_state()
    job = _job()
    d = r.unknown_policy(state, job, OTHER_REASON)
    assert d["action"] == "retried"
    assert d["needs_review"] is False
    assert d["signature"] == OTHER_SIG
    assert d["job_id"] == "job-1"
    assert d["result"]["status_note"] == f"unknown_signature {OTHER_SIG}: retry 1/1 on a different host"
    assert d["result"]["unknown_signature_retry"] is True
    assert d["result"]["attempts_used"] == 1
    assert d["result"]["base_kind"] == "fix:hive-x"
    row = r.get_signature_row(state, OTHER_SIG)
    assert row["last_action"] == "retried"
    # The retry counter is durable STATE: exactly one touch, at the store clock.
    key = f"{r.KEY_UNKNOWN_RETRY}:{OTHER_SIG}:job-1"
    stamps = state.timestamps(key, ttl=r.SIGNATURE_TTL_SEC)
    assert len(stamps) == 1
    assert stamps[0] > 0


def test_unknown_policy_branch_c_parks_after_budget_exhausted():
    state = fresh_state()
    job = _job()
    first = r.unknown_policy(state, job, OTHER_REASON)
    second = r.unknown_policy(state, job, OTHER_REASON)
    third = r.unknown_policy(state, job, OTHER_REASON)
    assert first["action"] == "retried"
    assert second["action"] == "needs-review"
    assert third["action"] == "needs-review"
    assert second["needs_review"] is True
    assert second["needs_operator"] is True
    assert second["signature"] == first["signature"]
    assert second["job_id"] == "job-1"
    assert second["result"]["needs_operator"] is True
    assert second["result"]["raw_reason"] == OTHER_REASON
    assert second["result"]["sample_job_id"] == "job-1"
    assert second["result"]["unknown_signature"] == second["signature"]
    assert second["result"]["count"] == 2
    # The retry counter is spent once and stays spent: a parked job does not
    # keep consuming budget on every subsequent pass.
    key = f"{r.KEY_UNKNOWN_RETRY}:{second['signature']}:job-1"
    assert len(state.timestamps(key, ttl=r.SIGNATURE_TTL_SEC)) == 1
    row = r.get_signature_row(state, second["signature"])
    assert row["last_action"] == "needs-review"
    assert row["handlers_seen"] == ["retried", "needs-review"]


def test_unknown_policy_none_reachability_skips_branch_a():
    """commits_reachable_from_origin=None: the caller does not know, so the
    doctor does not guess delivery — branch (a) is skipped, not taken."""
    state = fresh_state()
    d = r.unknown_policy(state, _job(), UNKNOWN_REASON, commits_reachable_from_origin=None)
    assert d["action"] == "retried"
    assert r.get_signature_row(state, UNKNOWN_SIG)["last_action"] == "retried"


def test_unknown_policy_false_reachability_falls_through_to_retry():
    state = fresh_state()
    d = r.unknown_policy(state, _job(), UNKNOWN_REASON, commits_reachable_from_origin=False)
    assert d["action"] == "retried"


def test_unknown_policy_retry_budget_is_per_signature_and_job():
    state = fresh_state()
    job = _job("job-A")
    r.unknown_policy(state, job, OTHER_REASON)  # spends job-A's budget for OTHER_SIG
    # A different job with the same signature still has its own budget.
    d = r.unknown_policy(state, _job("job-B"), OTHER_REASON)
    assert d["action"] == "retried"
    # And a different signature with the same job does too.
    d2 = r.unknown_policy(state, job, UNKNOWN_REASON)
    assert d2["action"] == "retried"


def test_unknown_policy_job_without_id():
    state = fresh_state()
    job = {"kind": "fix:x"}
    raw = "fuzz: yet another shape 3 at /a/b 2026-01-03T00:00:00Z on h.example.com:1"
    d = r.unknown_policy(state, job, raw)
    assert d["action"] == "retried"
    assert d["job_id"] == ""
    assert d["result"]["attempts_used"] == 1
    # Exhausted for the empty id, too.
    d2 = r.unknown_policy(state, job, raw)
    assert d2["action"] == "needs-review"
    assert d2["result"]["sample_job_id"] == ""


def test_unknown_policy_empty_reason_records_empty_reason_signature():
    state = fresh_state()
    d = r.unknown_policy(state, _job(), "   ")
    assert d["signature"] == "empty_reason"
    assert r.get_signature_row(state, "empty_reason") is not None


def test_unknown_policy_retry_max_two(monkeypatch):
    """UNKNOWN_RETRY_MAX=2: two retries, then park."""
    state = fresh_state()
    monkeypatch.setattr(r, "UNKNOWN_RETRY_MAX", 2)
    job = _job()
    d1 = r.unknown_policy(state, job, OTHER_REASON)
    d2 = r.unknown_policy(state, job, OTHER_REASON)
    d3 = r.unknown_policy(state, job, OTHER_REASON)
    assert d1["action"] == "retried" and d1["result"]["attempts_used"] == 1
    assert d2["action"] == "retried" and d2["result"]["attempts_used"] == 2
    assert d3["action"] == "needs-review"
    # The counter holds at the budget: the parked third call does not add a touch.
    key = f"{r.KEY_UNKNOWN_RETRY}:{OTHER_SIG}:job-1"
    assert len(state.timestamps(key, ttl=r.SIGNATURE_TTL_SEC)) == 2


def test_unknown_policy_uses_store_clock_when_at_is_none():
    state = fresh_state()
    before = time.time()
    r.unknown_policy(state, _job(), UNKNOWN_REASON, commits_reachable_from_origin=True)
    after = time.time()
    row = r.get_signature_row(state, UNKNOWN_SIG)
    assert before <= row["last_seen"] <= after


# ═══════════════════════════════════════════════════════════════════════════
# 6. Gap promotion
# ═══════════════════════════════════════════════════════════════════════════


def test_gap_promotion_fires_at_threshold():
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)
    messages: list = []
    jobs: list = []
    result = r.check_gap_promotion(
        state,
        UNKNOWN_SIG,
        post_message=lambda topic, body: messages.append((topic, body)),
        open_job=lambda **kw: jobs.append(kw) or "gap-job-1",
    )
    assert result["promoted"] is True
    assert result["kind"] == r.signature_job_kind(UNKNOWN_SIG)
    assert result["kind"] == "classifier-gap:fuzz-widget-exploded-at-path-ts-on-host"
    assert result["count"] == r.UNKNOWN_PROMOTE_COUNT
    assert result["job"] == "gap-job-1"
    # The message is posted once, with the row's evidence.
    assert messages and messages[0][0] == "doctor.classifier_gap"
    assert messages[0][1]["signature"] == UNKNOWN_SIG
    assert messages[0][1]["count"] == r.UNKNOWN_PROMOTE_COUNT
    assert messages[0][1]["sample_job_ids"] == ["job-0", "job-1", "job-2"]
    assert messages[0][1]["raw_reasons"] == ["raw shape 0", "raw shape 1", "raw shape 2"]
    # The job is opened once, needs-review, kind from the signature.
    assert len(jobs) == 1
    assert jobs[0]["kind"] == result["kind"]
    assert jobs[0]["status"] == "needs-review"
    assert "raw reasons" in jobs[0]["description"]
    assert "job-0" in jobs[0]["description"]
    # The promotion is recorded in the signature table.
    row = r.get_signature_row(state, UNKNOWN_SIG)
    assert "promoted" in row["handlers_seen"]
    assert row["last_action"] == "promoted"


def test_gap_promotion_below_threshold_does_not_fire():
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT - 1)
    result = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert result == {
        "promoted": False,
        "reason": f"count {r.UNKNOWN_PROMOTE_COUNT - 1} below threshold {r.UNKNOWN_PROMOTE_COUNT}",
    }
    # No promotion recorded.
    assert r.get_signature_row(state, UNKNOWN_SIG)["last_action"] == "needs-review"


def test_gap_promotion_no_row_is_count_zero():
    state = fresh_state()
    result = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert result == {"promoted": False, "reason": f"count 0 below threshold {r.UNKNOWN_PROMOTE_COUNT}"}


def test_gap_promotion_never_fires_for_handled_signature():
    state = fresh_state()
    _seed_signature(state, KNOWN_SIG, 10)
    assert r.signature_is_handled(KNOWN_SIG) is True
    result = r.check_gap_promotion(state, KNOWN_SIG)
    assert result == {"promoted": False, "reason": "signature already has a handler row"}


def test_signature_is_handled_reflects_manifest():
    assert r.signature_is_handled(KNOWN_SIG) is True
    assert r.signature_is_handled(UNKNOWN_SIG) is False
    assert r.signature_is_handled("totally novel shape xyz") is False
    assert r.signature_is_handled("") is False
    assert r.signature_is_handled("   ") is False


def test_gap_promotion_dedup_within_window_at_store_clock():
    """At the store (wall) clock — the production configuration — the dedup
    mark is visible: a second call within the window does not re-promote."""
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)
    first = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert first["promoted"] is True
    second = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert second == {"promoted": False, "reason": "gap job already open for this signature in the window"}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Defect (characterisation 2026-11-07): check_gap_promotion documents the gap job as "
        "'durably deduped (at most one per signature per 7 d)' but the dedup mark is written "
        "with the caller's `now` (state.mark(gap_key, ttl, at=now)). When now is a past "
        "timestamp, the store's wall clock is already beyond now+ttl when the mark is read "
        "back, so the record is pruned as expired: state.seen(gap_key) is False and the "
        "same signature re-promotes inside the 7-day window. Production doctor.py never "
        "passes an explicit now to check_gap_promotion, so the defect is latent there — "
        "but the documented 'at most one per 7d' contract is broken for any caller that "
        "does. Pinned, not fixed: production code is out of scope for this job."
    ),
)
def test_gap_promotion_dedup_is_durable_for_an_explicit_now():
    """Documented behaviour: at most one gap job per signature per 7 days,
    regardless of the caller's clock. Pinned as a defect."""
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)
    # Far enough in the past that the store's wall clock is beyond
    # now + UNKNOWN_PROMOTE_WINDOW_SEC when the mark is read back.
    past_now = time.time() - (r.UNKNOWN_PROMOTE_WINDOW_SEC + 3600.0)
    first = r.check_gap_promotion(state, UNKNOWN_SIG, now=past_now)
    assert first["promoted"] is True
    second = r.check_gap_promotion(state, UNKNOWN_SIG, now=past_now + 60.0)
    # The documented contract: the second call within the window is deduped.
    assert second["promoted"] is False


def test_gap_promotion_hook_failure_does_not_mark_dedup():
    """If either hook raises, the signature is not marked promoted and the
    next cycle retries the gap (module docstring, lines 478-479)."""
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)

    def boom(*a, **k):
        raise RuntimeError("bus down")

    with pytest.raises(RuntimeError, match="bus down"):
        r.check_gap_promotion(state, UNKNOWN_SIG, post_message=boom)
    # Retry succeeds: the mark was not written.
    retry = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert retry["promoted"] is True


def test_gap_promotion_open_job_failure_does_not_mark_dedup():
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)

    def bad_job(**kw):
        raise RuntimeError("job open failed")

    with pytest.raises(RuntimeError, match="job open failed"):
        r.check_gap_promotion(state, UNKNOWN_SIG, open_job=bad_job)
    retry = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert retry["promoted"] is True


def test_gap_promotion_without_hooks_posts_and_opens_nothing():
    state = fresh_state()
    _seed_signature(state, UNKNOWN_SIG, r.UNKNOWN_PROMOTE_COUNT)
    result = r.check_gap_promotion(state, UNKNOWN_SIG)
    assert result["promoted"] is True
    assert result["job"] is None
    assert set(result) == {"promoted", "kind", "count", "job", "message"}


def test_gap_promotion_message_samples_capped_at_3():
    state = fresh_state()
    for i in range(5):
        r.record_failure(state, UNKNOWN_SIG, f"job-{i}", f"raw {i}", "needs-review")
    messages: list = []
    r.check_gap_promotion(state, UNKNOWN_SIG, post_message=lambda t, b: messages.append((t, b)))
    # The row carries 5 sample job ids / reasons; the message carries at most 3
    # job ids, all 5 reasons.
    assert messages[0][1]["sample_job_ids"] == ["job-0", "job-1", "job-2"]
    assert messages[0][1]["raw_reasons"] == [f"raw {i}" for i in range(5)]


# ═══════════════════════════════════════════════════════════════════════════
# 7. Coverage report
# ═══════════════════════════════════════════════════════════════════════════


def _seed_coverage_state(state):
    r.record_failure(state, UNKNOWN_SIG, "c1", "raw", "retried")
    r.record_failure(state, UNKNOWN_SIG, "c2", "raw", "needs-review")
    r.record_failure(state, KNOWN_SIG, "c3", "raw", "retried")


def test_coverage_report_writes_file_and_posts(scratch_dir):
    state = fresh_state()
    _seed_coverage_state(state)
    posts: list = []
    payload = r.coverage_report(state, coverage_dir=scratch_dir, post_message=lambda t, b: posts.append((t, b)))
    # The file is written with the UTC date (the report covers "now").
    date = time.strftime("%Y-%m-%d", time.gmtime())
    assert payload["date"] == date
    path = scratch_dir / f"coverage-{date}.json"
    assert path.exists()
    on_disk = json.loads(path.read_text())
    assert {k: v for k, v in payload.items() if k != "path"} == on_disk
    assert payload["path"] == str(path)
    # The file ends with a newline.
    assert path.read_text().endswith("\n")
    # generated_at is the store clock.
    assert abs(payload["generated_at"] - time.time()) < 30
    # The post carries the full payload plus a capped top.
    assert posts and posts[0][0] == "doctor.coverage"
    assert posts[0][1]["top"] == payload["top"][: r.COVERAGE_POST_TOP_N]
    assert posts[0][1]["counts"] == payload["counts"]
    # The payload itself.
    assert payload["total_signatures"] == 2
    by_sig = {e["signature"]: e for e in payload["top"]}
    assert by_sig[UNKNOWN_SIG]["status"] == "unknown"
    assert by_sig[UNKNOWN_SIG]["count"] == 2
    assert by_sig[KNOWN_SIG]["status"] == "handled"
    assert by_sig[KNOWN_SIG]["count"] == 1
    assert payload["counts"] == {"handled": 1, "unknown": 1, "promoted": 0}


def test_coverage_report_status_promoted_via_last_action_or_handlers_seen(scratch_dir):
    # Case 1: last_action == "promoted".
    state = fresh_state()
    r.record_failure(state, PROMOTED_SIG, "c4", "raw", "retried")
    r.record_failure(state, PROMOTED_SIG, "c5", "raw", "promoted")
    p1 = r.coverage_report(state, coverage_dir=scratch_dir)
    e1 = [e for e in p1["top"] if e["signature"] == PROMOTED_SIG][0]
    assert e1["status"] == "promoted"
    # Case 2: last_action is no longer "promoted" but handlers_seen still has it.
    state2 = fresh_state()
    r.record_failure(state2, PROMOTED_SIG, "x", "r", "promoted")
    r.record_failure(state2, PROMOTED_SIG, "x", "r", "retried")
    p2 = r.coverage_report(state2, coverage_dir=scratch_dir)
    e2 = [e for e in p2["top"] if e["signature"] == PROMOTED_SIG][0]
    assert e2["status"] == "promoted"
    # The promotion stays in handlers_seen (most recent last) even after a
    # later different action overwrote last_action.
    row2 = r.get_signature_row(state2, PROMOTED_SIG)
    assert row2["handlers_seen"] == ["promoted", "retried"]
    assert row2["last_action"] == "retried"


def test_coverage_report_top_capped_at_20_and_post_at_10(scratch_dir):
    state = fresh_state()
    for i in range(25):
        s = r.failure_signature(
            f"fuzz: unclaimed shape kind word{i} at /a/b 2026-01-01T00:00:00Z on q{i:04d}.example.com:1"
        )
        r.record_failure(state, s, "c", "r", "retried")
    posts: list = []
    payload = r.coverage_report(state, coverage_dir=scratch_dir, post_message=lambda t, b: posts.append((t, b)))
    assert payload["total_signatures"] == 25
    assert len(payload["top"]) == r.COVERAGE_TOP_N == 20
    assert len(posts[0][1]["top"]) == r.COVERAGE_POST_TOP_N == 10
    assert posts[0][1]["top"] == payload["top"][:10]


def test_coverage_report_sorted_by_count_desc_then_signature_asc(scratch_dir):
    state = fresh_state()
    a = r.failure_signature("fuzz: tie alpha 1 at /a/b 2026-01-01T00:00:00Z on q.example.com:1")
    b = r.failure_signature("fuzz: tie beta 1 at /a/b 2026-01-01T00:00:00Z on q.example.com:1")
    r.record_failure(state, a, "j", "r", "retried")
    r.record_failure(state, b, "j", "r", "retried")
    payload = r.coverage_report(state, coverage_dir=scratch_dir)
    assert [e["signature"] for e in payload["top"]] == sorted([a, b])


def test_coverage_report_empty_state(scratch_dir):
    state = fresh_state()
    payload = r.coverage_report(state, coverage_dir=scratch_dir)
    assert payload["total_signatures"] == 0
    assert payload["top"] == []
    assert payload["counts"] == {"handled": 0, "unknown": 0, "promoted": 0}
    path = scratch_dir / f"coverage-{payload['date']}.json"
    assert path.exists()


def test_coverage_report_creates_missing_parent_dirs(scratch_dir):
    state = fresh_state()
    deep = scratch_dir / "a" / "b" / "c"
    r.record_failure(state, UNKNOWN_SIG, "c1", "raw", "retried")
    r.coverage_report(state, coverage_dir=deep)
    assert deep.is_dir()
    coverage_files = [p for p in deep.iterdir() if p.name.startswith("coverage-")]
    assert len(coverage_files) == 1
    assert coverage_files[0].parent == deep


def test_coverage_report_uses_default_coverage_dir_when_none(scratch_dir, monkeypatch):
    state = fresh_state()
    monkeypatch.setattr(r, "COVERAGE_DIR", scratch_dir)
    r.record_failure(state, UNKNOWN_SIG, "c1", "raw", "retried")
    payload = r.coverage_report(state)
    assert Path(payload["path"]).parent == scratch_dir


def test_coverage_due_and_mark_coverage_done():
    state = fresh_state()
    assert r.coverage_due(state) is True  # never marked
    r.mark_coverage_done(state)
    # The interval starts at the store clock.
    assert r.coverage_due(state) is False
    assert r.coverage_due(state, now=time.time() + 1) is False
    assert r.coverage_due(state, now=time.time() + r.COVERAGE_INTERVAL_SEC - 1) is False
    assert r.coverage_due(state, now=time.time() + r.COVERAGE_INTERVAL_SEC) is True


def test_coverage_due_with_explicit_past_now_measures_interval_from_now():
    """With an explicit past ``now``, the interval is measured from that now:
    due at now + interval, not before. ``last_mark`` reads with ``ttl=None``
    (verified: it never expires a record), so the mark survives regardless of
    the wall clock and the interval arithmetic is exact in the caller's time
    base — no wall-clock dependence."""
    state = fresh_state()
    past_now = time.time() - (r.COVERAGE_INTERVAL_SEC + 3600.0)
    r.mark_coverage_done(state, now=past_now)
    # last_mark(ttl=None) is immune to wall-clock pruning: the mark is read
    # back exactly as written, even though it is > COVERAGE_INTERVAL_SEC old.
    assert state.last_mark(f"{r.KEY_COVERAGE}:last") == past_now
    assert r.coverage_due(state, now=past_now + 1) is False
    assert r.coverage_due(state, now=past_now + r.COVERAGE_INTERVAL_SEC - 1) is False
    assert r.coverage_due(state, now=past_now + r.COVERAGE_INTERVAL_SEC) is True


def test_handle_coverage_request_delegates_to_report(scratch_dir, monkeypatch):
    state = fresh_state()
    r.record_failure(state, UNKNOWN_SIG, "c1", "raw", "retried")
    # Point the default dir at the scratch dir so no live path is touched.
    monkeypatch.setattr(r, "COVERAGE_DIR", scratch_dir)
    payload = r.handle_coverage_request(state)
    assert isinstance(payload, dict)
    assert payload["total_signatures"] == 1
    assert Path(payload["path"]).parent == scratch_dir


# ═══════════════════════════════════════════════════════════════════════════
# 8. Tunables and key prefixes (module constants)
# ═══════════════════════════════════════════════════════════════════════════


def test_module_constants_are_sane():
    assert r.KEY_SIGNATURE == "sig"
    assert r.KEY_UNKNOWN_RETRY == "unknown_retry"
    assert r.KEY_COVERAGE == "coverage"
    assert r.SIGNATURE_TTL_SEC == 30 * 86400
    assert r.SIGNATURE_MAX_ENTRIES == 500
    assert r.SIGNATURE_SAMPLE_JOBS_MAX == 5
    assert r.SIGNATURE_REASONS_MAX == 5
    assert r.UNKNOWN_PROMOTE_COUNT == 3
    assert r.UNKNOWN_PROMOTE_WINDOW_SEC == 7 * 86400
    assert r.COVERAGE_INTERVAL_SEC == 24 * 3600
    assert r.COVERAGE_TOP_N == 20
    assert r.COVERAGE_POST_TOP_N == 10


def test_gap_job_key_uses_sig_prefix():
    """The gap key reuses the sig: prefix (documented key-prefix contract)."""
    assert r._gap_job_key("abc def") == f"{r.KEY_SIGNATURE}:gap:abc def"
    assert r._gap_job_key("abc def").startswith(r.KEY_SIGNATURE + ":")


def test_unknown_retry_key_shape():
    assert f"{r.KEY_UNKNOWN_RETRY}:{UNKNOWN_SIG}:job-1" == f"unknown_retry:{UNKNOWN_SIG}:job-1"
