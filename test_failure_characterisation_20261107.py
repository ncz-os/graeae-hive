"""Characterisation tests for ``hive/bus/domain/failure.py`` (2026-11-07).

Pins the module's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a control-plane router test
three layers away. No production code is touched by this task; where a pinned
behaviour looks like a defect it is pinned with ``xfail(strict=True)`` on the
defensible WANT and a passing companion assertion on the current answer, so a
"fix" of either direction is detected (the xfail XPASSes and fails the suite,
forcing a deliberate pin update).

The module is the bus-side half of the infrastructure-failure contract:

* ``engine_unavailable(metadata)`` — the per-AGENT guard used at
  claim/submit time (``hive/bus/routers/jobs.py`` ``_claim_health`` and the
  submit eligibility loop). It answers "is this agent's engine down" from a
  single ``agents.metadata`` cell, which the repository stores as a JSON
  string, so the function accepts both a raw string and a decoded object.
* ``infrastructure_failure(result)`` — the per-RESULT classifier used on the
  ``failed`` result path (``update_job``): an infrastructure attempt returns a
  failure class (``engine_cancel_unacknowledged`` / ``engine_unavailable`` /
  ``provider_idle_timeout``) and the caller re-queues the job preserving
  evidence; anything else returns ``None`` and the job stays ``failed``.
  Hold/routing refusals are delegated to
  ``retry_policy._is_blocked_result`` — never an infra retry.

Pinned surface (every public name, every branch, every constant set):

* ``engine_unavailable`` — the JSON-string path (valid JSON in dict / list /
  scalar / null shape, unparseable strings treated as unavailable, leading
  whitespace tolerated), the plain-dict path (all four status values,
  ``engine_ready is False`` short-circuit, ``None`` / absent / non-literal
  values ignored) and the non-dict path (``None``, numbers, bools, lists,
  arbitrary objects all "available").
* ``infrastructure_failure`` — the early-out gate (non-dict results,
  ``retryable is False``, and every hold marker ``_is_blocked_result``
  recognises, in every hold key and in the hyphenated string forms), the
  six protection/routing refusal markers (checked before classification, in
  underscore form), the three cancel-unacknowledged substrings (and that the
  hyphenated / spaced variants of those two are NOT matched — raw substring
  on the lowercased evidence, unlike the hold normaliser which maps
  ``_``/space to ``-``), the ``daemon_lost`` exact ``failure_reason`` (case-
  sensitive, so ``"Daemon Lost"`` is not), the two daemon-liveness
  substrings (``daemon stopped by pid``, ``socket is gone`` — the latter
  matches even without ``daemon.sock`` present), the ``daemon.sock`` AND
  word-combination (``unreachable`` / ``connection refused`` / ``no such
  file`` / ``socket is gone``; each word alone without ``daemon.sock`` does
  not match, and ``daemon.sock`` alone does not match), the provider-idle
  pair (``provider idle timeout`` / ``provider_idle_timeout``, case-
  insensitive via the lowercasing), the evidence construction itself (all
  six evidence keys in order, each coalesced with ``or`` so ``None`` and
  ``0`` fall through to the next key), and the priority order (refusals >
  cancel > engine_unavailable > provider_idle_timeout > None).

Defects pinned by ``TestPinnedDefects`` (each as an ``xfail(strict=True)``
on the defensible WANT plus a passing companion pin on the current answer):

* **D1** — ``engine_unavailable`` treats an EMPTY (or whitespace-only)
  metadata string as "unavailable", but a NULL metadata cell is "available".
  Both shapes mean "the row carries no engine status at all" — the same
  logical absence is answered oppositely because ``""`` fails ``json.loads``
  (the fail-safe branch) while ``"null"`` parses to ``None`` and the
  non-dict branch answers ``False``. The claim path (``_claim_health``)
  therefore EXCLUDES an agent whose metadata cell is the empty string — a
  row that was never stamped with an engine status at all — while it INCLUDES
  an agent whose cell was explicitly cleared to ``"null"``.
* **D2** — the ``daemon.sock`` daemon-liveness rule requires a second word
  (``unreachable`` / ``connection refused`` / ``no such file`` / ``socket is
  gone``) in the SAME evidence blob. The worker's own preflight report
  (``deploy/hive_worker.py``: ``"daemon.sock preflight failed:
  <ExcType>: <ExcMsg>"`` plus ``failure_reason: "daemon_lost"``) is caught
  today ONLY by the ``failure_reason == "daemon_lost"`` branch. The
  classification is therefore coupled to two independent facts (the
  ``failure_reason`` literal and the word-list) that nothing enforces
  together: a preflight-shaped error carrying a different
  ``failure_reason`` falls through to ``None`` — a dead-daemon report
  classified as a work failure, spending the submitter's retry budget.

No new test dependencies are introduced (unittest, pytest, stdlib only);
every test runs against fake dicts and strings with no temp dirs, no network
and no bus access.
"""

from __future__ import annotations

import unittest

import pytest

from hive.bus.domain.failure import engine_unavailable, infrastructure_failure

# ---------------------------------------------------------------------------
# engine_unavailable
# ---------------------------------------------------------------------------


class TestEngineUnavailableStrings(unittest.TestCase):
    """The JSON-string path: metadata arrives as the raw ``agents.metadata`` cell."""

    def test_valid_json_dict_shapes(self):
        self.assertTrue(engine_unavailable('{"engine_ready": false}'))
        self.assertTrue(engine_unavailable('{"engine_status": "down"}'))
        self.assertTrue(engine_unavailable('{"engine_status": "unreachable"}'))
        self.assertTrue(engine_unavailable('{"engine_status": "stopped"}'))
        self.assertTrue(engine_unavailable('{"engine_status": "unhealthy"}'))
        # both signals present and in disagreement — engine_ready wins
        self.assertTrue(engine_unavailable('{"engine_ready": false, "engine_status": "up"}'))
        self.assertTrue(engine_unavailable('{"engine_status": "down", "engine_ready": true}'))
        # leading whitespace is still valid JSON
        self.assertTrue(engine_unavailable('   {"engine_ready": false}   '))
        # a status value that is not one of the four does not fire
        self.assertFalse(engine_unavailable('{"engine_status": "up"}'))
        self.assertFalse(engine_unavailable('{"engine_status": "pending"}'))

    def test_engine_ready_is_the_literal_false_only(self):
        # `is False` — not truthiness: 0 / "false" / None are not False
        self.assertFalse(engine_unavailable('{"engine_ready": true}'))
        self.assertFalse(engine_unavailable('{"engine_ready": "false"}'))
        self.assertFalse(engine_unavailable('{"engine_ready": 0}'))
        self.assertFalse(engine_unavailable('{"engine_ready": null}'))

    def test_status_is_exact_case_sensitive_string(self):
        # the set membership is literal: case matters, a trailing space is not
        # in the set
        self.assertFalse(engine_unavailable('{"engine_status": "DOWN"}'))
        self.assertFalse(engine_unavailable('{"engine_status": "Down"}'))
        self.assertFalse(engine_unavailable('{"engine_status": "unhealthy "}'))
        self.assertFalse(engine_unavailable('{"engine_status": " down"}'))

    def test_null_and_non_dict_json_are_available(self):
        # parses to a non-dict (null, bool, number, list, scalar) → not down
        self.assertFalse(engine_unavailable("null"))
        self.assertFalse(engine_unavailable("true"))
        self.assertFalse(engine_unavailable("123"))
        self.assertFalse(engine_unavailable("[1]"))
        self.assertFalse(engine_unavailable('{"x": false}'))

    def test_list_of_down_engines_is_available(self):
        # a JSON array is not a dict: the guard is for a single agent row
        self.assertFalse(engine_unavailable('[{"engine_ready": false}]'))
        self.assertFalse(engine_unavailable("[]"))

    def test_unparseable_strings_are_unavailable(self):
        # fail-safe: a string the bus wrote but we cannot read says "unavailable"
        self.assertTrue(engine_unavailable("not json"))
        self.assertTrue(engine_unavailable("["))
        self.assertTrue(engine_unavailable('{"a":}'))
        self.assertTrue(engine_unavailable('{"engine_ready"}'))


class TestEngineUnavailableNonStrings(unittest.TestCase):
    """The plain-dict and non-dict paths (the repository decodes before some callers)."""

    def test_dict_shapes(self):
        self.assertTrue(engine_unavailable({"engine_ready": False}))
        self.assertTrue(engine_unavailable({"engine_status": "down"}))
        self.assertTrue(engine_unavailable({"engine_status": "unreachable"}))
        self.assertTrue(engine_unavailable({"engine_status": "stopped"}))
        self.assertTrue(engine_unavailable({"engine_status": "unhealthy"}))
        self.assertFalse(engine_unavailable({}))
        self.assertFalse(engine_unavailable({"engine_ready": None}))
        self.assertFalse(engine_unavailable({"engine_status": None}))
        self.assertFalse(engine_unavailable({"other": "down"}))

    def test_non_dict_values_are_available(self):
        # NOTE: empty string "" and whitespace "   " are NOT in this list —
        # they are handled by the JSON fail-safe branch (D1a/D1b defects).
        # All other non-dict values are "available": booleans, numbers,
        # lists, tuples, arbitrary objects. Non-JSON strings like "down"
        # are NOT in this list either — they hit the same fail-safe branch
        # as "" (D1a) and are reported unavailable.
        for value in (None, 0, 1, 4.5, True, False, [], ()):
            self.assertFalse(engine_unavailable(value), repr(value))
        self.assertFalse(engine_unavailable(object()))


class TestPinnedDefects(unittest.TestCase):
    """D1 and D2 — behaviours that look wrong, pinned against the current code.

    The WANT (defensible behaviour) is asserted and marked xfail(strict=True):
    it fails under the current production code, and if a later change fixes
    the defect the XPASS fails the suite and forces a deliberate pin update.
    The companion tests below pin the CURRENT behaviour as passing assertions
    so the exact defect shape is also visible without reading the xfail.
    """

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "D1a (defect, pinned 2026-11-07): the EMPTY metadata string means "
            "'no engine status was ever recorded' — the same logical absence as "
            "a `null` cell (which is answered 'available', see the companion "
            "passing pin). But `json.loads('')` raises and the fail-safe branch "
            "answers 'unavailable', so _claim_health EXCLUDES an agent whose "
            "metadata cell is '' — a row that was never stamped with an engine "
            "status at all — while it INCLUDES one whose cell is 'null'."
        ),
    )
    def test_d1_empty_metadata_string_should_be_available(self):
        """Want: an empty metadata cell is the same logical absence as `null`
        and should be reported available. Reality: it is reported unavailable
        (fail-safe branch). The companion pin
        ``test_d1_empty_metadata_string_is_unavailable_today`` locks the
        current answer so the asymmetry with `null` is explicit."""
        self.assertFalse(engine_unavailable(""))

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "D1b (defect, pinned 2026-11-07): a whitespace-only metadata cell "
            "is treated exactly like the empty cell — unparseable → fail-safe "
            "→ unavailable — even though it is semantically the same 'absent' "
            "value as `null`."
        ),
    )
    def test_d1_whitespace_metadata_string_should_be_available(self):
        """Want: a whitespace-only cell is reported available (same as `null`).
        Reality: reported unavailable. Companion pin:
        ``test_d1_whitespace_metadata_string_is_unavailable_today``."""
        self.assertFalse(engine_unavailable("   "))

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "D2 (defect, pinned 2026-11-07): the daemon-liveness rule is "
            "`daemon.sock` AND a second word from a fixed list. The worker's "
            "own preflight error text ('daemon.sock preflight failed: ...') "
            "is caught today ONLY by the `failure_reason == 'daemon_lost'` "
            "branch; the same text with any other failure_reason (or via a "
            "different evidence key only) falls through to None — a dead-"
            "daemon report spent as a work failure. The AND-word rule itself "
            "is pinned by TestEngineUnavailableResult; this pin is the case "
            "where the coupling bites."
        ),
    )
    def test_d2_daemon_sock_report_without_daemon_lost_should_be_classified(self):
        """Want: a daemon.sock report is classified as engine_unavailable
        regardless of the failure_reason value. Reality: without
        `failure_reason == 'daemon_lost'` the report falls through to None.
        Companion pin:
        ``test_d2_daemon_sock_without_daemon_lost_is_not_classified_today``."""
        self.assertIsNotNone(
            infrastructure_failure({"failure_reason": "worker_crashed", "error": "daemon.sock is missing"})
        )

    # --- companion pins: the CURRENT behaviour, asserted as passing ---------

    def test_d1_empty_metadata_string_is_unavailable_today(self):
        """The current (defective) answer to an empty cell, pinned so a change
        in either direction is detected: this asserts ``True`` while the xfail
        above asserts the WANT ``False``."""
        self.assertTrue(engine_unavailable(""))

    def test_d1_whitespace_metadata_string_is_unavailable_today(self):
        self.assertTrue(engine_unavailable("   "))

    def test_d1_null_metadata_cell_is_available(self):
        """The `null` side of the D1 asymmetry: it parses, is a non-dict, and
        is reported available. Together with the D1a/D1b xfails this pins the
        exact 'absent shapes answered oppositely' defect."""
        self.assertFalse(engine_unavailable("null"))

    def test_d2_daemon_sock_without_daemon_lost_is_not_classified_today(self):
        """The current (defective) answer: daemon.sock evidence without a
        recognised second word AND without `failure_reason == 'daemon_lost'`
        is not classified."""
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock preflight failed: timeout"}))
        self.assertIsNone(
            infrastructure_failure({"failure_reason": "worker_crashed", "error": "daemon.sock is missing"})
        )


# ---------------------------------------------------------------------------
# infrastructure_failure — early-out gate
# ---------------------------------------------------------------------------


class TestInfrastructureFailureGate(unittest.TestCase):
    """Non-dict results, ``retryable is False``, and every hold marker."""

    def test_non_dict_results_are_not_classified(self):
        for result in (None, "engine down", 42, 4.5, [], True, False, object()):
            self.assertIsNone(infrastructure_failure(result), repr(result))

    def test_retryable_false_blocks_even_with_infra_evidence(self):
        # `is False` literal — an explicit "do not retry" wins over the evidence
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock is unreachable", "retryable": False}))
        self.assertIsNone(infrastructure_failure({"error": "provider_idle_timeout", "retryable": False}))
        self.assertIsNone(infrastructure_failure({"error": "session-cancel unacknowledged", "retryable": False}))

    def test_retryable_true_and_other_values_do_not_block(self):
        self.assertEqual(
            infrastructure_failure({"error": "daemon.sock is unreachable", "retryable": True}), "engine_unavailable"
        )
        self.assertIsNone(infrastructure_failure({"retryable": None}))
        self.assertIsNone(infrastructure_failure({"retryable": 0}))

    def test_hold_markers_block_classification(self):
        # explicit hold keys (non-empty, non-False values are holds)
        for key in (
            "held",
            "hold",
            "manual_review",
            "requires_manual_review",
            "needs_review",
            "superseded",
            "superseded_by",
            "needs_operator",
            "operator_hold",
            "protection_violation",
        ):
            result = {key: True, "error": "daemon.sock is unreachable"}
            self.assertIsNone(infrastructure_failure(result), key)

    def test_hold_markers_ignore_false_and_empty(self):
        # `val is not None and val is not False and val != ""` — these are NOT holds
        self.assertEqual(
            infrastructure_failure({"superseded": False, "error": "daemon.sock is unreachable"}), "engine_unavailable"
        )
        self.assertEqual(
            infrastructure_failure({"superseded_by": "", "error": "daemon.sock is unreachable"}), "engine_unavailable"
        )
        self.assertIsNone(infrastructure_failure({"held": None, "error": "plain work failure"}))

    def test_hyphenated_hold_strings_block_in_every_status_key(self):
        # the normaliser maps _ and space to - and the regex requires word
        # boundaries, so the hyphenated form fires in every scanned key.
        # NOTE: "hold" and "held" are NOT in the never_retry regex list —
        # they are handled by the exact-match branch (`norm in ("hold", "held")`).
        # Use a SECOND evidence key (not the same key as the marker) so the
        # dict literal does not overwrite the marker.
        for key in ("failure_reason", "worker_error", "reason", "status", "error", "message", "stderr", "tail"):
            second_key = "error" if key != "error" else "failure_reason"
            for marker in (
                "protection-violation",
                "host-declines-kind",
                "released-by-host",
                "no-workspace-for-kind",
                "no-workspace-for-repo",
                "no-repo-mapping",
                "operator-hold",
                "manual-review",
                "needs-review",
                "needs-operator",
                "superseded",
            ):
                self.assertIsNone(
                    infrastructure_failure({key: marker, second_key: "daemon.sock is unreachable"}),
                    f"{key}={marker}",
                )

    def test_hold_exact_match_is_normalised_case_and_whitespace(self):
        # `norm in ("hold", "held")` after lower/strip/space→hyphen/underscore→hyphen.
        # "on-hold" normalises to "on-hold" which is NOT in the exact-match set.
        self.assertEqual(
            infrastructure_failure({"status": "on-hold", "error": "daemon.sock is unreachable"}), "engine_unavailable"
        )
        self.assertIsNone(infrastructure_failure({"status": "hold-y"}))
        self.assertIsNone(infrastructure_failure({"status": "holdy"}))
        self.assertIsNone(infrastructure_failure({"status": "onhold"}))
        # "hold" / "held" exact (after normalisation) ARE holds
        self.assertIsNone(infrastructure_failure({"status": "hold", "error": "daemon.sock is unreachable"}))
        self.assertIsNone(infrastructure_failure({"status": " HELD ", "error": "daemon.sock is unreachable"}))
        self.assertIsNone(infrastructure_failure({"status": "Hold", "error": "daemon.sock is unreachable"}))

    def test_never_retry_markers_use_word_boundary_regex(self):
        # (?<![a-z0-9])…(?![a-z0-9]) — an embedded occurrence is not a hold,
        # but a hyphenated boundary is
        self.assertEqual(
            infrastructure_failure({"status": "xreleased-by-host", "error": "daemon.sock is unreachable"}),
            "engine_unavailable",
        )
        self.assertEqual(
            infrastructure_failure({"status": "released-by-hostx", "error": "daemon.sock is unreachable"}),
            "engine_unavailable",
        )
        # hyphen IS a boundary: -held- and -x- are holds
        self.assertIsNone(
            infrastructure_failure({"status": "released-by-host-y", "error": "daemon.sock is unreachable"})
        )
        self.assertIsNone(
            infrastructure_failure({"status": "pre-released-by-host", "error": "daemon.sock is unreachable"})
        )

    def test_non_string_status_values_are_ignored_by_hold_scan(self):
        # only string values are normalised in the hold scan; numbers are skipped
        self.assertIsNone(infrastructure_failure({"status": 500}))
        # NOTE: a dict value in an evidence key is NOT skipped by the hold scan
        # (it is skipped because isinstance(val, str) is False), but it IS
        # included in the evidence blob via str(result.get(k) or "") — so
        # str({"nested": "daemon.sock is unreachable"}) contains "daemon.sock"
        # and the word "unreachable" (from the dict's repr), and the
        # daemon.sock AND-word rule fires.
        self.assertEqual(
            infrastructure_failure({"error": {"nested": "daemon.sock is unreachable"}}),
            "engine_unavailable",
        )


# ---------------------------------------------------------------------------
# infrastructure_failure — protection/routing refusal markers
# ---------------------------------------------------------------------------


class TestRefusalMarkers(unittest.TestCase):
    """The six markers checked before classification (underscore form)."""

    def test_all_six_markers_block(self):
        # The marker scan is a raw substring on the lowercased evidence blob.
        # When the marker is in the "error" key AND "daemon.sock is unreachable"
        # is also in "error", the hold scan (which fires on "daemon.sock is
        # unreachable" via the never_retry regex) already blocks classification.
        # The refusal marker scan is tested here with the marker in a key OTHER
        # than "error" so the two mechanisms are independent.
        for marker in (
            "protection_violation",
            "host_declines_kind",
            "released_by_host",
            "no_workspace_for_kind",
            "no_workspace_for_repo",
            "no_repo_mapping",
        ):
            for key in ("failure_reason", "worker_error", "stderr", "tail", "exception_type"):
                self.assertIsNone(
                    infrastructure_failure({key: marker, "error": "daemon.sock is unreachable"}),
                    f"{key}={marker}",
                )
            # and in the error key itself (the hold scan also blocks, but the
            # refusal scan sees it too — both mechanisms agree)
            self.assertIsNone(
                infrastructure_failure({"error": marker, "worker_error": "daemon.sock is unreachable"}),
                f"error={marker}",
            )

    def test_markers_beat_infra_evidence(self):
        # refusal + infra evidence in the same report → refusal wins
        self.assertIsNone(
            infrastructure_failure(
                {
                    "failure_reason": "protection_violation",
                    "error": "daemon.sock is unreachable",
                    "stderr": "provider idle timeout",
                }
            )
        )

    def test_markers_are_case_insensitive_substrings(self):
        # evidence is lowercased before the marker scan
        self.assertIsNone(infrastructure_failure({"error": "PROTECTION_VIOLATION: outside workspace"}))

    def test_markers_are_substring_matches_no_word_boundary(self):
        # unlike the hold scan, the refusal scan is a raw substring: an embedded
        # occurrence also blocks
        self.assertIsNone(infrastructure_failure({"error": "xprotection_violationy"}))


# ---------------------------------------------------------------------------
# infrastructure_failure — engine_cancel_unacknowledged
# ---------------------------------------------------------------------------


class TestCancelUnacknowledged(unittest.TestCase):
    """The three cancel substrings, second priority after refusals."""

    def test_all_three_substrings_fire(self):
        for text in ("not cancelled", "cancel unacknowledged", "session-cancel unacknowledged"):
            for key in ("failure_reason", "worker_error", "error", "stderr", "tail", "exception_type"):
                self.assertEqual(infrastructure_failure({key: text}), "engine_cancel_unacknowledged", f"{key}={text}")

    def test_substring_matches_ignore_boundaries(self):
        # raw `in` on the lowercased blob — embedded occurrences also fire
        self.assertEqual(infrastructure_failure({"error": "x cancel unacknowledgedy"}), "engine_cancel_unacknowledged")
        self.assertEqual(
            infrastructure_failure({"error": "task not cancelled by user"}), "engine_cancel_unacknowledged"
        )

    def test_hyphen_and_underscore_variants_do_not_fire(self):
        # the cancel scan is a literal substring on the lowercased evidence.
        # "session-cancel unacknowledged" (space after hyphen) DOES match the
        # "cancel unacknowledged" substring. But the fully-hyphenated form
        # "session-cancel-unacknowledged" and the underscore form
        # "cancel_unacknowledged" do NOT match any of the three substrings.
        # Pinned: a report in the hyphenated/underscore shape is classified
        # as a work failure, not an engine cancel.
        self.assertIsNone(infrastructure_failure({"error": "session-cancel-unacknowledged"}))
        self.assertIsNone(infrastructure_failure({"error": "cancel_unacknowledged"}))
        self.assertIsNone(infrastructure_failure({"error": "not_cancelled"}))
        # the space-after-hyphen form DOES match (substring "cancel unacknowledged")
        self.assertEqual(
            infrastructure_failure({"error": "session-cancel unacknowledged"}), "engine_cancel_unacknowledged"
        )
        # the spaced form "session cancel unacknowledged" also matches
        self.assertEqual(
            infrastructure_failure({"error": "session cancel unacknowledged"}), "engine_cancel_unacknowledged"
        )

    def test_acknowledged_cancel_does_not_fire(self):
        # "session-cancel acknowledged" contains none of the three substrings
        self.assertIsNone(infrastructure_failure({"error": "session-cancel acknowledged; task aborted"}))

    def test_cancel_beats_engine_unavailable_evidence(self):
        # priority: the cancel check runs before the daemon checks
        self.assertEqual(
            infrastructure_failure({"error": "session-cancel unacknowledged; daemon.sock is unreachable"}),
            "engine_cancel_unacknowledged",
        )


# ---------------------------------------------------------------------------
# infrastructure_failure — engine_unavailable
# ---------------------------------------------------------------------------


class TestEngineUnavailableResult(unittest.TestCase):
    """daemon_lost exact reason, the liveness substrings, the AND-word rule."""

    def test_daemon_lost_is_exact_case_sensitive(self):
        self.assertEqual(infrastructure_failure({"failure_reason": "daemon_lost"}), "engine_unavailable")
        self.assertEqual(
            infrastructure_failure({"failure_reason": "daemon_lost", "error": "anything else"}), "engine_unavailable"
        )
        # exact string equality — not a substring, not a normalisation
        self.assertIsNone(infrastructure_failure({"failure_reason": "Daemon Lost"}))
        self.assertIsNone(infrastructure_failure({"failure_reason": "daemon lost"}))
        self.assertIsNone(infrastructure_failure({"failure_reason": "daemon_lost_again"}))

    def test_daemon_stopped_by_pid_substring(self):
        self.assertEqual(infrastructure_failure({"error": "daemon stopped by pid 1234"}), "engine_unavailable")
        self.assertEqual(infrastructure_failure({"stderr": "worker: daemon stopped by pid"}), "engine_unavailable")

    def test_socket_is_gone_alone(self):
        # "socket is gone" matches WITHOUT "daemon.sock" in the evidence
        self.assertEqual(infrastructure_failure({"error": "socket is gone"}), "engine_unavailable")
        self.assertEqual(infrastructure_failure({"tail": "engine report: socket is gone"}), "engine_unavailable")

    def test_daemon_sock_word_combination(self):
        # daemon.sock AND any of the four words, anywhere in the same blob
        for word in ("unreachable", "connection refused", "no such file", "socket is gone"):
            self.assertEqual(infrastructure_failure({"error": f"daemon.sock {word}"}), "engine_unavailable", word)
        # the words may be on a different evidence key than daemon.sock
        self.assertEqual(
            infrastructure_failure({"error": "daemon.sock", "stderr": "connection refused"}),
            "engine_unavailable",
        )

    def test_daemon_sock_alone_does_not_match(self):
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock"}))
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock connected successfully"}))

    def test_words_alone_without_daemon_sock_do_not_match(self):
        # the AND rule: each word by itself is a work failure
        self.assertIsNone(infrastructure_failure({"error": "unreachable host"}))
        self.assertIsNone(infrastructure_failure({"error": "connection refused"}))
        self.assertIsNone(infrastructure_failure({"error": "No such file or directory"}))

    def test_daemon_sock_with_other_words_does_not_match(self):
        # only the four listed words count; other phrasings fall through
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock file does not exist"}))
        self.assertIsNone(infrastructure_failure({"error": "daemon.sock timeout waiting"}))


# ---------------------------------------------------------------------------
# infrastructure_failure — provider_idle_timeout
# ---------------------------------------------------------------------------


class TestProviderIdleTimeout(unittest.TestCase):
    """The provider-idle pair, third priority."""

    def test_both_forms_fire(self):
        self.assertEqual(infrastructure_failure({"error": "provider idle timeout"}), "provider_idle_timeout")
        self.assertEqual(infrastructure_failure({"error": "provider_idle_timeout"}), "provider_idle_timeout")

    def test_case_insensitive_via_lowering(self):
        self.assertEqual(infrastructure_failure({"tail": "PROVIDER IDLE TIMEOUT hit"}), "provider_idle_timeout")
        self.assertEqual(infrastructure_failure({"error": "Provider Idle Timeout"}), "provider_idle_timeout")

    def test_substring_match(self):
        self.assertEqual(
            infrastructure_failure({"error": "the provider idle timeout after 300s"}), "provider_idle_timeout"
        )

    def test_priority_below_engine_unavailable(self):
        # daemon evidence in the same blob wins over the provider-idle evidence
        self.assertEqual(
            infrastructure_failure({"error": "daemon.sock is unreachable; provider idle timeout"}),
            "engine_unavailable",
        )


# ---------------------------------------------------------------------------
# infrastructure_failure — evidence construction
# ---------------------------------------------------------------------------


class TestEvidenceConstruction(unittest.TestCase):
    """All six keys in order, each coalesced with ``or`` (None and 0 fall through)."""

    def test_every_key_contributes_evidence(self):
        for key in ("failure_reason", "worker_error", "error", "stderr", "tail", "exception_type"):
            self.assertEqual(infrastructure_failure({key: "provider idle timeout"}), "provider_idle_timeout", key)

    def test_none_values_fall_through_to_next_key(self):
        # str(result.get(k) or "") — None is falsy, so it is skipped
        self.assertEqual(
            infrastructure_failure({"failure_reason": None, "worker_error": "provider idle timeout"}),
            "provider_idle_timeout",
        )
        self.assertEqual(
            infrastructure_failure({"failure_reason": "", "worker_error": "provider idle timeout"}),
            "provider_idle_timeout",
        )

    def test_zero_falls_through_too(self):
        # 0 is falsy: str(0 or "") == ""
        self.assertEqual(
            infrastructure_failure({"failure_reason": 0, "worker_error": "provider idle timeout"}),
            "provider_idle_timeout",
        )

    def test_non_string_values_are_str_repr(self):
        # str(12345) — numbers become their string form in the evidence blob
        self.assertIsNone(infrastructure_failure({"error": 12345}))
        self.assertEqual(
            infrastructure_failure({"failure_reason": 7, "worker_error": "daemon.sock unreachable"}),
            "engine_unavailable",
        )

    def test_evidence_is_case_folded_before_matching(self):
        self.assertEqual(infrastructure_failure({"error": "SOCKET IS GONE"}), "engine_unavailable")
        # "ConnectionRefusedError" lowercased does NOT contain the phrase
        # "connection refused" (it is one word, no space). The AND-word rule
        # requires the literal phrase, not the exception class name.
        self.assertIsNone(infrastructure_failure({"exception_type": "ConnectionRefusedError", "error": "daemon.sock"}))
        # but the actual message "Connection refused" (with a space) does match
        self.assertEqual(
            infrastructure_failure(
                {"exception_type": "ConnectionRefusedError: Connection refused", "error": "daemon.sock"}
            ),
            "engine_unavailable",
        )


# ---------------------------------------------------------------------------
# infrastructure_failure — priority order
# ---------------------------------------------------------------------------


class TestPriorityOrder(unittest.TestCase):
    """Gate → refusals → cancel → engine_unavailable → provider_idle_timeout → None."""

    def test_full_ordering(self):
        # gate beats everything
        self.assertIsNone(infrastructure_failure({"retryable": False, "error": "daemon.sock is unreachable"}))
        # refusals beat cancel
        self.assertIsNone(infrastructure_failure({"error": "protection_violation: session-cancel unacknowledged"}))
        # refusals beat engine
        self.assertIsNone(infrastructure_failure({"error": "host_declines_kind: daemon.sock is unreachable"}))
        # cancel beats engine
        self.assertEqual(
            infrastructure_failure({"error": "cancel unacknowledged; daemon.sock is unreachable"}),
            "engine_cancel_unacknowledged",
        )
        # engine beats provider
        self.assertEqual(
            infrastructure_failure({"error": "daemon.sock is unreachable; provider_idle_timeout"}), "engine_unavailable"
        )
        # provider before None
        self.assertEqual(infrastructure_failure({"error": "provider idle timeout"}), "provider_idle_timeout")
        # None for an ordinary work failure
        self.assertIsNone(infrastructure_failure({"error": "assertion failed: 1 == 2"}))
        self.assertIsNone(infrastructure_failure({}))
        self.assertIsNone(infrastructure_failure(None))


if __name__ == "__main__":
    unittest.main()
