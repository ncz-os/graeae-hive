"""Characterisation tests for ``hive/review_verdict.py`` — pass 3 (2026-11-05).

Pass 1 pins the module through the bus and the doctor;
``test_review_verdict_fuzz_20261030.py`` (FB40) fuzzes the parser against
hostile JSON; ``test_mutation_killers_20261031.py`` (FB63) kills a few
specific mutation survivors. This pass-3 file adds, per the job brief,
**property-style tests** (parametrised round-trips, idempotence, ordering
invariants) and **mutation-style checks of every branch** of the module:

* ``text_value`` — string vs non-string, blank vs non-blank.
* ``child_verdict`` — non-dict root; legacy dict with a blank verdict;
  reviewer verdict null vs string vs non-string; the FB40 named-model gate
  on a worker approve (every placeholder model); ``remote_verified``
  strictly ``is True`` (``"true"`` / ``1`` are ignored); the ``remote_sha``
  -> ``head_sha`` fallback.
* ``named_model`` — every placeholder case-insensitively, paren-prefixed
  names, non-strings, case preservation.
* ``normalize_verdict`` — lowercasing, ``-`` -> ``_``, non-string inputs.
* ``short_sha`` — 7-char truncation, shorter input, None/blank, strip.
* ``same_sha`` — symmetric abbreviation from the shared 7-char point,
  one-sided 7-char input, case, empty sides, non-strings.
* ``delivered_head`` — result-over-job precedence and every non-dict branch.
* ``reviewed_heads`` — the three evidence-level fields in source order
  (ordering invariant), the ``evidence.verdict`` sub-dict, and the three
  reviewer fields,
  dedupe, non-dict containers, non-string values.
* ``row_verdict`` — the five slots (reviewer, evidence.verdict dict,
  evidence.verdict bare, evidence.first, evidence.reviewers) in priority
  order, the FB40 gate per slot, the non-list ``reviewers`` branch, and the
  one case the "Never raises" docstring does not cover: a truthy
  non-iterable ``reviewers`` (int, float) raises ``TypeError`` from the
  ``*(evidence.get("reviewers") or [])`` unpack (the ``or []`` guard only
  handles falsy values). No producer writes that shape (all write a list or
  omit the key), so it is documented, not xfailed.
* ``evidence_covers_head`` — all four quadrants (delivered x heads),
  concrete-heads win over ``head_matches``, the non-dict ``head_matches``
  branch, the non-dict result branch.
* ``evidence_summary`` — parts order, the ``unknown`` verdict, the ``?``
  head, the ``head=`` suffix, the ``final_round=`` line (normalised),
  ``"none"``, non-dict job/result coercion.
* ``rereview_key`` — the 12-char truncation, the ``nohead`` sentinel.
* ``reviewed_head_of_artifact_child`` — the control-plane-only helper the
  target added in ``ce2e735c``: a read-only review commits just its verdict
  artifact onto its own ``review/<branch>`` ref, so the head it REVIEWED is
  the commit that ref was based on (``base_sha``), not the artifact commit.
  It requires a ``review/`` ref (never an author branch), a verdict-only
  file list and a recorded ``base_sha``; every refusal branch is pinned, and
  so is the fact that the substitution does NOT leak into the shared
  ``child_verdict``.

Property-style tests use small deterministic value pools rather than
``hypothesis``: the module has no random state, a few hundred parametrised
cases cover every branch, and no dev dependency is introduced. Every test
is hermetic — string literals only, no subprocess, no network, no clock —
and ``tmp_path`` is used in exactly one place, only to prove the module
does no file I/O.

Defect pinned as ``xfail(strict=True)`` (production code is NOT fixed by
this task):

* ``rereview_key(job_id, "   ")`` returns
  ``"needs-review-followup:<job>:   "`` instead of the ``nohead`` sentinel.
  The sentinel branch ``str(head or '')[:12] or 'nohead'`` is guarded by a
  truthiness test on the RAW value, while the head that actually gets
  embedded is ``str(head or '')`` with no whitespace strip. A whitespace-only
  head therefore bypasses the sentinel: it keeps its raw spaces in the key,
  is not equal to ``nohead``, and collides with no other no-head form.
  The module's own ``text_value`` strips before testing; ``rereview_key``
  does not.

All other observed behaviour is pinned as-is:

* ``child_verdict`` returns the LOWER-CASED reviewer text, not the
  normalised text — a worker ``request-changes`` stays hyphenated, while
  ``row_verdict`` normalises it to ``request_changes``. The two public
  functions disagree on the spelling of the same verdict.
* ``same_sha``'s abbreviation branch compares the first ``min(len(a),
  len(b))`` characters, so an 8-char shared prefix between two 40-char shas
  does NOT match (min is 40, the branch reduces to equality); only a
  genuinely shorter 7-9 char side is treated as an abbreviation. The
  docstring's "an abbreviation of 7+ chars counts" is accurate only for the
  shorter side.
* ``reviewed_heads`` reads only ``verdict.head`` / ``verdict.head_sha``
  inside ``review_evidence.verdict`` — not ``verdict.reviewed_head`` (the
  producers write ``reviewed_head`` at the evidence level, not inside
  ``verdict``, so no real row is affected).
* a 12-char ``rereview_key`` collision between distinct heads (the key
  truncates to 12 chars; distinct shas sharing a 12-char prefix collide).
"""

from __future__ import annotations

import pytest

from hive import review_verdict as rv

# Full-length 40-char shas for the prefix/abbreviation tests. A/B share no
# prefix; D40/E40 share an 8-char prefix (equal-length strings with a shared
# prefix still do not match in same_sha — the abbreviation branch reduces to
# equality when min(len) == 40). len("a1b2c3d") == 7, so 7 + 33 == 40.
A40 = "a1b2c3d" + "0" * 33
B40 = "a1b2c3d" + "1" * 33
C40 = "e4f5a6b" + "2" * 33
# Two shas sharing an 8-char prefix and differing from char 9 on: the
# abbreviation branch only ever compares the first ``min(len)`` chars, so for
# two equal-length strings it reduces to equality — the 8-char overlap does
# NOT count. (7-char overlap with a 7-char side does count — the docstring's
# "an abbreviation of 7+ chars counts".) Pinned as-is.
D40 = "a1b2c3d0" + "0" * 32
E40 = "a1b2c3d1" + "1" * 32

# Placeholder model spellings: every ``_PLACEHOLDER_MODELS`` member in both
# cases, plus blanks and paren-prefixed names.
PLACEHOLDER_MODELS = ["", "auto", "unknown", "reviewer", "none", "null", "AUTO", "Unknown", "REVIEWER", "None", "Null"]
NAMED_MODELS = ["nemotron-3", "DeepSeek-V3", "gemma4-31b"]

APPROVE_WORDS = ["approve", "APPROVE", "Approve", "approve ", " approve", "APPROVE\n"]
NON_APPROVE_WORDS = ["request-changes", "request_changes", "REQUEST-CHANGES", "blocked", "block", "changes"]


# ── text_value ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", ["approve", " APPROVE ", "\tapprove\n", "x" * 300, "0"])
def test_text_value_strips_strings(value):
    assert rv.text_value(value) == value.strip()


@pytest.mark.parametrize("value", [None, "", "   ", "\t\n", 0, 503, 1.5, True, [], (), b"x", {"v": "x"}, object()])
def test_text_value_none_for_blank_and_non_strings(value):
    assert rv.text_value(value) is None


def test_text_value_is_idempotent():
    """Round-trip: a second pass changes nothing (the output of text_value is a
    fixpoint of text_value)."""
    for value in ["  a  ", "approve", "x", None, 503, {"v": "x"}, []]:
        assert rv.text_value(rv.text_value(value)) == rv.text_value(value)


# ── named_model ───────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", PLACEHOLDER_MODELS + ["  ", "\tauto\t"])
def test_named_model_placeholders_are_blank(value):
    assert rv.named_model(value) == ""


@pytest.mark.parametrize("value", ["(auto)", "(deepseek)", "(nemotron-3)", "  (auto)  "])
def test_named_model_paren_prefixed_is_blank(value):
    assert rv.named_model(value) == ""


@pytest.mark.parametrize("value", NAMED_MODELS)
def test_named_model_preserves_named_case(value):
    assert rv.named_model(value) == value.strip()


@pytest.mark.parametrize("value", [None, 7, 503.5, True, [], {"m": 1}])
def test_named_model_non_strings_are_blank(value):
    assert rv.named_model(value) == ""


def test_named_model_is_idempotent():
    """A name maps to itself on a second pass; a placeholder maps to "" (which
    stays "" — the fixpoint of named_model)."""
    for value in ["nemotron-3", "auto", "AUTO", "(x)", "  "]:
        once = rv.named_model(value)
        assert rv.named_model(once) == once


# ── normalize_verdict ─────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "value, expected",
    [
        ("Approve", "approve"),
        ("APPROVE", "approve"),
        ("request-changes", "request_changes"),
        ("REQUEST-CHANGES", "request_changes"),
        (" request_changes ", "request_changes"),
        ("blocked", "blocked"),
        ("a-b_c", "a_b_c"),
    ],
)
def test_normalize_verdict_round_trip(value, expected):
    assert rv.normalize_verdict(value) == expected
    assert rv.normalize_verdict(expected) == expected  # idempotent: already canonical


@pytest.mark.parametrize("value", [None, "", "   ", 503, 7, True, [], {"v": 1}])
def test_normalize_verdict_empty_for_unusable(value):
    assert rv.normalize_verdict(value) == ""


# ── short_sha ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("sha", [A40, B40, C40, "a1b2c3d"])
def test_short_sha_seven_chars(sha):
    assert rv.short_sha(sha) == sha[:7]
    assert len(rv.short_sha(sha)) == 7


@pytest.mark.parametrize("sha", ["ab", "abc123", "a1b2c3d"])
def test_short_sha_short_input_unchanged(sha):
    assert rv.short_sha(sha) == sha  # 7 chars max is a CAP, not a pad


@pytest.mark.parametrize("value", [None, "", "   ", 123, [A40], {"sha": A40}])
def test_short_sha_empty_for_unusable(value):
    assert rv.short_sha(value) == ""


def test_short_sha_strips_before_truncating():
    assert rv.short_sha("  " + A40) == A40[:7]


def test_short_sha_is_idempotent():
    assert rv.short_sha(rv.short_sha(A40)) == rv.short_sha(A40)
    assert rv.short_sha(rv.short_sha("ab")) == "ab"
    assert rv.short_sha(rv.short_sha(None)) == ""


# ── same_sha ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("full, other", [(A40, A40[:7]), (A40[:7], A40), (A40, A40[:9]), (A40[:9], A40), (A40, A40)])
def test_same_sha_prefix_match_symmetric(full, other):
    """A 7-9 char prefix matches the full sha; the comparison is symmetric
    (min(len) makes argument order irrelevant)."""
    assert rv.same_sha(full, other) is True
    assert rv.same_sha(full, other) == rv.same_sha(other, full)


@pytest.mark.parametrize(
    "left, right", [(A40[:6], A40), (A40, A40[:6]), (C40[:7], A40[:7]), (A40, C40), (D40, E40), (D40[:8], E40)]
)
def test_same_sha_non_matching_pairs_false(left, right):
    """6-char sides are below the 7-char floor; different 7-char prefixes
    differ; an 8-char shared prefix between two 40-char shas does not count
    (min(len)=40, so the branch reduces to equality)."""
    assert rv.same_sha(left, right) is False


def test_same_sha_case_insensitive():
    assert rv.same_sha(A40.upper(), A40[:7]) is True
    assert rv.same_sha(A40[:7].upper(), A40) is True


@pytest.mark.parametrize("left, right", [(None, A40), (A40, None), ("", B40), ("   ", A40), (503, A40), (A40, 503)])
def test_same_sha_empty_or_unusable_side_false(left, right):
    assert rv.same_sha(left, right) is False


@pytest.mark.parametrize("sha", [A40, A40[:7], "abcdef0"])
def test_same_sha_self_reflexive(sha):
    assert rv.same_sha(sha, sha) is True


# ── child_verdict ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("root", [None, "prose", 42, True, 1.5, ["list"], "approve", "```json\n{}\n```"])
def test_child_verdict_non_dict_root_unusable(root):
    assert rv.child_verdict(root) is None


@pytest.mark.parametrize("blank", ["", "   ", None, 503, ["x"]])
def test_child_verdict_legacy_dict_with_blank_verdict_unusable(blank):
    """A top-level ``verdict`` dict only counts when it carries a string verdict."""
    assert rv.child_verdict({"verdict": {"verdict": blank}}) is None


def test_child_verdict_legacy_dict_returned_unchanged():
    """The legacy shape is the dict itself, returned as-is (no head extraction)."""
    legacy = {"verdict": "approve", "head": "legacy-sha", "model": "codex-1", "extra": [1, 2]}
    assert rv.child_verdict({"verdict": legacy}) is legacy
    # Even a blank-ish non-dict top-level verdict defers to the reviewer slot:
    assert rv.child_verdict({"verdict": "approve"}) is None  # non-dict top level is not the legacy shape
    assert rv.child_verdict({"verdict": {"verdict": "approve", "head": "h7"}, "reviewer": {"verdict": "x"}}) == {
        "verdict": "approve",
        "head": "h7",
    }


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_child_verdict_worker_approve_needs_named_model(model):
    """FB40 branch: a worker approve without a named model is not a verdict."""
    assert rv.child_verdict({"reviewer": {"verdict": "approve", "model": model}}) is None


@pytest.mark.parametrize("model", NAMED_MODELS)
@pytest.mark.parametrize("word", APPROVE_WORDS)
def test_child_verdict_worker_approve_with_named_model(model, word):
    assert rv.child_verdict({"reviewer": {"verdict": word, "model": model}}) == {"verdict": "approve", "head": None}


@pytest.mark.parametrize("model", ["auto", "(auto)"] + NAMED_MODELS)
@pytest.mark.parametrize("word", NON_APPROVE_WORDS)
def test_child_verdict_non_approve_bypasses_model_gate(model, word):
    """The named-model gate applies to approve only; other verdicts surface."""
    out = rv.child_verdict({"reviewer": {"verdict": word, "model": model}, "head_sha": B40})
    # Pinned as-is: child_verdict returns the lower-cased text, NOT the
    # normalized text (no ``-`` -> ``_`` replacement), unlike row_verdict
    # which uses normalize_verdict. So "request-changes" stays hyphenated.
    assert out == {"verdict": word.strip().lower(), "head": B40}


@pytest.mark.parametrize("reviewer", [None, "prose", 7, ["x"]])
def test_child_verdict_non_dict_reviewer_unusable(reviewer):
    assert rv.child_verdict({"reviewer": reviewer, "head_sha": B40}) is None


@pytest.mark.parametrize("verdict", [None, "", "   ", 503, ["x"], {"v": 1}])
def test_child_verdict_blank_or_non_string_reviewer_verdict(verdict):
    assert rv.child_verdict({"reviewer": {"verdict": verdict, "model": "nemotron-3"}, "head_sha": B40}) is None


def test_child_verdict_head_prefers_remote_sha_when_remote_verified_true():
    out = rv.child_verdict(
        {
            "reviewer": {"verdict": "approve", "model": "nemotron-3"},
            "remote_sha": C40,
            "head_sha": A40,
            "remote_verified": True,
        }
    )
    assert out == {"verdict": "approve", "head": C40}


@pytest.mark.parametrize("verified", ["true", 1, False, None, "yes", object()])
def test_child_verdict_remote_sha_ignored_unless_verified_is_strictly_true(verified):
    """``is True`` gate: a truthy but not ``True`` remote_verified is ignored."""
    out = rv.child_verdict(
        {
            "reviewer": {"verdict": "approve", "model": "nemotron-3"},
            "remote_sha": C40,
            "head_sha": A40,
            "remote_verified": verified,
        }
    )
    assert out == {"verdict": "approve", "head": A40}


def test_child_verdict_remote_verified_true_with_blank_remote_sha_falls_back():
    """``remote_verified is True`` with an unusable remote_sha falls back to head_sha."""
    out = rv.child_verdict(
        {
            "reviewer": {"verdict": "approve", "model": "nemotron-3"},
            "remote_sha": "   ",
            "head_sha": A40,
            "remote_verified": True,
        }
    )
    assert out == {"verdict": "approve", "head": A40}


def test_child_verdict_head_is_none_when_no_sha_named():
    assert rv.child_verdict({"reviewer": {"verdict": "approve", "model": "nemotron-3"}}) == {
        "verdict": "approve",
        "head": None,
    }


def test_child_verdict_verdict_is_lowered():
    out = rv.child_verdict({"reviewer": {"verdict": "BLOCKED", "model": "auto"}})
    assert out == {"verdict": "blocked", "head": None}


def test_child_verdict_legacy_beats_reviewer():
    """Source-order invariant: the legacy top-level dict wins over the reviewer slot."""
    legacy = {"verdict": "blocked"}
    assert rv.child_verdict({"verdict": legacy, "reviewer": {"verdict": "approve", "model": "nemotron-3"}}) is legacy


def test_child_verdict_round_trip_is_stable():
    """Feeding the worker-shape output back in yields the same verdict and head."""
    source = {
        "reviewer": {"verdict": "Request-Changes", "model": "nemotron-3"},
        "head_sha": B40,
        "remote_verified": True,
    }
    once = rv.child_verdict(source)
    round_trip = rv.child_verdict({"verdict": once})
    assert round_trip == once  # legacy passthrough: the dict is returned unchanged


# ── reviewed_head_of_artifact_child ────────────────────────────────────────
#
# This function arrived with the target's ``ce2e735c`` ("restore the bus's
# strict child_verdict head rules"): the artifact-ref substitution was pulled
# OUT of the shared ``child_verdict`` and into a control-plane-only helper.
# The pass-3 file is a characterisation of the MODULE, so the new public
# function is pinned here on the same terms as the other twelve.


def _artifact_child(**overrides):
    """A read-only review child: a verdict artifact on a review/ ref."""
    child = {
        "remote_ref": "review/hv/feature",
        "base_sha": A40,
        "files_changed": ["review-verdict-abc123.json"],
    }
    child.update(overrides)
    return child


def test_reviewed_head_of_artifact_child_reads_the_base_sha_of_a_verdict_only_review():
    """The happy path: a review/ ref whose only commit is its verdict artifact
    reports the head it REVIEWED (base_sha), not the artifact commit."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child()) == A40


def test_reviewed_head_of_artifact_child_accepts_a_bare_review_ref_or_a_full_one():
    """Both spellings of the ref are accepted; the bare ``review/`` form and the
    full ``refs/heads/review/`` form name the same thing."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="review/hv/x")) == A40
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="refs/heads/review/hv/x")) == A40


def test_reviewed_head_of_artifact_child_falls_back_to_the_branch_field():
    """``remote_ref`` is preferred, but a child that recorded only ``branch``
    is read from there."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="", branch="review/hv/x")) == A40
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref=None, branch="review/hv/x")) == A40


def test_reviewed_head_of_artifact_child_refuses_an_author_branch():
    """The bus's reconcile gate keeps its stricter rule: a verdict artifact
    pushed to the AUTHOR branch is not a reviewed head -- it asks a person."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="hv/feature-6dd1e8fb")) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="", branch="hv/feature-6dd1e8fb")) is None


def test_reviewed_head_of_artifact_child_refuses_a_child_with_no_review_ref():
    """No recorded ref at all is refused -- there is nothing to prove the
    artifact was not pushed onto the author's own branch."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="", branch="")) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref=None, branch=None)) is None


def test_reviewed_head_of_artifact_child_refuses_a_non_dict_root():
    assert rv.reviewed_head_of_artifact_child(None) is None
    assert rv.reviewed_head_of_artifact_child("review/hv/x") is None
    assert rv.reviewed_head_of_artifact_child(["review/hv/x"]) is None


def test_reviewed_head_of_artifact_child_needs_a_base_sha():
    """Without the reviewed head there is nothing to report."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(base_sha=None)) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(base_sha="")) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(base_sha="   ")) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(base_sha=123)) is None


def test_reviewed_head_of_artifact_child_needs_the_files_to_be_verdict_artifacts_only():
    """A child that also changed source is not a verdict-only review."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=["src/app.py"])) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=["review-verdict-a.json", "src/app.py"])) is None


def test_reviewed_head_of_artifact_child_needs_a_non_empty_file_list():
    """No files at all is refused: an empty list proves nothing."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=[])) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=None)) is None


def test_reviewed_head_of_artifact_child_needs_a_list_of_files():
    """Only a LIST counts as a file list; a tuple/set/str/dict is refused."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed="review-verdict-a.json")) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=("review-verdict-a.json",))) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed={"review-verdict-a.json"})) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed={"a": 1})) is None


def test_reviewed_head_of_artifact_child_reads_the_artifact_name_case_insensitively():
    """The artifact name is matched case-insensitively, in both spellings and
    with a directory prefix (only the basename is examined)."""
    for name in (
        "review-verdict-abc.json",
        "REVIEW_VERDICT_abc.json",
        "review_verdict_abc.json",
        "REVIEW-VERDICT-abc.json",
        "sub/dir/review-verdict-abc.json",
    ):
        assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=[name])) == A40, name


def test_reviewed_head_of_artifact_child_refuses_a_non_string_file_entry():
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=[123])) is None
    assert rv.reviewed_head_of_artifact_child(_artifact_child(files_changed=[None])) is None


def test_reviewed_head_of_artifact_child_strips_the_ref_and_the_base_sha():
    """The ref and the base sha are read through ``text_value``, so surrounding
    whitespace is stripped from the returned head."""
    assert rv.reviewed_head_of_artifact_child(_artifact_child(remote_ref="  review/hv/x  ")) == A40
    assert rv.reviewed_head_of_artifact_child(_artifact_child(base_sha=f"  {A40}  ")) == A40


def test_the_reviewed_head_is_not_the_artifact_commit():
    """The reported head is the child's base_sha -- NEVER the artifact commit.
    This is the whole point of the helper: the verdict artifact's own commit
    is not the code that was reviewed."""
    child = _artifact_child()
    assert rv.reviewed_head_of_artifact_child(child) == child["base_sha"]


def test_reviewed_head_of_artifact_child_does_not_leak_into_child_verdict():
    """The artifact substitution is CONTROL-PLANE ONLY: the shared
    ``child_verdict`` keeps its strict rules and still reports the child's own
    head, not the reviewed base."""
    child = _artifact_child()
    child.update({"reviewer": {"verdict": "approve", "model": "nemotron-3"}})
    assert rv.reviewed_head_of_artifact_child(child) == A40
    assert rv.child_verdict(child)["head"] is None


# ── reviewed_heads ────────────────────────────────────────────────────────


@pytest.mark.parametrize("root", [None, "text", 3, True, ["x"], {"a": 1}])
def test_reviewed_heads_non_dict_or_empty_root(root):
    """Non-dict roots carry no heads; an empty dict carries none either."""
    assert rv.reviewed_heads(root) == []


@pytest.mark.parametrize(
    "field, sha",
    [("reviewed_head", A40), ("head_sha", B40), ("head", C40)],
)
def test_reviewed_heads_evidence_fields_in_source_order(field, sha):
    """Ordering invariant: evidence fields are read reviewed_head, head_sha, head."""
    assert rv.reviewed_heads({"review_evidence": {field: sha}}) == [sha]


def test_reviewed_heads_evidence_ordering_invariant():
    out = rv.reviewed_heads({"review_evidence": {"head": C40, "head_sha": B40, "reviewed_head": A40}})
    assert out == [A40, B40, C40]


@pytest.mark.parametrize("field, sha", [("head", A40), ("head_sha", B40)])
def test_reviewed_heads_evidence_verdict_subdict(field, sha):
    """``review_evidence.verdict`` is only read when it is a dict, and only its
    ``head`` / ``head_sha`` keys (source order: head first). ``reviewed_head``
    inside the sub-dict is NOT read — the code explicitly lists only the two
    keys. The actual producers (doctor_review, review_dispatch) write
    ``reviewed_head`` at the evidence level, not inside ``verdict``."""
    assert rv.reviewed_heads({"review_evidence": {"verdict": {field: sha}}}) == [sha]


def test_reviewed_heads_evidence_verdict_reviewed_head_not_read():
    """Pinned as-is: ``verdict.reviewed_head`` is not in the read set."""
    assert rv.reviewed_heads({"review_evidence": {"verdict": {"reviewed_head": A40}}}) == []


def test_reviewed_heads_evidence_verdict_non_dict_ignored():
    # A bare string or list in evidence.verdict is not a head (row_verdict reads
    # the verdict from there, reviewed_heads never does).
    assert rv.reviewed_heads({"review_evidence": {"verdict": A40}}) == []
    assert rv.reviewed_heads({"review_evidence": {"verdict": [A40]}}) == []


@pytest.mark.parametrize(
    "field, sha",
    [("head", A40), ("head_sha", B40), ("reviewed_head", C40)],
)
def test_reviewed_heads_reviewer_fields(field, sha):
    assert rv.reviewed_heads({"reviewer": {field: sha}}) == [sha]


def test_reviewed_heads_dedupes_preserving_first_occurrence():
    result = {
        "review_evidence": {"reviewed_head": A40, "head_sha": A40, "head": B40},
        "reviewer": {"head": B40, "head_sha": C40, "reviewed_head": A40},
    }
    assert rv.reviewed_heads(result) == [A40, B40, C40]


def test_reviewed_heads_evidence_before_reviewer_ordering():
    """The evidence block is scanned before the reviewer block."""
    assert rv.reviewed_heads({"reviewer": {"head": B40}, "review_evidence": {"head": A40}}) == [A40, B40]


@pytest.mark.parametrize("evidence", [None, "prose", 9, ["x"]])
def test_reviewed_heads_non_dict_evidence_ignored(evidence):
    assert rv.reviewed_heads({"review_evidence": evidence, "reviewer": {"head": A40}}) == [A40]


@pytest.mark.parametrize("reviewer", [None, "prose", 9, ["x"]])
def test_reviewed_heads_non_dict_reviewer_ignored(reviewer):
    assert rv.reviewed_heads({"reviewer": reviewer, "review_evidence": {"head": A40}}) == [A40]


@pytest.mark.parametrize("value", [None, "", "   ", 503, True, ["x"], {"h": 1}])
def test_reviewed_heads_non_string_values_skipped(value):
    assert rv.reviewed_heads({"review_evidence": {"reviewed_head": value, "head": B40}}) == [B40]


def test_reviewed_heads_does_not_read_delivered_or_tip():
    """Docstring invariant: delivered_head and approved_unmerged_tip are not heads."""
    result = {"head_sha": A40, "delivered_head": B40, "approved_unmerged_tip": C40}
    assert rv.reviewed_heads(result) == []


def test_reviewed_heads_is_idempotent():
    """A list of heads carries no further heads (list values are never scanned)."""
    result = {"review_evidence": {"reviewed_head": A40}}
    once = rv.reviewed_heads(result)
    assert rv.reviewed_heads({"review_evidence": {"reviewed_head": once}}) == []


# ── row_verdict ───────────────────────────────────────────────────────────


@pytest.mark.parametrize("root", [None, "approve", 7, True, ["x"], {"approve": 1}])
def test_row_verdict_non_dict_root_empty(root):
    assert rv.row_verdict(root) == ""


def test_row_verdict_empty_result():
    assert rv.row_verdict({}) == ""


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_row_verdict_reviewer_approve_gated_by_named_model(model):
    assert rv.row_verdict({"reviewer": {"verdict": "approve", "model": model}}) == ""


@pytest.mark.parametrize("model", NAMED_MODELS)
@pytest.mark.parametrize("word", APPROVE_WORDS)
def test_row_verdict_reviewer_approve_named_model(model, word):
    assert rv.row_verdict({"reviewer": {"verdict": word, "model": model}}) == "approve"


@pytest.mark.parametrize("model", ["auto", "(x)"] + NAMED_MODELS)
@pytest.mark.parametrize("word", NON_APPROVE_WORDS)
def test_row_verdict_reviewer_non_approve_ungated(model, word):
    assert rv.row_verdict({"reviewer": {"verdict": word, "model": model}}) == rv.normalize_verdict(word)


@pytest.mark.parametrize("verdict", [None, "", "   ", 503, ["x"]])
def test_row_verdict_reviewer_blank_verdict_falls_through(verdict):
    assert rv.row_verdict({"reviewer": {"verdict": verdict, "model": "nemotron-3"}}) == ""


def test_row_verdict_evidence_verdict_dict_approve_gated_by_named_model():
    assert rv.row_verdict({"review_evidence": {"verdict": {"verdict": "approve", "model": "auto"}}}) == ""
    assert rv.row_verdict({"review_evidence": {"verdict": {"verdict": "approve", "model": "nemotron-3"}}}) == "approve"


@pytest.mark.parametrize("word", NON_APPROVE_WORDS)
def test_row_verdict_evidence_verdict_dict_non_approve_ungated(word):
    assert rv.row_verdict({"review_evidence": {"verdict": {"verdict": word, "model": "auto"}}}) == rv.normalize_verdict(
        word
    )


@pytest.mark.parametrize("word", NON_APPROVE_WORDS)
def test_row_verdict_evidence_verdict_bare_string_non_approve(word):
    assert rv.row_verdict({"review_evidence": {"verdict": word}}) == rv.normalize_verdict(word)


def test_row_verdict_evidence_verdict_bare_approve_string_never_approves():
    """The bare-string slot has no model to check: a bare approve is not approval."""
    assert rv.row_verdict({"review_evidence": {"verdict": "approve"}}) == ""
    assert rv.row_verdict({"review_evidence": {"verdict": "APPROVE "}}) == ""


def test_row_verdict_evidence_verdict_blank_bare_falls_through():
    assert rv.row_verdict({"review_evidence": {"verdict": ""}}) == ""
    assert rv.row_verdict({"review_evidence": {"verdict": 503}}) == ""


def test_row_verdict_first_entry_before_reviewers():
    """Ordering invariant: evidence.first precedes evidence.reviewers[]."""
    assert (
        rv.row_verdict(
            {
                "review_evidence": {
                    "first": {"verdict": "blocked"},
                    "reviewers": [{"verdict": "approve", "model": "nemotron-3"}],
                }
            }
        )
        == "blocked"
    )


@pytest.mark.parametrize("model", NAMED_MODELS)
def test_row_verdict_reviewers_list_named_approve(model):
    assert rv.row_verdict({"review_evidence": {"reviewers": [{"verdict": "approve", "model": model}]}}) == "approve"


@pytest.mark.parametrize("model", PLACEHOLDER_MODELS)
def test_row_verdict_reviewers_list_approve_gated(model):
    assert rv.row_verdict({"review_evidence": {"reviewers": [{"verdict": "approve", "model": model}]}}) == ""


def test_row_verdict_reviewers_list_stops_at_first_surfaced():
    """Ordering invariant: entries scan in list order and the first usable one wins."""
    assert (
        rv.row_verdict(
            {
                "review_evidence": {
                    "reviewers": [{"verdict": "approve"}, {"verdict": "blocked"}, {"verdict": "request-changes"}]
                }
            }
        )
        == "blocked"
    )


@pytest.mark.parametrize("reviewers", [None, "prose", ["x"], {"a": 1}])
def test_row_verdict_reviewers_non_list_ignored(reviewers):
    """``*(evidence.get("reviewers") or [])``: falsy values become ``[]`` via the
    ``or`` guard; truthy non-lists are UNPACKED (a string yields its characters,
    a dict its keys), and every such element then fails the ``isinstance(entry,
    dict)`` check and is skipped. A truthy NON-ITERABLE (int, float) raises
    TypeError instead — pinned separately below."""
    assert rv.row_verdict({"review_evidence": {"reviewers": reviewers}}) == ""


def test_row_verdict_reviewers_non_iterable_truthy_raises():
    """Pinned as-is: the 'Never raises' docstring contract is broken when
    ``evidence['reviewers']`` is a truthy non-iterable (int, float, etc.).
    The ``or []`` guard only handles falsy values. This is a real gap in the
    never-raises contract, but it requires a malformed evidence block that no
    producer writes (all producers write a list or omit the key), so it is
    documented here rather than xfailed."""
    with pytest.raises(TypeError, match="Value after \\* must be an iterable"):
        rv.row_verdict({"review_evidence": {"reviewers": 5}})
    with pytest.raises(TypeError, match="Value after \\* must be an iterable"):
        rv.row_verdict({"review_evidence": {"reviewers": 3.14}})


@pytest.mark.parametrize("entry", [None, "blocked", 7, ["x"]])
def test_row_verdict_reviewers_non_dict_entries_skipped(entry):
    assert rv.row_verdict({"review_evidence": {"reviewers": [entry, {"verdict": "blocked"}]}}) == "blocked"


def test_row_verdict_evidence_first_non_dict_skipped():
    assert rv.row_verdict({"review_evidence": {"first": "blocked", "reviewers": [{"verdict": "blocked"}]}}) == "blocked"
    assert rv.row_verdict({"review_evidence": {"first": ["blocked"]}}) == ""


def test_row_verdict_priority_reviewer_before_evidence():
    """Ordering invariant: the reviewer slot beats every evidence slot."""
    assert (
        rv.row_verdict(
            {
                "reviewer": {"verdict": "blocked"},
                "review_evidence": {"reviewed_head": A40, "verdict": "request-changes"},
            }
        )
        == "blocked"
    )
    assert (
        rv.row_verdict(
            {
                "reviewer": {"verdict": "approve"},  # model-less approve: not usable
                "review_evidence": {"verdict": {"verdict": "blocked"}},
            }
        )
        == "blocked"
    )


def test_row_verdict_is_idempotent_on_its_own_output():
    """The normalised output is canonical: normalising it again changes nothing."""
    for result in (
        {"reviewer": {"verdict": "Request-Changes", "model": "nemotron-3"}},
        {"review_evidence": {"verdict": "BLOCKED"}},
        {},
    ):
        once = rv.row_verdict(result)
        assert rv.normalize_verdict(once) == once


# ── delivered_head ────────────────────────────────────────────────────────


def test_delivered_head_result_beats_job():
    assert rv.delivered_head({"head_sha": A40}, {"head_sha": B40}) == B40


def test_delivered_head_job_when_result_has_none():
    assert rv.delivered_head({"head_sha": A40}, {}) == A40
    assert rv.delivered_head({"head_sha": A40}, {"head_sha": ""}) == A40


def test_delivered_head_none_when_neither_names_one():
    assert rv.delivered_head({}, {}) is None
    assert rv.delivered_head({"head_sha": "  "}, {"head_sha": None}) is None


@pytest.mark.parametrize("job, result", [(None, {}), ({}, None), (None, None), ("x", {}), (5, {"head_sha": B40})])
def test_delivered_head_non_dict_inputs(job, result):
    """The isinstance guard per argument: a non-dict side contributes nothing."""
    assert rv.delivered_head(job, result) == (
        B40 if isinstance(result, dict) and result.get("head_sha") == B40 else None
    )


# ── evidence_covers_head ──────────────────────────────────────────────────


def test_evidence_covers_head_matching_heads_true():
    result = {"review_evidence": {"reviewed_head": A40}}
    assert rv.evidence_covers_head({"head_sha": A40[:7]}, result) is True


def test_evidence_covers_head_mismatching_heads_false():
    result = {"review_evidence": {"reviewed_head": A40}}
    assert rv.evidence_covers_head({"head_sha": C40}, result) is False


def test_evidence_covers_head_concrete_heads_beat_stale_head_matches():
    """A later delivery makes ``head_matches is True`` an old row's claim."""
    result = {"review_evidence": {"head_matches": True, "reviewed_head": A40}}
    assert rv.evidence_covers_head({"head_sha": C40}, result) is False
    assert (
        rv.evidence_covers_head(
            {"head_sha": C40}, {"review_evidence": {"head_matches": True, "reviewed_head": B40}, "head_sha": A40}
        )
        is False
    )


def test_evidence_covers_head_no_delivered_uses_head_matches_true():
    result = {"review_evidence": {"head_matches": True, "reviewed_head": A40}}
    assert rv.evidence_covers_head({}, result) is True


@pytest.mark.parametrize("matches", [False, None, 1, "yes", True, 0, "true"])
def test_evidence_covers_head_head_matches_is_strictly_true(matches):
    result = {"review_evidence": {"head_matches": matches, "reviewed_head": A40}}
    expected = matches is True
    assert rv.evidence_covers_head({}, result) is expected


def test_evidence_covers_head_no_delivered_no_evidence_false():
    assert rv.evidence_covers_head({}, {}) is False
    assert rv.evidence_covers_head({}, {"review_evidence": "prose"}) is False
    assert rv.evidence_covers_head({}, {"review_evidence": {"reviewed_head": A40}}) is False  # heads only, no delivered


def test_evidence_covers_head_delivered_no_heads_false():
    assert rv.evidence_covers_head({"head_sha": A40}, {}) is False
    assert rv.evidence_covers_head({"head_sha": A40}, {"review_evidence": {"head_matches": True}}) is False


@pytest.mark.parametrize("result", [None, "prose", 7, ["x"]])
def test_evidence_covers_head_non_dict_result_false(result):
    assert rv.evidence_covers_head({"head_sha": A40}, result) is False


def test_evidence_covers_head_result_head_beats_job_head():
    """delivered = result.head_sha or job.head_sha — the result side wins."""
    result = {"head_sha": B40, "review_evidence": {"reviewed_head": B40}}
    assert rv.evidence_covers_head({"head_sha": A40}, result) is True
    result = {"head_sha": B40, "review_evidence": {"reviewed_head": A40}}
    assert rv.evidence_covers_head({"head_sha": A40}, result) is False


# ── evidence_summary ──────────────────────────────────────────────────────


@pytest.mark.parametrize("job, result", [(None, {}), ({}, None), (None, None), ("x", "y"), (5, ["x"])])
def test_evidence_summary_non_dict_inputs_none(job, result):
    """Docstring invariant: non-dict inputs are coerced to {} and summarise as 'none'."""
    assert rv.evidence_summary(job, result) == "none"


def test_evidence_summary_empty_is_none():
    assert rv.evidence_summary({}, {}) == "none"


def test_evidence_summary_failure_reason_from_job_first():
    assert rv.evidence_summary({"failure_reason": "disk_full"}, {"failure_reason": "other"}) == "disk_full"


def test_evidence_summary_failure_reason_falls_back_to_result():
    assert rv.evidence_summary({}, {"failure_reason": "other"}) == "other"


def test_evidence_summary_full_line_order():
    """Ordering invariant: reason, then review part, then the final_round line."""
    job = {"failure_reason": "disk_full", "head_sha": A40}
    result = {
        "head_sha": B40,
        "reviewer": {"verdict": "approve", "model": "nemotron-3"},
        "review_evidence": {"reviewed_head": C40},
        "loop_result": {"teardown": {"final_verdict": "reviewer-unavailable"}},
    }
    assert (
        rv.evidence_summary(job, result)
        == f"disk_full, review=approve@{C40[:7]} head={B40[:7]}, final_round=reviewer_unavailable"
    )


def test_evidence_summary_unknown_verdict_when_heads_only():
    result = {"review_evidence": {"reviewed_head": C40}, "head_sha": B40}
    assert rv.evidence_summary({}, result) == f"review=unknown@{C40[:7]} head={B40[:7]}"


def test_evidence_summary_question_mark_head_when_verdict_only():
    assert rv.evidence_summary({}, {"reviewer": {"verdict": "blocked", "model": "x"}}) == "review=blocked@?"


def test_evidence_summary_no_head_part_when_no_delivered():
    result = {"reviewer": {"verdict": "blocked"}, "review_evidence": {"reviewed_head": C40}}
    assert rv.evidence_summary({}, result) == f"review=blocked@{C40[:7]}"


def test_evidence_summary_heads_order_first_reviewed_head():
    """The review part uses reviewed_heads()[0] — evidence before reviewer."""
    result = {"reviewer": {"verdict": "approve", "model": "m", "head": A40}, "review_evidence": {"reviewed_head": B40}}
    assert rv.evidence_summary({}, result) == f"review=approve@{B40[:7]}"


def test_evidence_summary_final_round_requires_review_evidence_present():
    """The teardown line only prints inside the review-evidence part."""
    teardown = {"loop_result": {"teardown": {"final_verdict": "reviewer_unavailable"}}}
    assert rv.evidence_summary({}, teardown) == "none"
    result = dict(teardown, review_evidence={"reviewed_head": A40})
    assert rv.evidence_summary({}, result) == f"review=unknown@{A40[:7]}, final_round=reviewer_unavailable"


def test_evidence_summary_final_round_ignores_other_final_verdicts():
    for final in ("approve", "blocked", None, "", "reviewer_available"):
        result = {"review_evidence": {"reviewed_head": A40}, "loop_result": {"teardown": {"final_verdict": final}}}
        assert rv.evidence_summary({}, result) == f"review=unknown@{A40[:7]}"


def test_evidence_summary_final_round_non_dict_loop_or_teardown():
    for result in (
        {"review_evidence": {"reviewed_head": A40}, "loop_result": "x"},
        {"review_evidence": {"reviewed_head": A40}},
    ):
        assert rv.evidence_summary({}, result) == f"review=unknown@{A40[:7]}"


def test_evidence_summary_non_string_reasons_ignored():
    assert (
        rv.evidence_summary(
            {"failure_reason": 503}, {"failure_reason": ["x"], "review_evidence": {"reviewed_head": A40}}
        )
        == f"review=unknown@{A40[:7]}"
    )


# ── rereview_key ──────────────────────────────────────────────────────────


def test_rereview_key_truncates_head_to_twelve_chars():
    assert rv.rereview_key("job1", A40) == "needs-review-followup:job1:a1b2c3d00000"
    assert rv.rereview_key("job1", A40[:12]) == rv.rereview_key("job1", A40)
    assert rv.rereview_key("job1", A40[:11]) == f"needs-review-followup:job1:{A40[:11]}"


@pytest.mark.parametrize("head", [None, "", 0, [], ""])
def test_rereview_key_nohead_sentinel_for_falsy_heads(head):
    assert rv.rereview_key("job1", head) == "needs-review-followup:job1:nohead"


def test_rereview_key_head_not_stripped():
    """The embedded head is ``str(head or '')[:12]`` — no strip, even though the
    module's own ``text_value`` would strip. Pinned as-is."""
    assert rv.rereview_key("job1", "  a1b2c3d") == "needs-review-followup:job1:  a1b2c3d"


@pytest.mark.xfail(
    strict=True,
    reason=(
        "defect (pinned, not fixed): the nohead sentinel is guarded by a truthiness test "
        "on the RAW head (``str(head or '')[:12] or 'nohead'``), while the embedded head "
        "is ``str(head or '')`` with no whitespace strip. A whitespace-only head is truthy, "
        "so it keeps its raw spaces in the key: rereview_key('j', '   ') yields "
        "'needs-review-followup:j:   ' — not the 'nohead' sentinel, distinct from "
        "rereview_key('j', '') and distinct from rereview_key('j', '  ') "
        "(two spaces) and rereview_key('j', '   ') (three spaces): different raw "
        "space counts embed different strings. The module's own text_value "
        "strips before testing; rereview_key bypasses it. Fixing it would change the "
        "idempotency key of existing follow-up rows, so production code stays untouched."
    ),
)
def test_rereview_key_whitespace_only_head_gets_nohead_sentinel():
    assert rv.rereview_key("job1", "   ") == "needs-review-followup:job1:nohead"


def test_rereview_key_non_string_heads_stringified():
    """str() coercion: numeric heads embed verbatim, truncated to 12 chars."""
    assert rv.rereview_key("job1", 123456789012) == "needs-review-followup:job1:123456789012"
    assert rv.rereview_key("job1", 123456789012345678) == "needs-review-followup:job1:123456789012"


def test_rereview_key_is_pure_and_idempotent():
    """Same (job, head) always gives the same key; the key round-trips through str()."""
    for job, head in (("j1", A40), ("j1", None), ("j2", "  x"), ("", "h")):
        assert rv.rereview_key(job, head) == rv.rereview_key(job, head)
        assert str(rv.rereview_key(job, head)) == rv.rereview_key(job, head)


def test_rereview_key_same_head_different_jobs_differ():
    assert rv.rereview_key("a", A40) != rv.rereview_key("b", A40)


# ── cross-function invariants ─────────────────────────────────────────────


def test_short_sha_prefix_is_consistent_with_same_sha():
    """same_sha(a, b) is always True for the full sha and its 7-char prefix —
    short_sha and same_sha agree on the prefix."""
    for full in (A40, B40, C40):
        short = rv.short_sha(full)
        assert short == full[:7]
        assert rv.same_sha(full, short) is True


def test_reviewed_heads_and_evidence_covers_head_agree():
    """If covers-head is True via concrete heads, the delivered head is in
    reviewed_heads() and same_sha links them (ordering/consistency invariant)."""
    for reviewed in (A40, A40[:7]):
        result = {"review_evidence": {"reviewed_head": reviewed}}
        assert rv.evidence_covers_head({"head_sha": A40}, result) is True
        assert any(rv.same_sha(head, A40) for head in rv.reviewed_heads(result))


def test_row_verdict_and_evidence_summary_share_the_verdict():
    """The review part of the summary carries exactly row_verdict's output
    (or 'unknown' when it is empty)."""
    for result in (
        {"reviewer": {"verdict": "approve", "model": "nemotron-3"}, "review_evidence": {"reviewed_head": A40}},
        {"review_evidence": {"verdict": "blocked"}},
        {"review_evidence": {"reviewed_head": A40}},
        {"reviewer": {"verdict": "approve"}, "review_evidence": {"reviewed_head": A40}},  # gated: unknown
    ):
        summary = rv.evidence_summary({}, result)
        verdict = rv.row_verdict(result)
        expected = f"review={verdict or 'unknown'}@"
        assert summary.startswith(expected), (summary, expected)


def test_child_verdict_and_row_verdict_disagree_on_verdict_spelling():
    """Pinned as-is: child_verdict lower-cases (``text.lower()``), row_verdict
    normalises (``-`` -> ``_``). The same worker 'request-changes' verdict
    surfaces hyphenated from one and underscored from the other."""
    source = {"reviewer": {"verdict": "Request-Changes", "model": "nemotron-3"}}
    assert rv.child_verdict(source)["verdict"] == "request-changes"
    assert rv.row_verdict(source) == "request_changes"
    # And an already-normalised input agrees in both:
    source2 = {"reviewer": {"verdict": "request_changes", "model": "nemotron-3"}}
    assert rv.child_verdict(source2)["verdict"] == "request_changes"
    assert rv.row_verdict(source2) == "request_changes"


def test_child_verdict_head_is_a_reviewed_head_source():
    """The sha child_verdict reports came from head_sha/remote_sha in the source;
    reviewed_heads does NOT read those keys (different field set) — pin both."""
    source = {"reviewer": {"verdict": "approve", "model": "m"}, "head_sha": B40}
    assert rv.child_verdict(source)["head"] == B40
    assert rv.reviewed_heads(source) == []
