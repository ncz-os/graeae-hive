"""Characterisation tests for ``hive/delivery_ref.py`` (2026-11-05).

Companion to ``test_doctor_remediation_20261031.py`` and
``test_doctor_remediation_r7_20261031.py``, which reach the module through the
doctor's remediation plans. This file pins the module's own public surface —
every function, every constant, every returned value and every exception
message — against plain fixtures, so a change to the shared guard is detected
here instead of in a doctor test three layers away.

Pinned surface:

* ``COMPOSITE_HEAD_PREFIX_LEN`` / ``COMPOSITE_SUFFIX_LEN`` / ``COMPOSITE_LEN``
  and the relationship between them.
* ``normalize_head`` — lowercase/whitespace normalisation, the 40- and 64-char
  shapes, non-string inputs, and everything that is NOT a commit (6/28/36/39/
  41/63/65 characters, non-hex characters, empty, None).
* ``workspace_suffix`` — a UUID anywhere inside the text (dash-stripped tail),
  uppercase UUIDs, a bare 8-char tail, non-hex text, and the empty cases.
* ``build_boundary`` — the head alone (never composed), normalisation, and the
  empty result when no commit can be named.
* ``is_composite`` — the 36-hex shape, the prefix/suffix part checks, the
  ``ref_exists`` probe (resolvable, raising, non-raising false), the
  ``workspace=None`` vs ``workspace=""`` distinction, and the never-raises
  contract on odd input types.
* ``is_commit`` — the shape gate, the ``ref_exists`` probe in all three states
  (true, false, raising), the "bad shape never probes" rule, and the
  never-raises contract.
* ``repair_candidate`` — composite-only gating, the first normalisable
  candidate, None/empty candidate lists, tuple support, and the early return.
* ``short`` — the display form, the ``length`` truncation, and the empty answer
  for None, blank and non-hex input.

Deviation from the docstring: ``short`` is documented as "a safe display form
of a ref-like value", but ``_SHA_PREFIX_RE.prefix`` is UNANCHORED, so any run
of 7+ hex characters found at an offset inside the value is returned —
``short("f0c0ffee/branch")`` is ``"f0c0ffee"``, dropping the branch, and an
all-hex path such as ``"abcdef0/file"`` is quoted as a commit-like prefix.
The pinned behaviour records what the code does; the ``xfail(strict=True)``
test names the deviation and does NOT fix it: the production module is
untouched by this task.

The suite is deterministic and hermetic: it imports the module directly, builds
every value from string literals, uses lambdas only as in-process stand-ins for
``git rev-parse`` (no subprocess, no network, no sleeping, no clock), and
``tmp_path`` is used only to prove the helpers do no file I/O.
"""

from __future__ import annotations

import os
import subprocess

import pytest

from hive import delivery_ref

HEAD40 = "4b8c1e0a7d92f36b58a0c1d4e7f9b2a3c6d8e0f1"
HEAD64 = HEAD40 + HEAD40[:24]  # 64 characters: the sha256 shape
UUID = "01a18c8a-4c37-7b99-a3d5-8e1f2a04c649"
UUID_TAIL = "2a04c649"
COMPOSITE = HEAD40[:28] + UUID_TAIL


def _raises(_ref):
    """A ``ref_exists`` probe that cannot answer (git missing, repo broken...)."""
    raise OSError("git rev-parse exploded")


# ── constants ───────────────────────────────────────────────────────────────


def test_constants_describe_the_36_character_composite():
    assert delivery_ref.COMPOSITE_HEAD_PREFIX_LEN == 28
    assert delivery_ref.COMPOSITE_SUFFIX_LEN == 8
    assert delivery_ref.COMPOSITE_LEN == 36
    assert delivery_ref.COMPOSITE_LEN == (
        delivery_ref.COMPOSITE_HEAD_PREFIX_LEN + delivery_ref.COMPOSITE_SUFFIX_LEN
    )
    assert len(COMPOSITE) == delivery_ref.COMPOSITE_LEN


def test_module_exposes_only_the_public_helper_names():
    public = {name for name in dir(delivery_ref) if not name.startswith("_")}
    assert {
        "COMPOSITE_HEAD_PREFIX_LEN",
        "COMPOSITE_SUFFIX_LEN",
        "COMPOSITE_LEN",
        "normalize_head",
        "workspace_suffix",
        "build_boundary",
        "is_composite",
        "is_commit",
        "repair_candidate",
        "short",
    } <= public


# ── normalize_head ──────────────────────────────────────────────────────────


def test_normalize_head_returns_a_commit_unchanged():
    # An already-normalised commit is returned verbatim (no re-encoding).
    assert delivery_ref.normalize_head(HEAD40) == HEAD40
    assert delivery_ref.normalize_head(HEAD40) is not None


def test_normalize_head_lowercases_and_strips_whitespace():
    assert delivery_ref.normalize_head("  " + HEAD40.upper() + "\n") == HEAD40
    assert delivery_ref.normalize_head("\t" + HEAD40 + "  ") == HEAD40
    assert delivery_ref.normalize_head(" " + HEAD40 + " ") == HEAD40


def test_normalize_head_accepts_a_64_char_commit():
    assert len(HEAD64) == 64
    assert delivery_ref.normalize_head(HEAD64) == HEAD64
    assert delivery_ref.normalize_head(HEAD64.upper()) == HEAD64
    assert delivery_ref.normalize_head(" " + HEAD64.upper() + " ") == HEAD64


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(HEAD40[:6], id="6-char-abbreviation"),
        pytest.param(HEAD40[:7], id="7-char-abbreviation"),
        pytest.param(HEAD40[:28], id="28-char-prefix"),
        pytest.param(COMPOSITE, id="36-char-composite"),
        pytest.param(HEAD40[:-1], id="39-chars"),
        pytest.param(HEAD40 + "a", id="41-chars"),
        pytest.param(HEAD64[:-1], id="63-chars"),
        pytest.param(HEAD64 + "a", id="65-chars"),
        pytest.param("g" + HEAD40[1:], id="non-hex-letter"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param(None, id="none"),
    ],
)
def test_normalize_head_returns_empty_for_anything_that_is_not_a_commit(value):
    assert delivery_ref.normalize_head(value) == ""


@pytest.mark.parametrize("value", [0, 1, 1234, b"0" * 40, ["a"] * 40, object()])
def test_normalize_head_returns_empty_for_non_string_input(value):
    # ``str(value or "")`` is the documented coercion; none of these spell a
    # hex commit, so the answer is the empty string, never an exception.
    assert delivery_ref.normalize_head(value) == ""


def test_normalize_head_coerces_a_40_digit_integer_into_a_commit():
    # ``str(10**39)`` is 40 characters, all hex digits: the coercion makes an
    # int indistinguishable from a commit string. Pinned, not endorsed.
    assert delivery_ref.normalize_head(10**39) == "1" + "0" * 39


def test_normalize_head_treats_a_falsy_zero_as_empty():
    # ``0 or ""`` short-circuits to "", so a zero never becomes "0" (which
    # would still fail the length check) -- pinned as the falsy branch.
    assert delivery_ref.normalize_head(0) == ""
    assert delivery_ref.normalize_head(0) is not None


# ── workspace_suffix ────────────────────────────────────────────────────────


def test_workspace_suffix_returns_the_dash_stripped_uuid_tail():
    assert delivery_ref.workspace_suffix(UUID) == UUID_TAIL
    assert delivery_ref.workspace_suffix(UUID.upper()) == UUID_TAIL


def test_workspace_suffix_finds_a_uuid_inside_a_path():
    assert delivery_ref.workspace_suffix(f"/home/x/hive-workspaces/{UUID}") == UUID_TAIL
    assert delivery_ref.workspace_suffix(f"{UUID}/work") == UUID_TAIL


def test_workspace_suffix_uses_the_first_uuid_when_two_are_present():
    other = "ffffffff-ffff-7fff-8fff-000000000000"
    assert delivery_ref.workspace_suffix(f"{UUID}-{other}") == UUID_TAIL


def test_workspace_suffix_takes_the_last_eight_characters_of_the_dashless_uuid():
    # ``01a18c8a4c37`` + ``7b99a3d58e1f2a04c649``: the tail is the final 8.
    assert delivery_ref.workspace_suffix(UUID) == "2a04c649"


def test_workspace_suffix_falls_back_to_a_bare_eight_hex_tail():
    assert delivery_ref.workspace_suffix(UUID_TAIL) == UUID_TAIL
    assert delivery_ref.workspace_suffix(UUID_TAIL.upper()) == UUID_TAIL
    assert delivery_ref.workspace_suffix("  " + UUID_TAIL + " ") == UUID_TAIL


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("", id="empty"),
        pytest.param(None, id="none"),
        pytest.param("abcdef1", id="seven-hex"),
        pytest.param("abcdef123", id="nine-hex"),
        pytest.param("zzzzzzzz", id="not-hex"),
        pytest.param("01a18c8a4c377b99a3d58e1f2a04c649", id="uuid-without-dashes"),
        pytest.param("2a04c649-extra", id="not-exactly-eight"),
        pytest.param("refs/heads/main", id="a-ref-name"),
        pytest.param(7, id="int"),
    ],
)
def test_workspace_suffix_returns_empty_for_anything_else(value):
    assert delivery_ref.workspace_suffix(value) == ""


def test_workspace_suffix_coerces_an_eight_digit_integer_into_a_tail():
    # Same coercion as normalize_head: ``str(12345678)`` is eight hex digits.
    assert delivery_ref.workspace_suffix(12345678) == "12345678"
    assert delivery_ref.workspace_suffix(1234567) == ""


# ── build_boundary ──────────────────────────────────────────────────────────


def test_build_boundary_returns_the_head_alone():
    assert delivery_ref.build_boundary(UUID, HEAD40) == HEAD40
    assert delivery_ref.build_boundary(None, HEAD40) == HEAD40


def test_build_boundary_never_composes_the_workspace_into_the_boundary():
    boundary = delivery_ref.build_boundary(UUID, HEAD40)
    assert UUID_TAIL not in boundary
    assert len(boundary) == 40
    assert boundary != COMPOSITE


def test_build_boundary_normalises_the_head():
    assert delivery_ref.build_boundary(UUID, " " + HEAD40.upper() + " ") == HEAD40
    assert delivery_ref.build_boundary(UUID, HEAD64) == HEAD64


@pytest.mark.parametrize(
    ("workspace", "head"),
    [
        pytest.param(None, None, id="both-none"),
        pytest.param(UUID, None, id="head-none"),
        pytest.param(UUID, "", id="head-empty"),
        pytest.param(UUID, COMPOSITE, id="head-is-a-composite"),
        pytest.param(UUID, HEAD40[:7], id="head-is-an-abbreviation"),
        pytest.param(UUID, 42, id="head-is-an-int"),
    ],
)
def test_build_boundary_returns_empty_when_no_commit_is_given(workspace, head):
    # A workspace alone is a directory, not a revision: the result is "" for
    # every call that cannot name a full commit.
    assert delivery_ref.build_boundary(workspace, head) == ""


def test_build_boundary_with_workspace_only_returns_empty_not_a_suffix():
    assert delivery_ref.build_boundary(UUID, "") == ""
    assert delivery_ref.build_boundary(UUID, "") != UUID_TAIL
    assert delivery_ref.build_boundary(UUID, COMPOSITE) != COMPOSITE


# ── is_composite ────────────────────────────────────────────────────────────


def test_is_composite_accepts_the_shape_without_any_part_to_check():
    # Shape alone: no head or workspace is supplied, so only the 36-hex
    # pattern decides. The part cross-checks have their own tests below.
    assert delivery_ref.is_composite(COMPOSITE) is True
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40, workspace=UUID) is True


def test_is_composite_accepts_a_whitespace_padded_uppercase_value():
    assert delivery_ref.is_composite(" " + COMPOSITE.upper() + " ") is True


def test_is_composite_checks_the_head_prefix_when_a_head_is_given():
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40) is True
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40.upper()) is True
    assert delivery_ref.is_composite(COMPOSITE, head="f" * 40) is False


def test_is_composite_accepts_a_head_that_matches_only_the_first_28_characters():
    # Only the prefix is compared: a head that shares the first 28 characters
    # but differs afterwards still matches the composite's head part.
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40[:28] + "f" * 12) is True


def test_is_composite_ignores_a_head_that_is_not_a_commit():
    # ``normalize_head("")`` is falsy, so no prefix check is applied.
    assert delivery_ref.is_composite(COMPOSITE, head="") is True
    assert delivery_ref.is_composite(COMPOSITE, head="not-a-commit") is True
    assert delivery_ref.is_composite(COMPOSITE, head=None) is True


def test_is_composite_checks_the_workspace_suffix_when_a_workspace_is_given():
    assert delivery_ref.is_composite(COMPOSITE, workspace=UUID) is True
    assert delivery_ref.is_composite(COMPOSITE, workspace=UUID_TAIL) is True
    assert delivery_ref.is_composite(COMPOSITE, workspace="01a18c8a-4c37-7b99-a3d5-000000000000") is False


def test_is_composite_ignores_a_workspace_that_yields_no_suffix():
    # workspace="" is not None, so the suffix lookup runs -- but it answers "",
    # which is falsy, so no suffix check is applied.
    assert delivery_ref.is_composite(COMPOSITE, workspace="") is True
    assert delivery_ref.is_composite(COMPOSITE, workspace="not-a-uuid") is True
    assert delivery_ref.is_composite(COMPOSITE, workspace=None) is True


def test_is_composite_with_both_parts_matches_and_mismatches():
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40, workspace=UUID) is True
    assert delivery_ref.is_composite(COMPOSITE, head="f" * 40, workspace=UUID) is False
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40, workspace="00000000-0000-7000-8000-ffffffffffff") is False


def test_is_composite_returns_false_for_a_value_the_repository_resolves():
    # Git resolves a 36-character abbreviation of a real commit: that is a
    # commit, not the builder bug's value.
    abbrev = HEAD40[:36]
    assert abbrev != COMPOSITE
    assert delivery_ref.is_composite(abbrev, ref_exists=lambda ref: HEAD40.startswith(ref)) is False


def test_is_composite_returns_true_when_the_probe_says_no():
    assert delivery_ref.is_composite(COMPOSITE, ref_exists=lambda _ref: False) is True


def test_is_composite_returns_true_when_the_probe_raises():
    # An unreadable probe is not evidence either way: the shape decides.
    assert delivery_ref.is_composite(COMPOSITE, ref_exists=_raises) is True


def test_is_composite_passes_the_normalised_value_to_the_probe():
    seen = []
    delivery_ref.is_composite(" " + COMPOSITE.upper() + " ", ref_exists=seen.append)
    assert seen == [COMPOSITE]


def test_is_composite_does_not_probe_a_value_of_the_wrong_shape():
    called = []
    assert delivery_ref.is_composite(HEAD40, ref_exists=called.append) is False
    assert called == []


def test_is_composite_does_not_probe_when_a_part_check_already_failed():
    called = []
    assert delivery_ref.is_composite(COMPOSITE, head="f" * 40, ref_exists=called.append) is False
    assert called == []


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(HEAD40, id="40-char-commit"),
        pytest.param(HEAD64, id="64-char-commit"),
        pytest.param(COMPOSITE[:-1], id="35-chars"),
        pytest.param(COMPOSITE + "a", id="37-chars"),
        pytest.param(COMPOSITE[:-1] + "g", id="non-hex-tail"),
        pytest.param(COMPOSITE[:5] + "-" + COMPOSITE[6:], id="dash-inside"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param(None, id="none"),
    ],
)
def test_is_composite_rejects_every_other_shape(value):
    assert delivery_ref.is_composite(value) is False


def test_is_composite_accepts_a_36_character_all_digit_hex_string():
    digits = "0123456789" * 3 + "012345"
    assert len(digits) == 36
    assert delivery_ref.is_composite(digits) is True


@pytest.mark.parametrize("value", [0, 1, b"0" * 36, ["a"] * 36, object()])
def test_is_composite_never_raises_on_odd_input_types(value):
    # ``object()`` stringifies to something with non-hex characters, and the
    # others never spell 36 hex characters either.
    assert delivery_ref.is_composite(value) is False


def test_is_composite_coerces_a_36_digit_integer_into_a_composite():
    # Pinned, not endorsed: ``str(value or "")`` makes an all-decimal integer
    # indistinguishable from a 36-hex composite, so it is classified as one.
    assert delivery_ref.is_composite(123456789012345678901234567890123456) is True
    assert delivery_ref.is_composite(123456789012345678901234567890) is False


# ── is_commit ───────────────────────────────────────────────────────────────


def test_is_commit_accepts_a_40_char_commit_on_shape_alone():
    assert delivery_ref.is_commit(HEAD40) is True


def test_is_commit_accepts_a_64_char_commit_on_shape_alone():
    assert len(HEAD64) == 64
    assert delivery_ref.is_commit(HEAD64) is True


def test_is_commit_normalises_before_deciding():
    assert delivery_ref.is_commit(" " + HEAD40.upper() + "\n") is True


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(COMPOSITE, id="36-char-composite"),
        pytest.param(HEAD40[:7], id="abbreviation"),
        pytest.param(HEAD40[:-1], id="39-chars"),
        pytest.param(HEAD40 + "a", id="41-chars"),
        pytest.param(HEAD64[:-1], id="63-chars"),
        pytest.param("", id="empty"),
        pytest.param(None, id="none"),
        pytest.param(12345, id="short-int"),
    ],
)
def test_is_commit_rejects_anything_that_is_not_a_full_commit(value):
    assert delivery_ref.is_commit(value) is False


def test_is_commit_returns_the_probe_answer():
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _ref: True) is True
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _ref: False) is False


def test_is_commit_coerces_a_truthy_probe_answer_to_bool():
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _ref: "yes") is True
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _ref: 0) is False


def test_is_commit_falls_back_to_true_when_the_probe_raises():
    # An unreadable probe is not proof of absence: never report a valid commit
    # as broken just because git could not be asked.
    assert delivery_ref.is_commit(HEAD40, ref_exists=_raises) is True


def test_is_commit_does_not_call_the_probe_for_a_bad_shape():
    called = []
    assert delivery_ref.is_commit(COMPOSITE, ref_exists=called.append) is False
    assert called == []


def test_is_commit_passes_the_normalised_value_to_the_probe():
    called = []
    delivery_ref.is_commit(" " + HEAD40.upper() + " ", ref_exists=called.append)
    assert called == [HEAD40]


# ── repair_candidate ────────────────────────────────────────────────────────


def test_repair_candidate_returns_the_first_normalisable_candidate():
    assert delivery_ref.repair_candidate(COMPOSITE, [HEAD40, HEAD64]) == HEAD40


def test_repair_candidate_skips_candidates_that_are_not_commits():
    assert delivery_ref.repair_candidate(COMPOSITE, [None, "", "abc", HEAD64]) == HEAD64


def test_repair_candidate_normalises_the_candidate_it_returns():
    assert delivery_ref.repair_candidate(COMPOSITE, [" " + HEAD40.upper()]) == HEAD40


def test_repair_candidate_returns_empty_when_no_candidate_is_a_commit():
    assert delivery_ref.repair_candidate(COMPOSITE, [None, "", "abc"]) == ""
    assert delivery_ref.repair_candidate(COMPOSITE, []) == ""


def test_repair_candidate_returns_empty_for_none_candidates():
    assert delivery_ref.repair_candidate(COMPOSITE, None) == ""


def test_repair_candidate_accepts_a_tuple():
    assert delivery_ref.repair_candidate(COMPOSITE, (HEAD64,)) == HEAD64


def test_repair_candidate_accepts_a_string_as_an_iterable_of_characters():
    # Pinned, not endorsed: a plain string is iterated character by character,
    # and a single character is never a commit, so the answer is "".
    assert delivery_ref.repair_candidate(COMPOSITE, HEAD40) == ""


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(HEAD40, id="a-real-commit"),
        pytest.param(HEAD64, id="a-real-sha256-commit"),
        pytest.param("not-hex", id="garbage"),
        pytest.param("", id="empty"),
        pytest.param(None, id="none"),
    ],
)
def test_repair_candidate_only_fires_on_a_composite(value):
    assert delivery_ref.repair_candidate(value, [HEAD40]) == ""


def test_repair_candidate_stops_at_the_first_commit():
    class CountingList(list):
        def __init__(self, items):
            super().__init__(items)
            self.visited = 0

        def __iter__(self):
            for item in super().__iter__():
                self.visited += 1
                yield item

    counting = CountingList([HEAD64, "abc", HEAD40])
    assert delivery_ref.repair_candidate(COMPOSITE, counting) == HEAD64
    assert counting.visited == 1


# ── short ───────────────────────────────────────────────────────────────────


def test_short_returns_the_first_twelve_hex_characters():
    assert delivery_ref.short(HEAD40) == HEAD40[:12]
    assert delivery_ref.short(HEAD64) == HEAD64[:12]


def test_short_lowercases_and_truncates_to_the_requested_length():
    assert delivery_ref.short(HEAD40.upper(), 7) == HEAD40[:7]
    assert delivery_ref.short(HEAD40, 40) == HEAD40
    assert delivery_ref.short(HEAD40, 0) == ""


def test_short_returns_the_whole_run_when_it_is_shorter_than_the_length():
    # ``match.group(0)`` is the whole run; slicing never pads.
    assert delivery_ref.short("abcdef1", 12) == "abcdef1"
    assert delivery_ref.short("  4b8c1e0a  ") == "4b8c1e0a"


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(None, id="none"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param("not-a-ref", id="no-hex-run"),
        pytest.param("abcdef", id="six-hex"),
        pytest.param("refs-heads-main", id="dashes-break-the-run"),
        pytest.param(12, id="two-hex-digits"),
        pytest.param(object(), id="an-object"),
    ],
)
def test_short_returns_empty_when_there_is_no_long_enough_hex_run(value):
    assert delivery_ref.short(value) == ""


# ── the pinned deviation (NOT fixed here) ───────────────────────────────────


def test_short_returns_a_hex_run_from_inside_a_value_it_is_a_deviation():
    """The docstring promises "a ref-like value"; the matcher is unanchored.

    ``_SHA_PREFIX_RE = re.compile(r"[0-9a-f]{7,40}")`` is used with
    ``match``, not ``fullmatch``, and it is not anchored with ``^``. The run
    must therefore start at offset 0, but text after the run is discarded and
    an all-hex path segment leaks through:
    ``short("f0c0ffee/branch")`` is ``"f0c0ffee"`` -- the branch is dropped
    and the path is quoted as a commit-like prefix. The CURRENT behaviour is
    asserted here so it cannot change silently; it reads as a defect against
    the docstring, but the production module is out of scope for this task.
    """
    assert delivery_ref.short("f0c0ffee/branch") == "f0c0ffee"
    assert delivery_ref.short("4b8c1e0a7d92/user/notes") == "4b8c1e0a7d92"
    # A non-hex prefix stops the match at offset 0, so this one is "".
    assert delivery_ref.short(".git/refs") == ""


@pytest.mark.xfail(
    strict=True,
    reason=(
        "DEFECT (hive/delivery_ref.py::short): _SHA_PREFIX_RE is unanchored at the end, "
        "so short('f0c0ffee/branch') returns 'f0c0ffee' -- an all-hex path segment is "
        "displayed as a commit-like ref and the branch is dropped. It should return '' "
        "(there is no ref-like value to quote). Not fixed: this task is tests-only."
    ),
)
def test_short_rejects_a_hex_path_segment_defect():
    assert delivery_ref.short("f0c0ffee/branch") == ""
    assert delivery_ref.short("4b8c1e0a7d92/user/notes") == ""


# ── exception contracts ─────────────────────────────────────────────────────


@pytest.mark.parametrize("func", [delivery_ref.is_composite, delivery_ref.is_commit])
def test_only_exceptions_are_swallowed_by_the_probe(func):
    # The module catches ``Exception`` only. A KeyboardInterrupt/SystemExit from
    # a probe is a BaseException and propagates -- pinned so the catch cannot
    # silently widen.
    def interrupted(_ref):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        func(COMPOSITE if func is delivery_ref.is_composite else HEAD40, ref_exists=interrupted)


@pytest.mark.parametrize(
    "func",
    [
        pytest.param(delivery_ref.normalize_head, id="normalize_head"),
        pytest.param(delivery_ref.workspace_suffix, id="workspace_suffix"),
        pytest.param(delivery_ref.short, id="short"),
    ],
)
def test_the_value_helpers_never_raise(func):
    for value in (None, "", "x", 0, 1, [], {}, object(), b"\xff"):
        assert isinstance(func(value), str)


@pytest.mark.parametrize(
    "args",
    [
        pytest.param((None, None), id="none-none"),
        pytest.param(("", ""), id="empty-empty"),
        pytest.param((UUID, COMPOSITE), id="composite-head"),
        pytest.param((object(), object()), id="objects"),
    ],
)
def test_build_boundary_never_raises(args):
    assert delivery_ref.build_boundary(*args) == ""


# ── hermeticity ─────────────────────────────────────────────────────────────


def test_the_helpers_do_no_file_io(tmp_path):
    # Every helper is pure: pointing the cwd at an empty directory and calling
    # the whole surface leaves the directory untouched (no cache, no probe).
    previous = os.getcwd()
    os.chdir(tmp_path)
    try:
        delivery_ref.normalize_head(HEAD40)
        delivery_ref.workspace_suffix(UUID)
        delivery_ref.build_boundary(UUID, HEAD40)
        delivery_ref.is_composite(COMPOSITE)
        delivery_ref.is_commit(HEAD40)
        delivery_ref.repair_candidate(COMPOSITE, [HEAD40])
        delivery_ref.short(HEAD40)
    finally:
        os.chdir(previous)
    assert list(tmp_path.iterdir()) == []


def test_the_helpers_never_spawn_a_process(monkeypatch):
    # ``re`` alone is the whole dependency: the module never shells out to git
    # (``ref_exists`` is the caller's job), so a subprocess call would be a
    # contract break. ``subprocess.run`` is replaced for the duration.
    def forbidden(*_args, **_kwargs):
        raise AssertionError("delivery_ref must not spawn a process")

    monkeypatch.setattr(subprocess, "run", forbidden)
    assert delivery_ref.is_composite(COMPOSITE, ref_exists=lambda _ref: False) is True
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _ref: True) is True
    assert delivery_ref.build_boundary(UUID, HEAD40) == HEAD40
    assert delivery_ref.repair_candidate(COMPOSITE, [HEAD40]) == HEAD40
