"""Characterisation tests for ``hive/delivery_ref.py`` (2026-11-07).

Second-generation pin for the same module as
``test_hive_delivery_ref_characterisation_20261105.py``: that file walks the
whole public surface with its own fixture set, and this one adds the branches
it left open — the 64-char half of ``is_composite``'s part checks, the
``ref_exists`` states the doctor's remediation path actually passes,
``short``'s 7-char floor and its falsy ``length`` values, ``normalize_head``'s
upper bound (41/65 chars), and the doctor-relevant cross-checks
(``is_composite(head)`` and ``is_commit(composite)``).

The module is a pure string-shape library: it never spawns a process, does no
file I/O and has no clock. The ``ref_exists`` probes are in-process callables —
the same shape ``hive/workers/doctor_remediation.py`` injects — so the suite
is deterministic, hermetic and network-free by construction.

One deviation from the docstrings is pinned with ``xfail(strict=True)``:
``short``'s docstring promises "a safe display form of a ref-like value", but
``_SHA_PREFIX_RE`` is used with an unanchored ``match``, so ``short(
"f0c0ffee/branch")`` returns ``"f0c0ffee"`` — an all-hex path segment is
displayed as a commit-like ref while the rest of the path is dropped. The
2026-11-05 file pins the same deviation from the other side (the CURRENT
behaviour asserted, plus its own strict xfail); this file adds the branch
inventory and the hostile-input sweep around it. The production module is
out of scope for this task.
"""

from __future__ import annotations

import re

import pytest

from hive import delivery_ref

# ── fixtures ─────────────────────────────────────────────────────────────────
# Same canonical values as the 2026-11-05 pin so the two files cross-check
# each other: the same literals must give the same answers here.
HEAD40 = "4b8c1e0a7d92f36b58a0c1d4e7f9b2a3c6d8e0f1"
HEAD64 = HEAD40 + HEAD40[:24]  # 64 characters: the sha256 shape
UUID = "01a18c8a-4c37-7b99-a3d5-8e1f2a04c649"
UUID_TAIL = "2a04c649"
COMPOSITE = HEAD40[:28] + UUID_TAIL
OTHER = "9f3e0b2c5a8d1f6e7c4b9a0d3e6f1c2b5a8d0e9f"  # a second 40-hex commit
OTHER_TAIL = "8d0e9f"

# The git probe the doctor would pass for a repo holding exactly these commits.
_KNOWN = {HEAD40, HEAD64, OTHER}


def _repo_probe(ref: str) -> bool:
    """``git rev-parse <ref>^{commit}`` as an in-process set membership."""
    return ref in _KNOWN


def _broken_probe(_ref: str) -> bool:
    raise OSError("repository went away mid-probe")


# ── public surface (regression guard) ────────────────────────────────────────


def test_public_surface_is_exactly_the_known_helpers():
    # The module is importable by the worker, the bus lines and the doctor; a
    # NEW public name is a contract change, so the exact set is pinned.
    # Filter out imported modules and __future__ sentinels: they are
    # implementation details, not the public API.
    import types

    public = {
        name
        for name, val in vars(delivery_ref).items()
        if not name.startswith("_") and not isinstance(val, types.ModuleType)
    }
    # "annotations" is a _Feature from `from __future__ import annotations`;
    # it is not a public helper.
    public.discard("annotations")
    assert public == {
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
    }


# ── is_composite: the 64-char head half of the part checks ──────────────────


def test_is_composite_head_check_uses_only_the_first_28_chars_of_a_64_char_head():
    # A 64-char head whose first 28 characters match the composite's prefix is
    # accepted, even though its OTHER 28-character halves do not appear in the
    # candidate at all: the comparison is ``text[:28] == head_text[:28]``.
    head = HEAD40[:28] + "f" * 36  # 64 chars, correct first 28
    assert len(head) == 64
    assert head != HEAD40 and head[:28] == HEAD40[:28]
    assert delivery_ref.is_composite(COMPOSITE, head=head) is True


def test_is_composite_head_check_rejects_when_any_of_the_first_28_chars_differ():
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40[:1] + "f" * 39) is False
    assert delivery_ref.is_composite(COMPOSITE, head="f" + HEAD40[1:]) is False
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40[:27] + "f" * 13) is False


def test_is_composite_with_a_64_char_head_and_matching_workspace():
    # Both parts named: the 64-char head shares its first 28 characters with
    # HEAD40, so the cross-checks still reduce to prefix-vs-28 and tail-vs-8.
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD64, workspace=UUID) is True
    # A different workspace's 8-hex tail (no uuid dashes) is exactly the
    # bare-8-hex fallback the docstring promises.
    other_tail = OTHER[-8:]
    assert other_tail != UUID_TAIL
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD64, workspace=other_tail) is False
    assert delivery_ref.is_composite(COMPOSITE, head=OTHER, workspace=UUID) is False


def test_is_composite_workspace_part_uses_the_same_dashless_tail_rule():
    # The workspace tail is the last 8 of the DASH-STRIPPED uuid, so a
    # dashless 32-hex workspace never contributes a tail at all.
    assert delivery_ref.workspace_suffix(UUID.replace("-", "")) == ""
    assert delivery_ref.is_composite(COMPOSITE, workspace=UUID.replace("-", "")) is True


def test_is_composite_accepts_a_workspace_path_ending_in_a_uuid():
    # The doctor reads the tail off a row that may carry a full workspace path.
    assert delivery_ref.is_composite(COMPOSITE, workspace=f"/srv/hive/ws/{UUID}") is True
    assert delivery_ref.is_composite(COMPOSITE, workspace=f"/srv/hive/ws/{OTHER_TAIL}-x") is True


def test_is_composite_ref_exists_false_with_both_parts_named():
    # Every branch up to the probe is green; the repo says "not a commit".
    assert delivery_ref.is_composite(COMPOSITE, head=HEAD40, workspace=UUID, ref_exists=_repo_probe) is True


def test_is_composite_ref_exists_true_rules_out_a_resolvable_abbreviation():
    # A 36-hex value the repository RESOLVES is a git abbreviation of a real
    # commit, not the builder bug's value: git accepts a prefix of a held
    # commit, so a prefix probe that returns True for ``HEAD40[:36]`` rules
    # that value out of the composite classification.
    def prefix_probe(ref):
        return ref in _KNOWN or any(k.startswith(ref) for k in _KNOWN)

    assert prefix_probe(HEAD40[:36]) is True
    assert delivery_ref.is_composite(HEAD40[:36], ref_exists=prefix_probe) is False
    # A different 36-hex value the repo does NOT hold: the probe returns False,
    # so the shape decides and the value stays classified as a composite.
    not_held = "f" * 36
    assert not prefix_probe(not_held)
    assert delivery_ref.is_composite(not_held, ref_exists=prefix_probe) is True


def test_is_composite_ref_exists_ignores_a_value_that_does_not_match_its_head():
    # The part check fails before the probe is ever consulted.
    called = []

    def probe(ref):
        called.append(ref)
        return ref in _KNOWN

    assert delivery_ref.is_composite(COMPOSITE, head="f" * 40, ref_exists=probe) is False
    assert called == []


def test_is_composite_broken_probe_falls_back_to_the_shape():
    # An unreadable probe is not evidence either way: the shape decides.
    assert delivery_ref.is_composite(COMPOSITE, ref_exists=_broken_probe) is True
    # And a resolvable probe that raises on the way: still the shape answer.
    assert delivery_ref.is_composite(OTHER[:36], ref_exists=_broken_probe) is True


# ── is_commit: the probe states the doctor's path passes ─────────────────────


def test_is_commit_shape_answer_when_no_probe_is_available():
    assert delivery_ref.is_commit(HEAD40) is True
    assert delivery_ref.is_commit(HEAD64) is True
    assert delivery_ref.is_commit(COMPOSITE) is False
    assert delivery_ref.is_commit(HEAD40[:7]) is False


def test_is_commit_probe_confirms_and_denies():
    assert delivery_ref.is_commit(HEAD40, ref_exists=_repo_probe) is True
    assert delivery_ref.is_commit(OTHER, ref_exists=_repo_probe) is True
    assert delivery_ref.is_commit(HEAD64, ref_exists=_repo_probe) is True
    unknown = "a" * 40
    assert unknown not in _KNOWN
    assert delivery_ref.is_commit(unknown, ref_exists=_repo_probe) is False


def test_is_commit_probe_is_ever_asked_only_about_shape_valid_values():
    seen = []

    def probe(ref):
        seen.append(ref)
        return ref in _KNOWN

    for value in (COMPOSITE, HEAD40[:28], "", None, 42, "deadbeef"):
        assert delivery_ref.is_commit(value, ref_exists=probe) is False
    assert seen == []
    delivery_ref.is_commit("  " + OTHER.upper() + " ", ref_exists=probe)
    assert seen == [OTHER]


def test_is_commit_broken_probe_is_never_proof_of_absence():
    assert delivery_ref.is_commit(HEAD40, ref_exists=_broken_probe) is True


def test_is_commit_accepts_a_probe_returning_a_non_bool_truthy_value():
    # The doctor's resolver may hand back a truthy non-bool (a resolved sha).
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _r: OTHER) is True
    assert delivery_ref.is_commit(HEAD40, ref_exists=lambda _r: "") is False


# ── the doctor-relevant cross-checks ─────────────────────────────────────────


def test_a_composite_is_never_a_commit():
    # ``doctor_remediation._unresolvable_baseline_fields`` ors ``is_composite``
    # with ``fullmatch(36-hex) and not is_commit``; a composite must satisfy the
    # first half and fail the commit check, and a real commit the reverse.
    assert delivery_ref.is_composite(COMPOSITE) is True
    assert delivery_ref.is_commit(COMPOSITE) is False
    assert delivery_ref.is_commit(HEAD40) is True
    assert delivery_ref.is_composite(HEAD40) is False
    assert delivery_ref.is_composite(OTHER[:36]) is True
    assert re.fullmatch(r"[0-9a-f]{36}", OTHER[:36]) is not None
    assert delivery_ref.is_commit(OTHER[:36]) is False


def test_repair_candidate_recovers_the_head_the_composite_was_built_from():
    # The doctor's repair path: the row carries the composite, the candidate
    # list carries the real commits, and the first real one wins.
    assert delivery_ref.repair_candidate(COMPOSITE, [None, HEAD64, HEAD40]) == HEAD64
    assert delivery_ref.repair_candidate(COMPOSITE, [HEAD40, "not-a-sha", OTHER]) == HEAD40
    assert delivery_ref.repair_candidate(HEAD40, [OTHER]) == ""  # not a composite
    assert delivery_ref.repair_candidate(COMPOSITE, []) == ""


# ── normalize_head: the upper bound and the 64-char half ─────────────────────


def test_normalize_head_rejects_lengths_above_the_commit_shapes():
    # 41 and 65 characters are one over each accepted shape; 39/63 are
    # covered by the 2026-11-05 pin, these two round out the boundary.
    assert delivery_ref.normalize_head(HEAD40 + "0") == ""
    assert delivery_ref.normalize_head(HEAD64 + "0") == ""
    assert delivery_ref.normalize_head("g" * 41) == ""
    # ...while exactly 40 and exactly 64 still pass.
    assert delivery_ref.normalize_head(HEAD40) == HEAD40
    assert delivery_ref.normalize_head(HEAD64) == HEAD64


def test_normalize_head_accepts_a_64_char_commit_in_uppercase():
    assert delivery_ref.normalize_head(HEAD64.upper()) == HEAD64


# ── build_boundary: workspace input is provably unused ───────────────────────


def test_build_boundary_is_independent_of_the_workspace_argument():
    # The function's body is ``normalize_head(head)``; pin that no workspace
    # spelling — uuid, tail, path, junk — can leak into the result.
    for workspace in (UUID, UUID_TAIL, f"/srv/hive/ws/{UUID}", "junk", 12345678, None):
        assert delivery_ref.build_boundary(workspace, HEAD40) == HEAD40


# ── short: the 7-char floor and the falsy length values ──────────────────────


def test_short_never_returns_fewer_than_seven_chars():
    # ``[0-9a-f]{7,40}``: a run of 6 or fewer hex digits is not ref-like.
    for value in ("abc", "abcd", "abcd1", "abcde", "abcdef"):
        assert delivery_ref.short(value) == ""
    assert delivery_ref.short("abcdef1") == "abcdef1"  # the 7th char unlocks it
    assert delivery_ref.short("abcdef12") == "abcdef12"
    # Whitespace does not extend the run: padding a 6-hex value still fails.
    assert delivery_ref.short("  abcdef  ") == ""


def test_short_with_an_explicit_length_truncates_to_seven_at_most():
    # ``length`` is a SUFFIX on the matched run, so a length of 7 or more never
    # beats the regex's own 7-char floor for a run that long.
    assert delivery_ref.short(HEAD40, 6) == HEAD40[:6]
    assert delivery_ref.short("abcdef1", 2) == "ab"
    assert delivery_ref.short("abcdef1", 7) == "abcdef1"
    assert delivery_ref.short("abcdef1", 12) == "abcdef1"


def test_short_with_a_falsy_length_never_raises():
    # ``value[:0]`` is "" and ``value[:False]`` is the same slice: the falsy
    # branch is pinned, not a crash.
    assert delivery_ref.short(HEAD40, 0) == ""
    assert delivery_ref.short(HEAD40, False) == ""
    # A negative length is a legal slice too.
    assert delivery_ref.short(HEAD40, -1) == HEAD40[:-1]


# ── the pinned deviation (NOT fixed here) ────────────────────────────────────


@pytest.mark.xfail(
    strict=True,
    reason=(
        "DEFECT (hive/delivery_ref.py::short): the docstring promises 'a safe "
        "display form of a ref-like value', but _SHA_PREFIX_RE is used with an "
        "unanchored match, so short('f0c0ffee/branch') returns 'f0c0ffee' -- an "
        "all-hex path segment is displayed as a commit-like ref while the rest "
        "of the path is silently dropped. It should return '' (no ref-like "
        "value is present). Pinned here and in the 2026-11-05 file; the "
        "production module is out of scope for this task."
    ),
)
def test_short_should_not_quote_a_hex_path_segment():
    assert delivery_ref.short("f0c0ffee/branch") == ""


# ── branch inventory ─────────────────────────────────────────────────────────


def test_the_module_has_exactly_the_documented_branches():
    # The pin is a characterisation: if the module grows a branch, the count
    # moves and this test fails, forcing a conscious decision about the new
    # behaviour instead of a silent one.
    import inspect

    source = inspect.getsource(delivery_ref)
    branches = re.findall(r"^\s*(?:if |elif |for |except |try:|return )", source, re.MULTILINE)
    # 7 defs, each return/except/if/for accounted for below; the count is the
    # module's current branch total, pinned at 32 (2026-11-07).
    assert len(branches) == 32


def test_every_helper_returns_a_str_for_a_nasty_input_sweep():
    # The never-raises contract across the whole public surface at once, on a
    # single sweep of hostile values (None, 0, b"\x00", {}, [], object()).
    nasty = (None, 0, b"\x00", {}, [], object())
    for value in nasty:
        assert isinstance(delivery_ref.normalize_head(value), str)
        assert isinstance(delivery_ref.workspace_suffix(value), str)
        assert isinstance(delivery_ref.build_boundary(value, value), str)
        assert isinstance(delivery_ref.is_composite(value), bool)
        assert isinstance(delivery_ref.is_commit(value), bool)
        assert isinstance(delivery_ref.short(value), str)
    assert isinstance(delivery_ref.repair_candidate(None, nasty), str)
    assert isinstance(delivery_ref.repair_candidate(COMPOSITE, nasty), str)
