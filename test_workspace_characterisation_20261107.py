"""Characterisation tests for ``hive/bus/domain/workspace.py`` (2026-11-07).

The module is the bus-side workspace resolution moved verbatim from
``agent_bus.py`` in Phase 1c (GRAEAE permanent logjam-fix, consensus 1.0,
2026-06-04): it mirrors the worker ``KIND_WORKSPACE_MAP`` (prefix ->
workspace name) and is consulted at SUBMIT by the jobs router as a SHADOW
admission check — log-only, never a hard gate (``hive/bus/routers/jobs.py``
calls ``resolve_workspace_shadow`` and only prints/appends to the
``admission_shadow.jsonl`` ledger on ``UNRESOLVABLE`` / ``prefix-fallback``).

What this file pins (the whole public surface of the module):

* ``WORKSPACE_CATALOG_PREFIXES`` — the exact 17-entry prefix -> workspace
  catalog, and that ``WORKSPACE_NAMES`` is exactly the set of the 9 distinct
  workspace values derived from it (no extras, no drift);
* ``ADMISSION_NONCOMMIT_PREFIXES`` — the exact 14-entry tuple, in order;
* ``resolve_workspace_shadow(kind, description, target_workspace, project)`` —
  the full precedence chain and every branch:
  - ``explicit``: a truthy ``target_workspace`` wins over everything, even
    when the kind also matches a catalog prefix or the project is a valid
    workspace name;
  - ``project``: a truthy ``project`` that is a member of ``WORKSPACE_NAMES``
    wins over the kind prefix, in the order checked (explicit first, then
    project, then prefix);
  - ``prefix-fallback``: the kind is matched against the catalog prefixes
    sorted LONGEST-FIRST, so overlapping prefixes resolve to the more
    specific workspace; the bare string ``"fix:knemon"`` (no colon) is a
    genuine entry, ``"mnemos:"`` needs the colon, and a kind that matches no
    prefix at all falls through;
  - ``repo-hint``: a ``repo:`` mention anywhere in the description
    (case-insensitive on the word, word-bounded) returns
    ``(None, "repo-hint")`` even when a noncommit prefix also matches; the
    description's truthiness is checked with ``or ""`` so ``None`` is safe;
  - ``noncommit``: each of the 14 noncommit prefixes yields
    ``(None, "noncommit")``;
  - ``UNRESOLVABLE``: anything matching nothing at all;
  - ``kind`` and ``description`` are both tolerated as ``None`` (the kind is
    coerced with ``or ""``, the description with ``or ""``).

Everything runs in-process with plain values; there are no temp dirs, fakes,
files or sockets involved because the module is a pure function plus two
constants. Nothing here touches the network, the bus or a real service.

Pinned defects (xfail strict=True):
  D1 — colon inconsistency between the three ``ncz-os-`` catalog entries.
       The specific entries ``"ncz-os-zeroclaw:"`` (16 chars) and
       ``"ncz-os-openclaw:"`` (16 chars) are longer than the generic
       ``"ncz-os-"`` (7 chars), so the longest-first scan (line 58-60)
       hands every kind that starts with one of them to that entry first.
       The colon is therefore load-bearing for the specific workspaces:
       ``"ncz-os-zeroclaw:foo"`` resolves to ``zeroclaw``, but the
       colon-less variant ``"ncz-os-zeroclaw"`` (15 chars) does NOT start
       with ``"ncz-os-zeroclaw:"`` and falls through to the generic
       ``"ncz-os-"`` arm, resolving to ``ncz-installer`` instead. The
       catalog gives no indication that only the two specific entries
       require the colon while the fallback does not. The xfail asserts
       the CONSISTENT behaviour (a colon-less variant of a specific entry
       falls back to the same workspace as the colon-full one); today it
       does not, so the xfail passes-as-xfail and a future fix that
       unifies the rule flips it into a visible failure.
"""

from __future__ import annotations

import pytest

from hive.bus.domain.workspace import (
    ADMISSION_NONCOMMIT_PREFIXES,
    WORKSPACE_CATALOG_PREFIXES,
    WORKSPACE_NAMES,
    resolve_workspace_shadow,
)

# --- constants ---------------------------------------------------------------


class TestCatalogConstants:
    def test_catalog_is_the_documented_17_entries(self):
        # Exact pin: every prefix maps to the workspace the module shipped
        # with. Adding/removing an entry flips this, which is the point.
        assert WORKSPACE_CATALOG_PREFIXES == {
            "argonaut:": "florida-licenses",
            "fix:codex-pro-oauth-verify": "mnemos",
            "feat:knemon": "mnemos",
            "fix:knemon": "mnemos",
            "feat:oracle-backend": "mnemos",
            "fix:sync-provider-models": "mnemos",
            "fix:knemon-cost": "mnemos",
            "mnemos:": "mnemos",
            "riskybiz:": "florida-licenses",
            "riskyeats:": "riskyeats",
            "investorclaw:": "ic-engine",
            "ic-engine:": "ic-engine",
            "ncz-os-zeroclaw:": "zeroclaw",
            "ncz-os-openclaw:": "openclaw",
            "ncz-os-": "ncz-installer",
            "cixmini-os:": "cix-installer",
            "fleet-infra:": "fleet-ops",
        }

    def test_workspace_names_is_the_distinct_value_set(self):
        # Derived from the catalog; pin the exact 9 names so a rename or a
        # newly-introduced workspace is a visible change here.
        assert {
            "florida-licenses",
            "mnemos",
            "riskyeats",
            "ic-engine",
            "zeroclaw",
            "openclaw",
            "ncz-installer",
            "cix-installer",
            "fleet-ops",
        } == WORKSPACE_NAMES

    def test_workspace_names_matches_catalog_values(self):
        # Structural pin: if the two ever drift apart this fails.
        assert set(WORKSPACE_CATALOG_PREFIXES.values()) == WORKSPACE_NAMES
        assert len(WORKSPACE_NAMES) == 9

    def test_noncommit_prefixes_is_the_documented_tuple_in_order(self):
        assert ADMISSION_NONCOMMIT_PREFIXES == (
            "review",
            "architecture",
            "triage",
            "docs:",
            "investigation",
            "track:",
            "ops:",
            "diag:",
            "ping:",
            "hive-stats",
            "dream-walker",
            "research",
            "analysis",
            "design",
        )
        assert len(ADMISSION_NONCOMMIT_PREFIXES) == 14


# --- explicit wins over everything ------------------------------------------


class TestExplicitWorkspace:
    @pytest.mark.parametrize(
        "target",
        ["my-ws", "mnemos", "florida-licenses", "a" * 100],
    )
    def test_truthy_target_wins_over_kind_project(self, target):
        assert resolve_workspace_shadow("build:graeae-hive", "do x", target, "mnemos") == (
            target,
            "explicit",
        )
        assert resolve_workspace_shadow(None, None, target, None) == (target, "explicit")

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Pinned defect E1: whitespace-only target_workspace is truthy in Python, "
            "so resolve_workspace_shadow treats '  ' as an explicit workspace name. "
            "Downstream consumers would consider this a bogus name. The assertion "
            "below is the EXPECTED (fixed) behaviour: whitespace-only target should "
            "be treated as falsy/normalised and fall through the chain. It fails today; "
            "a future normalisation fix flips this xfail into a visible failure."
        ),
    )
    def test_whitespace_only_target_is_treated_as_explicit(self):
        # Expected fixed behaviour: whitespace-only target should NOT be treated as explicit.
        # Today it is truthy, so the assertion below fails and xfail passes.
        # A future fix that strips/normalises whitespace should make this test pass.
        assert resolve_workspace_shadow("build:graeae-hive", "do x", "  ", None) == (
            None,
            "UNRESOLVABLE",
        )
        assert resolve_workspace_shadow(None, None, "  ", None) == (None, "UNRESOLVABLE")

    @pytest.mark.parametrize("empty", [None, "", False, 0])
    def test_falsy_target_is_not_explicit(self, empty):
        # Falls through the chain: no project, no prefix -> UNRESOLVABLE.
        assert resolve_workspace_shadow("build:x", None, empty, None) == (None, "UNRESOLVABLE")

    def test_explicit_beats_catalog_prefix_match(self):
        assert resolve_workspace_shadow("mnemos:x", None, "ic-engine", None) == (
            "ic-engine",
            "explicit",
        )


# --- project precedence ------------------------------------------------------


class TestProjectWorkspace:
    @pytest.mark.parametrize("project", sorted(WORKSPACE_NAMES))
    def test_valid_project_resolves(self, project):
        assert resolve_workspace_shadow("build:x", None, None, project) == (project, "project")

    def test_project_beats_prefix_fallback(self):
        # kind matches "mnemos:" (-> mnemos) but project ic-engine wins.
        assert resolve_workspace_shadow("mnemos:x", None, None, "ic-engine") == (
            "ic-engine",
            "project",
        )

    @pytest.mark.parametrize(
        "not_a_ws",
        [None, "", "not-a-workspace", "MNEMOS", "mnemos ", " fleet-ops"],
    )
    def test_invalid_project_falls_through_to_prefix(self, not_a_ws):
        assert resolve_workspace_shadow("mnemos:x", None, None, not_a_ws) == (
            "mnemos",
            "prefix-fallback",
        )
        assert resolve_workspace_shadow("build:x", None, None, not_a_ws) == (
            None,
            "UNRESOLVABLE",
        )

    def test_project_is_case_sensitive_membership(self):
        # "MNEMOS" is not in WORKSPACE_NAMES, so it must NOT resolve as a
        # project; pin that a case-variant is treated as unknown.
        assert resolve_workspace_shadow("build:x", None, None, "MNEMOS") == (
            None,
            "UNRESOLVABLE",
        )


# --- prefix-fallback: longest-first scan -------------------------------------


class TestPrefixFallback:
    @pytest.mark.parametrize(
        "kind,expected_ws",
        [
            ("argonaut:x", "florida-licenses"),
            ("riskybiz:x", "florida-licenses"),
            ("fix:codex-pro-oauth-verify:x", "mnemos"),
            ("feat:knemon:x", "mnemos"),
            ("fix:knemon:x", "mnemos"),
            ("feat:oracle-backend:x", "mnemos"),
            ("fix:sync-provider-models:x", "mnemos"),
            ("fix:knemon-cost:x", "mnemos"),
            ("mnemos:x", "mnemos"),
            ("riskyeats:x", "riskyeats"),
            ("investorclaw:x", "ic-engine"),
            ("ic-engine:x", "ic-engine"),
            ("ncz-os-zeroclaw:x", "zeroclaw"),
            ("ncz-os-openclaw:x", "openclaw"),
            ("ncz-os-anything-else:x", "ncz-installer"),
            ("cixmini-os:x", "cix-installer"),
            ("fleet-infra:x", "fleet-ops"),
        ],
    )
    def test_each_prefix_resolves_to_its_workspace(self, kind, expected_ws):
        assert resolve_workspace_shadow(kind, None, None, None) == (
            expected_ws,
            "prefix-fallback",
        )

    def test_longest_prefix_wins_for_overlapping_kinds(self):
        # "fix:knemon-cost" starts with "fix:knemon"; the scan is longest-
        # first so the specific entry must win (both map to mnemos today —
        # the pin is on the SOURCE of the match, so a reordering that broke
        # the rule would still be visible if the values ever diverge).
        kind = "fix:knemon-cost:refactor"
        assert resolve_workspace_shadow(kind, None, None, None) == ("mnemos", "prefix-fallback")
        # The matching arm is the specific one: verify by checking that a
        # kind starting with "fix:knemon" but NOT with "fix:knemon-cost"
        # also still resolves (proving the shorter arm is alive, not shadowed
        # out of existence by a wrong-length scan).
        assert resolve_workspace_shadow("fix:knemon:refactor", None, None, None) == (
            "mnemos",
            "prefix-fallback",
        )

    def test_bare_fix_knemon_entry_has_no_colon(self):
        # "feat:knemon" and "fix:knemon" are genuine no-trailing-colon
        # entries; the kind "fix:knemon" itself (nothing after) matches.
        assert resolve_workspace_shadow("fix:knemon", None, None, None) == ("mnemos", "prefix-fallback")
        assert resolve_workspace_shadow("feat:knemon", None, None, None) == ("mnemos", "prefix-fallback")

    def test_mnemos_entry_needs_the_colon(self):
        # "mnemos:" maps to mnemos but the bare string "mnemos" does NOT
        # start with "mnemos:" — pin the colon as load-bearing here.
        assert resolve_workspace_shadow("mnemos", None, None, None) == (None, "UNRESOLVABLE")

    def test_no_colon_ncz_os_variants_reach_the_fallback(self):
        # The two specific ncz-os- entries end in ':'; the generic
        # "ncz-os-" does not. A colon-less specific kind therefore falls
        # through to the generic arm today.
        assert resolve_workspace_shadow("ncz-os-zeroclaw", None, None, None) == (
            "ncz-installer",
            "prefix-fallback",
        )
        assert resolve_workspace_shadow("ncz-os-openclaw", None, None, None) == (
            "ncz-installer",
            "prefix-fallback",
        )
        # ...and the colon-full kinds go to their specific workspaces.
        assert resolve_workspace_shadow("ncz-os-zeroclaw:boot", None, None, None) == (
            "zeroclaw",
            "prefix-fallback",
        )
        assert resolve_workspace_shadow("ncz-os-openclaw:boot", None, None, None) == (
            "openclaw",
            "prefix-fallback",
        )

    def test_prefix_scan_is_case_sensitive(self):
        # kind.startswith is case-sensitive: an upper-case kind matches no
        # prefix and falls through to UNRESOLVABLE (no repo hint, no
        # noncommit prefix either).
        assert resolve_workspace_shadow("MNEMOS:x", None, None, None) == (
            None,
            "UNRESOLVABLE",
        )
        assert resolve_workspace_shadow("Fleet-Infra:x", None, None, None) == (
            None,
            "UNRESOLVABLE",
        )

    def test_kind_must_start_with_prefix_not_contain_it(self):
        # startswith, not contains: a prefix mid-string does not match.
        assert resolve_workspace_shadow("build:mnemos:x", None, None, None) == (
            None,
            "UNRESOLVABLE",
        )


# --- repo-hint branch ---------------------------------------------------------


class TestRepoHint:
    @pytest.mark.parametrize(
        "description",
        [
            "repo: graeae-hive",
            "repo:graeae-hive",
            "REPO: graeae-hive",
            "Repo: graeae-hive",
            "working on repo: my-repo please",
            "repo: a.b/c-d_e:f",
        ],
    )
    def test_repo_mention_returns_repo_hint_with_none(self, description):
        # No target, no valid project, no catalog prefix -> repo-hint.
        assert resolve_workspace_shadow("build:x", description, None, None) == (
            None,
            "repo-hint",
        )

    def test_repo_hint_beats_noncommit_prefix(self):
        # A kind that is BOTH a noncommit kind and has a repo mention in the
        # description: the repo-hint arm is checked first, so it wins.
        assert resolve_workspace_shadow("review:ledger", "repo: graeae-hive", None, None) == (
            None,
            "repo-hint",
        )
        assert resolve_workspace_shadow("triage", "see repo: x", None, None) == (
            None,
            "repo-hint",
        )

    def test_repo_hint_loses_to_explicit_and_project(self):
        assert resolve_workspace_shadow("build:x", "repo: x", "ws-a", None) == ("ws-a", "explicit")
        assert resolve_workspace_shadow("build:x", "repo: x", None, "mnemos") == (
            "mnemos",
            "project",
        )

    def test_prefix_fallback_beats_repo_hint(self):
        # Precedence chain: prefix-fallback > repo-hint. A kind that matches a
        # catalog prefix must resolve via prefix-fallback even when the
        # description contains a repo mention.
        assert resolve_workspace_shadow("mnemos:x", "repo: graeae-hive", None, None) == (
            "mnemos",
            "prefix-fallback",
        )
        assert resolve_workspace_shadow("fix:knemon:refactor", "see repo: x", None, None) == (
            "mnemos",
            "prefix-fallback",
        )

    @pytest.mark.parametrize(
        "no_hint",
        [
            None,
            "",
            "no repo here",
            "repository: graeae-hive",  # word-bounded: "repository" is not "repo"
            "repo",  # no colon, no id after
            "myrepo: graeae-hive",  # "myrepo" != "repo" at word boundary
        ],
    )
    def test_no_repo_mention_falls_through(self, no_hint):
        assert resolve_workspace_shadow("build:x", no_hint, None, None) == (
            None,
            "UNRESOLVABLE",
        )

    def test_description_none_is_safe(self):
        # The ``or ""`` guard: description=None must not raise.
        assert resolve_workspace_shadow("build:x", None, None, None) == (None, "UNRESOLVABLE")


# --- noncommit branch ---------------------------------------------------------


class TestNoncommitPrefix:
    @pytest.mark.parametrize("prefix", ADMISSION_NONCOMMIT_PREFIXES)
    def test_each_noncommit_prefix_resolves_to_noncommit(self, prefix):
        assert resolve_workspace_shadow(prefix, None, None, None) == (None, "noncommit")

    @pytest.mark.parametrize(
        "kind",
        [
            "review:ledger",
            "architecture:phase-2",
            "triage:queue",
            "docs:update",
            "investigation:bus-stall",
            "track:release-1",
            "ops:rotate-keys",
            "diag:latency",
            "ping:agent-7",
            "hive-stats:weekly",
            "dream-walker:night",
            "research:paper",
            "analysis:capacity",
            "design:api-v2",
        ],
    )
    def test_kinds_with_suffixes_resolve_to_noncommit(self, kind):
        assert resolve_workspace_shadow(kind, None, None, None) == (None, "noncommit")

    def test_noncommit_lookalike_boundary_is_the_prefix_itself(self):
        # The match rule is k.startswith(prefix). The 14 prefixes split
        # into two families by their last character:
        #   - 5 END WITH ':' ("docs:", "track:", "ops:", "diag:", "ping:")
        #     — these are exact: "track-x:1" does NOT start with "track:"
        #     so it does not match;
        #   - 9 are BARE WORDS without a trailing colon ("review",
        #     "architecture", "triage", "investigation", "hive-stats",
        #     "dream-walker", "research", "analysis", "design") — these
        #     match ANY kind that merely begins with the word:
        #     "reviewing:ledger" starts with "review", so it IS noncommit
        #     today. This is the current, possibly surprising behaviour;
        #     it is pinned, not judged (the module's rule is a plain
        #     startswith check).
        # Colon-terminated prefix: exact boundary.
        assert resolve_workspace_shadow("track-x:1", None, None, None) == (
            None,
            "UNRESOLVABLE",
        )
        assert resolve_workspace_shadow("docsx:1", None, None, None) == (None, "UNRESOLVABLE")
        assert resolve_workspace_shadow("opsx:1", None, None, None) == (None, "UNRESOLVABLE")
        # Bare-word prefix: a longer word that begins with the prefix still
        # matches (the colon is absent, so the boundary is not enforced).
        assert resolve_workspace_shadow("reviewing:ledger", None, None, None) == (
            None,
            "noncommit",
        )
        assert resolve_workspace_shadow("triage-2:1", None, None, None) == (None, "noncommit")
        assert resolve_workspace_shadow("analysis-x", None, None, None) == (None, "noncommit")
        assert resolve_workspace_shadow("design-2", None, None, None) == (None, "noncommit")

    def test_noncommit_fires_when_no_catalog_prefix_matches(self):
        # Boundary actually pinned: a kind that matches the noncommit
        # list but no catalog prefix resolves via the noncommit arm, and
        # a kind that matches the catalog resolves via prefix-fallback
        # and never reaches the noncommit arm. (No kind today is both a
        # catalog prefix and a noncommit prefix, so the relative order
        # of workspace.py's prefix scan vs the noncommit check is an
        # implementation detail this test does not exercise — it pins
        # the arm boundary, not the line order.)
        assert resolve_workspace_shadow("research:knemon", None, None, None) == (
            None,
            "noncommit",
        )
        assert resolve_workspace_shadow("mnemos:ledger-sync", None, None, None) == (
            "mnemos",
            "prefix-fallback",
        )


# --- UNRESOLVABLE and None-tolerance ------------------------------------------


class TestUnresolvable:
    def test_all_none_arguments(self):
        assert resolve_workspace_shadow(None, None, None, None) == (None, "UNRESOLVABLE")

    def test_kind_none_is_treated_as_empty(self):
        assert resolve_workspace_shadow(None, "repo: x", None, None) == (None, "repo-hint")
        assert resolve_workspace_shadow(None, None, None, "mnemos") == ("mnemos", "project")
        assert resolve_workspace_shadow(None, None, "ws", None) == ("ws", "explicit")

    def test_unresolvable_is_the_last_resort(self):
        assert resolve_workspace_shadow("build:graeae-hive", "please fix it", None, None) == (
            None,
            "UNRESOLVABLE",
        )
        assert resolve_workspace_shadow("", None, None, None) == (None, "UNRESOLVABLE")

    def test_kind_empty_string_is_not_a_prefix_match(self):
        assert resolve_workspace_shadow("", "no repo here", None, None) == (
            None,
            "UNRESOLVABLE",
        )


# --- pinned defect -------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Pinned defect D1: a colon-less variant of a specific ncz-os- "
        "workspace entry (e.g. 'ncz-os-zeroclaw' without the trailing ':') "
        "does NOT match the 16-char 'ncz-os-zeroclaw:' entry, so the "
        "longest-first scan hands it to the generic 'ncz-os-' arm and it "
        "resolves to 'ncz-installer' instead of 'zeroclaw' (or 'openclaw'). "
        "The catalog gives no signal that the colon is load-bearing for the "
        "three ncz-os- entries only. The assertion below is the EXPECTED "
        "(fixed) behaviour: a colon-less variant of a specific entry falls "
        "back to the SAME workspace as the colon-full one. It fails today; "
        "a future fix that unifies the rule flips this xfail into a visible "
        "failure that is meant to be seen and the test promoted."
    ),
)
def test_d1_colonless_ncz_os_specific_falls_back_to_same_workspace():
    # Both colon-less variants must land on their specific workspaces under
    # the consistent rule; today both land on 'ncz-installer' via 'ncz-os-'.
    assert resolve_workspace_shadow("ncz-os-zeroclaw", None, None, None) == (
        "zeroclaw",
        "prefix-fallback",
    )
    assert resolve_workspace_shadow("ncz-os-openclaw", None, None, None) == (
        "openclaw",
        "prefix-fallback",
    )
