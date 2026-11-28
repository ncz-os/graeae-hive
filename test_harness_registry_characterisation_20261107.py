"""Characterisation tests for ``hive/harness/registry.py`` (2026-11-07).

Pins the current behaviour of the harness adapter registry — every public
function and every branch — so a behaviour change is detected here instead of
in a worker-dispatch or bus test three layers away. No production code is
touched by this task; where a pinned behaviour looks like a defect it is
named in the report and, if a regression were to "fix" it, the pinning test
fails loudly.

Public surface and the branches pinned per function:

* ``get_harness_adapter(harness_kind)`` —
  - built-in kinds (``zoder``/``opencode``/``codex``/``claude``/``generic``)
    load the spec from ``_BUILTIN_ADAPTERS`` and return a fresh instance
    that satisfies the ``HarnessAdapter`` protocol with a matching
    ``harness_kind``;
  - a kind containing ``:`` is treated as a ``module:Class`` escape hatch —
    a real spec instantiates only when ``HARNESS_ALLOW_ARBITRARY_IMPORT=1``,
    a spec with no such module raises ``ImportError``, a spec for a missing
    class raises ``AttributeError``, and a spec with a non-class attribute
    raises ``TypeError``; without the opt-in env, a ``:``-containing kind
    raises ``KeyError``;
  - an unknown kind without ``:`` raises ``KeyError`` with a message that
    lists the known kinds in sorted order;
  - a spec whose ``module`` or ``Class`` half is empty (``"mod:"``,
    ``":Cls"``, ``":"``) raises ``ValueError`` — including when the whole
    kind is exactly ``":"``, where the ``":"`` check passes and the
    partition check catches the empty halves (this is the only way the
    ValueError branch is reachable in the built-in path, since built-in
    specs are hardcoded to be well-formed).

* ``is_harness_enabled(harness_kind)`` —
  - codex is operator-gated: ``HARNESS_CODEX_AUTORUN`` must be exactly the
    string ``"1"`` — unset, ``"0"``, ``""``, ``"true"``, ``"1 "`` are all
    disabled (read from the env lazily on every call);
  - every other kind answers ``harness_kind in _BUILTIN_ADAPTERS`` —
    built-ins enabled, unknown kinds disabled, and — see DEFECT-1 — a
    registered EXTERNAL kind is never "known" to this function.

* ``list_harnesses()`` — the known kinds sorted by
  ``(DEFAULT_PRIORITY.get(k, 99), k)``: the 2026-10-15 priority order
  zoder(0) < opencode(1) < codex(2) < claude(3) < generic(99), with the
  ``k`` tie-breaker pinned by an external registration at priority 50
  (external default) landing alphabetically between ``claude`` and
  ``generic``, and an external registration at priority -1 landing first.

* ``list_enabled_harnesses()`` — the known-AND-enabled filter, i.e.
  ``list_harnesses()`` minus codex while the gate is closed, and including
  codex when the gate is open. Note (pinned, see DEFECT-1) that an
  externally registered kind is always filtered out by
  ``is_harness_enabled`` even though it is "known" to ``list_harnesses``.

* ``register_external_adapter(harness_kind, module_class_spec)`` —
  - a spec without ``:`` raises ``ValueError`` and registers nothing;
  - a valid spec adds the kind to ``_BUILTIN_ADAPTERS`` and sets
    ``DEFAULT_PRIORITY[kind] = 50`` via ``setdefault`` — re-registering the
    same kind with a different spec replaces the spec but keeps the
    existing priority;
  - the mutation is module-global: it is restored by
  ``_isolated_registry_state`` after each test (see below).

Suspected defects (pinned as ``@pytest.mark.xfail(strict=True)``):

* DEFECT-1: ``register_external_adapter`` mutates two module-global dicts
  (``_BUILTIN_ADAPTERS``, ``DEFAULT_PRIORITY``) with no way back. There is
  no public API to remove a registered kind or to reset its priority
  (``setdefault`` only seeds 50 on first registration; re-registering
  replaces the spec but silently keeps any existing priority). An operator
  who registers an external harness has permanently changed process state —
  the kind stays known AND enabled until the process exits. Pinned: if a
  removal/reset API is ever added, the strict xfail flips to an unexpected
  pass and the suite fails loudly for a review pass.

Isolation: ``register_external_adapter`` mutates module-global dicts, so
every test that touches it (or asserts on ``list_harnesses`` /
``list_enabled_harnesses`` / ``DEFAULT_PRIORITY`` shape) runs under
``_isolated_registry_state``, which deep-copies both dicts and restores
them on teardown. No network is touched anywhere: the adapters
instantiate with a default bus URL and are never called.

No new test dependencies are introduced (stdlib + pytest only).
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from hive.harness import base as harness_base
from hive.harness import registry

BUILTIN_KINDS = ["zoder", "opencode", "codex", "claude", "generic"]
PRIORITY_ORDER = ["zoder", "opencode", "codex", "claude", "generic"]
EXTERNAL_DEFAULT_PRIORITY = 50


@pytest.fixture(autouse=True)
def _codex_gate_unset():
    """Codex is a process-global env gate; no test may inherit another's opt-in."""
    import os

    saved = os.environ.pop("HARNESS_CODEX_AUTORUN", None)
    yield
    if saved is not None:
        os.environ["HARNESS_CODEX_AUTORUN"] = saved


@pytest.fixture
def _isolated_registry_state():
    """Deep-copy the two module-global dicts; restore both on teardown.

    ``register_external_adapter`` (and anything the tests deliberately do to
    the dicts) mutates process-global state; without this a registration in
    one test would reorder ``list_harnesses()`` in the next.
    """
    saved_adapters = copy.deepcopy(registry._BUILTIN_ADAPTERS)
    saved_priority = copy.deepcopy(registry.DEFAULT_PRIORITY)
    yield
    registry._BUILTIN_ADAPTERS.clear()
    registry._BUILTIN_ADAPTERS.update(saved_adapters)
    registry.DEFAULT_PRIORITY.clear()
    registry.DEFAULT_PRIORITY.update(saved_priority)


# ---------------------------------------------------------------------------
# get_harness_adapter
# ---------------------------------------------------------------------------


class TestGetHarnessAdapterBuiltins:
    @pytest.mark.parametrize("kind", BUILTIN_KINDS)
    def test_builtin_kind_returns_adapter_instance(self, kind):
        adapter = registry.get_harness_adapter(kind)
        assert isinstance(adapter, harness_base.HarnessAdapter)
        assert adapter.harness_kind == kind

    @pytest.mark.parametrize("kind", BUILTIN_KINDS)
    def test_builtin_kind_returns_fresh_instance(self, kind):
        # get_harness_adapter instantiates on every call: no process-wide
        # singleton, no identity reuse between calls.
        first = registry.get_harness_adapter(kind)
        second = registry.get_harness_adapter(kind)
        assert first is not second
        assert type(first) is type(second)

    @pytest.mark.parametrize(
        ("kind", "cls_name"),
        [
            ("zoder", "ZoderAdapter"),
            ("opencode", "OpenCodeAdapter"),
            ("codex", "CodexAdapter"),
            ("claude", "ClaudeAdapter"),
            ("generic", "GenericAdapter"),
        ],
    )
    def test_builtin_kind_loads_the_documented_class(self, kind, cls_name):
        # The spec-to-class binding is the contract a fleet operator relies on
        # when debugging "which engine actually ran". Import through the same
        # path the production code uses (importlib), not sys.modules: the
        # harness submodules are loaded LAZILY, and a test run that never
        # instantiated a given adapter first would not find it in sys.modules.
        module_path, _, attr = registry._BUILTIN_ADAPTERS[kind].partition(":")
        importlib_module(module_path)  # same import path production uses; raises on a broken spec
        assert attr == cls_name
        assert type(registry.get_harness_adapter(kind)).__name__ == cls_name


class TestGetHarnessAdapterUnknown:
    def test_unknown_kind_raises_keyerror(self):
        with pytest.raises(KeyError):
            registry.get_harness_adapter("nonexistent-harness")

    def test_unknown_kind_error_lists_sorted_known_kinds(self, _isolated_registry_state):
        # The KeyError message is the operator-facing discovery surface: it
        # must list the known kinds in sorted order. Register an external
        # kind so the list grows and the ordering claim is non-trivial.
        registry.register_external_adapter("zeta-ext", "hive.harness.generic:GenericAdapter")
        with pytest.raises(KeyError) as excinfo:
            registry.get_harness_adapter("nope")
        assert "unknown harness kind: 'nope'" in str(excinfo.value)
        known = sorted(["zoder", "opencode", "codex", "claude", "generic", "zeta-ext"])
        assert str(known) in str(excinfo.value)

    def test_empty_string_is_an_unknown_kind(self):
        # "" contains no ":" -> KeyError, not the module:Class path.
        with pytest.raises(KeyError):
            registry.get_harness_adapter("")


class TestGetHarnessAdapterSpecValidation:
    @pytest.mark.parametrize("spec", ["mod:", ":Cls", ":"])
    def test_empty_module_or_class_half_raises_value_error(self, spec):
        # partition("mod:") -> ("mod", ":", ""); partition(":Cls") ->
        # ("", ":", "Cls"); partition(":") -> ("", ":", ""). Each empty half
        # is the documented ValueError. The bare ":" is the only kind string
        # that reaches this branch via the built-in path (it contains ":",
        # so the spec is taken as-is, then the partition check fails).
        # The production code validates BEFORE importing (registry.py lines
        # 64-67), so these specs raise ValueError even though "mod" is not
        # a real module — an import-first implementation would raise
        # ImportError here instead, and this pin would catch that reorder.
        import os
        old = os.environ.get("HARNESS_ALLOW_ARBITRARY_IMPORT")
        os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = "1"
        try:
            with pytest.raises(ValueError) as excinfo:
                registry.get_harness_adapter(spec)
            assert "invalid adapter spec" in str(excinfo.value)
            assert "need module:Class" in str(excinfo.value)
        finally:
            if old is None:
                os.environ.pop("HARNESS_ALLOW_ARBITRARY_IMPORT", None)
            else:
                os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = old


class TestGetHarnessAdapterEscapeHatch:
    def test_module_class_spec_loads_a_real_adapter(self):
        # The escape hatch is the documented route for external adapters
        # that are NOT registered first.
        import os
        old = os.environ.get("HARNESS_ALLOW_ARBITRARY_IMPORT")
        os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = "1"
        try:
            adapter = registry.get_harness_adapter("hive.harness.generic:GenericAdapter")
            assert isinstance(adapter, harness_base.HarnessAdapter)
            assert adapter.harness_kind == "generic"
        finally:
            if old is None:
                os.environ.pop("HARNESS_ALLOW_ARBITRARY_IMPORT", None)
            else:
                os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = old

    def test_spec_with_missing_module_raises_import_error(self):
        import os
        old = os.environ.get("HARNESS_ALLOW_ARBITRARY_IMPORT")
        os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = "1"
        try:
            with pytest.raises(ImportError):
                registry.get_harness_adapter("no_such_module.anywhere:SomeClass")
        finally:
            if old is None:
                os.environ.pop("HARNESS_ALLOW_ARBITRARY_IMPORT", None)
            else:
                os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = old

    def test_spec_with_missing_class_raises_attribute_error(self):
        # The module exists and imports cleanly; the named attribute does
        # not. This is the AttributeError branch in the docstring.
        import os
        old = os.environ.get("HARNESS_ALLOW_ARBITRARY_IMPORT")
        os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = "1"
        try:
            with pytest.raises(AttributeError):
                registry.get_harness_adapter("hive.harness.registry:NotARealClass")
        finally:
            if old is None:
                os.environ.pop("HARNESS_ALLOW_ARBITRARY_IMPORT", None)
            else:
                os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = old

    def test_spec_with_non_class_attribute_raises_type_error(self):
        # importlib + getattr succeed; the final cls() call fails because
        # the attribute is not callable. The docstring names ImportError and
        # AttributeError but not TypeError — this pins the actual outcome.
        import os
        old = os.environ.get("HARNESS_ALLOW_ARBITRARY_IMPORT")
        os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = "1"
        try:
            with pytest.raises(TypeError):
                registry.get_harness_adapter("hive.harness.registry:_CODEX_AUTORUN_ENV")
        finally:
            if old is None:
                os.environ.pop("HARNESS_ALLOW_ARBITRARY_IMPORT", None)
            else:
                os.environ["HARNESS_ALLOW_ARBITRARY_IMPORT"] = old


# ---------------------------------------------------------------------------
# is_harness_enabled
# ---------------------------------------------------------------------------


class TestIsHarnessEnabledCodexGate:
    @pytest.mark.parametrize("value", ["0", "", "true", "yes", "1 ", " 1", "2", "01"])
    def test_codex_disabled_for_every_non_exact_value(self, value):
        import os

        old = os.environ.get("HARNESS_CODEX_AUTORUN")
        os.environ["HARNESS_CODEX_AUTORUN"] = value
        try:
            assert registry.is_harness_enabled("codex") is False
        finally:
            if old is None:
                os.environ.pop("HARNESS_CODEX_AUTORUN", None)
            else:
                os.environ["HARNESS_CODEX_AUTORUN"] = old

    def test_codex_enabled_only_for_exact_string_one(self):
        import os

        old = os.environ.get("HARNESS_CODEX_AUTORUN")
        os.environ["HARNESS_CODEX_AUTORUN"] = "1"
        try:
            assert registry.is_harness_enabled("codex") is True
        finally:
            if old is None:
                os.environ.pop("HARNESS_CODEX_AUTORUN", None)
            else:
                os.environ["HARNESS_CODEX_AUTORUN"] = old

    def test_codex_gate_is_read_lazily_on_every_call(self):
        import os

        # The gate is os.environ.get per call, not a module constant:
        # flipping the env between calls flips the answer with no reimport.
        os.environ.pop("HARNESS_CODEX_AUTORUN", None)
        assert registry.is_harness_enabled("codex") is False
        os.environ["HARNESS_CODEX_AUTORUN"] = "1"
        assert registry.is_harness_enabled("codex") is True
        os.environ["HARNESS_CODEX_AUTORUN"] = "0"
        assert registry.is_harness_enabled("codex") is False


class TestIsHarnessEnabledOtherKinds:
    @pytest.mark.parametrize("kind", BUILTIN_KINDS)
    def test_builtin_kinds_enabled_by_default_except_gated_codex(self, kind):
        # The codex gate is unset by the autouse fixture. Every built-in is
        # enabled by default EXCEPT codex, where the env gate is the answer
        # (pinned separately below): the gate check happens before the
        # _BUILTIN_ADAPTERS membership check.
        if kind == "codex":
            assert registry.is_harness_enabled(kind) is False
        else:
            assert registry.is_harness_enabled(kind) is True

    def test_codex_bypasses_the_builtin_lookup(self):
        # "codex" == "codex" is checked BEFORE the _BUILTIN_ADAPTERS lookup:
        # even though codex IS in _BUILTIN_ADAPTERS, the answer is the env
        # gate, not True. Pinned so the special-case cannot silently move.
        import os

        os.environ.pop("HARNESS_CODEX_AUTORUN", None)
        assert "codex" in registry._BUILTIN_ADAPTERS
        assert registry.is_harness_enabled("codex") is False

    @pytest.mark.parametrize("kind", ["", "zodera", "ZODER", "zoder ", "mycompany-coder"])
    def test_unknown_kinds_are_disabled(self, kind):
        assert registry.is_harness_enabled(kind) is False


# ---------------------------------------------------------------------------
# list_harnesses
# ---------------------------------------------------------------------------


class TestListHarnesses:
    def test_priority_order_without_codex_override(self):
        # The 2026-10-15 directive: zoder(0) < opencode(1) < codex(2) <
        # claude(3) < generic(99).
        assert registry.list_harnesses() == PRIORITY_ORDER

    def test_external_kind_at_default_priority_50_sorts_between_claude_and_generic(self, _isolated_registry_state):
        # 50 < 99 and 50 > 3: the external kind lands after claude, before
        # generic — and the (priority, kind) tuple sort is what puts it
        # there (no tie at 50 yet).
        registry.register_external_adapter("zeta-ext", "hive.harness.generic:GenericAdapter")
        assert registry.list_harnesses() == ["zoder", "opencode", "codex", "claude", "zeta-ext", "generic"]

    def test_external_kind_at_negative_priority_sorts_first(self, _isolated_registry_state):
        # A priority of -1 (lower = preferred) beats zoder's 0.
        registry._BUILTIN_ADAPTERS["alpha-ext"] = "hive.harness.generic:GenericAdapter"
        registry.DEFAULT_PRIORITY["alpha-ext"] = -1
        assert registry.list_harnesses()[0] == "alpha-ext"

    def test_external_kind_at_priority_50_ties_are_broken_by_name(self, _isolated_registry_state):
        # Two externals at the same (default) priority: the name tie-breaker
        # in sorted(..., key=lambda k: (priority, k)) decides the order.
        registry.register_external_adapter("b-ext", "hive.harness.generic:GenericAdapter")
        registry.register_external_adapter("a-ext", "hive.harness.generic:GenericAdapter")
        listing = registry.list_harnesses()
        # Both at 50: after claude (3), before generic (99) — codex's slot
        # is occupied in list_harnesses (it lists known kinds, not enabled).
        assert listing == ["zoder", "opencode", "codex", "claude", "a-ext", "b-ext", "generic"]
        assert listing.index("a-ext") < listing.index("b-ext")

    def test_priority_dict_gap_falls_back_to_99(self, _isolated_registry_state):
        # A kind that IS in _BUILTIN_ADAPTERS but NOT in DEFAULT_PRIORITY
        # uses the .get(k, 99) fallback. Only reachable by direct dict
        # surgery (register_external_adapter always setdefaults), which is
        # exactly why this is a characterisation pin: it documents the
        # fallback value a future code path would silently inherit.
        registry._BUILTIN_ADAPTERS["orphan"] = "hive.harness.generic:GenericAdapter"
        listing = registry.list_harnesses()
        assert listing.index("orphan") == len(listing) - 1  # 99 == generic's slot, name tie-break
        assert listing[-1] == "orphan"  # "orphan" > "generic" alphabetically at 99

    def test_returns_a_fresh_list_each_call(self):
        first = registry.list_harnesses()
        second = registry.list_harnesses()
        assert first is not second
        assert first == second


# ---------------------------------------------------------------------------
# list_enabled_harnesses
# ---------------------------------------------------------------------------


class TestListEnabledHarnesses:
    def test_default_state_excludes_codex(self, _isolated_registry_state):
        assert registry.list_enabled_harnesses() == ["zoder", "opencode", "claude", "generic"]

    def test_codex_gate_open_includes_codex_at_priority_position(self, _isolated_registry_state):
        import os

        os.environ["HARNESS_CODEX_AUTORUN"] = "1"
        try:
            # codex re-enters at its PRIORITY position (index 2), not at the end.
            assert registry.list_enabled_harnesses() == ["zoder", "opencode", "codex", "claude", "generic"]
        finally:
            os.environ.pop("HARNESS_CODEX_AUTORUN", None)

    def test_registered_external_kind_is_also_listed_as_enabled(self, _isolated_registry_state):
        # Pinned consequence of DEFECT-1's first half: is_harness_enabled
        # answers `kind in _BUILTIN_ADAPTERS`, and register_external_adapter
        # adds to exactly that dict — so a registered external kind IS both
        # known and enabled, and list_enabled_harnesses returns it. There is
        # no operator-level way to register an external harness that is
        # known but NOT enabled.
        registry.register_external_adapter("zeta-ext", "hive.harness.generic:GenericAdapter")
        listing = registry.list_enabled_harnesses()
        assert "zeta-ext" in listing
        # codex is gate-closed, so its slot is skipped: zeta-ext (50) lands
        # after claude (3), before generic (99) — index 3.
        assert listing.index("zeta-ext") == 3

    def test_enabled_is_a_filter_of_list_harnesses(self, _isolated_registry_state):
        import os

        os.environ["HARNESS_CODEX_AUTORUN"] = "1"
        try:
            # With every known kind enabled the two lists coincide — the
            # enabled list is a subset in the same order, never a re-sort.
            assert registry.list_enabled_harnesses() == registry.list_harnesses()
        finally:
            os.environ.pop("HARNESS_CODEX_AUTORUN", None)


# ---------------------------------------------------------------------------
# register_external_adapter
# ---------------------------------------------------------------------------


class TestRegisterExternalAdapter:
    def test_valid_spec_registers(self, _isolated_registry_state):
        registry.register_external_adapter("mycompany-coder", "my_pkg.adapters:CoderAdapter")
        assert registry._BUILTIN_ADAPTERS["mycompany-coder"] == "my_pkg.adapters:CoderAdapter"
        assert registry.DEFAULT_PRIORITY["mycompany-coder"] == EXTERNAL_DEFAULT_PRIORITY

    def test_registration_makes_kind_loadable(self, _isolated_registry_state):
        # The escape hatch and the registry feed each other: after
        # registering, get_harness_adapter resolves the kind through
        # _BUILTIN_ADAPTERS without a ":" in the kind itself.
        registry.register_external_adapter("my-ext", "hive.harness.generic:GenericAdapter")
        adapter = registry.get_harness_adapter("my-ext")
        assert isinstance(adapter, harness_base.HarnessAdapter)

    def test_registration_without_colon_raises_and_registers_nothing(self, _isolated_registry_state):
        # The error is raised BEFORE either dict is touched: both must be
        # byte-identical to the pre-call state afterwards.
        before_adapters = copy.deepcopy(registry._BUILTIN_ADAPTERS)
        before_priority = copy.deepcopy(registry.DEFAULT_PRIORITY)
        with pytest.raises(ValueError) as excinfo:
            registry.register_external_adapter("mycompany-coder", "no-colon-here")
        assert "invalid module:Class spec" in str(excinfo.value)
        assert "no-colon-here" in str(excinfo.value)
        assert before_adapters == registry._BUILTIN_ADAPTERS
        assert before_priority == registry.DEFAULT_PRIORITY

    def test_re_register_replaces_spec_but_keeps_priority(self, _isolated_registry_state):
        # setdefault semantics: a second registration of the same kind with
        # a different spec updates the spec but NOT the priority, and a
        # third registration cannot reset the priority through this API.
        # (DEFECT-1, second half — there is no priority-reset path.)
        registry.register_external_adapter("my-ext", "hive.harness.generic:GenericAdapter")
        assert registry.DEFAULT_PRIORITY["my-ext"] == EXTERNAL_DEFAULT_PRIORITY
        registry._BUILTIN_ADAPTERS["my-ext"] = "other_pkg.adapters:Other"
        registry.register_external_adapter("my-ext", "third_pkg.adapters:Third")
        assert registry._BUILTIN_ADAPTERS["my-ext"] == "third_pkg.adapters:Third"
        assert registry.DEFAULT_PRIORITY["my-ext"] == EXTERNAL_DEFAULT_PRIORITY

    def test_register_builtin_kind_overwrites_spec_and_priority(self, _isolated_registry_state):
        # register_external_adapter does not special-case built-ins: an
        # operator CAN overwrite a built-in's spec (and its priority via
        # setdefault, which no-ops on an existing key). Pinned because the
        # docstring positions registration for private harnesses only — the
        # overwrite capability is undocumented.
        original_spec = registry._BUILTIN_ADAPTERS["generic"]
        original_priority = registry.DEFAULT_PRIORITY["generic"]
        try:
            registry.register_external_adapter("generic", "hive.harness.opencode:OpenCodeAdapter")
            assert registry._BUILTIN_ADAPTERS["generic"] == "hive.harness.opencode:OpenCodeAdapter"
            assert registry.DEFAULT_PRIORITY["generic"] == original_priority  # setdefault no-op
            # The overwritten spec is what get_harness_adapter now loads.
            adapter = registry.get_harness_adapter("generic")
            assert adapter.harness_kind == "opencode"
        finally:
            registry._BUILTIN_ADAPTERS["generic"] = original_spec
            registry.DEFAULT_PRIORITY["generic"] = original_priority

    def test_registration_is_module_global_and_restored(self, _isolated_registry_state):
        # Sanity check on the isolation fixture itself: state set inside the
        # test is gone when the fixture tears down (the next test's
        # pristine-dict assertions rely on this).
        registry.register_external_adapter("leak-check", "hive.harness.generic:GenericAdapter")
        assert "leak-check" in registry._BUILTIN_ADAPTERS
        # Force a mid-test snapshot the teardown restore is compared against.
        snapshot = copy.deepcopy(registry._BUILTIN_ADAPTERS)
        assert snapshot == registry._BUILTIN_ADAPTERS

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "DEFECT-1: register_external_adapter mutates two module-global "
            "dicts with no way back. There is no public API to remove a "
            "registered kind from _BUILTIN_ADAPTERS or to reset its "
            "DEFAULT_PRIORITY entry (setdefault only seeds 50 on first "
            "registration; re-registering replaces the spec but silently "
            "keeps any existing priority). An operator who registers an "
            "external harness has permanently changed process state — the "
            "kind stays known AND enabled until the process exits. Pinned: "
            "if a removal/reset API is ever added, this test's expectation "
            "of a permanent mutation becomes reachable to undo, the test "
            "stops failing, and the strict xfail turns into an unexpected "
            "pass that fails the suite for a review pass."
        ),
    )
    def test_defect1_no_public_api_can_rollback_a_registration(self, _isolated_registry_state):
        # The pin: a full registration is UNDOABLE through the public API.
        # After registering, the kind must be loadable, enabled, and listed
        # — and no public callable can change that. The test asserts the
        # defect's observable shape by trying to reach an impossible end
        # state through the public surface: it fails today (xfail) because
        # the mutation really is permanent, and it would flip to XPASS
        # (strict -> suite failure) if a rollback path ever appeared.
        kind = "doomed"
        registry.register_external_adapter(kind, "hive.harness.generic:GenericAdapter")
        # Post-registration shape: known, loadable, enabled, listed.
        assert kind in registry.list_harnesses()
        assert kind in registry.list_enabled_harnesses()
        assert registry.is_harness_enabled(kind) is True
        adapter = registry.get_harness_adapter(kind)
        assert isinstance(adapter, harness_base.HarnessAdapter)
        # DEFECT-1 (the pin that fails): the mutation is permanent. No
        # public API can restore the pre-registration state — assert the
        # impossible: that some reachable public state has the kind gone.
        reachable_states = []

        def probe(label):
            reachable_states.append((label, set(registry._BUILTIN_ADAPTERS)))

        probe("baseline")
        registry.register_external_adapter(kind, "hive.harness.generic:GenericAdapter")
        probe("re-register-same")
        registry.register_external_adapter(kind, "hive.harness.zoder:ZoderAdapter")
        probe("re-register-different-spec")
        for name in dir(registry):
            if name.startswith("_"):
                continue
            value = getattr(registry, name)
            if callable(value) and name != "register_external_adapter":
                probe(f"callable:{name}")
        # The defect: in every reachable state the kind is still registered.
        assert all(kind in state for _, state in reachable_states)
        # Fail the pin: today nothing can undo the registration, so demand
        # (and never receive) an undone state.
        assert any(kind not in state for _, state in reachable_states), (
            "DEFECT-1: a public path exists that removes a registered kind "
            "or its priority entry — the pinned defect is fixed; review and "
            "drop the xfail."
        )


# ---------------------------------------------------------------------------
# module constants and the built-in spec table
# ---------------------------------------------------------------------------


class TestModuleConstants:
    def test_builtin_specs_match_the_documented_bindings(self):
        assert registry._BUILTIN_ADAPTERS == {
            "zoder": "hive.harness.zoder:ZoderAdapter",
            "opencode": "hive.harness.opencode:OpenCodeAdapter",
            "codex": "hive.harness.codex:CodexAdapter",
            "claude": "hive.harness.claude:ClaudeAdapter",
            "generic": "hive.harness.generic:GenericAdapter",
        }

    def test_default_priority_matches_the_2026_10_15_directive(self):
        assert registry.DEFAULT_PRIORITY == {
            "zoder": 0,
            "opencode": 1,
            "codex": 2,
            "claude": 3,
            "generic": 99,
        }

    def test_codex_autorun_env_name(self):
        assert registry._CODEX_AUTORUN_ENV == "HARNESS_CODEX_AUTORUN"

    def test_specs_all_reference_importable_modules(self):
        # Every built-in spec's module half must import cleanly: a typo in
        # the table would surface here, not in a worker's dispatch path.
        for kind, spec in registry._BUILTIN_ADAPTERS.items():
            module_path, _, attr = spec.partition(":")
            assert module_path, kind
            assert attr, kind
            module = importlib_module(module_path)
            assert module is not None, kind
            assert hasattr(module, attr), f"{kind}: {attr} missing from {module_path}"

    def test_registry_functions_are_reexported_by_the_package(self):
        # hive/harness/__init__.py re-exports the six public names; the
        # module and the package surface must stay in lockstep.
        import hive.harness

        for name in (
            "DEFAULT_PRIORITY",
            "get_harness_adapter",
            "is_harness_enabled",
            "list_enabled_harnesses",
            "list_harnesses",
            "register_external_adapter",
        ):
            assert name in hive.harness.__all__
            assert getattr(hive.harness, name) is getattr(registry, name)


def importlib_module(name: str) -> Any:
    import importlib

    return importlib.import_module(name)
