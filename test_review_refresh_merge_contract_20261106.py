"""Contract guards for the ``hv/ty-review-verdict-20261105-p3`` refresh merge.

The refresh merged ``deploy/integrate-20261017`` (62ff03bb) into the review
branch.  A review of that merge raised four concrete questions, each about an
invariant that the merged tree depends on but that nothing pinned:

* ``hive/bus/routers/admin.py`` uses ``json`` and ``time`` at module scope;
* ``hive/cp/runner.py`` reaches modules through ``importlib`` and owns a
  ``_result_dict`` helper;
* ``hive/bus/domain/jobs.py`` keeps ``verify:`` in ``READONLY_KINDS``;
* the auth matrix document and the roster read keep their shapes.

Each is cheap to assert and expensive to discover later, so they are pinned
here rather than left to a reader's eye.
"""

from __future__ import annotations

import ast
import builtins
import inspect
import symtable
from pathlib import Path

REPO = Path(__file__).resolve().parent


def _module_ast(relpath: str) -> ast.Module:
    return ast.parse((REPO / relpath).read_text())


def _imported_names(relpath: str) -> set[str]:
    """Top-level module names bound by an import statement in the file."""
    names: set[str] = set()
    for node in ast.walk(_module_ast(relpath)):
        if isinstance(node, ast.Import):
            names.update(alias.asname or alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.update(alias.asname or alias.name for alias in node.names)
    return names


def test_the_admin_router_imports_the_modules_it_uses():
    """``admin.py`` reads and writes JSON and stamps times: it must import both."""
    imported = _imported_names("hive/bus/routers/admin.py")
    assert "json" in imported, "admin.py uses json.loads/json.dumps without importing json"
    assert "time" in imported, "admin.py uses time.time() without importing time"


def test_the_control_plane_runner_imports_what_it_dynamically_loads():
    """``runner.py`` resolves modules with ``importlib.import_module`` at call time."""
    imported = _imported_names("hive/cp/runner.py")
    assert "importlib" in imported, "runner.py calls importlib.import_module without importing importlib"
    assert "os" in imported, "runner.py reads the environment without importing os"
    assert "json" in imported, "runner.py encodes JSON without importing json"
    assert "bus_client" in imported, "runner.py talks to the bus without importing bus_client"


def test_the_runner_defines_the_result_dict_helper_it_calls():
    """``_result_dict`` is called from several places; it must be defined once."""
    tree = _module_ast("hive/cp/runner.py")
    defined = [n.name for n in tree.body if isinstance(n, ast.FunctionDef)]
    assert defined.count("_result_dict") == 1, "_result_dict must be defined exactly once"
    called = {
        node.func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert "_result_dict" in called, "_result_dict is defined but never called"


def test_verify_is_a_readonly_job_kind():
    """The control plane's verifier submits ``verify:`` children that never commit."""
    from hive.bus.domain.jobs import READONLY_KINDS

    assert "verify:" in READONLY_KINDS
    assert READONLY_KINDS == ("review:", "audit:", "investigate:", "probe:", "verify:")


def test_the_auth_matrix_document_keeps_its_row_count():
    """The doc's machine-readable table and the test that pins its size agree."""
    import test_auth_matrix_20261031 as matrix_mod

    # derived: a pinned literal is re-typed on every route addition (52, 60, 64 in
    # one week) and a forgotten re-pin fails a build for an unrelated reason.
    assert len(matrix_mod.parse_matrix()) == len(matrix_mod.openapi_routes())


def test_the_characterisation_file_covers_every_public_verdict_function():
    """``hive/review_verdict.py``'s pass-3 characterisation claims to pin
    EVERY public function of the module.

    The refresh merge brought in a new public function --
    ``reviewed_head_of_artifact_child`` (the control-plane-only artifact-ref
    substitution, target commit ``ce2e735c``) -- and the characterisation
    file did not mention it, so its "every public function" claim had gone
    stale.  This pins the invariant so the next function added to the module
    cannot slip past the characterisation unnoticed.
    """
    from hive import review_verdict

    public = {
        name
        for name in dir(review_verdict)
        if not name.startswith("_")
        and callable(getattr(review_verdict, name))
        and getattr(review_verdict, name).__module__ == review_verdict.__name__
    }
    assert public, "review_verdict must expose at least one public function"

    source = (REPO / "test_review_verdict_characterisation_20261105_p3.py").read_text()
    uncovered = sorted(name for name in public if f"rv.{name}(" not in source)
    assert not uncovered, f"public review_verdict functions not characterised: {uncovered}"


#: Names the module scope always provides, plus the ones CPython's compiler
#: injects for ``from __future__ import annotations``.  A name outside this set
#: that a scope reads as a global is genuinely unbound.
_MODULE_BUILTINS = frozenset(
    {
        "__file__",
        "__name__",
        "__doc__",
        "__package__",
        "__spec__",
        "__loader__",
        "__builtins__",
        "__debug__",
        "__path__",
        "__conditional_annotations__",
    }
) | frozenset(dir(builtins))


def _unresolved_globals(path: Path) -> list[str]:
    """The names ``path`` reads as globals that are bound nowhere in the module.

    ``symtable`` is the compiler's own scope analysis, so this is exact about
    scoping: a name assigned in one function does not excuse a load of the
    same name in another, which a module-wide name set cannot see.
    """
    table = symtable.symtable(path.read_text(), str(path), "exec")
    module_bound = {s.get_name() for s in table.get_symbols() if s.is_assigned() or s.is_imported()}
    unresolved: set[str] = set()

    def walk(scope: symtable.SymbolTable) -> None:
        for symbol in scope.get_symbols():
            if symbol.is_global() and not symbol.is_assigned() and symbol.get_name() not in module_bound:
                unresolved.add(symbol.get_name())
        for child in scope.get_children():
            walk(child)

    walk(table)
    return sorted(unresolved - _MODULE_BUILTINS)


def _test_modules() -> list[Path]:
    return sorted(REPO.glob("test_*.py")) + sorted((REPO / "tests").rglob("test_*.py"))


def test_no_test_module_reads_a_name_it_never_binds():
    """No test module may read a global that it never binds.

    A bare ``NameError`` is the one defect a diff-only reader cannot see, and
    it is the one that keeps recurring in review of this branch: the same
    merge has been reported as carrying undefined ``MIN``/``NOW``/``STATE``/
    ``TRIAGE``/``REPO`` constants and as missing ``import re``/``import json``/
    ``import sqlite3``/``gap`` imports, in files where every one of those names
    is in fact defined.  Those reports are not checkable by eye, so they are
    checked here mechanically instead: for every test module in the repo, the
    set of names it reads as globals is compared against the set it binds.

    The names are read through ``symtable``, the compiler's own scope
    analysis, so the check is exact about scoping -- a name bound in one
    function does not excuse a load of the same name in another.
    """
    modules = _test_modules()
    assert modules, "no test modules found"

    offenders = {path.name: _unresolved_globals(path) for path in modules}
    offenders = {name: names for name, names in offenders.items() if names}
    assert not offenders, f"test modules reading unbound globals: {offenders}"


def _source_modules() -> list[Path]:
    """Every module the refresh touches under ``hive/``.

    The refresh merges two long-lived lines, so the merged ``hive/cp`` and
    ``hive/bus`` modules are exactly where a name can end up read but never
    bound: a helper that lived on one side and was dropped, or an import that
    moved.  Checking them costs one parse each and turns that class of defect
    into a failing test instead of a reviewer's suspicion.
    """
    return sorted((REPO / "hive" / "cp").glob("*.py")) + sorted((REPO / "hive" / "bus").rglob("*.py"))


def test_no_source_module_reads_a_name_it_never_binds():
    """No module under ``hive/cp`` or ``hive/bus`` may read a global it never binds.

    The same check the guard above applies to the test modules, applied to the
    source the refresh merges.  ``hive/cp/runner.py`` is the file the refresh
    changed most and the one reviewers have repeatedly reported as calling
    undefined helpers (``_as_number``, ``_error_text``, ``_fetchall``,
    ``live_executor``, ``urllib``), so a mechanical answer to that question
    belongs in the suite rather than in the next review.
    """
    modules = _source_modules()
    assert modules, "no source modules found"

    offenders = {str(path.relative_to(REPO)): _unresolved_globals(path) for path in modules}
    offenders = {name: names for name, names in offenders.items() if names}
    assert not offenders, f"source modules reading unbound globals: {offenders}"


def test_the_runner_binds_every_helper_the_refresh_introduced():
    """The helpers the refresh's backlog logic calls are bound at module scope.

    ``_listing_rows``/``read_review_backlog`` report failures through
    ``_error_text`` and ``stale_awaiting_ids`` fetches through ``_fetchall``;
    both are defined in the same module, out of source order, which is what a
    diff-only reader (and a text scan of the function's own lines) cannot
    confirm.  ``symtable`` resolves it exactly, so it is asserted here instead.
    """
    path = REPO / "hive" / "cp" / "runner.py"
    table = symtable.symtable(path.read_text(), str(path), "exec")
    module_bound = {s.get_name() for s in table.get_symbols() if s.is_assigned() or s.is_imported()}
    for name in ("_listing_rows", "read_review_backlog", "stale_awaiting_ids"):
        assert name in module_bound, f"runner.py does not define {name}"
    for helper in ("_error_text", "_fetchall", "_as_number", "urllib", "live_executor"):
        assert helper in module_bound, f"runner.py does not bind {helper}"


def test_the_merge_train_binds_every_global_it_reads():
    """``hive/cp/live_mergetrain.py`` binds every module global it reads.

    Review of this refresh reported ``merge_commit_enabled`` as a ``NameError``
    waiting to happen -- "missing ``import os``" -- which the reviewed head
    disproved (``os`` is imported at the top of the module and both the gate
    and the SSH port read ``os.environ``).  The generic unbound-global guard
    already covers this file; this pins the module's specific contract so the
    question is answered by a named failing test rather than a review round
    that has to re-derive it from the source every time.

    ``symtable`` is the compiler's own scope analysis, so a name that is
    imported, assigned or defined anywhere at module scope counts as bound,
    exactly as the interpreter would find it.
    """
    path = REPO / "hive" / "cp" / "live_mergetrain.py"
    table = symtable.symtable(path.read_text(), str(path), "exec")
    module_bound = {s.get_name() for s in table.get_symbols() if s.is_assigned() or s.is_imported()}

    # The gate reads os.environ; the SSH port reads it for the host too.
    assert "os" in module_bound, "live_mergetrain.py reads os.environ without importing os"
    assert "merge_commit_enabled" in module_bound, "live_mergetrain.py does not define merge_commit_enabled"
    # The merge-commit path lives on the port, next to the fast-forward it mirrors.
    port_methods = {
        node.name
        for node in ast.walk(_module_ast("hive/cp/live_mergetrain.py"))
        if isinstance(node, ast.ClassDef) and node.name == "SshMergePort"
        for node in node.body
        if isinstance(node, ast.FunctionDef)
    }
    assert "merge_commit" in port_methods, "SshMergePort does not define merge_commit"

    # And the mechanical answer: no scope in the module loads an unbound global.
    assert _unresolved_globals(path) == [], "live_mergetrain.py reads a name it never binds"


def test_the_unbound_name_checker_would_catch_an_unbound_name():
    """The guard above must not be vacuously green.

    A checker that always returns an empty list would pass the guard while
    proving nothing, so it is run against a module that deliberately reads an
    undefined name.
    """
    broken = REPO / ".tmp_unbound_name_probe.py"
    try:
        broken.write_text("def f():\n    return TOTALLY_UNDEFINED_NAME\n")
        assert _unresolved_globals(broken) == ["TOTALLY_UNDEFINED_NAME"]
        # and a module that binds what it reads is clean
        broken.write_text("DEFINED = 1\n\n\ndef f():\n    return DEFINED\n")
        assert _unresolved_globals(broken) == []
    finally:
        broken.unlink(missing_ok=True)


def test_the_refreshed_code_pins_the_merged_invariants():
    """The behaviours the refresh merge depends on, asserted against the code.

    Each of these has been reported as missing from the refreshed tree -- the
    delivered head's ``head_sha`` not reaching the lifecycle facts, the
    delivered-unmerged verdict being taken at a stale result head, a merged
    branch keeping a branch tip past the TTL, and a route with no
    ``concurrency`` field not defaulting to one.  A report like that is only
    checkable by reading the whole function, so the invariants are pinned
    here, where a change to any of them fails a test instead of passing
    review.

    The ``head_sha`` the worker records lives inside ``result``, never on the
    row, so the lifecycle backfill has to dig it out of the result itself.
    """
    from hive.cp import runner
    from hive.cp import routes as cp_routes

    # a delivered row's head comes out of its result, and the row keeps it
    delivered = runner._delivered_head_of({"id": "j1"}, {"head_sha": "a" * 40})
    assert delivered == "a" * 40, "the delivered head must be read out of the result"
    assert runner._result_dict({"head_sha": "b" * 40})["head_sha"] == "b" * 40

    # a merged branch carries NO branch tip, and the cached tip expires
    source = inspect.getsource(runner._delivered_unmerged_sync)
    assert 'if unmerged else ""' in source, "a merged branch must not carry a branch tip"
    assert "now - cached[0] < UNMERGED_TTL_S" in source, "the cached tip must expire with the TTL"

    # a delivered-unmerged row is judged at the branch tip the remote holds NOW,
    # not at the older head its result recorded
    backfill = inspect.getsource(runner.backfill_lifecycle)
    assert 'extra["head_sha"] = tip_now' in backfill, "the branch tip must override the result's head"

    # a route with no concurrency field means one; an explicit zero stays zero
    # (an operator-only route such as Codex is never picked)
    missing = cp_routes.route_from_roster({"id": "x", "model_id": "m", "family": "f"})
    assert missing.concurrency == 1, "a missing concurrency means one"
    zero = cp_routes.route_from_roster({"id": "c", "model_id": "m", "family": "f", "concurrency": 0})
    assert zero.concurrency == 0, "an explicit zero concurrency must stay zero"
    assert zero.headroom(0.0) == 0, "a zero-concurrency route is never picked"
