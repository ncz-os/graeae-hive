"""Characterisation tests for ``hive/persistence/base.py`` (2026-11-05).

``hive/persistence/base.py`` is the backend-neutral seam between the bus and
every storage backend: one ``Transaction`` Protocol and one
``HiveMindRepository`` ABC whose 77 abstract methods the bus calls. It has no
logic of its own beyond declarations, so what is worth pinning is the *shape*
those declarations promise -- and the fact that they stay in place:

* the abstract surface: exactly which methods a backend must implement, that
  each is abstract (not merely annotated), and that the ABC cannot be
  instantiated;
* each method's signature: the ``tx``-first convention, keyword-only vs
  positional parameters, which parameters carry defaults and what those
  defaults are, and the declared return type;
* the two non-abstract pieces of behaviour the module does own: the
  ``list_jobs_sql_reason`` class flag and its documented default/value rules,
  and the ``Row`` alias;
* the ``Transaction`` Protocol: which attributes make an object count under
  ``isinstance`` (``runtime_checkable``, so it is structural), and that all
  four members are required.

Nothing here touches a database, network or clock: every assertion is against
the module's own declarations plus in-memory fakes. The only I/O is two
deterministic source-text reads of repository files (the module's own file for
the import-graph pin, and the backend files for the KNOWN-DETECT structural
evidence) -- no DB, network, or wall-clock.

Companions: ``test_backend_contract.py`` (every backend implements the whole
ABC) and ``tests/persistence_contract/`` (behavioural conformance against a
real backend). This file is the *module's* own contract, independent of any
backend, so it must stay green even if a backend is added or removed.

KNOWN-DETECT pins: ``OracleHiveRepository`` and ``Db2HiveRepository`` must
report ``list_jobs_sql_reason is False`` (both inherit from
``SqliteHiveRepository``, whose flag is ``True``) -- see
``test_oracle_and_db2_do_not_claim_a_sql_reason_filter``. That test lives here
because the rule it checks is stated in ``base.py``'s own attribute comment
(which backend may claim the flag), even though the offending code is in the
two backend modules.
"""

from __future__ import annotations

import ast
import inspect
import re
import typing
from pathlib import Path

import pytest

from hive.persistence import base as base_module
from hive.persistence.base import HiveMindRepository, Row, Transaction

MODULE_PATH = Path(base_module.__file__)

# ``tx`` is the first positional argument of every storage method -- the
# MNEMOS/EPIMONE convention the module docstring is written around. The three
# lifecycle methods are the documented exception.
LIFECYCLE = {"init", "close", "connection"}

#: Every abstract member of ``HiveMindRepository`` as of 2026-11-05, sorted.
#: Adding, renaming or un-abstracting a method changes this set and fails the
#: pin below -- deliberately, because every backend has to implement all of
#: them (see ``test_backend_contract.py``).
EXPECTED_ABSTRACT = frozenset(
    {
        "plan_lane_agents", "plan_lane_claims", "plan_lane_lock", "plan_lane_preference", "plan_lane_read", "plan_lane_save",
        "purge_expired_cache", "purge_messages_before", "set_schedule_enabled",
        "active_agent_models", "active_orchestrator_urn", "agent_claim_context", "agent_kind_runtimes",
        "agent_spend_add", "archive_and_requeue_job", "cache_lookup", "cache_record_hit",
        "cache_stats", "cache_store", "cancel_jobs", "capacity_fold_usage",
        "capacity_state_load", "capacity_state_save", "claim_job", "claim_next_job",
        "close", "completed_job_ids", "connection", "cost_stats_rows",
        "create_schedule", "dedup_agent_instance", "dependencies_satisfied", "emit_event",
        "find_active_dedup_job", "get_job", "heartbeat_agent", "init",
        "insert_job_audit", "job_claim_context", "job_release_context", "job_retry_context",
        "job_stats_context", "job_update_context", "jobs_exist", "jobs_with_unsatisfied_deps",
        "list_agents", "list_job_result_history", "list_jobs", "list_messages",
        "list_schedules", "mark_agent_offline", "mark_agents_stale", "mark_schedule_fired",
        "patch_job_result_cas", "patch_job_status", "pool_occupancy", "post_message",
        "purge_events_before", "purge_offline_agents", "queued_candidates", "register_agent",
        "release_unstarted_jobs_for_agent", "requeue_orphan_job", "require_agent",
        "select_clock_skew_agent_urns", "select_dead_agent_urns", "select_due_schedules", "select_orphan_claim_candidates",
        "select_stale_agent_urns", "select_stale_queued_job_ids",
        "select_sweepable_terminal_job_ids", "select_sweepable_test_job_ids", "submit_job",
        "tail_events", "upsert_worker_kind_stats", "usage_ledger_insert", "worker_stats_rows",
    }
)


# ── fixtures + helpers ────────────────────────────────────────────────────────


def _abstract_methods() -> dict[str, typing.Any]:
    """The ABC's own abstract members, name -> function."""
    return {
        name: value
        for name, value in vars(HiveMindRepository).items()
        if getattr(value, "__isabstractmethod__", False)
    }


def _signature(name: str) -> inspect.Signature:
    return inspect.signature(vars(HiveMindRepository)[name])


def _concrete_dummy(**overrides) -> type:
    """Build a minimal concrete ``HiveMindRepository`` subclass.

    Every abstract method gets a stub, so the only thing under test is the
    class-level behaviour (the flag, inheritance) and not any backend.
    """

    def _make_stub(name: str):
        async def _stub(self, *args, **kwargs):
            return None

        _stub.__name__ = name
        return _stub

    body: dict[str, typing.Any] = {name: _make_stub(name) for name in _abstract_methods()}
    body.update(overrides)
    return type("_ConcreteDummy", (HiveMindRepository,), body)


@pytest.fixture
def concrete() -> type:
    return _concrete_dummy()


# ── the module's public surface ──────────────────────────────────────────────


def test_module_exports_the_three_documented_names():
    for name in ("HiveMindRepository", "Transaction", "Row"):
        assert hasattr(base_module, name), f"module must expose {name}"


def test_row_is_an_alias_for_a_tuple_of_any():
    assert Row == tuple[typing.Any, ...]
    # The alias is rebuilt at import, so pin its origin rather than identity.
    assert typing.get_origin(Row) is tuple
    assert typing.get_args(Row) == (typing.Any, Ellipsis)


def test_row_instantiates_as_an_ordinary_tuple():
    # ``Row`` is only a type alias: it adds no runtime wrapper, so a row read
    # from a backend is a plain tuple and remains comparable/immutable.
    row: Row = (1, "queued", None)
    assert isinstance(row, tuple)
    assert row[1] == "queued"


def test_module_imports_no_concrete_backend():
    """``base`` sits at the bottom of the dependency graph.

    Checked by AST rather than by import order, so the assertion is about
    what the file *declares* it needs. The module must not import any backend
    (that would invert the dependency: backends import ``base``, not the
    reverse) and must not import anything else from ``hive``. The allowlist of
    permitted top-level modules is deliberately the exact current set: a new
    stdlib import is a change to be reviewed, so it fails here first.
    """
    source = MODULE_PATH.read_text()
    tree = ast.parse(source)
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            imported.append(node.module or "")
        elif isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
    hive_imports = [name for name in imported if name == "hive" or name.startswith("hive.")]
    assert hive_imports == [], f"base.py imported from hive: {hive_imports}"
    # Every import it does make is stdlib.
    assert imported, "expected the module to have imports at all"
    for name in imported:
        assert name.split(".")[0] in {"abc", "collections", "contextlib", "typing", "__future__"}, name


# ── the ABC: what a backend must implement ───────────────────────────────────


def test_repository_is_an_abc():
    import abc

    assert isinstance(HiveMindRepository, abc.ABCMeta)


def test_abstract_method_set_is_exactly_the_pinned_surface():
    """The abstract surface is pinned: adding a method is a breaking change.

    Every backend must implement each of these, so a name appearing here
    without an implementation elsewhere breaks a backend. Pinning the exact
    set makes that show up as a failure here pointing at the delta.
    """
    assert set(_abstract_methods()) == EXPECTED_ABSTRACT


def test_abstract_method_count_is_77():
    # 2026-11-09: select_clock_skew_agent_urns joins the reaper contract
    assert len(_abstract_methods()) == 77


def test_the_abc_cannot_be_instantiated():
    with pytest.raises(TypeError) as excinfo:
        HiveMindRepository()
    message = str(excinfo.value)
    assert "Can't instantiate abstract class HiveMindRepository" in message
    assert "abstract method" in message


def test_the_instantiation_error_names_every_unimplemented_method_in_order():
    """The error is the operator's checklist: all 77 names, sorted.

    A backend author reading this TypeError gets the complete list of what is
    missing, alphabetically, so the message is stable and diffable rather than
    following class-body order.
    """
    with pytest.raises(TypeError) as excinfo:
        HiveMindRepository()
    named = re.findall(r"'([a-z_0-9]+)'", str(excinfo.value))
    assert len(named) == 77
    assert named == sorted(named)
    assert set(named) == EXPECTED_ABSTRACT


def test_a_subclass_missing_one_method_is_still_abstract():
    body = {name: (lambda self, *a, **k: None) for name in _abstract_methods() if name != "emit_event"}
    partial = type("_Partial", (HiveMindRepository,), body)
    assert inspect.isabstract(partial)
    with pytest.raises(TypeError, match="emit_event"):
        partial()


def test_a_subclass_missing_no_methods_is_concrete(concrete):
    assert not inspect.isabstract(concrete)
    assert isinstance(concrete(), HiveMindRepository)


def test_stored_procedure_style_methods_are_all_present():
    """Spot-pin the methods the bus routes call, so a rename is caught.

    These are the names whose removal would break a caller; the full set is
    pinned above, this is the readable cross-check against the module doc.
    """
    for name in (
        "init", "close", "connection",
        "emit_event", "tail_events",
        "submit_job", "claim_next_job", "patch_job_status", "get_job", "list_jobs",
        "patch_job_result_cas", "archive_and_requeue_job", "list_job_result_history",
        "register_agent", "heartbeat_agent", "require_agent", "list_agents",
        "worker_stats_rows", "cache_stats", "cost_stats_rows",
        "post_message", "list_messages",
        "create_schedule", "list_schedules",
        "capacity_state_load", "capacity_state_save", "capacity_fold_usage",
    ):
        assert name in _abstract_methods(), f"{name} must be abstract on the ABC"


# ── the signature convention: tx first, keyword-only flags ───────────────────


def test_every_storage_method_takes_tx_as_the_first_argument():
    """The whole point of the ABC: storage methods take the caller's ``tx``.

    ``self`` then ``tx``: the transaction is always the first *passed*
    argument, before any keyword-only flag.
    """
    offenders = []
    for name in _abstract_methods():
        if name in LIFECYCLE:
            continue
        params = list(_signature(name).parameters.values())
        if [p.name for p in params[:2]] != ["self", "tx"]:
            offenders.append(name)
    assert offenders == [], f"methods not taking tx first: {offenders}"


def test_tx_is_never_keyword_only():
    """Callers pass the handle positionally so every call site reads the same."""
    offenders = []
    for name in _abstract_methods():
        if name in LIFECYCLE:
            continue
        tx = _signature(name).parameters["tx"]
        if tx.kind is not inspect.Parameter.POSITIONAL_OR_KEYWORD:
            offenders.append(name)
    assert offenders == [], f"tx not positional: {offenders}"


def test_every_storage_method_annotates_tx_as_a_transaction():
    """Compared as the resolved type, not just the literal string.

    ``eval_str=True`` turns the lazy annotation into the real object, so a
    rename of ``Transaction`` or a wrong annotation is caught rather than
    matching a stale string.
    """
    for name in _abstract_methods():
        if name in LIFECYCLE:
            continue
        tx = inspect.signature(vars(HiveMindRepository)[name], eval_str=True).parameters["tx"]
        assert tx.annotation is Transaction, f"{name}: tx annotated {tx.annotation!r}"


def test_lifecycle_methods_take_no_transaction():
    assert list(_signature("init").parameters) == ["self", "schema"]
    assert list(_signature("close").parameters) == ["self"]
    assert list(_signature("connection").parameters) == ["self"]


def test_every_storage_method_is_a_coroutine_function():
    """All storage work is awaited; ``connection`` is the only sync member."""
    sync_methods = []
    for name in _abstract_methods():
        value = vars(HiveMindRepository)[name]
        if not inspect.iscoroutinefunction(value):
            sync_methods.append(name)
    assert sync_methods == ["connection"], sync_methods


def test_connection_returns_an_async_context_manager():
    assert _signature("connection").return_annotation == "AbstractAsyncContextManager[Transaction]"


def test_every_method_declares_a_return_annotation():
    missing = [name for name in _abstract_methods() if _signature(name).return_annotation is inspect.Signature.empty]
    assert missing == [], f"methods without a return annotation: {missing}"


def test_this_module_declares_its_annotations_for_lazy_evaluation():
    """``from __future__ import annotations``: annotations are strings.

    This is what lets the module be imported on any Python 3.11 without
    evaluating ``list[...]``/``|`` at class-creation time, and why the
    annotation assertions above compare against strings. ``eval_str=True``
    resolves them, which shows they name the real ``Transaction``.
    """
    tx = _signature("emit_event").parameters["tx"]
    assert isinstance(tx.annotation, str)
    resolved = inspect.signature(vars(HiveMindRepository)["emit_event"], eval_str=True)
    assert resolved.parameters["tx"].annotation is Transaction


def test_mutating_methods_declare_an_int_rowcount():
    """Compare-and-set style writes report the rowcount so a lost CAS is visible."""
    for name in ("patch_job_status", "patch_job_result_cas", "archive_and_requeue_job",
                 "claim_job", "requeue_orphan_job", "purge_offline_agents", "heartbeat_agent"):
        assert _signature(name).return_annotation == "int", name


def test_void_writes_declare_none():
    for name in ("emit_event", "register_agent", "submit_job", "post_message", "cache_store",
                 "mark_agent_offline", "cancel_jobs", "purge_events_before"):
        assert _signature(name).return_annotation == "None", name


# ── defaults: the documented optional parameters ──────────────────────────────


def test_init_schema_defaults_to_none():
    assert _signature("init").parameters["schema"].default is None


def test_tail_events_defaults_to_a_hundred_and_no_since():
    params = _signature("tail_events").parameters
    assert params["since_id"].default is None
    assert params["limit"].default == 100


def test_tail_events_paging_arguments_are_keyword_only():
    for name in ("since_id", "limit"):
        assert _signature("tail_events").parameters[name].kind is inspect.Parameter.KEYWORD_ONLY


def test_heartbeat_agent_metadata_defaults_to_none():
    params = _signature("heartbeat_agent").parameters
    assert params["metadata_json"].default is None
    assert params["metadata_patch"].default is None


def test_list_job_result_history_defaults_to_fifty():
    assert _signature("list_job_result_history").parameters["limit"].default == 50


def test_archive_and_requeue_job_defaults_capture_the_fb51_shape():
    """``action`` defaults to requeue; the CAS guard is optional."""
    params = _signature("archive_and_requeue_job").parameters
    assert params["action"].default == "requeue"
    assert params["expected_status"].default is None


def test_patch_job_status_guards_are_optional():
    params = _signature("patch_job_status").parameters
    assert params["expected_status"].default is None
    assert params["expected_retry_count"].default is None


def test_patch_job_result_cas_guards_are_only_partly_optional():
    """``expected_status`` and ``expected_result`` are required; retry_count is not.

    ``expected_result`` must be passed explicitly (``None`` meaning NULL) so a
    caller can never omit it and silently skip the payload guard.
    """
    params = _signature("patch_job_result_cas").parameters
    assert params["expected_status"].default is inspect.Parameter.empty
    assert params["expected_result"].default is inspect.Parameter.empty
    assert params["expected_retry_count"].default is None


def test_queued_candidates_dependency_hint_is_an_optional_keyword():
    params = _signature("queued_candidates").parameters
    assert params["unsatisfied_dep_job_ids"].default is None
    assert params["unsatisfied_dep_job_ids"].kind is inspect.Parameter.KEYWORD_ONLY


def test_keyword_only_arguments_are_flagged_as_such():
    """Pinning the ``*`` markers on the bus's most-called writes."""
    for name, kwonly in (
        ("claim_job", {"job_id", "agent_urn", "now", "lease_expires_at", "runtime", "model",
                       "provider", "cost_tier"}),
        ("claim_next_job", {"agent_urn", "now", "active_statuses", "claim_lease_seconds",
                            "host_denylist", "match_capabilities", "kind_aliases", "json_list",
                            "cost_tiers", "throttle_headroom"}),
        ("cache_lookup", {"cache_key", "cutoff"}),
        ("capacity_fold_usage", {"dedup_key", "service", "tokens", "cost_usd", "now"}),
    ):
        params = _signature(name).parameters
        for arg in kwonly:
            assert params[arg].kind is inspect.Parameter.KEYWORD_ONLY, f"{name}.{arg}"


def test_patch_job_status_takes_the_job_id_positionally_after_tx():
    """``job_id`` is positional here (and in patch_job_result_cas) by design."""
    for name in ("patch_job_status", "patch_job_result_cas"):
        params = _signature(name).parameters
        assert list(params)[:3] == ["self", "tx", "job_id"], name
        assert params["job_id"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD


def test_open_ended_writes_accept_arbitrary_keyword_fields():
    """The ``**fields`` methods forward a dict the backend maps to columns.

    The three list/read methods name the same construct ``**filters``; both
    are the "caller supplies the rest" escape hatch, so the name is pinned
    per group rather than normalised.
    """
    write_methods = (
        "register_agent", "submit_job", "post_message", "cache_store",
        "create_schedule", "insert_job_audit", "usage_ledger_insert",
        "upsert_worker_kind_stats", "capacity_state_save",
    )
    read_methods = ("list_agents", "list_jobs", "list_messages")
    for name, expected in [(n, "fields") for n in write_methods] + [(n, "filters") for n in read_methods]:
        var_kw = [p for p in _signature(name).parameters.values() if p.kind is inspect.Parameter.VAR_KEYWORD]
        assert len(var_kw) == 1 and var_kw[0].name == expected, f"{name} has {[p.name for p in var_kw]}"
        # ``**fields`` is always the LAST declared parameter.
        assert list(_signature(name).parameters)[-1] == expected, name


# ── the one concrete flag: list_jobs_sql_reason ──────────────────────────────


def test_list_jobs_sql_reason_defaults_to_false():
    """The "cannot express it in SQL" default: callers fall back to Python."""
    assert HiveMindRepository.list_jobs_sql_reason is False


def test_list_jobs_sql_reason_is_a_plain_bool_not_a_property():
    assert isinstance(HiveMindRepository.list_jobs_sql_reason, bool)
    assert not isinstance(vars(HiveMindRepository)["list_jobs_sql_reason"], property)


def test_list_jobs_sql_reason_is_not_abstract():
    """A backend gets the safe default for free instead of being forced to declare it."""
    assert "list_jobs_sql_reason" not in _abstract_methods()


def test_list_jobs_sql_reason_is_inherited_unchanged_by_a_subclass(concrete):
    assert concrete.list_jobs_sql_reason is False
    assert concrete().list_jobs_sql_reason is False


def test_a_subclass_may_override_list_jobs_sql_reason():
    overriding = _concrete_dummy(list_jobs_sql_reason=True)
    assert overriding.list_jobs_sql_reason is True
    # The base class is untouched: the override is per-subclass state.
    assert HiveMindRepository.list_jobs_sql_reason is False


def test_list_jobs_sql_reason_is_a_class_attribute_not_instance_state(concrete):
    """It is class-level, so an instance reads it with no ``__init__`` work."""
    assert "list_jobs_sql_reason" in vars(HiveMindRepository)
    assert isinstance(HiveMindRepository.__dict__["list_jobs_sql_reason"], bool)
    # A subclass that does not override it has it nowhere in its OWN dict --
    # it is resolved through the MRO -- and an instance has no per-instance copy.
    assert "list_jobs_sql_reason" not in vars(concrete)
    instance = concrete()
    assert "list_jobs_sql_reason" not in instance.__dict__
    assert instance.list_jobs_sql_reason is False


# ── the Transaction Protocol ─────────────────────────────────────────────────


class _FullTransaction:
    async def execute(self, sql, params=None):
        return None

    async def executemany(self, sql, seq_of_params):
        return None

    async def commit(self):
        return None

    async def rollback(self):
        return None


def test_transaction_is_a_runtime_checkable_protocol():
    assert getattr(Transaction, "_is_protocol", False) is True
    assert getattr(Transaction, "_is_runtime_protocol", False) is True


def test_transaction_declares_exactly_four_members():
    """The protocol surface is those four names and nothing else.

    The name set is taken from the class body (so ``Protocol`` machinery and
    anything inherited is excluded), and the four are the *only* members
    carrying a body signature: a fifth ``async def`` on the protocol would
    appear here and fail the pin.
    """
    members = {
        name
        for name, value in vars(Transaction).items()
        if not name.startswith("_") and callable(value)
    }
    assert members == {"execute", "executemany", "commit", "rollback"}
    # Nothing public is inherited that a caller could also rely on.
    inherited_public = {n for n in dir(Transaction) if not n.startswith("_")} - members
    assert inherited_public == set(), f"unexpected inherited protocol members: {inherited_public}"


def test_a_object_with_all_four_members_satisfies_the_protocol():
    # Structural typing: no inheritance, no registration.
    assert isinstance(_FullTransaction(), Transaction)


def test_a_bare_object_does_not_satisfy_the_protocol():
    assert not isinstance(object(), Transaction)


def test_an_object_with_one_member_missing_does_not_satisfy_the_protocol():
    for missing in ("execute", "executemany", "commit", "rollback"):
        cls = type(
            f"_Missing_{missing}",
            (),
            {name: getattr(_FullTransaction, name) for name in
             ("execute", "executemany", "commit", "rollback") if name != missing},
        )
        assert not isinstance(cls(), Transaction), f"missing {missing} still matched"


def test_isinstance_check_is_attribute_presence_not_a_call_check():
    """``runtime_checkable`` only checks names, so a non-async stub matches.

    Pinned because callers must not rely on isinstance to prove the members
    are awaitable -- the Protocol documents the shape, not the semantics.
    """
    class _SyncStub:
        def execute(self, sql, params=None):
            return None

        def executemany(self, sql, seq_of_params):
            return None

        def commit(self):
            return None

        def rollback(self):
            return None

    assert isinstance(_SyncStub(), Transaction)


def test_execute_params_defaults_to_ellipsis():
    """``params: Any = ...`` so a caller may omit them (a bare statement)."""
    default = vars(Transaction)["execute"].__defaults__
    assert default == (Ellipsis,)


def test_every_protocol_member_is_a_coroutine_function():
    for name in ("execute", "executemany", "commit", "rollback"):
        assert inspect.iscoroutinefunction(vars(Transaction)[name]), name


def test_protocol_members_are_awaitable():
    import asyncio

    async def body():
        tx = _FullTransaction()
        assert await tx.execute("SELECT 1") is None
        assert await tx.executemany("INSERT", [(1,)]) is None
        assert await tx.commit() is None
        assert await tx.rollback() is None

    asyncio.run(body())


def test_a_fake_transaction_records_calls_in_order():
    """The fakes a caller writes against this Protocol are usable directly.

    The base module has no code to run, so what is pinned here is the
    *usability* of the declared shape: a plain class with the four async
    names drives awaited calls and is accepted by ``isinstance`` without
    inheriting or registering anything.
    """
    calls: list[tuple[str, tuple]] = []

    class _Recording:
        async def execute(self, sql, params=None):
            calls.append(("execute", (sql, params)))

        async def executemany(self, sql, seq_of_params):
            calls.append(("executemany", (sql, seq_of_params)))

        async def commit(self):
            calls.append(("commit", ()))

        async def rollback(self):
            calls.append(("rollback", ()))

    import asyncio

    async def body():
        tx = _Recording()
        await tx.execute("UPDATE jobs SET status = ?", ("done",))
        await tx.commit()

    asyncio.run(body())
    assert isinstance(_Recording(), Transaction)
    assert calls == [
        ("execute", ("UPDATE jobs SET status = ?", ("done",))),
        ("commit", ()),
    ]


# ── KNOWN DETECTS ───────────────────────────────────────────────────────────


@pytest.mark.xfail(
    strict=True,
    reason=(
        "DEFECT (contract defined here, violated by two backends): "
        "hive/persistence/base.py documents list_jobs_sql_reason as True only on "
        "backends that express reason_prefix IN their own SQL, naming "
        "sqlite/postgres/mysql as able and oracle/db2 as unable (oracle and db2 "
        "cannot 'through their adapters'). OracleHiveRepository and Db2HiveRepository "
        "inherit the flag as True from SqliteHiveRepository and neither overrides it. "
        "The inherited SqliteHiveRepository.list_jobs runs the sqlite 'result LIKE ?' "
        "predicate (via _reason_prefix_sql, sqlite.py), which oracle/db2 neither "
        "override nor are documented as able to parse -- so on a live backend the "
        "rows may be unfiltered or the query may error. The bus then skips its "
        "Python-side fallback (hive/bus/routers/jobs.py: `not "
        "type(hive_repo()).list_jobs_sql_reason`) because the inherited flag is True: "
        "the documented pre-filter-total contract (total > count signalling a "
        "client-side filter) is silently unreachable on oracle/db2, exactly the "
        "confusion the flag exists to prevent. Expected False; observed True. "
        "Not fixed here: this task is tests-only. The structural evidence is "
        "pinned in test_oracle_and_db2_inherit_the_flag_and_ignore_reason_prefix, "
        "so a fix (override the flag, or document + guarantee the inherited "
        "predicate) is detected either way."
    ),
)
def test_oracle_and_db2_do_not_claim_a_sql_reason_filter():
    from hive.persistence.db2 import Db2HiveRepository
    from hive.persistence.oracle import OracleHiveRepository

    for cls in (OracleHiveRepository, Db2HiveRepository):
        assert cls.list_jobs_sql_reason is False, (
            f"{cls.__name__}.list_jobs_sql_reason is {cls.list_jobs_sql_reason!r}; "
            "it must be False because the backend cannot filter reason_prefix in SQL"
        )


def test_oracle_and_db2_inherit_the_flag_and_ignore_reason_prefix():
    """Structural evidence for the defect above (pins current state).

    All three facts hold today and together they prove the flag is a lie:

    1. neither class declares ``list_jobs_sql_reason`` in its own class dict --
       the True value is inherited from ``SqliteHiveRepository``;
    2. neither class declares ``list_jobs`` in its own class dict, so a
       ``reason_prefix`` filter passes through to the inherited sqlite
       implementation;
    3. the string ``reason_prefix`` appears nowhere in either module's source,
       i.e. no override added the SQL predicate -- the sqlite branch that
       makes the flag True on sqlite is simply missing.

    If the defect is ever fixed (flag overridden to False, or a real SQL
       filter added), one of these pins flips and this test tells us which
    evidence changed.
    """
    from hive.persistence import db2 as db2_module
    from hive.persistence import oracle as oracle_module
    from hive.persistence.sqlite import SqliteHiveRepository

    for module, cls_name in ((oracle_module, "OracleHiveRepository"),
                             (db2_module, "Db2HiveRepository")):
        cls = getattr(module, cls_name)
        own = vars(cls)
        assert "list_jobs_sql_reason" not in own, f"{cls_name} now declares the flag itself"
        assert "list_jobs" not in own, f"{cls_name} now overrides list_jobs"
        source = Path(module.__file__).read_text()
        assert "reason_prefix" not in source, f"{module.__name__} now mentions reason_prefix"
        # And the inheritance chain actually supplies the True value:
        assert cls.list_jobs_sql_reason is True
        assert SqliteHiveRepository.list_jobs_sql_reason is True
        assert cls is not SqliteHiveRepository
        assert issubclass(cls, SqliteHiveRepository)
