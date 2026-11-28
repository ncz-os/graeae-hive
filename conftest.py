import pytest

"""Test-wide fixtures for the graeae-hive-mind package.

The doctor's safety state is **process-global by design** — the loop counter, the
per-kind cooldown, the DLQ-seen set and the SSH rate limiter are one store, and
that is the whole point of moving them out of memory (see
`hive/workers/doctor_state.py`). The cost is that it leaks between tests: a test
which leaves three loop attempts behind makes the next test escalate a job it
never touched, which is a confusing failure in an unrelated file.

So every test gets a FRESH memory-backed store, swapped in for the duration and
swapped back afterwards.

It does not call `doctor.reset_safety_state()`, which would be the obvious way to
do this and is the wrong one: that function writes through to the configured
backend, so running the suite on a host where `DOCTOR_STATE_PATH` points at the
live doctor's state file would erase the real safety limits of a real doctor. The
store is replaced, never emptied — clearing the dicts alone would leave the durable
half behind, which is the bug the module exists to remove.
"""

import json
import os

# The worker refuses to clone when /tmp has less than HIVE_WORKER_MIN_FREE_GB free (default 15). Tests run their job
# workspaces under a tempdir, so on a host with a small tmpfs /tmp (HYDRA: 4.8 GB free) every run-a-job test saw
# `disk_full`, bounced the job to 'queued' and failed (test_codex_per_job_model_20261101: 7 tests). The disk gate has
# its own tests; the rest of the suite must not depend on the host's free space. setdefault: an explicit value wins.
os.environ.setdefault("HIVE_WORKER_MIN_FREE_GB", "0")

# Legacy bus/placement tests exercise the compatibility path. Plan-lane tests
# explicitly enable the lane and provide a temporary holder file; an operator's
# explicit setting still wins. The service itself defaults to cerberus.
os.environ.setdefault("HIVE_PLAN_LANE_HOST", "")

import atexit
import shutil
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import bus_guard_20261109 as bus_guard

_FIXTURES = Path(__file__).parent / "tests" / "fixtures"

# git's discovery stops at GIT_CEILING_DIRECTORIES: pin the ceiling ABOVE this
# checkout so a doctor-side git run in a NON-repository directory (a tmp_path
# fixture, say) cannot walk up into a parent that happens to be a repository.
# Job workspaces are cut under a shared root, and one of them is a clone, so a
# tmp_path git could otherwise resolve that ambient repo instead of failing the
# way it would on a bare host. The variable only ever TIGHTENS discovery and no
# suite relies on inheriting a surrounding repository, so it cannot mask a real
# regression. ``setdefault``: an operator who pinned a value keeps it.
os.environ.setdefault("GIT_CEILING_DIRECTORIES", str(Path(__file__).parent.parent.resolve()))


#: the reserved dead-bus name (RFC 6761 .invalid -- never resolves): the address
#: every test-time bus env points at (2026-11-02 isolation; 2026-11-09 12:10Z:
#: also the value the fleet-env export carries for HIVE_URL & friends, so no
#: module constant ever captures the LIVE production bus address).
_DEAD_BUS = "http://hive-test-bus.invalid:5005"


def _export_test_fleet_env() -> None:
    """Declare the fleet addresses the suite asserts on.

    Fleet addresses moved out of source into the environment / the inventory file
    (operator rule 2026-10-29), so the suite has to declare the fleet it runs
    against. The declarations live in ``tests/fixtures/test_fleet_env.json`` —
    under ``tests/``, which the hardcoded-address audit excludes — and are
    exported **at conftest import time**, because a test module's import of e.g.
    ``hive.workers.doctor`` reads these into module-level constants.

    ``setdefault``: an operator or CI run that already configured a value keeps
    it. ``HIVE_FLEET_INVENTORY`` names a fixture file, resolved relative to this
    directory.

    Bus-target URLs (``HIVE_URL`` / ``HIVE_BUS_URL`` / ``HIVE_BASE_URL``) are
    exported as the DEAD ``.invalid`` name, never the live address (2026-11-09
    12:10Z phantom-agent order): exporting the LIVE bus address here is the
    "HIVE_URL leaked" residue -- a module constant or a test helper that
    captured it could dial the production bus through a transport the urllib
    guard below never sees. The tests' locality guard (tests/conftest.py)
    refuses any HIVE_URL that could actually resolve; ``.invalid`` (RFC 6761,
    never resolves) is the one non-local name it allows, and the 2026-11-02
    fixture keeps answering reads locally and refusing writes to it.
    """
    try:
        declared = json.loads((_FIXTURES / "test_fleet_env.json").read_text())
    except OSError:
        return
    for key, value in declared.items():
        if key.startswith("_") or not isinstance(value, str) or not value:
            continue
        if key in ("HIVE_URL", "HIVE_BUS_URL", "HIVE_BASE_URL"):
            value = _DEAD_BUS
        if key == "HIVE_FLEET_INVENTORY":
            value = str((_FIXTURES / value).resolve())
        os.environ.setdefault(key, value)


_export_test_fleet_env()


@pytest.fixture(autouse=True)
def _doctor_starts_with_no_safety_history(monkeypatch, tmp_path):
    """Swap in an empty in-memory safety store for the duration of one test.

    The module-level MIRRORS the store keeps in step (`_seen_job_attempts`,
    `_recent_auto_triage`, `_dlq_seen`, `_ssh_actions_log`, `_host_last_action`) are
    cleared too. They are process-global for the same reason the store is, and a
    mirror that survives a test is a loop count the next test escalates on.
    """
    # A fixture can reload doctor after this store swap. Keep that constructor
    # in scratch too, so a reloaded module cannot write a configured live file.
    monkeypatch.setenv("DOCTOR_STATE_BACKEND", "file")
    monkeypatch.setenv("DOCTOR_STATE_PATH", str(tmp_path / "runtime-state.json"))
    # The per-call model ledger is process-wide too. A test that recorded into
    # the operator's real ledger would (a) leave evidence behind and (b) trip
    # the >30-calls/hour restoration alert inside an unrelated test.
    monkeypatch.setenv("DOCTOR_MODEL_CALL_LEDGER", str(tmp_path / "model-calls.jsonl"))
    from hive.core import doctor_core
    from hive.workers import doctor
    from hive.workers.doctor_state import DurableStateStore, MemoryBackend

    fresh_store = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
    monkeypatch.setattr(doctor, "STATE", fresh_store)
    # The shared core hosts the store since the doctor_core move: swap BOTH
    # names to the same object and rebind the live-config baselines, so this
    # fixture swap is not "a patch" while a test's own patch of either name
    # wins (the tick_twice kit resets doctor.*, EnvBase patches doctor_core.*).
    monkeypatch.setattr(doctor_core, "STATE", fresh_store)
    doctor_core.bind_live_globals(doctor.__dict__)
    # The ledger object is cached on the module; drop it so the path above wins.
    monkeypatch.setattr(doctor, "_MODEL_CALL_LEDGER", None)
    # The gate reads the same store, and the approval it holds is what a test's
    # refusal depends on, so the two are swapped together.
    monkeypatch.setattr(doctor, "APPROVALS", doctor.doctor_gates.ApprovalGate(doctor.STATE, gate_enabled=True))
    mirrors = (
        doctor._seen_job_attempts,
        doctor._recent_auto_triage,
        doctor._dlq_seen,
        doctor._ssh_actions_log,
        doctor._host_last_action,
    )
    for mirror in mirrors:
        mirror.clear()
    yield
    # Cleared again on the way out: the mirrors are process-global and the
    # production code writes them, so a test that left entries behind would leak
    # them into whatever runs next.
    for mirror in mirrors:
        mirror.clear()


@pytest.fixture(autouse=True)
def _routing_caches_are_test_local():
    """Prevent provider-stop and rendered-manifest cache state leaking across tests."""
    from hive.core import route_manifest

    route_manifest.reset_cache()
    yield
    route_manifest.reset_cache()


# ── No test ever reaches a real bus (orchestrator 2026-11-02) ────────────────
# The fleet env above declares the LIVE bus address (the suite's assertions were
# written against it) and the doctor reads ``HIVE_URL`` into a module constant
# at import. A sweep run by a test with ``dry_run=False, now=1000.0`` therefore
# PATCHed five live rows with ``doctor_next.since = 1000``. Every test now runs
# with the bus env pointed at a reserved ``.invalid`` name (a doctor module
# RELOADED inside a test reads it as HIVE_URL and gets the same answers), and urllib never leaves the
# host: a READ of a non-loopback host is answered locally the way the bus
# answers an unknown resource (200, empty lists), a WRITE is refused with an
# OSError and fails the test at teardown unless it is marked
# ``refused_network_expected``.

_BUS_ENV = ("HIVE_URL", "HIVE_BUS_URL", "HIVE_BASE_URL")
_DOCTOR_ROUTE_KEYS = ("XAI_API_KEY", "ANTHROPIC_REVIEW_API_KEY")
_LOOPBACK = frozenset({"127.0.0.1", "localhost", "::1", "testserver"})
_REAL_URLOPEN = urllib.request.urlopen
_EMPTY = b'{"jobs": [], "total": 0, "agents": [], "results": [], "memories": []}'


class _EmptyReply:
    status = 200

    def read(self):
        return _EMPTY

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return None


def pytest_configure(config):
    config.addinivalue_line("markers", "refused_network_expected: the test proves a non-loopback write is refused")
    # (2026-11-09 phantom-agent order) The suite's sqlite target is ALWAYS a tmp
    # sqlite app: the factory default is the bus host's SHARED agents file, and a
    # test that forgot to point AGENT_BUS_DB at its own scratch would write the
    # production registry from the bus host itself (that is how five
    # urn:agent:zeroclaw:contract:* rows with a 2027 fixture clock became live
    # zeroclaw slots). An explicit non-default AGENT_BUS_DB is kept: a test that
    # wants a specific local file sets it itself.
    if os.environ.get("AGENT_BUS_DB", bus_guard.PRODUCTION_SQLITE_DEFAULT) == bus_guard.PRODUCTION_SQLITE_DEFAULT:
        tmp = tempfile.mkdtemp(prefix="hive-test-db-")
        # both hooks: add_cleanup runs at normal session end (incl. Ctrl-C),
        # atexit is the fallback; a SIGKILL can drop either and leak a /tmp dir
        if hasattr(config, "add_cleanup"):
            config.add_cleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        atexit.register(shutil.rmtree, tmp, ignore_errors=True)
        os.environ["AGENT_BUS_DB"] = os.path.join(tmp, "agents.db")


@pytest.fixture(autouse=True)
def _no_nonlocal_tcp(monkeypatch, request):
    """(2026-11-09 phantom-agent order) No test opens a socket off this host.

    The urllib shim below cannot stop httpx, aiohttp or a database driver; this
    sits under every one of them. A test that exists to PROVE a refusal marks
    itself ``refused_network_expected``.
    """
    guard = bus_guard.ConnectionGuard().install(monkeypatch)
    yield
    if guard.refused and request.node.get_closest_marker("refused_network_expected") is None:
        pytest.fail(f"test tried to CONNECT to a non-local target (refused): {guard.refused[:3]}")


@pytest.fixture(autouse=True)
def _never_reach_a_real_bus(monkeypatch, request):
    for name in _BUS_ENV:
        monkeypatch.setenv(name, _DEAD_BUS)
    # The doctor-only review routes read their key from the process env, and
    # the doctor's probe sweep (2026-11-03) calls every enabled route that has
    # one: an operator shell's real key must not make a test dial the provider.
    for name in _DOCTOR_ROUTE_KEYS:
        monkeypatch.delenv(name, raising=False)
    refused = []

    def guarded(req, *args, **kwargs):
        url = getattr(req, "full_url", None) or str(req)
        if (urllib.parse.urlsplit(url).hostname or "") in _LOOPBACK:
            return _REAL_URLOPEN(req, *args, **kwargs)
        method = (req.get_method() if hasattr(req, "get_method") else "GET").upper()
        if method == "GET" or urllib.parse.urlsplit(url).path.endswith("/search"):
            return _EmptyReply()
        refused.append(f"{method} {url}")
        raise urllib.error.URLError(f"test isolation: refused a call to {url}")

    monkeypatch.setattr(urllib.request, "urlopen", guarded)
    yield
    if refused and request.node.get_closest_marker("refused_network_expected") is None:
        pytest.fail(f"test tried to WRITE to a real host (refused): {refused[:3]}")


@pytest.fixture(autouse=True)
def _doctor_elastic_backlog_is_zero_per_test():
    """The doctor's elastic limits follow a process-wide backlog set by each sweep; no test inherits another's."""
    from hive.workers import doctor_elastic

    saved = doctor_elastic.ENABLED
    doctor_elastic.ENABLED = False  # existing tests pin fixed caps; test_doctor_elastic_* turns it on
    doctor_elastic.set_backlog(0)
    doctor_elastic.set_model_load({})
    doctor_elastic._BACKEND.clear()
    yield
    doctor_elastic.ENABLED = saved
    doctor_elastic.set_backlog(0)
    doctor_elastic.set_model_load({})
    doctor_elastic._BACKEND.clear()


@pytest.fixture(autouse=True)
def _lane_b_branch_families_on_for_the_legacy_guard_tests():
    """The prefix guard (test/ fix/ ... = lane B) is off in production since 2026-11-03; the tests
    written for it keep exercising it. test_doctor_lane_b_hive_only_20261103 covers the new default."""
    from hive.workers import doctor_decline_paths

    saved = doctor_decline_paths.LANE_B_BRANCH_FAMILIES
    doctor_decline_paths.LANE_B_BRANCH_FAMILIES = True
    yield
    doctor_decline_paths.LANE_B_BRANCH_FAMILIES = saved


@pytest.fixture(autouse=True)
def _verify_interpreter_dir_is_empty_by_default(tmp_path_factory, monkeypatch):
    """A venv provisioned in the real home of the host running the tests must never change what they measure.
    Tests that exercise the interpreter file set HIVE_WORKER_VERIFY_PYTHON_DIR themselves."""
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path_factory.mktemp("verify-python-empty")))


#: Test modules that exercise the doctor ladder mechanics (failover, caps, rotation, dry-run, probes) with a hosted
#: Muse route as the stand-in for "the first strong route". Muse is no longer a reviewer in production
#: (review_queue.NEVER_REVIEW_MODEL_PREFIXES, operator 2026-11-24); test_review_never_hosted_muse_20261124 covers the
#: exclusion itself, these modules keep covering the generic mechanics.
_GENERIC_LADDER_MODULES = frozenset(
    {
        "test_doctor_owned_review_20261102",
        "test_doctor_reviewer_rotation_20261103",
        "test_doctor_throughput_20261102",
        "test_doctor_trunc_terminal_20261103",
        "test_doctor_idle_capacity_20261103",
        "test_review_queue_20261031",
        "test_closure_sweep_loop_20261110",
        "test_advisory_approvals_20261111",
        "test_decision_logic_runner_20261107",
        "test_local_route_launch_20261110",
        "test_model_band_selection_20261117",
        "test_muse_wonder_reviewer_20261112",
        "test_retry_spiral_20261107",
        "test_review_first_20261107",
        "test_review_pool_order_20261109",
        "test_review_reroute_20261106",
        "test_review_route_tiers_20261106",
        "test_review_timers_runner_20261107",
        "test_review_wiring_20261114",
        "test_reviewer_minimax_quota_20261110",
        "test_route_breaker_half_open_20261111",
        "test_seat_first_budget_gate_20261111",
        "test_strong_second_floor_20261112",
        "test_tokenlab_reviewer_20261112",
    }
)
#: The ladder those modules were written against (before 2026-11-24): Muse Spark ranked 6 and Muse Wonder with
#: DeepSeek, and the doctor rotation led with meta.
_PRE_20261124_MUSE_RANKS = (("muse-spark", 6), ("muse-wonder", 8))
_PRE_20261124_FAMILY_ORDER = ("meta", "openai", "deepseek", "nvidia", "minimax", "xai", "zhipu", "opus", "anthropic")


@pytest.fixture(autouse=True)
def _generic_ladder_tests_may_use_a_muse_route(request, monkeypatch):
    if request.module.__name__.rsplit(".", 1)[-1] in _GENERIC_LADDER_MODULES:
        from hive import review_queue
        from hive.workers import doctor_review

        monkeypatch.setattr(review_queue, "NEVER_REVIEW_MODEL_PREFIXES", ())
        order = list(review_queue.REVIEW_ORDER)
        at = next(i for i, (needle, _rank) in enumerate(order) if needle == "mimo")
        order[at:at] = list(_PRE_20261124_MUSE_RANKS)
        monkeypatch.setattr(review_queue, "REVIEW_ORDER", tuple(order))
        monkeypatch.setattr(doctor_review, "FAMILY_ORDER", _PRE_20261124_FAMILY_ORDER)
    yield
