"""Route reload at job boundaries: a changed route file reaches the NEXT job only."""

import importlib.util
import os
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_SRC = ROOT / "deploy" / "hive_worker.py"
RELOAD_SRC = ROOT / "deploy" / "route_reload.py"


def _load_reload():
    spec = importlib.util.spec_from_file_location("route_reload_under_test", RELOAD_SRC)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses resolves string annotations through sys.modules
    spec.loader.exec_module(module)
    return module


ROUTE_A = (
    "[Service]\n"
    "Environment=HIVE_ZODER_AGENT=qwen38\n"
    "Environment=HIVE_ZODER_REVIEWER=cerberus-reviewer\n"
    "Environment=HIVE_CODEX_REVIEWER=gpt-6-luna\n"
    "Environment=HIVE_ZODER_LADDER=coder,minimax_flash,deepseek\n"
)
ROUTE_B = ROUTE_A.replace("coder,minimax_flash,deepseek", "coder,alibaba_max_preview,muse_contrib")


def _write(path, text):
    path.write_text(text)
    st = path.stat()
    # force a distinct signature even on coarse-mtime filesystems
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))


# --- pure helpers ----------------------------------------------------------------


def test_parse_and_validate_route():
    rr = _load_reload()
    env = rr.parse_route(ROUTE_A)
    assert env["HIVE_ZODER_LADDER"] == "coder,minimax_flash,deepseek"
    assert rr.validate_route(env)["HIVE_ZODER_AGENT"] == "qwen38"


@pytest.mark.parametrize(
    "text",
    [
        "Environment=HIVE_ZODER_LADDER=a b\n",
        'Environment=HIVE_ZODER_LADDER="coder"\n',
        "HIVE_ZODER_LADDER=coder\n",
    ],
)
def test_unparsable_hive_line_is_an_error(text):
    rr = _load_reload()
    with pytest.raises(rr.RouteError):
        rr.parse_route(text)


def test_route_without_ladder_or_with_unsafe_value_is_rejected():
    rr = _load_reload()
    with pytest.raises(rr.RouteError):
        rr.validate_route({"HIVE_ZODER_AGENT": "qwen38"})
    with pytest.raises(rr.RouteError):
        rr.validate_route({"HIVE_ZODER_LADDER": "coder,$(x)"})


def test_disabled_without_route_file_env(monkeypatch):
    rr = _load_reload()
    monkeypatch.delenv("HIVE_ROUTE_FILE", raising=False)
    reloader = rr.RouteReloader.from_env()
    assert reloader.enabled is False
    assert reloader.poll() is None
    assert reloader.metadata() == {}


def test_poll_applies_once_then_unchanged_then_new_change(tmp_path):
    rr = _load_reload()
    path = tmp_path / "20-host-route.conf"
    _write(path, ROUTE_A)
    reloader = rr.RouteReloader(path=str(path))
    first = reloader.poll()
    assert first["HIVE_ZODER_LADDER"] == "coder,minimax_flash,deepseek"
    reloader.accept()
    assert reloader.status == "ok"
    assert reloader.poll() is None  # same file: no work
    _write(path, ROUTE_A)  # touched, identical bytes: no re-apply
    assert reloader.poll() is None
    assert reloader.status == "unchanged"
    _write(path, ROUTE_B)
    second = reloader.poll()
    assert second["HIVE_ZODER_LADDER"] == "coder,alibaba_max_preview,muse_contrib"
    reloader.accept()
    assert reloader.metadata()["route_reload"] == "ok"
    assert len(reloader.metadata()["route_reload_hash"]) == 12


def test_invalid_file_is_rejected_once_and_keeps_the_previous_hash(tmp_path):
    rr = _load_reload()
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    reloader = rr.RouteReloader(path=str(path))
    assert reloader.poll() is not None
    reloader.accept()
    good_hash = reloader.applied_hash
    _write(path, "Environment=HIVE_ZODER_LADDER=bad value\n")
    assert reloader.poll() is None
    assert reloader.status == "rejected"
    assert reloader.reason == "unparsable route line"
    assert reloader.applied_hash == good_hash
    assert reloader.poll() is None  # remembered by signature: not re-reported


def test_missing_file_is_not_an_error(tmp_path):
    rr = _load_reload()
    reloader = rr.RouteReloader(path=str(tmp_path / "absent"))
    assert reloader.poll() is None
    assert reloader.status == "unchanged"


# --- worker integration ----------------------------------------------------------


@pytest.fixture
def worker(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("HIVE_ZODER_LADDER", "coder,flash,minimax")
    for var in list(os.environ):
        if var.startswith("HIVE_WORKER_") or var in ("KEEP_WORKSPACE", "WORKSPACE_ROOT", "HIVE_ROUTE_FILE"):
            monkeypatch.delenv(var, raising=False)
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("route_reload_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.WORKER_KIND = "zeroclaw"
    return module


def _arm(worker, path):
    resets = []
    worker._ROUTE_RELOADER = sys.modules["route_reload"].RouteReloader(path=str(path))
    worker.reset_agent_models_cache = lambda: resets.append(1)
    return resets


def test_worker_picks_up_changed_route_for_the_next_job(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    resets = _arm(worker, path)
    assert worker.ZODER_LADDER == ["coder", "flash", "minimax"]  # startup default
    worker.reload_route_at_boundary()
    assert worker.ZODER_LADDER == ["coder", "minimax_flash", "deepseek"]
    assert worker.ZODER_AGENT == "qwen38"
    assert worker.ZODER_REVIEWER == "cerberus-reviewer"
    assert resets == [1]
    # a job is "running" with a copy taken at claim time; a later change must not touch it
    running_ladder = list(worker.ZODER_LADDER)
    _write(path, ROUTE_B)
    assert running_ladder == ["coder", "minimax_flash", "deepseek"]
    worker.reload_route_at_boundary()  # next claim boundary
    assert worker.ZODER_LADDER == ["coder", "alibaba_max_preview", "muse_contrib"]
    assert resets == [1, 1]
    assert worker._ROUTE_RELOADER.metadata()["route_reload"] == "ok"


def test_worker_unchanged_file_is_a_noop(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    resets = _arm(worker, path)
    worker.reload_route_at_boundary()
    worker.reload_route_at_boundary()
    assert resets == [1]


def test_worker_invalid_file_keeps_the_previous_route(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    _arm(worker, path)
    worker.reload_route_at_boundary()
    before = list(worker.ZODER_LADDER)
    _write(path, "Environment=HIVE_ZODER_LADDER=coder,$(x)\n")
    worker.reload_route_at_boundary()
    assert worker.ZODER_LADDER == before
    assert worker._ROUTE_RELOADER.metadata()["route_reload"] == "rejected"


def test_worker_forbidden_route_is_rejected(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A.replace("qwen38", "claude-opus-5-5"))
    _arm(worker, path)
    before = (list(worker.ZODER_LADDER), worker.ZODER_AGENT)
    worker.reload_route_at_boundary()
    assert (list(worker.ZODER_LADDER), worker.ZODER_AGENT) == before
    assert worker._ROUTE_RELOADER.status == "rejected"


def test_worker_without_route_file_env_changes_nothing(worker):
    assert worker._ROUTE_RELOADER.enabled is False
    before = list(worker.ZODER_LADDER)
    worker.reload_route_at_boundary()
    assert worker.ZODER_LADDER == before
    assert "route_reload" not in worker.heartbeat_metadata()


def test_heartbeat_reports_route_reload(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    _arm(worker, path)
    worker.reload_route_at_boundary()
    meta = worker.heartbeat_metadata()
    assert meta["route_reload"] == "ok"
    assert len(meta["route_reload_hash"]) == 12


def test_route_without_author_keeps_the_current_author_and_reviewer(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    _arm(worker, path)
    worker.reload_route_at_boundary()
    assert worker.ZODER_AGENT == "qwen38"
    _write(path, "[Service]\nEnvironment=HIVE_ZODER_LADDER=coder,flash\n")
    worker.reload_route_at_boundary()
    assert worker.ZODER_LADDER == ["coder", "flash"]
    assert worker.ZODER_AGENT == "qwen38"  # not wiped to ""
    assert worker.ZODER_REVIEWER == "cerberus-reviewer"


def test_rejected_route_keeps_the_applied_hash_in_the_heartbeat(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    _arm(worker, path)
    worker.reload_route_at_boundary()
    good = worker.heartbeat_metadata()["route_reload_hash"]
    assert len(good) == 12
    _write(path, ROUTE_A.replace("qwen38", "claude-opus-5-5"))
    worker.reload_route_at_boundary()
    meta = worker.heartbeat_metadata()
    assert meta["route_reload"] == "rejected" and meta["route_reload_hash"] == good


def test_failure_while_applying_restores_the_previous_route(worker, tmp_path):
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    _arm(worker, path)
    worker.reload_route_at_boundary()
    before = (list(worker.ZODER_LADDER), worker.ZODER_AGENT, worker.ZODER_REVIEWER)
    good = worker._ROUTE_RELOADER.applied_hash

    def boom():
        raise RuntimeError("cache reset failed")

    worker.reset_agent_models_cache = boom
    _write(path, ROUTE_B)
    worker.reload_route_at_boundary()
    assert (list(worker.ZODER_LADDER), worker.ZODER_AGENT, worker.ZODER_REVIEWER) == before
    assert worker._ROUTE_RELOADER.applied_hash == good
    assert worker._ROUTE_RELOADER.status == "rejected"


def test_codex_reviewer_is_validated_and_restored_when_omitted(worker, tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_CODEX_REVIEWER", raising=False)
    monkeypatch.setattr(worker, "_STARTUP_CODEX_REVIEWER", "tydeus-reviewer")
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A.replace("HIVE_CODEX_REVIEWER=gpt-6-luna", "HIVE_CODEX_REVIEWER=claude-opus-5-5"))
    _arm(worker, path)
    worker.reload_route_at_boundary()
    assert worker._ROUTE_RELOADER.status == "rejected"
    assert "HIVE_CODEX_REVIEWER" not in os.environ
    _write(path, ROUTE_A)  # sets a codex reviewer
    worker.reload_route_at_boundary()
    assert os.environ["HIVE_CODEX_REVIEWER"] == "gpt-6-luna"
    _write(path, "[Service]\nEnvironment=HIVE_ZODER_LADDER=coder,flash\n")  # omits it: back to the unit's value
    worker.reload_route_at_boundary()
    assert os.environ["HIVE_CODEX_REVIEWER"] == "tydeus-reviewer"


def test_unreadable_file_is_retried_not_remembered(tmp_path, monkeypatch):
    rr = _load_reload()
    path = tmp_path / "route.conf"
    _write(path, ROUTE_A)
    reloader = rr.RouteReloader(path=str(path))
    real_open = open
    calls = {"n": 0}

    def flaky(file, *args, **kwargs):
        if str(file) == str(path) and calls["n"] == 0:
            calls["n"] += 1
            raise OSError("locked")
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr("builtins.open", flaky)
    assert reloader.poll() is None and reloader.status == "rejected"
    assert reloader.poll() is not None  # the same signature is read again


def test_oversized_route_file_is_rejected_not_truncated(tmp_path):
    rr = _load_reload()
    path = tmp_path / "route.conf"
    path.write_text(ROUTE_A + "# pad\n" * 20000)
    reloader = rr.RouteReloader(path=str(path))
    assert reloader.poll() is None
    assert reloader.status == "rejected" and reloader.reason == "route file too large"
