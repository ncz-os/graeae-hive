import importlib.util
import io
import json
import os
import signal
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request

import pytest

from hive.core import alibaba_plan
from scripts import provider_slot
from test_worker_accelerators import _stub_siblings


def wrapper(monkeypatch, marker, command, ttl=3, fail_open=False, provider="alibaba-plan"):
    args = [
        "provider_slot.py",
        "run",
        "--provider",
        provider,
        "--holder",
        "loop",
        "--kind",
        "lieutenant",
        "--ttl",
        str(ttl),
        "--",
        sys.executable,
        "-c",
        command,
        str(marker),
    ]
    if fail_open:
        args.insert(args.index("--"), "--fail-open")
    monkeypatch.setattr(sys, "argv", args)
    return provider_slot.main()


@pytest.mark.parametrize("is_full", [True, False])
def test_wrapper_declines_without_running(monkeypatch, tmp_path, capsys, is_full):
    def open_url(request, **kwargs):
        assert request.get_header("X-hive-actor") == "loop-actor"
        if is_full:
            raise HTTPError(
                request.full_url,
                409,
                "Conflict",
                {},
                io.BytesIO(b'{"provider":"alibaba-plan","cap":4,"held":4,"retry_after_s":9}'),
            )
        raise URLError("connection refused")

    monkeypatch.setenv("HIVE_ACTOR_URN", "loop-actor")
    monkeypatch.setattr(provider_slot, "urlopen", open_url)
    marker = tmp_path / "ran"
    assert wrapper(monkeypatch, marker, "from pathlib import Path; import sys; Path(sys.argv[1]).touch()") == 75
    assert not marker.exists()
    assert ("4/4 held" if is_full else "bus unavailable") in capsys.readouterr().err


def test_wrapper_fail_open_runs_when_bus_unavailable(monkeypatch, tmp_path, capsys):
    def unavailable(*args, **kwargs):
        raise provider_slot.BusUnavailable("bus unavailable")

    monkeypatch.setattr(provider_slot, "post", unavailable)
    marker = tmp_path / "ran"
    command = "from pathlib import Path; import sys; Path(sys.argv[1]).touch(); sys.exit(7)"
    assert wrapper(monkeypatch, marker, command, fail_open=True, provider="other") == 7
    assert marker.exists()
    assert capsys.readouterr().err.splitlines() == ["provider_slot: bus unavailable"]


@pytest.mark.parametrize("interrupt", [False, True])
def test_wrapper_releases_on_exit_and_signal(monkeypatch, tmp_path, interrupt):
    calls = []
    marker = tmp_path / "ran"

    def post(path, *args, **kwargs):
        calls.append(path)
        if interrupt and path.endswith("/renew"):
            assert marker.exists()
            signal.raise_signal(signal.SIGTERM)
        return {"lease_id": "test-lease"}

    monkeypatch.setattr(provider_slot, "post", post)
    command = "from pathlib import Path; import sys,time; Path(sys.argv[1]).touch(); "
    command += "time.sleep(30)" if interrupt else "sys.exit(7)"
    assert wrapper(monkeypatch, marker, command) == (143 if interrupt else 7)
    assert calls == (
        ["/acquire", "/test-lease/renew", "/test-lease/release"] if interrupt else ["/acquire", "/test-lease/release"]
    )


def test_plan_overrides_fail_open(monkeypatch, tmp_path):
    def unavailable(*args, **kwargs):
        raise provider_slot.BusUnavailable("bus unavailable")

    monkeypatch.setattr(provider_slot, "post", unavailable)
    marker = tmp_path / "ran"
    command = "from pathlib import Path; import sys; Path(sys.argv[1]).touch()"
    assert wrapper(monkeypatch, marker, command, fail_open=True) == 75
    assert not marker.exists()


def test_wrapper_reports_provider_error_before_release(monkeypatch, tmp_path):
    calls = []

    def post(path, *args, **kwargs):
        calls.append(path)
        return {"lease_id": "test-lease"}

    monkeypatch.setattr(provider_slot, "post", post)
    command = "import sys; print('DashScope APIError: HTTP 429', file=sys.stderr); sys.exit(1)"
    assert wrapper(monkeypatch, tmp_path / "unused", command) == 1
    assert calls == ["/acquire", "/test-lease/cool", "/test-lease/release"]


@pytest.mark.parametrize("status, body", [
    (429, b'{"code":"Throttling.RateQuota"}'),
    (400, b'{"error":{"code":"banned"}}'),
    (500, b'{"error":{"code":"banned"}}'),
    (400, b'{"code":"429_spent_quota"}'),
    (400, b'{"error":{"code":429}}'),
    (400, b'{"code":"402"}'),
    (400, b'{"code":"401"}'),
])
def test_direct_plan_http_error_cools_before_release(monkeypatch, status, body):
    calls = []

    def post(path, *args, **kwargs):
        calls.append(path)
        return {"lease_id": "direct"}

    def open_url(request, **kwargs):
        raise HTTPError(request.full_url, status, "denied", {}, io.BytesIO(body))

    monkeypatch.setattr(alibaba_plan, "post", post)
    request = Request("https://token-plan.example.aliyuncs.com/chat/completions")
    with pytest.raises(HTTPError) as exc:
        alibaba_plan.guarded_read(request, urlopen=open_url, timeout=5)
    with exc.value as response:
        assert response.read() == body
    assert calls == ["/acquire", "/direct/cool", "/direct/release"]


@pytest.mark.parametrize("timeout, expected_ttl", [(None, 60), (20.25, 61), (30_000.25, 86400)])
def test_direct_plan_read_uses_integer_lease_ttl(monkeypatch, timeout, expected_ttl):
    from types import SimpleNamespace

    from hive.core import alibaba_plan

    def post(path, body=None, **kwargs):
        if path == "/acquire":
            assert type(body["ttl_s"]) is int
            assert body["ttl_s"] == expected_ttl
        return {"lease_id": "direct"}

    def open_url(request, *, timeout):
        return io.BytesIO(b"{}")

    monkeypatch.setattr(alibaba_plan, "plan_endpoint", lambda url: True)
    monkeypatch.setattr(alibaba_plan, "post", post)
    assert alibaba_plan.guarded_read(
        SimpleNamespace(full_url=""), urlopen=open_url, timeout=timeout,
    ) == b"{}"


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux waitid process semantics")
@pytest.mark.parametrize("notice", ["DashScope APIError: HTTP 429", "Error: OpenAI HTTP 429"])
def test_standalone_plan_kills_descendants_before_reaping_and_releasing(monkeypatch, tmp_path, notice):
    from hive.core import alibaba_plan

    calls = []
    killpg = os.killpg

    def post(path, *args, **kwargs):
        calls.append(path)
        return {"lease_id": "standalone"}

    def kill_group(group, sig):
        try:
            leader = os.waitid(os.P_PID, group, os.WEXITED | os.WNOWAIT | os.WNOHANG)
            assert leader is not None and leader.si_pid == group
            calls.append("kill group")
        finally:
            killpg(group, sig)

    monkeypatch.setattr(alibaba_plan, "post", post)
    monkeypatch.setattr(alibaba_plan.os, "killpg", kill_group)
    command = r"""
import subprocess
import sys

subprocess.Popen([sys.executable, "-c", "import time\ntime.sleep(10)"],
                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print("leader finished")
print(sys.argv[1], file=sys.stderr)
sys.exit(7)
"""
    result = alibaba_plan.run_guarded(
        [sys.executable, "-c", command, notice], cwd=tmp_path, env=None, timeout=5,
    )
    assert result.returncode == 7
    assert result.stdout == "leader finished\n"
    assert result.stderr == f"{notice}\n"
    assert calls == ["/acquire", "kill group", "/standalone/cool", "/standalone/release"]


def test_opencode_structured_error_is_distinct_from_model_text():
    error = '{"type":"error","error":{"name":"APIError","data":{"statusCode":429}}}'
    output = '{"type":"text","part":{"text":"DashScope APIError: HTTP 429"}}'
    assert provider_slot.plan_error(error, stderr=False)
    assert not provider_slot.plan_error(output, stderr=False)


@pytest.fixture
def plan_worker(monkeypatch, tmp_path):
    deploy = Path(__file__).resolve().parents[1] / "deploy"
    monkeypatch.syspath_prepend(str(deploy))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    _stub_siblings(monkeypatch)
    spec = importlib.util.spec_from_file_location("plan_worker", deploy / "hive_worker.py")
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    monkeypatch.setattr(worker, "ZODER_LADDER", ["alibaba_flash", "alibaba_max", "deepseek"])
    monkeypatch.setattr(worker, "_rung_available", lambda rung: True)
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: {})
    monkeypatch.setattr(worker, "_band_route_agent", lambda *args: "")
    monkeypatch.setattr(worker, "_skip_dead_route", lambda route, job: route)
    monkeypatch.setattr(worker, "cooldown_active", lambda now: None)
    monkeypatch.setattr(worker, "muse_cooldown_active", lambda now: None)
    return worker


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("entry", [
    "direct", "guarded", "wrapper-json", "wrapper-stderr", "worker", "other-reviewer",
    "other-guarded", "other-wrapper-json", "other-wrapper-stderr", "bare-guarded", "bare-wrapper-stderr",
])
def test_plan_stop_signal_cools_before_release_and_skips_on_next_launch(
    monkeypatch, tmp_path, plan_worker, entry, status,
):
    calls = []
    cooling = False
    lease_id = "test-lease"

    def post(path, *args, **kwargs):
        nonlocal cooling
        calls.append(path)
        if path == f"/{lease_id}/cool":
            cooling = True
        if path == "/acquire" and cooling:
            return None
        return {"lease_id": lease_id}

    monkeypatch.setattr(alibaba_plan, "post", post)
    monkeypatch.setattr(provider_slot, "post", post)

    if entry == "direct":
        def open_url(request, **kwargs):
            raise HTTPError(request.full_url, status, "denied", {}, io.BytesIO(b"{}"))

        request = Request("https://token-plan.example.aliyuncs.com/chat/completions")
        with pytest.raises(HTTPError) as exc:
            alibaba_plan.guarded_read(request, urlopen=open_url, timeout=5)
        assert exc.value.code == status
    elif entry.endswith("guarded"):
        notice = {
            "guarded": f"DashScope APIError: HTTP {status}",
            "other-guarded": f"Error: OpenAI HTTP {status} Unauthorized",
            "bare-guarded": str(status),
        }[entry]
        proc = alibaba_plan.run_guarded(
            [sys.executable, "-c", f"import sys; print({notice!r}, file=sys.stderr); sys.exit(1)"],
            cwd=tmp_path, env=None, timeout=5,
        )
        assert proc.returncode == 1
    elif "wrapper" in entry:
        if entry.endswith("json"):
            provider = "openai" if entry.startswith("other-") else "dashscope"
            event = json.dumps({
                "type": "error", "error": {"data": {"statusCode": status, "provider": provider}},
            })
            command = f"print({event!r})"
        else:
            notice = {
                "wrapper-stderr": f"DashScope APIError: HTTP {status}",
                "other-wrapper-stderr": f"Error: OpenAI HTTP {status} Unauthorized",
                "bare-wrapper-stderr": str(status),
            }[entry]
            command = f"print({notice!r}, file=sys.stderr)"
        assert wrapper(monkeypatch, tmp_path / "unused", f"import sys; {command}; sys.exit(1)") == 1
    else:
        lease = alibaba_plan.Lease.acquire()
        reviewer = "deepseek" if entry == "other-reviewer" else "alibaba_max"
        # Both phases are in the same output. Only the review phase reports a denial.
        output = json.dumps({
            "author_error": {"statusCode": 500},
            "iterations": [{"reviewer_error": {"statusCode": status}}],
        })
        try:
            assert plan_worker._report_alibaba_cooling(
                lease, output, author="alibaba_flash", reviewer=reviewer,
            ) is (entry == "worker")
        finally:
            lease.release()

    expected = ["/acquire"]
    should_cool = not entry.startswith(("other-", "bare-"))
    if should_cool:
        expected.append(f"/{lease_id}/cool")
    assert calls == [*expected, f"/{lease_id}/release"]

    job = {"id": "next", "required_capabilities": ["route:alibaba_flash"], "retry_count": 0}
    first = plan_worker._escalation_agent(job)
    assert first == "alibaba_flash"
    author, reviewer, lease = plan_worker._alibaba_launch_routes(job, job, first, "deepseek")
    if not should_cool:
        assert author == "alibaba_flash" and lease is not None
        lease.release()
    else:
        assert (author, reviewer, lease) == ("deepseek", "deepseek", None)


@pytest.mark.parametrize("notice", [
    "Account has been banned",
    "Your token plan is suspended",
    "429_spent_quota",
])
def test_alibaba_plan_stop_notices(notice):
    assert alibaba_plan.cooling_response({"message": notice})


def test_engine_plan_review_declines_before_running_driver(monkeypatch):
    from types import SimpleNamespace

    from hive.core import alibaba_plan
    from hive.engine.review import ZoderJudge

    monkeypatch.setattr(alibaba_plan, "post", lambda *args, **kwargs: None)
    monkeypatch.setattr(alibaba_plan.subprocess, "Popen", lambda *args, **kwargs: pytest.fail("driver launched"))
    judge = ZoderJudge()
    context = SimpleNamespace(
        route="alibaba_max", merge_base="base", workdir=".", env=None, timeout=30,
    )
    assert judge(context) is None
    assert judge.stderr_tail == "Alibaba plan slot unavailable"


@pytest.mark.parametrize("line, stderr, expected", [
    ("Error: OpenAI account has been banned", True, False),
    ("DashScope account has been banned", True, True),
    ('{"type":"error","error":{"code":"banned","provider":"openai"}}', False, False),
    ('{"type":"error","model":"alibaba_max","error":{"code":"banned"}}', False, True),
    ('{"type":"error","code":"429"}', False, True),
    ('{"type":"error","error":{"code":429}}', False, True),
    ('{"type":"error","code":"401","provider":"dashscope"}', False, True),
    ('{"type":"error","code":"401"}', False, False),
    ('{"type":"error","error":{"code":403,"provider":"openai"}}', False, False),
    ("HTTP 402 Payment Required", True, True),
    ("HTTP 429 Too Many Requests", True, True),
    ("Error: OpenAI HTTP 429", True, True),
    ("402", True, False),
    ("429", True, False),
])
def test_wrapper_attributes_bans_and_preserves_quota_diagnostics(line, stderr, expected):
    assert provider_slot.plan_error(line, stderr=stderr) is expected
