"""Deployer loop tests: planner, executor, rollback, modes and CLI.

Every test drives the executor through a scripted fake runner: no
subprocess, no network, no clock. The only file system use is pytest's
tmp_path for the SQLite decisions database.
"""

from __future__ import annotations

import io
import json
import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from hive.cp import deployer
from hive.cp.deployer import (
    ANNOUNCE_TOPIC,
    DeployConfig,
    DeployRefused,
    DeployState,
    Executor,
    HttpResult,
    Lane,
    Mode,
    OnFailure,
    RunResult,
    Tier,
    avoid_window_reason,
    format_plan,
    mode_from_env,
    plan_deploy,
    run_deployer,
)

PREVIOUS = "1111111111111111111111111111111111111111"
TARGET = "2222222222222222222222222222222222222222"
NY = ZoneInfo("America/New_York")
# A Tuesday at 13:00 New York, well clear of both windows.
CLEAR_TIME = datetime(2026, 11, 3, 13, 0, tzinfo=NY)

CONFIG = DeployConfig(
    checkout="/srv/hive/checkout",
    bus_url="http://bus.example.invalid:5005",
    source="/srv/hive/incoming/target.bundle",
    backup_dir="/srv/hive/backups",
    venv_python="/srv/hive/venv/bin/python",
    health_timeout_s=30.0,
    health_interval_s=5.0,
)
DOCTOR_LANE = Lane("doctor", auto_deploy=True)


class FakeRunner:
    """Scripted runner. Records every call; answers from small rule tables."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.files: dict[str, str] = {}
        self.clock = 0.0
        # argv prefix -> RunResult (first matching prefix wins, longest first)
        self.run_rules: dict[tuple[str, ...], RunResult] = {}
        # url path -> list of HttpResult consumed in order (last one repeats)
        self.get_rules: dict[str, list[HttpResult]] = {}
        self.post_status = 200

    # scripting helpers
    def fail(self, *prefix: str, returncode: int = 1, stderr: str = "boom", stdout: str = "") -> None:
        self.run_rules[prefix] = RunResult(returncode, stdout, stderr)

    def answer(self, *prefix: str, stdout: str) -> None:
        self.run_rules[prefix] = RunResult(0, stdout, "")

    def http(self, path: str, *statuses: int) -> None:
        self.get_rules[path] = [HttpResult(s) for s in statuses]

    # Runner protocol
    def run(self, argv: Sequence[str], *, cwd: str | None = None, timeout: float | None = None) -> RunResult:
        argv = tuple(argv)
        self.calls.append(("run", argv, cwd))
        for prefix in sorted(self.run_rules, key=len, reverse=True):
            if argv[: len(prefix)] == prefix:
                return self.run_rules[prefix]
        if argv[:2] == ("git", "rev-parse"):
            return RunResult(0, TARGET + "\n", "")
        if argv[:2] == ("git", "status"):
            return RunResult(0, "", "")
        return RunResult(0, "", "")

    def http_get(self, url: str, *, timeout: float = 5.0) -> HttpResult:
        self.calls.append(("get", url))
        path = url.split("5005", 1)[1]
        queue = self.get_rules.get(path)
        if not queue:
            return HttpResult(200, "{}")
        return queue.pop(0) if len(queue) > 1 else queue[0]

    def http_post(self, url: str, body, *, timeout: float = 5.0) -> HttpResult:
        self.calls.append(("post", url, dict(body)))
        return HttpResult(self.post_status, "{}")

    def now(self) -> float:
        return self.clock

    def sleep(self, seconds: float) -> None:
        self.calls.append(("sleep", seconds))
        self.clock += seconds

    def write_text(self, path: str, text: str, *, append: bool = False) -> None:
        self.calls.append(("write", path, append))
        self.files[path] = (self.files.get(path, "") if append else "") + text

    # inspection helpers
    def runs(self) -> list[tuple[str, ...]]:
        return [c[1] for c in self.calls if c[0] == "run"]

    def restarts(self) -> list[str]:
        return [argv[2] for argv in self.runs() if argv[:2] == ("systemctl", "restart")]

    def posts(self) -> list[dict]:
        return [c[2] for c in self.calls if c[0] == "post"]


def state(**overrides) -> DeployState:
    base = {"target_sha": TARGET, "current_sha": PREVIOUS, "lane": DOCTOR_LANE, "now": CLEAR_TIME}
    base.update(overrides)
    return DeployState(**base)


def step_names(steps) -> list[str]:
    return [s.name for s in steps]


# ---------------------------------------------------------------------------
# planner


def test_plan_lists_the_manual_procedure_in_order():
    steps = plan_deploy(state(), CONFIG)
    assert step_names(steps) == [
        "announce",
        "backup",
        "note_previous_head",
        "fetch",
        "merge",
        "preflight",
        "restart_bus",
        "health_bus",
        "restart_doctor",
        "doctor_logs",
        "verify_reads",
        "finish_note",
    ]
    by_name = {s.name: s for s in steps}
    assert by_name["backup"].argv[:3] == ("tar", "--exclude=.git", "--exclude=*.db")
    assert by_name["fetch"].argv == ("git", "fetch", "--no-tags", CONFIG.source, f"{TARGET}:refs/deploy/{TARGET}")
    assert "--ff-only" not in by_name["merge"].argv and "reset" not in by_name["merge"].argv
    assert by_name["preflight"].argv == (CONFIG.venv_python, "-c", "import agent_bus")
    assert by_name["merge"].on_failure is OnFailure.ABORT
    assert by_name["preflight"].on_failure is OnFailure.RESTORE_TREE
    assert all(by_name[n].on_failure is OnFailure.ROLLBACK for n in ("health_bus", "doctor_logs", "verify_reads"))
    # preflight comes before any restart
    assert step_names(steps).index("preflight") < step_names(steps).index("restart_bus")


def test_doctor_lane_with_auto_deploy_is_fully_automatic():
    steps = plan_deploy(state(), CONFIG)
    assert {s.tier for s in steps} == {Tier.AUTO}
    assert deployer.plan_tier(steps) is Tier.AUTO


def test_production_bus_lane_needs_approval_for_the_mutating_steps():
    steps = plan_deploy(state(lane=Lane("bus", auto_deploy=True, production=True)), CONFIG)
    by_name = {s.name: s for s in steps}
    assert by_name["merge"].tier is Tier.APPROVAL
    assert by_name["restart_bus"].tier is Tier.APPROVAL
    assert by_name["backup"].tier is Tier.AUTO
    assert deployer.plan_tier(steps) is Tier.APPROVAL


def test_plan_skips_the_announcement_when_the_bus_is_idle():
    assert "announce" not in step_names(plan_deploy(state(bus_idle=True), CONFIG))
    assert "announce" in step_names(plan_deploy(state(bus_idle=False), CONFIG))


@pytest.mark.parametrize(
    "when",
    [
        datetime(2026, 11, 3, 7, 30, tzinfo=NY),
        datetime(2026, 11, 3, 7, 5, tzinfo=NY),
        datetime(2026, 11, 3, 7, 55, tzinfo=NY),
        datetime(2026, 11, 3, 18, 0, tzinfo=NY),
        datetime(2026, 11, 3, 18, 25, tzinfo=NY),
        # 23:00 UTC on 3 Nov 2026 is 18:00 New York (standard time)
        datetime(2026, 11, 3, 23, 0, tzinfo=UTC),
    ],
)
def test_quiet_window_refusal(when):
    with pytest.raises(DeployRefused) as excinfo:
        plan_deploy(state(now=when), CONFIG)
    assert "America/New_York" in excinfo.value.reason


@pytest.mark.parametrize(
    "when",
    [
        datetime(2026, 11, 3, 6, 59, tzinfo=NY),
        datetime(2026, 11, 3, 8, 1, tzinfo=NY),
        datetime(2026, 11, 3, 17, 29, tzinfo=NY),
        datetime(2026, 11, 3, 18, 31, tzinfo=NY),
        datetime(2026, 11, 3, 2, 0, tzinfo=NY),
    ],
)
def test_times_outside_the_windows_are_allowed(when):
    assert avoid_window_reason(when) is None
    assert plan_deploy(state(now=when), CONFIG)


def test_naive_datetimes_are_rejected():
    with pytest.raises(ValueError):
        avoid_window_reason(datetime(2026, 11, 3, 13, 0))


def test_plan_refuses_during_a_build():
    with pytest.raises(DeployRefused, match="build"):
        plan_deploy(state(build_in_progress=True), CONFIG)


@pytest.mark.parametrize("repo_class", ["kernel", "image"])
def test_plan_never_deploys_kernel_or_image_lanes(repo_class):
    with pytest.raises(DeployRefused, match=repo_class):
        plan_deploy(state(lane=Lane("firmware", repo_class=repo_class, auto_deploy=True)), CONFIG)


def test_plan_is_empty_when_already_at_target():
    assert plan_deploy(state(current_sha=TARGET), CONFIG) == []
    assert plan_deploy(state(current_sha=TARGET[:12]), CONFIG) == []
    assert "nothing to deploy" in format_plan([])


def test_plan_rejects_non_sha_targets():
    with pytest.raises(ValueError):
        plan_deploy(state(target_sha="main"), CONFIG)


def test_lane_from_row_parses_flags():
    lane = Lane.from_row({"name": "doctor", "class": "normal", "auto_deploy": "1", "production": 0})
    assert lane == Lane("doctor", "normal", auto_deploy=True, production=False)
    assert Lane.from_row({"name": "x"}).auto_deploy is False


def test_mode_from_env_defaults_off_and_unknown_values_fail_closed():
    assert mode_from_env({}) is Mode.OFF
    assert mode_from_env({"HIVE_LOOP_DEPLOYER_MODE": "live"}) is Mode.LIVE
    assert mode_from_env({"HIVE_LOOP_DEPLOYER_MODE": " Dry_Run "}) is Mode.DRY_RUN
    assert mode_from_env({"HIVE_LOOP_DEPLOYER_MODE": "yes"}) is Mode.OFF


# ---------------------------------------------------------------------------
# executor: happy path


def test_happy_path_runs_every_step_and_writes_the_note():
    runner = FakeRunner()
    runner.answer("journalctl", stdout="doctor started\npolling\n")
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())

    assert report.outcome == "deployed"
    assert [r.step for r in report.steps] == report.planned
    assert all(r.ok for r in report.steps)
    assert report.rollback == []

    posts = runner.posts()
    assert len(posts) == 1 and posts[0]["topic"] == ANNOUNCE_TOPIC
    assert posts[0]["payload"]["target_sha"] == TARGET
    assert runner.restarts() == [CONFIG.bus_service, CONFIG.doctor_service]
    tar = next(a for a in runner.runs() if a[0] == "tar")
    assert "--exclude=.git" in tar and "--exclude=*.db" in tar
    # the temporary ref is verified before merging and the merge is not a blind fast-forward
    assert ("git", "rev-parse", "--verify", f"refs/deploy/{TARGET}^{{commit}}") in runner.runs()
    assert any(a[:2] == ("git", "merge") and "--no-edit" in a for a in runner.runs())
    assert not any(a[:2] == ("git", "reset") for a in runner.runs())

    note = next(text for path, text in runner.files.items() if "rollback-" in path)
    assert f"previous_head={PREVIOUS}" in note
    assert f"deployed {TARGET}" in note
    gets = [c[1] for c in runner.calls if c[0] == "get"]
    assert any(url.endswith("/v1/hosts") for url in gets)
    assert any(url.endswith("/v1/jobs?limit=1") for url in gets)


# ---------------------------------------------------------------------------
# executor: failure paths


def test_merge_conflict_aborts_before_preflight_or_restart():
    runner = FakeRunner()
    runner.fail("git", "merge", "--no-edit", stderr="CONFLICT (content): Merge conflict in agent_bus.py")
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())

    assert report.outcome == "aborted"
    assert "conflict" in report.reason.lower()
    assert ("git", "merge", "--abort") in runner.runs()
    assert runner.restarts() == []
    assert not any(a[-1] == "import agent_bus" for a in runner.runs())
    assert not any(a[:2] == ("git", "reset") for a in runner.runs())


def test_dirty_live_checkout_refuses_to_merge():
    runner = FakeRunner()
    runner.answer("git", "status", stdout=" M hive/bus/app.py\n")
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())
    assert report.outcome == "aborted"
    assert "uncommitted" in report.reason
    assert not any(a[:2] == ("git", "merge") for a in runner.runs())


def test_fetched_ref_that_is_not_the_target_aborts():
    runner = FakeRunner()
    runner.answer("git", "rev-parse", "--verify", stdout="3333333333333333333333333333333333333333\n")
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())
    assert report.outcome == "aborted"
    assert report.steps[-1].step == "fetch"
    assert runner.restarts() == []


def test_import_preflight_failure_restores_the_tree_without_a_restart():
    runner = FakeRunner()
    runner.fail(CONFIG.venv_python, "-c", "import agent_bus", stderr="ModuleNotFoundError: No module named 'x'")
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())

    assert report.outcome == "restored"
    assert report.steps[-1].step == "preflight" and not report.steps[-1].ok
    assert runner.restarts() == []
    assert ("git", "reset", "--hard", PREVIOUS) in runner.runs()
    assert [r.step for r in report.rollback] == ["reset_hard"]
    assert not any(c[0] == "get" for c in runner.calls)


def test_health_failure_rolls_back_and_restarts_again():
    runner = FakeRunner()
    runner.http("/v1/hosts", 502, 502, 502, 502, 502, 502, 502, 502, 200)
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())

    assert report.outcome == "rolled_back"
    failed = [r for r in report.steps if not r.ok]
    assert [r.step for r in failed] == ["health_bus"]
    # bounded polling: 30s timeout at 5s intervals is 7 attempts (6 sleeps) before giving up
    reset_at = runner.calls.index(("run", ("git", "reset", "--hard", PREVIOUS), CONFIG.checkout))
    before_reset = runner.calls[:reset_at]
    assert len([c for c in before_reset if c[0] == "sleep"]) == 6
    assert len([c for c in before_reset if c[0] == "get" and c[1].endswith("/v1/hosts")]) == 7
    assert ("git", "reset", "--hard", PREVIOUS) in runner.runs()
    assert runner.restarts() == [CONFIG.bus_service, CONFIG.bus_service, CONFIG.doctor_service]
    assert [r.step for r in report.rollback] == ["reset_hard", "restart_bus", "health_bus", "restart_doctor"]
    assert all(r.ok for r in report.rollback)
    note = next(text for path, text in runner.files.items() if "rollback-" in path)
    assert "rolled_back" in note and PREVIOUS in note


def test_health_still_failing_after_rollback_is_reported_for_the_operator():
    runner = FakeRunner()
    runner.http("/v1/hosts", 500)
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())
    assert report.outcome == "rollback_failed"
    health = [r for r in report.rollback if r.step == "health_bus"]
    assert health and not health[0].ok
    note = next(text for path, text in runner.files.items() if "rollback-" in path)
    assert "operator attention" in note


def test_doctor_traceback_in_the_last_minute_rolls_back():
    runner = FakeRunner()
    runner.answer(
        "journalctl",
        stdout="doctor started\nTraceback (most recent call last):\n  File x\nKeyError: 'jobs'\n",
    )
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())

    assert report.outcome == "rolled_back"
    assert report.steps[-1].step == "doctor_logs" and "traceback" in report.steps[-1].detail
    journal = next(a for a in runner.runs() if a[0] == "journalctl")
    assert journal[journal.index("--since") : journal.index("--since") + 2] == ("--since", "1 minute ago")
    assert ("git", "reset", "--hard", PREVIOUS) in runner.runs()
    assert runner.restarts() == [CONFIG.bus_service, CONFIG.doctor_service, CONFIG.bus_service, CONFIG.doctor_service]


def test_non_2xx_on_a_key_read_endpoint_rolls_back():
    runner = FakeRunner()
    runner.http("/v1/jobs?limit=1", 503)
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())
    assert report.outcome == "rolled_back"
    assert report.steps[-1].step == "verify_reads"
    assert "/v1/jobs?limit=1" in report.steps[-1].detail


def test_rejected_announcement_aborts_before_touching_the_checkout():
    runner = FakeRunner()
    runner.post_status = 401
    report = Executor(CONFIG, runner).execute(plan_deploy(state(), CONFIG), state())
    assert report.outcome == "aborted"
    assert runner.runs() == []


def test_already_at_target_is_a_noop():
    runner = FakeRunner()
    report = Executor(CONFIG, runner).execute([], state(current_sha=TARGET))
    assert report.outcome == "noop"
    assert runner.calls == []


# ---------------------------------------------------------------------------
# loop modes and decisions


@pytest.fixture
def db():
    connection = sqlite3.connect(":memory:")
    yield connection
    connection.close()


def decisions(connection):
    rows = connection.execute(
        "SELECT rule, action, tier, mode, outcome_json FROM decisions ORDER BY created_at"
    ).fetchall()
    return [(r[0], r[1], r[2], r[3], json.loads(r[4])) for r in rows]


def test_off_mode_does_nothing_and_records_nothing(db):
    runner = FakeRunner()
    report = run_deployer(state(), CONFIG, runner, db, mode=Mode.OFF)
    assert report.outcome == "off"
    assert runner.calls == []
    assert db.execute("SELECT count(*) FROM sqlite_master WHERE name='decisions'").fetchone()[0] == 0


def test_dry_run_is_side_effect_free_and_records_one_decision(db):
    runner = FakeRunner()
    report = run_deployer(state(), CONFIG, runner, db, mode=Mode.DRY_RUN)

    assert report.outcome == "dry_run"
    assert report.planned[0] == "announce" and report.planned[-1] == "finish_note"
    assert runner.calls == []
    assert runner.files == {}
    rows = decisions(db)
    assert len(rows) == 1
    rule, action, tier, mode, outcome = rows[0]
    assert (rule, action, tier, mode) == ("deploy_planned", "deploy", "automatic", "dry_run")
    assert outcome["dry_run"] is True and outcome["planned_steps"] == report.planned


def test_dry_run_records_a_refusal_in_the_quiet_window(db):
    runner = FakeRunner()
    report = run_deployer(state(now=datetime(2026, 11, 3, 18, 0, tzinfo=NY)), CONFIG, runner, db, mode=Mode.DRY_RUN)
    assert report.outcome == "refused"
    assert runner.calls == []
    assert decisions(db)[0][:2] == ("deploy_refused", "wait")


def test_live_requires_the_lane_auto_deploy_flag(db):
    runner = FakeRunner()
    report = run_deployer(state(lane=Lane("doctor")), CONFIG, runner, db, mode=Mode.LIVE)
    assert report.outcome == "refused"
    assert "auto_deploy" in report.reason
    assert runner.calls == []
    assert decisions(db)[0][0] == "lane_auto_deploy_off"


def test_live_never_deploys_kernel_lanes_even_with_auto_deploy(db):
    runner = FakeRunner()
    report = run_deployer(
        state(lane=Lane("kernel", repo_class="kernel", auto_deploy=True)), CONFIG, runner, db, mode=Mode.LIVE
    )
    assert report.outcome == "refused"
    assert runner.calls == []


def test_live_approval_tier_waits_for_an_approval(db):
    runner = FakeRunner()
    lane = Lane("bus", auto_deploy=True, production=True)
    report = run_deployer(state(lane=lane), CONFIG, runner, db, mode=Mode.LIVE)
    assert report.outcome == "refused"
    assert runner.calls == []
    assert decisions(db)[0][:3] == ("approval_required", "ask_human", "needs_approval")

    approved = run_deployer(state(lane=lane), CONFIG, FakeRunner(), db, mode=Mode.LIVE, approved=True)
    assert approved.outcome == "deployed"


def test_live_doctor_lane_deploys_and_records_the_report(db):
    runner = FakeRunner()
    report = run_deployer(state(job_id="job-1"), CONFIG, runner, db, mode=Mode.LIVE)
    assert report.outcome == "deployed"
    assert runner.restarts() == [CONFIG.bus_service, CONFIG.doctor_service]
    rule, action, tier, mode, outcome = decisions(db)[0]
    assert (rule, action, mode) == ("deploy_executed", "deploy", "live")
    assert outcome["outcome"] == "deployed"
    assert db.execute("SELECT job_id FROM decisions").fetchone()[0] == "job-1"


def test_live_rollback_is_recorded_as_a_rollback_decision(db):
    runner = FakeRunner()
    runner.http("/v1/hosts", 500)
    report = run_deployer(state(), CONFIG, runner, db, mode=Mode.LIVE)
    assert report.rolled_back
    assert decisions(db)[0][1] == "rollback"


# ---------------------------------------------------------------------------
# CLI


def cli(*argv, runner=None):
    out = io.StringIO()
    code = deployer.main(list(argv), runner=runner or FakeRunner(), out=out)
    return code, out.getvalue()


def test_cli_plan_prints_the_steps():
    code, text = cli(
        "plan", "--target", TARGET, "--current", PREVIOUS, "--now", CLEAR_TIME.isoformat(), "--auto-deploy"
    )
    assert code == 0
    assert "deploy plan (automatic, 12 steps)" in text
    assert "1. [     automatic] announce" in text
    assert "import agent_bus" in text


def test_cli_plan_json_lists_tiers_and_argv():
    code, text = cli("plan", "--target", TARGET, "--current", PREVIOUS, "--now", CLEAR_TIME.isoformat(), "--json")
    assert code == 0
    payload = json.loads(text)
    assert payload["tier"] == "needs_approval"  # no --auto-deploy: approval tier
    assert [s["name"] for s in payload["steps"]][:2] == ["announce", "backup"]


def test_cli_plan_reads_head_through_the_runner_when_current_is_omitted():
    runner = FakeRunner()
    runner.answer("git", "rev-parse", "HEAD", stdout=PREVIOUS + "\n")
    code, text = cli("plan", "--target", TARGET, "--now", CLEAR_TIME.isoformat(), runner=runner)
    assert code == 0
    assert runner.runs() == [("git", "rev-parse", "HEAD")]
    assert PREVIOUS[:12] in text


def test_cli_plan_refusal_exits_2():
    code, text = cli("plan", "--target", TARGET, "--current", PREVIOUS, "--now", "2026-11-03T07:30:00-05:00")
    assert code == 2
    assert text.startswith("refused:")


def test_cli_run_defaults_to_off(monkeypatch, tmp_path):
    monkeypatch.delenv("HIVE_LOOP_DEPLOYER_MODE", raising=False)
    runner = FakeRunner()
    code, text = cli("run", "--target", TARGET, "--current", PREVIOUS, "--db", str(tmp_path / "cp.db"), runner=runner)
    assert code == 0
    assert "outcome=off" in text
    assert runner.calls == []


def test_cli_run_dry_run_writes_only_a_decision(monkeypatch, tmp_path):
    monkeypatch.setenv("HIVE_LOOP_DEPLOYER_MODE", "dry_run")
    runner = FakeRunner()
    db_path = tmp_path / "cp.db"
    code, text = cli(
        "run",
        "--target",
        TARGET,
        "--current",
        PREVIOUS,
        "--db",
        str(db_path),
        "--now",
        CLEAR_TIME.isoformat(),
        "--auto-deploy",
        "--json",
        runner=runner,
    )
    assert code == 0
    assert json.loads(text)["outcome"] == "dry_run"
    assert runner.calls == []
    with sqlite3.connect(db_path) as connection:
        assert connection.execute("SELECT count(*) FROM decisions").fetchone()[0] == 1
