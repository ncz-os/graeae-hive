"""Deployer loop as code (control-plane work item 19, logjam 9).

The manual windowed restart procedure for the control host becomes a pure
planner plus an executor that only talks to the world through an injected
``Runner``. The planner turns a ``DeployState`` into an ordered list of
``Step`` objects with a tier each (automatic or needs_approval) and refuses
outright in the windows to avoid, during a build, and for kernel/image lanes.
The executor walks the steps, aborts on a merge conflict, restores the tree
without a restart when the import preflight fails, and rolls back to the
previous HEAD when the bus health check, the doctor log check or the key
read endpoints fail after a restart.

Everything is behind ``HIVE_LOOP_DEPLOYER_MODE`` (off | dry_run | live,
default off). ``dry_run`` prints the plan and records a decision row and
nothing else; ``live`` additionally requires the lane's ``auto_deploy`` flag
and an approval for needs_approval plans. Tests drive both paths with a fake
runner: no subprocess and no network.

CLI::

    python -m hive.cp.deployer plan --target <sha> --current <sha> [--json]
    python -m hive.cp.deployer run  --target <sha> --db <sqlite path> ...
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from datetime import time as dtime
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from hive.cp.lifecycle import create_schema

MODE_ENV = "HIVE_LOOP_DEPLOYER_MODE"
LOOP_NAME = "deployer"
ANNOUNCE_TOPIC = "orchestrator.coordination"
HEALTH_PATH = "/v1/hosts"
#: Read endpoints that must answer 2xx after a restart before a deploy counts.
KEY_READ_PATHS: tuple[str, ...] = ("/v1/hosts", "/v1/agents", "/v1/jobs?limit=1")
DEPLOY_REF_PREFIX = "refs/deploy/"
TRACEBACK_MARKER = "Traceback (most recent call last)"

AVOID_TIMEZONE = "America/New_York"
#: Local times to stay away from; each is padded by AVOID_HALF_WIDTH on both sides.
AVOID_CENTRES: tuple[dtime, ...] = (dtime(7, 30), dtime(18, 0))
AVOID_HALF_WIDTH = timedelta(minutes=30)

NEVER_DEPLOY_CLASSES = frozenset({"kernel", "image"})


class Mode(StrEnum):
    OFF = "off"
    DRY_RUN = "dry_run"
    LIVE = "live"


def mode_from_env(env: Mapping[str, str] | None = None) -> Mode:
    """Read the loop mode; anything unknown or unset fails closed to off."""
    source = os.environ if env is None else env
    raw = (source.get(MODE_ENV) or "off").strip().lower()
    try:
        return Mode(raw)
    except ValueError:
        return Mode.OFF


class Tier(StrEnum):
    """Mirrors hive.cp.disposition.Tier values without importing it."""

    AUTO = "automatic"
    APPROVAL = "needs_approval"


class OnFailure(StrEnum):
    ABORT = "abort"  # stop; the tree is untouched or the merge was aborted
    RESTORE_TREE = "restore_tree"  # git reset --hard to the previous HEAD, no restart
    ROLLBACK = "rollback"  # reset, restart bus, health, restart doctor


@dataclass(frozen=True)
class Lane:
    """The subset of a merge lane the deployer needs."""

    name: str
    repo_class: str = "normal"  # normal | kernel | image
    auto_deploy: bool = False  # live deploys only when true (default false)
    production: bool = False  # production bus: approval tier

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Lane:
        return cls(
            name=str(row.get("name") or row.get("lane") or ""),
            repo_class=str(row.get("repo_class") or row.get("class") or "normal"),
            auto_deploy=_truthy(row.get("auto_deploy")),
            production=_truthy(row.get("production")),
        )


def _truthy(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


@dataclass(frozen=True)
class DeployConfig:
    checkout: str  # the live checkout the services run from
    bus_url: str  # base URL of the bus, no trailing slash
    source: str  # bundle path or remote name to fetch the target from
    backup_dir: str  # where tarballs and rollback notes go
    venv_python: str = "python3"  # the service venv interpreter for the import preflight
    bus_service: str = "graeae-hive.service"
    #: The legacy doctor unit restarted after a deploy. Empty means "there is no
    #: doctor": zc-doctor was retired on 2026-11-08, so a deploy plan omits its
    #: restart and log steps instead of failing on a service that is not there.
    doctor_service: str = "graeae-doctor.service"
    from_urn: str = "urn:agent:orchestrator:control-plane:deployer"
    health_timeout_s: float = 120.0
    health_interval_s: float = 5.0
    command_timeout_s: float = 600.0
    verify_paths: tuple[str, ...] = KEY_READ_PATHS


@dataclass(frozen=True)
class DeployState:
    target_sha: str
    current_sha: str
    lane: Lane
    now: datetime  # timezone-aware
    build_in_progress: bool = False
    bus_idle: bool = False  # nobody else is active: skip the announcement
    job_id: str | None = None  # lifecycle row, when the deploy belongs to one


@dataclass(frozen=True)
class Step:
    name: str
    tier: Tier
    description: str
    argv: tuple[str, ...] = ()
    on_failure: OnFailure = OnFailure.ABORT

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "tier": self.tier.value,
            "description": self.description,
            "argv": list(self.argv),
            "on_failure": self.on_failure.value,
        }


class DeployRefused(Exception):
    """The planner will not produce a plan for this state."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def avoid_window_reason(now: datetime, tz_name: str = AVOID_TIMEZONE) -> str | None:
    """Return why ``now`` falls in a window to avoid, or None when it is clear."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    local = now.astimezone(ZoneInfo(tz_name))
    for centre in AVOID_CENTRES:
        for day_shift in (-1, 0, 1):
            centre_dt = datetime.combine(local.date() + timedelta(days=day_shift), centre, tzinfo=local.tzinfo)
            if abs(local - centre_dt) < AVOID_HALF_WIDTH:
                return f"inside the {centre:%H:%M} {tz_name} change window (local time {local:%H:%M})"
    return None


def _validate_sha(label: str, sha: str) -> str:
    sha = sha.strip().lower()
    if not (7 <= len(sha) <= 40) or any(c not in "0123456789abcdef" for c in sha):
        raise ValueError(f"{label} is not a commit sha: {sha!r}")
    return sha


def _stamp(now: datetime) -> str:
    return now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")


def backup_path(config: DeployConfig, state: DeployState) -> str:
    return str(Path(config.backup_dir) / f"hive-{state.current_sha[:12]}-{_stamp(state.now)}.tar.gz")


def note_path(config: DeployConfig, state: DeployState) -> str:
    return str(Path(config.backup_dir) / f"rollback-{_stamp(state.now)}.txt")


def deploy_ref(target_sha: str) -> str:
    return f"{DEPLOY_REF_PREFIX}{target_sha}"


def plan_deploy(state: DeployState, config: DeployConfig) -> list[Step]:
    """Pure planner: the ordered steps for this state, or DeployRefused.

    Returns an empty list when the checkout is already at the target.
    """
    target = _validate_sha("target_sha", state.target_sha)
    current = _validate_sha("current_sha", state.current_sha)
    lane = state.lane
    if lane.repo_class in NEVER_DEPLOY_CLASSES:
        raise DeployRefused(f"lane {lane.name!r} is a {lane.repo_class} lane; the deployer never deploys those")
    if state.build_in_progress:
        raise DeployRefused("a build is in progress; never deploy during a build")
    window = avoid_window_reason(state.now)
    if window:
        raise DeployRefused(window)
    if target == current or current.startswith(target) or target.startswith(current):
        return []

    tier = Tier.AUTO if (lane.auto_deploy and not lane.production) else Tier.APPROVAL
    ref = deploy_ref(target)
    steps: list[Step] = []
    if not state.bus_idle:
        steps.append(
            Step(
                "announce",
                Tier.AUTO,
                f"POST /v1/messages on {ANNOUNCE_TOPIC}: restart of the bus and doctor for {target[:12]}",
            )
        )
    steps.append(
        Step(
            "backup",
            Tier.AUTO,
            "file backup of the live checkout without .git and *.db",
            ("tar", "--exclude=.git", "--exclude=*.db", "-czf", backup_path(config, state), "-C", config.checkout, "."),
        )
    )
    steps.append(
        Step(
            "note_previous_head",
            Tier.AUTO,
            f"record previous HEAD {current[:12]} in {note_path(config, state)}",
        )
    )
    steps.append(
        Step(
            "fetch",
            Tier.AUTO,
            f"fetch {target[:12]} from {config.source} into {ref}",
            ("git", "fetch", "--no-tags", config.source, f"{target}:{ref}"),
        )
    )
    steps.append(
        Step(
            "merge",
            tier,
            "merge the temporary ref into the live checkout (local snapshot commits are kept); abort on conflict",
            ("git", "merge", "--no-edit", "-m", f"deploy: merge {target[:12]}", ref),
            OnFailure.ABORT,
        )
    )
    steps.append(
        Step(
            "preflight",
            Tier.AUTO,
            "import preflight in the service venv before any restart",
            (config.venv_python, "-c", "import agent_bus"),
            OnFailure.RESTORE_TREE,
        )
    )
    steps.append(
        Step(
            "restart_bus",
            tier,
            f"restart {config.bus_service}",
            ("systemctl", "restart", config.bus_service),
            OnFailure.ROLLBACK,
        )
    )
    steps.append(
        Step(
            "health_bus",
            tier,
            f"GET {HEALTH_PATH} returns 200 within {config.health_timeout_s:.0f}s",
            (),
            OnFailure.ROLLBACK,
        )
    )
    # The legacy zc-doctor was retired on 2026-11-08. A deploy only restarts and
    # reads that unit while the operator still names one (HIVE_CP_DEPLOY_DOCTOR_SERVICE,
    # into DeployConfig.doctor_service); unset means there is no doctor to restart.
    if _doctor_step_wanted(config):
        steps.append(
            Step(
                "restart_doctor",
                tier,
                f"restart {config.doctor_service}",
                ("systemctl", "restart", config.doctor_service),
                OnFailure.ROLLBACK,
            )
        )
        steps.append(
            Step(
                "doctor_logs",
                tier,
                "doctor logs of the last minute show no traceback",
                _doctor_logs_argv(config),
                OnFailure.ROLLBACK,
            )
        )
    steps.append(
        Step(
            "verify_reads",
            Tier.AUTO,
            "every key read endpoint answers 2xx: " + ", ".join(config.verify_paths),
            (),
            OnFailure.ROLLBACK,
        )
    )
    steps.append(Step("finish_note", Tier.AUTO, "append the outcome to the rollback note"))
    return steps


def _doctor_step_wanted(config: DeployConfig) -> bool:
    """Whether a deploy still restarts (and reads logs of) the legacy doctor unit.

    False when ``doctor_service`` is blank: the operator retired ``zc-doctor`` on
    2026-11-08, so a configuration without a doctor is complete, not broken.
    """
    return bool(str(config.doctor_service or "").strip())


def _doctor_logs_argv(config: DeployConfig) -> tuple[str, ...]:
    return ("journalctl", "-u", config.doctor_service, "--since", "1 minute ago", "--no-pager", "-o", "cat")


def plan_tier(steps: Sequence[Step]) -> Tier:
    return Tier.APPROVAL if any(s.tier is Tier.APPROVAL for s in steps) else Tier.AUTO


def format_plan(steps: Sequence[Step]) -> str:
    if not steps:
        return "nothing to deploy: the live checkout is already at the target\n"
    lines = [f"deploy plan ({plan_tier(steps).value}, {len(steps)} steps)"]
    for index, step in enumerate(steps, 1):
        lines.append(f"{index:2d}. [{step.tier.value:>14}] {step.name}: {step.description}")
        if step.argv:
            lines.append("      $ " + " ".join(step.argv))
        if step.on_failure is not OnFailure.ABORT:
            lines.append(f"      on failure: {step.on_failure.value}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# runner protocol and the real implementation


@dataclass(frozen=True)
class RunResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""

    @property
    def ok(self) -> bool:
        return self.returncode == 0


@dataclass(frozen=True)
class HttpResult:
    status: int  # 0 when the connection failed
    body: str = ""

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300


class Runner(Protocol):
    """Everything the executor is allowed to do to the world."""

    def run(self, argv: Sequence[str], *, cwd: str | None = None, timeout: float | None = None) -> RunResult: ...

    def http_get(self, url: str, *, timeout: float = 5.0) -> HttpResult: ...

    def http_post(self, url: str, body: Mapping[str, Any], *, timeout: float = 5.0) -> HttpResult: ...

    def now(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...

    def write_text(self, path: str, text: str, *, append: bool = False) -> None: ...


class SubprocessRunner:
    """The production runner: subprocess, urllib, the monotonic clock, files."""

    def run(self, argv: Sequence[str], *, cwd: str | None = None, timeout: float | None = None) -> RunResult:
        try:
            completed = subprocess.run(
                list(argv), cwd=cwd, capture_output=True, text=True, timeout=timeout, check=False
            )
        except subprocess.TimeoutExpired:
            return RunResult(124, "", f"timed out after {timeout}s")
        except OSError as exc:
            return RunResult(127, "", str(exc))
        return RunResult(completed.returncode, completed.stdout, completed.stderr)

    def http_get(self, url: str, *, timeout: float = 5.0) -> HttpResult:
        request = urllib.request.Request(url, method="GET")
        return self._send(request, timeout)

    def http_post(self, url: str, body: Mapping[str, Any], *, timeout: float = 5.0) -> HttpResult:
        data = json.dumps(dict(body)).encode()
        request = urllib.request.Request(url, data=data, method="POST", headers={"Content-Type": "application/json"})
        return self._send(request, timeout)

    @staticmethod
    def _send(request: urllib.request.Request, timeout: float) -> HttpResult:
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - operator-configured bus URL
                return HttpResult(response.status, response.read(4096).decode(errors="replace"))
        except urllib.error.HTTPError as exc:
            return HttpResult(exc.code, "")
        except (urllib.error.URLError, OSError, ValueError) as exc:
            return HttpResult(0, str(exc))

    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def write_text(self, path: str, text: str, *, append: bool = False) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("a" if append else "w", encoding="utf-8") as handle:
            handle.write(text)


# ---------------------------------------------------------------------------
# executor


@dataclass
class StepResult:
    step: str
    ok: bool
    detail: str = ""


@dataclass
class DeployReport:
    outcome: str  # off | refused | dry_run | deployed | aborted | restored | rolled_back | rollback_failed
    target_sha: str
    previous_sha: str
    tier: str = Tier.AUTO.value
    reason: str = ""
    steps: list[StepResult] = field(default_factory=list)
    rollback: list[StepResult] = field(default_factory=list)
    planned: list[str] = field(default_factory=list)

    @property
    def rolled_back(self) -> bool:
        return self.outcome in {"rolled_back", "rollback_failed"}

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class _StepFailed(Exception):
    def __init__(self, step: Step, detail: str) -> None:
        super().__init__(detail)
        self.step = step
        self.detail = detail


class Executor:
    """Runs a plan through a Runner. Holds no state between deploys."""

    def __init__(self, config: DeployConfig, runner: Runner) -> None:
        self.config = config
        self.runner = runner

    # -- public -------------------------------------------------------------

    def execute(self, steps: Sequence[Step], state: DeployState) -> DeployReport:
        report = DeployReport(
            outcome="deployed",
            target_sha=state.target_sha,
            previous_sha=state.current_sha,
            tier=plan_tier(steps).value,
            planned=[s.name for s in steps],
        )
        if not steps:
            report.outcome = "noop"
            report.reason = "already at target"
            return report
        for step in steps:
            try:
                detail = self._run_step(step, state)
            except _StepFailed as failure:
                report.steps.append(StepResult(step.name, False, failure.detail))
                report.reason = f"{step.name}: {failure.detail}"
                self._handle_failure(step, state, report)
                return report
            report.steps.append(StepResult(step.name, True, detail))
        return report

    # -- failure paths --------------------------------------------------------

    def _handle_failure(self, step: Step, state: DeployState, report: DeployReport) -> None:
        if step.on_failure is OnFailure.ABORT:
            report.outcome = "aborted"
            self._note(state, f"aborted at {step.name}: {report.reason}")
            return
        if step.on_failure is OnFailure.RESTORE_TREE:
            reset = self._git(state, "reset", "--hard", state.current_sha)
            report.rollback.append(StepResult("reset_hard", reset.ok, reset.stderr.strip() or reset.stdout.strip()))
            report.outcome = "restored" if reset.ok else "rollback_failed"
            self._note(state, f"restored tree to {state.current_sha} after {step.name} failed; no service restarted")
            return
        self.rollback(state, report)

    def rollback(self, state: DeployState, report: DeployReport) -> None:
        """git reset --hard to the previous HEAD, restart both services, re-check health."""
        results = report.rollback
        reset = self._git(state, "reset", "--hard", state.current_sha)
        results.append(StepResult("reset_hard", reset.ok, reset.stderr.strip() or reset.stdout.strip()))
        bus = self._systemctl_restart(self.config.bus_service)
        results.append(StepResult("restart_bus", bus.ok, bus.stderr.strip()))
        healthy, detail = self._poll_health()
        results.append(StepResult("health_bus", healthy, detail))
        if _doctor_step_wanted(self.config):
            doctor = self._systemctl_restart(self.config.doctor_service)
            results.append(StepResult("restart_doctor", doctor.ok, doctor.stderr.strip()))
            ok = reset.ok and bus.ok and healthy and doctor.ok
        else:
            # no doctor unit configured (retired 2026-11-08): the rollback's health check is the bus's
            ok = reset.ok and bus.ok and healthy
        report.outcome = "rolled_back" if ok else "rollback_failed"
        self._note(
            state,
            f"{report.outcome} to {state.current_sha} after {report.reason}"
            + ("" if ok else "; health still failing, operator attention needed"),
        )

    # -- steps ------------------------------------------------------------------

    def _run_step(self, step: Step, state: DeployState) -> str:
        handler = getattr(self, f"_step_{step.name}", None)
        if handler is None:
            raise _StepFailed(step, f"no executor for step {step.name!r}")
        return handler(step, state)

    def _step_announce(self, step: Step, state: DeployState) -> str:
        body = {
            "from_urn": self.config.from_urn,
            "to_urn": None,
            "topic": ANNOUNCE_TOPIC,
            "payload": {
                "kind": "deploy_restart",
                "lane": state.lane.name,
                "target_sha": state.target_sha,
                "previous_sha": state.current_sha,
                "services": [
                    name
                    for name in (self.config.bus_service, self.config.doctor_service)
                    if str(name or "").strip()
                ],
            },
        }
        result = self.runner.http_post(f"{self.config.bus_url}/v1/messages", body)
        if not result.ok:
            raise _StepFailed(step, f"announcement rejected with HTTP {result.status}")
        return f"HTTP {result.status}"

    def _step_backup(self, step: Step, state: DeployState) -> str:
        result = self.runner.run(step.argv, timeout=self.config.command_timeout_s)
        if not result.ok:
            raise _StepFailed(step, f"tar exited {result.returncode}: {result.stderr.strip()}")
        return backup_path(self.config, state)

    def _step_note_previous_head(self, step: Step, state: DeployState) -> str:
        path = note_path(self.config, state)
        self.runner.write_text(
            path,
            f"previous_head={state.current_sha}\ntarget={state.target_sha}\nlane={state.lane.name}\n"
            f"backup={backup_path(self.config, state)}\nrollback: git reset --hard {state.current_sha}\n",
        )
        return path

    def _step_fetch(self, step: Step, state: DeployState) -> str:
        result = self.runner.run(step.argv, cwd=self.config.checkout, timeout=self.config.command_timeout_s)
        if not result.ok:
            raise _StepFailed(step, f"git fetch exited {result.returncode}: {result.stderr.strip()}")
        resolved = self._git(state, "rev-parse", "--verify", f"{deploy_ref(state.target_sha)}^{{commit}}")
        sha = resolved.stdout.strip().lower()
        if not resolved.ok or not sha.startswith(state.target_sha.lower()):
            raise _StepFailed(step, f"fetched ref resolves to {sha or '?'} not {state.target_sha}")
        return sha

    def _step_merge(self, step: Step, state: DeployState) -> str:
        status = self._git(state, "status", "--porcelain", "--untracked-files=no")
        if not status.ok or status.stdout.strip():
            raise _StepFailed(step, "live checkout has uncommitted changes; refusing to merge")
        result = self.runner.run(step.argv, cwd=self.config.checkout, timeout=self.config.command_timeout_s)
        if not result.ok:
            self._git(state, "merge", "--abort")
            raise _StepFailed(step, f"merge conflict, aborted: {(result.stderr or result.stdout).strip()}")
        head = self._git(state, "rev-parse", "HEAD").stdout.strip()
        return f"HEAD now {head[:12]}"

    def _step_preflight(self, step: Step, state: DeployState) -> str:
        result = self.runner.run(step.argv, cwd=self.config.checkout, timeout=self.config.command_timeout_s)
        if not result.ok:
            raise _StepFailed(step, f"import agent_bus failed: {result.stderr.strip()[-400:]}")
        return "import agent_bus ok"

    def _step_restart_bus(self, step: Step, state: DeployState) -> str:
        result = self._systemctl_restart(self.config.bus_service)
        if not result.ok:
            raise _StepFailed(step, f"systemctl restart exited {result.returncode}: {result.stderr.strip()}")
        return "restarted"

    def _step_health_bus(self, step: Step, state: DeployState) -> str:
        healthy, detail = self._poll_health()
        if not healthy:
            raise _StepFailed(step, detail)
        return detail

    def _step_restart_doctor(self, step: Step, state: DeployState) -> str:
        result = self._systemctl_restart(self.config.doctor_service)
        if not result.ok:
            raise _StepFailed(step, f"systemctl restart exited {result.returncode}: {result.stderr.strip()}")
        return "restarted"

    def _step_doctor_logs(self, step: Step, state: DeployState) -> str:
        result = self.runner.run(step.argv, timeout=self.config.command_timeout_s)
        if not result.ok:
            raise _StepFailed(step, f"journalctl exited {result.returncode}: {result.stderr.strip()}")
        if TRACEBACK_MARKER in result.stdout:
            raise _StepFailed(step, "doctor logged a traceback in the last minute")
        return f"{len(result.stdout.splitlines())} log lines, no traceback"

    def _step_verify_reads(self, step: Step, state: DeployState) -> str:
        statuses = []
        for path in self.config.verify_paths:
            result = self.runner.http_get(f"{self.config.bus_url}{path}")
            statuses.append(f"{path} -> {result.status}")
            if not result.ok:
                raise _StepFailed(step, f"GET {path} returned {result.status}")
        return "; ".join(statuses)

    def _step_finish_note(self, step: Step, state: DeployState) -> str:
        self._note(state, f"deployed {state.target_sha}; previous HEAD {state.current_sha}")
        return note_path(self.config, state)

    # -- helpers --------------------------------------------------------------------

    def _git(self, state: DeployState, *args: str) -> RunResult:
        return self.runner.run(("git", *args), cwd=self.config.checkout, timeout=self.config.command_timeout_s)

    def _systemctl_restart(self, unit: str) -> RunResult:
        return self.runner.run(("systemctl", "restart", unit), timeout=self.config.command_timeout_s)

    def _poll_health(self) -> tuple[bool, str]:
        url = f"{self.config.bus_url}{HEALTH_PATH}"
        deadline = self.runner.now() + self.config.health_timeout_s
        last = HttpResult(0, "")
        attempts = 0
        while True:
            attempts += 1
            last = self.runner.http_get(url)
            if last.status == 200:
                return True, f"HTTP 200 after {attempts} attempt(s)"
            if self.runner.now() >= deadline:
                break
            self.runner.sleep(self.config.health_interval_s)
        return False, f"{HEALTH_PATH} not healthy after {attempts} attempt(s), last status {last.status}"

    def _note(self, state: DeployState, line: str) -> None:
        self.runner.write_text(note_path(self.config, state), f"{_stamp(state.now)} {line}\n", append=True)


# ---------------------------------------------------------------------------
# decisions and the loop entry point


def record_decision(
    connection: sqlite3.Connection,
    *,
    job_id: str | None,
    rule: str,
    action: str,
    tier: str,
    mode: Mode,
    inputs: Mapping[str, Any],
    outcome: Mapping[str, Any],
    created_at: float | None = None,
) -> str:
    """Append one replayable decision row to the control-plane decisions table."""
    create_schema(connection)
    decision_id = str(uuid.uuid4())
    connection.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            decision_id,
            job_id,
            LOOP_NAME,
            rule,
            action,
            tier,
            mode.value,
            json.dumps(dict(inputs), sort_keys=True),
            json.dumps(dict(outcome), sort_keys=True),
            time.time() if created_at is None else created_at,
        ),
    )
    connection.commit()
    return decision_id


def _state_inputs(state: DeployState) -> dict[str, Any]:
    return {
        "target_sha": state.target_sha,
        "current_sha": state.current_sha,
        "lane": asdict(state.lane),
        "now": state.now.isoformat(),
        "build_in_progress": state.build_in_progress,
        "bus_idle": state.bus_idle,
    }


def run_deployer(
    state: DeployState,
    config: DeployConfig,
    runner: Runner,
    connection: sqlite3.Connection | None,
    *,
    mode: Mode,
    approved: bool = False,
) -> DeployReport:
    """One tick of the deployer loop for one lane.

    off: nothing happens and nothing is recorded. dry_run: the plan is
    computed and recorded as a decision; the runner is never touched. live:
    the lane must have auto_deploy, a needs_approval plan must be approved,
    and then the executor runs the plan with automatic rollback.
    """
    if mode is Mode.OFF:
        return DeployReport("off", state.target_sha, state.current_sha, reason="loop mode is off")

    def decide(rule: str, action: str, tier: str, outcome: Mapping[str, Any]) -> None:
        if connection is not None:
            record_decision(
                connection,
                job_id=state.job_id,
                rule=rule,
                action=action,
                tier=tier,
                mode=mode,
                inputs=_state_inputs(state),
                outcome=outcome,
            )

    try:
        steps = plan_deploy(state, config)
    except DeployRefused as refusal:
        decide("deploy_refused", "wait", Tier.AUTO.value, {"refused": refusal.reason})
        return DeployReport("refused", state.target_sha, state.current_sha, reason=refusal.reason)

    tier = plan_tier(steps)
    planned = [s.name for s in steps]
    if mode is Mode.DRY_RUN:
        decide("deploy_planned", "deploy", tier.value, {"dry_run": True, "planned_steps": planned})
        return DeployReport(
            "dry_run", state.target_sha, state.current_sha, tier=tier.value, planned=planned, reason="dry_run"
        )

    if not state.lane.auto_deploy:
        reason = f"lane {state.lane.name!r} has auto_deploy=false"
        decide("lane_auto_deploy_off", "wait", tier.value, {"refused": reason})
        return DeployReport("refused", state.target_sha, state.current_sha, tier=tier.value, reason=reason)
    if tier is Tier.APPROVAL and not approved:
        reason = "plan needs approval and none was given"
        decide("approval_required", "ask_human", tier.value, {"refused": reason, "planned_steps": planned})
        return DeployReport("refused", state.target_sha, state.current_sha, tier=tier.value, reason=reason)

    report = Executor(config, runner).execute(steps, state)
    action = "rollback" if report.rolled_back else "deploy"
    decide("deploy_executed", action, tier.value, report.to_dict())
    return report


# ---------------------------------------------------------------------------
# CLI


def _parse_now(value: str | None) -> datetime:
    if not value:
        return datetime.now(tz=UTC)
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m hive.cp.deployer", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (("plan", "print the deploy plan"), ("run", "run one deployer tick under the loop mode")):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--target", required=True, help="commit sha to deploy")
        p.add_argument("--current", help="current HEAD of the live checkout (default: git rev-parse HEAD)")
        p.add_argument("--checkout", default=".", help="live checkout path")
        p.add_argument("--bus-url", default=os.environ.get("HIVE_URL", ""), help="bus base URL (default HIVE_URL)")
        p.add_argument("--source", default="origin", help="bundle path or remote to fetch the target from")
        p.add_argument("--backup-dir", default="backups", help="directory for tarballs and rollback notes")
        p.add_argument("--venv-python", default="python3", help="service venv interpreter for the import preflight")
        p.add_argument("--bus-service", default="graeae-hive.service")
        p.add_argument("--doctor-service", default="graeae-doctor.service")
        p.add_argument("--lane", default="doctor", help="lane name")
        p.add_argument("--lane-class", default="normal", help="normal | kernel | image")
        p.add_argument("--auto-deploy", action="store_true", help="the lane's auto_deploy flag")
        p.add_argument("--production", action="store_true", help="production bus lane (approval tier)")
        p.add_argument("--now", help="ISO-8601 time to plan for (default: now)")
        p.add_argument("--build-in-progress", action="store_true")
        p.add_argument("--bus-idle", action="store_true", help="skip the announcement")
        p.add_argument("--json", action="store_true", help="machine-readable output")
        if name == "run":
            p.add_argument("--db", help="SQLite database for decision rows")
            p.add_argument("--job-id", help="lifecycle row this deploy belongs to")
            p.add_argument("--approved", action="store_true", help="an operator approved a needs_approval plan")
    return parser


def _state_and_config(args: argparse.Namespace, runner: Runner) -> tuple[DeployState, DeployConfig]:
    config = DeployConfig(
        checkout=args.checkout,
        bus_url=args.bus_url.rstrip("/"),
        source=args.source,
        backup_dir=args.backup_dir,
        venv_python=args.venv_python,
        bus_service=args.bus_service,
        doctor_service=args.doctor_service,
    )
    current = args.current
    if not current:
        head = runner.run(("git", "rev-parse", "HEAD"), cwd=config.checkout, timeout=30)
        if not head.ok:
            raise SystemExit(f"cannot read HEAD of {config.checkout}: {head.stderr.strip()}")
        current = head.stdout.strip()
    lane = Lane(args.lane, args.lane_class, auto_deploy=args.auto_deploy, production=args.production)
    state = DeployState(
        target_sha=args.target,
        current_sha=current,
        lane=lane,
        now=_parse_now(args.now),
        build_in_progress=args.build_in_progress,
        bus_idle=args.bus_idle,
        job_id=getattr(args, "job_id", None),
    )
    return state, config


def main(argv: Sequence[str] | None = None, runner: Runner | None = None, out=None) -> int:
    out = sys.stdout if out is None else out
    runner = SubprocessRunner() if runner is None else runner
    args = _build_parser().parse_args(argv)
    state, config = _state_and_config(args, runner)

    if args.command == "plan":
        try:
            steps = plan_deploy(state, config)
        except DeployRefused as refusal:
            if args.json:
                out.write(json.dumps({"refused": refusal.reason}) + "\n")
            else:
                out.write(f"refused: {refusal.reason}\n")
            return 2
        if args.json:
            out.write(json.dumps({"tier": plan_tier(steps).value, "steps": [s.to_dict() for s in steps]}, indent=2))
            out.write("\n")
        else:
            out.write(format_plan(steps))
        return 0

    mode = mode_from_env()
    connection = sqlite3.connect(args.db) if args.db else None
    try:
        report = run_deployer(state, config, runner, connection, mode=mode, approved=args.approved)
    finally:
        if connection is not None:
            connection.close()
    if args.json:
        out.write(json.dumps(report.to_dict(), indent=2) + "\n")
    else:
        out.write(
            f"mode={mode.value} outcome={report.outcome}" + (f" reason={report.reason}" if report.reason else "") + "\n"
        )
        for result in report.steps:
            out.write(f"  {'ok ' if result.ok else 'FAIL'} {result.step}: {result.detail}\n")
        for result in report.rollback:
            out.write(f"  rollback {'ok ' if result.ok else 'FAIL'} {result.step}: {result.detail}\n")
    return 0 if report.outcome in {"off", "dry_run", "deployed", "noop"} else 1


if __name__ == "__main__":  # pragma: no cover - exercised through main() in tests
    sys.exit(main())
