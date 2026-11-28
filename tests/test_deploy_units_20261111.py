"""The tracked systemd units are consistent (2026-11-11 audit H8, M18-M20).

Units are text: parsed with configparser and asserted, so a drift between the
bus template, its read-worker drop-ins, the control-plane runner and the
multiprocess environment fails here instead of on the production host.
"""

from __future__ import annotations

import configparser
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "deploy"


def _unit(path: Path) -> configparser.RawConfigParser:
    cp = configparser.RawConfigParser(strict=False, delimiters=("=",), interpolation=None)
    cp.optionxform = str  # systemd keys are case-sensitive
    cp.read_string(path.read_text())
    return cp


BUS = _unit(DEPLOY / "systemd" / "graeae-hive@.service")
RUNNER = _unit(DEPLOY / "hive-cp-runner.service")
NOTIFIER = _unit(DEPLOY / "systemd" / "graeae-hive-failed@.service")
MONITOR = _unit(DEPLOY / "upstream-monitor.service")


def test_bus_restarts_on_failure_with_a_stepped_delay_and_a_wide_start_limit():
    svc, unit = BUS["Service"], BUS["Unit"]
    assert svc["Restart"] == "on-failure"
    assert float(svc["RestartSec"]) >= 2
    assert int(svc["RestartSteps"]) >= 3
    assert float(svc["RestartMaxDelaySec"]) >= 30
    assert int(unit["StartLimitIntervalSec"]) >= 300
    assert int(unit["StartLimitBurst"]) <= 5


def test_bus_failure_fires_the_notifier_unit():
    assert BUS["Unit"]["OnFailure"] == "graeae-hive-failed@%i.service"
    assert NOTIFIER["Service"]["Type"] == "oneshot"
    assert "systemd-cat" in NOTIFIER["Service"]["ExecStart"]
    assert "graeae-hive-failed" in NOTIFIER["Service"]["ExecStart"]


def test_runner_orders_after_the_real_bus_unit_and_has_a_start_limit():
    after = RUNNER["Unit"]["After"].split()
    assert "graeae-hive@5005.service" in after
    assert "hive-bus.service" not in after
    assert int(RUNNER["Unit"]["StartLimitIntervalSec"]) >= 300
    assert int(RUNNER["Unit"]["StartLimitBurst"]) <= 5
    assert "hive-bus.service" not in MONITOR["Unit"]["After"].split()
    assert "graeae-hive@5005.service" in MONITOR["Unit"]["After"].split()


def test_bus_and_runner_agree_on_user_interpreter_and_working_directory():
    b, r = BUS["Service"], RUNNER["Service"]
    assert (b["User"], b["Group"]) == (r["User"], r["Group"])
    assert b["WorkingDirectory"] == r["WorkingDirectory"]
    assert b["ExecStart"].split()[0] == r["ExecStart"].split()[0]


def test_multiprocess_env_matches_the_shipped_drop_ins():
    env = (DEPLOY / "multiprocess.env.example").read_text()
    active = re.findall(r"^HIVE_BUS_WORKERS=(\d+)\s*$", env, re.M)
    assert active == ["5"], active
    dropins = sorted(p.parent.name for p in (DEPLOY / "systemd").glob("graeae-hive@*.service.d/role.conf"))
    assert len(dropins) == 5, dropins
    roles = {}
    for conf in (DEPLOY / "systemd").glob("graeae-hive@*.service.d/role.conf"):
        roles[conf.parent.name] = _unit(conf)["Service"]["Environment"]
    assert roles["graeae-hive@5005.service.d"] == "HIVE_BUS_ROLE=primary"
    assert sum(1 for v in roles.values() if v == "HIVE_BUS_ROLE=read") == 4


def test_no_fleet_host_names_or_addresses_in_units():
    for path in [
        *(DEPLOY / "systemd").glob("*.service"),
        DEPLOY / "hive-cp-runner.service",
        DEPLOY / "upstream-monitor.service",
    ]:
        text = path.read_text()
        assert not re.search(r"192\.168\.\d+\.\d+", text), path
