"""The reaper's import-time defaults must not affect disk-pressure tests."""

import os
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
REAPER = "test_reaper_retention_release_20261103.py"
DISK_PRESSURE = "tests/cp/test_disk_pressure_port_20261111.py"


@pytest.mark.parametrize("files", [(REAPER, DISK_PRESSURE), (DISK_PRESSURE, REAPER)])
def test_reaper_and_disk_pressure_pass_in_either_order(files):
    env = os.environ.copy()
    for name in ("HIVE_URL", "HIVE_BUS_TOKEN", "HIVE_BUS_ADMIN_TOKEN"):
        env.pop(name, None)
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-p", "no:xdist", *files],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
