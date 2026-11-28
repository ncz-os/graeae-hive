"""The bus reports the package's version (2026-11-12): ``/health`` and the app said 0.1.0 while the wheel was 0.2.0."""

from __future__ import annotations

import tomllib
from pathlib import Path

import hive

ROOT = Path(__file__).resolve().parents[1]


def test_the_package_version_is_the_pyproject_version():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert hive.__version__ == project["version"]


def test_the_bus_reports_the_package_version():
    from hive.bus import app as bus_app
    from hive.bus.routers import system

    assert bus_app.app.version == hive.__version__
    source = (ROOT / "hive" / "bus" / "routers" / "system.py").read_text()
    assert '"version": hive.__version__' in source and '"0.1.0"' not in source
    assert system.health is not None
