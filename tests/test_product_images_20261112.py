"""The wheel and the four product images (PRODUCT-RELEASE-PLAN-20261111 5.1): what the build relies on.

The image build itself runs on the build host (``deploy/images/build.sh``); these pin the tree it builds
from: every package and every data file the code reads is in the wheel, each image installs that wheel
(or, for the worker, the rollout line's files, until the thin worker lands), the engine has exactly one
Containerfile, and the scripts parse.
"""

from __future__ import annotations

import fnmatch
import subprocess
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
IMAGES = ROOT / "deploy" / "images"
NAMES = ("hive-bus", "hive-control-plane", "hive-engine", "hive-worker")


def _pyproject():
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


def _tracked(prefix: str) -> list[str]:
    out = subprocess.run(["git", "-C", str(ROOT), "ls-files", prefix], capture_output=True, text=True, check=True)
    return [line for line in out.stdout.splitlines() if line]


def test_every_package_under_hive_is_in_the_wheel():
    packaged = set(_pyproject()["tool"]["setuptools"]["packages"])
    found = {".".join(Path(path).parent.parts) for path in _tracked("hive") if path.endswith("/__init__.py")}
    found.add("hive")
    assert found <= packaged, sorted(found - packaged)


def test_every_data_file_the_core_reads_is_package_data():
    patterns = _pyproject()["tool"]["setuptools"]["package-data"]["hive.core"]
    data = [p[len("hive/core/") :] for p in _tracked("hive/core") if not p.endswith(".py")]
    assert data
    missing = [
        p for p in data if not any(fnmatch.fnmatch(p, pat) and pat.count("/") == p.count("/") for pat in patterns)
    ]
    assert missing == []


@pytest.mark.parametrize("name", NAMES)
def test_each_image_has_its_containerfile_and_a_pinnable_base(name):
    text = (IMAGES / f"{name}.Containerfile").read_text()
    assert "ARG PYTHON_IMAGE=" in text and "FROM ${PYTHON_IMAGE}" in text
    assert "USER " in text, "no image runs as root"
    if name == "hive-worker":
        assert "COPY worker/ /opt/graeae/" in text
    else:
        assert "COPY wheel/ /tmp/wheel/" in text and "/tmp/wheel/*.whl" in text


def test_the_engine_has_one_containerfile():
    from hive.engine import container

    assert (ROOT / container.CONTAINERFILE).is_file()
    assert not (ROOT / "hive" / "engine" / "container" / "Containerfile").exists()
    assert container.IMAGE == "localhost/hive-engine"


@pytest.mark.parametrize("script", ["deploy/images/build.sh", "deploy/compose/scratch-smoke.sh"])
def test_the_scripts_parse(script):
    subprocess.run(["sh", "-n", str(ROOT / script)], check=True)


def test_the_scratch_environment_is_its_own():
    text = (ROOT / "deploy" / "compose" / "hive.yaml").read_text()
    for service in ("postgres:", "hive-bus:", "hive-control-plane:", "hive-engine-selftest:"):
        assert f"\n  {service}" in text
    assert "${HIVE_SCRATCH_PG_PASSWORD:?" in text, "the password is supplied per run, never written down"
    assert "127.0.0.1" in text and "0.0.0.0" not in text
    assert "HIVE_CP_STORE: file" in text


def test_every_root_module_the_package_imports_is_in_the_wheel():
    """2026-11-12: the first image build found ``hive.bus`` importing the root ``queue_logic`` (not packaged)."""
    import re

    roots = {p[: -len(".py")] for p in _tracked(".") if "/" not in p and p.endswith(".py")}
    roots -= {"conftest"} | {r for r in roots if r.startswith("test_")}
    used = set()
    for path in _tracked("hive"):
        if not path.endswith(".py"):
            continue
        text = (ROOT / path).read_text()
        for name in roots:
            if re.search(rf"^\s*(import {name}\b|from {name} import)", text, flags=re.M):
                used.add(name)
    assert used, "the check found nothing to check"
    assert used <= set(_pyproject()["tool"]["setuptools"]["py-modules"])


def test_every_repo_relative_file_the_package_reads_is_staged():
    """The package reads some repository files by a path relative to its parent directory (the repo root
    in a checkout, site-packages in an image). Each such file must be in deploy/images/repo-data.txt, or
    the image silently runs without it (2026-11-12: the v2 rules and the repo catalog were missing)."""
    import re

    listed = {
        line.strip()
        for line in (IMAGES / "repo-data.txt").read_text().splitlines()
        if line.strip() and not line.startswith("#")
    }
    for rel in listed:
        assert rel in _tracked(rel), f"{rel} is not a tracked file"
    found = set()
    pattern = re.compile(r"""(?:parents\[\d\]|dirname\(__file__\)\))[^\n]*?((?:\s*/\s*|,\s*)["'][\w.\-]+["'])+""")
    for path in _tracked("hive"):
        if not path.endswith(".py"):
            continue
        for match in pattern.finditer((ROOT / path).read_text()):
            parts = re.findall(r"""["']([\w.\-]+)["']""", match.group(0))
            if parts and parts[0] in ("data", "docs"):
                found.add("/".join(parts))
    assert found, "the scan found no repo-relative lookups"
    assert found <= listed, sorted(found - listed)
