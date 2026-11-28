"""The legacy LLM supervisor is deleted, not stubbed (DOCTOR-RETIREMENT row 20, 2026-11-11).

``hive/workers/doctor_supervisor.py`` (shadow-only, failed every pass on a
truncated listing) and its replay harness ``supervisor_replay.py`` are gone.
Nothing under ``hive/`` or ``deploy/`` may import them again; the read tools
(``supervisor_tools.host_health``) and the playbook loader stay because other
code and tests read them.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DELETED = ("hive/workers/doctor_supervisor.py", "hive/workers/supervisor_replay.py")
DELETED_MODULES = {"hive.workers.doctor_supervisor", "hive.workers.supervisor_replay"}
DELETED_NAMES = {"doctor_supervisor", "supervisor_replay"}


def _imports(path: Path) -> set[str]:
    try:
        tree = ast.parse(path.read_text(), filename=str(path))
    except SyntaxError:
        return set()
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            found.add(module)
            if module == "hive.workers":
                found.update(f"hive.workers.{alias.name}" for alias in node.names)
    return found


def test_the_supervisor_modules_are_gone():
    for rel in DELETED:
        assert not (ROOT / rel).exists(), f"{rel} is retired (row 20): delete it, do not stub it"


def test_nothing_live_imports_the_deleted_modules():
    offenders = []
    for base in ("hive", "deploy"):
        for path in sorted((ROOT / base).rglob("*.py")):
            names = _imports(path)
            if names & DELETED_MODULES or any(n.rsplit(".", 1)[-1] in DELETED_NAMES for n in names):
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_the_question_port_and_the_read_tools_still_import():
    import hive.cp.supervisor_questions  # noqa: F401 - the replacement (loop questions)
    from hive.workers import supervisor_playbook, supervisor_tools  # noqa: F401 - still read by tests and docs

    assert callable(supervisor_tools.host_health)
