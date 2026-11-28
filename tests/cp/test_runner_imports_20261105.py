"""The runner's live path resolves its names at runtime (regression pin).

A structured review twice reported that ``hive/cp/runner.py`` never imports
``live_executor`` or ``bus_client`` and that ``execute_live`` would raise
``NameError``. Both modules are imported at the top of the file and the live
path runs in the suite, so the report was wrong -- but nothing pinned it.
An import that is only used inside a function can be dropped by an
unrelated import tidy-up and still pass every other test, so pin that the
names the live path needs actually exist on the module and that the module
source imports them.
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import hive.cp.bus_client as bus_client_module
import hive.cp.live_executor as live_executor_module
import hive.cp.live_registry as live_registry_module
import hive.cp.retirement as retirement_module
from hive.cp import runner

SOURCE = Path(inspect.getfile(runner)).read_text()
#: the names the live path and the supervisor-question dedup read at module level
IMPORTED = ("bus_client", "live_executor", "live_registry", "retirement", "supervisor_questions", "verify_deploy")
IMPORT_LINE = "from hive.cp import "


def test_the_runner_module_exposes_live_executor_and_bus_client():
    """The names ``execute_live`` reads must be attributes of the module."""
    assert runner.live_executor is live_executor_module
    assert runner.bus_client is bus_client_module
    assert runner.live_registry is live_registry_module
    assert runner.retirement is retirement_module


def test_the_runner_source_imports_them_at_module_level():
    """Not a local import inside a function: the top-level import is what the file relies on."""
    tree = ast.parse(SOURCE)
    imported: set[str] = set()
    for node in tree.body:  # module body only: a def-local import is not here
        if isinstance(node, ast.ImportFrom) and node.module == "hive.cp":
            imported.update(alias.name for alias in node.names)
    assert set(IMPORTED) <= imported, sorted(set(IMPORTED) - imported)
    assert IMPORT_LINE in SOURCE
