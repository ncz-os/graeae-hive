# Import cycle ratchet

`tests/test_import_dependency_ratchet.py` builds an AST import graph for Python
modules under `hive/` and checks its strongly connected components against
`tests/import_cycle_baseline.json`. It sees imports in nested scopes and
literal `importlib.import_module("...")` calls. Computed import names and
relative imports that do not resolve to a source module are ignored.

The baseline records the current cycle components. A current component may be
a subset of a recorded component, which lets an intentional cycle removal
pass without changing the baseline. A component containing a module outside
all recorded components fails the test.

To record an intentional removal, first make and review the import change.
Then run:

```sh
python3 - <<'PY'
import importlib.util
import json
from pathlib import Path

path = Path("tests/test_import_dependency_ratchet.py")
spec = importlib.util.spec_from_file_location("import_cycle_scan", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
components = module._strongly_connected(module._graph())
Path("tests/import_cycle_baseline.json").write_text(
    json.dumps({"components": components}, indent=2) + "\n", encoding="utf-8"
)
PY
```

Review the JSON diff and run `pytest -q tests/test_import_dependency_ratchet.py`.
Do not add a cycle to the baseline to make a newly introduced cycle pass.
