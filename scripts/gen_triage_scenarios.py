#!/usr/bin/env python3
"""Regenerate docs/TRIAGE_SCENARIOS.md from the scenario registry.

The registry in ``hive/workers/doctor_scenarios.py`` is the single source of
truth; this script exists so the documentation is generated, never hand-edited,
and ``test_doctor_scenarios_20261031.py`` fails when the two drift.

    python3 scripts/gen_triage_scenarios.py          # rewrite the file
    python3 scripts/gen_triage_scenarios.py --check   # exit 1 when stale
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from hive.workers import doctor_scenarios  # noqa: E402  (path set above)

TARGET = ROOT / "docs" / "TRIAGE_SCENARIOS.md"


def main(argv: list[str]) -> int:
    rendered = doctor_scenarios.render_doc()
    if "--check" in argv:
        current = TARGET.read_text(encoding="utf-8") if TARGET.exists() else ""
        if current != rendered:
            print(f"{TARGET} is stale; run scripts/gen_triage_scenarios.py")
            return 1
        return 0
    TARGET.parent.mkdir(parents=True, exist_ok=True)
    TARGET.write_text(rendered, encoding="utf-8")
    print(f"wrote {TARGET.relative_to(ROOT)} ({len(rendered.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
