#!/usr/bin/env python3
"""Render docs/control-plane/DECISION-MATRIX.md from hive/cp/matrix.py::ROWS (INBOX 30).

    scripts/gen_decision_matrix.py          # write the doc
    scripts/gen_decision_matrix.py --check  # exit 1 when the doc has drifted

The test suite runs --check, so a rule added to a decider without its row here
(or a row edited straight in the doc) fails the build.
"""

from __future__ import annotations

import argparse
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from hive.cp import matrix  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render the decision matrix.")
    parser.add_argument("--check", action="store_true", help="fail when the doc is out of date")
    parser.add_argument(
        "--out",
        default=str(pathlib.Path(__file__).resolve().parents[1] / "docs/control-plane/DECISION-MATRIX.md"),
    )
    args = parser.parse_args(argv)
    target = pathlib.Path(args.out)
    wanted = matrix.render()
    if args.check:
        current = target.read_text() if target.is_file() else ""
        if current != wanted:
            print(f"{target} is out of date; run scripts/gen_decision_matrix.py", file=sys.stderr)
            return 1
        return 0
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(wanted)
    print(f"wrote {target} ({len(matrix.ROWS)} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
