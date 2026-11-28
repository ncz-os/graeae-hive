"""The shipped package must not gain new fleet-specific names (operator 2026-11-08 19:55Z).

This is a ratchet, not the cleanup: the baseline is the files that still carry
deployment model names, hosts or LAN addresses. A NEW file that leaks one fails
CI, and a baseline entry that is cleaned can be removed in the same change.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "tests" / "public_source_guard_baseline.json"
PATTERN = re.compile(r"qwen38|TYDEUS|CERBERUS|192\.168\.|jperlow", re.IGNORECASE)
SUFFIXES = {".py", ".toml", ".json"}


def test_no_new_shipped_file_carries_a_fleet_specific_name():
    allowed = set(json.loads(BASELINE.read_text())["files"])
    hits = {
        str(path.relative_to(ROOT))
        for path in (ROOT / "hive").rglob("*")
        if path.suffix in SUFFIXES and PATTERN.search(path.read_text(errors="ignore"))
    }
    new = sorted(hits - allowed)
    assert not new, (
        "fleet-specific strings moved into files not in "
        f"{BASELINE.relative_to(ROOT)}: {new}. Move the value to the private overlay."
    )
