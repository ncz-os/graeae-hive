"""Per-repo verification kind (operator 2026-11-02, part E).

``hive/core/verification.json`` names repos that have no unit suite the
verifier can run (a kernel patch series, an image repo) as ``kind: none`` with
a justification. The doctor records such a repo's gates as NOT APPLICABLE
(with the justification) instead of asking the verifier and waiting forever on
``no suite known``. Every other repo's kind is the verifier's own suite table.
``HIVE_VERIFICATION_KINDS_FILE`` points at another file (tests, a host override).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

DEFAULT_FILE = Path(__file__).with_name("verification.json")
NONE = "none"
KINDS = ("python", "rust", "rust-check", "shell", NONE)


def load(path: str | Path | None = None) -> dict[str, dict[str, str]]:
    """``{repo: {kind, justification}}`` from the file; an unreadable file is empty (fail closed: unknown)."""
    source = Path(path or os.environ.get("HIVE_VERIFICATION_KINDS_FILE") or DEFAULT_FILE)
    try:
        doc = json.loads(source.read_text())
    except (OSError, ValueError):
        return {}
    repos = doc.get("repos") if isinstance(doc, dict) else None
    out: dict[str, dict[str, str]] = {}
    for name, entry in (repos or {}).items():
        if not isinstance(entry, dict):
            continue
        kind = str(entry.get("kind") or "").strip().lower()
        why = str(entry.get("justification") or "").strip()
        if kind not in KINDS or (kind == NONE and not why):
            continue  # a 'none' without a justification is not accepted
        out[str(name)] = {"kind": kind, "justification": why}
    return out


def kind_for(repo: Any, *, table: dict[str, dict[str, str]] | None = None) -> tuple[str, str]:
    """``(kind, justification)`` for ``repo``: the file's entry, else the verifier's suite, else ``("", "")``."""
    name = str(repo or "").strip()
    entry = (load() if table is None else table).get(name)
    if entry:
        return entry["kind"], entry["justification"]
    from hive.workers import hive_verifier

    suite = hive_verifier.SUITES.get(name)
    return (suite, "") if suite else ("", "")


def not_applicable_gates(justification: str) -> dict[str, dict[str, Any]]:
    """The gate record of a ``kind: none`` repo: both gates clean, each saying why it was not run."""
    detail = f"not applicable (verification kind none): {justification}"[:500]
    return {"suite": {"clean": True, "detail": detail}, "import_preflight": {"clean": True, "detail": detail}}
