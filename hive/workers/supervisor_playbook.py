"""The doctor supervisor's procedure manual (``hive/core/supervisor/playbook/*.toml``).

One ``[[entry]]`` per problem class: ``id``, ``title``, ``severity``,
``seen`` (the measured incident it was seeded from), ``symptoms`` (field and
regex signatures), ``diagnostics`` (read tools and what to look for),
``actions`` (catalog tools, when, an args hint), ``verification`` (check and
deadline), ``escalation`` (the orchestrator's decision line), ``never`` (text)
and ``never_tools`` (enforced by the plan validator). ``[[cannot]]`` tables
list what the doctor can not do at all.

Retrieval is deterministic: :func:`match` scores each entry against the row's
evidence and the supervisor shows the model only the top entries (plus the id
list), so the manual, not the model, carries the procedure.

``python3 -m hive.workers.supervisor_playbook --render`` writes
``docs/DOCTOR_PLAYBOOK.md``; a test fails when the two drift.
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10
    tomllib = None

from hive.workers import supervisor_tools as st

PLAYBOOK_DIR = st.SUPERVISOR_DIR / "playbook"
DOC_PATH = Path(__file__).resolve().parents[2] / "docs" / "DOCTOR_PLAYBOOK.md"
SEVERITIES = ("low", "medium", "high", "critical")
REQUIRED = ("id", "title", "severity", "symptoms", "diagnostics", "actions", "verification", "escalation", "never")
ID_RE = re.compile(r"^[a-z][a-z0-9_]{2,47}$")


@dataclass(frozen=True)
class Playbook:
    entries: tuple[dict, ...]
    cannot: tuple[dict, ...]

    @property
    def ids(self) -> list[str]:
        return [str(e["id"]) for e in self.entries]

    def get(self, entry_id: str) -> dict | None:
        return next((e for e in self.entries if e["id"] == entry_id), None)


_CACHE: dict[str, Playbook] = {}


def load(path: str | Path | None = None, catalog: dict | None = None) -> Playbook:
    """Every playbook file, validated against the tool catalog (unknown tools are an error)."""
    key = str(path or PLAYBOOK_DIR)
    if key in _CACHE and catalog is None:
        return _CACHE[key]
    if tomllib is None:
        raise RuntimeError("Python tomllib is required to load the supervisor playbook")
    tools = st.tools_by_name(catalog)
    entries: list[dict] = []
    cannot: list[dict] = []
    for file in sorted(Path(key).glob("*.toml")):
        with open(file, "rb") as stream:
            doc = tomllib.load(stream)
        for entry in doc.get("entry") or []:
            entry = dict(entry)
            entry["_file"] = file.name
            entries.append(entry)
        cannot.extend(dict(c) for c in doc.get("cannot") or [])
    seen: set[str] = set()
    for entry in entries:
        missing = [f for f in REQUIRED if f not in entry]
        if missing:
            raise ValueError(f"playbook {entry.get('id')!r}: missing {missing}")
        eid = str(entry["id"])
        if not ID_RE.fullmatch(eid) or eid in seen or eid == st.UNKNOWN_CLASS:
            raise ValueError(f"playbook: bad or duplicate id {eid!r}")
        seen.add(eid)
        if entry["severity"] not in SEVERITIES:
            raise ValueError(f"playbook {eid}: severity {entry['severity']!r}")
        for item in list(entry["diagnostics"]) + list(entry["actions"]):
            if str(item.get("tool") or "") not in tools:
                raise ValueError(f"playbook {eid}: tool {item.get('tool')!r} is not in the catalog")
        for name in entry.get("never_tools") or []:
            if name not in tools:
                raise ValueError(f"playbook {eid}: never_tools names unknown tool {name!r}")
        for item in entry["diagnostics"]:
            if tools[item["tool"]]["risk"] != st.READ:
                raise ValueError(f"playbook {eid}: diagnostic {item['tool']} is not a read tool")
        for pattern in _patterns(entry):
            re.compile(pattern)
        ver = entry["verification"]
        if not isinstance(ver, dict) or not ver.get("check") or int(ver.get("deadline_min") or 0) <= 0:
            raise ValueError(f"playbook {eid}: verification needs check and deadline_min")
    book = Playbook(tuple(entries), tuple(cannot))
    if catalog is None:
        _CACHE[key] = book
    return book


def _patterns(entry: dict) -> list[str]:
    sym = entry.get("symptoms") or {}
    out = list(sym.get("text") or [])
    for key in ("failure_reason", "kind"):
        if sym.get(key):
            out.append(str(sym[key]))
    return out


def match(book: Playbook, *, reason: str, failure_reason: str, kind: str, text: str) -> list[tuple[int, dict]]:
    """``[(score, entry)]`` best first; only entries that matched something.

    A ``doctor_next.reason`` hit scores 3, a failure-reason or evidence regex
    hit 2 each (at most one per pattern list), a kind hit 1 (only on top of
    another hit)."""
    scored = []
    for entry in book.entries:
        sym = entry.get("symptoms") or {}
        score = 0
        if reason and reason in (sym.get("doctor_next_reason") or []):
            score += 3
        if sym.get("failure_reason") and failure_reason and re.search(str(sym["failure_reason"]), failure_reason, re.I):
            score += 2
        if any(re.search(p, text, re.I) for p in sym.get("text") or []):
            score += 2
        if score and sym.get("kind") and re.search(str(sym["kind"]), kind or "", re.I):
            score += 1
        if score:
            scored.append((score, entry))
    scored.sort(key=lambda se: (-se[0], book.ids.index(se[1]["id"])))
    return scored


def compact(entry: dict) -> dict[str, Any]:
    """The entry as the model sees it (no file name, no regexes)."""
    return {
        "id": entry["id"],
        "title": entry["title"],
        "severity": entry["severity"],
        "seen": entry.get("seen", ""),
        "diagnostics": entry["diagnostics"],
        "actions": entry["actions"],
        "verification": entry["verification"],
        "escalation": entry["escalation"],
        "never": entry["never"],
        "never_tools": entry.get("never_tools") or [],
    }


# ── the human-readable manual ───────────────────────────────────────────────


def render(book: Playbook | None = None, catalog: dict | None = None) -> str:
    book = book or load()
    tools = st.tools_by_name(catalog)
    lines = [
        "# Doctor procedure manual (playbook)",
        "",
        "GENERATED from `hive/core/supervisor/playbook/*.toml` by",
        "`python3 -m hive.workers.supervisor_playbook --render`; do not edit by hand",
        "(`test_doctor_supervisor_20261103.py` fails when this file drifts).",
        "",
        "The doctor supervisor (`docs/DOCTOR_SUPERVISOR.md`) retrieves the entries",
        "whose symptoms match a stuck row and shows only those to the model. Tool",
        "risk classes come from `hive/core/supervisor/tools.json`: **read**,",
        "**safe-write** (runs only in live mode, through an existing doctor",
        "primitive) and **gated** (never run by the doctor: a proposal for the",
        "orchestrator).",
        "",
        "## Classes",
        "",
        "| id | severity | title |",
        "| --- | --- | --- |",
    ]
    for entry in book.entries:
        lines.append(f"| `{entry['id']}` | {entry['severity']} | {entry['title']} |")
    for entry in book.entries:
        sym = entry.get("symptoms") or {}
        lines += ["", f"## `{entry['id']}`: {entry['title']}", "", f"Severity: **{entry['severity']}**."]
        if entry.get("seen"):
            lines += ["", f"Seen: {entry['seen']}"]
        lines += ["", "Symptoms:", ""]
        if sym.get("doctor_next_reason"):
            lines.append("- `doctor_next.reason` in " + ", ".join(f"`{r}`" for r in sym["doctor_next_reason"]))
        if sym.get("failure_reason"):
            lines.append(f"- failure reason matches `{sym['failure_reason']}`")
        if sym.get("kind"):
            lines.append(f"- kind matches `{sym['kind']}`")
        for pattern in sym.get("text") or []:
            lines.append(f"- evidence matches `{pattern}`")
        lines += ["", "Diagnostics:", ""]
        for item in entry["diagnostics"]:
            lines.append(f"- `{item['tool']}`: {item.get('look_for', '')}")
        lines += ["", "Allowed actions:", ""]
        for item in entry["actions"]:
            risk = tools[item["tool"]]["risk"]
            hint = f" (args: {item['args_hint']})" if item.get("args_hint") else ""
            lines.append(f"- `{item['tool']}` [{risk}] when {item.get('when', '')}{hint}")
        ver = entry["verification"]
        lines += ["", f"Verification: {ver['check']} (deadline {int(ver['deadline_min'])} min).", ""]
        lines.append(f"Escalation: {entry['escalation']}")
        lines += ["", "Never:", ""]
        for text in entry["never"]:
            lines.append(f"- {text}")
        if entry.get("never_tools"):
            lines.append("- tools refused for this class: " + ", ".join(f"`{t}`" for t in entry["never_tools"]))
    lines += ["", "## What the doctor can NOT do", ""]
    for item in book.cannot:
        lines.append(f"- **{item['what']}.** {item['why']}")
    lines += [
        "",
        "## Tool catalog",
        "",
        "| tool | risk | per-day cap | preconditions | primitive |",
        "| --- | --- | --- | --- | --- |",
    ]
    for tool in (catalog or st.load_catalog())["tools"]:
        pre = ", ".join(tool.get("preconditions") or []) or "-"
        cap = tool.get("per_day_cap") or "-"
        lines.append(f"| `{tool['name']}` | {tool['risk']} | {cap} | {pre} | {tool.get('primitive', '')} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    text = render()
    if "--render" in argv:
        DOC_PATH.write_text(text, encoding="utf-8")
        print(f"wrote {DOC_PATH}")
        return 0
    if "--check" in argv:
        current = DOC_PATH.read_text(encoding="utf-8") if DOC_PATH.exists() else ""
        if current != text:
            print("docs/DOCTOR_PLAYBOOK.md is out of date: run --render")
            return 1
        return 0
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
