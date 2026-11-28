"""The one thing a reviewer model may say: ``submit_verdict(verdict, findings[])``.

The schema is narrow on purpose. ``normalize`` turns a raw payload (an MCP tool
call, or the JSON ``zoder --json review`` prints) into exactly one shape or
raises :class:`VerdictError`; ``locate`` checks every finding against the diff
index (no-fabrication rule: a finding must cite a file the diff touches and, when
it names a line, a new-side line the diff shows).
"""

from __future__ import annotations

from typing import Any

from hive.engine.gitfacts import DiffIndex

VERDICTS = ("approve", "request_changes")
SEVERITIES = ("critical", "high", "medium", "low", "info")
BLOCKING = frozenset({"critical", "high"})
MAX_FINDINGS = 60
MAX_BODY = 1200
MAX_SUMMARY = 2000

_PLACEHOLDER_MODELS = frozenset({"", "(failed)", "unknown", "none", "auto", "null"})


class VerdictError(ValueError):
    """The payload is not a usable verdict."""


def named_model(value: Any) -> str:
    text = str(value or "").strip()
    return "" if text.lower() in _PLACEHOLDER_MODELS or text.startswith("(") else text


def _word(value: Any) -> str:
    return str(value or "").strip().lower().replace("-", "_").replace(" ", "_")


def _findings_of(payload: dict) -> list[dict]:
    out = [f for f in (payload.get("findings") or []) if isinstance(f, dict)]
    for reviewer in payload.get("reviewers") or []:
        if isinstance(reviewer, dict):
            out += [f for f in (reviewer.get("findings") or []) if isinstance(f, dict)]
    return out


def normalize_finding(raw: dict) -> dict:
    severity = _word(raw.get("severity")) or "info"
    if severity not in SEVERITIES:
        severity = "info"
    line = raw.get("line")
    if isinstance(line, str) and line.strip().isdigit():
        line = int(line.strip())
    if not isinstance(line, int) or isinstance(line, bool) or line < 1:
        line = None
    return {
        "severity": severity,
        "file": str(raw.get("file") or raw.get("path") or "").strip(),
        "line": line,
        "body": str(raw.get("body") or raw.get("message") or raw.get("title") or "")[
            :MAX_BODY
        ],
    }


def normalize(payload: Any, *, route: str = "") -> dict:
    """``{verdict, summary, findings[], reviewers[], raw_verdict, model}`` or :class:`VerdictError`.

    zoder's ``comment`` verdict means non-blocking findings: it maps to approve unless a finding is
    critical or high (the same line the worker's phase-1 path draws). The model of record is the
    first named ``reviewers[].model``; a payload with no named reviewer and no route is refused,
    because the bus never counts a model-less approval.
    """
    if not isinstance(payload, dict):
        raise VerdictError("verdict payload is not an object")
    word = _word(payload.get("verdict"))
    findings = [normalize_finding(f) for f in _findings_of(payload)][:MAX_FINDINGS]
    if word == "approve":
        verdict = "approve"
    elif word in ("request_changes", "blocked", "reject", "changes_requested"):
        verdict = "request_changes"
    elif word == "comment":
        verdict = (
            "request_changes"
            if any(f["severity"] in BLOCKING for f in findings)
            else "approve"
        )
    else:
        raise VerdictError(
            f"verdict {payload.get('verdict')!r} is not approve|request_changes|comment"
        )
    reviewers = []
    for entry in payload.get("reviewers") or []:
        if isinstance(entry, dict):
            name = named_model(entry.get("model")) or named_model(entry.get("model_id"))
            if name:
                reviewers.append(
                    {"model": name, "verdict": _word(entry.get("verdict")) or None}
                )
    model = (
        reviewers[0]["model"]
        if reviewers
        else (named_model(payload.get("model")) or named_model(route))
    )
    if not model:
        raise VerdictError("no named reviewer model in the verdict")
    if not reviewers:
        reviewers = [{"model": model, "verdict": verdict}]
    return {
        "verdict": verdict,
        "summary": str(payload.get("summary") or payload.get("reason") or "")[
            :MAX_SUMMARY
        ],
        "findings": findings,
        "reviewers": reviewers,
        "raw_verdict": str(payload.get("verdict") or ""),
        "model": model,
    }


def locate(findings: list[dict], index: DiffIndex) -> dict:
    """Split findings into those the diff can hold and those it cannot."""
    located, unlocated = [], []
    for f in findings:
        path = f.get("file") or ""
        if not path:
            # a finding with no file is a general remark: allowed, counted apart
            located.append(dict(f, located="general"))
            continue
        if index.has_line(path, f.get("line")):
            located.append(dict(f, located="diff"))
        else:
            unlocated.append(f)
    return {
        "located": located,
        "unlocated": unlocated,
        "located_count": len(located),
        "unlocated_count": len(unlocated),
    }


def blocking_unlocated(location: dict) -> list[dict]:
    """Unlocated findings that would decide the verdict (critical/high)."""
    return [f for f in location.get("unlocated") or [] if f.get("severity") in BLOCKING]


def artifact(
    *, job_id: str, branch: str | None, verdict: dict, reviewed_head: str, source: str
) -> dict:
    """The verdict artifact the bus and the merge gates read (``verdict`` spelled approve | request-changes)."""
    return {
        "verdict": "approve" if verdict["verdict"] == "approve" else "request-changes",
        "reason": verdict["summary"]
        or f"{len(verdict['findings'])} finding(s) from {verdict['model']}",
        "head_sha": reviewed_head,
        "reviewer_model": verdict["model"],
        "zoder_verdict": verdict["raw_verdict"],
        "findings": [
            {
                "severity": f["severity"],
                "file": f["file"] or None,
                "line": f["line"],
                "body": f["body"],
            }
            for f in verdict["findings"][:50]
        ],
        "job_id": str(job_id or ""),
        "branch": branch,
        "source": source,
    }
