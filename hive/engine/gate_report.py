"""Projected reject rate per enforce scope: what ``HIVE_ENGINE_GATE=enforce`` would refuse, before it is flipped.

Reads, in order of preference:

* the decision log beside the stats file (``engine-gate-decisions.jsonl``, one line per screened review; windowed with
  ``--hours`` and deduplicated per review child, because the bus reconciles a child more than once);
* the stats file's ``by_source`` table (cumulative, counts reconciles);
* the old stats file's ``by_reason`` table (cumulative, no sources: only the fleet-wide scope can be projected);
* a ``/v1/jobs`` listing (``--jobs-json``): the structure of each done review child only (envelope present, signed or
  not, reported vs signed verdict word). The signature, the head and the family are NOT verified there (no keys).

Nothing here changes any setting. ``stages()`` is the table in
``docs/control-plane/ENGINE-GATE-ENFORCE-ROLLOUT.md``; the numbers it prints are the gate to advance a stage.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Iterable
from pathlib import Path

from hive import review_verdict
from hive.engine import bus_gate

DEFAULT_SIGNING_HOSTS = ("achilles", "typhon", "hydra", "ultra")
#: the operator's gate to advance a stage: excess refusals below this share of the scope, over the window
ADVANCE_THRESHOLD_PCT = 2.0
#: fewer reviews than this in a scope is "no evidence", never a pass
MIN_SCOPE_REVIEWS = 20
CLASS_SIGNED_UNVERIFIED = "signed_unverified"


def refusal(cls: str, comment_policy: str = "refuse") -> str:
    """``ok`` | ``stale`` | ``refuse`` for an intrinsic class under ``comment_policy``."""
    if cls in (bus_gate.CLASS_OK, CLASS_SIGNED_UNVERIFIED):
        return "ok"
    if cls == bus_gate.CLASS_STALE_HEAD:
        return "stale"
    if cls in bus_gate.POLICY_CLASSES and comment_policy in ("accept", "engine"):
        return "ok"
    return "refuse"


_DISAGREE = re.compile(r"^envelope verdict '([\w-]*)' differs from the reported verdict '([\w-]*)")


def class_of_reason(reason: str) -> tuple[str, bool]:
    """``(class, assumed)`` for an old tally ``by_reason`` key. ``assumed`` marks a guess from a truncated key.

    The old tally cut keys at 80 characters, which dropped the reported word of ``request_changes`` disagreements; those
    are assumed to be zoder's ``comment`` (the 2026-11-14 breakdown: all 24 differed from a reported ``comment``).
    """
    text = str(reason or "")
    if text == "ok":
        return bus_gate.CLASS_OK, False
    if text == "no_envelope":
        return bus_gate.CLASS_NO_ENVELOPE, False
    if text.startswith("bad_shape"):
        return bus_gate.CLASS_BAD_SHAPE, False
    if text == "key_unknown":
        return bus_gate.CLASS_KEY_UNKNOWN, False
    if text.startswith("envelope head_sha does not match") or text.startswith("stale"):
        return bus_gate.CLASS_STALE_HEAD, False
    match = _DISAGREE.match(text)
    if match:
        engine, reported = match.group(1).replace("-", "_"), match.group(2).replace("-", "_")
        if reported == "comment" and engine == "approve":
            return bus_gate.CLASS_COMMENT_APPROVE, False
        if reported == "comment" and engine == "request_changes":
            return bus_gate.CLASS_COMMENT_REQUEST_CHANGES, False
        if not reported and engine == "request_changes":
            return bus_gate.CLASS_COMMENT_REQUEST_CHANGES, True
        return bus_gate.CLASS_VERDICT_DISAGREEMENT, False
    if text.startswith("reviewer family"):
        return bus_gate.CLASS_FAMILY, False
    if text.startswith("verdict names no model"):
        return bus_gate.CLASS_NO_MODEL, False
    if text.startswith("engine_version") or text.startswith("engine version"):
        return bus_gate.CLASS_ENGINE_VERSION, False
    if "key_id" in text or "HMAC" in text:
        return bus_gate.CLASS_BAD_SIGNATURE, False
    return "other", False


def _split_source(label: str) -> tuple[str, str, str]:
    """``kind:host/lane`` back into its parts; anything else is the unknown source."""
    rest, _, lane = str(label or "").partition("/")
    kind, colon, host = rest.partition(":")
    if not colon:
        return bus_gate.UNKNOWN_SOURCE, bus_gate.UNKNOWN_SOURCE, lane or "other"
    return kind, host, lane or "other"


def load_decisions(path: str | Path, *, since: float | None = None) -> list[dict]:
    """Decision-log rows (the rotated ``.1`` file too), newest line per review child, optionally from ``since`` on."""
    rows: dict[str, dict] = {}
    anon: list[dict] = []
    base = Path(path)
    for candidate in (base.with_name(base.name + ".1"), base):
        try:
            text = candidate.read_text(encoding="utf-8")
        except OSError:
            continue
        for line in text.splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if not isinstance(row, dict) or not isinstance(row.get("class"), str):
                continue
            if since is not None and float(row.get("ts") or 0) < since:
                continue
            child = str(row.get("child") or "")
            if child:
                rows[child] = row
            else:
                anon.append(row)
    return [*rows.values(), *anon]


def rows_from_stats(stats: dict) -> tuple[list[dict], list[str]]:
    """Weighted rows (``n``) from a cumulative stats file, and the caveats that apply to them."""
    notes: list[str] = []
    rows: list[dict] = []
    by_source = stats.get("by_source") if isinstance(stats.get("by_source"), dict) else {}
    if by_source:
        notes.append(
            "cumulative tally: counts every reconcile, not every review child; use the decision log for a window"
        )
        for label, classes in by_source.items():
            if not isinstance(classes, dict):
                continue
            kind, host, lane = _split_source(label)
            for cls, n in classes.items():
                if isinstance(n, int) and n > 0:
                    rows.append({"class": cls, "kind": kind, "host": host, "lane": lane, "n": n})
        return rows, notes
    notes.append(
        "old tally (no by_source): only the fleet-wide scope can be projected; the per-source split needs the new tally"
    )
    for reason, n in (stats.get("by_reason") or {}).items():
        if not isinstance(n, int) or n <= 0:
            continue
        cls, assumed = class_of_reason(reason)
        if assumed:
            notes.append(f"{n} refusals read as comment_to_request_changes from a truncated reason {reason[:40]!r}")
        rows.append({"class": cls, "kind": "(all)", "host": "(all)", "lane": "(all)", "n": n})
    return rows, notes


def rows_from_jobs(jobs: Iterable[dict]) -> tuple[list[dict], list[str]]:
    """Structural rows from a ``/v1/jobs`` listing: done review children with a parent. No keys, so no signature check."""
    rows: list[dict] = []
    for job in jobs:
        if not isinstance(job, dict) or job.get("status") != "done":
            continue
        if not str(job.get("kind") or "").startswith("review:") or not job.get("parent_job_id"):
            continue
        result = job.get("result")
        if isinstance(result, str):
            try:
                result = json.loads(result)
            except ValueError:
                result = None
        if not isinstance(result, dict):
            continue
        kind, host = bus_gate.source_of(job.get("claimed_by"))
        lane = bus_gate.lane_of(result)
        envelope = result.get("review_envelope")
        if not isinstance(envelope, dict):
            cls = bus_gate.CLASS_NO_ENVELOPE
        elif not (envelope.get("review_result") or {}).get("hmac"):
            cls = bus_gate.CLASS_BAD_SHAPE
        else:
            cls = CLASS_SIGNED_UNVERIFIED
            disagreement = bus_gate._verdict_disagreement(envelope, review_verdict.child_verdict(result))
            if disagreement:
                cls = disagreement["class"]
        rows.append({"class": cls, "kind": kind, "host": host, "lane": lane, "n": 1, "child": str(job.get("id") or "")})
    notes = [
        "jobs listing: envelope presence and verdict words only; signatures, heads (stale) and families are not verified "
        "without the bus keys, so signed-invalid classes are understated"
    ]
    return rows, notes


def _row_parts(row: dict) -> tuple[str, str, str]:
    if "kind" in row:
        return row["kind"], row["host"], row["lane"]
    return _split_source(str(row.get("source") or ""))


def _weight(row: dict) -> int:
    n = row.get("n")
    return n if isinstance(n, int) and n > 0 else 1


def project(
    rows: list[dict],
    *,
    sources: str | None = None,
    classes: str | None = None,
    comment_policy: str = "refuse",
) -> dict:
    """What enforcing ``sources`` / ``classes`` would refuse among ``rows``.

    ``refused`` = reviews the gate would turn into "no usable verdict" (or typed stale evidence); ``stale`` is the part of
    that which changes nothing (an approve of an older head never completed the row); ``excess`` = ``refused - stale``,
    the refusals that cost throughput. Percentages are of the reviews in the scope; ``fleet_pct`` of all reviews.
    """
    patterns, source_error = bus_gate.parse_enforce_sources(sources)
    class_set, class_error = bus_gate.parse_enforce_classes(classes)
    total = scope_total = refused = stale = 0
    by_class: dict[str, int] = {}
    by_source: dict[str, dict[str, int]] = {}
    for row in rows:
        n = _weight(row)
        total += n
        kind, host, lane = _row_parts(row)
        also = row.get("stale_head_also") is True
        # a review that is stale AND filed under another class is a stale review: it changes nothing (an approve of an older
        # head never completed the row) and a ``stale_head`` scope covers it, so it is counted with the stale ones
        verdict = "stale" if also else refusal(str(row.get("class") or ""), comment_policy)
        label = f"{kind}:{host}/{lane}"
        cell = by_source.setdefault(label, {"reviews": 0, "refused": 0})
        cell["reviews"] += n
        if not bus_gate.source_in_scope(patterns, kind, host, lane):
            continue
        scope_total += n
        in_classes = (
            class_set is None or row.get("class") in class_set or (also and bus_gate.CLASS_STALE_HEAD in class_set)
        )
        if verdict == "ok" or not in_classes:
            continue
        refused += n
        cell["refused"] += n
        if verdict == "stale":
            stale += n
        by_class[str(row.get("class"))] = by_class.get(str(row.get("class")), 0) + n
    excess = refused - stale
    return {
        "sources": sources or "*",
        "classes": classes or "*",
        "comment_policy": comment_policy,
        "reviews_total": total,
        "reviews_in_scope": scope_total,
        "refused": refused,
        "stale": stale,
        "excess": excess,
        "refused_pct": round(100.0 * refused / scope_total, 1) if scope_total else None,
        "excess_pct": round(100.0 * excess / scope_total, 1) if scope_total else None,
        "fleet_pct": round(100.0 * refused / total, 1) if total else None,
        "by_class": dict(sorted(by_class.items(), key=lambda kv: -kv[1])),
        "by_source": by_source,
        "config_error": source_error or class_error or "",
    }


def stages(signing_hosts: Iterable[str] = DEFAULT_SIGNING_HOSTS, comment_policy: str = "accept") -> list[dict]:
    """The staged rollout as ``{name, sources, classes, comment_policy, env}``; the env is exactly what the stage sets."""
    direct = ",".join(f"zeroclaw:{h}/direct" for h in signing_hosts)
    plan = [
        ("stage1_stale_typed", None, bus_gate.CLASS_STALE_HEAD, "refuse"),
        ("stage2_signing_hosts", direct, None, comment_policy),
        ("stage3_plus_seats", f"{direct},*:*/seat", None, comment_policy),
        ("stage4_all", None, None, comment_policy),
    ]
    out = []
    for name, sources, classes, policy in plan:
        env = {bus_gate.GATE_ENV: "enforce"}
        if sources:
            env[bus_gate.ENFORCE_SOURCES_ENV] = sources
        if classes:
            env[bus_gate.ENFORCE_CLASSES_ENV] = classes
        if policy != "refuse":
            env[bus_gate.COMMENT_POLICY_ENV] = policy
        out.append({"name": name, "sources": sources, "classes": classes, "comment_policy": policy, "env": env})
    return out


def unmatched_patterns(rows: list[dict], sources: str | None) -> list[str]:
    """Source tokens that match none of the observed sources (a typo exempts nothing and enforces nothing)."""
    patterns, _ = bus_gate.parse_enforce_sources(sources)
    if not patterns:
        return []
    seen = {_row_parts(r) for r in rows}
    return [
        f"{k}:{h}/{ln}" for k, h, ln in patterns if not any(bus_gate.source_in_scope([(k, h, ln)], *s) for s in seen)
    ]


def report(
    rows: list[dict],
    *,
    notes: list[str] | None = None,
    comment_policy: str = "accept",
    signing_hosts: Iterable[str] = DEFAULT_SIGNING_HOSTS,
    threshold_pct: float = ADVANCE_THRESHOLD_PCT,
    extra_scopes: list[tuple[str, str | None, str | None]] | None = None,
) -> dict:
    """Every stage (and ``extra_scopes``) projected; ``advance`` is the gate: enough reviews and excess below threshold."""
    scopes = [
        (s["name"], s["sources"], s["classes"], s["comment_policy"]) for s in stages(signing_hosts, comment_policy)
    ]
    scopes += [(name, src, cls, comment_policy) for name, src, cls in (extra_scopes or [])]
    projected = []
    for name, sources, classes, policy in scopes:
        row = project(rows, sources=sources, classes=classes, comment_policy=policy)
        row["name"] = name
        row["unmatched"] = unmatched_patterns(rows, sources)
        n, pct = row["reviews_in_scope"], row["excess_pct"]
        row["advance"] = bool(n >= MIN_SCOPE_REVIEWS and pct is not None and pct < threshold_pct)
        row["advance_reason"] = (
            f"only {n} reviews in scope (need {MIN_SCOPE_REVIEWS})"
            if n < MIN_SCOPE_REVIEWS
            else f"excess {pct}% {'<' if row['advance'] else '>='} {threshold_pct}%"
        )
        row.pop("by_source", None)
        projected.append(row)
    today = project(rows, comment_policy="refuse")
    by_source = project(rows, comment_policy="accept")["by_source"]
    return {
        "generated_at": time.time(),
        "threshold_pct": threshold_pct,
        "comment_policy_for_stages": comment_policy,
        "enforce_everything_today": {k: today[k] for k in ("reviews_total", "refused", "refused_pct", "by_class")},
        "stages": projected,
        "sources": dict(sorted(by_source.items())),
        "notes": notes or [],
    }


def render(rep: dict) -> str:
    """The operator's text view of :func:`report`."""
    lines = []
    today = rep["enforce_everything_today"]
    lines.append(
        f"enforce everything today (no staging, comment policy refuse): refuses {today['refused']} of "
        f"{today['reviews_total']} reviews ({today['refused_pct']}%)"
    )
    lines.append("  by class: " + ", ".join(f"{k}={v}" for k, v in today["by_class"].items()))
    lines.append("")
    lines.append(
        f"staged scopes (comment policy {rep['comment_policy_for_stages']}; gate: >= {MIN_SCOPE_REVIEWS} reviews and "
        f"excess < {rep['threshold_pct']}%)"
    )
    for st in rep["stages"]:
        lines.append(
            f"  {st['name']:<24} in-scope {st['reviews_in_scope']:>5}  refused {st['refused']:>4} "
            f"(stale {st['stale']}, excess {st['excess']})  excess% {st['excess_pct']}  "
            f"refused% {st['refused_pct']}  fleet% {st['fleet_pct']}  -> {'ADVANCE' if st['advance'] else 'HOLD'} "
            f"({st['advance_reason']})"
        )
        if st["by_class"]:
            lines.append("      " + ", ".join(f"{k}={v}" for k, v in st["by_class"].items()))
        if st["unmatched"]:
            lines.append(f"      WARNING sources matching nothing observed: {', '.join(st['unmatched'])}")
        if st["config_error"]:
            lines.append(f"      WARNING config error (fails closed to enforcing all): {st['config_error']}")
    lines.append("")
    lines.append("reviews and would-be refusals by source (comment policy accept, stale included):")
    for label, cell in rep["sources"].items():
        lines.append(f"  {label:<44} reviews {cell['reviews']:>5}  refused {cell['refused']:>5}")
    for note in rep["notes"]:
        lines.append(f"note: {note}")
    return "\n".join(lines)
