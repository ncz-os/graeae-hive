"""Measure reviewer strength from OUR review history (INBOX 2026-11-11 04:15Z).

The operator's example: a public benchmark ranks one reviewer above another
and our own reviews say the opposite, so the strength gate must follow
measured house performance. This module reads bus review children and the
cp.db lifecycle history (read-only, deterministic, lane B never) and emits a
candidate ``measured`` block for ``build_model_strength.py``: per reviewer
group the agreement with each review's eventual outcome, the finding
precision against the reviewed diff, the structured-verdict share (no
reviewer_unavailable / zero-chunk / empty), the median latency and per-
complexity-tier breakdown.

Outcome rules (the item's, verbatim):

* approve -> ``clean`` when the row merged with no later fix round on the
  branch and no later strong request_changes on the same head; ``overturned``
  when a later strong request_changes names the same head or the branch moved
  afterwards (a fix round); ``unresolved`` otherwise (never guessed);
* request_changes -> ``fixed`` when the head moved and the next strong review
  of the moved head approved, ``overturned`` when a later strong approve
  names the same head, ``unresolved`` otherwise; when both settlements exist
  the EARLIEST one is the outcome (a later fix round never shadows an
  overturn that the history recorded first).

``strong`` is supplied by the caller (the current strength gate, prior >= 0.6
by convention) so this measurement never defines strength from itself. A
``score`` is emitted only at ``min_n`` resolved outcomes; below that the
public score stays a prior and only counts are reported. The calibrated score
is ``(agree + prior_weight * prior) / (resolved + prior_weight)`` -- the
public score is a prior, never the answer. This module must NOT change live
strength: the orchestrator reviews the table with the operator first.

Reviewer naming: the measured groups (a seat's identity, folding its old
backing-model names so a rename never splits one reviewer's history) live in
the private overlay ``docs/control-plane/review-groups.overlay.json`` --
deployment model names never enter the shipped package (the public-source
guard, operator 2026-11-08 19:55Z). ``group_of`` is table-driven; an unknown
name is its own group, never guessed into a neighbour.

Complexity tier is the reviewed diff's file count (the parent delivery's
``files_changed``): small <= 3, medium <= 10, large above, else unknown.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import urllib.request
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from hive import review_verdict

#: Lane B (the COMMON rule's list) is never measured.
LANE_B = frozenset({"riskyeats", "etlantis", "calliope"})

#: The private overlay with the reviewer-name grouping and per-group priors.
DEFAULT_GROUPS_PATH = Path(__file__).resolve().parents[2] / "docs" / "control-plane" / "review-groups.overlay.json"

DEFAULT_MIN_N = 30
DEFAULT_PRIOR_WEIGHT = 30.0
DEFAULT_DAYS = 30
DEFAULT_STRENGTH_PATH = "/etc/hive/model-strength.json"
SECONDS_PER_DAY = 86400.0

_GROUPS_CACHE: dict[str, dict] = {}


# ---------------------------------------------------------------- naming


def load_group_table(path: str | Path | None = None) -> dict[str, Any]:
    """``{"groups": {group: {"exact": [...], "prefix": [...]}}, "prior_model": {...}}``.

    Missing or malformed overlay: an empty table (every name its own group),
    never a guess.
    """
    key = str(path or DEFAULT_GROUPS_PATH)
    if key in _GROUPS_CACHE:
        return _GROUPS_CACHE[key]
    try:
        with open(key) as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        data = {}
    table = {
        "groups": data.get("groups") if isinstance(data.get("groups"), dict) else {},
        "prior_model": data.get("prior_model") if isinstance(data.get("prior_model"), dict) else {},
    }
    _GROUPS_CACHE[key] = table
    return table


def group_of(model: str, table: Mapping[str, Any] | None = None) -> str:
    """The measured group for a reviewer name; unknown names are their own.

    Exact overlay names win before prefix rules (a shared prefix must never
    fold one seat's renamed model into another seat); prefixes match
    longest-first for determinism.
    """
    raw = str(model or "").strip().lower()
    if not raw:
        return ""
    groups = (table if table is not None else load_group_table()).get("groups") or {}
    for group, spec in groups.items():
        exact = {str(x).strip().lower() for x in ((spec or {}).get("exact") or [])}
        if raw in exact:
            return str(group)
    prefixes = sorted(
        (
            (str(p).strip().lower(), str(group))
            for group, spec in groups.items()
            for p in ((spec or {}).get("prefix") or [])
            if str(p or "").strip()
        ),
        key=lambda kv: (-len(kv[0]), kv[1], kv[0]),
    )
    for prefix, group in prefixes:
        if raw.startswith(prefix):
            return group
    return raw


def complexity_tier(files: Any) -> str:
    """``small``/``medium``/``large`` by the reviewed diff's file count."""
    if not isinstance(files, (list, tuple)) or not files:
        return "unknown"
    n = len(files)
    if n <= 3:
        return "small"
    if n <= 10:
        return "medium"
    return "large"


# ---------------------------------------------------------------- records


def _lane_b(row: Mapping[str, Any]) -> bool:
    return any(str(row.get(key) or "").strip().lower() in LANE_B for key in ("project", "repo"))


def _as_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def _location_file(location: Any) -> str:
    text = str(location or "").strip()
    return text.rsplit(":", 1)[0] if ":" in text else text


def _record_for(
    child: Mapping[str, Any], parent: Mapping[str, Any] | None, table: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    result = child.get("result") if isinstance(child.get("result"), dict) else {}
    evidence = result.get("review_evidence") if isinstance(result.get("review_evidence"), dict) else {}
    reviewers = [e for e in (evidence.get("reviewers") or []) if isinstance(e, dict)]
    # 05:35Z calibration: the verdict is read by hive.review_verdict.child_verdict
    # (the result.reviewer reader) and nowhere else. The old evidence/reviewers
    # fallbacks counted author-loop teardown words and bare evidence copies as
    # review verdicts; child_verdict's FB40 gate also drops an approve with no
    # named reviewer model. A row with no readable verdict KEEPS its record --
    # it counts as the reviewer's unstructured attempt (the structured share's
    # denominator) -- but carries verdict "": it can never settle, fix or
    # overturn any outcome.
    parsed = review_verdict.child_verdict(result)
    verdict = review_verdict.normalize_verdict((parsed or {}).get("verdict")) if parsed else ""
    head = str(result.get("reviewed_head") or result.get("remote_sha") or result.get("head_sha") or "").strip()
    latency = [p for p in (evidence.get("provenance") or []) if isinstance(p, dict)]
    latency_ms = sum(v for p in latency if (v := _as_float(p.get("latency_ms"))) is not None) or None
    # 05:35Z (b): structured-ness is the same reader's business, not the
    # evidence's -- a verdict child_verdict can read IS a structured verdict;
    # a row it cannot read never is (reviewer_unavailable / zero-chunk / empty
    # produce none), however complete the evidence claims to be. The old
    # evidence-shape check reported 0-4% for reviewers that return structured
    # JSON.
    structured = parsed is not None
    parent_files = None
    merged = None
    if isinstance(parent, Mapping):
        pres = parent.get("result") if isinstance(parent.get("result"), dict) else {}
        files = pres.get("files_changed")
        parent_files = list(files) if isinstance(files, list) else None
        if parent.get("base_merged_into_target") is not None:
            merged = bool(parent["base_merged_into_target"])
    findings = [f for rv in reviewers for f in (rv.get("findings") or []) if isinstance(f, dict)]
    # 05:35Z (b): the reviewer's identity is the bus's result.reviewer.model
    # slot (named models only -- a placeholder names nobody); the claim's
    # agent-side name is the fallback for rows whose reviewer slot is silent.
    reviewer = result.get("reviewer") if isinstance(result.get("reviewer"), dict) else {}
    model = str(
        review_verdict.named_model(reviewer.get("model"))
        or child.get("claimed_model")
        or evidence.get("reviewer_model")
        or (reviewers[0].get("model") if reviewers else "")
        or ""
    )
    return {
        "job_id": str(child.get("id") or child.get("job_id") or ""),
        "parent_id": str(child.get("parent_job_id") or ""),
        "model": model,
        "group": group_of(model, table),
        "verdict": verdict,
        "head": head,
        "at": _as_float(child.get("created_at") or child.get("last_update_at")),
        "latency_ms": latency_ms,
        "structured": structured,
        "findings": findings,
        "parent_files": parent_files,
        "merged": merged,
    }


def verdict_records(
    rows: Iterable[Mapping[str, Any]], *, table: Mapping[str, Any] | None = None
) -> list[dict[str, Any]]:
    """One record per review child row; lane B rows never measured.

    Parents present in ``rows`` contribute the reviewed diff's files (finding
    precision, complexity tier) and the merge marker (clean-merge arm). A
    parent absent from ``rows`` leaves those facts unknown -- never guessed.
    """
    rows = [dict(r) for r in rows or () if isinstance(r, Mapping)]
    parents = {
        str(r.get("id") or r.get("job_id") or ""): r
        for r in rows
        if not str(r.get("kind") or "").startswith("review:")
    }
    out = []
    for row in rows:
        if not str(row.get("kind") or "").startswith("review:"):
            continue
        parent = parents.get(str(row.get("parent_job_id") or ""))
        if _lane_b(row) or (isinstance(parent, Mapping) and _lane_b(parent)):
            continue
        rec = _record_for(row, parent, table)
        if rec["job_id"]:
            out.append(rec)
    return out


def history_window(records: Iterable[Mapping[str, Any]], *, now: float, days: int = DEFAULT_DAYS) -> list[dict]:
    """Records inside the last ``days`` days; a record with no timestamp stays
    (its age cannot be disproved) but never widens the window."""
    cutoff = float(now) - days * SECONDS_PER_DAY
    out = []
    for rec in records or ():
        # _record_for stores `at` as float | None via _as_float, but guard the
        # cast here too: an ABSENT timestamp stays (its age cannot be
        # disproved), a PRESENT but non-numeric one is dropped, never a crash.
        raw_at = rec.get("at")
        if raw_at is None:
            out.append(dict(rec))
            continue
        at = _as_float(raw_at)
        if at is not None and cutoff <= at <= float(now):
            out.append(dict(rec))
    return out


# ---------------------------------------------------------------- outcomes


def classify_outcome(rec: Mapping[str, Any], records: Iterable[Mapping[str, Any]], *, strong: Iterable[str]) -> str:
    """``clean``/``fixed`` (agreement), ``overturned``, or ``unresolved``."""
    strong = set(str(s) for s in strong or ())
    same = sorted(
        (r for r in records or () if r.get("parent_id") == rec.get("parent_id")),
        key=lambda r: (float(r.get("at") or 0.0), str(r.get("job_id") or "")),
    )
    later = [
        r
        for r in same
        if (float(r.get("at") or 0.0), str(r.get("job_id") or ""))
        > (float(rec.get("at") or 0.0), str(rec.get("job_id") or ""))
    ]
    head = rec.get("head")
    verdict = rec.get("verdict")
    if verdict == "approve":
        # 05:35Z calibration: ONLY a later strong request_changes of the SAME
        # head overturns an approve. The old blanket "a later row has a
        # different head" check counted fix rounds, reviews of newer commits
        # and author-loop rows as overturns (92-100% of the first run).
        if any(
            r.get("verdict") == "request_changes" and r.get("group") in strong and r.get("head") == head
            for r in later
        ):
            return "overturned"
        return "clean" if rec.get("merged") is True else "unresolved"
    if verdict == "request_changes":
        # Settlement is the earliest of the two the item names (review
        # 2026-11-11: checking ``fixed`` first let a later fix round shadow
        # the same-head strong approve that had already overturned the
        # request): a later strong approve of the SAME head overturns; an
        # approved review of a MOVED head fixes. Whichever the history
        # records first is what the outcome was.
        settlements = [
            (float(r.get("at") or 0.0), str(r.get("job_id") or ""), "overturned")
            for r in later
            if r.get("verdict") == "approve" and r.get("group") in strong and r.get("head") == head
        ]
        fix = next(
            (
                r
                for r in later
                if r.get("group") in strong and r.get("head") and r.get("head") != head and r.get("verdict") == "approve"
            ),
            None,
        )
        if fix is not None:
            settlements.append((float(fix.get("at") or 0.0), str(fix.get("job_id") or ""), "fixed"))
        if not settlements:
            return "unresolved"
        return min(settlements)[2]
    return "unresolved"


def finding_precision(rec: Mapping[str, Any]) -> float | None:
    """Share of findings citing a file inside the reviewed diff; None when
    there is nothing to check (no findings, or no recorded diff files)."""
    findings = rec.get("findings") or []
    files = rec.get("parent_files") or []
    if not findings or not files:
        return None
    wanted = {str(f).strip() for f in files}
    hit = sum(1 for f in findings if _location_file(f.get("location")) in wanted)
    return round(hit / len(findings), 3)


# ---------------------------------------------------------------- measures


def _share(part: int, whole: int) -> float | None:
    return round(part / whole * 100, 1) if whole else None


def measure(
    records: Iterable[Mapping[str, Any]],
    *,
    strong: Iterable[str],
    priors: Mapping[str, float] | None = None,
    min_n: int = DEFAULT_MIN_N,
    prior_weight: float = DEFAULT_PRIOR_WEIGHT,
) -> dict[str, Any]:
    """Per-group stats and a candidate ``measured`` block (never live)."""
    priors = dict(priors or {})
    by_group: dict[str, list[dict]] = {}
    for rec in records or ():
        by_group.setdefault(str(rec.get("group") or ""), []).append(dict(rec))
    models: dict[str, Any] = {}
    measured: dict[str, Any] = {}
    for group, recs in sorted(by_group.items()):
        outcomes = [classify_outcome(r, recs, strong=strong) for r in recs]
        resolved = [o for o in outcomes if o != "unresolved"]
        agree = sum(1 for o in outcomes if o in ("clean", "fixed"))
        overturn = sum(1 for o in outcomes if o == "overturned")
        lats = [r["latency_ms"] for r in recs if r.get("latency_ms") is not None]
        precs = [p for r in recs if (p := finding_precision(r)) is not None]
        tiers: dict[str, Any] = {}
        for tier in ("small", "medium", "large", "unknown"):
            idx = [i for i, r in enumerate(recs) if complexity_tier(r.get("parent_files")) == tier]
            if not idx:
                continue
            t_resolved = [outcomes[i] for i in idx if outcomes[i] != "unresolved"]
            t_agree = sum(1 for i in idx if outcomes[i] in ("clean", "fixed"))
            tiers[tier] = {"n": len(idx), "agreement_pct": _share(t_agree, len(t_resolved))}
        prior = priors.get(group)
        entry = {
            "n": len(recs),
            "resolved_n": len(resolved),
            "agreement_pct": _share(agree, len(resolved)),
            "overturn_pct": _share(overturn, len(resolved)),
            "structured_pct": _share(sum(1 for r in recs if r.get("structured")), len(recs)),
            "median_latency_ms": statistics.median(lats) if lats else None,
            "precision_pct": (round(sum(precs) / len(precs) * 100, 1) if precs else None),
            "tiers": tiers,
            "prior": prior,
        }
        if len(resolved) >= min_n:
            base = prior if prior is not None else 0.5
            entry["score"] = round((agree + prior_weight * base) / (len(resolved) + prior_weight), 3)
        else:
            entry["score"] = None
        models[group] = entry
        if entry["score"] is not None:
            measured[group] = {
                "score": entry["score"],
                "n": len(recs),
                "agreement_pct": entry["agreement_pct"],
                "overturn_pct": entry["overturn_pct"],
                "structured_pct": entry["structured_pct"],
                "median_latency_ms": entry["median_latency_ms"],
                "prior": prior,
            }
    return {"models": models, "measured": measured}


# ---------------------------------------------------------------- IO (read-only)


def load_history(
    get: Any, *, now: float | None = None, days: int = DEFAULT_DAYS, table: Mapping[str, Any] | None = None
) -> tuple[list[dict], list[str]]:
    """Review records from the bus: review children + their parents, windowed.

    ``get`` is a path -> payload callable (the whole-queue sweeps' reader).
    Only GET-shape reads; nothing is ever written.
    """
    import time as _time

    now = float(now if now is not None else _time.time())
    errors: list[str] = []
    children: list[dict] = []
    for status in ("done", "failed", "cancelled"):
        try:
            payload = get(f"/v1/jobs?kind=review&status={status}&limit=1000")
        except Exception as exc:  # one failed read costs only that status
            errors.append(f"{status}: {exc}")
            continue
        for row in (payload or {}).get("jobs") or []:
            if isinstance(row, dict) and row.get("id"):
                children.append(row)
    parents: dict[str, dict] = {}
    for child in children:
        pid = str(child.get("parent_job_id") or "")
        if pid and pid not in parents:
            try:
                row = get(f"/v1/jobs/{pid}")
            except Exception as exc:
                errors.append(f"{pid}: {exc}")
                continue
            if isinstance(row, dict) and row.get("id"):
                parents[pid] = row
    records = verdict_records([*parents.values(), *children], table=table)
    return history_window(records, now=now, days=days), errors


def merge_db_facts(records: list[dict], db_path: str) -> int:
    """Fold cp.db lifecycle facts (the merge marker) into records; read-only."""
    import sqlite3

    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except sqlite3.Error:
        return 0
    touched = 0
    try:
        try:
            rows = con.execute("SELECT job_id, base_merged_into_target FROM lifecycle").fetchall()
        except sqlite3.Error:
            return 0
        flags = {str(j): bool(f) for j, f in rows if f is not None}
        for rec in records:
            if rec.get("merged") is None:
                # The parent's delivery is what was merged; the record's own
                # job is never in the lifecycle table here, so the parent id
                # is the primary key. The own id is a defensive fallback for
                # rows that lack a parent reference. Both are stringified
                # before membership so an int id still matches the table's
                # stringified keys.
                pid = str(rec.get("parent_id")) if rec.get("parent_id") is not None else ""
                fid = str(rec.get("job_id")) if rec.get("job_id") is not None else ""
                key = pid if pid in flags else (fid if fid in flags else None)
                if key is not None:
                    rec["merged"] = flags[key]
                    touched += 1
    finally:
        con.close()
    return touched


def load_priors(path: str = DEFAULT_STRENGTH_PATH, table: Mapping[str, Any] | None = None) -> dict[str, float]:
    """Public scores per measured group (the prior), from the strength file."""
    try:
        with open(path) as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    models = data.get("models") or {}
    prior_model = (table if table is not None else load_group_table()).get("prior_model") or {}
    priors: dict[str, float] = {}
    for group, model in prior_model.items():
        hit = models.get(str(model)) if isinstance(models, Mapping) else None
        # models may be malformed (a list, a string, ...): never crash on a
        # non-dict entry, treat it as absent.
        hit = hit if isinstance(hit, Mapping) else {}
        score = hit.get("score")
        # bool is an int subclass; reject it explicitly so a true/false score
        # never silently becomes 0.0 / 1.0.
        if isinstance(score, (int, float)) and not isinstance(score, bool):
            priors[str(group)] = float(score)
    return priors


def render(stats: Mapping[str, Any]) -> str:
    """The report table the operator reads (one line per reviewer group).

    Every cell reads through ``.get`` with a blank default: a partial or
    foreign ``models`` entry (missing a key) renders a blank, never a
    ``KeyError`` that kills the CLI report.
    """
    header = (
        f"{'group':<20} {'n':>4} {'res':>4} {'agree%':>7} {'over%':>6} "
        f"{'struct%':>8} {'prec%':>6} {'med_lat':>8} {'prior':>6} {'score':>6}"
    )
    lines = [header, "-" * len(header)]
    models = stats.get("models") or {}
    for group, e in sorted(models.items(), key=lambda kv: (-(kv[1].get("score") or -1.0), kv[0])):
        entry = e if isinstance(e, Mapping) else {}
        lines.append(
            f"{group:<20} {str(entry.get('n', '')):>4} {str(entry.get('resolved_n', '')):>4} "
            f"{str(entry.get('agreement_pct', '')):>7} {str(entry.get('overturn_pct', '')):>6} "
            f"{str(entry.get('structured_pct', '')):>8} {str(entry.get('precision_pct', '')):>6} "
            f"{str(entry.get('median_latency_ms', '')):>8} {str(entry.get('prior', '')):>6} "
            f"{str(entry.get('score', '')):>6}"
        )
        tiers = entry.get("tiers") or {}
        for tier, t in sorted(tiers.items()):
            tier_entry = t if isinstance(t, Mapping) else {}
            lines.append(
                f"{'  tier ' + tier:<20} {str(tier_entry.get('n', '')):>4} {'':>4} "
                f"{str(tier_entry.get('agreement_pct', '')):>7}"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """CLI: print the table and the candidate ``measured`` block. Read-only."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--bus",
        default=None,
        help="bus base URL (default: env HIVE_BUS_URL; the address is deployment data, never shipped)",
    )
    parser.add_argument("--db", default=None, help="cp.db path (default: HIVE_CP_DB when the file exists)")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS)
    parser.add_argument("--min-n", type=int, default=DEFAULT_MIN_N)
    parser.add_argument("--strength", default=DEFAULT_STRENGTH_PATH)
    parser.add_argument("--groups", default=None, help="reviewer-name overlay (default: the repo overlay)")
    parser.add_argument("--json", action="store_true", help="print only the measured JSON block")
    args = parser.parse_args(argv)
    import os

    bus = str(args.bus or os.environ.get("HIVE_BUS_URL") or "").strip()
    if not bus:
        parser.error("no bus URL: pass --bus or set HIVE_BUS_URL")

    def get(path: str) -> Any:
        with urllib.request.urlopen(f"{bus.rstrip('/')}{path}", timeout=60) as resp:
            return json.load(resp)

    table = load_group_table(args.groups)
    records, errors = load_history(get, days=args.days, table=table)
    db_path = args.db or os.environ.get("HIVE_CP_DB") or ""
    if db_path:
        merge_db_facts(records, db_path)
    priors = load_priors(args.strength, table)
    # ``strong`` comes from the strength gate (prior >= 0.6): a strong
    # reviewer's verdict is what can overturn another reviewer's verdict.
    # This measurement never defines strength from itself.
    strong = {g for g, p in priors.items() if p >= 0.6}
    stats = measure(records, strong=strong, priors=priors, min_n=args.min_n)
    if args.json:
        print(json.dumps(stats["measured"], indent=2, sort_keys=True))
    else:
        print(render(stats))
        print()
        print(json.dumps({"measured": stats["measured"]}, indent=2, sort_keys=True))
    for err in errors[:5]:
        print(f"warning: {err}", file=sys.stderr)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
