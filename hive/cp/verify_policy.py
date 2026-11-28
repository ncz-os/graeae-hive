"""Verify policy: verify merge candidates, once per settled head (operator 2026-11-07).

Measured on the bus (latest 1000 jobs, 2026-11-07): 576 were ``verify:build:*``
(58 %), 38-65 an hour against a fleet throughput of about 60 jobs an hour.
Heads multiply: a ``[refresh]`` merges the moved lane target into every
approved-waiting branch, author fix rounds and review children push to the
author's branch, and the verifier loop verified EVERY new head at once.

The policy keeps the merge gate (a merge still needs a green suite at its
exact head, read from ``base_suite_cache``) and cuts the volume:

1. **approval first** -- a head is verified only when its branch is a merge
   candidate: a row of the branch is ``merge_ready`` or carries an approving
   review verdict (an approve on an earlier head counts: the branch is past
   its first review).  Nothing waits on a verification before review, so the
   gate cannot deadlock.
2. **debounce** -- a branch is verified only once its head has been still for
   ``debounce_s`` (default 20 min) since the last delivery on the branch, so a
   burst of refresh/fix commits is verified once, at the last head.
3. **inheritance** -- a head that is a CLEAN merge of lane-target history into
   a head already verified green (two parents, the merge tree equals git's own
   ``merge-tree`` result, and the target side touches none of the files the
   branch changed) inherits that verification: the decision records
   ``inherited_from=<sha>`` and the live runner copies the source head's
   ``base_suite_cache`` row.  ``HIVE_CP_VERIFY_INHERIT=off`` is the switch.
4. **caps** -- at most ``max_inflight_repo`` heads per repo and
   ``max_inflight_branch`` per branch are verified at once; merge_ready rows
   go first.
5. **counters** -- every policy decision carries ``inputs.verify_policy``, and
   :func:`simulate` replays the policy over a bus listing (``python -m
   hive.cp.verify_policy --jobs jobs.json``).

``HIVE_CP_VERIFY_POLICY=off`` restores the verify-every-head behaviour.  The
policy only chooses WHICH heads to verify; lane B exclusion, dry_run and the
retry gate stay where they were (``live_verifier``).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass
from typing import Any

POLICY_ENV = "HIVE_CP_VERIFY_POLICY"
REQUIRE_APPROVAL_ENV = "HIVE_CP_VERIFY_REQUIRE_APPROVAL"
DEBOUNCE_ENV = "HIVE_CP_VERIFY_DEBOUNCE_S"
INHERIT_ENV = "HIVE_CP_VERIFY_INHERIT"
MAX_REPO_ENV = "HIVE_CP_VERIFY_MAX_INFLIGHT_REPO"
MAX_BRANCH_ENV = "HIVE_CP_VERIFY_MAX_INFLIGHT_BRANCH"

DEFAULT_DEBOUNCE_S = 1200.0
DEFAULT_MAX_INFLIGHT_REPO = 4
DEFAULT_MAX_INFLIGHT_BRANCH = 1
#: inheritance checks (a handful of read-only git commands each) per tick
INHERIT_CHECKS_PER_TICK = 20

RULE_AWAITING_APPROVAL = "verify_awaiting_approval"
RULE_DEBOUNCE = "verify_debounce"
RULE_INHERITED = "verified_by_inheritance"
RULE_CAP_BRANCH = "verify_cap_branch"
RULE_CAP_REPO = "verify_cap_repo"

APPROVE_WORDS = frozenset({"approve", "approved", "lgtm_structured"})
APPROVED_STATES = frozenset({"merge_ready", "stale_approval"})
REPORT_KINDS = ("review:", "verify:", "triage:")
OFF_WORDS = ("0", "off", "false", "no", "disabled")


@dataclass(frozen=True)
class VerifyPolicy:
    enabled: bool = True
    require_approval: bool = True
    debounce_s: float = DEFAULT_DEBOUNCE_S
    inherit: bool = True
    max_inflight_repo: int = DEFAULT_MAX_INFLIGHT_REPO
    max_inflight_branch: int = DEFAULT_MAX_INFLIGHT_BRANCH


def _on(raw: Any, default: bool) -> bool:
    text = str(raw or "").strip().lower()
    if not text:
        return default
    return text not in OFF_WORDS


def _number(raw: Any, default: float, *, minimum: float = 0.0) -> float:
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return value if value >= minimum else default


def policy_from_env(env: Mapping[str, str] | None = None) -> VerifyPolicy:
    source = os.environ if env is None else env
    return VerifyPolicy(
        enabled=_on(source.get(POLICY_ENV), True),
        require_approval=_on(source.get(REQUIRE_APPROVAL_ENV), True),
        debounce_s=_number(source.get(DEBOUNCE_ENV), DEFAULT_DEBOUNCE_S),
        inherit=_on(source.get(INHERIT_ENV), True),
        max_inflight_repo=int(_number(source.get(MAX_REPO_ENV), DEFAULT_MAX_INFLIGHT_REPO, minimum=1)),
        max_inflight_branch=int(_number(source.get(MAX_BRANCH_ENV), DEFAULT_MAX_INFLIGHT_BRANCH, minimum=1)),
    )


# ---- row facts ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    return str(value or "").strip()


def _same(left: Any, right: Any) -> bool:
    a, b = _text(left).lower(), _text(right).lower()
    if not a or not b:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


def branch_key(row: Mapping[str, Any]) -> tuple[str, str] | None:
    repo, branch = _text(row.get("repo")), _text(row.get("head_branch"))
    if not repo or not branch:
        return None
    return repo, branch


def created_at(row: Mapping[str, Any]) -> float | None:
    """The UUIDv7 time of the row's id, else ``started_at``/``entered_at``."""
    jid = _text(row.get("job_id") or row.get("id")).replace("-", "")
    if len(jid) == 32 and jid[12] == "7":
        try:
            return int(jid[:12], 16) / 1000.0
        except ValueError:
            pass
    for name in ("started_at", "entered_at"):
        value = row.get(name)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return float(value)
    return None


def _delivered_at(row: Mapping[str, Any]) -> float | None:
    value = row.get("ended_at")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
        return float(value)
    return created_at(row)


def row_approves(row: Mapping[str, Any]) -> bool:
    if _text(row.get("state")) in APPROVED_STATES:
        return True
    word = _text(row.get("review_verdict")).lower().replace("-", "_")
    return word in APPROVE_WORDS


def approved_branches(rows: Iterable[Mapping[str, Any]]) -> set[tuple[str, str]]:
    return {key for row in rows if row_approves(row) and (key := branch_key(row)) is not None}


def last_head_change(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], float]:
    """``(repo, branch) -> the newest delivery time`` over every non-report row of the branch."""
    out: dict[tuple[str, str], float] = {}
    for row in rows:
        if _text(row.get("kind")).startswith(REPORT_KINDS):
            continue
        key = branch_key(row)
        at = _delivered_at(row)
        if key is None or at is None:
            continue
        out[key] = max(out.get(key, 0.0), at)
    return out


#: statuses in which a verify child has not yet produced a verdict
OPEN_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})


def _is_verify_child(row: Mapping[str, Any]) -> bool:
    """A verify child is a ``verify:`` job or a ``[verify]`` build of the parent."""
    return _text(row.get("kind")).startswith("verify:") or "[verify]" in _text(row.get("description"))


def _child_head(row: Mapping[str, Any]) -> str:
    head = _text(row.get("verification_head") or row.get("head_sha"))
    if not head:
        result = row.get("result")
        if isinstance(result, Mapping):
            head = _text(result.get("head_sha") or result.get("remote_sha"))
    return head.lower()[:12]


def inflight(rows: Iterable[Mapping[str, Any]]) -> tuple[Counter, Counter]:
    """Distinct heads with a verification RUNNING, per repo and per branch.

    Count only verify children that are still queued/offered/claimed/running.
    The old form counted every row whose stale ``verification_open`` fact was
    true, so terminal or phantom rows read as in-flight (2026-11-08 live:
    inflight_repo 35/39 while only five verify children existed and none
    pending). A child with no recorded head still counts once, under its id.
    """
    seen: set[tuple[str, str, str]] = set()
    for row in rows:
        if not _is_verify_child(row):
            continue
        if _text(row.get("status")) not in OPEN_CHILD_STATUSES:
            continue
        key = branch_key(row)
        if key is None:
            continue
        head = _child_head(row) or _text(row.get("id"))
        seen.add((key[0], key[1], head))
    per_repo: Counter = Counter(repo for repo, _branch, _head in seen)
    per_branch: Counter = Counter((repo, branch) for repo, branch, _head in seen)
    return per_repo, per_branch


class Context:
    """One tick's policy view of the rows: approvals, head-change times and the in-flight counts."""

    def __init__(self, policy: VerifyPolicy, rows: list[Mapping[str, Any]], *, now: float):
        self.policy = policy
        self.now = float(now)
        self.approved = approved_branches(rows)
        self.changed = last_head_change(rows)
        self.repo_open, self.branch_open = inflight(rows)

    def order(self, rows: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
        """merge_ready first, then the branch whose head settled longest ago (stable)."""

        def key(row: Mapping[str, Any]) -> tuple[int, float]:
            branch = branch_key(row)
            return (
                0 if _text(row.get("state")) == "merge_ready" else 1,
                self.changed.get(branch, 0.0) if branch else 0.0,
            )

        return sorted(rows, key=key)

    def counters(self, row: Mapping[str, Any]) -> dict[str, Any]:
        key = branch_key(row)
        changed = self.changed.get(key) if key else None
        return {
            "approved": bool(key in self.approved) if key else False,
            "since_head_change_s": round(self.now - changed, 1) if changed is not None else None,
            "inflight_repo": int(self.repo_open.get(key[0], 0)) if key else 0,
            "inflight_branch": int(self.branch_open.get(key, 0)) if key else 0,
            "debounce_s": self.policy.debounce_s,
            "max_inflight_repo": self.policy.max_inflight_repo,
            "max_inflight_branch": self.policy.max_inflight_branch,
        }

    def gate(self, row: Mapping[str, Any]) -> tuple[str, float | None]:
        """``(rule, retry_at)`` when the row must wait; ``("", None)`` when it may be verified now."""
        key = branch_key(row)
        if key is None:
            return "", None
        if self.policy.require_approval and key not in self.approved:
            return RULE_AWAITING_APPROVAL, None
        changed = self.changed.get(key)
        if changed is not None and self.now - changed < self.policy.debounce_s:
            return RULE_DEBOUNCE, changed + self.policy.debounce_s
        if self.branch_open.get(key, 0) >= self.policy.max_inflight_branch:
            return RULE_CAP_BRANCH, None
        if self.repo_open.get(key[0], 0) >= self.policy.max_inflight_repo:
            return RULE_CAP_REPO, None
        return "", None

    def submitted(self, row: Mapping[str, Any]) -> None:
        key = branch_key(row)
        if key is not None:
            self.repo_open[key[0]] += 1
            self.branch_open[key] += 1


# ---- inheritance -------------------------------------------------------------------------


def _git_out(port: Any, repo: str, *args: str) -> str | None:
    try:
        code, out, _err = port.run_git(repo, *args)
    except Exception:  # noqa: BLE001 - an unreadable answer is unknown, never "inherits"
        return None
    return out if code == 0 else None


def _is_ancestor(port: Any, repo: str, ancestor: str, descendant: str) -> bool:
    try:
        code, _out, _err = port.run_git(repo, "merge-base", "--is-ancestor", ancestor, descendant)
    except Exception:  # noqa: BLE001
        return False
    return code == 0


def inherits_from(port: Any, repo: str, head: str, green_heads: Iterable[str], target_tip: str) -> str | None:
    """The verified green head ``head`` inherits from, or ``None``.

    ``head`` must be a two-parent merge commit; one parent a green head of the
    branch, the other an ancestor of the lane target tip; the merge tree must be
    exactly git's own clean ``merge-tree`` of the two (no hand edits); and the
    target side (merge-base..other) must touch none of the branch's files
    (merge-base..green head).  Anything unreadable is ``None``.
    """
    if not head or not target_tip or not callable(getattr(port, "run_git", None)):
        return None
    line = _git_out(port, repo, "rev-list", "--parents", "-n", "1", head)
    parts = (line or "").split()
    if len(parts) != 3:
        return None
    green = [g for g in green_heads if g]
    tree = _git_out(port, repo, "rev-parse", f"{head}^{{tree}}")
    if not tree:
        return None
    for prior, other in ((parts[1], parts[2]), (parts[2], parts[1])):
        if not any(_same(prior, g) for g in green):
            continue
        if not _is_ancestor(port, repo, other, target_tip):
            continue
        try:
            code, out, _err = port.run_git(repo, "merge-tree", "--write-tree", "--no-messages", prior, other)
        except Exception:  # noqa: BLE001
            continue
        merged = (out or "").splitlines()[0].strip() if out else ""
        if code != 0 or merged != tree:
            continue
        base = _git_out(port, repo, "merge-base", prior, other)
        if not base:
            continue
        mine = _git_out(port, repo, "diff", "--name-only", base, prior)
        theirs = _git_out(port, repo, "diff", "--name-only", base, other)
        if mine is None or theirs is None:
            continue
        if set(mine.splitlines()) & set(theirs.splitlines()):
            continue
        return prior
    return None


def _green(row: Mapping[str, Any]) -> bool:
    from hive.cp.runner import suite_verdict

    return suite_verdict(row.get("tests_base"), row.get("tests_head")) == []


#: (repo, head, green heads, target tip) -> answer; every input is an immutable sha
_INHERIT_CACHE: dict[tuple[str, str, tuple[str, ...], str], str | None] = {}
INHERIT_CACHE_MAX = 4096


def inheritance_for_rows(
    rows: Iterable[Mapping[str, Any]], port: Any, *, now: float, budget: int = INHERIT_CHECKS_PER_TICK
) -> dict[tuple[str, str], str]:
    """``(repo, head[:12]) -> inherited_from`` for delivered, unverified heads (blocking: run in a thread)."""
    rows = list(rows)
    green: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in rows:
        key = branch_key(row)
        verified = _text(row.get("verified_head"))
        if key is not None and verified and _green(row):
            green[key].add(verified)
    out: dict[tuple[str, str], str] = {}
    tips: dict[tuple[str, str], str] = {}
    checks = 0
    for row in rows:
        key = branch_key(row)
        head = _text(row.get("head_sha"))
        if key is None or not head or key not in green or _text(row.get("kind")).startswith(REPORT_KINDS):
            continue
        if _same(row.get("verified_head"), head) or any(_same(head, g) for g in green[key]):
            continue
        short = (key[0], head.lower()[:12])
        if short in out:
            continue
        target = _text(row.get("target_branch") or row.get("base_branch"))
        if not target:
            continue
        tip_key = (key[0], target)
        if tip_key not in tips:
            try:
                tips[tip_key] = _text(port.current(key[0], target))
            except Exception:  # noqa: BLE001 - an unreadable target is no inheritance
                tips[tip_key] = ""
        tip = tips[tip_key]
        if not tip:
            continue
        cache_key = (key[0], head, tuple(sorted(green[key])), tip)
        if cache_key in _INHERIT_CACHE:
            answer = _INHERIT_CACHE[cache_key]
        else:
            if checks >= budget:
                continue
            checks += 1
            answer = inherits_from(port, key[0], head, sorted(green[key]), tip)
            if len(_INHERIT_CACHE) >= INHERIT_CACHE_MAX:
                _INHERIT_CACHE.clear()
            _INHERIT_CACHE[cache_key] = answer
        if answer:
            out[short] = answer
    del now
    return out


# ---- dry-run replay over a bus listing ---------------------------------------------------


def _result(job: Mapping[str, Any]) -> dict[str, Any]:
    value = job.get("result")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


def _verify_head(job: Mapping[str, Any]) -> str:
    head = _text(_result(job).get("head_sha"))
    if head:
        return head.lower()
    text = _text(job.get("description"))
    marker = "verification of "
    if marker in text:
        return text.split(marker, 1)[1][:12].lower().rstrip(".")
    return ""


def _review_approves(job: Mapping[str, Any]) -> bool:
    if job.get("status") != "done":
        return False
    try:
        from hive import review_verdict

        verdict = review_verdict.child_verdict(_result(job)) or {}
        word = _text(verdict.get("verdict")).lower().replace("-", "_")
    except Exception:  # noqa: BLE001 - the replay reads what it can
        word = ""
    if not word:
        result = _result(job)
        reviewer = result.get("reviewer") if isinstance(result.get("reviewer"), Mapping) else {}
        word = _text(result.get("verdict") or reviewer.get("verdict")).lower().replace("-", "_")
    return word in APPROVE_WORDS


def simulate(
    jobs: Iterable[Mapping[str, Any]],
    policy: VerifyPolicy,
    *,
    window_end: float | None = None,
    inherit_check: Callable[[str, str, str, list[str]], str | None] | None = None,
) -> dict[str, Any]:
    """How many of the listing's verify jobs the policy would have submitted.

    Per branch the heads are ordered by first appearance (the first verify job
    of the head, or the delivering job's end).  A head becomes eligible at
    ``max(first_seen + debounce, first approval on the branch)``; it is verified
    under the policy when it is still the branch's newest head at that time (and
    the window has not ended).  One verify job is kept per verified head (the
    first observed at/after eligibility, else one); the rest are avoided with a
    reason.  ``inherit_check(repo, branch, head, prior_green_heads)`` answers inheritance
    (the CLI wires the ARGONAS port); ``None`` counts no inheritance.  The
    in-flight caps delay work and are not counted as avoided.
    """
    jobs = [j for j in jobs if isinstance(j, Mapping)]
    times = [t for j in jobs if (t := created_at(j)) is not None and t < 4e9]
    end = float(window_end) if window_end is not None else (max(times) if times else 0.0)
    verifies: dict[tuple[str, str], dict[str, list[tuple[float, Mapping[str, Any]]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    approvals: dict[tuple[str, str], list[float]] = defaultdict(list)
    deliveries: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for job in jobs:
        key = branch_key(job)
        if key is None:
            continue
        kind = _text(job.get("kind"))
        at = created_at(job)
        if at is None or at > 4e9:
            continue
        if kind.startswith("verify:"):
            head = _verify_head(job)
            if head:
                verifies[key][head[:12]].append((at, job))
        elif kind.startswith("review:"):
            if _review_approves(job):
                approvals[key].append(float(job.get("ended_at") or at))
        else:
            head = _text(_result(job).get("head_sha") or _result(job).get("remote_sha")).lower()
            if head and job.get("ended_at"):
                deliveries[key][head[:12]] = min(deliveries[key].get(head[:12], 9e18), float(job["ended_at"]))
    total = sum(len(v) for heads in verifies.values() for v in heads.values())
    kept = 0
    deferred_heads = 0
    reasons: Counter = Counter()
    per_branch: dict[str, dict[str, int]] = {}
    for key, heads in verifies.items():
        first_seen = {
            head: min([at for at, _ in runs] + ([deliveries[key][head]] if head in deliveries[key] else []))
            for head, runs in heads.items()
        }
        for head, at in deliveries[key].items():
            first_seen.setdefault(head, at)
        order = sorted(first_seen, key=lambda h: first_seen[h])
        approved_at = min(approvals[key]) if approvals[key] else None
        green: list[str] = []
        branch_kept = 0
        for index, head in enumerate(order):
            runs = sorted(heads.get(head, []), key=lambda item: item[0])
            if not runs:
                continue
            nxt = first_seen[order[index + 1]] if index + 1 < len(order) else None
            eligible = first_seen[head] + (policy.debounce_s if policy.enabled else 0.0)
            if policy.enabled and policy.require_approval:
                eligible = max(eligible, approved_at) if approved_at is not None else None
            if not policy.enabled:
                kept += len(runs)
                branch_kept += len(runs)
                continue
            if nxt is not None and (eligible is None or nxt <= eligible):
                reasons["superseded_before_eligible"] += len(runs)
                continue
            if eligible is None or eligible > end:
                # the branch's newest head, deferred, not proven avoided: an approval after the window would
                # verify it once, so the lower bound of the saving subtracts one job per deferred head
                reasons["awaiting_approval_at_window_end" if approved_at is None else "pending_at_window_end"] += len(
                    runs
                )
                deferred_heads += 1
                continue
            if (
                policy.inherit
                and inherit_check is not None
                and green
                and inherit_check(key[0], key[1], _verify_head(runs[0][1]), list(green))
            ):
                reasons["inherited"] += len(runs)
                green.append(_verify_head(runs[0][1]))
                continue
            # Conservative: every run at/after eligibility is kept (retries after a failure, and re-runs the
            # policy does not address); only the runs before the head became a candidate are avoided.
            after = [item for item in runs if item[0] >= eligible] or [runs[-1]]
            kept += len(after)
            branch_kept += len(after)
            reasons["ran_before_eligible"] += len(runs) - len(after)
            if any(_green_job(item[1]) for item in after):
                green.append(_verify_head(after[0][1]))
        per_branch[f"{key[0]}:{key[1]}"] = {
            "legacy": sum(len(v) for v in heads.values()),
            "policy": branch_kept,
        }
    top = sorted(per_branch.items(), key=lambda item: -item[1]["legacy"])[:15]
    return {
        "policy": asdict(policy),
        "window_end": end,
        "verify_jobs": total,
        "policy_verify_jobs": kept,
        "avoided": total - kept,
        "avoided_pct": round(100.0 * (total - kept) / total, 1) if total else 0.0,
        # heads still waiting at the window end: each may cost one verification later
        "deferred_heads": deferred_heads,
        "avoided_lower_bound": max(total - kept - deferred_heads, 0),
        "by_reason": dict(reasons),
        "branches": len(verifies),
        "top_branches": dict(top),
    }


def _green_job(job: Mapping[str, Any]) -> bool:
    from hive.cp.runner import suite_verdict

    result = _result(job)
    return suite_verdict(result.get("tests_base"), result.get("tests_head")) == []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay the verify policy over a bus job listing (read-only).")
    parser.add_argument("--jobs", required=True, help="JSON from GET /v1/jobs (a list, or {'jobs': [...]})")
    parser.add_argument("--inherit-ssh", action="store_true", help="answer inheritance over the ARGONAS port")
    parser.add_argument("--debounce-s", type=float, default=None)
    args = parser.parse_args(argv)
    with open(args.jobs, encoding="utf-8") as handle:
        data = json.load(handle)
    jobs = data.get("jobs", []) if isinstance(data, Mapping) else data
    policy = policy_from_env()
    if args.debounce_s is not None:
        policy = VerifyPolicy(**{**asdict(policy), "debounce_s": args.debounce_s})
    check = None
    if args.inherit_ssh:
        from hive.cp import live_mergetrain

        port = live_mergetrain.SshMergePort()
        base_of: dict[tuple[str, str], str] = {}
        for job in jobs:
            key = branch_key(job)
            if key is not None and job.get("base_branch"):
                base_of[key] = str(job["base_branch"])

        def check(repo: str, branch: str, head: str, green_heads: list[str]) -> str | None:
            full = _git_out(port, repo, "rev-parse", "--verify", "-q", f"{head}^{{commit}}") or ""
            target = base_of.get((repo, branch), "")
            try:
                tip = _text(port.current(repo, target)) if target else ""
            except Exception:  # noqa: BLE001
                tip = ""
            fulls = [_git_out(port, repo, "rev-parse", "--verify", "-q", f"{g}^{{commit}}") or "" for g in green_heads]
            return inherits_from(port, repo, full, fulls, tip) if full and tip else None

    report = simulate(jobs, policy, inherit_check=check)
    json.dump(report, sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
