"""Classify why a zoder loop job failed, and decide what the doctor does about it.

A failed loop row used to look the same whatever went wrong, so the doctor either
requeued it blindly or spawned an LLM triage job per cluster, and the triage queue
filled with rows that only needed the reviewer to come back. The loop now reports
its teardown reason (``ZODER_LOOP_RESULT`` stored by the worker as
``result.loop_result``, and ``projects/zoder-loop-events`` memories in MNEMOS);
this module turns that into a class and a policy. Everything here is fail-soft:
classification never raises and an unknown outcome keeps today's behaviour.
"""

from __future__ import annotations

import json
import os
import re
import urllib.request
from collections.abc import Callable

from hive.review_queue import EMPTY_DIFF_MARKERS as _EMPTY_DIFF_MARKERS

REVIEWER_UNAVAILABLE = "reviewer_unavailable"
AUTHOR_FAILED = "author_failed"
TIMEOUT = "timeout"
CRASH = "crash"
EXHAUSTED = "exhausted_request_changes"
NOTHING_TO_COMMIT = "nothing_to_commit"
APPROVED_UNMERGED = "approved_unmerged"
KILLED_BY_SIGNAL = "killed_by_signal"
CLONE_FAILED = "clone_failed"
EMPTY_DIFF = "empty_diff"
# Proven causes (2026-11-11): the loop labels these ``reviewer_unavailable`` /
# ``author_failed`` with ``no commits on top of base``, and the result tail
# names what really happened. Read from the tail, never from the label.
PROVIDER_FAILED = "provider_failed"  # the author's model provider failed, was unreachable or refused the context
DAEMON_FAULT = "daemon_fault"  # zoder exit 50: the daemon never acknowledged the session; nothing ran, nothing spent
FINALIZER_ERROR = (
    "finalizer_error"  # the finalizer could not commit (a skipped file, a git error): work is in the workspace
)
PUSH_REJECTED = "push_rejected"  # commits exist, the push was rejected
REVIEW_TOO_LARGE = "review_too_large"  # the review diff is above zoder's byte or chunk limit: a config/split decision
# The provider's prepaid balance is spent (2026-11-12): HTTP 402 Payment Required, "Insufficient credits ...
# billing.insufficient_credits". The worker line writes it as ``failure_reason`` (with ``author_error_kind``
# insufficient_credits); zoder's direct review call prints the body into the tail. A route fault like
# provider_failed, retried on another route; never the author's work.
PROVIDER_CREDITS_EXHAUSTED = "provider_credits_exhausted"
UNKNOWN = "unknown"

#: the classes a tail proves; every one of them is a route or tooling fault, never the code under review
PROVEN_CLASSES = frozenset(
    {PROVIDER_FAILED, PROVIDER_CREDITS_EXHAUSTED, DAEMON_FAULT, FINALIZER_ERROR, PUSH_REJECTED, REVIEW_TOO_LARGE}
)

# Cap on automatic requeues of one job for the classes that are not the job's fault.
MAX_AUTO_REQUEUES = 2

# A reviewer_unavailable requeue waits this long after the failure, doubling per
# requeue already spent (capped): an immediate requeue meets the same busy
# reviewer (live 2026-11-03, 01a1a037: requeued 60 s after each failure).
REVIEWER_REQUEUE_BACKOFF_SEC = 600.0
REVIEWER_REQUEUE_BACKOFF_MAX_SEC = 3600.0

# Why an EMPTY_DIFF row is parked: the doctor puts this text on the parked-for-review message.
EMPTY_DIFF_REASON = "author made no changes; the branch may already satisfy the task"

# What zoder's loop says when the author left nothing to review (and the
# worker's "no commits on top of base"): not a reviewer outage, but the loop
# used to tear down as ``reviewer_unavailable``. The one definition is
# ``hive.review_queue.EMPTY_DIFF_MARKERS`` (imported above).

#: The provider's credit is spent: the 402 body (zoder's direct call, the worker's provider_credit_error) or
#: the worker's own label. Checked before _PROVIDER_FAILED_RE: the same row may carry both.
_PROVIDER_CREDITS_RE = re.compile(
    r"provider_credits_exhausted|http 402\b|\b402 payment required|payment required"
    r"|insufficient[ _]credits|billing\.insufficient_credits",
    re.IGNORECASE,
)
#: What the author's model provider says when it failed the run (zoder's "last recorded reason").
#: "rejected the request" (2026-11-12) is the zeroclaw daemon's sentence for a 4xx the provider answered
#: (the 402 incident's 19 rows carried only that): the route's fault, not the author's.
_PROVIDER_FAILED_RE = re.compile(
    r"the selected model provider (?:failed|returned a server error|rejected the request)"
    r"|cannot reach the model provider"
    r"|exceeds the selected model'?s context window"
    r"|no real provider is configured"
    r"|is configured on multiple engine agents"
    r"|provider_(?:cooldown|rate_limited)",
    re.IGNORECASE,
)
#: zoder's daemon never ran the session (the same shapes ``hive.cp.disposition.daemon_fault_evidence`` reads).
_DAEMON_FAULT_RE = re.compile(
    r"cancel not confirmed.{0,200}daemon did not acknowledge|session_limit: daemon sessio|daemon\.sock is unreachable",
    re.IGNORECASE | re.DOTALL,
)
#: the author's OWN outcome in the text: a daemon fault is never read over one of these
_AUTHOR_OUTCOME_RE = re.compile(
    r"\bfinalizer=committed|review did not approve|push rejected|worktree still has uncommitted", re.IGNORECASE
)
#: the reviewer, not the author, broke the loop: a timeout or a truncated diff acquisition
_REVIEW_INFRA_RE = re.compile(
    r"reviewer [\w.:-]+: request timeout|review diff was truncated during acquisition|review chunk \d+/\d+: .{0,120}timeout",
    re.IGNORECASE,
)
_REVIEW_TOO_LARGE_RE = re.compile(
    r"review diff is \d+ bytes, above the \d+-byte limit|needs more than \d+ review chunks", re.IGNORECASE
)
_PUSH_REJECTED_RE = re.compile(r"push rejected|\[rejected\]|failed to push some refs", re.IGNORECASE)
_COST_RE = re.compile(r'"total_cost_usd"\s*:\s*([0-9]+(?:\.[0-9]+)?)')

_TEARDOWN_TO_CLASS = {
    "approved": APPROVED_UNMERGED,
    "reviewer_unavailable": REVIEWER_UNAVAILABLE,
    "author_failed": AUTHOR_FAILED,
    "timeout": TIMEOUT,
    "crash": CRASH,
    "exhausted": EXHAUSTED,
    "nothing_to_commit": NOTHING_TO_COMMIT,
}


def _seq(event: dict) -> int:
    """A sortable event sequence number, whatever the store put there.

    MNEMOS metadata is free-form and has been seen with ``seq`` as a string. A
    mixed str/int list makes ``sorted`` raise ``TypeError``, and because the whole
    fetcher is best-effort that used to return None — i.e. ONE mistyped event
    discarded the entire trail and the row classified as ``unknown`` instead of
    ``crash``/``timeout``. A value that cannot be an int sorts first rather than
    taking the trail with it.
    """
    try:
        return int(event.get("_seq") or 0)
    except (TypeError, ValueError):
        return 0


def _result_dict(job: dict) -> dict:
    res = job.get("result")
    if isinstance(res, str):
        try:
            res = json.loads(res)
        except ValueError:
            return {"raw": res}
    return res if isinstance(res, dict) else {}


# Exit codes of a worker stopped by SIGTERM / SIGKILL: the shell convention
# (128 + signal) and the negative form subprocess reports.
_SIGNAL_EXIT_CODES = frozenset({143, 137, -15, -9})
_SIGNAL_TEXT = ("killed by signal", "sigterm", "sigkill")
_LOCAL_ONLY_STATUS = "committed_local_stopped"


def _finalizer(res: dict) -> dict:
    fin = res.get("finalizer")
    return fin if isinstance(fin, dict) else {}


def _local_only(res: dict) -> bool:
    fin = _finalizer(res)
    return fin.get("status") == _LOCAL_ONLY_STATUS and fin.get("pushed") is not True


def has_local_only_commits(job: dict) -> bool:
    """True when the finalizer says commits exist only in the preserved workspace.

    That is ``committed_local_stopped`` with ``pushed`` not true (a missing flag is
    treated as not pushed: the safe reading). Never raises.
    """
    try:
        return _local_only(_result_dict(job))
    except Exception:  # noqa: BLE001
        return False


def _field_texts(job: dict, res: dict, keys: tuple[str, ...]) -> list[str]:
    """Lower-cased, stripped string values of ``keys`` from the result and the row."""
    out = []
    for src in (res, job):
        for k in keys:
            v = src.get(k)
            if isinstance(v, str) and v.strip():
                out.append(v.strip().lower())
    return out


def _structured_class(job: dict, res: dict) -> str | None:
    """KILLED_BY_SIGNAL / CLONE_FAILED from the structured result fields, else None."""
    code = res.get("exit_code")
    if isinstance(code, int) and not isinstance(code, bool) and code in _SIGNAL_EXIT_CODES:
        return KILLED_BY_SIGNAL
    if _local_only(res):
        return KILLED_BY_SIGNAL  # stopped with work only in the workspace: never requeue blind
    if any(t.startswith(CLONE_FAILED) for t in _field_texts(job, res, ("failure_reason", "error"))):
        return CLONE_FAILED
    if any(sig in t for t in _field_texts(job, res, ("failure_reason",)) for sig in _SIGNAL_TEXT):
        return KILLED_BY_SIGNAL
    return None


def _says_empty_diff(*values: object) -> bool:
    """True when any string among ``values`` carries an empty-diff marker."""
    return any(isinstance(v, str) and any(m in v.lower() for m in _EMPTY_DIFF_MARKERS) for v in values)


def _teardown_says_empty_diff(teardown: object) -> bool:
    if isinstance(teardown, dict):
        return _says_empty_diff(*teardown.values())
    return _says_empty_diff(teardown)


def _events_say_empty_diff(events: list[dict] | None) -> bool:
    """A ``review_response`` event whose error/summary/tail names the empty diff."""
    for ev in events or []:
        if (
            isinstance(ev, dict)
            and ev.get("phase") == "review_response"
            and _says_empty_diff(ev.get("error"), ev.get("summary"), ev.get("tail"))
        ):
            return True
    return False


def _iteration_is_empty(it: object) -> bool:
    """One loop iteration in which the author changed nothing.

    Only fields the loop reports: ``check_passed`` must be explicitly false, and
    the iteration must say no file/diff content exists (``files_changed`` 0 or an
    empty list, ``diff_lines`` 0, or ``substance`` "empty"). A missing field proves
    nothing, so an iteration with no such signal is not empty.
    """
    if not isinstance(it, dict) or it.get("check_passed") is not False:
        return False
    signals = []
    fc = it.get("files_changed")
    if isinstance(fc, list):
        signals.append(len(fc) == 0)
    elif isinstance(fc, int) and not isinstance(fc, bool):
        signals.append(fc == 0)
    dl = it.get("diff_lines")
    if isinstance(dl, int) and not isinstance(dl, bool):
        signals.append(dl == 0)
    if isinstance(it.get("substance"), str):
        signals.append(it["substance"].strip().lower() == "empty")
    return bool(signals) and all(signals)


def _empty_iterations_no_commits(res: dict, loop_result: dict) -> bool:
    """Every iteration changed nothing and the row recorded no commits."""
    its = loop_result.get("iterations") or loop_result.get("log")
    if not isinstance(its, list) or not its or not all(_iteration_is_empty(i) for i in its):
        return False
    if res.get("commits") or loop_result.get("commits"):
        return False
    if _finalizer(res).get("committed") is True:
        return False
    # A spend cap also leaves empty iterations + reviewer_unavailable; that is a real outage.
    return "budget exceeded" not in json.dumps(res, default=str).lower()


def _no_commits(res: dict) -> bool:
    """The run recorded no commits and the finalizer did not commit (an absent list is read as none)."""
    if res.get("commits"):
        return False
    loop_result = res.get("loop_result") if isinstance(res.get("loop_result"), dict) else {}
    if loop_result.get("commits"):
        return False
    return _finalizer(res).get("committed") is not True


def _cost_is_zero(res: dict, text: str) -> bool:
    """Proof that the run spent nothing: a recorded zero cost (unknown is NOT zero)."""
    value = res.get("total_cost")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value) == 0.0
    loop_result = res.get("loop_result") if isinstance(res.get("loop_result"), dict) else {}
    teardown = loop_result.get("teardown") if isinstance(loop_result.get("teardown"), dict) else {}
    cost = teardown.get("cost_usd")
    if isinstance(cost, (int, float)) and not isinstance(cost, bool):
        return float(cost) == 0.0
    found = [float(m.group(1)) for m in _COST_RE.finditer(text)]
    return bool(found) and found[-1] == 0.0


def proven_cause(res: dict, text: str) -> str | None:
    """The class the result TEXT proves, or None (the teardown label and the other rules decide).

    The loop writes ``reviewer_unavailable`` / ``author_failed`` with ``no commits
    on top of base`` whatever stopped it, and the backlog of 2026-11-11 was 40
    rows so labelled whose tails said the provider failed, the daemon never ran
    the session, the finalizer could not commit, or the review diff was over the
    limit. Each of those has its own answer, so each is its own class:

    * ``finalizer_error`` -- whatever the label, work sits in the workspace;
    * ``review_too_large`` -- the limit stopped the loop, commits or not;
    * with NO commits: ``provider_failed`` (the author never got a turn), a reviewer timeout / truncated diff
      (``reviewer_unavailable``, the existing class), or ``daemon_fault`` when
      the cancel was never acknowledged, no author outcome is in the text and
      the run provably spent nothing;
    * ``push_rejected`` -- commits exist, the push did not land.
    """
    finalizer = _finalizer(res)
    if finalizer.get("status") == "finalizer_error" or "finalizer=finalizer_error" in text:
        return FINALIZER_ERROR
    if _REVIEW_TOO_LARGE_RE.search(text):
        return REVIEW_TOO_LARGE  # with or without commits: the limit, not the author, stopped the loop
    if _no_commits(res):
        if _PROVIDER_CREDITS_RE.search(text):
            return PROVIDER_CREDITS_EXHAUSTED  # the account, not the author: HTTP 402 / the worker's label
        if _PROVIDER_FAILED_RE.search(text):
            return PROVIDER_FAILED
        if _REVIEW_INFRA_RE.search(text):
            return REVIEWER_UNAVAILABLE
        if _DAEMON_FAULT_RE.search(text) and not _AUTHOR_OUTCOME_RE.search(text) and _cost_is_zero(res, text):
            return DAEMON_FAULT
    if not _no_commits(res) and _PUSH_REJECTED_RE.search(text):
        return PUSH_REJECTED  # commits exist and the push did not land; a no-commit run has nothing to push
    return None


def fetch_loop_events(job_id: str, timeout: float = 4.0) -> list[dict] | None:
    """The job's ``zoder-loop-events`` from MNEMOS, oldest first; None if unavailable."""
    base, token = os.environ.get("MNEMOS_URL"), os.environ.get("MNEMOS_TOKEN")
    if not base or not token or not job_id:
        return None
    try:
        req = urllib.request.Request(
            base.rstrip("/") + "/v1/memories/search",
            data=json.dumps({"query": job_id, "subcategory": "zoder-loop-events", "limit": 50}).encode(),
            method="POST",
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + token},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - operator-configured URL
            body = json.load(resp)
        if isinstance(body, dict):
            rows = body.get("memories") or body.get("results") or []
        elif isinstance(body, list):
            rows = body
        else:
            rows = []
        events = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            meta = row.get("metadata") or {}
            if isinstance(meta, str):
                try:
                    meta = json.loads(meta)
                except ValueError:
                    meta = {}
            if meta.get("job_id") != job_id:
                continue
            try:
                payload = json.loads(row.get("content") or "{}")
            except ValueError:
                continue
            if isinstance(payload, dict):
                payload.setdefault("phase", meta.get("phase"))
                payload["_seq"] = meta.get("seq", 0)
                events.append(payload)
        return sorted(events, key=_seq)
    except Exception:  # noqa: BLE001 - diagnosis must never break the sweep
        return None


def classify(job: dict, events_fetcher: Callable[[str], list[dict] | None] = fetch_loop_events) -> str:
    """One class for a failed loop row. Never raises."""
    try:
        res = _result_dict(job)
        # One result text for every path that reads it; defined up front so the
        # teardown and event-loop checks below never reference an unbound name.
        text = " ".join(str(res.get(k) or "") for k in ("error", "failure_reason", "tail", "raw")).lower()
        loop_result = res.get("loop_result")
        loop_result = loop_result if isinstance(loop_result, dict) else {}
        teardown = loop_result.get("teardown")
        # Empty diff first: the loop reports it as reviewer_unavailable, and every
        # rule below would then wait for a reviewer that is not the problem.
        if _teardown_says_empty_diff(teardown):
            return EMPTY_DIFF
        # The tail's proof beats the teardown's label (2026-11-11): a provider
        # that failed, a daemon that never ran, a finalizer that could not
        # commit or an over-limit review diff are not "the author made no
        # changes", and reading them as empty_diff parked them for ever.
        proven = proven_cause(res, text)
        if proven:
            return proven
        tear_reason = teardown.get("reason") if isinstance(teardown, dict) else None
        if tear_reason == "reviewer_unavailable":
            if _empty_iterations_no_commits(res, loop_result):
                return EMPTY_DIFF
            if _events_say_empty_diff(events_fetcher(str(job.get("id") or ""))):
                return EMPTY_DIFF
            # zoder's empty review ("no review chunks were generated") lands in
            # the result text, not the teardown: it beats the teardown class or
            # the row is classified reviewer_unavailable and retried for ever.
            if _says_empty_diff(text):
                return EMPTY_DIFF
        if tear_reason in _TEARDOWN_TO_CLASS:
            return _TEARDOWN_TO_CLASS[tear_reason]
        structured = _structured_class(job, res)
        if structured:
            return structured
        events = events_fetcher(str(job.get("id") or ""))
        if _events_say_empty_diff(events):
            return EMPTY_DIFF
        if events:
            for ev in reversed(events):
                if ev.get("phase") == "teardown" and ev.get("reason") in _TEARDOWN_TO_CLASS:
                    # ``text`` is defined up front (see the build above), so the
                    # empty-diff override never touches an unbound name.
                    if ev["reason"] == "reviewer_unavailable" and _says_empty_diff(text):
                        return EMPTY_DIFF
                    return _TEARDOWN_TO_CLASS[ev["reason"]]
            phases = [e.get("phase") for e in events]
            if "teardown" not in phases:
                return CRASH  # a trail with no teardown: the loop died mid-way
        if _says_empty_diff(text):
            return EMPTY_DIFF
        if "reviewer_unavailable" in text:
            return REVIEWER_UNAVAILABLE
        if "nothing_to_commit" in text:
            return NOTHING_TO_COMMIT
        reasons = " ".join(_field_texts(job, res, ("error", "failure_reason")))
        if any(sig in reasons for sig in _SIGNAL_TEXT):
            return KILLED_BY_SIGNAL
        if "timed out" in text or "timeout" in text:
            return TIMEOUT
    except Exception:  # noqa: BLE001
        pass
    return UNKNOWN


def reviewer_healthy(url: str | None = None, timeout: float = 3.0) -> bool:
    """Bounded probe of the production reviewer.

    The URL comes from ``DOCTOR_REVIEWER_HEALTH_URL`` (no baked-in address). With
    no URL configured there is nothing to probe, so the reviewer is assumed
    healthy and the requeue cap alone bounds retries. Unreachable = unhealthy.
    """
    url = url or os.environ.get("DOCTOR_REVIEWER_HEALTH_URL", "").strip()
    if not url:
        return True
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - operator-configured URL
            return 200 <= resp.status < 300
    except Exception:  # noqa: BLE001
        return False


def requeue_backoff_sec(requeues_so_far: int) -> float:
    """How long after its failure a reviewer_unavailable row waits before a requeue."""
    step = min(max(0, int(requeues_so_far)), 16)  # the cap is reached long before 2**16
    return min(REVIEWER_REQUEUE_BACKOFF_SEC * (2**step), REVIEWER_REQUEUE_BACKOFF_MAX_SEC)


def decide(
    cls: str,
    requeues_so_far: int,
    reviewer_ok: Callable[[], bool] = reviewer_healthy,
    local_commits_only: bool = False,
    since_failure: float | None = None,
) -> str:
    """What the sweep does with a failed row of this class.

    ``requeue``      resubmit it (existing resubmit path)
    ``hold``         do nothing this pass (cause is outside the job; retry later)
    ``needs_review`` stop automation, a human or the review lane looks once
    ``skip``         not the auto-requeue path (approved work waits for a merge)
    ``default``      unknown outcome: today's behaviour

    ``local_commits_only`` (see ``has_local_only_commits``): the work exists only in
    the preserved workspace, so a killed row is parked for a rescue and never requeued.

    ``since_failure`` (seconds since the row failed; None when unknown): a
    reviewer_unavailable row is held until ``requeue_backoff_sec`` has passed.
    """
    if cls == KILLED_BY_SIGNAL:
        # Not the job's fault, but a requeue would start from a fresh clone and
        # strand commits that were never pushed.
        if local_commits_only or requeues_so_far >= MAX_AUTO_REQUEUES:
            return "needs_review"
        return "requeue"
    if cls == CLONE_FAILED:  # transient failure to reach the git remote
        return "needs_review" if requeues_so_far >= MAX_AUTO_REQUEUES else "requeue"
    if cls == REVIEWER_UNAVAILABLE:
        if requeues_so_far >= MAX_AUTO_REQUEUES:
            return "needs_review"
        if since_failure is not None and since_failure < requeue_backoff_sec(requeues_so_far):
            return "hold"
        return "requeue" if reviewer_ok() else "hold"
    if cls in (AUTHOR_FAILED, TIMEOUT, CRASH, PROVIDER_FAILED, PROVIDER_CREDITS_EXHAUSTED, DAEMON_FAULT):
        # provider_failed / daemon_fault (2026-11-11), provider_credits_exhausted (2026-11-12): the author
        # never got a turn, so a retry on another route or host loses nothing; the cap still bounds it
        return "needs_review" if requeues_so_far >= MAX_AUTO_REQUEUES else "requeue"
    if cls in (FINALIZER_ERROR, PUSH_REJECTED, REVIEW_TOO_LARGE):
        # work exists (in the workspace, or unpushed) or a limit needs a person: never a blind requeue
        return "needs_review"
    if cls in (EXHAUSTED, NOTHING_TO_COMMIT, EMPTY_DIFF):  # EMPTY_DIFF: a retry sees the same diff
        return "needs_review"
    if cls == APPROVED_UNMERGED:
        return "skip"
    return "default"


def cluster_is_infrastructure(classes: list[str]) -> bool:
    """True when every failure in a cluster is a class the doctor handles
    deterministically, so no LLM triage job should be created for it."""
    return bool(classes) and all(c != UNKNOWN for c in classes)
