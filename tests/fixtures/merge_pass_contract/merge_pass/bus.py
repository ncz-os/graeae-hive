"""Reading the Hive bus: which branch is approved, by whom, for which commit.

The bus is the control plane at ``HIVE_BUS_URL`` (default: the PYTHIA bus).
The merge pass only ever issues two calls: ``GET /v1/jobs`` to read, and —
when applying — the documented supersede/continue calls.  Nothing here
restarts the bus or writes to it while reading.

A branch is mergeable when a named, non-author model approved the branch tip
``H`` (task 2026-11-01):

1. the approval is on ``H`` itself, or
2. it is on a verdict-only descendant of ``H`` (``review <sha>`` with no
   change of its own -- the reviewer re-reviewed content that is an
   ancestor of the tip), or
3. the row records ``result.review_state.state == "approved_mergeable"``.

...AND the approver satisfies the merge QUORUM (task 2026-11-01, second
operator rule): a STRONG family must approve the tip, a weak local reviewer
(``cerberus-reviewer``, ``tydeus-reviewer``) never does it alone, and an
unanswered high/critical located finding on the same tip blocks the merge
even when a strong reviewer approved.  The rule itself lives in
``merge_pass.quorum``; this module only gathers the evidence for it and
keeps the decision on each ``Candidate`` (``bus.explain`` replays it).

The approval forms seen on the bus today, in order of preference:

* ``result.verdict == "APPROVE"`` with ``result.reviewer_model`` and
  ``result.reviewed_sha`` -- the structured approve;
* ``result.review_state.state == "approved_mergeable"`` -- the recorded
  review state, which also carries the reviewer;
* ``result.state == "approved_mergeable"`` / ``job["state"] ==
  "approved_mergeable"`` -- the same state recorded on the row itself.

An approval only counts when the evidence it was recorded against matches
the content being merged (``result.commit_evidence``: files changed and a
diff sha).  A FAIL row that still carries an old approve evidence dict is a
superseded review, never a verdict.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any

from . import quorum

APPROVED_STATES = ("approved_mergeable",)
APPROVED_VERDICTS = ("APPROVE", "APPROVED")
REJECTED_VERDICTS = ("REJECT", "REJECTED", "NEEDS-CHANGES", "CHANGES-REQUESTED")
# A row in one of these states has work (or a review) in flight: neither its
# absence of a verdict nor a stale result is an approval.  ``needs-review``
# is NOT here: it is the doctor's triage queue, where a delivered row waits
# with its recorded ``review_state`` -- reading it as "in flight" hid every
# approved_mergeable row from the pass (2026-11-02, job 01a19897-5b18).
OPEN_STATUSES = (
    "queued",
    "queued_rescue",
    "offered",
    "claimed",
    "running",
)
REVIEW_QUEUE_STATUSES = ("needs-review", "needs_review")
DEAD_STATUSES = ("failed", "cancelled", "canceled", "superseded", "rejected")

# The bus caps one page of GET /v1/jobs at 1000 rows and has no offset; it
# serves terminal rows first.  The pass reads the largest page, and when the
# bus says there are more rows than it served, reads each open status on its
# own so an open row can never fall off the end of the list.
PAGE_LIMIT = 1000
OPEN_LISTING_STATUSES = ("needs-review", "queued", "offered", "claimed", "running")
DONE_LISTING_STATUSES = ("done", "failed", "failed_completion", "cancelled", "dead-letter")

# Placeholders that are not a model name.
UNNAMED = ("", "unknown", "none", "null", "n/a", "-")


# ---------------------------------------------------------------------------
# Bus access
# ---------------------------------------------------------------------------
class BusError(RuntimeError):
    """The bus answered with something unusable."""


class BusHTTPError(BusError):
    """The bus answered with an HTTP error status; ``code`` keeps it."""

    def __init__(self, message: str, code: int):
        super().__init__(message)
        self.code = code


class Bus:
    """Minimal, stdlib-only client for the Hive job endpoints.

    Every write is ``PATCH /v1/jobs/{id}`` or ``POST /v1/jobs`` -- the live
    bus has no ``/cancel`` or ``/evidence`` route (both 404; checked against
    PYTHIA's ``/openapi.json`` on 2026-11-02).  Mutating calls carry
    ``X-Hive-Actor`` naming the pass's own registered agent.
    """

    def __init__(self, url: str, timeout: int = 60, actor: str | None = None):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self.actor = actor
        # True when the last ``jobs()`` read could not see every row.
        self.truncated = False

    def _request(self, method: str, path: str, body: dict | None = None) -> Any:
        data = None
        headers = {"User-Agent": "merge-pass/1"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["content-type"] = "application/json"
        if self.actor and method in ("POST", "PATCH", "PUT", "DELETE"):
            headers["X-Hive-Actor"] = self.actor
        request = urllib.request.Request(
            f"{self.url}{path}", data=data, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except OSError:
                detail = ""
            raise BusHTTPError(
                f"{method} {path}: HTTP {exc.code} {detail}".strip(), exc.code
            ) from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BusError(f"{method} {path}: {exc}") from exc
        if not raw.strip():
            return None
        try:
            return json.loads(raw)
        except ValueError as exc:
            raise BusError(f"{method} {path}: not JSON") from exc

    def _page(self, **params) -> tuple[list[dict], int | None]:
        query = urllib.parse.urlencode(params)
        payload = self._request("GET", f"/v1/jobs?{query}")
        total = None
        if isinstance(payload, dict):
            raw_total = payload.get("total")
            total = raw_total if isinstance(raw_total, int) else None
            payload = payload.get("jobs")
        if not isinstance(payload, list):
            raise BusError("GET /v1/jobs: no job list in the payload")
        return [row for row in payload if isinstance(row, dict)], total

    def jobs(self, limit: int = PAGE_LIMIT) -> list[dict]:
        """Every row the pass can act on, never a silently short list.

        One page of up to ``limit`` rows; when the bus reports a larger
        ``total``, every open status is read on its own (each a page of its
        own) and merged in by id.  ``self.truncated`` says whether an open
        status STILL overflowed its page -- the caller reports it.
        """
        rows, total = self._page(limit=limit)
        self.truncated = False
        if total is None or total <= len(rows):
            return rows
        seen = {row.get("id") for row in rows}
        # Every status, open ones first: completed reviews (a rejection, a
        # blocking finding) are evidence too, not just the open rows.
        for status in (*OPEN_LISTING_STATUSES, *DONE_LISTING_STATUSES):
            extra, extra_total = self._page(limit=limit, status=status)
            if extra_total is not None and extra_total > len(extra):
                self.truncated = True
            for row in extra:
                if row.get("id") not in seen:
                    seen.add(row.get("id"))
                    rows.append(row)
        if len(rows) < total:
            self.truncated = True
        return rows

    def job(self, job_id: str) -> dict:
        payload = self._request("GET", f"/v1/jobs/{urllib.parse.quote(job_id)}")
        if not isinstance(payload, dict):
            raise BusError(f"GET /v1/jobs/{job_id}: not a row")
        return payload

    def patch(self, job_id: str, body: dict) -> dict:
        payload = self._request("PATCH", f"/v1/jobs/{urllib.parse.quote(job_id)}", body)
        return payload if isinstance(payload, dict) else {}

    def annotate(self, job_id: str, merge_pass: dict) -> bool:
        """Write ``result.merge_pass`` onto a needs-review row.

        Read-modify-write on the FRESH row (never the pass's earlier read),
        keeping every other result key; the status is re-sent unchanged so
        the bus's compare-and-set on the status refuses the write if the row
        moved meanwhile.  Returns False (nothing written) when the row left
        the review queue or already carries the same decision.
        """
        row = self.job(job_id)
        status = (_text(row.get("status")) or "").lower()
        if status not in REVIEW_QUEUE_STATUSES:
            return False
        result = dict(_result(row))
        if same_decision(result.get("merge_pass"), merge_pass):
            return False
        result["merge_pass"] = merge_pass
        self.patch(job_id, {"status": row.get("status"), "result": result})
        return True

    def cancel(
        self, job_id: str, reason: str, row: dict | None = None, merge_pass: dict | None = None
    ) -> None:
        """Cancel a row with a reason, the way the bus allows it.

        A claimed row is cancelled by an orchestrator: ``cancel_actor`` names
        the pass's agent and the body may carry nothing else (the decision
        was written on the row just before, when it sat in the review
        queue).  An unclaimed row has no claimant to override, so the pass
        presents itself as ``claimed_by`` -- the bus refuses a bare cancel of
        an unclaimed row -- and the same write carries ``result.merge_pass``.
        """
        if not self.actor:
            raise BusError(f"cancel {job_id}: the pass is not registered on the bus")
        current = self.job(job_id) if row is None or "claimed_by" not in row else row
        reason = reason[:2000]
        if _text(current.get("claimed_by")):
            body = {"status": "cancelled", "reason": reason, "cancel_actor": self.actor}
        else:
            body = {"status": "cancelled", "reason": reason, "claimed_by": self.actor}
            if merge_pass is not None:
                body["result"] = {**_result(current), "merge_pass": merge_pass}
        self.patch(job_id, body)

    def create_job(self, job: dict) -> dict:
        payload = self._request("POST", "/v1/jobs", job)
        return payload if isinstance(payload, dict) else {}

    # -- the pass's own agent ----------------------------------------------
    def register(self, host: str, metadata: dict | None = None, runtime: str = "human") -> str:
        """Register the pass as an agent; returns its urn and uses it as actor.

        ``orchestrator`` is the capability the bus checks before it lets a
        non-claimant cancel a claimed row; the runtime must be one the bus
        lets SUBMIT jobs (continuations), so it is an orchestrator runtime --
        ``human`` by default, the same identity the fleet's other unattended
        tools (deepseek_spend_alert) register as.
        """
        payload = self._request(
            "POST",
            "/v1/agents/register",
            {
                "host": host,
                "runtime": runtime,
                "kind": runtime,
                "model": "none",
                "provider": "none",
                "autonomy_level": "autonomous",
                "auth_method": "free",
                "capabilities": ["orchestrator", "merge-pass", "bus-http-write"],
                "version": "merge-pass/2",
                "metadata": {"daemon": "merge-pass", **(metadata or {})},
            },
        )
        urn = payload.get("urn") if isinstance(payload, dict) else None
        if not urn:
            raise BusError("POST /v1/agents/register: no urn in the answer")
        self.actor = str(urn)
        return self.actor

    def heartbeat(self) -> None:
        self._request("POST", "/v1/agents/heartbeat", {"urn": self.actor, "status": "online"})


def same_decision(old: Any, new: dict) -> bool:
    """The same decision, ignoring when it was taken.

    A pass every 120 s must not rewrite every row every time: the row is
    only written when the decision, its reasons or the next action change.
    """
    if not isinstance(old, dict):
        return False
    keys = ("decision", "reasons", "next_action", "sha", "target", "rule", "mode")
    return all(old.get(key) == new.get(key) for key in keys)


# ---------------------------------------------------------------------------
# Row helpers
# ---------------------------------------------------------------------------
def _text(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def _named(value: Any) -> str | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        # A number is an id or a count, never a model name.
        return None
    if isinstance(value, (dict, list, tuple)):
        # A container's repr is not a name; ``_named_model`` unwraps a pair.
        return None
    text = _text(value)
    if text is None:
        return None
    return None if text.lower() in UNNAMED else text


def _model_pair(value: Any) -> str | None:
    """The model name out of a ``[model, provider]`` pair, in any container.

    Bus rows reach the pass as JSON, so a pair is a LIST (``["gemma4-31b",
    "cerberus"]``) and never a Python tuple: accepting only tuples read the
    list as its ``str()`` and named no model at all.  A list that is not
    exactly ``[name, provider]`` is not a pair and names nothing.
    """
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            return None
        return _named(value[0])
    return _named(value)


def _result(row: dict) -> dict:
    result = row.get("result")
    return result if isinstance(result, dict) else {}


def repo_of(row: dict) -> str | None:
    """The repo a row is about: ``repo``, else ``project``."""
    return _text(row.get("repo")) or _text(row.get("project"))


def branch_of(row: dict) -> str | None:
    """The branch a row is about.

    The bus stores it as ``head_branch`` (the JobCreate/JobOut field); older
    rows and the tests' hand-built rows say ``branch``; a worker's result
    repeats it as ``result.branch``.  Reading only ``branch`` missed every
    live row (2026-11-02).
    """
    for value in (row.get("head_branch"), row.get("branch"), _result(row).get("branch")):
        text = _text(value) if isinstance(value, str) else None
        if text:
            return text
    return None


def base_of(row: dict) -> str | None:
    """The base branch the row was cut from (``base_branch``)."""
    value = row.get("base_branch")
    return _text(value) if isinstance(value, str) else None


def delivered_head(row: dict) -> str | None:
    """The commit the row delivered: the doctor's adopted head, else the
    worker's ``head_sha``/``remote_sha``.  None when the row names none."""
    state = _review_state(row)
    approved = _approved_mergeable(row)
    for value in (
        approved.get("head_sha"),
        state.get("adopted_head"),
        _result(row).get("head_sha"),
        _result(row).get("remote_sha"),
    ):
        text = _text(value) if isinstance(value, str) else None
        if text:
            return text
    return None


def _approved_mergeable(row: dict) -> dict:
    """``result.review_state.approved_mergeable``: the doctor's approval."""
    value = _review_state(row).get("approved_mergeable")
    return value if isinstance(value, dict) else {}


def review_state_name(row: dict) -> str:
    return (_text(_review_state(row).get("state")) or "").lower()


def _named_model(value: Any) -> str | None:
    """A model NAME as it may appear on a row: a string or a pair."""
    return _model_pair(value)


def _review_state(row: dict) -> dict:
    state = _result(row).get("review_state")
    return state if isinstance(state, dict) else {}


def _models(row: dict) -> dict:
    models = _result(row).get("models")
    return models if isinstance(models, dict) else {}


def author_of(row: dict) -> str | None:
    """The model that WROTE the work, never the reviewer's opinion of it.

    The model the worker really launched (``claimed_by_model`` and friends)
    outranks the author line the reviewer copied off the branch row: it is
    the only field that cannot be a reviewer's guess.
    """
    for key in ("claimed_by_model", "claimed_model", "model"):
        name = _named_model(row.get(key))
        if name:
            return name
    for key in ("author_model", "author"):
        name = _named(_result(row).get(key))
        if name:
            return name
    for key in ("author_model", "author"):
        name = _named_model(_review_state(row).get(key))
        if name:
            return name
    name = _named_model(_models(row).get("author"))
    if name:
        return name
    return None


def reviewer_of(row: dict) -> str | None:
    names = reviewers_of(row)
    return names[0] if names else None


def reviewers_of(row: dict) -> list[str]:
    """Every reviewer the row's approval names, first-listed first.

    The doctor's ``review_state.approved_mergeable.reviewers`` is a LIST:
    each reviewer on it approved the head, so each one is weighed by the
    quorum (reading only the first let a strong second reviewer go unseen).
    """
    out: list[str] = []

    def add(value: Any) -> None:
        named = _named_model(value)
        if named and named not in out:
            out.append(named)

    approved = _approved_mergeable(row)
    if isinstance(approved.get("reviewers"), list) and review_state_name(row) in APPROVED_STATES:
        # The doctor's approval names exactly who approved the head: a
        # scalar reviewer field elsewhere on the row is an older record.
        for name in approved["reviewers"]:
            add(name)
        if out:
            return out
    for source in (_result(row), _review_state(row)):
        for key in ("reviewer_model", "reviewer"):
            add(source.get(key))
    if not out:
        names = _models(row).get("reviewers")
        if isinstance(names, list):
            for name in names:
                add(name)
    if not out:
        add(row.get("reviewer_model"))
    return out


def reviewed_sha(row: dict) -> str | None:
    # The doctor's approval names the DELIVERED head it approved (a
    # verdict-only descendant is its ``approved_sha``, which carries no
    # change of its own): that head is what the pass merges.
    approved = _text(_approved_mergeable(row).get("head_sha"))
    if approved and review_state_name(row) in APPROVED_STATES:
        return approved
    # ``result`` is the reviewer's own record; ``commit`` is the branch row's
    # sha and is only a fallback for a row that records no ``reviewed_sha``.
    for source in (_result(row), _review_state(row)):
        text = _text(source.get("reviewed_sha"))
        if text:
            return text
    for source in (_result(row), _review_state(row), row):
        text = _text(source.get("commit"))
        if text:
            return text
    return None


def evidence_of(row: dict) -> dict | None:
    for source in (_result(row), _review_state(row)):
        evidence = source.get("commit_evidence")
        if isinstance(evidence, dict):
            return evidence
    return None


def evidence_matches(left: dict | None, right: dict | None) -> bool:
    """Same tree? Compare only the fields both sides actually recorded."""
    if left is None or right is None:
        return True
    for key in ("files_changed", "diff_sha"):
        if key in left and key in right and left[key] != right[key]:
            return False
    return True


def merge_pass_state(row: dict) -> dict:
    state = _result(row).get("merge_pass")
    return state if isinstance(state, dict) else {}


# ---------------------------------------------------------------------------
# Decisions
# ---------------------------------------------------------------------------
@dataclass
class Candidate:
    repo: str
    project: str
    branch: str
    sha: str
    job_id: str
    reviewer: str | None
    author: str | None
    evidence: dict | None = None
    superseded_rows: list[str] = field(default_factory=list)
    sort_key: float = 0.0
    # The quorum decision that let this branch through: which strong
    # reviewers approved, which weak ones added confidence, and the policy it
    # was judged under.  The report prints it; ``--explain`` prints it alone.
    decision: quorum.Decision | None = None


@dataclass
class RowVerdict:
    """Why a row did or did not count; the report keeps the reason."""

    job_id: str
    approved: bool
    reason: str = ""


@dataclass
class Rejected:
    """A branch the pass considered and will NOT merge, and why.

    Kept next to the candidates so the report can say, per branch, why a
    branch with an approve on the bus is not going anywhere -- the operator
    should not have to re-read the bus to find out that the only approve was
    a local rubber stamp.
    """

    repo: str
    branch: str
    sha: str | None
    job_id: str | None
    reviewer: str | None
    decision: quorum.Decision
    sort_key: float = 0.0

    def as_dict(self) -> dict:
        out = self.decision.as_dict()
        out["job"] = self.job_id
        out["reviewer"] = self.reviewer
        return out


def author_shas(row: dict) -> set[str]:
    """The shas a row names as its own commits.

    A review row records the AUTHORED sha next to the reviewed one; a review
    of an ancestor is fine, but a row approved on a commit it authored is
    not a review at all.
    """
    out = set()
    for source in (row, _result(row), _review_state(row)):
        if not isinstance(source, dict):
            continue
        for key in ("author_sha", "authored_sha", "commit"):
            value = _text(source.get(key))
            if value:
                out.add(value)
    return out


def approval(row: dict) -> tuple[bool, str]:
    """(approved, reason) for one bus row, on its own terms."""
    status = (_text(row.get("status")) or "").lower()
    if status in DEAD_STATUSES:
        return False, "row is not live"
    if status in OPEN_STATUSES or status == "superseded":
        # A queued/claimed/running row has a review in flight: neither its
        # absence of a verdict nor a stale result is an approval.
        return False, "row is still in flight"
    if status in REVIEW_QUEUE_STATUSES:
        # The doctor is the gate for its review queue: only the state it
        # recorded counts, never a verdict dict a worker left on the row.
        state = review_state_name(row)
        if state not in APPROVED_STATES:
            return False, f"the doctor has not approved it (review_state {state or 'unset'})"
        if not reviewer_of(row):
            return False, "reviewer is not named"
        return True, ""
    result = _result(row)
    verdict = (_text(result.get("verdict")) or "").upper()
    if verdict in REJECTED_VERDICTS:
        return False, "row is a rejection"
    state = (_text(result.get("state")) or "").lower()
    row_state = (_text(row.get("state")) or "").lower()
    review_state = (_text(_review_state(row).get("state")) or "").lower()
    approved = (
        verdict in APPROVED_VERDICTS
        or state in APPROVED_STATES
        or row_state in APPROVED_STATES
        or review_state in APPROVED_STATES
    )
    if not approved:
        return False, "row is not an approval"
    reviewer = reviewer_of(row)
    if not reviewer:
        return False, "reviewer is not named"
    return True, ""


def find_mergeable(
    rows: list[dict],
    tip_shas: dict[str, str] | None = None,
    ancestry: dict[str, dict[str, str]] | None = None,
    evidence: dict[str, dict] | None = None,
    policy: quorum.QuorumPolicy | dict | Any | None = None,
    rejected: list[Rejected] | None = None,
) -> list[Candidate]:
    """The latest approved branch per repo+branch that clears the quorum.

    ``tip_shas`` maps a branch to the sha its remote head points at (absent
    when the branch cannot be read yet -- the candidate is then kept
    unresolved and the verdict is re-checked against the clone later).
    ``ancestry`` maps a branch to ``{reviewed_sha: tip_sha}`` when the
    approval was recorded on an ancestor of the tip.
    ``evidence`` maps a branch to the tip's own ``commit_evidence``.

    ``policy`` is a ``quorum.QuorumPolicy``, or a table of them keyed by
    ``(repo, branch)`` / ``branch`` / ``repo`` for a caller that reads
    several repos at once (the CLI keys it by repo); absent means the
    defaults in ``quorum.STRONG_FAMILIES``.  When ``rejected`` is a list,
    every branch that had a live approve but did not clear the quorum is
    appended to it with its decision -- the report says why, naming the
    reviewers and models.

    Each of the three sha/evidence tables is keyed by ``(repo, branch)``; a
    bare ``branch`` key is still read as a fallback for a caller that only
    handles one repo.  The same branch name in two repos is two branches: a
    merge recorded in one repo never hides the other, and neither does its
    tip.
    """
    tips = tip_shas or {}
    ancestors = ancestry or {}
    tip_evidence = evidence or {}
    best: dict[tuple[str, str], tuple[float, Candidate]] = {}
    # (repo, branch) -> the commits a merge record settled; None = a legacy
    # ``result.merged`` flag that names no commit (it hides the branch).
    merged: dict[tuple[str, str], set[str] | None] = {}
    # Every live approve per branch, in bus order: the quorum is decided over
    # the whole set, never over whichever single row happened to sort last.
    approved_rows: dict[tuple[str, str], list[tuple[float, dict]]] = {}

    for row in rows:
        result = _result(row)
        state = merge_pass_state(row)
        if result.get("merged") or state.get("merged_branch"):
            repo = repo_of(row)
            branch = branch_of(row)
            if not (repo and branch):
                continue
            shas = {
                str(value)
                for value in (state.get("sha"), state.get("merged_sha"))
                if isinstance(value, str) and value
            }
            if not shas or merged.get((repo, branch), set()) is None:
                merged[(repo, branch)] = None
            else:
                merged.setdefault((repo, branch), set()).update(shas)

    for index, row in enumerate(rows):
        repo = repo_of(row)
        branch = branch_of(row)
        sha = reviewed_sha(row)
        approved, _reason = approval(row)
        if not approved or not repo or not branch or not sha:
            continue

        tip = _keyed(tips, repo, branch)
        if tip is not None:
            resolved = (_keyed(ancestors, repo, branch) or {}).get(sha, sha)
            if resolved != tip:
                continue
        if (repo, branch) in merged:
            # A merge record hides the commit it merged, not the branch name:
            # later work on a retained or recreated branch is still judged.
            settled = merged[(repo, branch)]
            if settled is None or sha in settled:
                continue
        if not evidence_matches(evidence_of(row), _keyed(tip_evidence, repo, branch)):
            continue
        if not _genuine_approval(row):
            continue
        approved_rows.setdefault((repo, branch), []).append((_sort_key(row, index), row))

    for (repo, branch), entries in approved_rows.items():
        project = _text(entries[-1][1].get("project")) or repo
        tip = _keyed(tips, repo, branch)
        if tip is None:
            # No tip was read: the quorum is decided on the LATEST approved
            # commit, from the approvals of that commit only.  Pooling every
            # approval of the branch let a strong approve of an older commit
            # carry a weak approve of a newer one.
            latest = max(entries, key=lambda item: item[0])[1]
            tip = reviewed_sha(latest)
            entries = [item for item in entries if reviewed_sha(item[1]) == tip]
        branch_policy = _policy_for(policy, repo, branch)
        bundle = _branch_evidence(rows, repo, branch, entries, tip, branch_policy)
        decision = quorum.decide(
            repo=repo,
            branch=branch,
            sha=tip,
            author=bundle.author,
            evidence=bundle.evidence,
            policy=branch_policy,
        )
        if not decision.mergeable:
            if rejected is not None:
                head = entries[-1]
                rejected.append(
                    Rejected(
                        repo=repo,
                        branch=branch,
                        sha=tip or reviewed_sha(head[1]),
                        job_id=_text(head[1].get("id")),
                        reviewer=reviewer_of(head[1]),
                        decision=decision,
                        sort_key=head[0],
                    )
                )
            continue
        title = _text(entries[-1][1].get("id"))
        winning = next(
            (row for _, row in reversed(entries) if _text(row.get("id")) == title), entries[-1][1]
        )
        sort_key = max(sort for sort, _ in entries)
        candidate = Candidate(
            repo=repo,
            project=project,
            branch=branch,
            sha=reviewed_sha(winning) or tip or "",
            job_id=_text(winning.get("id")) or f"row-{len(best)}",
            reviewer=reviewer_of(winning),
            author=bundle.author,
            evidence=evidence_of(winning),
            sort_key=sort_key,
            decision=decision,
        )
        current = best.get((repo, branch))
        if current is None or sort_key > current[0]:
            best[(repo, branch)] = (sort_key, candidate)

    return [candidate for _, candidate in best.values()]


def _genuine_approval(row: dict) -> bool:
    """Approved on its own terms, and not the reviewer blessing its own work.

    An approval that names no author of its own cannot be checked for
    self-review, so it is not a usable approval at all.
    """
    reviewer = reviewer_of(row)
    author = author_of(row)
    if author is None:
        return False
    if reviewer and reviewer.lower() == author.lower():
        return False
    sha = reviewed_sha(row)
    authored = _text(_result(row).get("author_sha")) or _text(_review_state(row).get("author_sha"))
    return not (authored and authored == sha)


@dataclass
class BranchEvidence:
    """Everything the bus says about one branch, gathered in one place."""

    author: str | None = None
    evidence: quorum.Evidence = field(default_factory=quorum.Evidence)


def _branch_evidence(
    rows: list[dict],
    repo: str,
    branch: str,
    approvals: list[tuple[float, dict]],
    tip: str | None,
    policy: quorum.QuorumPolicy | None = None,
) -> BranchEvidence:
    """Classify every row about this branch: strong, weak, rejected, finding.

    An approve counts toward the quorum when it is a genuine approval of the
    tip (``approvals`` already filtered for that).  A REJECT on the tip is a
    veto.  A high/critical LOCATED finding on the tip is a block unless a
    ``result.finding_dispositions`` entry on a row marks it ``disproved``
    with evidence.  The finding's row does not have to be an approval: an
    unresolved complaint blocks whether or not anyone also approved.
    """
    bundle = BranchEvidence()
    rows_for_branch = [row for row in rows if (repo_of(row)) == repo and branch_of(row) == branch]
    for _, row in approvals:
        bundle.author = bundle.author or author_of(row)
    author = bundle.author

    # An answer is not tied to the row that raised the finding: a later
    # reviewer may disprove it on its own verdict.  Collect every key any
    # row answers first, then drop the findings those keys cover.
    answered_anywhere: set[str] = set()
    for row in rows_for_branch:
        status = (_text(row.get("status")) or "").lower()
        if status in DEAD_STATUSES or status in OPEN_STATUSES:
            continue
        # An answer counts for the commit it was given on: an older commit's
        # "disproved" says nothing about the same finding id on the tip.
        if tip is not None and reviewed_sha(row) != tip:
            continue
        answered_anywhere |= _answered_findings(row, _result(row))

    for row in rows_for_branch:
        status = (_text(row.get("status")) or "").lower()
        if status in DEAD_STATUSES or status in OPEN_STATUSES:
            continue
        result = _result(row)
        sha = reviewed_sha(row)
        if tip is not None and sha != tip:
            continue
        reviewer = reviewer_of(row)
        model = reviewer or author_of(row)
        family = quorum.family_of(model)
        if _is_rejection(row):
            if reviewer and author and quorum.same_family(author, reviewer):
                continue
            if sha is not None:
                bundle.evidence.rejected.append(
                    {
                        "job": _text(row.get("id")),
                        "reviewer": reviewer,
                        "model": model,
                        "family": family,
                        "sha": sha,
                    }
                )
            continue
        findings = quorum.raw_findings(result, row)
        answered = _answered_findings(row, result)
        for finding in findings:
            severity = (quorum._text(finding.get("severity")) or "").lower()
            if severity not in quorum.BLOCKING_SEVERITIES or not quorum._located(finding):
                continue
            key = quorum._key(finding) or quorum._fingerprint(finding) or ""
            if key and (key in answered or key in answered_anywhere):
                continue
            bundle.evidence.findings.append(
                quorum.FindingRef(
                    reviewer=reviewer,
                    model=model,
                    severity=severity,
                    key=key,
                    file=quorum._text(finding.get("file")) or quorum._text(finding.get("path")),
                )
            )

    policy = policy or quorum.QuorumPolicy()
    seen: set[tuple[str | None, str | None]] = set()
    for sort_key, row in approvals:
        job = _text(row.get("id"))
        # A doctor approval lists every reviewer that approved the head; a
        # structured approve names one.  Each named reviewer is weighed.
        names = (
            reviewers_of(row) if review_state_name(row) in APPROVED_STATES else [reviewer_of(row)]
        )
        for reviewer in names or [None]:
            if (job, reviewer) in seen:
                continue
            seen.add((job, reviewer))
            model = reviewer or author_of(row)
            entry = {
                "job": job,
                "reviewer": reviewer,
                "model": model,
                "family": quorum.family_of(model),
                "sha": reviewed_sha(row),
                "sort_key": sort_key,
            }
            if author and policy.bans_family(author, model):
                bundle.evidence.weak.append({**entry, "reason": "the author's own family"})
            elif policy.is_strong(model):
                bundle.evidence.strong.append(entry)
            else:
                bundle.evidence.weak.append(entry)
    return bundle


def _answered_findings(row: dict, result: dict) -> set[str]:
    """The keys a row's ``disproved`` dispositions answer, with evidence."""
    out: set[str] = set()
    for disposition in quorum.dispositions_of(row, result):
        if not quorum._has_evidence(disposition):
            continue
        status = (
            quorum._text(disposition.get("status"))
            or quorum._text(disposition.get("disposition"))
            or ""
        ).lower()
        if status not in quorum.ANSWERED_DISPOSITIONS:
            continue
        for key in (quorum._key(disposition), quorum._fingerprint(disposition)):
            if key:
                out.add(key)
    return out


def _is_rejection(row: dict) -> bool:
    verdict = (_text(_result(row).get("verdict")) or "").upper()
    return verdict in REJECTED_VERDICTS


def _policy_for(policy: Any, repo: str, branch: str) -> quorum.QuorumPolicy:
    """The quorum for one branch: a policy, or a table of policies."""
    if policy is None:
        return quorum.QuorumPolicy()
    if isinstance(policy, quorum.QuorumPolicy):
        return policy
    if isinstance(policy, dict):
        for key in ((repo, branch), branch, repo):
            found = policy.get(key)
            if isinstance(found, quorum.QuorumPolicy):
                return found
        callable_policy = policy.get("policy")
        if callable(callable_policy):
            return callable_policy(repo)
    if callable(policy):
        result = policy(repo)
        if isinstance(result, quorum.QuorumPolicy):
            return result
    return quorum.QuorumPolicy()


def _keyed(table: dict, repo: str, branch: str) -> Any:
    """``table[(repo, branch)]``, else the single-repo ``table[branch]``."""
    if (repo, branch) in table:
        return table[(repo, branch)]
    return table.get(branch)


def _sort_key(row: dict, index: int) -> float:
    for key in ("ended_at", "created_at", "started_at"):
        value = row.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
    return float(index) / 1e6


# A row in one of these states is being worked on right now.
IN_FLIGHT_STATUSES = ("claimed", "running", "offered")


def superseded_ids(rows: list[dict], repo: str, branch: str, winner_job_id: str) -> list[str]:
    """Rows about ``branch`` that the merge makes moot.

    ``winner_job_id`` names the approval the merge came from: only that row
    is spent by the merge and superseded.  The other rows about the branch
    -- the branch's own work row, an older approval -- are the record of
    what was merged and are left alone.  Two further kinds of row are NOT
    touched either, should the winner ever name one:

    * a continuation job that is still running (or claimed/offered): its
      worker is writing to the branch right now, and cancelling the row does
      not stop it -- it would only lose the record of what it did;
    * a row that is over (``failed``/``rejected``) or already dead
      (``superseded``/``cancelled``), and one that already records a merge:
      cancelling it would only rewrite history.
    """
    out = []
    for row in rows:
        job_id = _text(row.get("id"))
        if not job_id:
            continue
        row_repo = repo_of(row)
        if row_repo != repo or branch_of(row) != branch:
            continue
        status = (_text(row.get("status")) or "").lower()
        if status in IN_FLIGHT_STATUSES:
            continue
        # A row that is over or already dead is a historical record: the
        # docstring promised this and the code did not do it, so a dead row
        # named as the winner was cancelled a second time.
        if status in DEAD_STATUSES:
            continue
        # Only the WINNING approval is spent by the merge.  Every other
        # finished row -- the branch's own work row, an older approval -- is
        # a record of what was merged and keeps its result.
        if job_id != winner_job_id:
            continue
        result = _result(row)
        if result.get("merged") or merge_pass_state(row).get("merged_branch"):
            continue
        out.append(job_id)
    return out


def continuation_count(rows: list[dict], repo: str, branch: str) -> int:
    count = 0
    for row in rows:
        if (repo_of(row)) != repo:
            continue
        if branch_of(row) != branch:
            continue
        if merge_pass_state(row).get("continuation"):
            count += 1
    return count


# ---------------------------------------------------------------------------
# Why a branch did or did not clear the quorum (the report and --explain)
# ---------------------------------------------------------------------------
def superseded(rows: list[dict]) -> set[tuple[str, str]]:
    """The repo+branch pairs the bus already records as merged.

    Read by the report so a branch that has merged is reported as ``merged``
    -- not as "the quorum failed" -- and by ``--explain`` so the decision it
    prints matches the pass's own.
    """
    out: set[tuple[str, str]] = set()
    for row in rows:
        result = _result(row)
        if not (result.get("merged") or merge_pass_state(row).get("merged_branch")):
            continue
        repo = repo_of(row)
        branch = branch_of(row)
        if repo and branch:
            out.add((repo, branch))
    return out


def explain(
    rows: list[dict],
    wanted: tuple[str, str] | str,
    policy: Any = None,
    tip_shas: dict[str, str] | None = None,
    ancestry: dict[str, dict[str, str]] | None = None,
    evidence: dict[str, dict] | None = None,
) -> list[quorum.Decision]:
    """The quorum decision per branch matching ``wanted``.

    ``wanted`` is ``(repo, branch)`` or a bare branch name; a bare name
    matches every repo, so the operator can ask about one branch without
    remembering which repo it lives in.  A branch with live approvals is
    decided exactly as ``find_mergeable`` decides it; a branch with none is
    reported with the reason a decision could not be built at all.
    """
    if isinstance(wanted, str):
        repo_wanted, branch_wanted = None, wanted
    else:
        repo_wanted, branch_wanted = wanted
    rejected: list[Rejected] = []
    found = find_mergeable(
        rows,
        tip_shas=tip_shas,
        ancestry=ancestry,
        evidence=evidence,
        policy=policy,
        rejected=rejected,
    )
    decisions: list[quorum.Decision] = [
        candidate.decision
        for candidate in found
        if candidate.decision is not None
        and (repo_wanted is None or candidate.repo == repo_wanted)
        and candidate.branch == branch_wanted
    ]
    decisions.extend(
        entry.decision
        for entry in rejected
        if (repo_wanted is None or entry.repo == repo_wanted) and entry.branch == branch_wanted
    )
    if decisions:
        return decisions
    # Nothing live approved this branch.  Say which branch was asked about,
    # and whether the bus knows it at all -- never an empty answer.
    seen = sorted({(repo_of(row) or "?") for row in rows if branch_of(row) == branch_wanted})
    silent = [
        quorum.decide(
            repo=repo,
            branch=branch_wanted,
            sha=None,
            author=_first_author(rows, repo, branch_wanted),
            evidence=quorum.Evidence(),
            policy=_policy_for(policy, repo, branch_wanted),
        )
        for repo in (seen or [repo_wanted or ""])
    ]
    for decision in silent:
        decision.reasons.insert(
            0,
            "no live approve of this branch on the bus"
            if seen
            else (
                f"the bus knows no branch {branch_wanted!r}"
                + (f" in {repo_wanted}" if repo_wanted else "")
            ),
        )
    return silent


def _first_author(rows: list[dict], repo: str, branch: str) -> str | None:
    for row in rows:
        if (repo_of(row)) != repo:
            continue
        if branch_of(row) != branch:
            continue
        name = author_of(row)
        if name:
            return name
    return None
