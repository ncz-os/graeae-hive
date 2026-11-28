"""The doctor's shared core -- the BusExecutor internals (move in progress).

2026-11-10 19:58Z/22:26Z: "the doctor builders the sweeps call move into
``hive/core/doctor_core`` as BusExecutor internals", with characterisation
tests pinning behaviour FIRST (``tests/test_doctor_core_characterisation_
20261112.py`` -- the oracle every move piece keeps green). This module is
that destination's first occupants: the durable safety-state HOSTING, the
refusal-cause reader, the child-listing readers and the review-chain walker
of the BusExecutor's read side, the per-signature resubmit counter of its
write side, and (move piece 3) its review-queue SUBMIT builders. ``hive.workers.doctor`` re-exports each of them as its own
thin wrappers (every existing caller and test seam keeps working), and
``hive/cp`` migrates call site by call site until ``hive.workers.doctor``
is not importable from ``hive/cp`` at all (the exit test, pinned as a
ratchet in the characterisation suite).

Import ordering (unchanged from the old hosting): the store is built ONCE,
when this module (or ``hive.workers.doctor``, which imports it) is first
imported, from the environment via
:func:`hive.workers.doctor_state.state_store_from_env`. The control-plane
runner's :func:`hive.cp.doctor_state_path.install` must run BEFORE that
first import, exactly as before.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import shlex
import socket
import stat
import subprocess
import time
import urllib.error
import urllib.request
from collections import deque
from functools import partial
from typing import Any

from hive import job_priority, review_queue, review_record, review_verdict
from hive.core import fleet_inventory, paid_review
from hive.core.secrets import redact_values
from hive.review_rubric import REVIEW_STANDARD
from hive.workers import (
    doctor_decline_paths,
    doctor_gates,
    doctor_idle,
    doctor_models,
    doctor_rules,
    doctor_v2,
    remediation,
    route_breaker,
)
from hive.workers.doctor_state import DurableStateStore, state_store_from_env

#: piece 7c-ii-b: the moved decline handler keeps its historical name
decline_paths = doctor_decline_paths

#: Built once, at import. ``doctor_state.state_store_from_env`` picks the
#: backend the environment names (``DOCTOR_STATE_PATH`` or the XDG/HOME
#: defaults) -- see the import-ordering note above.
STATE: DurableStateStore = state_store_from_env()

#: The kind prefix a review child carries (``review:<base_kind>-<date>``).
REVIEW_FOLLOWUP_KIND_PREFIX = "review:"

#: The window one per-signature resubmit record lives in (30 days).
SAME_SIGNATURE_RETRY_TTL = 30 * 24 * 3600


def state_cause(state: DurableStateStore | None = None) -> str:
    """`` (<why>)`` for a refusal that blames the durable store, or ``""``.

    2026-11-03: every refusal read "durable state unavailable" with no cause,
    so a store latched unavailable by a refused grant looked like a storage
    outage.
    """
    store = STATE if state is None else state
    reason = getattr(store, "unavailable_reason", None)
    return f" ({reason})" if isinstance(reason, str) and reason else ""


def same_signature_retry_key(base_kind: str, signature: str) -> str:
    # Its own prefix, listed in COUNTER_TTLS at SAME_SIGNATURE_RETRY_TTL. Under the
    # old `failures:` prefix the store pruned these records on the 1-day
    # `failures` window at every unrelated write, so the 30-day cap was a 1-day cap.
    digest = hashlib.sha256(base_kind.encode("utf-8", "replace")).hexdigest()[:16]
    return f"v2_resubmit:{digest}:{signature}"


def legacy_same_signature_retry_key(base_kind: str, signature: str) -> str:
    """The pre-2026-10-26 key; still read so a deploy does not reset live counts."""
    digest = hashlib.sha256(base_kind.encode("utf-8", "replace")).hexdigest()[:16]
    return f"failures:doctor_v2_resubmit:{digest}:{signature}"


def signature_resubmits(base_kind: str, signature: str, *, state: DurableStateStore | None = None) -> list[float]:
    """Every recorded resubmission of this signature inside the retry window."""
    store = STATE if state is None else state
    stamps = store.timestamps(same_signature_retry_key(base_kind, signature), SAME_SIGNATURE_RETRY_TTL)
    legacy = store.timestamps(legacy_same_signature_retry_key(base_kind, signature), SAME_SIGNATURE_RETRY_TTL)
    return sorted(set(stamps) | set(legacy))


def record_signature_resubmit(base_kind: str, signature: str, *, state: DurableStateStore | None = None) -> None:
    """Persist one successful resubmission against its failure signature."""
    store = STATE if state is None else state
    store.touch(same_signature_retry_key(base_kind, signature), SAME_SIGNATURE_RETRY_TTL)


def child_listing_parent(job: dict, what: str) -> str:
    """The id a ``parent_job_id`` listing may filter on, or a clear refusal.

    ``GET /v1/jobs?parent_job_id=`` with an EMPTY id is not "no children": the
    bus ignores the empty filter and answers the whole table. 2026-11-11: the
    author-gap tick handed a lifecycle row (keyed ``job_id``, no ``id``) here,
    the whole queue was listed and the answer was "child listing truncated
    job= (1000 of 12853)" -- a refusal that named no job. Refuse first.
    """
    jid = str((job or {}).get("id") or "").strip()
    if not jid:
        raise RuntimeError(f"{what} refused: row has no id (an empty parent_job_id filter lists every job)")
    return jid


def needs_review_child_review_jobs(job: dict, *, http=None) -> list[dict]:
    """Child jobs of this row whose kind starts with review: — a review that was
    already dispatched for it."""
    http = http or http_send
    jid = child_listing_parent(job, "review child lookup")
    code, resp = http("GET", f"/v1/jobs?parent_job_id={jid}&limit=50", timeout=10.0)
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        raise RuntimeError(f"review child lookup failed job={jid} http={code}")
    return [j for j in resp["jobs"] if str(j.get("kind") or "").startswith(REVIEW_FOLLOWUP_KIND_PREFIX)]


def needs_review_child_jobs(job: dict, *, http=None) -> list[dict]:
    """EVERY child job of this row (review, verify, fix/continuation), any status.

    The closure reads verdicts from the review children and refuses to start
    a review while ANY child is in flight: a continuation fixing the head, or
    a verify of it, would make a review of the current head stale."""
    http = http or http_send
    jid = child_listing_parent(job, "child lookup")
    code, resp = http("GET", f"/v1/jobs?parent_job_id={jid}&limit=1000", timeout=10.0)
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        raise RuntimeError(f"child lookup failed job={jid} http={code}")
    kids = [j for j in resp["jobs"] if isinstance(j, dict)]
    total = resp.get("total")
    if isinstance(total, int) and total > len(kids):
        # A truncated listing could hide the pending review: never advance on it.
        raise RuntimeError(f"child listing truncated job={jid} ({len(kids)} of {total})")
    return kids


def chain_job(jid: str, *, http=None) -> dict | None:
    """One row for the review-chain walk: the row, None when the bus no longer
    has it (404), and an exception when the bus cannot answer."""
    from urllib.parse import quote

    http = http or http_send
    code, row = http("GET", f"/v1/jobs/{quote(str(jid), safe='')}", timeout=10.0)
    if code == 404:
        return None
    if code != 200 or not isinstance(row, dict):
        raise RuntimeError(f"review chain lookup failed job={jid} http={code}")
    return row


# ── the submit builders (move piece 3, 2026-11-12) ─────────────────────
# The BusExecutor's submit side: ONE review-queue builder for the closure
# loop's strong reviews and the doctor's own review queue (one idempotency
# family each). Every doctor-module seam the characterisation pins patch
# arrives as an injected callable -- the hive.workers.doctor wrappers supply
# their own globals (call-time lookups, so every monkeypatch seam survives) --
# and a direct caller (hive/cp/closure_sweep.py) supplies one bus callable
# instead and gets the self-hosted defaults below.

REVIEW_FOLLOWUP_ELIGIBLE_KINDS: list = []  # ANY reviewer family; scheduler owns capability matching
REVIEW_FOLLOWUP_MAX_COST_TIER = "C"
REVIEW_FOLLOWUP_PRIORITY = job_priority.REVIEW_JOB_PRIORITY
REVIEW_CHILD_TERMINAL = frozenset({"done", "failed", "cancelled", "dead-letter", "needs-review"})

log = logging.getLogger(__name__)


def _bus_seams(http):
    """The review-queue submit seams backed by one bus callable (see below)."""
    return {
        "refusal": partial(review_child_refusal, http=http),
        "author_branch": review_author_branch,
        "head_of": review_head,
        "submit": partial(submit_job_spec, http=http, urn=""),
        "children_by_key": partial(review_children_by_key, http=http),
        "children_for_head": partial(review_children_for_head, http=http),
    }


def strip_kind_tag(kind: str) -> str:
    """Strip [tag] suffix to canonicalize the kind."""
    return re.sub(r"\s*\[.*?\]\s*$", "", kind or "").strip()



def row_result_dict(job: dict) -> dict:
    """The row's ``result`` as a dict, tolerating a JSON string column."""
    value = (job or {}).get("result")
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}



def review_author_branch(job: dict, result: dict | None = None) -> str:
    """The AUTHOR branch a review of ``job`` reads: ``head_branch``, else the delivered ref.

    Live 2026-11-03 (01a1a09d): a ``followup:`` work row is submitted with no
    ``head_branch`` (``follow_up_spec``) and its author picks the branch, which
    is then recorded only in ``result.remote_ref`` / ``result.branch``. The
    review job inherited ``head_branch`` None, the worker could not resolve the
    author branch and refused the review as ``review_unprovable``. The delivered
    ref is the branch: ``refs/heads/<b>`` from ``remote_ref``; ``branch`` only
    when no ``remote_ref`` was recorded.
    Never invented: the base branch, ``main``/``master`` (a read-only run reports
    its checkout) and another review's ``review/`` ref are not author branches,
    and ``''`` is returned instead.
    """
    head = str(job.get("head_branch") or "").strip()
    if head:
        return head
    res = result if isinstance(result, dict) else {}
    ref = str(res.get("remote_ref") or "").strip()
    if ref:
        # A delivered ref that is not a branch (a tag, a bare sha) names no
        # author branch; a stale ``branch`` field must not stand in for it.
        branch = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ""
    else:
        branch = str(res.get("branch") or "")
    branch = branch.strip().strip("/")
    if not branch or branch.startswith("review/") or branch in ("main", "master"):
        return ""
    if branch == str(job.get("base_branch") or "").strip():
        return ""
    return branch



def review_head(job: dict, result: dict) -> str:
    return review_verdict.delivered_head(job, result) or str(result.get("head_sha") or job.get("head_sha") or "")




def review_children_by_key(job: dict, idempotency_key: str, *, http=None, child_reader=None) -> list[dict]:
    """The row's review children that hold ``idempotency_key`` ([] when none).

    Read through the same child listing the verdict read uses; a failed
    listing is not an answer and yields nothing here (the caller then reports
    the submit failure it already has).
    """
    reader = child_reader or (lambda row_: needs_review_child_review_jobs(row_, http=http))
    try:
        children = reader(job)
    except RuntimeError:
        return []
    return [child for child in children if str(child.get("idempotency_key") or "") == idempotency_key]


def review_children_for_head(job: dict, *, http=None, child_reader=None) -> list[dict]:
    """Read the bounded recent bus window used by the cross-source review gate."""
    http = http or http_send
    if child_reader:
        return list(child_reader(job) or [])
    code, resp = http("GET", "/v1/jobs?limit=1000", timeout=15.0)
    if code != 200 or not isinstance(resp, dict) or not isinstance(resp.get("jobs"), list):
        raise RuntimeError(f"review head child lookup failed http={code}")
    return [j for j in resp["jobs"] if isinstance(j, dict) and str(j.get("kind") or "").startswith(REVIEW_FOLLOWUP_KIND_PREFIX)]

def review_child_refusal(job: dict, *, chain=None, http=None) -> str:
    """Why no review child may be created for ``job`` (``""`` when one may).

    A review job is never itself reviewed and no review chain runs deeper than
    ``review_queue.MAX_REVIEW_CHAIN_HOPS`` hops from its work row (PYTHIA
    2026-11-01: a ten-deep review-of-review chain, one new row per sweep).
    Every refusal is logged."""
    if chain is None:
        chain = partial(chain_job, http=http)
    from hive.workers import doctor_remediation

    reason = review_queue.review_chain_refusal(job, chain)
    if not reason and doctor_remediation.is_empty_delivery(job):
        # An empty diff is an author failure to rerun, never something to
        # review (live 2026-11-01: reviewers approved nothing / returned prose).
        reason = "empty_delivery: no commits and head == base; the author is rerun, not reviewed"
    if reason:
        log.warning(
            "refused review child for %s (kind %s, parent %s): %s",
            str(job.get("id") or "")[:12],
            job.get("kind"),
            str(job.get("parent_job_id") or "")[:12] or "-",
            reason,
        )
    return reason



def submit_job_spec(spec: dict, *, http=None, urn: str = "") -> tuple[int, dict | None]:
    """Submit one job via the bus as the doctor (the doctor's registered URN
    satisfies the orchestrator-submitter tier)."""
    http = http or http_send
    body = {
        k: v for k, v in spec.items() if v is not None or k in ("repo", "head_branch", "base_branch", "max_cost_tier")
    }
    body["submitter_urn"] = urn or "urn:agent:doctor:pythia:unknown"
    if not body.get("eligible_kinds"):
        body.pop("eligible_kinds", None)
    return http("POST", "/v1/jobs", body)





def closure_submit(row: dict, route: dict, attempt: int, *, submit=None, author_of=None, family_of=None, http=None) -> str:
    """Submit one strong review through the review-queue builder (its own idempotency family)."""
    if author_of is None:
        from hive.workers import doctor_closure

        author_of = doctor_closure.author_of
    author = author_of(row)
    state = {"author": author, "author_family": (family_of or review_queue.family_of)(author) if author else "", "attempt": attempt}
    if submit is None:

        def _queue(job_, state_, reviewers_, *, now, key_prefix):
            return review_queue_submit(job_, state_, reviewers_, now=now, key_prefix=key_prefix, **_bus_seams(http))

        submit = _queue
    job_id, _spec = submit(row, state, [route], now=time.time(), key_prefix="strong-review")
    return job_id


def review_queue_submit(
    job: dict,
    state: dict,
    reviewers: list[dict],
    *,
    now: float,
    key_prefix: str = "review-queue",
    refusal,
    author_branch,
    head_of,
    submit,
    children_by_key,
    children_for_head=None,
) -> tuple[str, dict]:
    """Submit ONE read-only review job naming the cross-family pick(s).

    ``key_prefix`` names the idempotency family: the strong-review closure
    submits through the same builder under its own prefix, so its attempts
    never collide with the review queue's.

    Raises (nothing submitted) for a review-kind row or a chain past the depth
    guard: see :func:`_review_child_refusal`."""
    refused = refusal(job)
    if refused:
        raise RuntimeError(f"refused review child: {refused}")
    jid = str(job.get("id") or "")
    res = row_result_dict(job)
    kind = str(job.get("kind") or "").strip()
    base_kind = (
        kind[len("review:") :]
        if kind.startswith("review:")
        else (kind[len("triage:") :] if kind.startswith("triage:") else strip_kind_tag(kind))
    )
    date = time.strftime("%Y%m%d", time.gmtime())
    review_kind = f"review:{base_kind}-{date}" if base_kind else f"review:{date}"
    head = author_branch(job, res)
    # The reviewed head: the delivered commit; a row that recorded none is
    # reviewed against the branch tip (the job says so in its description).
    head_sha = head_of(job, res) or "unrecorded"
    lane = "codex" if reviewers and review_queue.is_codex_route(reviewers[0]) else "zoder"
    head_children = (children_for_head or (lambda _job: []))(job)
    gate = review_queue.review_children_gate(
        head_children, job.get("repo"), head, head_sha, lane, now
    )
    if gate["decision"] in {"adopt", "accepted"}:
        adopted = next((c for c in head_children if str(c.get("id") or "") == gate.get("child_id")), {})
        return str(gate.get("child_id") or ""), {"kind": adopted.get("kind") or "review:build:zeroclaw", "review_gate": gate}
    if gate["decision"] != "submit":
        raise RuntimeError(f"{gate['decision']}:{gate.get('next_attempt_at', '')}")
    base = job.get("base_branch") or ""
    author = state.get("author") or ""
    # the launch names the worker zoder config serves (2026-11-09 06:20Z: the
    # roster model_id -- gpt-oss-20b -- is not a configured reviewer route);
    # an entry without roles or a model id keeps its route id, never empty
    names = [review_queue.launch_name(r) or str(r.get("model_id") or r.get("id") or "") for r in reviewers]
    desc = (
        "READ-ONLY review. Do not modify any file, branch, or commit. "
        f"Review the branch {head or '(see job)'} at HEAD {head_sha or '(resolve and report)'} against base {base or '(default)'} "
        "with a reviewer from a DIFFERENT model family than the author "
        f"(author {author or 'unknown'}, family {state.get('author_family') or 'unknown'}; "
        f"review with {', '.join(names)}). "
        "Return a structured verdict JSON with a 'reviewers' list of {model, verdict} entries "
        "(verdict: approve | request-changes | blocked), a 'head_sha' field containing the exact reviewed commit, "
        f"and a 'reason' field. Prose is not a verdict. Reviewed job id: {jid}. "
        # The verdict artifact goes to its OWN ref, never onto the author's branch
        # (production 2026-10-31: four rows would not close because the review job
        # committed its verdict json onto the author branch). The ref is keyed by
        # the REVIEW job's own id, which does not exist until this submit
        # returns: the worker resolves it and appends the exact ref to this
        # brief (``job_delivery_brief``). No placeholder is ever sent -- a
        # literal ``<job id>`` was followed verbatim, or "resolved" to the
        # reviewed job's id printed just above.
        # Both names come from ``review_queue`` -- the same helpers the worker's
        # delivery brief and overreach guard use -- so the two never disagree.
        "The ONLY write a review job makes is its verdict artifact "
        f"{review_queue.review_verdict_paths(head, None)[0]}; push it to the "
        f"SEPARATE ref {review_queue.review_ref_prefix(head)}(this review job's own id), exactly as spelled in "
        "this job's delivery policy below (never the author branch). "
        f"Never commit, push or amend anything on the author branch {head or '(see job)'}: "
        "any other file changed there is review overreach and the review is refused. No commits expected."
        + REVIEW_STANDARD
    )
    attempt = int(state.get("attempt") or 0)
    codex = review_queue.is_codex_route(reviewers[0]) if reviewers else False
    spec = {
        "kind": review_kind,
        "description": desc,
        "repo": job.get("repo"),
        "head_branch": head or None,
        "base_branch": base or None,
        "eligible_kinds": list(REVIEW_FOLLOWUP_ELIGIBLE_KINDS),
        "preferred_models": names[:1],
        "max_cost_tier": REVIEW_FOLLOWUP_MAX_COST_TIER,
        "priority": max(REVIEW_FOLLOWUP_PRIORITY, job.get("priority") or 0),
        "project": job.get("project"),
        "parent_job_id": jid,
        "review_head_sha": head_sha,
        "review_lane": lane,
        "idempotency_key": f"{key_prefix}:{jid}:{attempt}:{head_sha[:12] or 'nohead'}",
    }
    if reviewers and paid_review.admission_enabled():
        contract = paid_review.roster_contract(reviewers[0])
        if contract:
            spec["required_capabilities"] = ["hard:" + contract.capability]
            spec["eligible_kinds"] = ["zeroclaw"]
    if codex:
        # A Codex review is a normal Hive job (the same read-only ``review:``
        # kind every reviewer gets, so the read-only completion gate and the
        # child listing keep working) that ONLY the confined local codex
        # worker may claim (workspace-write, one at a time): never zoder, EIH
        # or any cloud route.
        spec["eligible_kinds"] = [review_queue.CODEX_WORKER_KIND]
        spec["max_concurrency"] = 1
        spec["review_route"] = reviewers[0]["id"]
        spec["review_lane"] = "codex"
    code, resp = submit(spec)
    new_id = (resp or {}).get("id") if isinstance(resp, dict) else None
    if code in (200, 201) and new_id:
        return str(new_id), spec
    # A submit that failed AFTER the bus already holds this exact review
    # (the idempotency key names it, so a retry can never duplicate it) must
    # still record the child it created -- otherwise this row resubmits
    # forever while the child sits in its own retry budget.
    for candidate in children_by_key(job, spec["idempotency_key"]):
        if str(candidate.get("idempotency_key") or "") != spec["idempotency_key"]:
            continue
        if str(candidate.get("status") or "") in REVIEW_CHILD_TERMINAL:
            break
        return str(candidate["id"]), spec
    raise RuntimeError(f"review submit failed code={code} resp={str(resp)[:160]}")




# ── move piece 4, 2026-11-12: the author-gap settle's bus side ─────────
# http_send (the bus transport), broadcast_message and the author-gap
# Runner's remaining collaborators -- the mirror-descent probe, the
# compare-and-set PATCH, the cancel/reclassify remediations and the routing
# facts -- moved out of hive/workers/doctor.py so hive/cp/author_gap.py no
# longer imports the doctor. Every doctor-module seam the tests patch arrives
# as an injected callable or a lazy module import (module-object attributes
# survive those); the hive.workers.doctor wrappers supply their own globals
# at call time.

# ── the live-config bridge (tick_twice kit contract, 2026-11-12) ─────────
# hive/workers/doctor.py registers its OWN module globals here at import
# (never the reverse: this module must not import the main worker). The
# defaults below resolve the doctor's names at call time, so every
# ``doctor.*`` monkeypatch the shared harness makes survives: the tick_twice
# kit patches ``doctor.HIVE_URL``/``STATE``/``_urn``/``EVAL_SKIP`` and drives
# hive/cp directly ("point the doctor core at the harness bus").
_live_globals: dict[str, Any] | None = None
_MISSING: Any = object()
_doctor_baseline: dict[str, Any] = {}
_core_baseline: dict[str, Any] = {}


def bind_live_globals(globals_dict: dict[str, Any]) -> None:
    """Register the doctor module's globals as the live config source.

    A bind also SNAPSHOT the seam baselines -- the doctor's value and this
    module's own, per name -- so :func:`live_value` can tell a patch from the
    alias. The autouse test fixture swaps BOTH ``doctor.STATE`` and
    ``doctor_core.STATE`` to one fresh store and rebinds here (neither side
    counts as patched while the two agree); a later patch of either name is a
    move that wins: the tick_twice kit's ``doctor.*`` resets (fresh store, no
    skip cache) must be honoured, and an EnvBase
    ``mock.patch.object(doctor_core, ...)`` must be too.
    """
    global _live_globals, _doctor_baseline, _core_baseline
    _live_globals = globals_dict
    _doctor_baseline = dict(globals_dict)
    _core_baseline = dict(globals())


def live_value(name: str, fallback: Any) -> Any:
    """The live ``<name>`` in force: whichever surface a caller patched wins.

    ``fallback`` is this module's own current ``<name>`` (read at call time)
    and the mapping is the doctor's module dict. Since :func:`bind_live_globals`
    a value is "moved" only when it is not the one that bind snapshot: while
    the alias holds (or the fixture swapped both names together) neither side
    moved and the core's own value answers -- identity-stable, so a caller can
    pin ``doctor_core.<name>``. A patch of the doctor's name alone answers the
    doctor's (the kit contract: doctor_core honours what the kit patches); a
    patch of ours answers ours (EnvBase). Doctor first when both moved.
    """
    g = _live_globals
    doc_now = g[name] if (g is not None and name in g) else _MISSING
    if doc_now is not _MISSING and doc_now is not _doctor_baseline.get(name, _MISSING):
        return doc_now
    if fallback is not _core_baseline.get(name, _MISSING):
        return fallback
    if doc_now is not _MISSING and name not in _core_baseline:
        return doc_now  # only the doctor ever carried this name
    return fallback


def live_state() -> Any:
    """The durable store in force: ``doctor.STATE`` as patched, else ours."""
    return live_value("STATE", STATE)


def live_eval_skip() -> Any:
    """The skip cache in force: ``doctor.EVAL_SKIP`` as patched, else ours."""
    return live_value("EVAL_SKIP", EVAL_SKIP)


HIVE_URL = os.environ.get("HIVE_URL", "")
HIVE_BUS_TOKEN = os.environ.get("HIVE_BUS_TOKEN", "")
HIVE_BUS_ADMIN_TOKEN = os.environ.get("HIVE_BUS_ADMIN_TOKEN", "")


def http_send(
    method: str,
    path: str,
    body: dict | None = None,
    timeout: float = 15.0,
    *,
    urn: str = "",
    url: str | None = None,
    token: str | None = None,
    admin_token: str | None = None,
) -> tuple[int, dict | None]:
    """One JSON call to the bus (the doctor transport, moved 2026-11-12).

    ``urn`` names the calling agent for the ``X-Hive-Actor`` header a mutating
    route requires. ``url``/``token``/``admin_token`` default to this module's
    import-time env constants; the doctor's wrapper passes its own globals."""
    import urllib.error
    import urllib.request

    # Doctor builders reused by the control plane must carry the current decision
    # through the same receiver protocol as native handlers, including full-result PATCH.
    from hive.cp.operation_context import current

    if (op := current.get()) is not None and op.needs_envelope():
        from hive.cp.bus_client import JOBS_PATH, MESSAGES_PATH, BusCallError

        try:
            if method.upper() == "GET":
                result = op.client.list_jobs(path)
                endpoint = path.partition("?")[0]
                if endpoint == JOBS_PATH:
                    for job in result.get("jobs") or []:
                        op.observe(job)
                elif result.get("id") and endpoint == f"{JOBS_PATH}/{result['id']}":
                    op.observe(result)
                return 200, result
            payload = dict(body or {})
            if path == JOBS_PATH:
                payload["submitter_urn"] = op.client.actor_urn
            elif path == MESSAGES_PATH:
                payload["from_urn"] = op.client.actor_urn
            verb = method.upper()
            if verb not in {"POST", "PATCH"}:
                return 422, {"detail": "unsupported_operation_method"}
            return 200, op.client._post(path if verb == "POST" else verb + " " + path, payload)
        except BusCallError as exc:
            return exc.status or 0, {"detail": str(exc)}
    if not urn:
        urn = str(live_value("_urn", "") or "")
    hive_url = live_value("HIVE_URL", HIVE_URL) if url is None else url
    if not hive_url:
        # Bus disabled (see the module-level warning in the doctor): report "no
        # answer" so every caller takes its existing unreachable-bus path
        # instead of raising.
        fleet_inventory.warn_once(
            "doctor.http.disabled",
            "bus call skipped: HIVE_URL is not set (the doctor's bus features are disabled)",
            level=logging.DEBUG,
        )
        return 0, None
    request_url = f"{hive_url}{path}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"content-type": "application/json"}
    registering_orchestrator = (
        path == "/v1/agents/register"
        and isinstance(body, dict)
        and str(body.get("runtime") or "").lower()
        in {
            "claude-code",
            "claude-cli",
            "claude",
            "human",
            "mnemos",
            "doctor",
            "dream-walker",
            "unknown",
        }
    )
    admin = live_value("HIVE_BUS_ADMIN_TOKEN", HIVE_BUS_ADMIN_TOKEN) if admin_token is None else admin_token
    bearer = live_value("HIVE_BUS_TOKEN", HIVE_BUS_TOKEN) if token is None else token
    auth = admin if path.startswith("/v1/admin/") or registering_orchestrator else bearer
    if auth:
        headers["authorization"] = f"Bearer {auth}"
    # MANDATORY: mutating routes require X-Hive-Actor naming a registered, ACTIVE
    # agent (hive/bus/deps.require_mutation_actor). Without it every DLQ apply
    # 401s and the job is then marked "seen" (never retried).
    if urn and method.upper() in {"POST", "PATCH", "PUT", "DELETE"} and path != "/v1/agents/register":
        headers["X-Hive-Actor"] = urn
    req = urllib.request.Request(request_url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, None
    except Exception as e:
        log.warning("http %s %s: %s", method, path, e)
        return 0, None


def broadcast_message(topic: str, payload: dict, *, http=None, urn: str = "") -> bool:
    """Leave a message on the hive bus (broadcast). Non-blocking; failures logged."""
    http = http or http_send
    body = {
        "from_urn": urn,
        "to_urn": None,  # broadcast
        "topic": topic,
        "payload": payload,
    }
    code, _ = http("POST", "/v1/messages", body, timeout=5.0)
    if code not in (200, 201, 204):
        log.debug("broadcast %s failed code=%s", topic, code)
        return False
    return True


_DESCENT_CACHE: dict[tuple[str, str, str], bool] = {}


def author_gap_descends(row: dict, old: str, new: str, *, git_base: str | None = None, cache_root: str | None = None) -> bool | None:
    """Whether ``old`` is an ancestor of ``new`` in the row's repo (read-only mirror); None = unknown.

    A proven answer is cached for the process (commits never change ancestry).
    No ``git_base``/``cache_root`` means no mirror and no proof: the caller
    falls back to its merge-port probe (the control-plane loop has no
    HIVE_GIT_BASE)."""
    from hive.workers import doctor_head_match

    repo = str(row.get("repo") or row.get("project") or "")
    key = (repo, old, new)
    if key in _DESCENT_CACHE:
        return _DESCENT_CACHE[key]
    if not git_base or not cache_root:
        return None
    path = doctor_head_match.mirror_checkout(repo, new, old, base=git_base, cache_root=cache_root, refresh=True)
    if not path or not doctor_head_match.has_commit(path, old) or not doctor_head_match.has_commit(path, new):
        return None
    answer = bool(doctor_head_match.is_ancestor_or_same(path, old, new))
    if len(_DESCENT_CACHE) > 4096:
        _DESCENT_CACHE.clear()
    _DESCENT_CACHE[key] = answer
    return answer


def author_gap_routing() -> dict:
    """This sweep's routing facts: MiniMax Token Plan state, DeepSeek peak, the Codex gate."""
    import urllib.request

    from hive.workers import doctor_author_gap, doctor_models, route_breaker

    got = route_breaker.minimax_remaining(urllib.request.urlopen, os.environ.get("MINIMAX_API_KEY", ""))
    minimax = doctor_author_gap.minimax_state(*got) if got else "unknown"
    # Budget first (operator 2026-11-07): a trailing burn over the sustainable
    # rate means no MiniMax fixer even when the 30/25 % thresholds are still
    # clear. The PYTHIA usage log is the source; unreadable = thresholds.
    from hive.core import minimax_budget

    budget = minimax_budget.read_log_verdict()
    if budget is not None and not budget.get("authoring") and minimax == "usable":
        minimax = "tight"
    return {
        "minimax": minimax,
        "deepseek_peak": doctor_models.deepseek_peak(time.time()),
        "codex": doctor_author_gap.CODEX_ENABLED,
    }


#: The result fields a closure decision is made from; any change since the listing voids it.
CLOSURE_GUARDED_FIELDS = ("review_state", "head_sha", "commits", "merge_ready", "doctor_next", "remote_verified")


def closure_row_unchanged(listed: dict, current: dict | None) -> bool:
    if not isinstance(current, dict) or str(current.get("status") or "") != "needs-review":
        return False
    before, now = row_result_dict(listed), row_result_dict(current)
    return all(before.get(k) == now.get(k) for k in CLOSURE_GUARDED_FIELDS) and all(
        listed.get(k) == current.get(k) for k in ("head_branch", "base_branch", "repo")
    )


def patch_row_result(row: dict, updates: dict, *, http=None, chain=None, notify=None) -> bool:
    """Merge ``updates`` into a needs-review row's result (the CAS PATCH).

    Only a ``needs-review`` row is written: a PATCH of a terminal row stamps a
    new ``ended_at``, and the closure never moves a row's status. ``notify``
    (the doctor's broadcast seam) defaults to this module's own broadcast."""
    http = http or http_send
    chain = chain or chain_job
    if str(row.get("status") or "") != "needs-review":
        return False
    jid = str(row.get("id") or "")
    # Re-read right before the write and refuse when the row moved since the
    # listing the closure decided on (round-5 review): the PATCH replaces the
    # whole result, so a review_state or delivery recorded in between would be
    # lost. The next sweep decides again on the current row.
    try:
        current = chain(jid)
    except Exception as exc:  # noqa: BLE001 -- unreadable is not "unchanged"
        log.warning("closure: re-read of %s failed: %s", jid[:12], exc)
        return False
    if not closure_row_unchanged(row, current):
        log.info("closure: %s changed since the listing; not written this sweep", jid[:12])
        return False
    current_result = row_result_dict(current)
    body_result = {**current_result, **updates}
    body: dict = {
        "status": "needs-review",
        "result": body_result,
        # The bus re-checks these in the write's own transaction and refuses
        # (409) when a newer decision landed after the re-read above.
        "expected_result_fields": {k: current_result.get(k) for k in CLOSURE_GUARDED_FIELDS},
    }
    if current.get("claimed_by"):
        body["claimed_by"] = current["claimed_by"]
    code, _ = http("PATCH", f"/v1/jobs/{jid}", body)
    if code not in (200, 201, 204):
        payload = {"sweep": "closure", "job_id": jid, "error": f"http={code}"}
        if notify is not None:
            notify("doctor.sweep_error", payload)
        else:
            broadcast_message("doctor.sweep_error", payload, http=http)
        return False
    return True


def remediate_reclassify(jid: str, status: str, reason: str, override: bool, override_reason: str, *, http=None) -> tuple[int, Any]:
    """Move the row through the EXISTING admin reclassify path."""
    http = http or http_send
    body: dict[str, Any] = {"job_ids": [jid], "status": status, "reason": f"doctor-remediate:{reason}"}
    if override:
        body["override_max_retries"] = True
        body["override_reason"] = override_reason
    return http("POST", "/v1/admin/jobs/reclassify", body, timeout=20.0)


def remediate_cancel_with_fields(
    jid: str,
    fields: dict,
    reason: str,
    expected: dict | None = None,
    *,
    expected_status: str | None = None,
    expected_retry_count: int | None = None,
    http=None,
) -> tuple[int, Any]:
    """Cancel a row and merge ``fields`` into its result in ONE admin reclassify.

    One call, never "write the evidence (a move to needs-review) then cancel":
    the bus dispatches an automatic review on every move INTO needs-review, and
    a row listed before another half of this sweep cancelled it would be
    re-opened for a moment."""
    http = http or http_send
    body: dict[str, Any] = {
        "job_ids": [jid],
        "status": "cancelled",
        "fields": fields,
        "reason": f"doctor-remediate:{reason}",
    }
    if expected is not None:
        # Compare-and-set on the PROVEN delivery, in the bus's own transaction.
        body["expected_result_fields"] = expected
    # The row's own columns, same transaction (doctor supervisor, 2026-11-03).
    if expected_status is not None:
        body["expected_status"] = expected_status
    if expected_retry_count is not None:
        body["expected_retry_count"] = int(expected_retry_count)
    return http("POST", "/v1/admin/jobs/reclassify", body, timeout=20.0)


# ---------------------------------------------------------------------------
# Move piece 5 (2026-11-12): the continuation settle's collaborators.
# The doctor keeps call-time wrappers for every name here (every ``doctor.*``
# monkeypatch seam survives); ``hive/cp/continuation_sweep`` imports none of
# ``hive.workers.doctor`` anymore. ``EVAL_SKIP`` is the ONE skip cache: the
# doctor's ``EVAL_SKIP`` is the same object (identity-pinned).
# ---------------------------------------------------------------------------

WORKSPACE_ID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

EVAL_SKIP = doctor_idle.EvalSkip()


def _workspace_root(root: str | None) -> str:
    """``root`` or the ``HIVE_WORKSPACE_ROOT`` default (the doctor's import-time value)."""
    return os.environ.get("HIVE_WORKSPACE_ROOT", os.path.expanduser("~/hive-workspaces")) if root is None else root


def _agent_host(host: str | None) -> str:
    """``host`` or the ``AGENT_HOST`` default (the doctor's import-time value)."""
    return os.environ.get("AGENT_HOST", socket.gethostname().split(".")[0]) if host is None else host


def child_workspace(child: dict, *, root: str | None = None) -> str | None:
    """The review child's own checkout -- the only place its commits are known to exist.

    DERIVED, never read (audit F5, critical, 2026-10-31). This used to return
    whatever ``workdir`` / ``workspace`` / ``workspace_preserved`` the child
    wrote into its RESULT, and the head-match rescue then ran git there -- so a
    review worker could point the doctor at a directory of its choosing and a
    ``.git/hooks/pre-push`` in it executed as the doctor. The worker's layout is
    known, so the id is the only input: ``<HIVE_WORKSPACE_ROOT>/<job id>``,
    symlinks resolved, and then every one of these must hold:

    * the RESOLVED path is exactly one level below the RESOLVED root (a symlink
      pointing out of the root, ``..``, or an absolute id therefore names
      nothing);
    * it is a real directory, not a symlink;
    * it is owned by the doctor's own uid (not another user's tree);
    * ``.git`` is a real directory (a ``gitdir:`` file -- a worktree or a
      submodule pointer -- is not a worker clone).

    Every failure is "no workspace": the caller then refuses (fail closed)
    instead of guessing. The workspace SURVIVES the child's terminal state (the
    worker preserves it), so a finished review's commits are still on disk when
    the sweep reads them -- that is a property of the worker, not evidence the
    child can supply.
    """
    root = _workspace_root(root)
    jid = str(child.get("id") or "").strip() if isinstance(child, dict) else ""
    # The id is a uuid: a worker workspace name, never a path. ``../x`` or an
    # absolute id (which ``os.path.join`` honours verbatim) is refused here
    # before anything touches the filesystem.
    if not jid or not root or not WORKSPACE_ID_RE.fullmatch(jid):
        return None
    root = os.path.realpath(str(root))
    path = os.path.realpath(os.path.join(root, jid))
    if os.path.dirname(path) != root or os.path.basename(path) != jid:
        return None
    try:
        info = os.stat(path)
    except OSError:
        return None
    if not stat.S_ISDIR(info.st_mode):
        return None
    if info.st_uid != os.getuid():
        return None
    # ``realpath`` above resolved every symlink, so ``path`` is the real
    # directory: a link planted at the workspace name would have shown up as a
    # different resolved path.
    if os.path.realpath(path) != path:
        return None
    git_dir = os.path.join(path, ".git")
    try:
        git_info = os.lstat(git_dir)
    except OSError:
        return None
    if not stat.S_ISDIR(git_info.st_mode):
        return None
    return path


def head_branch_workspace(job: dict, *, root: str | None = None) -> str | None:
    """The row's own checkout (the delivered tip), under the CONFIGURED root.

    Only ``HIVE_WORKSPACE_ROOT`` -- never a hardcoded ``~/hive-workspaces``
    fallback. The path is guessed from the job id, so falling back to $HOME
    would let a test (or a host with a differently-rooted fleet) grade a
    stranger's checkout: a review id that happened to exist under the operator's
    real workspace directory would be classified against live data.
    """
    root = _workspace_root(root)
    jid = str(job.get("id") or "").strip()
    if not jid or not root:
        return None
    root = os.path.realpath(str(root))
    path = os.path.realpath(os.path.join(root, jid))
    # A job id is an id, never a path: one that escapes the root (``..`` or an
    # absolute id, which ``os.path.join`` would honour verbatim) names no
    # workspace here.
    if os.path.dirname(path) != root:
        return None
    return path if os.path.isdir(path) else None


def head_match_child(job: dict, *, child_reader: Any = None) -> dict | None:
    """The row's in-flight review child, from the listing the sweep already read."""
    child_reader = child_reader or needs_review_child_review_jobs
    child_id = str(
        (review_queue.review_state(job) or {}).get("review_job_id")
        or row_result_dict(job).get("auto_review_job_id")
        or ""
    )
    if not child_id:
        return None
    try:
        for child in child_reader(job):
            if str(child.get("id")) == child_id:
                return child
    except RuntimeError:
        return None
    return None


def classify_review_head(
    job: dict,
    head_sha: str,
    reviewed: str,
    *,
    child: dict | None = None,
    child_of: Any = None,
    child_workspace_fn: Any = None,
    branch_workspace_fn: Any = None,
    git_base: str | None = None,
    cache_root: str | None = None,
) -> Any:
    """Classify an approval at ``reviewed`` against the row's delivered ``head_sha``.

    The workspace that answers is the review CHILD's own (it holds the reviewed
    commit); a row with no reachable workspace falls back to the head branch's
    clone, which can only ever see the delivered tip. A verdict that gained
    neither workspace answers ``not_descendant``: head-exact, which is exactly
    the pre-fix rule. ``child`` is the listing row the sweep already read.
    """
    from hive.workers import doctor_head_match
    child_of = child_of or head_match_child
    child_workspace_fn = child_workspace_fn or child_workspace
    branch_workspace_fn = branch_workspace_fn or head_branch_workspace
    reviewed = str(reviewed or "").strip()
    head_sha = str(head_sha or "").strip()
    if not reviewed or not head_sha:
        return doctor_head_match.HeadMatch(doctor_head_match.NOT_DESCENDANT, reviewed, head_sha, reason="no head")
    child = child if child is not None else (child_of(job) or {})
    pushed = child.get("result") if isinstance(child.get("result"), dict) else {}
    # ``checkout_for`` refuses a workspace that does not hold BOTH commits: the
    # classifier diffs ``tip..reviewed`` and a tip-only clone would answer
    # ``not_descendant`` for every review -- the exact-head bug this fixes.
    for repo in (child_workspace_fn(child) if child else None, branch_workspace_fn(job)):
        if repo and doctor_head_match.checkout_for(repo, head_sha, reviewed):
            return doctor_head_match.classify_descendant(
                repo,
                head_sha,
                reviewed,
                pushed_files=pushed.get("files_changed"),
                pushed_commits=pushed.get("commits"),
            )
    # No local workspace holds both commits (the usual case on the bus host):
    # ask the authoritative git host through the doctor's read-only mirror.
    repo = doctor_head_match.mirror_checkout(
        str(job.get("repo") or job.get("project") or ""),
        head_sha,
        reviewed,
        base=git_base,
        cache_root=cache_root,
    )
    if repo:
        return doctor_head_match.classify_descendant(
            repo,
            head_sha,
            reviewed,
            pushed_files=pushed.get("files_changed"),
            pushed_commits=pushed.get("commits"),
        )
    return doctor_head_match.HeadMatch(
        doctor_head_match.NOT_DESCENDANT,
        reviewed,
        head_sha,
        reason=f"reviewed head {doctor_head_match._shown(reviewed)} is not in any reachable workspace",
    )


def continuation_verdict_only(row: dict, child: dict, tip: str, reviewed: str, *, classify: Any = None) -> bool:
    """Whether ``reviewed`` is a verdict-only descendant of ``tip``, proven on disk."""
    from hive.workers import doctor_head_match
    return (classify or classify_review_head)(row, tip, reviewed, child=child).verdict == doctor_head_match.VERDICT_ONLY


def verify_head_probe_for(row: dict, *, git_base: str | None = None, cache_root: str | None = None):
    """``head_probe(stale_tip, current_tip) -> workspace | None`` for one row.

    A stale verify tip ("origin/<branch> is at X, you asked for Y") may only be
    re-pointed at X when git proves X descends from Y (operator 2026-10-31).
    The verify jobs run on the worker hosts and the doctor runs on the bus
    host, so the answer comes from the same read-only mirror the head-match
    rule uses (:func:`classify_review_head`). Never a write, never a guess: a
    mirror that cannot fetch answers None, and the row is re-reviewed instead
    of being re-pointed on a guess.
    """
    from hive.workers import doctor_head_match
    repo = str(row.get("repo") or row.get("project") or "")

    def head_probe(stale_tip: str, current_tip: str) -> str | None:
        return doctor_head_match.mirror_checkout(
            repo,
            str(stale_tip or "").strip(),
            str(current_tip or "").strip(),
            base=git_base,
            cache_root=cache_root,
        )

    return head_probe


def integrity_on_mirror(repo: str, *, base: str, head: str, git_base: str | None = None, cache_root: str | None = None, **_kw: Any) -> dict:
    """Run the test-integrity guard on the read-only git mirror of ``repo``.

    The guard needs a git directory; the continuation sweep only knows the
    repo NAME. Handing the name to ``git -C`` failed every fix with
    ``CalledProcessError`` and rejected every round (live 2026-11-02). The
    mirror holds both commits or the guard fails closed with a reason."""
    from hive.workers import doctor_head_match, doctor_remediation
    path = doctor_head_match.mirror_checkout(repo, head, base, base=git_base, cache_root=cache_root)
    if not path:
        return {"ok": False, "why": "no git mirror holds both commits", "lines": 0}
    return doctor_remediation.test_integrity(path, base=base, head=head)


def remediate_escalate(job: dict, why: str, *, notify: Any = None, host: str | None = None) -> None:
    """Escalate a row past the attempt cap (never a verdict, never a merge)."""
    notify = notify or broadcast_message
    host = _agent_host(host)
    jid = str(job.get("id") or "")
    notify("doctor.needs_review_stuck", {"host": host, "job_ids": [jid], "reason": why})
    log.warning("remediation escalated %s: %s", jid[:12], why)


def patch_review_state(job: dict, state: dict, *, verdict: dict | None = None, http: Any = None, notify: Any = None) -> bool:
    """Record the queue state on the SAME row (still needs-review: the queue IS triage)."""
    http = http or http_send
    notify = notify or broadcast_message
    jid = str(job.get("id") or "")
    res = row_result_dict(job)
    body_result = {**res, "review_state": state}
    body: dict = {"status": "needs-review", "result": body_result}
    if verdict is not None:
        body_result["verdict"] = verdict
        body_result["review_evidence"] = {
            **(body_result.get("review_evidence") if isinstance(body_result.get("review_evidence"), dict) else {}),
            **verdict,
            "review_job_id": state.get("review_job_id"),
        }
        review_record.apply(
            body_result, launched=verdict.get("reviewers", [""])[0] if verdict.get("reviewers") else None
        )
    if job.get("claimed_by"):
        body["claimed_by"] = job["claimed_by"]
    code, _ = http("PATCH", f"/v1/jobs/{jid}", body)
    if code not in (200, 201, 204):
        notify(
            "doctor.sweep_error", {"sweep": "review-queue", "job_id": jid, "error": f"annotation failed http={code}"}
        )
        return False
    # Mirror the accepted state onto the in-memory row, so the report built from
    # THIS listing prints what the queue just left -- without a second GET of
    # the same rows (the report is read-only: exactly one listing fetch).
    if isinstance(job, dict):
        job["result"] = body_result
        job["status"] = "needs-review"
        if body.get("claimed_by"):
            job["claimed_by"] = body["claimed_by"]
    return True


def record_green_mergeable(row: dict, green: dict, *, patch_state: Any = None, notify: Any = None, host: str | None = None) -> bool:
    """Record a GREEN row ``approved_mergeable`` for the merge pass; never merge.

    Same shape the head-match path writes (:func:`_approved_mergeable`), plus
    the fields the merge pass reads (``reviewer_model``, ``reviewed_sha``) and
    the gate evidence. The row's STATUS stays needs-review."""
    from hive.workers import doctor_head_match
    patch_state = patch_state or patch_review_state
    notify = notify or broadcast_message
    host = _agent_host(host)
    head = str(green.get("head") or "").strip()
    gates = green.get("gates")
    # Fail closed: a GREEN without an exact head or without BOTH objective gates
    # literally clean must never reach the merge pass (reviewed_sha would be
    # empty or the gate evidence meaningless).
    if (
        not head
        or not isinstance(gates, dict)
        or not all(
            isinstance(gates.get(name), dict) and gates[name].get("clean") is True
            for name in ("suite", "import_preflight")
        )
    ):
        log.warning("record_green_mergeable refused for %s: missing head or unclean gates", row.get("id"))
        return False
    now = time.time()
    state = review_queue.review_state(row) or {}
    reviewers = [str(m) for m in green.get("reviewers") or [] if m]
    approved = {
        "reviewers": reviewers,
        "head_sha": head,
        "approved_sha": head,
        "basis": "green:" + str(green.get("basis") or "exact"),
        "review_job_id": green.get("review_job_id") or None,
        "at": now,
    }
    new_state = {
        **state,
        "state": doctor_head_match.APPROVED_MERGEABLE,
        "review_job_id": None,
        "approved": approved,
        "approved_mergeable": approved,
        "reviewer_model": reviewers[0] if reviewers else None,
        "reviewed_sha": head,
        "gates": gates,
        "last_failure": None,
        "next_attempt_at": None,
        "updated_at": now,
    }
    if not patch_state(row, new_state):
        return False
    notify(
        "doctor.review_approved",
        {
            "host": host,
            "job_id": row.get("id"),
            "reviewers": reviewers,
            "head_sha": head,
            "state": doctor_head_match.APPROVED_MERGEABLE,
            "via": "grind_green",
        },
    )
    return True


def children_revision(row: dict, *, http: Any = None) -> str:
    """Every child of the row, (id, status, ended): a new verdict or verify result changes it."""
    kids = needs_review_child_jobs(row, http=http)
    return "|".join(
        sorted(f"{k.get('id')}:{k.get('status')}:{k.get('ended_at') or ''}" for k in kids if isinstance(k, dict))
    )


# ── move piece 6 (2026-11-12): the review-writeback collaborators ─────────
# The awaiting-review write-back (hive/cp/review_writeback.py) and the
# doctor's own advance share these readers and state transitions. Bodies
# moved verbatim from hive/workers/doctor.py; that module re-exports each as
# call-time wrappers so every doctor.* monkeypatch seam survives. The two
# seam-parameterised fns (dlq_protected, review_followup_protected) forward
# the doctor's own globals from its wrappers -- the DLQ_PROTECT_* and
# dlq_protected patches land exactly where they landed before.

def _env_int(name: str, default: int, *, minimum: int | None = None, maximum: int | None = None) -> int:
    """``os.environ[name]`` as an int, defensively: default, bounds, one warning.

    A bare ``int(os.environ.get(...))`` at module scope raises on a typo
    (``HIVE_DOCTOR_REVIEW_SUBMIT_MAX=three``) and takes the WHOLE doctor down at
    import, which is a crash loop, not a config error. An unset or unparsable
    value falls back to the default with a logged warning; ``minimum``/
    ``maximum`` clamp a real value (the warning names it when they do), and a
    clamped ``minimum=0`` cap is how "never submit" is spelled (review
    2026-10-31, high).
    """
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        log.warning("doctor: %s=%r is not an integer; using the default %d", name, raw, default)
        return default
    if minimum is not None and value < minimum:
        log.warning("doctor: %s=%r is below the minimum %d; using %d", name, raw, minimum, minimum)
        return minimum
    if maximum is not None and value > maximum:
        log.warning("doctor: %s=%r is above the maximum %d; using %d", name, raw, maximum, maximum)
        return maximum
    return value

def _env_seconds(name: str, default: float) -> float:
    """A float from the environment; a blank or malformed value is the default."""
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default

def _as_float(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)

NEEDS_REVIEW_ESCALATE_SECONDS = _env_seconds("DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS", 1800.0)

REVIEW_REARM_MAX = _env_int("HIVE_DOCTOR_REVIEW_REARM_MAX", 2, minimum=0)

DLQ_PROTECT_KIND_PREFIXES = tuple(
    p.strip() for p in os.environ.get("DLQ_PROTECT_KIND_PREFIXES", "").split(",") if p.strip()
)

DLQ_PROTECT_PROJECTS = frozenset(p.strip() for p in os.environ.get("DLQ_PROTECT_PROJECTS", "").split(",") if p.strip())

_REVIEW_CHILD_VERDICT_STATUSES = frozenset({"done", "needs-review"})


# ── Loop-detection + listings (move piece 7a, 2026-11-12) ────────────────────
KEY_LOOP = "loop"
LOOP_WINDOW_SEC = float(os.environ.get("LOOP_WINDOW_SEC", "1800"))  # 30 min
LOOP_ESCALATE_THRESHOLD = _env_int("LOOP_ESCALATE_THRESHOLD", 3, minimum=0)

#: The in-memory loop-attempt mirror (:func:`loop_attempts` keeps it in step).
_SEEN_JOB_ATTEMPTS: dict[str, list[float]] = {}


def loop_attempts(
    job_id: str, window: float | None = None, at: float | None = None, *, state: Any = None, mirror: dict | None = None
) -> list[float]:
    """Times the doctor has been handed this job inside the window.

    Durable, so a restart cannot give a job a fresh loop count. The in-memory
    `_seen_job_attempts` mirror is kept in step for the callers that read it.
    """
    state = STATE if state is None else state
    mirror = _SEEN_JOB_ATTEMPTS if mirror is None else mirror
    window = LOOP_WINDOW_SEC if window is None else float(window)
    stamps = state.touch(f"{KEY_LOOP}:{job_id}", ttl=window, at=at)
    mirror.setdefault(job_id, [])
    mirror[job_id] = list(stamps)
    return stamps


def fetch_failed_jobs_for_kind(base_kind: str, limit: int = 10, *, http: Any = None) -> list[dict]:
    """Recent failed jobs whose kind starts with base_kind, newest first."""
    http = http_send if http is None else http
    code, resp = http("GET", "/v1/jobs?status=failed&limit=200", timeout=15.0)
    if code != 200 or not resp:
        log.warning("fetch_failed_jobs http=%s", code)
        return []
    jobs = resp.get("jobs", []) or []
    # match kind prefix OR exact base_kind after stripping [tag] suffix
    strip_re = re.compile(r"\s*\[.*?\]\s*$")
    matched = [
        j
        for j in jobs
        if (j.get("kind") or "").startswith(base_kind) or strip_re.sub("", j.get("kind", "")).strip() == base_kind
    ]
    matched.sort(key=lambda j: j.get("ended_at") or 0, reverse=True)
    return matched[:limit]


def _broadcast_sweep_error(topic: str, payload: dict) -> bool:
    return broadcast_message(topic, payload)


def fetch_needs_review_jobs(limit: int = 1000, *, http: Any = None, broadcast_fn: Any = None) -> list[dict]:
    """Fetch review backlog for the report-only sweep."""
    from hive.workers import doctor_closure

    http = http_send if http is None else http
    broadcast_fn = _broadcast_sweep_error if broadcast_fn is None else broadcast_fn
    code, response = http("GET", f"/v1/jobs?status=needs-review&limit={int(limit)}", timeout=15.0)
    if code != 200 or not isinstance(response, dict) or not isinstance(response.get("jobs"), list):
        broadcast_fn("doctor.sweep_error", {"sweep": "fetch_needs_review", "http_status": code})
        raise RuntimeError("fetch_needs_review incomplete listing http=" + str(code))
    # Oldest first (2026-11-07): the bus lists newest first, and every consumer of this listing spends a
    # per-sweep cap in listing order (scenario actions, stuck-row escalations), so the newest rows took every
    # slot and day-old rows read "doctor has not swept it yet". Creation time = the UUIDv7 id, else start time.
    rows = sorted(
        (j for j in response["jobs"] if isinstance(j, dict)),
        key=lambda j: (doctor_closure.row_started_at(j) or 0.0, str(j.get("id") or "")),
    )
    total = response.get("total", len(rows))
    if isinstance(total, int) and total > len(rows):
        log.error("needs-review backlog truncated: fetched=%s total=%s; API has no pagination", len(rows), total)
        broadcast_fn(
            "doctor.sweep_error",
            {
                "sweep": "needs-review",
                "error": "backlog truncated; API has no pagination",
                "scanned": len(rows),
                "total": total,
            },
        )
    return rows

def _same_model(a: Any, b: Any) -> bool:
    return str(a or "").strip().lower() == str(b or "").strip().lower()

def _author_model(job: dict, result: dict) -> str:
    """The author model of a row: result.review_state, models, or the claim."""
    state = review_queue.review_state(job) or {}
    for candidate in (
        state.get("author"),
        (result.get("models") or {}).get("author") if isinstance(result.get("models"), dict) else None,
        result.get("author_model"),
        job.get("claimed_model"),
    ):
        if str(candidate or "").strip():
            return str(candidate).strip()
    return ""

def _excluded_families(author: str, *others: Any) -> set:
    """Every family a reviewer may not have: the author's and each co-author's."""
    families = {review_queue.family_of(m) for m in [author, *others] if str(m or "").strip()}
    families.discard("")
    return families

def _tried_entry(entry: dict, failure: str, now: float) -> dict:
    return {"model_id": entry.get("model_id"), "family": entry.get("family"), "failure": failure, "at": now}

def _resume_state(state: dict) -> dict:
    """Clear a parked reason before a new attempt (a retry is possible again).

    Both park reasons are TRANSIENT: no cross-family reviewer right now, or the
    attempts were spent. A fresh attempt that fails again re-parks the row with
    the same or a higher count, so the state never claims a park it has left.
    """
    out = dict(state)
    if out.get("parked_reason") in (
        "in_backoff_or_parked_not_supported",
        "no_cross_family_reviewer",
        "attempts_exhausted_owner_wait",
    ):
        out.pop("parked_reason", None)
    return out

def _review_head_mismatch(outcome: dict, head: str) -> bool:
    """The child answered an approve/request-changes for a head OTHER than the delivered one."""
    reviewed = str((outcome or {}).get("head_sha") or "").strip()
    return bool(reviewed) and not review_verdict.same_sha(reviewed, head or "")

def _review_queue_exhausted(state: dict | None, *, in_flight: bool = False) -> bool:
    """Attempts spent and nothing in flight: only the owner can move the row.

    ``in_flight`` is whether a review child is still RUNNING -- not whether the
    row merely records ``review_job_id``. That field is history: it still names
    the child after the child fails or finishes, so treating it as "in flight"
    made a row whose review DIED look like the queue still owned it, and the
    owner was never paged.
    """
    if not state or review_queue.is_resolved(state) or in_flight:
        return False
    return state.get("parked_reason") == "attempts_exhausted_owner_wait" or not review_queue.attempts_remain(state)

def _row_touched_at(job: dict) -> float | None:
    """When the row last changed, as far as the listing says (None: unknown)."""
    stamps = [_as_float(job.get(k)) for k in ("updated_at", "last_update_at", "ended_at", "created_at")]
    stamps = [s for s in stamps if s]
    return max(stamps) if stamps else None

def dlq_protected(job: dict, *, kind_prefixes: tuple | None = None, projects: frozenset | None = None) -> bool:
    """Whether a dead-letter job belongs to an owner who handles it themselves.

    Thin wrapper (operator 2026-11-10 01:30Z: the dead-letter sweep moved to
    the control plane): the predicate lives in :mod:`hive.cp.dlq_sweep`; the
    owner lists stay this module's globals, which its tests patch."""
    if kind_prefixes is None:
        kind_prefixes = DLQ_PROTECT_KIND_PREFIXES
    if projects is None:
        projects = DLQ_PROTECT_PROJECTS
    from hive.cp import dlq_sweep

    return dlq_sweep.protected(job, kind_prefixes=kind_prefixes, projects=projects)

# ─── piece 7c-i (2026-11-12): the review-followup cluster + patch_job +
# route health, seam-substituted. Defaults are the core's own pieces; the
# doctor's wrappers forward its module globals at call time so every
# ``doctor.*`` patch survives (pins: tests/test_doctor_core_followup_20261112.py).
DRY_RUN = os.environ.get("DRY_RUN", "0") == "1"
KEY_VERDICT_COMPLETION = "verdict_completion"
VERDICT_COMPLETION_TTL = 24 * 3600
KEY_REVIEW = "review"
REVIEW_FOLLOWUP_TTL_SEC = 30 * 86400.0
REVIEW_FOLLOWUP_PREFERRED_MODELS = []
REVIEW_DISPATCH_ENV = "HIVE_DOCTOR_REVIEW_DISPATCH"
REVIEWER_MODE_TTL_S = 60.0
_REVIEWER_MODE_CACHE: dict[str, Any] = {"at": 0.0, "mode": ""}
REVIEW_ROUTE_UNHEALTHY_ENV = "HIVE_REVIEW_ROUTE_UNHEALTHY"
GIT_BASE = os.environ.get("HIVE_GIT_BASE", "").strip()
GIT_CACHE_ROOT = os.environ.get("HIVE_DOCTOR_GIT_CACHE", os.path.expanduser("~/.hive-doctor-git-cache"))


def _default_breakers():
    """The process-wide breakers, backed by the shared durable store (default
    for ``review_route_health``; the doctor wrapper forwards its own
    ``route_breakers`` so its alert sink survives)."""
    from hive.workers import route_breaker

    return route_breaker.Breakers(STATE, alert=broadcast_message)


def patch_job(job_id: str, status: str, result: dict | None = None, *, http=None, urn=None, fetch_fn=None, ensure_fn=None, broadcast_fn=None):
    http = http if http is not None else http_send
    urn = "" if urn is None else urn
    fetch_fn = fetch_fn or fetch_needs_review_jobs
    ensure_fn = ensure_fn or ensure_review_followup
    broadcast_fn = broadcast_fn or broadcast_message
    # Bus requires `claimed_by` to match the current claimant URN — using
    # any other field name (e.g. `agent_urn`) yields 403 in the patch_job
    # ownership check at agent_bus.py:1690.
    body: dict = {"status": status, "claimed_by": urn}
    if result is not None:
        body["result"] = result
    code, response = http("PATCH", f"/v1/jobs/{job_id}", body)
    if status == "needs-review" and code in (200, 201, 204):
        # Fetch the authoritative row: result alone lacks repo/branch context.
        try:
            rows = fetch_fn(limit=1000)
            row = next((r for r in rows if r.get("id") == job_id), None)
            if row is None:
                raise RuntimeError("review row absent from reconciliation listing")
            ensure_fn(row)
        except Exception as exc:
            log.error("immediate review dispatch failed job=%s: %s", job_id, exc)
            broadcast_fn(
                "doctor.sweep_error", {"sweep": "immediate-review", "job_id": job_id, "error": str(exc)}
            )
    return code, response


def job_result_dict(job: dict) -> dict:
    """The job's result as a dict (the bus stores it as a JSON string on some
    paths). A JSON string that does not parse to a dict is preserved as
    ``{"raw": <text>}`` so downstream text search (e.g. the DLQ classifier)
    still sees it; {} otherwise."""
    res = job.get("result")
    if isinstance(res, str):
        if not res.strip():
            return {}
        try:
            res = json.loads(res)
        except Exception:
            return {"raw": res}
    return res if isinstance(res, dict) else {}


def review_dispatch_enabled(env: dict | None = None) -> bool:
    """``HIVE_DOCTOR_REVIEW_DISPATCH``: on unless it says off/0/false/no."""
    source = os.environ if env is None else env
    raw = str(source.get(REVIEW_DISPATCH_ENV) or "").strip().lower()
    return raw not in ("off", "0", "false", "no")


def reviewer_loop_live(*, http=None) -> bool:
    http = http if http is not None else http_send
    """Whether the control plane's ``reviewer`` loop is ``live`` (read-only).

    Cached for a minute: a sweep checks once per pass, not once per row. An
    unreadable answer is False -- the doctor keeps its own path rather than
    hand over to a loop it cannot see.
    """
    now = time.time()
    cached = _REVIEWER_MODE_CACHE
    # the answer is cached whatever it was (a negative one too): a sweep checks once a minute, not once per row
    if float(cached.get("at") or 0.0) and now - float(cached.get("at") or 0.0) < REVIEWER_MODE_TTL_S:
        return cached.get("mode") == "live"
    try:
        code, body = http("GET", "/v1/cp/loops", timeout=10.0)
    except Exception:  # noqa: BLE001 - an unreadable mode is "not live"
        cached.update({"at": now, "mode": ""})
        return False
    mode = ""
    if code == 200 and isinstance(body, dict):
        for row in body.get("loops") or []:
            if isinstance(row, dict) and str(row.get("loop") or "") == "reviewer":
                mode = str(row.get("mode") or "")
                break
    cached.update({"at": now, "mode": mode})
    return mode == "live"


def _review_dispatch_handed_over(*, http=None) -> str:
    """The hand-over note when the switch is off and the loop is live, else ``""``."""
    if review_dispatch_enabled() or not reviewer_loop_live(http=http):
        return ""
    return "review dispatch handed to the reviewer loop (live): the doctor creates no review child"


def submit_review_followup(job: dict, *, rereview_reason: str = "", dispatch_fn=None, child_refusal_fn=None, author_branch_fn=None, submit_fn=None) -> tuple[str, dict | None, str]:
    dispatch_fn = dispatch_fn or _review_dispatch_handed_over
    child_refusal_fn = child_refusal_fn or review_child_refusal
    author_branch_fn = author_branch_fn or review_author_branch
    submit_fn = submit_fn or submit_job_spec
    from hive.review_rubric import REVIEW_STANDARD
    """Submit ONE review job for a needs-review row. Returns (job_id, spec, note).

    Any reviewer family may claim this high-priority read-only job. Preserve
    the branch and exact delivered SHA separately; stable idempotency closes
    the submit/marker crash window. No commits expected (read-only).

    ``rereview_reason`` marks a re-review of a row whose existing evidence does not
    cover the delivered head: the idempotency key then carries the head, so the
    bus can never hand back the earlier review for it and there is at most one
    re-review per (row, head).

    Refused (nothing submitted) for a review-kind row or a chain past the depth
    guard: see :func:`_review_child_refusal`."""
    handed_over = dispatch_fn()
    if handed_over:
        log.info("review child for %s: %s", str(job.get("id") or "")[:12], handed_over)
        return "", None, handed_over
    refused = child_refusal_fn(job)
    if refused:
        return "", None, f"refused review child: {refused}"
    jid = str(job.get("id") or "")
    res = job_result_dict(job)
    kind = str(job.get("kind") or "").strip()
    if kind.startswith("review:"):
        base_kind = kind[len("review:") :]
    elif kind.startswith("triage:"):
        base_kind = kind[len("triage:") :]
    else:
        base_kind = strip_kind_tag(kind)
    date = time.strftime("%Y%m%d", time.gmtime())
    review_kind = f"review:{base_kind}-{date}" if base_kind else f"review:{date}"
    head = author_branch_fn(job, res)
    head_sha = res.get("head_sha") or job.get("head_sha") or ""
    base = job.get("base_branch") or ""
    desc = (
        "READ-ONLY review. Do not modify any file, branch, or commit. "
        f"Review the branch {head or '(see job)'} at HEAD {head_sha or '(resolve and report)'} against base {base or '(default)'} "
        "and return a structured verdict JSON with a 'verdict' field "
        "(approve | request-changes | blocked), a 'head_sha' field containing the exact reviewed commit, and a 'reason' field. "
        f"Reviewed job id: {jid}. No commits expected." + REVIEW_STANDARD
    ).strip()
    if rereview_reason:
        desc += f" This is a re-review: {rereview_reason}."
    key = f"needs-review-followup:{jid}"
    if rereview_reason:
        key += f":{head_sha[:12] or 'nohead'}"
    spec = {
        "kind": review_kind,
        "description": desc,
        "repo": job.get("repo"),
        "head_branch": head or None,
        "base_branch": base or None,
        "eligible_kinds": list(REVIEW_FOLLOWUP_ELIGIBLE_KINDS),
        "preferred_models": list(REVIEW_FOLLOWUP_PREFERRED_MODELS),
        "max_cost_tier": REVIEW_FOLLOWUP_MAX_COST_TIER,
        "priority": max(REVIEW_FOLLOWUP_PRIORITY, job.get("priority") or 0),
        "project": job.get("project"),
        "parent_job_id": jid,
        "idempotency_key": key,
    }
    code, resp = submit_fn(spec)
    new_id = (resp or {}).get("id") if isinstance(resp, dict) else None
    if code in (200, 201) and new_id:
        return new_id, spec, f"submitted {review_kind}"
    return "", spec, f"submit FAILED code={code} resp={str(resp)[:160]}"


def _mark_review_submitted(jid: str, now: float | None = None, head: str = "", *, state=None) -> None:
    state = state or STATE
    """The durable markers for ONE review child the doctor hands out.

    Written against the pass's clock (``now``), never the wall clock: a sweep
    driven by an explicit time must still cap the next one, or every pass
    re-submits the same review. ONE definition, used by the follow-up AND the
    review queue's own submit path, so neither can forget the marker.
    """
    state.mark(f"{KEY_REVIEW}:submitted:{jid}", ttl=REVIEW_FOLLOWUP_TTL_SEC, at=now)
    if head:
        state.mark(_rereview_key(jid, head), ttl=REVIEW_FOLLOWUP_TTL_SEC, at=now)


def _record_auto_review(job: dict, review_job_id: str, *, rereview_reason: str = "", now: float | None = None, http=None, state=None, broadcast_fn=None) -> None:
    http = http if http is not None else http_send
    state = state or STATE
    broadcast_fn = broadcast_fn or broadcast_message
    """Record the submission on the original row (result.auto_review_job_id +
    doctor_reason) AND keep the durable marker, so a second sweep (or a
    restarted doctor) does not submit a second review for the same row.

    A re-review also records ``result.re_review_head`` (the head it covers) and a
    per-head marker: the cap of one re-review per (row, head), durable on the row
    and in STATE."""
    jid = str(job.get("id") or "")
    head = (review_verdict.delivered_head(job, job_result_dict(job)) or "") if rereview_reason else ""
    _mark_review_submitted(jid, now=now, head=head, state=state)
    extra: dict = {}
    reason = f"auto review submitted {review_job_id[:12]}"
    if rereview_reason:
        extra["re_review_head"] = head
        reason = f"re-review: {rereview_reason}; {reason}"
    try:
        res = job_result_dict(job)
        body = {
            "status": "needs-review",
            "result": {**res, "auto_review_job_id": review_job_id, "doctor_reason": reason, **extra},
        }
        if job.get("claimed_by"):
            body["claimed_by"] = job["claimed_by"]
        code, _ = http("PATCH", f"/v1/jobs/{jid}", body)
        if code not in (200, 201, 204):
            raise RuntimeError(f"annotation failed http={code}")
        if not state.persist_ok:
            raise RuntimeError("durable review marker persistence failed")
    except Exception as exc:
        log.warning("review followup: could not annotate row %s: %s", jid[:12], exc)
        broadcast_fn("doctor.sweep_error", {"sweep": "review-annotation", "job_id": jid, "error": str(exc)})


def _rereview_key(job_id: str, head: str) -> str:
    return f"{KEY_REVIEW}:rereview:{job_id}:{head[:12] or 'nohead'}"


def _commit_shas(result: dict) -> list[str]:
    """``result.commits`` as a list of shas, oldest first (dict entries use ``sha``)."""
    commits = result.get("commits")
    out = []
    for entry in commits if isinstance(commits, list) else []:
        sha = entry.get("sha") if isinstance(entry, dict) else entry
        if isinstance(sha, str) and sha.strip():
            out.append(sha.strip())
    return out


def _final_round_had_no_reviewer(job: dict, result: dict) -> bool:
    from hive.workers import loop_outcome
    """True when the loop's final round ended with no reviewer and did not resolve.

    ``loop_result.teardown.final_verdict`` (or, without a teardown verdict, the last
    entry of ``loop_result.verdicts``) is ``reviewer_unavailable`` and
    ``teardown.resolved`` is not true. An empty diff is reported by the loop with the
    same word but is not an outage (nothing existed to review): ``loop_outcome``
    tells the two apart, and the empty-diff row is left alone.
    """
    loop = result.get("loop_result")
    if not isinstance(loop, dict):
        return False
    teardown = loop.get("teardown") if isinstance(loop.get("teardown"), dict) else {}
    verdicts = loop.get("verdicts") if isinstance(loop.get("verdicts"), list) else []
    last = verdicts[-1] if verdicts else None
    if isinstance(last, dict):
        last = last.get("verdict")
    unavailable = loop_outcome.REVIEWER_UNAVAILABLE
    if unavailable not in (
        review_verdict.normalize_verdict(teardown.get("final_verdict")),
        review_verdict.normalize_verdict(last),
    ):
        return False
    if teardown.get("resolved") is True:
        return False
    try:
        return loop_outcome.classify(job, events_fetcher=lambda _job_id: None) != loop_outcome.EMPTY_DIFF
    except Exception:  # noqa: BLE001 - classification is advisory
        return True


def review_evidence_gap(job: dict, result: dict | None = None) -> str | None:
    """Why the review evidence on this row does not cover its CURRENT delivered head.

    None means "nothing to say": there is no evidence, or it covers the delivered
    head (or the bus recorded that the review job itself advanced the branch, which
    is a human's call, see docs/NEEDS_REVIEW_POLICY.md). Otherwise a short reason,
    for the cases where evidence from an earlier loop round must not count as a
    review of what was finally delivered:

    * the evidence names a reviewed head that differs from ``result.head_sha``;
    * the loop's final round had no reviewer (``reviewer_unavailable``, unresolved);
    * the reviewer asked for changes and the row has commits newer than the
      reviewed head.

    A reviewed head equal to the delivered head (or ``head_matches: true`` from the
    bus's reconcile) is proof the head was reviewed and ends the inquiry.
    """
    result = job_result_dict(job) if result is None else result
    evidence = result.get("review_evidence")
    if not evidence:  # no evidence: the row is simply unreviewed, which the caller handles
        return None
    evidence = evidence if isinstance(evidence, dict) else {}
    delivered = review_verdict.delivered_head(job, result)
    heads = review_verdict.reviewed_heads(result)
    covers = bool(delivered) and any(review_verdict.same_sha(h, delivered) for h in heads)
    if evidence.get("head_matches") is True or covers:
        return None
    if evidence.get("child_advanced_branch") is True:
        return None
    if delivered and heads:
        return (
            f"evidence is for an older head ({review_verdict.short_sha(heads[0])}, "
            f"delivered {review_verdict.short_sha(delivered)})"
        )
    if _final_round_had_no_reviewer(job, result):
        return "final round had no reviewer (reviewer_unavailable, unresolved)"
    if review_verdict.row_verdict(result) == "request_changes" and heads:
        commits = _commit_shas(result)
        at = [i for i, sha in enumerate(commits) if any(review_verdict.same_sha(sha, h) for h in heads)]
        if at and max(at) < len(commits) - 1:
            return f"reviewer asked for changes and {len(commits) - 1 - max(at)} newer commit(s) exist"
    return None


def review_followup_submitted(job_id: str, *, state=None) -> bool:
    state = state or STATE
    """Durable marker: the sweep already submitted a review for this row."""
    return state.seen(f"{KEY_REVIEW}:submitted:{job_id}", ttl=REVIEW_FOLLOWUP_TTL_SEC)


def _advance_facts(row: dict, *, git_base=None, git_cache_root=None) -> dict:
    from hive.workers import doctor_head_match
    git_base = GIT_BASE if git_base is None else git_base
    git_cache_root = GIT_CACHE_ROOT if git_cache_root is None else git_cache_root
    """The git facts that decide adopting a head the review job pushed (candidate 2).

    Read from the same read-only mirror the head-match rules use, for a row whose
    evidence says the review child advanced the branch. Every fact that cannot be
    read stays absent: the decision then names it as unproven rather than guessing.
    """
    res = row_result_dict(row)
    evidence = res.get("review_evidence")
    if not isinstance(evidence, dict) or evidence.get("child_advanced_branch") is not True:
        return {}
    delivered = str(evidence.get("delivered_head") or res.get("head_sha") or "").strip()
    reviewed = str(evidence.get("reviewed_head") or evidence.get("approved_unmerged_tip") or "").strip()
    if not (git_base and git_cache_root and delivered and reviewed):
        return {}
    repo = str(row.get("repo") or row.get("project") or "")
    checkout = doctor_head_match.mirror_checkout(repo, delivered, reviewed, base=git_base, cache_root=git_cache_root)
    if not checkout:
        return {}
    facts: dict = {}
    # ALWAYS from git: the recorded base is evidence, not proof (a child can
    # rewrite history), so adoption never rests on it alone.
    facts["advance_descendant"] = doctor_head_match.is_ancestor_or_same(checkout, delivered, reviewed)
    changed = doctor_head_match.changed_files(checkout, delivered, reviewed)
    if changed is not None:
        facts["advance_changed_files"] = tuple(changed)
    branch = str(row.get("head_branch") or "").strip()
    if branch:
        try:
            tip = doctor_head_match.git(checkout, "rev-parse", "--verify", f"refs/heads/{branch}")
        except Exception:  # noqa: BLE001 - an unknown tip is unproven, not an error
            tip = ""
        if tip:
            facts["advance_branch_tip"] = tip
    return facts


def review_routes(row: dict) -> list[dict]:
    from hive.workers import doctor_models
    """The doctor's chain rungs for the row's repo as plain data (key NAMES only)."""
    rungs = doctor_models.rungs_from_env(repo=str(row.get("repo") or row.get("project") or "")) or []
    return [r.to_dict() for r in rungs]


def _kind_is_verify(job: dict) -> bool:
    """Whether ``job``'s kind is a verify kind once any ``review:`` wrapper is peeled.

    ``review:verify:x`` and ``Review:verify:x`` are the same gate evidence; a
    capital R (or one wrap) must not turn a verify row into review work.
    """
    kind = str(job.get("kind") or "").strip().lower()
    while kind.startswith("review:"):
        kind = kind[len("review:") :]
    return kind.startswith("verify:")


def _settled_without_verdict(children, result: dict) -> bool:
    """Whether the row's review evidence is a finished review that produced NOTHING.

    Two shapes, one meaning:

    * every review child is settled and none of them carries a usable verdict --
      a done child with an empty result, a review child that itself landed
      ``needs-review`` (a review row is never reviewed), a failed reviewer;
    * the bus recorded that empty completion on the parent:
      ``review_evidence`` with a null ``verdict`` and the "no usable verdict"
      reason (``hive.bus.domain.review_dispatch``).

    A child that is still live, or that DID answer, is not this case: those rows
    have a review in flight or review evidence to judge.
    """
    settled = list(children or ())
    if settled:
        for child in settled:
            if str(child.get("status") or "") not in REVIEW_CHILD_TERMINAL:
                return False
            if review_verdict.child_verdict(row_result_dict(child)) is not None:
                return False
        return True
    evidence = result.get("review_evidence")
    if not isinstance(evidence, dict) or not evidence:
        return False
    if evidence.get("verdict"):
        return False
    return "no usable verdict" in str(evidence.get("reason") or "").lower()


def _adopt_advanced_head(job: dict, result: dict, *, http=None, dry_run=None, advance_facts_fn=None) -> str:
    http = http if http is not None else http_send
    dry_run = DRY_RUN if dry_run is None else dry_run
    advance_facts_fn = _advance_facts if advance_facts_fn is None else advance_facts_fn
    from hive.workers import doctor_advance, doctor_remediation
    """Adopt a head the review job itself pushed, when every condition holds.

    Candidate 2, the act (the brief: "the doctor should be able to adopt the
    reviewed head (ask-human only otherwise)"). ``doctor_advance.decide`` owns
    the five conditions; this only performs the one state change that makes the
    approval apply to what was delivered: the row's ``head_sha`` becomes the
    reviewed head, so the next reconcile sees evidence that covers the head.

    Returns ``"adopted_advance"`` when it moved the head, ``""`` otherwise --
    the caller keeps its old answer (a person confirms the branch tip).

    A remediation like any other: DRY_RUN and ``REMEDIATE_ENABLED`` gate it, and
    a lane-B row is never touched.
    """
    if dry_run or not doctor_remediation.REMEDIATE_ENABLED:
        return ""
    evidence = result.get("review_evidence")
    if not isinstance(evidence, dict) or evidence.get("child_advanced_branch") is not True:
        return ""
    git_facts = advance_facts_fn(job)
    facts = doctor_advance.facts_from_row(
        job,
        branch_tip=str(git_facts.get("advance_branch_tip") or ""),
        descendant=git_facts.get("advance_descendant"),
        changed_files=(
            tuple(git_facts["advance_changed_files"]) if git_facts.get("advance_changed_files") is not None else None
        ),
    )
    if facts is None:
        return ""
    action, reason = doctor_advance.decide(facts)
    if action != doctor_advance.ADOPT:
        return ""
    reviewed = str(facts.reviewed or "").strip()
    delivered = str(facts.delivered or "").strip()
    if not reviewed or not delivered:
        return ""
    if review_verdict.same_sha(str(result.get("head_sha") or ""), reviewed):
        # already adopted (the evidence can lag one reconcile behind the head)
        return ""
    jid = str(job.get("id") or "")
    if not jid:
        return ""
    commits = result.get("commits") if isinstance(result.get("commits"), list) else []
    body = {
        "status": "needs-review",
        "result": {
            **result,
            "head_sha": reviewed,
            "commits": list(commits) if reviewed in commits else [*commits, reviewed],
            "advance_adopted": {
                "from": delivered,
                "to": reviewed,
                "files": list(facts.changed_files or ()),
                "review_job_id": str(evidence.get("review_job_id") or ""),
                "reason": reason,
            },
            "doctor_reason": f"adopted the review job's advanced head {reviewed[:12]}: {reason}",
        },
    }
    if job.get("claimed_by"):
        body["claimed_by"] = job["claimed_by"]
    code, _ = http("PATCH", f"/v1/jobs/{jid}", body)
    if code not in (200, 201, 204):
        raise RuntimeError(f"advance adoption PATCH failed http={code}")
    log.info("adopted advanced head job=%s %s..%s", jid[:12], delivered[:12], reviewed[:12])
    return "adopted_advance"


def ensure_review_followup(job: dict, *, allow_submit: bool = True, now: float | None = None, dry_run=None, state=None, http=None, needs_review_jobs_fn=None, child_refusal_fn=None, dispatch_fn=None, submit_fn=None, broadcast_fn=None, protect_fn=None, advance_facts_fn=None) -> str:
    dry_run = DRY_RUN if dry_run is None else dry_run
    state = state or STATE
    http = http if http is not None else http_send
    needs_review_jobs_fn = needs_review_jobs_fn or needs_review_child_review_jobs
    child_refusal_fn = child_refusal_fn or review_child_refusal
    dispatch_fn = dispatch_fn or _review_dispatch_handed_over
    if submit_fn is None:
        def submit_fn(job, rereview_reason=""):
            return submit_review_followup(job, rereview_reason=rereview_reason, dispatch_fn=dispatch_fn, child_refusal_fn=child_refusal_fn)
    broadcast_fn = broadcast_fn or broadcast_message
    protect_fn = review_followup_protected if protect_fn is None else protect_fn
    advance_facts_fn = _advance_facts if advance_facts_fn is None else advance_facts_fn
    from hive.workers import doctor_remediation
    """Shared immediate/reconciliation path; never mutate protected lanes."""
    if dry_run or not doctor_remediation.REMEDIATE_ENABLED:
        return "disabled"
    jid = str(job.get("id") or "")
    if not jid or job.get("status") != "needs-review":
        return "skipped_status"
    # Triage rows are remediation reports, not branches for code review.
    if str(job.get("kind") or "").startswith("triage:"):
        return "skipped_triage"
    # A doctor verify job is gate evidence, not work: a commitless verify run
    # lands needs-review on the bus's commit gate and must never be reviewed.
    # Checked BEFORE the review rule: a ``review:verify:...`` wrapper (or a
    # capitalised spelling) is still a verify row, and grading gate evidence as
    # work is the worse mistake. Case-insensitive, like the review rule.
    if doctor_remediation.is_verify_kind(job) or _kind_is_verify(job):
        return "skipped_verify_job"
    # A review job is never itself reviewed (PYTHIA 2026-11-01).
    if review_queue.is_review_kind(job):
        return "skipped_review_job"
    if protect_fn(job):
        return "skipped_protected"
    if not state.loaded_ok or not state.persist_ok:
        raise RuntimeError("review dispatch refused: durable state unavailable" + state_cause(state))
    result = row_result_dict(job)
    # Candidate 2: an approve of a head the review job itself pushed, with the
    # branch really at that head, is adopted before anything else looks at the
    # row -- the evidence then covers what was delivered.
    adopted = _adopt_advanced_head(job, result, http=http, dry_run=dry_run, advance_facts_fn=advance_facts_fn)
    if adopted:
        return adopted
    if result.get("verdict"):
        return "skipped_verdict"
    if review_queue.review_state(job) is not None:
        # The review queue owns this row (cross-family pairing, backoff, park):
        # dispatching the generic family-unpinned follow-up here would submit a
        # SECOND review under a different idempotency key.
        return "skipped_review_queue"
    children = needs_review_jobs_fn(job)
    gap = review_evidence_gap(job, result)
    # Live 2026-11-06: a review child that SETTLED without a verdict is not a
    # review. Those rows waited hours on a review that had already failed,
    # because ``gap is None`` said "no evidence, the caller handles it" and this
    # caller read "a child exists" as "a verdict is coming".
    settled_empty = _settled_without_verdict(children, result)
    for child in children:
        if result.get("auto_review_job_id") and result["auto_review_job_id"] != child.get("id"):
            continue
        proof = row_result_dict(child)
        # The bus's own normalisation: the legacy dict ``result.verdict`` and the
        # worker's ``result.reviewer.verdict`` are the same review.
        verdict = review_verdict.child_verdict(proof)
        if child.get("status") != "done" or verdict is None:
            continue
        previous = result.get("review_evidence")
        if (
            isinstance(previous, dict)
            and previous.get("review_job_id") == child.get("id")
            and previous.get("verdict") == verdict
            and previous.get("artifact_valid") is True
            and previous.get("head_matches") is True
        ):
            return "skipped_verdict"
        # The bus already recorded exactly this review and it does not cover the
        # delivered head: replaying it would change nothing, on every sweep, and
        # the evidence gap below would never be reached.
        if (
            gap is not None
            and isinstance(previous, dict)
            and previous.get("review_job_id") == child.get("id")
            and previous.get("verdict") == verdict
        ):
            continue
        # Replay the child completion through the bus's transactional verifier.
        # The doctor never manufactures parent artifact proof or approval.
        body = {"status": "done", "result": proof}
        if child.get("claimed_by"):
            body["claimed_by"] = child["claimed_by"]
        code, _ = http("PATCH", f"/v1/jobs/{child['id']}", body)
        if code not in (200, 201, 204):
            raise RuntimeError(f"review verdict replay failed http={code}")
        return "replayed_verdict"
    if review_followup_submitted(jid, state=state) or state.seen(KEY_VERDICT_COMPLETION + ":" + jid, ttl=VERDICT_COMPLETION_TTL):
        return "skipped_marker"
    if children or result.get("auto_review_job_id") or result.get("review_evidence"):
        # Evidence only counts as "reviewed" when it applies to the head that was
        # delivered. An evidence gap -- and a review that settled with no verdict
        # at all -- earns ONE re-review per (row, head): never while a review is
        # in flight, never twice for the same head, and never past the
        # markers/caps above.
        if any(c.get("status") not in REVIEW_CHILD_TERMINAL for c in children):
            return "skipped_verdict"
        if gap is None and not settled_empty:
            return "skipped_verdict"
        head = review_verdict.delivered_head(job, result) or ""
        if result.get("re_review_head") == head or state.seen(_rereview_key(jid, head), ttl=REVIEW_FOLLOWUP_TTL_SEC):
            return "skipped_marker"
    if not allow_submit:
        return "deferred"
    if child_refusal_fn(job):
        return "skipped_review_chain"
    rereview_reason = gap or ("the review child finished without a usable verdict" if settled_empty else "")
    review_id, spec, note = submit_fn(job, rereview_reason=rereview_reason)
    if not review_id:
        # The live reviewer loop owns submission: no child is created ON PURPOSE, which is a skip, not a failure.
        if dispatch_fn():
            return "handed_over"
        raise RuntimeError(note)
    # ONE writer: _record_auto_review marks the row through _mark_review_submitted
    # (the same fact the follow-up path writes), and it is the only caller that
    # knows the delivered head, so it is the only place the per-head marker can be
    # written correctly. Marking here too wrote the id marker WITHOUT the head,
    # which looked complete but left the per-head cap to the later call.
    _record_auto_review(job, review_id, rereview_reason=rereview_reason, now=now, http=http, state=state, broadcast_fn=broadcast_fn)
    payload = {
        "host": AGENT_HOST,
        "job_id": jid,
        "auto_review_job_id": review_id,
        "review_kind": spec["kind"],
        "note": note,
    }
    if rereview_reason:
        payload["re_review"] = rereview_reason
    broadcast_fn("doctor.needs_review", payload)
    return "submitted"


def review_route_health_from_env(value: str | None = None) -> dict:
    """The ``pick_reviewers`` health map from ``HIVE_REVIEW_ROUTE_UNHEALTHY``.

    Unset or blank answers ``{}`` (nothing is declared down). Every listed id is
    False, keyed lower-cased exactly as the roster ids, model ids and role ids
    are written, so ``_review_route_health()`` matches it on all three.
    """
    raw = os.environ.get(REVIEW_ROUTE_UNHEALTHY_ENV, "") if value is None else value
    names = [part.strip().lower() for part in str(raw or "").split(",") if part.strip()]
    return {name: False for name in names}


def review_route_health(*, queue_route_health=None, breakers_fn=None):
    if queue_route_health is None:
        queue_route_health = REVIEW_QUEUE_ROUTE_HEALTH
    if breakers_fn is None:
        breakers_fn = _default_breakers
    """``health(route) -> bool`` for ``pick_reviewers``.

    Two sources, cheapest first:

    * ``REVIEW_QUEUE_ROUTE_HEALTH`` -- the operator's list (``HIVE_REVIEW_ROUTE_
      UNHEALTHY``) and whatever the health loop marks down. Keyed
      case-insensitively: the roster writes route ids in lower case, a model id
      is ``MiniMax-M3``, and an operator should not have to guess which.
    * the doctor's OWN breakers (:func:`route_breakers`, 2026-11-05): a route
      whose breaker is open just failed with a quota, credit, auth, overload or
      timeout class, so offering it again is what produced the retry churn the
      review queue shows (12 rows, 5-9 tries each). Consulted on the route id,
      the model id and every role id, once per distinct id per pick, and an
      unreadable store answers CLOSED: a broken store must never take the whole
      roster down.
    """
    down = {str(key).lower(): bool(value) for key, value in (queue_route_health or {}).items()}
    breakers = breakers_fn()
    asked: dict[str, bool] = {}

    def breaker_open(name: str) -> bool:
        if name not in asked:
            try:
                asked[name] = bool(breakers.is_open(name))
            except Exception:  # noqa: BLE001 -- unreadable is unknown, and unknown is not down
                asked[name] = False
        return asked[name]

    def healthy(route: dict) -> bool:
        for key in (route.get("id"), route.get("model_id"), route.get("role_id"), *(route.get("roles") or [])):
            if not key:
                continue
            name = str(key)
            if name.lower() in down:
                return down[name.lower()]
            if breaker_open(name):
                return False
        return True

    return healthy



REVIEW_QUEUE_ROUTE_HEALTH: dict = review_route_health_from_env()


def review_followup_protected(
    job: dict,
    *,
    lane_b_row_fn=None,
    dlq_protected_fn=None,
    review_is_never_act_fn=None,
) -> bool:
    """The doctor's review-followup admission, seam-substituted (piece 6).

    Defaults are the core's own pieces; the doctor's wrapper forwards its
    own globals at call time so every ``doctor.*`` patch survives.
    """
    if lane_b_row_fn is None or review_is_never_act_fn is None:
        from hive.workers import doctor_decline_paths as _dp

        if lane_b_row_fn is None:
            lane_b_row_fn = _dp.lane_b_row
        if review_is_never_act_fn is None:
            review_is_never_act_fn = _dp.review_is_never_act
    dlq = dlq_protected if dlq_protected_fn is None else dlq_protected_fn
    return lane_b_row_fn(job) or dlq(job) or review_is_never_act_fn(job)

def interpret_review_outcome(
    raw: Any, *, head_sha: str | None = None, author_families: set | frozenset | None = None
) -> dict:
    """Read a review job's output as a structured verdict -- or refuse it.

    Only a structured JSON verdict naming ``reviewers[].model`` counts
    (operator 2026-10-31). Prose, an empty body, a truncated fragment, a
    503-style error object or JSON without a reviewer list is NOT an approval:
    every one raises ValueError with the failure kind the sweep records on the
    row (``review_prose_only``, ``review_empty``, ``review_truncated``,
    ``review_http_503``, ``review_non_json``).

    Only CROSS-family reviewers count: an entry whose model is in one of
    ``author_families`` is the author grading itself and is ignored; a verdict
    with no cross-family entry left is ``review_same_family``. An approve must
    name the delivered head: a different head is ``review_head_mismatch``, a
    verdict (or a row) that names no head is ``review_head_missing``.
    """
    payload = raw
    if isinstance(payload, str):
        text = payload.strip()
        if not text:
            raise ValueError("review_empty")
        if text[:1] not in "{[":
            # Text that never started a JSON document is prose, whatever its
            # last character; only a cut-off JSON document is "truncated".
            raise ValueError("review_prose_only")
        try:
            payload = json.loads(text)
        except ValueError:
            raise ValueError("review_truncated" if text[-1:] not in "}]" else "review_non_json") from None
    if isinstance(payload, dict) and isinstance(payload.get("result"), dict):
        payload = payload["result"]  # a raw job row: read its result
    if not isinstance(payload, dict):
        raise ValueError("review_non_json")
    if payload.get("http_status") == 503 or payload.get("status_code") == 503:
        raise ValueError("review_http_503")
    entries = payload.get("reviewers")
    if not isinstance(entries, list) or not entries:
        raise ValueError("review_no_reviewers")
    reviewers, verdicts = [], []
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("review_no_reviewers")
        model = str(entry.get("model") or entry.get("model_id") or "").strip()
        verdict = review_verdict.normalize_verdict(entry.get("verdict"))
        if not model or not verdict:
            raise ValueError("review_no_reviewers")
        reviewers.append(model)
        verdicts.append(verdict)
    blocked = {f for f in (author_families or ()) if f}
    cross = [(m, v) for m, v in zip(reviewers, verdicts, strict=True) if review_queue.family_of(m) not in blocked]
    if not cross:
        raise ValueError("review_same_family")
    unreviewed = False
    reviewers = [m for m, _ in cross]
    verdicts = [v for _, v in cross]
    reviewing = verdicts
    reviewed_head = str(payload.get("head_sha") or "").strip()
    if "approve" in reviewing and "request_changes" not in reviewing:
        if not head_sha or not reviewed_head:
            raise ValueError("review_head_missing")
        if not review_verdict.same_sha(reviewed_head, head_sha):
            raise ValueError("review_head_mismatch")
        kind = "approve"
    # ``normalize_verdict`` returns ``request_changes`` (``-`` read as ``_``),
    # so the comparison is against the normalized spelling, not the prose one.
    elif (
        "request_changes" in reviewing or review_verdict.normalize_verdict(payload.get("verdict")) == "request_changes"
    ):
        kind = "request_changes"
    elif reviewing and all(v == "blocked" for v in reviewing):
        kind = "reviewer_failure"
    else:
        raise ValueError("review_undecided")
    return {
        "kind": kind,
        "reviewers": reviewers,
        "head_sha": reviewed_head or head_sha or "",
        "verdicts": verdicts,
        "unreviewed": unreviewed,
    }

def _structured_verdict(raw: Any, *, author_families: set | frozenset | None = None) -> dict | None:
    """A structured verdict read WITHOUT the head check (cross-family still enforced).

    ``{"kind": "approve" | "request_changes" | "reviewer_failure", "reviewers",
    "head_sha", "verdicts"}``, or None when ``raw`` is not a usable structured
    verdict. The reviewed head is whatever the payload names ('' when none).
    """
    payload = raw
    if isinstance(payload, str):
        text = payload.strip()
        if not text or text[:1] not in "{[":
            return None
        try:
            payload = json.loads(text)
        except ValueError:
            return None
    if isinstance(payload, dict) and isinstance(payload.get("result"), dict):
        payload = payload["result"]
    if not isinstance(payload, dict):
        return None
    entries = payload.get("reviewers")
    if not isinstance(entries, list) or not entries:
        return None
    blocked = {f for f in (author_families or ()) if f}
    cross = []
    for entry in entries:
        if not isinstance(entry, dict):
            return None
        model = str(entry.get("model") or entry.get("model_id") or "").strip()
        verdict = review_verdict.normalize_verdict(entry.get("verdict"))
        if not model or not verdict:
            return None
        if review_queue.family_of(model) in blocked:
            continue
        cross.append((model, verdict))
    if not cross:
        return None
    verdicts = [verdict for _, verdict in cross]
    if "approve" in verdicts and "request_changes" not in verdicts:
        kind = "approve"
    elif "request_changes" in verdicts or review_verdict.normalize_verdict(payload.get("verdict")) == "request_changes":
        kind = "request_changes"
    elif all(v == "blocked" for v in verdicts):
        kind = "reviewer_failure"
    else:
        return None
    return {
        "kind": kind,
        "reviewers": [model for model, _ in cross],
        "head_sha": str(payload.get("head_sha") or "").strip(),
        "verdicts": verdicts,
    }

def _review_child_outcome(
    child: dict, *, head_sha: str = "", author_families: set | None = None, parent: dict | None = None
) -> dict | None:
    """Read one child review job's output; None while it has not finished.

    ``head_sha`` is the SOURCE row's delivered head and ``author_families`` the
    families that may not review it. Neither is read from the child: the
    child's own ``head_sha`` is whatever the reviewer claims it reviewed, so
    checking a verdict against it would accept a review of any commit.

    Invariants the rest of the queue relies on:
    * a non-terminal child (status outside ``REVIEW_CHILD_TERMINAL``) returns
      None before ANY field is read -- it is still running, never an outcome;
    * a child with no evidence at all (no sources) is ``review_empty``, before
      the verdict gate;
    * a verdict is parsed ONLY from a ``_REVIEW_CHILD_VERDICT_STATUSES``
      status -- failed / cancelled / dead-letter children are reviewer
      failures no matter what they claim, so a refused delivery can never be
      laundered into an approve.
    """
    status = str(child.get("status") or "")
    if status not in REVIEW_CHILD_TERMINAL:
        return None
    proof = row_result_dict(child)
    if review_verdict.gate_drops_child({**child, "result": proof}, parent=parent):
        # The engine gate refused this review under HIVE_ENGINE_GATE=enforce (the bus reconcile recorded the check on the
        # child). Both writers of a child's verdict onto its parent -- ``patch_review_state`` (the doctor) and
        # ``hive.cp.review_writeback`` (the control plane's write-back) -- read the child only through this function, so
        # a refused (or, after the enforce cutover, never screened) review is a reviewer failure for both and never an approve or a
        # request_changes (lane B, 2026-11-14).
        return {"kind": "reviewer_failure", "failure": "engine_gate_refused", "reviewers": []}
    if proof.get("failure_reason") == "review_unprovable" or str(proof.get("review_overreach") or "").startswith(
        "review_unprovable"
    ):
        # The worker could not resolve the AUTHOR branch (live 01a1a09d: the
        # review job had no head_branch). Git shows no change, so this is not
        # overreach; it is a failed attempt, retried with backoff -- and the
        # retry carries the branch (``_review_author_branch``).
        return {"kind": "reviewer_failure", "failure": "review_unprovable", "reviewers": []}
    if proof.get("review_overreach") or proof.get("failure_reason") == "review_overreach":
        # The worker refused this review as overreach: whatever verdict it also
        # carries covers the reviewer's own edits, never the author's tip. It is
        # never parsed as an approve (a failed child WITH a verdict otherwise is).
        return {"kind": "reviewer_failure", "failure": "review_overreach", "reviewers": []}
    sources = review_queue.worker_review_sources(proof)
    if isinstance(proof.get("review_evidence"), str):
        sources.append(proof["review_evidence"])
    for key in ("verdict",):
        if proof.get(key):
            sources.append(proof[key])
    if proof.get("reviewers"):
        # A review job whose verdict IS its result (reviewers[].model plus the
        # reviewed head), with no prose beside it. Without this the finished
        # review read as empty and the row was retried instead of resolved.
        sources.append(proof)
    tail = proof.get("tail")
    if isinstance(tail, str) and tail.strip():
        sources.append(tail)
    if result_text := proof.get("stdout"):
        sources.append(result_text) if isinstance(result_text, str) else None
    if not sources:
        return {"kind": "reviewer_failure", "failure": "review_empty", "reviewers": []}
    if status not in _REVIEW_CHILD_VERDICT_STATUSES:
        # A failed / cancelled / dead-letter child never counts its verdict:
        # the worker did not accept the review as delivered (live 01a1a05c and
        # 01a1a0fb: verdict approve, remote_verified true, teardown "approved",
        # yet failed delivery_integrity_check_failed because the review's own
        # commits were refused). Counting it could approve, and so merge, on a
        # review artifact that was never verifiably delivered. A retry costs
        # one more review; a laundered approval costs an unreviewed merge.
        return {
            "kind": "reviewer_failure",
            "failure": "review_http_503" if "503" in str(tail) else "review_failed",
            "reviewers": [],
        }
    failure = None
    mismatched = []
    for candidate in sources:
        try:
            return interpret_review_outcome(candidate, head_sha=head_sha, author_families=author_families)
        except ValueError as exc:
            failure = str(exc)
            if failure == "review_head_mismatch":
                mismatched.append(candidate)
    if mismatched:
        # A structured approve for a head OTHER than the delivered one. It is
        # not an approval of this head -- but the verdict itself is real, so it
        # is returned for the caller's verdict-descendant rule to judge
        # (verdict-only descendant / newer work / overreach). Judging it here
        # would close the bug the other way round: the exact-head rule was the
        # defect (production 2026-10-31), so the shape must survive to the
        # classifier rather than collapse into "reviewer_failure".
        # The source that NAMES the head wins: a parallel evidence block may
        # carry the same verdict without one.
        structured = [
            verdict
            for verdict in (_structured_verdict(c, author_families=author_families) for c in mismatched)
            if verdict is not None and verdict.get("kind") == "approve"
        ]
        for verdict in sorted(structured, key=lambda v: not v.get("head_sha")):
            if verdict.get("head_sha"):
                return verdict
        if structured:
            return structured[0]
    return {"kind": "reviewer_failure", "failure": failure or "review_no_reviewers", "reviewers": []}

# ---------------------------------------------------------------------------
# move piece 7b (2026-11-12): the doers cluster moves in.
#
# ``execute_sop_decision`` and the action_* / DLQ / SSH helpers now live here;
# ``hive.workers.doctor`` keeps call-time wrappers forwarding its own globals
# (``_http``, ``_urn``, ``STATE``, ``DRY_RUN``, ``APPROVALS``,
# ``broadcast_doctor_message``, ``dlq_protected``, ``retry_budget_exhausted``,
# ``ensure_review_followup``, ``action_resubmit_jobs``, ``remediate_dead_letter``,
# ``_release_job``) at call time so every ``doctor.*`` monkeypatch seam
# survives. Seam defaults are the core's own pieces; ``doctor_gates`` is
# lazily imported from the family (the piece-4 recipe).
# ---------------------------------------------------------------------------
def _no_followup(row) -> str:
    """Interim seam default (piece 7b): the review-followup stack moves in 7c/7d."""
    return ""


# --- move piece 7b (2026-11-12): consts for the doers cluster (verbatim) ---

AGENT_HOST = os.environ.get("AGENT_HOST", socket.gethostname().split(".")[0])
DLQ_APPLY = os.environ.get("DLQ_APPLY", "0") == "1"
MAX_SSH_PER_HOUR = _env_int("MAX_SSH_PER_HOUR", 3, minimum=0)
# The window the SSH rate cap is measured over. Named so the durable rate limiter
# and the in-memory deque cannot drift onto different windows.
SSH_RATE_WINDOW_SEC = float(os.environ.get("SSH_RATE_WINDOW_SEC", "3600"))
MIN_HOST_COOLDOWN = _env_int("MIN_HOST_COOLDOWN", 1800)
KEY_SSH = "ssh"
KEY_HOST_COOLDOWN = "host_cooldown"
ALLOWED_SERVICE_RE = re.compile(
    r"^(zeroclaw-worker(@[a-z0-9-]+)?|zeroclaw-fanout|zeroclaw-doctor|"
    r"hive-triage|graeae-system-watcher)\.service$"
)
SSH_TIMEOUT = 15
MAX_BULK_RESUBMITS_PER_ACTION = 20
DEFAULT_RELEASE_KINDS = ["zeroclaw", "opencode"]
RELEASABLE_KINDS = frozenset({"zeroclaw", "opencode", "zoder", "claude"})
_ssh_actions_log: deque = deque()  # write-only mirror; the cap reads the durable store
_host_last_action: dict[str, float] = {}  # legacy mirror, kept for the tests that read it

def retry_budget_exhausted(job: dict) -> bool:
    """True when the doctor must never requeue this job on its own (operator 2026-10-26).

    A job submitted with ``max_retries`` 0, or whose ``retry_count`` has reached
    ``max_retries``, is not the doctor's to re-run: the submitter said how many
    attempts it gets. The doctor reports it (needs-review) instead. An unreadable
    budget fails closed -- every job record the bus returns carries both fields, so
    a record without them is not one the doctor can safely act on.

    Thin wrapper (2026-11-10): the semantics live in :mod:`hive.cp.dlq_sweep`."""
    from hive.cp import dlq_sweep

    return dlq_sweep.retry_budget_exhausted(job)

def retry_budget_note(job: dict) -> str:
    return f"max_retries={job.get('max_retries')} retry_count={job.get('retry_count')}"

def ssh_actions_total(window: float, *, state=None) -> int:
    """How many SSH actions across the fleet inside `window`, durably."""
    state = STATE if state is None else state
    return len(state.timestamps(f"{KEY_SSH}:all", ttl=window))

def host_in_cooldown(host: str, now: float | None = None, *, state=None) -> float:
    """Seconds since the last SSH action on this host, or ``inf`` if never."""
    state = STATE if state is None else state
    last = state.last_mark(f"{KEY_HOST_COOLDOWN}:{host}")
    if last is None:
        return float("inf")
    return max(0.0, (time.time() if now is None else now) - last)

def record_ssh_action(
    host: str, at: float | None = None, *, state=None, mirror=None, last_mirror=None
) -> None:
    """Record one SSH restart against the durable rate limiter and the cooldown.

    Durable, so a restart of the pod does not hand the doctor a fresh SSH budget.

    The mirror is trimmed HERE rather than on read: `_ssh_rate_ok` no longer
    prunes it, so a deque nothing reads must not be the only thing bounding its
    growth, and a mirror trimmed on write is the one a reader can trust to be the
    window it claims.
    """
    state = STATE if state is None else state
    if mirror is None:
        mirror = _ssh_actions_log
    if last_mirror is None:
        last_mirror = _host_last_action
    stamp = state.mark(f"{KEY_SSH}:{host}", ttl=SSH_RATE_WINDOW_SEC, at=at)
    state.touch(f"{KEY_SSH}:all", ttl=SSH_RATE_WINDOW_SEC, at=at)
    state.mark(f"{KEY_HOST_COOLDOWN}:{host}", ttl=MIN_HOST_COOLDOWN, at=at)
    mirror.append(stamp)
    # `clear`/`extend` rather than a slice assignment: the mirror is a deque in
    # production and a list in some tests, and neither should care which.
    # Trimmed against `stamp`, which is the STORE's clock for this record and the
    # same clock `seen()` and `timestamps()` window against. The wall clock is not
    # used here: a caller that backdates `at` (a replay, a test) would otherwise
    # have every entry it just recorded trimmed away as "old".
    _live = [entry for entry in mirror if stamp - entry <= SSH_RATE_WINDOW_SEC]
    mirror.clear()
    mirror.extend(_live)
    last_mirror[host] = stamp

def _record_ssh_action(host: str, *, state=None, mirror=None, last_mirror=None):
    record_ssh_action(host, state=state, mirror=mirror, last_mirror=last_mirror)

def ssh_rate_ok(host: str, *, state=None) -> bool:
    """The SSH rate cap and the per-host cooldown, read from DURABLE state.

    2026-10-22: both counters lived in module dicts, so restarting the pod gave
    the doctor a fresh SSH budget on every host. They are now timestamps in the
    state store; the deque/dict mirrors are updated alongside so anything still
    reading them sees the same thing, and the deque is trimmed on WRITE
    (`record_ssh_action`) because nothing here reads it.
    """
    state = STATE if state is None else state
    now = time.time()
    if not state.loaded_ok or not state.persist_ok:
        # A rate limiter that cannot record what it has already allowed is not a
        # limiter: after a restart it would hand out a fresh budget. Fail closed
        # until the store can write again. The remedy is the store's, not this
        # function's, so the message says what failed rather than what to retry.
        log.warning("SSH rate limiter unavailable (safety state is not persisted) — skipping")
        return False
    # Read the cap from the DURABLE count, not from the deque. The deque is a
    # write-only mirror (nothing reads it; it exists so the pre-existing attribute
    # names keep working), so re-syncing it here would cost a second store read on
    # every check to keep a value nobody consults up to date — and trimming it here
    # would be the only thing bounding its growth, which is why it is trimmed on
    # write instead.
    total = ssh_actions_total(SSH_RATE_WINDOW_SEC, state=state)
    if total >= MAX_SSH_PER_HOUR:
        log.warning("SSH rate cap %d/h reached (durable: %d) — skipping", MAX_SSH_PER_HOUR, total)
        return False
    since = host_in_cooldown(host, now, state=state)
    if since < MIN_HOST_COOLDOWN:
        log.warning("host %s cooldown %ds remaining (durable) — skipping", host, int(MIN_HOST_COOLDOWN - since))
        return False
    return True

def action_restart_service(
    target_host: str | None,
    service: str | None,
    *,
    state=None,
    dry_run: bool = False,
    approvals=None,
) -> str:
    from hive.workers import doctor_gates
    state = STATE if state is None else state
    if approvals is None:
        approvals = doctor_gates.ApprovalGate(state)
    if not target_host or not service:
        return "restart_service missing target_host or service"
    if not ALLOWED_SERVICE_RE.match(service):
        return f"service {service!r} not in allowlist"
    # One table, blocklist first, then the allowlist, then the entry's own
    # configuration. 2026-10-22 this read FLEET_HOSTS before the cixmini branch,
    # so the whole cixmini path was unreachable and every cixmini restart answered
    # `unknown host 'cixmini'`. See `doctor_gates.resolve_restart_target`.
    target, refusal = doctor_gates.resolve_restart_target(target_host)
    if target is None:
        return refusal
    host = target["host"]
    ip = target["address"]
    if not ssh_rate_ok(host, state=state):
        return f"rate-limited on {host}"
    # A restart kills a running service on a fleet host: it waits for an operator
    # like every other destructive action, and the approval is scoped to THIS host
    # and THIS service.
    blocked = approvals.require("restart_service", host=host, service=service)
    if blocked:
        log.warning("restart refused on %s: %s", host, blocked)
        return f"REFUSED: {blocked}"
    if dry_run:
        _record_ssh_action(host, state=state)
        return f"DRY_RUN: would restart {service} on {host} ({ip})"
    # Reserve before the effect. A timeout may still have restarted the unit;
    # every attempted restart consumes budget, including an interrupted process.
    _record_ssh_action(host, state=state)
    if not state.persist_ok:
        return "REFUSED: restart budget could not be persisted"
    password = os.environ.get("DOCTOR_SUDO_PASSWORD", "")
    env = None
    if target["auth"] == "password":
        password = os.environ.get("CIXMINI_SSH_PASSWORD", "")
        env = {**os.environ, "SSHPASS": password}
        cmd = [
            "sshpass",
            "-e",
            "ssh",
            "-o",
            "PubkeyAuthentication=no",
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "ConnectTimeout=10",
        ]
    else:
        cmd = [
            "ssh",
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "ConnectTimeout=10",
        ]
    needs_password = bool(password)
    cmd += [f"{target['user']}@{ip}"]
    if needs_password:
        cmd.append(f"sudo -S -p '' systemctl restart -- {shlex.quote(service)}")
    else:
        cmd.append(f"sudo -n systemctl restart -- {shlex.quote(service)}")
    try:
        stdin = password + "\n" if needs_password else None
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=SSH_TIMEOUT, env=env, input=stdin)
        if r.returncode == 0:
            return f"restarted {service} on {host}"
        return f"restart FAILED on {host}: {redact_values(r.stderr, password)[-200:]}"
    except subprocess.TimeoutExpired:
        return f"SSH timeout to {host}"
    except OSError as exc:
        # exc.filename names the missing executable (e.g. sshpass) without
        # leaking the password.
        return f"restart FAILED on {host}: {type(exc).__name__}" + (f" ({exc.filename})" if exc.filename else "")

def action_dispatch_codex_fix(
    codex_task: str | None,
    parent_job_id: str,
    *,
    http,
    urn: str = "",
    dry_run: bool = False,
    approvals=None,
) -> str:
    """Submit a codex sub-job for code-level fix. Requires registered orchestrator submitter."""
    if approvals is None:
        from hive.workers import doctor_gates
        approvals = doctor_gates.ApprovalGate(STATE)
    if not codex_task:
        return "dispatch_codex_fix missing codex_task"
    if len(codex_task) > 4000:
        codex_task = codex_task[:4000]
    blocked = approvals.require("dispatch_codex_fix", task=codex_task, parent_job_id=parent_job_id)
    if blocked:
        return f"REFUSED: {blocked}"
    body = {
        # IDEMPOTENCY (F2 audit 2026-10-29): the kind used to embed
        # int(time.time()), so two dispatches for one parent produced two fix
        # jobs. Kind and idempotency_key are now both derived from the parent id:
        # the bus dedups on queue_logic.dedup_key(kind, description,
        # idempotency_key), so a replayed dispatch coalesces onto the first job.
        # The kind keeps the `doctor:codex-fix:` prefix that
        # DOCTOR_CLAIM_KIND_EXCLUDE_PREFIXES relies on (the doctor must never
        # claim its own dispatch).
        "kind": f"doctor:codex-fix:{parent_job_id}",
        "description": codex_task,
        "submitter_urn": urn,
        "parent_job_id": parent_job_id,
        "idempotency_key": f"doctor-codex-fix:{parent_job_id}",
        # codex-first (operator 2026-06-03): the fix runs on a codex-capable
        # zeroclaw worker (ChatGPT-OAuth, NO API key). hard:codex gates it to
        # codex workers only AND stops the doctor (no codex cap) from re-claiming
        # its own dispatch — the self-loop that thrashed deepseek.
        "eligible_kinds": ["zeroclaw"],
        "max_cost_tier": "C",
        "priority": 80,
        # 2026-10-17: Codex is never started unattended (operator 2026-10-10).
        # Route the fix to a zoder worker on the escalation ladder instead;
        # hard:verified-git-delivery also keeps the doctor (no such cap) and the
        # minos codex-runtime workers from claiming it.
        "required_capabilities": ["hard:verified-git-delivery", "route:flash"],
    }
    if dry_run:
        return f"DRY_RUN: would submit codex sub-job ({len(codex_task)} chars)"
    code, resp = http("POST", "/v1/jobs", body)
    if code in (200, 201) and resp:
        return f"codex sub-job submitted id={resp.get('id', '?')[:12]}"
    return f"codex submit FAILED code={code} resp={str(resp)[:200]}"

def children_of(parent_ids: list[str], limit: int = 200, *, http, dlq_fn=None) -> list[str]:
    """Ids of jobs whose parent_job_id is one of `parent_ids`.

    Uses the bus's parent_job_id filter (one query per parent) rather than
    pulling the whole jobs table. Best-effort: an unreachable bus returns no
    children, which leaves the purge exactly as it was before this check.
    """
    if dlq_fn is None:
        dlq_fn = dlq_protected
    found: list[str] = []
    for pid in parent_ids[:20]:
        pid = str(pid or "").strip()
        if not pid:
            # an empty filter lists the WHOLE table, not "no children" (2026-11-11)
            continue
        code, resp = http("GET", f"/v1/jobs?parent_job_id={pid}&limit={int(limit)}", timeout=10.0)
        if code != 200 or not resp:
            continue
        for child in resp.get("jobs", []) or []:
            cid = child.get("id")
            if cid and cid not in found and not dlq_fn(child):
                found.append(cid)
    return found

def action_cancel_jobs(
    base_kind: str | None,
    max_cancels: int = 20,
    *,
    http,
    dry_run: bool = False,
    dlq_fn=None,
    approvals=None,
    broadcast_fn=None,
) -> str:
    from hive.workers import doctor_gates
    if dlq_fn is None:
        dlq_fn = dlq_protected
    if approvals is None:
        approvals = doctor_gates.ApprovalGate(STATE)
    if broadcast_fn is None:
        broadcast_fn = partial(broadcast_message, http=http, urn="")
    if not base_kind:
        return "cancel_jobs missing base_kind"
    code, resp = http("GET", "/v1/jobs?status=failed&limit=200")
    if code != 200 or not resp:
        return f"could not fetch failed jobs (code={code})"
    failed = resp.get("jobs", [])
    strip_re = re.compile(r"\s*\[.*?\]\s*$")
    target_ids = [
        j["id"] for j in failed if strip_re.sub("", j.get("kind", "")).strip() == base_kind and not dlq_fn(j)
    ][: max(0, min(20, int(max_cancels)))]
    if not target_ids:
        return f"no failed jobs of base_kind={base_kind}"
    if dry_run:
        return f"DRY_RUN: would cancel {len(target_ids)} jobs of {base_kind}"
    # A purge deletes the parent row outright, so its children (parent_job_id)
    # would be orphaned in the queue with nothing to account for them. Pull
    # every child of a purged parent into the same purge. Children are purged
    # with the same status filter, so an in-flight or historical child of a
    # failed parent is left in place rather than deleted out from under a worker.
    child_ids = children_of(target_ids, http=http, dlq_fn=dlq_fn)
    purge_ids = target_ids + [cid for cid in child_ids if cid not in target_ids]
    # 2026-10-22: this is a HARD DELETE of up to 20 jobs and every child job, and
    # it used to happen at whatever confidence the model claimed. It now waits for
    # an operator, and the approval is scoped to THIS id set — approving one
    # cancel never approves the next.
    blocked = approvals.require("cancel_jobs", base_kind=base_kind, job_ids=sorted(purge_ids))
    if blocked:
        log.warning("cancel refused for %s: %s", base_kind, blocked)
        return f"REFUSED: {blocked}"
    # Failed jobs are terminal and cannot be PATCHed, so a cancel removes them
    # from the queue with the bus purge (failed status only, explicit ids).
    # This is a HARD DELETE (hive.bus.routers.admin.purge_jobs -> DELETE), not
    # a failed->cancelled transition: the row and its audit log are gone. The
    # ids stay on record in this triage job's result and the broadcast.
    # `doctor_gates.purge_request` owns the endpoint/payload pairing, so the
    # `ids` key can only ever go to the route that reads `ids`.
    path, body = doctor_gates.purge_request("cancel_failed", purge_ids, f"doctor-cancel:{base_kind}")
    code2, resp2 = http("POST", path, body)
    outcome = doctor_gates.purge_result("cancel_failed", resp2, purge_ids)
    broadcast_fn(
        "doctor.cancel",
        {
            "host": AGENT_HOST,
            "base_kind": base_kind,
            "job_ids": purge_ids,
            "reason": "doctor-determined-structural-failure",
            "api": code2,
            "removed": outcome["removed"],
            "skipped": outcome.get("skipped", []),
        },
    )
    # Report the CONFIRMED count against the requested count. `removed` counts only
    # ids the route named as deleted, so a partial delete reads as a partial
    # delete rather than as a success.
    summary = (
        f"cancelled {outcome['removed']}/{len(purge_ids)} "
        f"failed jobs of {base_kind} (api={code2}): {', '.join(purge_ids)}"
    )
    if outcome["partial"]:
        how_many = len(outcome.get("skipped", []))
        # `attributed` means the bus confirmed a COUNT and named no ids, so the ids
        # are not knowable; print the count and say so rather than list jobs the
        # response never identified.
        detail = (
            f"{how_many} job(s) not deleted (the bus named no ids, so which is not reported)"
            if outcome.get("attributed")
            else f"{how_many} job(s) not deleted: {', '.join(outcome.get('skipped', []))}"
        )
        summary += f"; PARTIAL: {detail}"
    if code2 != 200:
        summary += f"; api did not confirm the purge (status={code2})"
    return summary

def action_resubmit_jobs(
    base_kind: str | None,
    max_resubmits: int = MAX_BULK_RESUBMITS_PER_ACTION,
    exclude_ids: set[str] | None = None,
    *,
    http,
    dry_run: bool = False,
    dlq_fn=None,
    broadcast_fn=None,
    retry_budget_fn=None,
) -> str:
    if dlq_fn is None:
        dlq_fn = dlq_protected
    if broadcast_fn is None:
        broadcast_fn = partial(broadcast_message, http=http, urn="")
    if retry_budget_fn is None:
        retry_budget_fn = retry_budget_exhausted
    if not base_kind:
        return "resubmit_jobs missing base_kind"
    code, resp = http("GET", "/v1/jobs?status=failed&limit=200")
    if code != 200 or not resp:
        return f"could not fetch failed jobs (code={code})"
    failed = resp.get("jobs", [])
    strip_re = re.compile(r"\s*\[.*?\]\s*$")
    candidates = [
        j
        for j in failed
        if strip_re.sub("", j.get("kind", "")).strip() == base_kind
        and not dlq_fn(j)
        and str(j.get("id") or "") not in (exclude_ids or set())
    ]

    # A job whose retry budget is spent (max_retries 0, or retry_count >= max_retries)
    # is never requeued by the doctor: it is reported for review, nothing else.
    # A replacement this doctor submitted is never resubmitted again: its own
    # exhausted budget would otherwise mint another replacement forever
    # (cross-family review 2026-10-27: "permanently failing jobs generate an
    # unbounded chain of new jobs"). One generation per original, then a report.
    def _as_dict(value) -> dict:
        """job['result'] is worker-mutable and may be a JSON string or absent."""
        if isinstance(value, dict):
            return value
        if isinstance(value, str) and value.strip():
            try:
                decoded = json.loads(value)
                return decoded if isinstance(decoded, dict) else {}
            except ValueError:
                return {}
        return {}

    def _already_a_replacement(job: dict) -> bool:
        """True when this row is a child, i.e. someone already re-dispatched it.

        The signal is the DURABLE parent_job_id column, not a field inside
        result: the worker overwrites result on failure, so a marker stored
        there disappears exactly when the guard is needed. Conservative by
        design - a review child (parent = its triage row) is also left alone,
        because re-dispatching review children is the dispatcher's job.
        """
        return bool(job.get("parent_job_id")) or bool(
            _as_dict(job.get("result")).get("resubmitted_from") or _as_dict(job.get("result")).get("resubmitted_as")
        )

    held, eligible, chain = [], [], []
    for j in candidates:
        if not retry_budget_fn(j):
            # A replacement this doctor minted still has its granted budget, so
            # it is a normal job again: requeue it like any other. Only a
            # BUDGET-SPENT replacement is the end of the line.
            eligible.append(j)
        elif _already_a_replacement(j):
            chain.append(j)
        else:
            held.append(j)
    target_ids = [j["id"] for j in eligible][: max(0, min(MAX_BULK_RESUBMITS_PER_ACTION, int(max_resubmits)))]
    held_note = ""
    if held:
        held_note = f"; held {len(held)} with no retry budget (needs-review): " + ", ".join(
            f"{j.get('id', '?')[:12]} ({retry_budget_note(j)})" for j in held[:10]
        )
        log.warning("resubmit %s: not requeueing %d job(s) with no retry budget%s", base_kind, len(held), held_note)
        broadcast_fn(
            "doctor.needs-review",
            {
                "host": AGENT_HOST,
                "base_kind": base_kind,
                "reason": "retry-budget-exhausted",
                "job_ids": [j.get("id") for j in held],
            },
        )
    if not target_ids:
        if held:
            # 2026-10-27 (operator: "why is the doctor not acting on these?"):
            # a failed row whose retry budget is spent could only ever be
            # REPORTED, so every such failure became a triage row that nobody
            # could action - the pile-up the operator kept seeing. The work is
            # still real, so resubmit it as a NEW job with a real budget instead
            # of holding it: same kind, description, repo, branches and
            # eligibility, parented to the original so the lineage is visible.
            if dry_run:
                return f"DRY_RUN: would resubmit {len(held)} budget-spent job(s) of {base_kind} as new{held_note}"
            made, failed_submit, unmarked = [], [], []
            cap = max(0, min(MAX_BULK_RESUBMITS_PER_ACTION, int(max_resubmits)))
            for j in held[:cap]:
                payload = {
                    "kind": j.get("kind"),
                    "description": j.get("description") or "",
                    "priority": j.get("priority") or 0,
                    "project": j.get("project"),
                    "repo": j.get("repo"),
                    "head_branch": j.get("head_branch"),
                    "base_branch": j.get("base_branch"),
                    "eligible_kinds": j.get("eligible_kinds"),
                    "eligible_hosts": json.loads(j["eligible_hosts"])
                    if isinstance(j.get("eligible_hosts"), str)
                    else j.get("eligible_hosts"),
                    "max_retries": 2,
                    "parent_job_id": j.get("id"),
                    "idempotency_key": f"doctor-resubmit-{j.get('id')}",
                }
                payload = {k: v for k, v in payload.items() if v not in (None, "", [])}
                payload["result"] = {
                    "resubmitted_from": j.get("id"),
                    "resubmitted_reason": "retry-budget-exhausted",
                }
                code3, resp3 = http("POST", "/v1/jobs", payload)
                if code3 not in (200, 201):
                    # The original's branch usually EXISTS after its first
                    # attempt, and the bus refuses a commit-producing job whose
                    # output ref is already published - correctly. A resubmit
                    # therefore needs a fresh ref: derive one deterministically
                    # from the original id so a second pass cannot collide with
                    # itself either.
                    short = str(j.get("id") or "")[:8]
                    derived = f"{(payload.get('head_branch') or 'resubmit')[:40]}-resub-{short}"
                    payload["head_branch"] = derived
                    payload["idempotency_key"] = f"doctor-resubmit-{j.get('id')}-{short}"
                    log.warning(
                        "resubmit %s: %s refused on the original ref (http=%s); retrying on %s",
                        base_kind,
                        j.get("id"),
                        code3,
                        derived,
                    )
                    code3, resp3 = http("POST", "/v1/jobs", payload)
                if code3 in (200, 201) and isinstance(resp3, dict) and resp3.get("id"):
                    made.append(resp3["id"])
                    # Point the ORIGINAL at its replacement so the next sweep
                    # does not select it again and lean on server-side
                    # idempotency alone (cross-family review 2026-10-27).
                    patch_code, _patch_resp = http(
                        "PATCH",
                        f"/v1/jobs/{j.get('id')}",
                        {
                            "claimed_by": j.get("claimed_by"),
                            "result": {
                                **_as_dict(j.get("result")),
                                "resubmitted_as": resp3["id"],
                                "resubmitted_reason": "retry-budget-exhausted",
                            },
                        },
                    )
                    if patch_code not in (200, 201):
                        # Not fatal: the durable parent_job_id on the child and
                        # the submit idempotency key both still prevent a second
                        # generation. It must be VISIBLE though.
                        log.warning(
                            "resubmit %s: could not mark %s as resubmitted (http=%s)",
                            base_kind,
                            j.get("id"),
                            patch_code,
                        )
                        unmarked.append(j.get("id"))
                else:
                    failed_submit.append(j.get("id"))
            broadcast_fn(
                "doctor.resubmitted",
                {
                    "host": AGENT_HOST,
                    "base_kind": base_kind,
                    "reason": "retry-budget-exhausted",
                    "submitted": made,
                    "failed": failed_submit,
                    "unmarked_originals": unmarked,
                },
            )
            log.warning(
                "resubmit %s: submitted %d new job(s) for budget-spent failures%s",
                base_kind,
                len(made),
                held_note,
            )
            chain_note = f"; {len(chain)} replacement(s) left alone (one generation only)" if chain else ""
            if made:
                return f"resubmitted {len(made)} budget-spent job(s) of {base_kind} as new{held_note}{chain_note}"
            return f"could not resubmit budget-spent jobs of {base_kind}{held_note}{chain_note}"
        if chain:
            return (
                f"no resubmit: every budget-spent job of {base_kind} is already a replacement "
                f"({len(chain)} left alone, one generation only)"
            )
        return f"no failed jobs of base_kind={base_kind}"
    if dry_run:
        return f"DRY_RUN: would requeue {len(target_ids)} jobs of {base_kind}{held_note}"
    code2, resp2 = http(
        "POST",
        "/v1/admin/jobs/requeue",
        {
            "job_ids": target_ids,
            "reason": f"doctor-resubmit:{base_kind}",
        },
    )
    return f"requeued {len(target_ids)} jobs of {base_kind} (api={code2}){held_note}"

def release_job(
    job_id: str,
    release_eligible_kinds: list | None,
    *,
    http,
    urn: str = "",
    dry_run: bool = False,
) -> tuple[str, bool]:
    """Release `job_id` to the queue. Returns (summary, bus_accepted).

    Thin wrapper over hive.cp.stuck_claim.release_job (the 06:07Z port-2
    semantics live there). The boolean is the AUTHORITY: main() skips the
    terminal PATCH only when the bus actually accepted the requeue. A rejected
    PATCH (e.g. 404: the job is gone or already terminal) must report False so
    the caller still terminates the job instead of leaving it in 'running'
    until its lease expires."""
    from hive.cp import stuck_claim

    return stuck_claim.release_job(
        job_id,
        release_eligible_kinds,
        http=http,
        urn=urn,
        dry_run=dry_run,
        releasable=RELEASABLE_KINDS,
        default=DEFAULT_RELEASE_KINDS,
    )

def action_release_to_queue(
    job_id: str,
    release_eligible_kinds: list | None,
    *,
    http,
    urn: str = "",
    dry_run: bool = False,
    release_fn=None,
) -> str:
    """Return the claimed job back to the regular queue so other workers
    (NOT doctor) can retry it. Implements the user's directive:
    'once doctor grabs a fail, it needs to move it into its queue until it
    releases it back into the regular queue'.

    CRITICAL: release MUST exclude 'doctor' from eligible_kinds, otherwise
    the doctor pool will re-claim the job and trigger a loop (caught by
    loop detection but burns LLM calls and human attention)."""
    if release_fn is None:
        release_fn = partial(release_job, http=http, urn=urn, dry_run=dry_run)
    return release_fn(job_id, release_eligible_kinds)[0]

def apply_release(
    job_id: str,
    is_explicit_triage: bool,
    base_kind: str,
    release_eligible_kinds: list | None,
    *,
    resubmit_fn,
    http,
    urn: str = "",
    dry_run: bool = False,
    release_fn=None,
) -> tuple[str, bool]:
    """Carry out a release_to_queue decision. Returns (summary, released).

    On a triage:<kind> wrapper, "release" means re-run the ORIGINAL failed
    job(s) of that kind; releasing the wrapper itself would leave the failed
    jobs untouched and park the wrapper in the queue. Only a job the doctor
    claimed directly is handed back to the regular queue.

    ``released`` is True ONLY when the job actually left the doctor's hands
    (the bus accepted the requeue). main() skips the terminal PATCH when it is
    True, so a failed release must report False or the job hangs in 'running'
    until its claim lease expires and the cycle repeats."""
    if release_fn is None:
        release_fn = partial(release_job, http=http, urn=urn, dry_run=dry_run)
    if is_explicit_triage:
        # The wrapper is answered by the triage result itself; the failed jobs
        # were requeued, so the wrapper is finished -- never "released".
        text = resubmit_fn(base_kind)
        return text, False
    return release_fn(job_id, release_eligible_kinds)

def remediate_dead_letter(
    job: dict,
    decision: str,
    reason: str,
    *,
    apply: bool | None = None,
    http,
    state=None,
    dry_run: bool = False,
    dlq_fn=None,
    approvals=None,
    broadcast_fn=None,
    retry_budget_fn=None,
    followup_fn=None,
    dlq_apply=None,
) -> str:
    """Carry out a DLQ decision. No-op (logs intent only) unless DLQ_APPLY=1.

    ``apply`` overrides the configured switch for one call (the item-4 sweep
    passes its own dry-run); ``None`` keeps the DLQ_APPLY behaviour exactly."""
    from hive.workers import doctor_gates
    state = STATE if state is None else state
    if dlq_fn is None:
        dlq_fn = dlq_protected
    if approvals is None:
        approvals = doctor_gates.ApprovalGate(state)
    if broadcast_fn is None:
        broadcast_fn = partial(broadcast_message, http=http, urn="")
    if retry_budget_fn is None:
        retry_budget_fn = retry_budget_exhausted
    if followup_fn is None:
        followup_fn = _no_followup
    if dlq_apply is None:
        dlq_apply = DLQ_APPLY
    if dlq_fn(job):
        return "REFUSED: protected lane"
    if not state.loaded_ok or not state.persist_ok:
        return "REFUSED: safety state unavailable" + state_cause(state)
    jid = job.get("id", "")
    if decision == "resubmit" and retry_budget_fn(job):
        # Second line of defence behind classify_dead_letter: whatever decided
        # "resubmit", a job with no retry budget is only tagged for review.
        decision, reason = "needs-review", f"retry-budget-exhausted ({retry_budget_note(job)})"
    use_apply = dlq_apply if apply is None else bool(apply)
    if not use_apply:
        return f"DLQ_DRY_RUN: would {decision} {jid[:12]} ({reason})"
    if decision == "resubmit":
        code, resp = http(
            "POST", "/v1/admin/jobs/requeue", {"job_ids": [jid], "reason": f"doctor-dlq-resubmit:{reason}"}
        )
        if code in (200, 201):
            return f"resubmitted {jid[:12]} via admin requeue"
        return f"resubmit FAILED {jid[:12]} code={code} resp={str(resp)[:160]}"
    if decision == "remove":
        # A DLQ remove is a hard delete too, so it waits for an operator like
        # every other destructive action. Scoped to THIS job id.
        blocked = approvals.require("dlq_remove", job_ids=[jid])
        if blocked:
            log.warning("dlq remove refused for %s: %s", jid[:12], blocked)
            return f"REFUSED: {blocked}"
        path, body = doctor_gates.purge_request("dlq_remove", [jid], f"doctor-dlq-remove:{reason}")
        code, resp = http("POST", path, body)
        if code == 404:
            return f"remove PENDING {jid[:12]}: {path} not on bus yet"
        if code not in (200, 201, 204):
            return f"remove FAILED {jid[:12]} code={code} resp={str(resp)[:160]}"
        # 2026-10-22: this reported `removed <id> via admin purge` for ANY 2xx,
        # including the case where the bus returned ok=[] and put the job in
        # `skipped_not_dead_letter` — i.e. nothing was deleted at all. The result
        # is now read from the route's own shape and says what happened.
        outcome = doctor_gates.purge_result("dlq_remove", resp, [jid])
        if outcome["removed"]:
            return f"removed {jid[:12]} via admin purge"
        if jid in outcome.get("not_found", []):
            return f"remove NO-OP {jid[:12]}: the bus has no such job"
        if jid in outcome.get("skipped", []):
            return f"remove REFUSED {jid[:12]}: not in dead-letter, nothing deleted"
        return f"remove UNCONFIRMED {jid[:12]}: {path} returned 2xx naming no deleted id resp={str(resp)[:120]}"
    code, resp = http(
        "POST",
        "/v1/admin/jobs/reclassify",
        {"job_ids": [jid], "status": "needs-review", "reason": f"doctor-dlq-needs-review:{reason}"},
    )
    if code in (200, 201, 204):
        try:
            followup_fn({**job, "status": "needs-review"})
        except Exception as exc:
            log.error("immediate DLQ review dispatch failed job=%s: %s", jid, exc)
            broadcast_fn(
                "doctor.sweep_error", {"sweep": "immediate-review", "job_id": jid, "error": str(exc)}
            )
        return f"re-tagged {jid[:12]} -> needs-review"
    if code == 404:
        return f"needs-review PENDING {jid[:12]}: /v1/admin/jobs/reclassify not on bus yet"
    return f"needs-review FAILED {jid[:12]} code={code} resp={str(resp)[:160]}"

def execute_sop_decision(
    job: dict,
    *,
    http,
    urn: str = "",
    state=None,
    dry_run: bool = False,
    dlq_fn=None,
    approvals=None,
    broadcast_fn=None,
    resubmit_fn=None,
    remove_fn=None,
    retry_budget_fn=None,
    cancel_fn=None,
    restart_fn=None,
    dispatch_fn=None,
    release_queue_fn=None,
) -> dict:
    """Interpret the versioned decision envelope; never ask a model to execute prose.

    Payload approval flags carry no authority. Destructive helpers require their
    own exact approval in the local store, including delegated fix tasks.
    """
    state = STATE if state is None else state
    if dlq_fn is None:
        dlq_fn = dlq_protected
    if approvals is None:
        from hive.workers import doctor_gates
        approvals = doctor_gates.ApprovalGate(state)
    if broadcast_fn is None:
        broadcast_fn = partial(broadcast_message, http=http, urn="")
    if retry_budget_fn is None:
        retry_budget_fn = retry_budget_exhausted
    if resubmit_fn is None:
        resubmit_fn = partial(
            action_resubmit_jobs, http=http, dry_run=dry_run, dlq_fn=dlq_fn,
            broadcast_fn=broadcast_fn, retry_budget_fn=retry_budget_fn,
        )
    if cancel_fn is None:
        cancel_fn = partial(
            action_cancel_jobs, http=http, dry_run=dry_run, dlq_fn=dlq_fn,
            approvals=approvals, broadcast_fn=broadcast_fn,
        )
    if restart_fn is None:
        restart_fn = partial(action_restart_service, state=state, dry_run=dry_run, approvals=approvals)
    if dispatch_fn is None:
        dispatch_fn = partial(
            action_dispatch_codex_fix, http=http, urn=urn, dry_run=dry_run, approvals=approvals
        )
    if release_queue_fn is None:
        release_queue_fn = partial(action_release_to_queue, http=http, urn=urn, dry_run=dry_run)
    if remove_fn is None:
        remove_fn = partial(
            remediate_dead_letter, http=http, state=state, dry_run=dry_run, dlq_fn=dlq_fn,
            approvals=approvals, broadcast_fn=broadcast_fn, retry_budget_fn=retry_budget_fn,
        )
    try:
        envelope = json.loads(job.get("description") or "")
        if not isinstance(envelope, dict) or envelope.get("version") != 1:
            raise ValueError("unsupported decision envelope")
        action = envelope["action"]
        original = envelope["job_id"]
        if not isinstance(action, dict) or not isinstance(original, str):
            raise ValueError("missing action or original job id")
        kind = action.get("action")
        if kind in {"release_to_queue", "dispatch_codex_fix"} and not original:
            raise ValueError("missing original job id")
        if kind == "resubmit_jobs":
            text = resubmit_fn(action["base_kind"], action["max"])
        elif kind == "cancel_jobs":
            text = cancel_fn(action["base_kind"], action["max"])
        elif kind == "restart_service":
            text = restart_fn(action["host"], action["service"])
        elif kind == "dispatch_codex_fix":
            text = dispatch_fn(action["task"], original)
        elif kind in {"release_to_queue", "dlq_remove"}:
            target = original if kind == "release_to_queue" else action["job_id"]
            from urllib.parse import quote

            code, current = http("GET", f"/v1/jobs/{quote(target, safe='')}")
            if code != 200 or not isinstance(current, dict) or dlq_fn(current):
                raise ValueError("original job unavailable or protected")
            if kind == "release_to_queue" and retry_budget_fn(current):
                text = f"needs-review {target[:12]}: no retry budget ({retry_budget_note(current)}), not released"
                log.warning("sop release refused: %s", text)
            elif kind == "release_to_queue":
                text = release_queue_fn(target, action["release_eligible_kinds"])
            else:
                text = remove_fn(current, "remove", "sop-decision")
        elif kind == "no_action":
            text = "no action"
        else:
            raise ValueError("unknown executor action")
        return {"exit_code": int(text.startswith("REFUSED")), "stdout": text, "action": action}
    except (ValueError, TypeError, KeyError) as error:
        return {"exit_code": 1, "stdout": f"REFUSED: invalid SOP decision ({error})"}

# ── the LLM/decision-invocation cluster (move piece 7c-ii-a, 2026-11-12) ──
# Moved verbatim from hive/workers/doctor.py; that module re-exports each
# name as a call-time wrapper so every existing caller and patch keeps
# working. The one seam is _chain(breakers_fn=...): route_breakers is a
# patch site, and the doctor wrapper forwards its own route_breakers.

DOCTOR_TRIAGE_MODEL = os.environ.get("DOCTOR_TRIAGE_MODEL", doctor_models.DEFAULT_TRIAGE_MODEL).strip().lower()


DOCTOR_REVIEW_MODEL = os.environ.get("DOCTOR_REVIEW_MODEL", doctor_models.DEFAULT_REVIEW_MODEL).strip().lower()


DOCTOR_FIX_MODEL = os.environ.get("DOCTOR_FIX_MODEL", doctor_models.DEFAULT_FIX_MODEL).strip().lower()


_PHASE_MODELS = {
    "triage": DOCTOR_TRIAGE_MODEL,
    "review": DOCTOR_REVIEW_MODEL,
    "fix": DOCTOR_FIX_MODEL,
}


DOCTOR_OPENWEIGHT_BASE_URL = os.environ.get("DOCTOR_OPENWEIGHT_BASE_URL", "").rstrip("/")


DOCTOR_OPENWEIGHT_MODEL = os.environ.get("DOCTOR_OPENWEIGHT_MODEL", "gpt-oss-20b")


DOCTOR_OPENWEIGHT_API_KEY = os.environ.get("DOCTOR_OPENWEIGHT_API_KEY", "")


DOCTOR_OPENWEIGHT_TIMEOUT = _env_int("DOCTOR_OPENWEIGHT_TIMEOUT", 120, minimum=1)


DOCTOR_FIX_DEFAULT_BASE_URL = ""


DOCTOR_TRIAGE_BASE_URL = os.environ.get("DOCTOR_TRIAGE_BASE_URL", DOCTOR_OPENWEIGHT_BASE_URL).rstrip("/")


DOCTOR_REVIEW_BASE_URL = os.environ.get("DOCTOR_REVIEW_BASE_URL", DOCTOR_OPENWEIGHT_BASE_URL).rstrip("/")


DOCTOR_FIX_BASE_URL = os.environ.get("DOCTOR_FIX_BASE_URL", DOCTOR_FIX_DEFAULT_BASE_URL).rstrip("/")


_PHASE_BASE_URLS = {
    "triage": DOCTOR_TRIAGE_BASE_URL,
    "review": DOCTOR_REVIEW_BASE_URL,
    "fix": DOCTOR_FIX_BASE_URL,
}


DOCTOR_FALLBACK_BASE_URLS: list[str] = [
    u.strip().rstrip("/")
    for u in os.environ.get(
        "DOCTOR_FALLBACK_BASE_URLS",
        "",
    ).split(",")
    if u.strip()
]


# Non-address default, so it needs no env: two model ids, in order, positional
# against DOCTOR_FALLBACK_BASE_URLS (which ships with no default rungs). When the
# base list has fewer entries than this list the extra ids are unused; when it
# has more, any base past the end of this list reuses the phase model (see
# ``_fallback_rungs``). The old third entry, gemma4-31b, is no longer in the
# default: no fleet host serves it.
DOCTOR_FALLBACK_MODELS: list[str] = [
    m.strip()
    for m in os.environ.get("DOCTOR_FALLBACK_MODELS", "gemma4-e2b,gemma4-e2b").split(",")
    if m.strip()
]


_FAILOVER_ELIGIBLE_REASONS = ("transport", "http_5xx", "empty")


_token_fix_attempts: dict[str, list[float]] = {}


MAX_TOKEN_FIX_PER_HOST = _env_int("MAX_TOKEN_FIX_PER_HOST", 3, minimum=0)


TOKEN_FIX_WINDOW_SEC = float(os.environ.get("TOKEN_FIX_WINDOW_SEC", "3600"))


DOCTOR_SYSTEM = """You diagnose Hive job failures. Return one JSON object with
"action_type" (release_to_queue, no_action, or escalate), "confidence" (0..1),
"reason" (diagnosis), "evidence_quote" (a verbatim substring of the supplied
failure evidence), "max_retries" (default 2, never above the configured
same-signature retry cap), and optional "release_eligible_kinds" drawn only
from zeroclaw, opencode, zoder, claude. Release requires confidence at least 0.7;
if no supplied line supports a transient diagnosis, do not release.
Do not call tools. Purges, restarts and fix tasks require deterministic decisions
and exact operator approvals; they are not model-selectable actions.
"""
DOCTOR_SYSTEM += "\nDiagnostic hosts: " + "|".join(doctor_gates.restart_target_names())


_CODEX_ALIASES = ("gateway", "codex", "openai", "gpt")

# The warn-once flag lives in a 1-cell so the doctor wrapper can lend its
# own (patchable) bool across the seam without a module-global dance.
_CODEX_ALIAS_WARNED = [False]


_codex_alias_warned = False


_CODE_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)


_JSON_RE = re.compile(r"\{[\s\S]*\}", re.MULTILINE)


_REPLAY_OK_STATUS = 200


_MODEL_CALL_LEDGER: doctor_rules.CallLedger | None = None


def all_fleet_hosts() -> dict[str, dict]:
    """``host -> {ip, os, auth, user}`` from the fleet inventory.

    The legacy ``ip`` key is kept because every caller and test reads it; it is
    the inventory's ``address``. Read per call rather than at import so a test (or
    an operator) that sets the inventory sees it take effect without a reload.
    """
    return {
        name: {"ip": entry["address"], "os": entry["os"], "auth": entry["auth"], "user": entry["user"]}
        for name, entry in fleet_inventory.load_inventory().items()
    }


def _phase_model(phase: str, *, phase_models=None, openweight_model=None) -> str:
    """The model id the operator configured for this phase.

    DOCTOR_<PHASE>_MODEL, falling back to the doctor-wide open-weight model for
    an unknown phase. A Codex/GPT alias can never be returned (Codex never runs
    unattended — operator rule 2026-10-10), and neither can an empty value."""
    phase_models = _PHASE_MODELS if phase_models is None else phase_models
    openweight_model = DOCTOR_OPENWEIGHT_MODEL if openweight_model is None else openweight_model
    alias = (phase_models.get(phase) or "").strip()
    if not alias or _is_codex_alias(alias):
        return openweight_model
    return alias


def _fallback_rungs(phase_base: str, phase_model: str | None = None, *, fallback_bases=None, fallback_models=None, openweight_model=None) -> list[tuple[str, str]]:
    """(base_url, model_id) rungs to try after the phase base.

    One rung per DOCTOR_FALLBACK_BASE_URLS entry, excluding the phase base
    itself. DOCTOR_FALLBACK_MODELS is the parallel model list; the two lists may
    differ in length in either direction:
      - more bases than models  -> the trailing bases reuse ``phase_model``
        (never an index into a shorter list),
      - more models than bases  -> the extra models are unused.
    Duplicate bases are collapsed. Nothing here can raise IndexError."""
    fallback_bases = DOCTOR_FALLBACK_BASE_URLS if fallback_bases is None else fallback_bases
    fallback_models = DOCTOR_FALLBACK_MODELS if fallback_models is None else fallback_models
    openweight_model = DOCTOR_OPENWEIGHT_MODEL if openweight_model is None else openweight_model
    default_model = (phase_model or "").strip() or openweight_model
    rungs: list[tuple[str, str]] = []
    seen = {phase_base.rstrip("/")}
    for idx, raw_base in enumerate(fallback_bases):
        base = (raw_base or "").strip().rstrip("/")
        if not base or base in seen:
            continue
        seen.add(base)
        model = (fallback_models[idx] or "").strip() if idx < len(fallback_models) else ""
        rungs.append((base, model or default_model))
    return rungs


def _classify_attempt_failure(reason: str) -> str:
    """Classify a failed invocation reason for failover eligibility."""
    text = (reason or "").lower()
    m = re.search(r"\bhttp (\d{3})\b", text)
    if m:
        return "http_5xx" if int(m.group(1)) >= 500 else "http_4xx"
    if "empty response" in text:
        return "empty"
    if "call failed at " in text or "call failed:" in text:
        return "transport"
    return "other"


def build_residue_prompt(row: dict, cls: doctor_rules.RowClass | None = None) -> str:
    """The SHORT prompt for the only model-classifiable part of triage.

    The old prompt asked for evidence quotes, retry scopes and release kinds; it
    now asks for one enum value and a short reason, and carries a bounded slice
    of the evidence instead of a transcript."""
    result = row.get("result")
    if not isinstance(result, str):
        result = json.dumps(result or {})
    return "\n".join(
        [
            "TRIAGE RESIDUE",
            f"job_id: {str(row.get('id') or '')[:12]}",
            f"kind: {row.get('kind') or ''}",
            f"failure_reason: {str(row.get('failure_reason') or '')[:500]}",
            f"result (truncated): {result[:2000]}",
            f"rule_out: {cls.rule_id if cls else 'none'}; decision classes: {' | '.join(doctor_rules.CLASSES)}",
        ]
    )


def _openweight_api_key() -> str:
    """Resolve the open-weight API key: env override, else the NGC LiteLLM
    proxy key from /etc/nclawzero/ngc-review-env (the default endpoint is the
    .4 NGC gateway). No deepseek fallback — review-only per operator 2026-06-07."""
    if DOCTOR_OPENWEIGHT_API_KEY:
        return DOCTOR_OPENWEIGHT_API_KEY
    for envfile in ("/etc/nclawzero/ngc-review-env", "/etc/nclawzero/agent-env"):
        try:
            with open(envfile) as fh:
                for line in fh:
                    m = re.match(r"\s*(?:export\s+)?NGC_LITELLM_PROXY_KEY=(.*)", line)
                    if m:
                        return m.group(1).strip().strip('"').strip("'")
        except OSError:
            continue
    return ""


def _invoke_openweight(
    prompt: str,
    model_alias: str,
    *,
    base_url: str | None = None,
    model: str | None = None,
    urlopen=None,
    structured: bool = False,
    api_key_fn=None,
) -> tuple[bool, str]:
    """Run a non-codex phase via an OpenAI-compatible chat endpoint.

    Defaults to the LOCAL brain (the local open-weight model, DOCTOR_OPENWEIGHT_MODEL) — pass
    ``base_url``/``model`` for a specific phase. Anthropic + Together remain
    FORBIDDEN per CLAUDE.md. Local endpoints accept a placeholder auth, so a
    missing key is only fatal when a base is explicitly remote.

    ``structured=True`` constrains the reply (operator 2026-10-31): the request
    carries ``response_format`` (honoured by every OpenAI-compatible rung) AND
    ``json_schema``/``grammar`` (what llama-server and vLLM compile into a
    grammar), so a small or overloaded model cannot answer outside the
    enumerated classes."""
    api_key_fn = _openweight_api_key if api_key_fn is None else api_key_fn
    base = (base_url or DOCTOR_OPENWEIGHT_BASE_URL).rstrip("/")
    model_id = model or DOCTOR_OPENWEIGHT_MODEL
    if not base:
        # No address in source, no default base: this phase is unconfigured. Say so
        # once and return a refusal the caller records, rather than POSTing to a
        # relative URL and reporting a transport error nobody can act on.
        fleet_inventory.warn_once(
            "doctor.base_url.disabled",
            "no model base URL is configured (DOCTOR_OPENWEIGHT_BASE_URL / "
            "DOCTOR_<PHASE>_BASE_URL): doctor model calls are disabled",
        )
        return False, f"model {model_id} disabled: no base URL configured (set DOCTOR_OPENWEIGHT_BASE_URL)"
    api_key = api_key_fn()
    body = {
        "model": model_id,
        "messages": [
            {"role": "system", "content": DOCTOR_SYSTEM},
            {"role": "user", "content": prompt},
        ],
        "temperature": 0.0,
        "stream": False,
    }
    if structured:
        body.update(doctor_rules.structured_request_fields())
    url = f"{base}/chat/completions"
    data = json.dumps(body).encode()
    headers = {"content-type": "application/json"}
    if api_key:
        headers["authorization"] = f"Bearer {api_key}"
    else:
        log.warning("no open-weight API key; calling %s unauthenticated (ok for local)", base)
    req = urllib.request.Request(url, data=data, method="POST", headers=headers)
    log.info("invoking model=%s at %s (alias=%s, prompt_chars=%d)", model_id, base, model_alias, len(prompt))
    opener = urlopen or urllib.request.urlopen
    try:
        with opener(req, timeout=DOCTOR_OPENWEIGHT_TIMEOUT) as r:
            resp = json.loads(r.read())
        text = (resp.get("choices") or [{}])[0].get("message", {}).get("content", "")
        if text and text.strip():
            return True, text.strip()
        return False, f"model {model_id} empty response: {str(resp)[:300]}"
    except urllib.error.HTTPError as e:
        return False, f"model {model_id} HTTP {e.code}: {e.read()[:300]!r}"
    except Exception as e:
        return False, f"model {model_id} call failed at {base}: {e}"


def _is_codex_alias(model_alias: str) -> bool:
    alias = (model_alias or "").strip().lower()
    return alias in _CODEX_ALIASES or alias.startswith("gpt-")


def _chain(*, breakers_fn=None, chain_from_env_fn=None):
    """The slot-aware chain for this call, or ``None`` for the legacy path.

    A thin seam so tests (and a future caller) can inject a chain without
    patching the module that defines it: ``chain_from_env`` reads
    DOCTOR_MODEL_CHAIN and returns None when unset, which is the default."""
    breakers_fn = breakers_fn or _default_breakers
    chain_from_env_fn = doctor_models.chain_from_env if chain_from_env_fn is None else chain_from_env_fn
    chain = chain_from_env_fn(
        # Count the doctor's own calls per rung; a rung at its cap is skipped,
        # not dialled (the "free slot found taken" evidence the alert reads).
        urlopen=_ledger_urlopen(),
        clock=_model_chain_clock,
        # The SAME durable per-route breakers the doctor-owned review uses: a
        # dead or credit-walled route is skipped by every call (operator
        # 2026-11-02: "if M3 ... times out or runs out of credit it needs a fallback").
        breakers=breakers_fn(),
        quota_reset=_rung_quota_reset,
    )
    return chain


def _rung_quota_reset(rung) -> float | None:
    """The known reset of a MiniMax Token Plan wall (other guards: None, the breaker's cool-down)."""
    if getattr(rung, "quota_guard", None) != "minimax":
        return None
    return route_breaker.minimax_reset_at(urllib.request.urlopen, rung.api_key(), base_url=rung.base_url)


def invoke_doctor_agent(prompt: str, phase: str = "triage", *, chain_fn=None, chain_from_env_fn=None, openweight_fn=None, phase_model_fn=None, rungs_fn=None, record_call_fn=None, reply_ok_fn=None, classify_failure_fn=None, phase_models=None, phase_bases=None, triage_model=None, openweight_base=None, openweight_model=None, openweight_timeout=None, system=None, alias_warned=None) -> tuple[bool, str]:
    """Run the doctor LLM for a given PHASE using its configured model.

    Phase model/base come from DOCTOR_<PHASE>_MODEL / DOCTOR_<PHASE>_BASE_URL
    (see _PHASE_MODELS / _PHASE_BASE_URLS) and default to a LOCAL llama-server.

    Failover (2026-10-17): the phase base is tried first, then every
    DOCTOR_FALLBACK_BASE_URLS rung that differs from it, each with its parallel
    DOCTOR_FALLBACK_MODELS id. Only transport errors, HTTP 5xx and an empty
    completion move to the next rung — a 4xx is surfaced immediately. The
    endpoint that answered is logged (and named in the returned text on
    failover).

    Codex/GPT aliases are a CONFIG ERROR (operator rule 2026-10-10: Codex never
    runs unattended). They log once and use the open-weight chain; the local
    gateway is never called automatically. Remote/paid providers are never a
    fallback rung — every rung is an on-prem llama-server."""
    chain_fn = chain_fn or (lambda: _chain(chain_from_env_fn=chain_from_env_fn))
    openweight_fn = _invoke_openweight if openweight_fn is None else openweight_fn
    phase_model_fn = _phase_model if phase_model_fn is None else phase_model_fn
    rungs_fn = _fallback_rungs if rungs_fn is None else rungs_fn
    record_call_fn = _record_model_call if record_call_fn is None else record_call_fn
    reply_ok_fn = _reply_satisfies_schema if reply_ok_fn is None else reply_ok_fn
    classify_failure_fn = _classify_attempt_failure if classify_failure_fn is None else classify_failure_fn
    phase_models = _PHASE_MODELS if phase_models is None else phase_models
    phase_bases = _PHASE_BASE_URLS if phase_bases is None else phase_bases
    triage_model = DOCTOR_TRIAGE_MODEL if triage_model is None else triage_model
    openweight_base = DOCTOR_OPENWEIGHT_BASE_URL if openweight_base is None else openweight_base
    openweight_model = DOCTOR_OPENWEIGHT_MODEL if openweight_model is None else openweight_model
    openweight_timeout = DOCTOR_OPENWEIGHT_TIMEOUT if openweight_timeout is None else openweight_timeout
    system = DOCTOR_SYSTEM if system is None else system
    alias_warned = _CODEX_ALIAS_WARNED if alias_warned is None else alias_warned
    # Slot-aware model chain (operator 2026-10-31): a DOCTOR_MODEL_CHAIN file
    # opts in. Unset means `chain_from_env` returns None and the legacy
    # single-base-per-phase chain below runs exactly as before.
    # `is not None` is load-bearing: tests patch chain_from_env with a falsy
    # sentinel to assert the legacy path consults no chain at all.
    model_chain = chain_fn()
    if model_chain is not None:
        # A structured reply that does not parse is a failure of THAT rung, and
        # the next rung must be tried (operator 2026-10-31: "reject and retry on
        # the next rung when it does not parse"). The chain already walks its
        # rungs inside one call; this loop covers a chain that returns a
        # rejection, and it is bounded so a broken chain cannot spin.
        max_rounds = int(getattr(doctor_models, "DEFAULT_MAX_ATTEMPTS", 5))
        tried: list[str] = []
        last = ""
        for _round in range(max(1, int(max_rounds))):
            outcome = model_chain.call(
                phase,
                system=system,
                prompt=prompt,
                structured=phase != "fix",
                timeout=openweight_timeout,
            )
            tried.extend(outcome.attempts)
            if outcome.ok:
                log.info(
                    "doctor phase=%s answered by chain rung=%s attempts=%s",
                    phase,
                    outcome.rung,
                    outcome.attempts,
                )
                return True, outcome.text
            last = outcome.text
            if not str(outcome.text).startswith("unusable reply"):
                break
        return False, f"model chain failed for phase {phase}; tried {tried}: {last}"

    model_alias = phase_models.get(phase, triage_model)
    if _is_codex_alias(model_alias):
        if not alias_warned[0]:
            alias_warned[0] = True
            log.error(
                "CONFIG ERROR: DOCTOR_%s_MODEL=%r is a Codex/GPT alias, which never "
                "runs unattended (operator rule 2026-10-10); using the open-weight "
                "chain instead",
                phase.upper(),
                model_alias,
            )
        model_alias = openweight_model

    phase_model = phase_model_fn(phase)
    phase_base = phase_bases.get(phase, openweight_base).rstrip("/")

    # Try the phase base first, then the local failover rungs.
    chain: list[tuple[str, str]] = [(phase_base, phase_model)]
    chain.extend(rungs_fn(phase_base, phase_model))

    last_base, last_reason = phase_base, ""
    for idx, (base, model) in enumerate(chain):
        # Pass the model ONLY as the keyword: _invoke_openweight's second
        # positional parameter is the alias label, not the model id.
        # Constrained output (operator 2026-10-31): a triage/review reply must
        # parse into the enumerated classes, so every rung inherits the schema.
        structured = phase != "fix"
        started = time.monotonic()
        ok, text = openweight_fn(prompt, model_alias, base_url=base, model=model, structured=structured)
        latency_ms = (time.monotonic() - started) * 1000.0
        # A reply that arrived but does not parse into the classes is a failure
        # of THIS rung; the next rung is tried in the same call.
        parsed_ok = True
        if ok and text.strip() and structured:
            parsed_ok = reply_ok_fn(text)
        record_call_fn(
            rung=model or model_alias or base,
            phase=phase,
            latency_ms=latency_ms,
            outcome=("ok" if ok and parsed_ok else "unusable" if ok else classify_failure_fn(text)),
            skipped_because=None if ok else str(text)[:200],
        )
        if ok and text.strip() and parsed_ok:
            if idx == 0:
                log.info("doctor phase=%s answered by %s model=%s", phase, base, model)
            else:
                log.warning(
                    "doctor phase=%s FAILOVER: %s (model=%s) answered after %s failed (%s)",
                    phase,
                    base,
                    model,
                    last_base,
                    str(last_reason)[:160],
                )
                text = (
                    f"[doctor failover: {base} model={model} after {last_base} "
                    f"failed: {str(last_reason)[:160]}]\n{text}"
                )
            return True, text

        last_base, last_reason = base, text
        kind = classify_failure_fn(text)
        if kind not in _FAILOVER_ELIGIBLE_REASONS:
            log.warning(
                "doctor phase=%s endpoint %s failed non-retryably (%s): %s",
                phase,
                base,
                kind,
                str(text)[:200],
            )
            break
        log.warning(
            "doctor phase=%s endpoint %s failed (%s) — trying next local endpoint",
            phase,
            base,
            kind,
        )

    return False, (f"model ({model_alias}) failed on every local endpoint; last {last_base}: {last_reason}")


def parse_doctor_response(text: str) -> dict | None:
    """Extract the JSON action object from the LLM output. Tolerates markdown
    code fences and prose wrappers."""
    if not text:
        return None
    # First try: whole text is JSON (response_format=json_object case)
    try:
        obj = json.loads(text.strip())
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    # Second: strip markdown fences
    for cand in _CODE_FENCE_RE.findall(text):
        try:
            obj = json.loads(cand.strip())
            if isinstance(obj, dict):
                return obj
        except Exception:
            continue
    # Third: largest braced span, prefer those with action_type
    candidates = _JSON_RE.findall(text)
    best = None
    for cand in candidates:
        try:
            obj = json.loads(cand)
            if not isinstance(obj, dict):
                continue
            if "action_type" in obj:
                return obj
            best = best or obj
        except Exception:
            continue
    return best


def _reply_satisfies_schema(text: str) -> bool:
    """Is this legacy reply usable, or must the next rung be tried?

    The legacy chain predates the constraint and its bytes/behaviour must not
    change when ``DOCTOR_MODEL_CHAIN`` is unset: prose is still returned to the
    caller, exactly as before. Only a MALFORMED framed reply -- an action
    object that was started and did not close or did not parse -- is a failure
    of this rung, so a truncated/garbled answer rolls to the next rung instead
    of being handed to the residue validator as if it were a diagnosis.

    The chain path is the strict one: it passes ``structured=True`` and judges
    replies with ``doctor_models._acceptable`` against ``doctor_rules.CLASSES``.
    """
    stripped = (text or "").strip()
    if not stripped:
        return False
    if "{" not in stripped and "`" not in stripped:
        return True  # plain prose: legacy-legal, and the caller escalates on it
    return parse_doctor_response(stripped) is not None


def _model_chain_clock() -> float:
    """The chain's clock, patched by tests; the ledger stamps with it too."""
    return time.time()


def _ledger_urlopen(*, record_fn=None):
    """Wrap urlopen so every probe that finds a rung BUSY is evidence.

    The chain probes a rung before choosing it; a second probe on a rung whose
    cached reading (a few seconds old) said "busy" is the doctor finding the
    free slot TAKEN (the chain's re-probe). Recording that here is the only
    place it is observable without a slot-level contract.
    """
    record_fn = _record_model_call if record_fn is None else record_fn
    real = urllib.request.urlopen

    # The wrapper must be transparent: it forwards every positional argument
    # and keeps urlopen's own timeout default, so a caller that leaves the
    # timeout out does not silently get a 0 s one (and a positional argument
    # does not become a TypeError).
    def opener(request, *args, **kwargs):
        busy = False
        try:
            with real(request, *args, **kwargs) as response:
                body = response.read(1 << 20)
                status = getattr(response, "status", _REPLAY_OK_STATUS)
        except Exception:
            # A probe that cannot be read is not proof of capacity; it is not
            # evidence of a taken slot either.
            raise
        try:
            text = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
            if "/slots" in getattr(request, "full_url", ""):
                data = json.loads(text)
                slots = data.get("slots") if isinstance(data, dict) else data
                busy = _slots_report_full(slots)
        except (ValueError, AttributeError):
            busy = False
        if busy:
            record_fn(
                rung="slot-probe",
                phase="probe",
                latency_ms=0.0,
                outcome="busy",
                skipped_because="free slot found taken",
                slot_taken=True,
            )

        class _Replay(io.BytesIO):
            pass

        replay = _Replay(body)
        replay.status = status
        return replay

    return opener


def _slots_report_full(slots: Any) -> bool:
    """Is this llama-server ``/slots`` body every-slot-busy?

    An EMPTY list is UNKNOWN, not busy: llama-server reports every configured
    slot, so a body with no slots measures nothing (the server may be between
    a restart and its allocation) -- and ``all()`` over nothing is vacuously
    true, which turned "nothing to read" into "the free slot was taken". Only
    a non-empty list of processing slots is evidence. The chain's
    ``_llama_busy`` reads the same body the same way (0 busy, hence free).
    """
    if not isinstance(slots, list) or not slots:
        return False
    return all(isinstance(slot, dict) and slot.get("is_processing") for slot in slots)


def _model_call_ledger() -> doctor_rules.CallLedger:
    """The process-wide ledger (one JSONL file, like the safety state)."""
    global _MODEL_CALL_LEDGER
    if _MODEL_CALL_LEDGER is None:
        _MODEL_CALL_LEDGER = doctor_rules.CallLedger(clock=_model_chain_clock)
    return _MODEL_CALL_LEDGER


def _record_model_call(ledger_fn=None, **entry) -> dict:
    """One ledger line per rung; returns the counter (and the ONCE-alert flag).

    The alert is NOT broadcast from here: a model call must never issue a
    second network request (an outage is exactly when it fires). The caller --
    the doctor heartbeat, where a broadcast is expected -- reads
    ``alert`` and emits ``doctor.light_model_needed``.

    ``doctor.light_model_needed`` is emitted when more than 30 doctor model
    calls happen in an hour, or the doctor's free slot is found taken more than
    3 times in an hour (operator rule 2026-10-31) -- that is the evidence the
    restoration rule reads before a dedicated light model is put back."""
    ledger_fn = _model_call_ledger if ledger_fn is None else ledger_fn
    try:
        summary = ledger_fn().record(**entry)
    except Exception as exc:  # noqa: BLE001 -- telemetry never fails a triage
        log.warning("doctor model-call ledger unavailable: %s", exc)
        return {}
    if summary.get("alert"):
        log.warning(
            "doctor %s reason=%s calls=%s slot_taken=%s",
            doctor_rules.ALERT_TOPIC,
            summary.get("alert_reason"),
            summary.get("calls_last_hour"),
            summary.get("slot_taken_last_hour"),
        )
    return summary


def _note_doctor_model_call(phase: str, outcome: str, latency_ms: float = 0.0, rung: str = "", *, record_fn=None) -> dict:
    """Thin, patchable seam for call sites outside ``invoke_doctor_agent``."""
    record_fn = _record_model_call if record_fn is None else record_fn
    return record_fn(rung=rung, phase=phase, latency_ms=latency_ms, outcome=outcome)


def doctor_model_call_counter(*, ledger_fn=None) -> dict:
    """The counter the doctor status and the weekend triage line expose."""
    try:
        return (ledger_fn or _model_call_ledger)().counter()
    except Exception:  # noqa: BLE001 -- a status read never raises
        return doctor_rules.model_call_counter([], now=time.time())


def _extract_host_from_job(job: dict, failed_jobs: list[dict]) -> str:
    """Extract offending hostname from URN patterns in claimed_by or kind fields.
    URN format: urn:agent:<kind>:<host>:<session_id>"""
    # Check the triage job itself
    for field in ("claimed_by", "submitter_urn"):
        val = job.get(field) or ""
        m = re.search(r"urn:agent:\w+:(\w+)", val)
        if m:
            return m.group(1).lower()
    # Check recent failed jobs
    for fj in failed_jobs[:10]:
        for field in ("claimed_by", "submitter_urn"):
            val = fj.get(field) or ""
            m = re.search(r"urn:agent:\w+:(\w+)", val)
            if m:
                return m.group(1).lower()
    # Try extracting from kind (e.g. "zeroclaw[ULTRA]")
    kind = job.get("kind") or ""
    m = re.search(r"\[(\w+)\]", kind)
    if m:
        return m.group(1).lower()
    return ""


def _check_token_fix_rate_limit(host: str) -> bool:
    """True if we're under the rate limit for this host. False = blocked."""
    now = time.time()
    attempts = _token_fix_attempts.setdefault(host.lower(), [])
    attempts[:] = [t for t in attempts if (now - t) <= TOKEN_FIX_WINDOW_SEC]
    return len(attempts) < MAX_TOKEN_FIX_PER_HOST


def _record_token_fix_attempt(host: str):
    now = time.time()
    _token_fix_attempts.setdefault(host.lower(), []).append(now)


# Redacts $PASSWORD in each line of SSH stdout/stderr. bash's ${var//pat/rep}
# substitution is undefined when the pattern contains a newline, so when that
# happens we print the line UNCHANGED -- never suppressing diagnostics.
_SSH_REDACT_OUTPUT = r"""redact_ssh_output() {
  local line
  while IFS= read -r line || [[ -n "$line" ]]; do
    if [[ -n "$PASSWORD" && "$PASSWORD" != *$'\n'* ]]; then
      printf '%s\n' "${line//"$PASSWORD"/[REDACTED]}"
    else
      printf '%s\n' "$line"
    fi
  done
}"""


def _build_token_fix_codex_task(offending_host: str) -> str:
    """Build an imperative codex task to fix gateway token mismatch on a host.
    Includes OS detection, auth method selection, and health-check verification."""
    host_info = all_fleet_hosts().get(offending_host.lower(), {})
    ip = host_info.get("ip", offending_host)
    os_type = host_info.get("os", "linux")
    auth = host_info.get("auth", "passwordless")
    user = host_info.get("user", "jasonperlow")
    host_upper = offending_host.upper()

    # Build SSH command prefix based on auth method. Every branch is an
    # explicit ``bash -c`` invocation: the redaction helpers and process
    # substitution are bash-specific, so the block must not run under sh/dash
    # whether or not a password is set.
    if auth == "sshpass":
        password_var = f"{offending_host.upper()}_SSH_PASSWORD"
        # Build the bash script as a separate string to avoid quoting issues
        # with embedded single quotes and f-string braces.
        script = (
            f"set +x\n"
            f"{_SSH_REDACT_OUTPUT}\n"
            f'PASSWORD="${{{password_var}:-${{DOCTOR_SSH_PASSWORD:-}}}}"\n'
            f'if [ -n "$PASSWORD" ]; then\n'
            f'  exec 3>&1\n'
            f'  exec > >(redact_ssh_output >&3)\n'
            f'  stdout_redactor=$!\n'
            f'  SSHPASS="$PASSWORD" sshpass -e ssh -o PubkeyAuthentication=no '
            f'-o StrictHostKeyChecking=no -o ConnectTimeout=10 {user}@{ip} '
            f'2> >(redact_ssh_output >&2)\n'
            f'ssh_status=$?\n'
            f'stderr_redactor=$!\n'
            f'exec 1>&3 3>&-\n'
            f'wait "$stdout_redactor" "$stderr_redactor"\n'
            f'exit "$ssh_status"\n'
            f'else\n'
            f'  ssh -o StrictHostKeyChecking=no -o ConnectTimeout=10 {user}@{ip}\n'
            f'fi\n'
        )
        ssh_prefix = f"bash -c {shlex.quote(script)}"
    else:
        ssh_prefix = f"bash -c {shlex.quote(f'ssh -o StrictHostKeyChecking=no -o ConnectTimeout=10 {user}@{ip}')}"

    # Build restart commands based on OS
    if os_type == "macos":
        restart_gateway = (
            f"launchctl bootout gui/$(id -u {user}) "
            f"~/Library/LaunchAgents/com.zeroclaw.gateway.plist 2>/dev/null || true; "
            f"sleep 1; "
            f"launchctl bootstrap gui/$(id -u {user}) "
            f"~/Library/LaunchAgents/com.zeroclaw.gateway.plist"
        )
        restart_worker = (
            "pkill -f zeroclaw-wss-worker 2>/dev/null || true; sleep 1; nohup ~/zeroclaw-wss-worker &>/dev/null &"
        )
        restart_cmd = f"{restart_gateway}; {restart_worker}"
    else:
        restart_cmd = "sudo systemctl restart zeroclaw-gateway; for i in 1 2 3 4; do sudo systemctl restart zeroclaw-wss-worker@$i; done"

    return f"""FLEET INFRA FIX: Gateway token mismatch on {offending_host} ({ip}, {os_type} via {auth})

DIAGNOSIS: Worker on {offending_host} is failing with 'no token for host' / 'pair gateway first via POST /pair'.
The gateway-tokens.json 127.0.0.1 entry has drifted from the gateway's paired_tokens in config.toml.

FLEET LAN TOKEN: taken from $FLEET_LAN_TOKEN on the executing host.
This job description is persisted in the jobs table and the event log, so the
token value is deliberately NOT written here -- export it in the shell that
runs the steps below:  export FLEET_LAN_TOKEN=<value from ~/.api_keys_master.json>

FIX STEPS — execute in order via SSH to {offending_host} ({ip}):

STEP 1 — SSH to host (run the block in Bash):
  {ssh_prefix}

STEP 2 — Fix gateway-tokens.json (MUST have both 127.0.0.1 AND hostname entries):
  cat > /tmp/gateway-tokens-fix.json << 'TOKENS_EOF'
{{
  "127.0.0.1": "'"$FLEET_LAN_TOKEN"'",
  "{host_upper}": "'"$FLEET_LAN_TOKEN"'"
}}
TOKENS_EOF
  # Merge with existing entries (preserve other host tokens already in file)
  python3 -c "
import json, sys
with open('/tmp/gateway-tokens-fix.json') as f:
    new = json.load(f)
try:
    with open(os.path.expanduser('~/.zeroclaw/gateway-tokens.json')) as f:
        old = json.load(f)
except Exception:
    old = {{}}
old.update(new)
with open(os.path.expanduser('~/.zeroclaw/gateway-tokens.json'), 'w') as f:
    json.dump(old, f, indent=2)
print('gateway-tokens.json updated')
"
  # Verify: cat ~/.zeroclaw/gateway-tokens.json

STEP 3 — Fix config.toml [gateway] paired_tokens:
  python3 -c "
import sys, os
path = os.path.expanduser('~/.zeroclaw/config.toml')
with open(path) as f:
    content = f.read()
# Ensure [gateway] section exists with paired_tokens
if '[gateway]' not in content:
    content += '\\n[gateway]\\npaired_tokens = [\\'' + os.environ['FLEET_LAN_TOKEN'] + '\\']\\n'
elif 'paired_tokens' not in content.split('[gateway]')[1].split('[')[0] if '[gateway]' in content else '':
    content = content.replace('[gateway]', '[gateway]\\npaired_tokens = [\\'' + os.environ['FLEET_LAN_TOKEN'] + '\\']')
else:
    import re
    content = re.sub(
        r'paired_tokens\\s*=\\s*\\[.*?\\]',
        'paired_tokens = [\\'' + os.environ['FLEET_LAN_TOKEN'] + '\\']',
        content
    )
with open(path, 'w') as f:
    f.write(content)
print('config.toml updated')
"

STEP 4 — Restart services:
  {restart_cmd}

STEP 5 — Verify health (CRITICAL — must return paired:true):
  for attempt in 1 2 3 4 5; do
    result=$(curl -s -m 5 http://127.0.0.1:42617/health 2>/dev/null)
    if echo "$result" | grep -q '"paired":true'; then
      echo "HEALTH CHECK PASSED: $result"
      break
    fi
    echo "attempt $attempt: paired not yet true, waiting..."
    sleep 2
  done
  if ! echo "$result" | grep -q '"paired":true'; then
    echo "CRITICAL: health check FAILED after fix — escalate to human"
    exit 1
  fi

CONSTRAINTS (READ CAREFULLY):
- DO NOT touch ~/.codex/auth.json or ~/.api_keys_master.json under ANY circumstance.
- For password-auth hosts, use sshpass -e with SSHPASS set only for that command.
- Mac hosts (ULTRA, STUDIO) use launchctl + nohup, NOT systemctl.
- Linux hosts use systemctl.
- If ANY step fails, report the exit status and sanitized diagnostics, then escalate."""


# ─── piece 7c-ii-b (2026-11-13): the triage cascade + the decision callers,
# seam-substituted. Defaults are the core's own pieces; the doctor's wrappers
# forward its module globals at call time so every ``doctor.*`` patch survives
# (pins: tests/test_doctor_core_triage_exit_20261113.py).

# env-derived config (constructed here too; the doctor keeps its own computed
# copies -- fix2 lesson: reload-observable -- and forwards them at call time)
DOCTOR_V2_MODE = os.environ.get("DOCTOR_V2_MODE", "shadow").strip().lower()
if DOCTOR_V2_MODE not in {"shadow", "enforce"}:
    # Only "enforce" enforces; anything else (a typo like "enforced") runs shadow.
    logging.getLogger("doctor").warning(
        "DOCTOR_V2_MODE=%r is not 'shadow' or 'enforce'; running v2 in shadow mode", DOCTOR_V2_MODE
    )
DOCTOR_V2_RULES_PATH = os.environ.get(
    "DOCTOR_V2_RULES_PATH",
    os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "docs", "doctor_v2_rules.toml"),
)
try:
    DOCTOR_V2_RULES = doctor_v2.load_rules(DOCTOR_V2_RULES_PATH)
except (OSError, RuntimeError, ValueError) as _rules_error:
    # v2 is then off (shadow and enforce alike) and the LLM path decides; say so,
    # or DOCTOR_V2_MODE=enforce with a bad rules path looks like it is enforcing.
    logging.getLogger("doctor").warning(
        "doctor v2 rules not loaded from %s (%s); v2 decisions are disabled", DOCTOR_V2_RULES_PATH, _rules_error
    )
    DOCTOR_V2_RULES = []
FLEET_LAN_TOKEN = os.environ.get("FLEET_LAN_TOKEN", "")

# static consts (moved completely; the doctor keeps thin aliases)
DOCTOR_CLAIM_KIND_PREFIXES = ("triage:", "doctor:")
_UNSCHEDULABLE_RE = re.compile(
    r"Remote branch \S+ not found|couldn't find remote ref"
    r"|unknown repo|could not resolve repo",
    re.IGNORECASE,
)
_RESUBMIT_BODY_EXCLUDES = (
    "id",
    "status",
    "result",
    "created_at",
    "ended_at",
    "worker_error",
    "last_decline_reason",
)
KNOWN_FAILURE_SIGNATURES: list[tuple[re.Pattern, str]] = [
    (re.compile(r"no token for host", re.IGNORECASE), "token_mismatch"),
    (re.compile(r"pair gateway first via POST /pair", re.IGNORECASE), "token_mismatch"),
    (re.compile(r"gateway.*unauthorized.*token", re.IGNORECASE), "token_mismatch"),
]


def _max_same_signature_resubmits() -> int:
    return doctor_v2.max_same_signature_resubmits()


def _signature_resubmits(base_kind: str, signature: str, *, state=None) -> list[float]:
    """Every recorded resubmission of this signature inside the retry window (doctor_core)."""
    state = STATE if state is None else state
    return signature_resubmits(base_kind, signature, state=state)


def _record_signature_resubmit(base_kind: str, signature: str, *, state=None) -> None:
    """Persist one successful resubmission against its failure signature (doctor_core)."""
    state = STATE if state is None else state
    record_signature_resubmit(base_kind, signature, state=state)


def _repo_catalog_filter():
    """Loader for hive.bus.domain.jobs.repo_in_catalog (patchable in tests).

    The doctor is otherwise stdlib-only, so the hive import is deferred: the
    signature phase only pays for it when a failed result mentions
    no_repo_mapping. An unimportable catalog falls back to repo_in_catalog's
    own fail-open behaviour (unknown repo -> might be present -> retry)."""
    try:
        from hive.bus.domain.jobs import repo_in_catalog
    except Exception:  # noqa: BLE001 - catalog unavailable: never kill the job
        return lambda repo: True
    return repo_in_catalog


def _is_unschedulable(failed: list[dict], *, catalog_fn=None) -> str | None:
    """The unschedulable reason in `failed`, or None.

    no_repo_mapping is counted ONLY when the job's repo is genuinely absent
    from the bus catalog. A catalog-present repo means a STALE WORKER: the job
    must be requeued/routed, never escalated (hive.bus.domain.jobs:135-157)."""
    catalog_fn = catalog_fn or repo_in_catalog
    for fj in failed[:8]:
        result = fj.get("result") or ""
        if isinstance(result, dict):
            try:
                result = json.dumps(result)
            except Exception:
                result = str(result)
        text = str(result)[:3000]
        match = _UNSCHEDULABLE_RE.search(text)
        if match:
            return match.group(0)
        if re.search(r"no_repo_mapping", text, re.IGNORECASE) and not catalog_fn(fj.get("repo")):
            return "no_repo_mapping"
    return None


def _classify_triage_state(row: dict, base_kind: str = "", *, invoke_fn=None, note_call_fn=None) -> dict:
    """The deterministic classification of one triage row (operator 2026-10-31).

    Called from ``process_triage_job`` at the ONE point a model used to be
    dialled. ``doctor_rules.classify_row`` answers from the row's shape; the
    only residue it cannot name (``ambiguous``) is asked of a model with a
    CONSTRAINED reply, and a model that cannot produce one is escalated rather
    than obeyed. Either way the return value is one of ``CLASSES``."""
    invoke_fn = invoke_fn or invoke_doctor_agent
    note_call_fn = note_call_fn or _note_doctor_model_call
    cls = doctor_rules.classify_row(row)
    if cls is not None and not cls.ambiguous:
        log.info("doctor row=%s classified rule=%s action=%s", str(row.get("id", ""))[:12], cls.rule_id, cls.action)
        return doctor_rules.as_action(cls)
    if cls is None:
        # A never-act class is owned by another caller; do not invent a
        # second decision for it.
        return doctor_rules.as_action(None)

    # The residue: evidence no rule names. ONE constrained call, and the next
    # rung when the reply does not parse (the chain and the legacy loop both
    # retry); a final non-answer escalates, it never releases.
    prompt = build_residue_prompt(row, cls)
    started = time.monotonic()
    ok, text = invoke_fn(prompt, phase="triage")
    latency_ms = (time.monotonic() - started) * 1000.0
    if not ok:
        note_call_fn("triage", "unavailable", latency_ms)
        return {
            "action_type": "escalate",
            "confidence": 1.0,
            "reason": "residue model unavailable; escalated",
            "rule_id": "residue:model_unavailable",
            "needs_review": True,
            "model_attempted": True,
            "raw": text,
        }
    # ``parse_constrained`` takes the REPLY TEXT (it is the same parser the
    # schema tests exercise), so the constraint is judged on what the model
    # actually sent -- not on a re-serialisation of it.
    parsed_ok, decision = doctor_rules.parse_constrained(text)
    note_call_fn("triage", "ok" if parsed_ok else "unusable", latency_ms)
    if not parsed_ok:
        return {
            "action_type": "escalate",
            "confidence": 1.0,
            "reason": f"residue model reply rejected ({decision.get('error')}); escalated",
            "rule_id": "residue:rejected",
            "needs_review": True,
            "model_attempted": True,
            "raw": text,
        }
    # Keep the model's own evidence quote: the residual validator below checks
    # it verbatim against the row, and the schema deliberately drops it.
    raw_reply = parse_doctor_response(text) or {}
    quote = raw_reply.get("evidence_quote") or raw_reply.get("quote")
    if quote:
        decision["evidence_quote"] = str(quote)
    decision["rule_id"] = f"residue:model:{decision['action_type']}"
    decision["needs_review"] = decision["action_type"] == "escalate"
    return decision


def _unknown_signature_decision(job: dict, reason: str, *, state=None, release_fn=None) -> dict | None:
    """The deterministic unknown-signature decision, or None when there is no
    failure to classify.

    Called from `process_triage_job` at exactly one point — where the doctor
    classifies a failure it does not know, i.e. after the v2 rules and the
    known-signature map both miss. The decision comes from
    `remediation.unknown_policy`, which classifies what no
    `remediation_manifest.SIGNATURE_HANDLERS` row claims, and every durable
    counter it keeps lives in STATE (the signature table, the per-signature+job
    retry counter), never in a module dict — a pod restart must not reset them.

    Branches:
      a. delivered — commits already on origin: no requeue, no release; the
         triage job is finished and its result says so;
      b. retried — one requeue via the normal release path (doctor excluded,
         so another eligible host claims it), tagged ``unknown_signature``;
      c. needs-review — parked for a human, signature and raw reason recorded.

    The never-act classes (host_declines_kind / released_by_host /
    protection_violation) are claimed by manifest rows, so this function
    returns None for them: they stay report-only and are never requeued.
    """
    state = state or STATE
    release_fn = release_fn or apply_release
    if not (reason or "").strip():
        return None
    signature = remediation.failure_signature(reason)
    row = remediation.handler_for_signature(signature)
    if row is not None:
        # A manifest row claims this shape: the known handler owns it, and the
        # unknown policy — and this function — stay out of its way.
        return None

    decision = remediation.unknown_policy(
        state,
        job,
        reason,
        commits_reachable_from_origin=False,  # the doctor never proves delivery on its own
    )
    signature = decision["signature"]

    if decision["action"] == "retried":
        # One retry on a different eligible host: the normal release path keeps
        # 'doctor' out of eligible_kinds, so the requeued work lands on a
        # different worker. The signature is tagged on the job result.
        text, released = release_fn(
            job["id"], job.get("kind", "").startswith("triage:"), strip_kind_tag(job.get("kind") or ""), None
        )
        if not released:
            log.warning("unknown_signature %s: release rejected; retry not queued", signature)
        return {
            "action_type": "release_to_queue",
            "confidence": 0.9,
            "reason": decision["result"]["status_note"],
            "signature": signature,
            "unknown_signature": signature,
            "unknown_signature_retry": True,
            "released_to_queue": released,
            "release_text": text,
        }

    # delivered and needs-review both terminate the triage job with the
    # policy's result; needs-review additionally parks it for a human.
    if decision["action"] == "delivered":
        return {
            "action_type": "no_action",
            "confidence": 1.0,
            "reason": decision["result"]["status_note"],
            "signature": signature,
            "unknown_signature": signature,
            "result": dict(decision["result"]),
        }
    return {
        "action_type": "escalate",
        "confidence": 1.0,
        "reason": decision["result"]["status_note"],
        "signature": signature,
        "unknown_signature": signature,
        "needs_review": True,
        "needs_operator": True,
        "result": dict(decision["result"]),
    }


def _match_known_signature(job: dict, base_kind: str, failed: list[dict], *, urn=None, unsched_fn=None) -> dict | None:
    """Check if the triage job or its associated failures match a known,
    auto-fixable signature. Returns an action dict (bypassing the LLM)
    or None if no signature matches.

    Current signatures:
      - token_mismatch: 'no token for host' / 'pair gateway first via POST /pair'
    """
    urn = "" if urn is None else urn
    unsched_fn = unsched_fn or _is_unschedulable
    # Build searchable text from job description + failed-job results.
    # A doctor-authored job must NOT be judged on its own stored failure: a
    # doctor:* job that failed with a transient error would match its own
    # "ConnectionClosed" and release itself, skipping the terminal PATCH.
    own_failures = [
        fj
        for fj in failed[:8]
        if not (
            str(fj.get("kind") or "").startswith(DOCTOR_CLAIM_KIND_PREFIXES)
            or (urn and str(fj.get("claimed_by") or "") == urn)
        )
    ]
    search_text = (job.get("description") or "")[:10000]
    for fj in own_failures:
        result = fj.get("result") or ""
        if isinstance(result, dict):
            try:
                result = json.dumps(result)
            except Exception:
                result = str(result)
        search_text += " " + str(result)[:3000]

    unsched = unsched_fn(own_failures)
    if unsched:
        return {
            "action_type": "escalate",
            "confidence": 1.0,
            "reason": f"unschedulable ({unsched}): the submitter must "
            "create the branch or map the repo; a retry cannot fix it; no LLM",
        }

    # Transient gateway/session error (ws-400 / ConnectionClosed) — e.g. a worker
    # restart severed the WSS mid-job. Release to queue WITHOUT burning codex-cli.
    _transient = (
        "ws_exception" in search_text
        or "ConnectionClosed" in search_text
        or "reason_phrase='Bad Request'" in search_text
    )
    _structural = any(
        x in search_text for x in ("Traceback", "SyntaxError", "no_workspace", "clone_failed", "no_zeroclaw_handler")
    )
    if _transient and not _structural:
        return {
            "action_type": "release_to_queue",
            "confidence": 0.9,
            "reason": "transient ws/gateway error (ws-400/ConnectionClosed) — retry; no LLM",
        }

    for pattern, sig_name in KNOWN_FAILURE_SIGNATURES:
        if not pattern.search(search_text):
            continue

        offending_host = _extract_host_from_job(job, failed)
        if not offending_host:
            log.info("signature matched '%s' but could not extract host — falling through to LLM diagnosis", sig_name)
            return None

        # Check rate limit
        if not _check_token_fix_rate_limit(offending_host):
            count = len(_token_fix_attempts.get(offending_host.lower(), []))
            log.warning(
                "token-fix rate cap reached for %s (%d in %ds) — escalating",
                offending_host,
                count,
                int(TOKEN_FIX_WINDOW_SEC),
            )
            return {
                "action_type": "escalate",
                "confidence": 1.0,
                "reason": (
                    f"token-fix rate-limit: {count} fixes dispatched for "
                    f"{offending_host} in last {int(TOKEN_FIX_WINDOW_SEC / 3600)}h"
                ),
            }

        # Check host is known
        if offending_host.lower() not in all_fleet_hosts():
            log.warning(
                "token-fix: host %s has no address in the fleet inventory — falling through to LLM",
                offending_host,
            )
            return None

        # SECURITY (review C2/H3): fail closed without a configured LAN token. The
        # codex fix rewrites gateway-tokens.json / config.toml paired_tokens; with
        # no FLEET_LAN_TOKEN we would bake an empty token and lock the gateway out.
        if not FLEET_LAN_TOKEN:
            log.warning(
                "token-fix: FLEET_LAN_TOKEN unset — escalating instead of "
                "dispatching a fix that would write an empty token"
            )
            return {
                "action_type": "escalate",
                "confidence": 1.0,
                "reason": (
                    f"token-mismatch on {offending_host} but FLEET_LAN_TOKEN is not configured; cannot safely auto-fix"
                ),
            }

        _record_token_fix_attempt(offending_host)
        log.info(
            "AUTO-DETECT signature=%s host=%s — bypassing LLM, dispatching codex fix directly", sig_name, offending_host
        )

        return {
            "action_type": "dispatch_codex_fix",
            "confidence": 0.95,
            "reason": (
                f"auto-detected signature '{sig_name}': 'no token for host' gateway-auth failure on {offending_host}"
            ),
            "codex_task": _build_token_fix_codex_task(offending_host),
            "target_host": offending_host,
            "signature": sig_name,
            "auto_detected": True,
        }

    return None


def _doctor_v2_decision(job: dict, base_kind: str, failed: list[dict], *, v2_mode=None, v2_rules=None, resubmits_fn=None, max_fn=None) -> doctor_v2.Decision | None:
    """Return a deterministic v2 decision from the failed-job evidence.

    The current doctor remains the shadow comparator and executor until the
    operator sets DOCTOR_V2_MODE=enforce.  Prior triage results are included
    only as evidence; the v2 module never writes queue state itself.
    """
    v2_mode = DOCTOR_V2_MODE if v2_mode is None else v2_mode
    v2_rules = DOCTOR_V2_RULES if v2_rules is None else v2_rules
    resubmits_fn = resubmits_fn or _signature_resubmits
    max_fn = max_fn or _max_same_signature_resubmits
    if not v2_rules:
        return None
    target = failed[0] if failed else job
    prior = []
    for item in failed:
        result = doctor_v2._result(item)
        if isinstance(result.get("signature"), str):
            prior.append({"signature": result["signature"], "action": result.get("action")})
    snapshot = doctor_v2.collect_evidence(target, prior_actions=prior)
    prior_resubmits = resubmits_fn(base_kind, snapshot.signature)
    prior.extend({"signature": snapshot.signature, "action": "release_to_queue"} for _ in prior_resubmits)
    snapshot = doctor_v2.collect_evidence(target, prior_actions=prior)
    decision = doctor_v2.decide_rules(snapshot, v2_rules, retry_cap=max_fn())
    if decision:
        decision = doctor_v2.Decision(
            decision.action,
            decision.rule_id,
            f"{decision.reason}; quote={decision.evidence_quote!r}",
            decision.signature,
            decision.max_retries,
            decision.retry_scope,
            decision.evidence_quote,
        )
        log.info(
            "doctor v2 mode=%s base_kind=%s rule=%s action=%s signature=%s",
            v2_mode,
            base_kind,
            decision.rule_id,
            decision.action,
            decision.signature[:12],
        )
    return decision


def _resubmit_job_once(job: dict, fields: dict, note: str, *, drop: tuple[str, ...] = (), resubmits_fn=None, record_fn=None, dry_run=None, http=None) -> dict:
    """Resubmit one declined job exactly once with `fields` patched in.

    A second resubmit of the same job is impossible by construction: the
    durable key `v2_resubmit:decline:<job_id>` is checked AND recorded in one
    step, under the 30-day signature window, so a doctor restart or a second
    triage pass over the same row cannot re-release it.
    """
    resubmits_fn = resubmits_fn or _signature_resubmits
    record_fn = record_fn or _record_signature_resubmit
    dry_run = DRY_RUN if dry_run is None else dry_run
    http = http if http is not None else http_send
    jid = job.get("id", "")
    kind_base = strip_kind_tag(str(job.get("kind") or ""))
    # A resubmit of a declined job is a FRESH submit, not a release of the
    # original row: the original stays dead-letter/failed as evidence and the
    # new row carries the corrected field. The durable key here is what keeps
    # this to exactly one per job across restarts and triage cycles.
    #
    # `already` is read through the same store the handler runs on; the
    # `decline:` signature is the job id, not a failure signature, so the
    # 30-day window applies without the per-kind digest.
    decline_key = f"decline:{jid}"
    already = len(resubmits_fn(kind_base, decline_key))
    # One resubmit per declined job: the durable key above was written on the
    # first pass, so a second triage cycle (or a doctor restart) finds it and
    # holds — no second submit, ever.
    if already:
        return {
            "exit_code": 0,
            "stdout": f"action=resubmit; held {jid[:12]}: already resubmitted once ({note})",
            "action": {"action_type": "resubmit", "reason": note, "resubmit_body": None, "already_resubmitted": True},
            "base_kind": kind_base,
            "released_to_queue": False,
            "needs_review": False,
        }
    record_fn(kind_base, f"decline:{jid}")
    # The resubmit is a fresh JobCreate: keep the scalar work fields, patch in
    # the corrected ones, and drop identity / terminal state / decline evidence
    # — those ride on the result of the ORIGINAL row, not the new one.
    body = {
        k: v
        for k, v in job.items()
        if isinstance(v, (str, int, float)) and v is not None and k not in _RESUBMIT_BODY_EXCLUDES
    }
    # drop (DOCTOR-RETIREMENT row 31, 2026-11-11): the stale identity /
    # verdict keys the sanitizer named are ABSENT from the fresh JobCreate
    # (never a sentinel null), and a corrected field always wins over a drop.
    for key in drop:
        if key not in fields:
            body.pop(key, None)
    body.update(fields)
    # DRY_RUN is the doctor-wide submit switch; the DLQ switch is unrelated to
    # triage-path resubmits and must not double-gate them.
    if dry_run:
        text = f"DRY_RUN: would resubmit {jid[:12]} ({note})"
    else:
        code, resp = http("POST", "/v1/jobs", body)
        if code in (200, 201) and resp:
            text = f"resubmitted {jid[:12]} -> {str(resp.get('id', ''))[:12]} ({note})"
        else:
            text = f"resubmit FAILED {jid[:12]} code={code} resp={str(resp)[:160]}"
    return {
        "exit_code": 0,
        "stdout": f"action=resubmit; {text}",
        "action": {"action_type": "resubmit", "reason": note, "resubmit_body": body, "already_resubmitted": False},
        "base_kind": kind_base,
        "released_to_queue": False,
        "needs_review": False,
    }


def _handle_decline_job(job: dict, base_kind: str, *, state=None, broadcast_fn=None, resubmit_fn=None) -> dict | None:
    """The doctor's deterministic decline-vocabulary handler (2026-10-27).

    Returns a process_triage_job-shaped result for the decline rows the
    failure-matrix rules do not own, or None when no decline reason is on
    record (the row falls through to the v2 rules and the LLM path). The
    routing signals never increment the bus decline counter — that is the
    bus classifier's job, covered in test_decline_reasons.py — and this
    handler never acts on them either: a routing signal is report-only. It
    is recorded in the durable telemetry tally (one sighting per signature,
    windowed) and logged, and nothing else: no needs-review, no escalation,
    no resubmit, no retry-budget consumption, no matter how often the same
    signature arrives.

    Module-level names used here (all defined in this module):
        log                      logging.getLogger("doctor")          line ~392
        STATE                    state_store_from_env()                line ~429
        AGENT_HOST               socket.gethostname()                  line ~82
        decline_paths            hive.workers.doctor_decline_paths     line ~71
        broadcast_doctor_message _http POST /v1/messages              line ~1949
        _base_kind               kind -> base_kind                    line ~1848
        _signature_resubmits     STATE.timestamps wrapper             line ~2212
        _record_signature_resubmit STATE.touch wrapper                line ~2218
        decline_paths.INVALID_HEAD_BRANCH_PREFIX
        decline_paths.resubmit_body_for_invalid_head
    """
    state = state or STATE
    broadcast_fn = broadcast_fn or broadcast_message
    resubmit_fn = resubmit_fn or _resubmit_job_once
    reason = decline_paths._reason(job)
    if not reason:
        # No decline reason on record: the row is not a decline at all, so the
        # decline table must not decide it — fall through to the v2 rules and,
        # only if none of those own it, the LLM path. A decline REASON is what
        # triggers this handler; an empty one is a non-event, not a no_action
        # verdict on the job.
        return None
    decision = decline_paths.classify_decline_reason(reason, job)
    # ── host routing signals: never counted, never acted, logged once per sig ──
    if decision.action == "no_action" and not decision.reason.startswith("unowned"):
        # host_declines_kind / released_by_host: a legitimate "not me" from the
        # matcher. Never counted (the bus keeps it out of decline_count — pinned
        # in test_decline_reasons.py) and never acted on: the sighting goes
        # into the durable telemetry tally so a repeated pattern is visible,
        # and the row is handed back to the queue's own routing. The tally
        # NEVER changes this branch's action and NEVER consumes a retry
        # budget — the signal is a report, at any count.
        count = decline_paths.routing_signal_seen(state, job, reason)
        log.info(
            "routing signal %s: job=%s count=%d in %dh (telemetry only, never escalated)",
            reason,
            job.get("id", "")[:12],
            count,
            int(decline_paths.ROUTING_SIGNAL_WINDOW_SEC // 3600),
        )
        return {
            "exit_code": 0,
            "stdout": f"action=no_action; reason={decision.reason}; routing count={count}",
            "action": {"action_type": "no_action", "reason": decision.reason, "routing_count": count},
            "base_kind": base_kind,
            "released_to_queue": False,
            "needs_review": False,
        }
    if decision.action == "no_action" and decision.reason.startswith("unowned"):
        # A reason no table owns must surface, not vanish: the registry is a
        # contract and an unknown row is a missing row, so it is an operator
        # question, not an LLM question.
        return {
            "exit_code": 0,
            "stdout": f"action=needs-review; reason={decision.reason}",
            "action": {"action_type": "needs_review", "reason": decision.reason, "needs_review": True},
            "base_kind": base_kind,
            "released_to_queue": False,
            "needs_review": True,
            "needs_review_result": {
                "doctor_needs_review": True,
                "needs_operator": True,
                "reason": decision.reason,
            },
        }
    if decision.action == "no_action_log":
        # no_workspace_for_kind:<kind>: same report-only contract as the host
        # signals — the sighting goes into the durable telemetry tally and the
        # row is handed back to the queue's own routing. The tally NEVER
        # changes this branch's action and NEVER consumes a retry budget.
        count = decline_paths.routing_signal_seen(state, job, reason)
        log.info(
            "routing signal %s: count=%d in %dh (telemetry only, never escalated, logged once per signature)",
            reason,
            count,
            int(decline_paths.ROUTING_SIGNAL_WINDOW_SEC // 3600),
        )
        return {
            "exit_code": 0,
            "stdout": f"action=no_action; reason={decision.reason}; routing count={count}",
            "action": {"action_type": "no_action", "reason": decision.reason, "routing_count": count},
            "base_kind": base_kind,
            "released_to_queue": False,
            "needs_review": False,
        }
    if decision.action == "resubmit":
        # The sanitized resubmit (DOCTOR-RETIREMENT row 31): the corrected work
        # fields plus a None for every stale identity / verdict key the dead
        # row carries. A None is an ABSENT key on the fresh row: it is dropped
        # from the copied body, never sent as null.
        sanitized = decline_paths.resubmit_fields_for(job, decision)
        drops = tuple(k for k, v in sanitized.items() if v is None)
        fields = {k: v for k, v in sanitized.items() if v is not None}
        if reason.startswith(decline_paths.INVALID_HEAD_BRANCH_PREFIX):
            note = f"invalid_head_branch -> sanitized {fields['head_branch']!r}"
            if fields.get("branch_created_from"):
                note += f" (kept branch_created_from {fields['branch_created_from']!r})"
        else:
            note = decision.reason
        # The resubmit NEVER carries a target_workspace — unset means the bus
        # resolves the workspace itself, which is exactly what the original
        # decline was missing (the canonical-repo decision names it None, so it
        # is in drops).
        return resubmit_fn(job, fields, note, drop=drops)
    if decision.action == "needs_review":
        # Needs-review is its OWN action type, not a flavor of escalate: the
        # terminal loop reads it to tag the row status=needs-review (the
        # operator owns it from here), and nothing downstream may mistake it
        # for a plain LLM escalation and re-triage it.
        result = {
            "doctor_needs_review": True,
            "needs_operator": decision.needs_operator,
            "reason": decision.reason,
        }
        if decision.message_topic:
            broadcast_fn(
                decision.message_topic,
                {
                    "host": AGENT_HOST,
                    "job_id": job.get("id", ""),
                    **decision.message_payload,
                },
            )
        return {
            "exit_code": 0,
            "stdout": f"action=needs-review; reason={decision.reason}",
            "action": {"action_type": "needs_review", "reason": decision.reason, "needs_review": True},
            "base_kind": base_kind,
            "released_to_queue": False,
            "needs_review": True,
            "needs_review_result": result,
        }
    if decision.action == "log_only":
        # A protected row: the owner of that lane handles it. The doctor's only
        # move is to say so — no requeue, no resubmit, no escalation, and
        # crucially NO LLM call, so a protected row can never be "fixed" into
        # the owner's hands or retried against a host that declined it.
        log.info(
            "dlq_protected lane job=%s reason=%s -> log only, left for its owner",
            job.get("id", "")[:12],
            reason,
        )
        return {
            "exit_code": 0,
            "stdout": f"action=log_only; reason={decision.reason}",
            "action": {"action_type": "no_action", "reason": decision.reason, "log_only": True},
            "base_kind": base_kind,
            "released_to_queue": False,
            "needs_review": False,
        }
    return None


def process_triage_job(job: dict, *, state=None, protected_fn=None, attempts_fn=None, fetch_failed_fn=None, decline_fn=None, v2_fn=None, known_fn=None, unknown_fn=None, unsched_fn=None, classify_fn=None, release_fn=None, dispatch_fn=None, sop_fn=None, broadcast_fn=None, resubmits_fn=None, record_fn=None, max_fn=None, v2_mode=None) -> dict:
    """Process either an explicit triage:<base_kind> job OR any other job whose
    eligible_kinds includes 'doctor'.  The user's directive (2026-05-26):
    'ALL FAILS ARE DOCTOR ELIGIBLE' — so the doctor must be able to diagnose
    any failure, not only triage:* wrappers."""
    state = state or STATE
    protected_fn = protected_fn or dlq_protected
    attempts_fn = attempts_fn or loop_attempts
    fetch_failed_fn = fetch_failed_fn or fetch_failed_jobs_for_kind
    decline_fn = decline_fn or _handle_decline_job
    v2_fn = v2_fn or _doctor_v2_decision
    known_fn = known_fn or _match_known_signature
    unknown_fn = unknown_fn or _unknown_signature_decision
    unsched_fn = unsched_fn or _is_unschedulable
    classify_fn = classify_fn or _classify_triage_state
    release_fn = release_fn or apply_release
    dispatch_fn = dispatch_fn or action_dispatch_codex_fix
    sop_fn = sop_fn or (lambda j: execute_sop_decision(j, http=http_send))
    broadcast_fn = broadcast_fn or broadcast_message
    resubmits_fn = resubmits_fn or _signature_resubmits
    record_fn = record_fn or _record_signature_resubmit
    max_fn = max_fn or _max_same_signature_resubmits
    v2_mode = DOCTOR_V2_MODE if v2_mode is None else v2_mode
    job_id = job.get("id", "")
    kind = job.get("kind", "")
    desc = job.get("description", "") or ""

    if protected_fn(job):
        return {"exit_code": 0, "stdout": "protected lane: escalated", "action": {"action_type": "escalate"}}
    if kind == "doctor:execute":
        if not state.loaded_ok or not state.persist_ok:
            return {"exit_code": 1, "stdout": "REFUSED: safety state unavailable" + state_cause(state)}
        return sop_fn(job)

    is_explicit_triage = kind.startswith("triage:")
    base_kind = kind[len("triage:") :] if is_explicit_triage else strip_kind_tag(kind)

    m = re.search(r"(\d+)\s+fail", desc, re.IGNORECASE)
    failure_count = int(m.group(1)) if m else 0

    # Loop detection — if we've already cycled this job through the doctor
    # multiple times in the last 30min, escalate without burning another LLM
    # call.  This prevents broken workers (e.g. cixmini with empty config)
    # from creating an infinite release→fail→release cycle.
    now = time.time()
    # Durable since 2026-10-22: the loop counter lived in a module dict, so a pod
    # restart reset it and a job that had already looped three times looked new.
    history = attempts_fn(job_id, window=LOOP_WINDOW_SEC, at=now)
    if not state.loaded_ok or not state.persist_ok:
        return {"exit_code": 1, "stdout": "REFUSED: safety state unavailable" + state_cause(state)}
    if len(history) >= LOOP_ESCALATE_THRESHOLD:
        log.warning(
            "LOOP-DETECT job=%s seen %d times in %ds — escalating", job_id[:12], len(history), int(LOOP_WINDOW_SEC)
        )
        return {
            "exit_code": 0,
            "stdout": (
                f"action=escalate; conf=1.00; reason=loop-detect "
                f"({len(history)} doctor-cycles in {int(LOOP_WINDOW_SEC)}s); "
                f"likely a broken worker is reclaiming. Human review required."
            ),
            "action": {"action_type": "escalate", "confidence": 1.0, "reason": f"loop-detect {len(history)} attempts"},
            "base_kind": base_kind,
            "loop_detected": True,
        }

    log.info(
        "processing %s job=%s base_kind=%s failures=%d attempt=%d",
        "TRIAGE" if is_explicit_triage else "DIRECT",
        job_id[:12],
        base_kind,
        failure_count,
        len(history),
    )

    failed = fetch_failed_fn(base_kind, limit=10)

    # ── Deterministic decline paths (2026-10-27) ──
    # The decline vocabulary is decided by table, not by prompt: every reason
    # string in docs/DETERMINISTIC-PATHS.md resolves to a bounded action BEFORE
    # any LLM call, and no invoke_doctor_agent call can follow a classified row.
    # The main failure-matrix rules (integrity / dirty worktree / no-commits /
    # SIGHUP / push_failed / model_mismatch / review-not-approved /
    # loop_unresolved) are owned by the in-flight failure-matrix job; this
    # block owns only the decline rows, in a clearly separated function so the
    # two can be reconciled when that branch lands.
    decline = decline_fn(job, base_kind)
    if decline is not None:
        return decline

    # Deterministic rules are evaluated before any model call.  In shadow mode
    # they are logged and returned as comparison metadata while the established
    # doctor continues to act; enforce mode uses only the fixed action set.
    v2 = v2_fn(job, base_kind, failed)
    if v2 and v2_mode == "enforce":
        released = False
        text = "escalated to human"
        if v2.action == "release_to_queue":
            text, released = release_fn(job_id, is_explicit_triage, base_kind, None)
            if released or re.search(r"requeued [1-9]\d* jobs .*\(api=20[01]\)", text):
                record_fn(base_kind, v2.signature)
        note = v2.reason if v2.action == "escalate" else None
        return {
            "exit_code": 0,
            "stdout": f"action={v2.action}; rule={v2.rule_id}; {text}",
            "action": {
                "action_type": v2.action,
                "rule_id": v2.rule_id,
                "reason": v2.reason,
                "evidence_quote": v2.evidence_quote,
                "signature": v2.signature,
                **({"orchestrator_note": note} if note else {}),
            },
            "base_kind": base_kind,
            "released_to_queue": released,
            "needs_review": v2.action == "escalate",
            "v2": {"rule_id": v2.rule_id, "signature": v2.signature, "model": None},
        }

    # ── Check known failure signatures BEFORE LLM call ──
    # If we match a known auto-fixable pattern (e.g. token mismatch),
    # dispatch the codex fix directly — no LLM tokens burned.
    known_action = known_fn(job, base_kind, failed)
    if known_action:
        a = known_action.get("action_type", "no_action")
        reason = known_action.get("reason", "")
        log.info("doctor decision (SIGNATURE-MATCH): action=%s reason=%s", a, reason)
        parts = [f"action={a}", f"conf={known_action.get('confidence', 1.0):.2f}", f"reason={reason}"]
        released = False
        if a == "dispatch_codex_fix":
            dispatch_text = dispatch_fn(known_action.get("codex_task"), job_id)
            parts.append(dispatch_text)
            if dispatch_text.startswith(("REFUSED", "codex submit FAILED", "dispatch_codex_fix missing")):
                # The fix was NOT dispatched (approval gate, submit failure or
                # no task): do not announce it and do not re-run the failed
                # work against a host that was never fixed. Leave it for a human.
                broadcast_fn(
                    "doctor.escalate.token_mismatch",
                    {
                        "host": AGENT_HOST,
                        "job_id": job_id,
                        "reason": f"fix not dispatched: {dispatch_text[:200]}",
                        "base_kind": base_kind,
                    },
                )
                parts.append("fix not dispatched; escalated to human, no release")
            else:
                broadcast_fn(
                    "doctor.fix.token_mismatch",
                    {
                        "host": AGENT_HOST,
                        "job_id": job_id,
                        "target_host": known_action.get("target_host"),
                        "signature": known_action.get("signature"),
                        "base_kind": base_kind,
                    },
                )
                # Re-run the failed work now the offending host is fixed (the
                # original jobs for a triage wrapper, else this job itself).
                text, released = release_fn(
                    job_id, is_explicit_triage, base_kind, known_action.get("release_eligible_kinds")
                )
                parts.append(text)
        elif a == "release_to_queue":
            text, released = release_fn(
                job_id, is_explicit_triage, base_kind, known_action.get("release_eligible_kinds")
            )
            parts.append(text)
        elif a == "escalate":
            parts.append("escalated to human")
            broadcast_fn(
                "doctor.escalate.token_mismatch",
                {
                    "host": AGENT_HOST,
                    "job_id": job_id,
                    "reason": reason,
                    "base_kind": base_kind,
                },
            )
        else:
            parts.append(f"unknown auto-action {a!r}")
        return {
            "exit_code": 0,
            "stdout": "; ".join(parts),
            "action": known_action,
            "base_kind": base_kind,
            "failed_count_seen": len(failed),
            "auto_detected": True,
            "released_to_queue": released,
        }

    # ── Unknown-signature policy — the single point where the doctor
    # classifies a failure it does not know (the v2 rules and the
    # known-signature map both missed above). Deterministic code, no LLM:
    # verify delivery, retry once on another eligible host, or park for a
    # human. The durable signature table and retry counters live in STATE,
    # so a restart does not reset them. Never-act classes (host_declines_kind
    # / released_by_host / protection_violation) are report-only: their
    # manifest rows keep them out of the policy.
    _first_failed = failed[0] if failed else {}
    _first_result = _first_failed.get("result")
    if not isinstance(_first_result, str):
        _first_result = ""
    unknown_action = unknown_fn(
        job,
        str(_first_failed.get("failure_reason") or _first_result or "").strip(),
    )
    if unknown_action:
        a = unknown_action.get("action_type", "no_action")
        released = bool(unknown_action.get("released_to_queue", False))
        release_text = unknown_action.get("release_text", "")
        parts = [
            f"action={a}",
            f"conf={unknown_action.get('confidence', 1.0):.2f}",
            f"unknown_signature={unknown_action.get('unknown_signature', '')}",
            f"reason={unknown_action.get('reason', '')}",
        ]
        if a == "release_to_queue" and release_text:
            parts.append(release_text)
        log.info("doctor decision (UNKNOWN-SIGNATURE): action=%s signature=%s", a, unknown_action.get("signature", "?"))
        return {
            "exit_code": 0,
            "stdout": "; ".join(parts),
            "action": unknown_action,
            "base_kind": base_kind,
            "failed_count_seen": len(failed),
            "auto_detected": True,
            "released_to_queue": released,
            "needs_review": unknown_action.get("needs_review", False),
            "result": unknown_action.get("result"),
        }

    # ── The residue: everything above answered from the row. What is left is
    # ambiguous, and that is the ONLY reason a model is dialled (operator
    # 2026-10-31). ``_classify_triage_state`` asks one CONSTRAINED question --
    # one enum value and a short reason -- and rejects/retries down the chain
    # when the reply does not parse; when no rung parses, the row escalates.
    # Deployment-dependent worker_error (no_repo_mapping) is NOT a row the
    # table may answer for: whether it is unschedulable depends on the catalog,
    # which only this process can read. A genuinely absent repo escalates with
    # no model call; a catalog-present one falls through to the ordinary path.
    _unsched = unsched_fn(failed or [job])
    if _unsched:
        return {
            "exit_code": 0,
            "stdout": f"action=escalate; reason=unschedulable ({_unsched}); no model call",
            "action": {
                "action_type": "escalate",
                "confidence": 1.0,
                "reason": f"unschedulable ({_unsched}): the submitter must create the branch or map the repo",
            },
            "base_kind": base_kind,
            "needs_review": True,
            "doctor_model_calls": doctor_model_call_counter(),
        }

    residue_row = classify_fn(failed[0] if failed else job)
    # ``parse_constrained`` bounds a model reply to the decision schema, which
    # deliberately drops extras -- including ``evidence_quote``. Carry the raw
    # quote through so the residual validator below can still verify it against
    # the row's own evidence (the quote gate is not weakened by the schema).
    action = {**residue_row, **(residue_row.get("model_action") or {})}

    if residue_row.get("action_type") == "escalate" and residue_row.get("model_attempted"):
        return {
            "exit_code": 3,
            "stdout": "could not parse doctor response on any rung",
            "raw": str(residue_row.get("raw") or "")[-2000:],
            "action_type": "escalate",
            "base_kind": base_kind,
            "needs_review": True,
            "action": {"action_type": "escalate", "reason": residue_row.get("reason") or ""},
            "doctor_model_calls": doctor_model_call_counter(),
        }

    # Residual release decisions must cite the original evidence and obey the
    # same durable per-signature retry ceiling as deterministic rules. A TABLE
    # decision is not residual: it names its own rule, so it needs no evidence
    # quote -- the quote gate exists for free-form model diagnoses.
    residual_evidence = doctor_v2.collect_evidence(failed[0] if failed else job)
    used_retries = len(resubmits_fn(base_kind, residual_evidence.signature))
    from_table = bool(
        residue_row.get("rule_id", "").startswith(("retryable_", "residue:no_action", "loop:", "empty_result"))
    )
    if not from_table and (
        "evidence_quote" in action or "quote" in action or action.get("action_type") == "release_to_queue"
    ):
        residual = doctor_v2.validate_llm_decision(
            action,
            residual_evidence,
            rule_cap=max_fn(),
            used_retries=used_retries,
        )
        if residual.action == "escalate" and action.get("action_type") != "escalate":
            action = {
                "action_type": "escalate",
                "reason": residual.reason,
                "evidence_quote": residual.evidence_quote,
                "signature": residual.signature,
                "orchestrator_note": f"{residual.reason}; manual review required",
                "needs_review": True,
            }

    a = action.get("action_type", "no_action")
    try:
        conf = float(action.get("confidence", 0.0) or 0.0)
    except (ValueError, TypeError):
        conf = 0.0
    reason = action.get("reason", "")
    if a not in {"release_to_queue", "no_action", "escalate"} or (a == "release_to_queue" and not 0.7 <= conf <= 1.0):
        action = {"action_type": "escalate", "reason": reason, "proposed_action": a}
        a = "escalate"
    log.info("doctor decision: action=%s conf=%.2f reason=%s", a, conf, reason)

    parts = [f"action={a}", f"conf={conf:.2f}", f"reason={reason}"]
    released = False  # whether we put the job back to queued (changes return shape)

    if a == "release_to_queue":
        rk = action.get("release_eligible_kinds")
        rk_clean = [k for k in rk if isinstance(k, str) and k] if isinstance(rk, list) else None
        text, released = release_fn(job_id, is_explicit_triage, base_kind, rk_clean)
        parts.append(text)
        if released or re.search(r"requeued [1-9]\d* jobs .*\(api=20[01]\)", text):
            record_fn(base_kind, residual_evidence.signature)
    elif a == "no_action":
        parts.append("no action — triage cleared")
    elif a == "escalate":
        parts.append("escalated to human")
    else:
        parts.append(f"unknown action_type={a!r} — treated as escalate")

    return {
        "exit_code": 0,
        "stdout": "; ".join(parts),
        "action": action,
        "base_kind": base_kind,
        "failed_count_seen": len(failed),
        "released_to_queue": released,
        "needs_review": bool(action.get("needs_review")),
        "v2_shadow": (
            {
                "rule_id": v2.rule_id,
                "action": v2.action,
                "signature": v2.signature,
                "old_action": a,
                "agree": v2.action == a,
            }
            if v2
            else None
        ),
        # The doctor call counter rides on the result so the weekend triage
        # line and the status can read it without a second source of truth.
        "doctor_model_calls": doctor_model_call_counter(),
    }


repo_in_catalog = _repo_catalog_filter()  # moved (piece 7c-ii-b)

