"""The bus admin port the live disposition loop acts through.

The runner never writes to the bus directly: a live decision is executed
through a :class:`BusClient`, a small port with one method per admin action
(``requeue``, ``reclassify``). Tests inject a fake; the service wires
:class:`HttpBusClient`, which POSTs to the bus admin endpoints with the
control plane's actor URN in the ``X-Hive-Actor`` header.

Everything that decides *whether* an action may run live is read from the
environment here, so the policy is one place:

* ``HIVE_CP_ACTOR_URN`` -- the actor the bus records for the write. Without
  it there is no live client and the loop stays ``dry_run``.
* ``HIVE_CP_LIVE_ACTIONS`` -- comma-separated allow-list of decision actions
  that may be executed live (default ``requeue_elsewhere``).
* ``HIVE_CP_LIVE_COOLDOWN_S`` -- a row acted on live is not acted on again
  for this long, whatever the bus answered (default 1800).
* ``HIVE_CP_LIVE_EXCLUDE_REPOS`` -- comma-separated repositories no live action
  may ever touch (default ``riskyeats``, the owner's lane B). A decision for
  one of them stays ``dry_run`` with the reason :data:`LANE_B_REASON`, even
  when its repo cannot be determined and only the row's branch or description
  names it (operator 2026-11-05: lane B is never acted on).

What a live requeue CARRIES is the caller's choice, not a policy here: the port
takes ``failed_hosts`` (the host that failed it) and ``avoid_models`` (the
model that changed nothing -- the ROUTE CHANGE, 2026-11-05, INBOX 19).
"""

from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from hive import review_policy
from hive.core.requeue import requeue_operation_id

ACTOR_URN_ENV = "HIVE_CP_ACTOR_URN"
LIVE_ACTIONS_ENV = "HIVE_CP_LIVE_ACTIONS"
LIVE_COOLDOWN_ENV = "HIVE_CP_LIVE_COOLDOWN_S"
EXCLUDE_REPOS_ENV = "HIVE_CP_LIVE_EXCLUDE_REPOS"
DEFAULT_LIVE_ACTIONS = frozenset({"requeue_elsewhere"})
#: Actions a loop records but never executes: a question to a person. No handler
#: exists, no budget is spent and no allow-list entry is needed (2026-11-08).
RECORD_ONLY_ACTIONS = frozenset({"ask_human"})
#: The loop whose allow-list is the un-suffixed ``HIVE_CP_LIVE_ACTIONS``.
DISPOSITION_LOOP = "disposition"
DEFAULT_LIVE_COOLDOWN_S = 1800.0
#: The owner's lane: never acted on (operator 2026-11-05, item 15 names all
#: three repositories). This is the default for the live floor AND the source of
#: the ``lane_b_excluded`` fact the disposition engine reads, so the two cannot
#: disagree about which repositories are the owner's.
DEFAULT_EXCLUDE_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})
#: the reason recorded on a decision whose row belongs to an excluded repo.
LANE_B_REASON = "lane_b_excluded"
#: how much of a job description is read for the ``REPO:`` line. The delivery
#: preamble is at the front; a token further in is prose, not a declaration.
DESCRIPTION_PREFIX_CHARS = 800

ACTOR_HEADER = "X-Hive-Actor"
#: The bus ADMIN-tier bearer (``hive.bus.deps.is_admin_tier``), the variable the
#: doctor sent on its admin calls. Read at request time and sent ONLY on the
#: routes that check the tier (host maintenance, 2026-11-11): every other admin
#: call keeps the exact headers it always sent.
ADMIN_TOKEN_ENV = "HIVE_BUS_ADMIN_TOKEN"
#: one admin call must not hold a tick for long: the budget bounds how many
#: calls a tick makes, this bounds how long each may take.
ADMIN_TIMEOUT = 15.0
JOBS_PATH = "/v1/jobs"
REQUEUE_PATH = "/v1/admin/jobs/requeue"
CONDITIONAL_REQUEUE_PATH = "/v1/admin/jobs/requeue/v2"
OPERATIONS_APPLY_ENV = "HIVE_CP_OPERATIONS_APPLY"
OPERATIONS_PATH = "/v1/cp/operations/apply"
HOST_MAINTENANCE_PATH = "/v1/admin/hosts/{host}/maintenance"
PINS_CONVERT_PATH = "/v1/admin/cp/pins/convert"
RECLASSIFY_PATH = "/v1/admin/jobs/reclassify"
REVIEW_REROUTE_PATH = "/v1/admin/jobs/review-reroute"
REVIEW_PATH = "/v1/admin/jobs/review"
REVIEW_BOUNDED_PATH = "/v1/admin/jobs/review-bounded"
REVIEW_AT_HEAD_PATH = "/v1/admin/jobs/review-at-head"
OFFER_PATH = "/v1/admin/jobs/offer"
MESSAGES_PATH = "/v1/messages"


class BusCallError(RuntimeError):
    """The bus refused or did not answer an admin call.

    ``status`` is the HTTP status when the bus answered (``None`` when the
    transport failed) and ``detail`` is the response's own ``detail`` when it is
    a JSON object with one. A handler that must tell a refusal from a failure
    reads those two, not the message prose -- the message stays for the log.
    """

    def __init__(self, message: str, *, status: int | None = None, detail: str = "", reason: str = ""):
        super().__init__(message)
        self.status = status
        self.detail = detail
        #: the bus's own cause token (the body's ``reason`` field, else ``X-Review-Block-Reason``) when it sent one, else ""
        self.reason = reason


class BusClient(Protocol):
    """What a live action needs from the bus. Every method raises on failure."""

    #: The bus's own job rows for this tick, when the client carries the jobs
    #: read (``hive.cp.runner.BusReads`` exposes its ``rows`` here). Optional:
    #: a client without the read answers nothing and the loops that need it
    #: (the unpushed-head redo's child lookup) refuse safely.
    @property
    def bus_job_rows(self) -> list[Mapping[str, Any]] | None: ...

    def list_jobs(self, path: str) -> Mapping[str, Any]:
        """``GET {path}`` as a JSON listing; raise :class:`BusCallError` on failure.

        The read seam for a live action that must see rows the tick's window
        cannot carry (a review parent's children): the window is a
        ``limit=500`` listing, and a hidden child is a duplicate review.
        """
        ...

    def requeue(
        self,
        job_id: str,
        reason: str,
        *,
        failed_hosts: Sequence[str] = (),
        avoid_models: Sequence[str] = (),
        override_max_retries: bool = False,
        override_reason: str | None = None,
    ) -> Mapping[str, Any]:
        """Put the job back in the queue; ``failed_hosts`` are never offered it again.

        ``avoid_models`` names the models the next attempt must not be routed
        to: the bus removes them from the job's ``preferred_models`` (2026-11-05,
        INBOX 19). Empty is "no route change", which is what every caller that
        does not pass it gets.

        ``override_max_retries`` releases a row whose retry budget is exhausted
        anyway (the stuck-claim release: the claim never completed an attempt).
        The bus audits the override, named by ``override_reason``. Both are
        sent only when set, so a caller that does not use them sends the
        byte-identical request it always did (06:07Z port 2).
        """
        ...

    def reclassify(
        self,
        job_ids: Sequence[str],
        status: str,
        reason: str,
        *,
        fields: Mapping[str, Any] | None = None,
        expected: Mapping[str, Any] | None = None,
        expected_status: str | None = None,
    ) -> Mapping[str, Any]:
        """Move the jobs to ``status`` with the reason recorded on each.

        ``fields`` merges result fields (a field repair), ``expected`` is a
        compare-and-set on those result keys and ``expected_status`` on the
        row's own status: a row that moved is reported, never overwritten.
        """
        ...

    def submit_job(self, spec: Mapping[str, Any]) -> Mapping[str, Any]:
        """Submit one job (the verifier's read-only build)."""
        ...

    def submit_review(
        self, job_id: str, reviewer_route: str, reason: str, *, expected_head: str | None = None
    ) -> Mapping[str, Any]:
        """Create the review child for ``job_id`` on ``reviewer_route``."""
        ...

    def reroute_review(self, job_id: str, reviewer_route: str, reason: str) -> Mapping[str, Any]:
        """Re-pin a QUEUED review child to another reviewer route."""
        raise NotImplementedError

    def offer(self, job_id: str, hosts: Sequence[str], reason: str) -> Mapping[str, Any]:
        """Prefer ``hosts`` for ``job_id`` (the claim path filters on them)."""
        ...

    def purge_dead_letter(self, job_id: str, reason: str) -> Mapping[str, Any]:
        """Permanently remove one dead-letter row (the bus enforces the operator grant)."""
        ...

    def publish_message(
        self, topic: str, payload: Mapping[str, Any], *, to_urn: str | None = None
    ) -> Mapping[str, Any]:
        """Post one bus message from the loop actor (a coordination notice, e.g. before a restart)."""
        ...

    def request_host_maintenance(
        self, host: str, *, reap: bool = False, drain: bool = False, reason: str = ""
    ) -> Mapping[str, Any]:
        """Ask one host's workers to reap scratch and/or drain (the doctor's disk pass, row 24)."""
        ...

    def convert_pin(self, job_id: str, reason: str) -> Mapping[str, Any]:
        """Convert one queued job's ``eligible_hosts`` pin into a requirement (row 10)."""
        ...


def _env(env: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if env is None else env


def actor_urn(env: Mapping[str, str] | None = None) -> str:
    """``HIVE_CP_ACTOR_URN`` stripped, or ``""`` when unset or blank."""
    return (_env(env).get(ACTOR_URN_ENV) or "").strip()


def loop_actions_env(loop: str) -> str:
    """``HIVE_CP_LIVE_ACTIONS_<LOOP>`` -- one allow-list name per loop."""
    return f"{LIVE_ACTIONS_ENV}_{str(loop or '').strip().upper()}"


def enabled_actions(env: Mapping[str, str] | None = None, *, loop: str | None = None) -> frozenset[str]:
    """The actions a loop may act on: its allow-list plus the actions it never executes but records.

    ``ask_human`` is how a loop puts a question to a person (the supervisor's
    replacement, HCP-03 2026-11-08). It is not executable -- the executor treats
    it as an observation and spends no budget -- so it needs no handler and no
    operator enablement; it is still listed here so a decision that asks a
    question is not misread as "covered by a handler nobody may run"
    (:func:`hive.cp.retirement.parity_report`).
    """
    return frozenset(live_actions(env, loop=loop)) | RECORD_ONLY_ACTIONS


def loop_allows(action: str, env: Mapping[str, str] | None = None, *, loop: str | None = None) -> bool:
    """Whether ``action`` may run (or be recorded) live for ``loop`` under its own env."""
    name = str(action or "")
    return name in live_actions(env, loop=loop) or name in RECORD_ONLY_ACTIONS


def live_actions(env: Mapping[str, str] | None = None, *, loop: str | None = None) -> frozenset[str]:
    """The decision actions that may be executed live, per loop (2026-11-05).

    Every live loop has its own allow-list, ``HIVE_CP_LIVE_ACTIONS_<LOOP>``
    (``HIVE_CP_LIVE_ACTIONS_REVIEWER``, ``..._PLACER``, ...). The un-suffixed
    ``HIVE_CP_LIVE_ACTIONS`` is the DISPOSITION loop's list and nobody else's:
    a second loop never inherits it, because an operator enabling one action
    for one loop must not silently enable it for every loop that later gains an
    executor. A loop with no list of its own allows NOTHING.

    ``loop=None`` keeps the pre-registry behaviour (the global list) for
    callers that ask about "live actions" without naming a loop.
    """
    source = _env(env)
    name = str(loop or "").strip()
    if not name:
        raw = (source.get(LIVE_ACTIONS_ENV) or "").strip()
        names = frozenset(part.strip() for part in raw.split(",") if part.strip())
        return names or DEFAULT_LIVE_ACTIONS
    raw = (source.get(loop_actions_env(name)) or "").strip()
    if raw:
        return frozenset(part.strip() for part in raw.split(",") if part.strip())
    if name != DISPOSITION_LOOP:
        return frozenset()
    raw = (source.get(LIVE_ACTIONS_ENV) or "").strip()
    names = frozenset(part.strip() for part in raw.split(",") if part.strip())
    return names or DEFAULT_LIVE_ACTIONS


def live_cooldown_s(env: Mapping[str, str] | None = None) -> float:
    """``HIVE_CP_LIVE_COOLDOWN_S`` as seconds; unset, blank or unparsable keeps 1800."""
    try:
        value = float(str(_env(env).get(LIVE_COOLDOWN_ENV) or "").strip())
    except (TypeError, ValueError):
        return DEFAULT_LIVE_COOLDOWN_S
    return value if value >= 0 else DEFAULT_LIVE_COOLDOWN_S


def excluded_repos(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """The repositories no live action may touch, lower-cased.

    :data:`DEFAULT_EXCLUDE_REPOS` is ALWAYS in the set: the owner's lane is
    excluded whatever the environment says (operator 2026-11-05), so a
    mis-typed or partial configuration can never remove that protection.
    ``HIVE_CP_LIVE_EXCLUDE_REPOS`` (comma-separated) only ADDS repositories.
    """
    raw = (_env(env).get(EXCLUDE_REPOS_ENV) or "").strip()
    names = frozenset(part.strip().lower() for part in raw.split(",") if part.strip())
    return DEFAULT_EXCLUDE_REPOS | names


def _repo_token(name: Any) -> str:
    """A repository name as it may appear inside a branch or a description."""
    text = str(name or "").strip().lower()
    return text.rsplit("/", 1)[-1].removesuffix(".git") if text else ""


def exclusion_reason(row: Any, env: Mapping[str, str] | None = None) -> str:
    """``lane_b_excluded`` when no live action may touch this row, else ``""``.

    Three places are read, in order, because a control-plane row does not
    always know its repo (the lifecycle row keeps the repo the bus named when
    the row was first seen, and that can be empty):

    * ``repo`` -- the bus row's own field;
    * ``head_branch`` -- the lane's branch (``riskyeats/hv-...``);
    * ``project`` and the START of ``description`` -- the reconciler's rows
      carry ``REPO: riskyeats ssh://...`` in their delivery preamble.

    A name matches on whole-token boundaries, so ``riskyeats`` never matches
    ``riskyeats-fork`` by accident. Never raises: an unreadable row is empty.
    """
    if not isinstance(row, Mapping):
        return ""
    names = excluded_repos(env)
    if not names:
        return ""
    repo = _repo_token(row.get("repo"))
    if repo and repo in names:
        return LANE_B_REASON
    branch = str(row.get("head_branch") or "").strip().lower()
    project = _repo_token(row.get("project"))
    description = str(row.get("description") or "")[:DESCRIPTION_PREFIX_CHARS].lower()
    haystack = "\n".join(part for part in (branch, project, description) if part)
    if not haystack:
        return ""
    for name in names:
        if re.search(rf"(?<![\w.-]){re.escape(name)}(?![\w.-])", haystack):
            return LANE_B_REASON
    return ""


def _model_names(models: Sequence[str] | None) -> list[str]:
    """``avoid_models`` as a compact list of names: stripped, blanks and repeats dropped.

    A model name is sent exactly as the decider spelled it (the bus matches
    case-insensitively); only whitespace is normalised, and an unreadable value
    is no route change at all.
    """
    if models is None or isinstance(models, (str, bytes)) or not isinstance(models, Sequence):
        return []
    out: list[str] = []
    for raw in models:
        name = str(raw or "").strip()
        if name and name not in out:
            out.append(name)
    return out


def _urlopen(request: urllib.request.Request, timeout: float):
    return urllib.request.urlopen(request, timeout=timeout)  # noqa: S310 - http(s) to the configured bus


class _NoReviewRedirect(urllib.request.HTTPRedirectHandler):
    """Surface the first redirect as an HTTPError. A review mutation has exactly one destination."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _open_fixed_review(request: urllib.request.Request, timeout: float):
    return urllib.request.build_opener(_NoReviewRedirect()).open(request, timeout=timeout)


def _detail_of(body: str) -> str:
    """The ``detail`` of a bus error body, or ``""`` when it does not carry one."""
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return ""
    if isinstance(payload, Mapping):
        return str(payload.get("detail") or "").strip()
    return ""


def _reason_of(body: str) -> str:
    """The machine-readable ``reason`` of a bus error body, or ``""`` (punchlist J1/J13).

    The review refusal's body carries ``{"detail": "not_reviewable", "reason": <cause>}``;
    older buses name the cause only in the ``X-Review-Block-Reason`` header.
    """
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return ""
    if isinstance(payload, Mapping):
        return str(payload.get("reason") or "").strip()
    return ""


def _conditional_requeue_envelope(decision, body):
    request = dict(body)
    status = request.pop("expected_status")
    generation = request.pop("expected_retry_count")
    request.pop("operation_id")
    envelope = decision.envelope(REQUEUE_PATH, request)
    guards = envelope["observed"]
    if len(guards) != 1 or any(
        source.get("status") != status or source.get("retry_count") != generation for source in (decision.row, guards[0])
    ):
        raise BusCallError("requeue_observation_mismatch", status=409)
    return envelope


class HttpBusClient:
    """:class:`BusClient` over the bus admin HTTP endpoints.

    Every mutation is a JSON ``POST`` carrying ``X-Hive-Actor``; a non-2xx
    answer or a transport failure raises :class:`BusCallError` with the status
    and the start of the body, which the runner records in the decision's
    outcome. ``list_jobs`` is the one anonymous ``GET``. ``opener`` is the
    ``urlopen``-shaped callable tests replace.
    """

    def __init__(
        self,
        base_url: str,
        actor_urn: str,
        *,
        timeout: float = ADMIN_TIMEOUT,
        opener=None,
        bus_job_rows: list[Mapping[str, Any]] | None = None,
    ) -> None:
        if not actor_urn:
            raise ValueError("an actor urn is required for bus admin calls")
        self.base_url = base_url.rstrip("/")
        self.actor_urn = actor_urn
        self.timeout = timeout
        self._opener = opener or _urlopen
        self._review_opener = opener or _open_fixed_review
        self.bus_job_rows = bus_job_rows

    def operations_enabled(self, decision=None) -> bool:
        """Negotiate before sending a write. Reuse the version probe within one decision."""
        if os.environ.get(OPERATIONS_APPLY_ENV) != "1":
            return False
        if decision is not None and decision.operations_capable is not None:
            return decision.operations_capable
        try:
            caps = self.list_jobs("/v1/version").get("capabilities")
            capable = isinstance(caps, Mapping) and caps.get("cp_operations_apply") is True
        except BusCallError:
            capable = False
        if decision is not None:
            decision.operations_capable = capable
        return capable

    def _post(self, path: str, body: Mapping[str, Any], *, admin_tier: bool = False) -> Mapping[str, Any]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            ACTOR_HEADER: self.actor_urn,
        }
        if admin_tier:
            # only the routes that check the admin tier get the bearer, and only when it is configured
            token = (os.environ.get(ADMIN_TOKEN_ENV) or "").strip()
            if token:
                headers["Authorization"] = f"Bearer {token}"
        from hive.core.operations import operation_key
        from hive.cp import effect_journal
        from hive.cp.operation_context import current

        decision = current.get()
        journal_key = None
        if decision is not None and decision.needs_envelope():
            if path == CONDITIONAL_REQUEUE_PATH:
                body = _conditional_requeue_envelope(decision, body)
            else:
                body = decision.envelope(path, body)
            path = OPERATIONS_PATH
            if decision.store_path:
                journal_key = operation_key(self.actor_urn, body["decision"], body["step"])
                if decision.uses_operations():
                    _, original, prior = effect_journal.start(decision.store_path, journal_key, "bus", body)
                    decision.has_bus_intent = True
                else:
                    existing = effect_journal.read(decision.store_path, journal_key)
                    if not existing or existing[1] is None:
                        raise BusCallError("operation_requires_reconciliation", status=409)
                    original, prior = existing
                # Keep the first audit prose and guards on a retry. A changed
                # mutation (status, fields, route, etc.) still conflicts.
                first = dict(original["body"])
                retry = dict(body["body"])
                first.pop("reason", None)
                retry.pop("reason", None)
                if first != retry or original["path"] != body["path"]:
                    raise BusCallError("operation_request_conflict", status=409)
                if prior is not None:
                    return prior
                body = original
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            method="POST",
            data=json.dumps(dict(body), sort_keys=True).encode("utf-8"),
            headers=headers,
        )
        send = self._opener
        direct_review = path in {REVIEW_PATH, REVIEW_AT_HEAD_PATH, REVIEW_BOUNDED_PATH, REVIEW_REROUTE_PATH}
        if direct_review or path in {"/v1/cp/operations/apply", "/v1/cp/operations/receipts"}:
            token = (os.environ.get("HIVE_BUS_TOKEN") or "").strip()
            if token:
                request.add_unredirected_header("X-Hive-Token", token)
                if direct_review:
                    send = self._review_opener
        try:
            with send(request, self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", "replace")[:200] if exc.fp else ""
            raise BusCallError(
                f"HTTP {exc.code} {path}" + (f": {body}" if body else ""),
                status=int(exc.code),
                detail=_detail_of(body),
                reason=(
                    _reason_of(body)
                    or str((exc.headers.get("X-Review-Block-Reason") if exc.headers else "") or "")
                )[:60],
            ) from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BusCallError(f"{path}: {exc}") from exc
        if journal_key is not None:
            try:
                answer = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError) as exc:
                raise BusCallError("unreadable operation receipt") from exc
            if not isinstance(answer, dict):
                raise BusCallError("invalid operation receipt")
            effect_journal.finish(decision.store_path, journal_key, answer)
            return answer
        if not raw:
            return {}
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return {"raw": raw.decode("utf-8", "replace")[:200]}
        return payload if isinstance(payload, dict) else {"result": payload}

    def list_jobs(self, path: str) -> Mapping[str, Any]:
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            method="GET",
            headers={"Accept": "application/json"},
        )
        try:
            with self._opener(request, self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", "replace")[:200] if exc.fp else ""
            raise BusCallError(
                f"HTTP {exc.code} {path}" + (f": {body}" if body else ""),
                status=int(exc.code),
                detail=_detail_of(body),
            ) from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BusCallError(f"{path}: {exc}") from exc
        if not raw:
            return {}
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise BusCallError(f"{path}: non-JSON body") from None
        return payload if isinstance(payload, dict) else {"result": payload}

    def requeue(
        self,
        job_id: str,
        reason: str,
        *,
        failed_hosts: Sequence[str] = (),
        avoid_models: Sequence[str] = (),
        override_max_retries: bool = False,
        override_reason: str | None = None,
        observed: tuple[str, int] | None = None,
    ) -> Mapping[str, Any]:
        # The bus endpoint takes a list of job ids and a reason; it has no failed_hosts field (the
        # placer records the failed host itself), so failed_hosts is accepted for the port and not sent.
        # ``avoid_models`` IS sent -- but only when non-empty, so a caller with no route change sends
        # the byte-identical body it always did. The override pair is likewise sent only when set:
        # an exhausted retry budget must not block the stuck-claim release (06:07Z port 2).
        body: dict[str, Any] = {"job_ids": [str(job_id)], "reason": reason}
        models = _model_names(avoid_models)
        if models:
            body["avoid_models"] = models
        if override_max_retries:
            body["override_max_retries"] = True
            body["override_reason"] = str(override_reason or "stuck-claim release")[:200]
        if observed is not None:
            status, retry_count = observed
            # Start with the guarded endpoint. Negotiating the envelope may move
            # the witness into its observations, but never removes it from the wire.
            body.update(
                operation_id=requeue_operation_id(str(job_id), status, retry_count),
                expected_status=status,
                expected_retry_count=retry_count,
            )
            return self._post(CONDITIONAL_REQUEUE_PATH, body)
        return self._post(REQUEUE_PATH, body)

    def reclassify(
        self,
        job_ids: Sequence[str],
        status: str,
        reason: str,
        *,
        fields: Mapping[str, Any] | None = None,
        expected: Mapping[str, Any] | None = None,
        expected_status: str | None = None,
    ) -> Mapping[str, Any]:
        body: dict[str, Any] = {"job_ids": [str(j) for j in job_ids], "status": status, "reason": reason}
        if fields:
            body["fields"] = dict(fields)
        if expected is not None:
            body["expected_result_fields"] = dict(expected)
        if expected_status is not None:
            body["expected_status"] = str(expected_status)
        return self._post(RECLASSIFY_PATH, body)

    def submit_job(self, spec: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._post(JOBS_PATH, dict(spec))

    def _post_review(self, path: str, body: dict) -> Mapping[str, Any]:
        paid_admission = review_policy.paid_review.admission_enabled()
        if paid_admission or review_policy.require_unmetered_review():
            body["automatic"] = True
        if paid_admission and body["reviewer_route"] in review_policy.paid_review.BY_PIN:
            if path == REVIEW_REROUTE_PATH:
                body["reroute"] = True
            try:
                return self._post(REVIEW_BOUNDED_PATH, body)
            except BusCallError as exc:
                if exc.detail == "unsupported_operation_path" or (exc.status == 404 and exc.detail == "Not Found"):
                    raise BusCallError("bounded review unavailable", status=409, detail="weekly_spend_reservation_required") from exc
                raise
        return self._post(path, body)

    def submit_review(
        self, job_id: str, reviewer_route: str, reason: str, *, expected_head: str | None = None
    ) -> Mapping[str, Any]:
        body = {"job_id": str(job_id), "reviewer_route": str(reviewer_route), "reason": reason}
        if expected_head is None:
            return self._post_review(REVIEW_PATH, body)
        # A pre-upgrade receiver must reject this operation before creating any child.
        answer = self._post_review(REVIEW_AT_HEAD_PATH, {**body, "expected_head": expected_head})
        if answer.get("review_head_sha") == expected_head and answer.get("ok") is False and answer.get("reason") == "empty_diff_closed":
            raise BusCallError("empty_diff_closed", status=409, detail="not_reviewable", reason="empty_diff_closed")
        if not answer.get("review_job_id") or answer.get("review_head_sha") != expected_head:
            raise BusCallError("review_head_unconfirmed", status=409, detail="review_head_unconfirmed")
        return answer

    def reroute_review(self, job_id: str, reviewer_route: str, reason: str) -> Mapping[str, Any]:
        body = {"job_id": str(job_id), "reviewer_route": str(reviewer_route), "reason": reason}
        return self._post_review(REVIEW_REROUTE_PATH, body)

    def purge_dead_letter(self, job_id: str, reason: str) -> Mapping[str, Any]:
        from hive.cp import gates  # local: the one purge contract (06:07Z port 3)

        path, body = gates.purge_request("dlq_remove", [str(job_id)], reason)
        return self._post(path, body)

    def publish_message(
        self, topic: str, payload: Mapping[str, Any], *, to_urn: str | None = None
    ) -> Mapping[str, Any]:
        # the bus requires the sender to be a registered ACTIVE agent: the loop actor is one
        return self._post(
            MESSAGES_PATH,
            {"from_urn": self.actor_urn, "to_urn": to_urn, "topic": str(topic), "payload": dict(payload)},
        )

    def offer(self, job_id: str, hosts: Sequence[str], reason: str) -> Mapping[str, Any]:
        return self._post(
            OFFER_PATH,
            {"job_id": str(job_id), "hosts": [str(host) for host in hosts], "reason": reason},
        )

    def purge_jobs(self, job_ids: Sequence[str], reason: str) -> Mapping[str, Any]:
        """Delete these TERMINAL rows by explicit id (``hive.cp.bus_retention``; not a :class:`BusClient` member)."""
        from hive.cp import gates  # local: the one purge contract

        path, body = gates.purge_request("retention_purge", [str(j) for j in job_ids], reason)
        return self._post(path, body)

    def request_host_maintenance(
        self, host: str, *, reap: bool = False, drain: bool = False, reason: str = ""
    ) -> Mapping[str, Any]:
        # the route the doctor's disk pass used; the worker honours the timestamps on its next heartbeat
        name = urllib.parse.quote(str(host or "").strip().lower(), safe="")
        return self._post(
            HOST_MAINTENANCE_PATH.format(host=name),
            {"reap": bool(reap), "drain": bool(drain), "reason": str(reason or "")[:200]},
            admin_tier=True,
        )

    def convert_pin(self, job_id: str, reason: str) -> Mapping[str, Any]:
        # ``apply_pin_conversion`` on exactly this row; the bus records the conversion decision itself
        del reason  # the route takes no reason; the control plane's decision row carries it
        return self._post(PINS_CONVERT_PATH, {"apply": True, "job_ids": [str(job_id)], "limit": 1})
