"""Forgejo change-request adapter: the FORGEJO binding of ``ForgeAdapter``.

The control plane reasons about :class:`hive.cp.forge_ports.Change` records;
this module is the one place that speaks Forgejo's REST API (verified against
Forgejo 17.0.1). Everything goes through the injected
:class:`hive.cp.forge_ports.HttpPort`, so this module imports no HTTP library
and opens no socket: ``base_url`` and the token are constructor arguments and
nothing here reads the environment.

The rules that make it safe to run unattended:

* **Never force.** ``refresh_on_base`` asks Forgejo for its own rebase update;
  no merge call, no refspec and no git command here can rewrite history.
* **405 on merge is not an error.** Forgejo answers ``405 Not all required
  status checks successful`` when a merge is attempted before its checks are
  green. That is ``checks_pending`` -- wait and try again -- not a failure.
* **A merge is scheduled, not performed.** Every merge is sent with
  ``merge_when_checks_succeed: true``, so a 2xx answer means the merge is
  queued (``merge_scheduled``); the caller confirms with ``get_change``'s
  ``merged`` flag rather than assuming the branch moved.
* **A change that does not exist is ``None``**, never a blank ``Change``: an
  empty sentinel is indistinguishable from a real change with unread fields.
* **A failed read is never a fact.** A change read that fails, a branch
  protection that cannot be read and a status list that cannot be read are
  reported as ``None`` -- not as an empty change, not as zero approvals and
  not as an empty check set. A gate that trusted a fabricated zero would
  approve or merge exactly what it exists to hold back.
* **An unmappable state stays ``unknown``.** A draft or locked pull is not
  an active change, so the write paths refuse it instead of reading it as
  ``open``.
* **The token never appears in a message or a repr.** Every ``Outcome`` the
  adapter builds is scrubbed by :meth:`ForgejoAdapter.redact`, the
  ``Authorization`` header is built from the token source at request time, and
  ``__repr__`` shows only ``base_url`` and ``owner`` -- it holds nothing that
  could carry a token, so it needs no scrub.

States are mapped to the neutral vocabulary of ``forge_ports``:

* pull ``state``: ``open`` -> ``open``, ``closed`` + ``merged`` -> ``merged``,
  ``closed`` -> ``closed``;
* a commit status ``pending``/``running`` -> ``pending``, ``success`` ->
  ``success``, ``failure`` -> ``failure``, ``error`` -> ``error``, anything
  else -> ``unknown`` (the neutral value, never the provider's own spelling).

Writing goes the other way through :data:`PROVIDER_CHECK_STATE`, so
``set_check`` accepts a neutral state (or a Forgejo one) and rejects anything
neither vocabulary knows instead of posting an invented status.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import quote

from hive.cp.forge_ports import FORGE_CAPABILITIES, Change, HttpPort, Outcome

__all__ = ["ForgejoAdapter", "REDACTED", "map_change_state", "map_check_state"]

#: What a redacted token is replaced with.
REDACTED = "<redacted>"

#: Forgejo commit-status state -> neutral check state (the READ direction).
#: Forgejo has no distinct "error" status; a failed build is ``failure``.
CHECK_STATE_MAP: Mapping[str, str] = {
    "pending": "pending",
    "running": "pending",
    "success": "success",
    "failure": "failure",
    "error": "error",
}

#: Neutral check state -> the Forgejo commit-status state (the WRITE direction).
#: Every value of ``CHECK_STATES`` except ``unknown`` has an entry, so a caller
#: passing a neutral state is never rejected for spelling; ``unknown`` is
#: deliberately absent -- it is not a status Forgejo accepts.
PROVIDER_CHECK_STATE: Mapping[str, str] = {
    "success": "success",
    "pending": "pending",
    "failure": "failure",
    "error": "error",
}

#: Forgejo states that mean "this change will never merge through this port".
SETTLED_STATES = frozenset({"merged", "closed"})

#: States of a change that is still LIVE: it exists for the pair and has not
#: been settled. ``unknown`` is live because it means the forge reported a
#: state this port cannot map (a draft, a locked pull) -- the pull exists, so
#: a second one must not be opened for the same pair.
LIVE_STATES = frozenset({"open", "unknown"})

#: Sentinel for "the branch protection has not been read yet". It is NOT
#: ``None``: ``None`` is the fact "the protection could not be read", and the
#: two must not be the same value.
_UNREAD = object()


def _as_int(value: Any) -> int:
    """A count from a forge body, never an exception: a bad value counts as 0."""
    try:
        return int(value or 0)
    except Exception:
        return 0


def map_check_state(state: str | None) -> str:
    """Neutralise one Forgejo commit-status state; an unknown state is ``unknown``."""
    if not state:
        return "unknown"
    return CHECK_STATE_MAP.get(str(state).lower(), "unknown")


def map_change_state(*, state: str | None, merged: bool) -> str:
    """``(state, merged)`` from a Forgejo pull request -> a neutral state.

    Returns one of ``CHANGE_STATES``, or ``"unknown"`` when Forgejo reports a
    state this port has no neutral equivalent for (a draft, a locked PR, a
    state added by a future Forgejo). Returning ``"open"`` for those would
    silently assert a fact nobody read, and a caller comparing states would
    treat an unreadable pull as an active one.
    """
    raw = (state or "").lower()
    if merged or raw == "merged":
        return "merged"
    if raw == "closed":
        return "closed"
    if raw == "open":
        return "open"
    return "unknown"


class ForgejoAdapter:
    """``ForgeAdapter`` over Forgejo 17.x REST, with an injected HTTP port."""

    def __init__(
        self,
        base_url: str,
        owner: str,
        http: HttpPort,
        token_source: Callable[[], str] | str,
        *,
        clock: Callable[[], float] | None = None,
        state_filter: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.owner = owner
        self.http = http
        self._token_source = token_source
        self._clock = clock
        #: ``all`` when a caller wants settled changes listed too; Forgejo's own
        #: default (``open``) otherwise. ``mergeable`` (long-running) is opt-in
        #: per call because it makes the server compute the merge.
        self._state_filter = state_filter

    # -- plumbing ----------------------------------------------------------

    def token(self) -> str:
        """The current token; re-read on every call so a rotation takes effect."""
        if callable(self._token_source):
            return str(self._token_source())
        return str(self._token_source)

    def redact(self, text: str) -> str:
        """Replace every occurrence of the token in ``text``.

        Called on every message this adapter can return or embed in an
        ``Outcome``, so a server error that echoes the request can never
        carry the token back to a log or the dashboard.
        """
        token = self.token()
        if token:
            text = text.replace(token, REDACTED)
        return text

    def __repr__(self) -> str:
        return f"{type(self).__name__}(base_url={self.base_url!r}, owner={self.owner!r})"

    def _url(self, path: str) -> str:
        return f"{self.base_url}/api/v1{path}"

    def _repo_path(self, repo: str) -> str:
        return f"/repos/{quote(self.owner, safe='')}/{quote(repo, safe='')}"

    def _request(self, method: str, path: str, *, body: Any = None) -> tuple[int, Any]:
        # One token read per request: the value that authorises the call is the
        # value that redaction scrubs, even while a rotation is in flight.
        headers = {
            "Authorization": f"token {self.token()}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        status, payload = self.http.request(method, self._url(path), headers=headers, json=body)
        return status, payload

    def _body_text(self, payload: Any) -> str:
        """A bounded, redacted description of an error body for an ``Outcome``.

        Redaction runs on the WHOLE body and the redacted result is truncated.
        Truncating first would cut a token that straddles the boundary and keep
        the surviving fragment outside :meth:`redact`'s reach, leaking part of
        the secret into the reason.
        """
        if isinstance(payload, Mapping):
            message = payload.get("message") or payload.get("error") or ""
            return self.redact(str(message))[:200]
        return self.redact(str(payload))[:200]

    def _outcome(self, status: str, reason: str = "", **details: Any) -> Outcome:
        """An ``Outcome`` whose reason and details are all redacted."""
        clean = {key: self.redact(value) if isinstance(value, str) else value for key, value in details.items()}
        return Outcome(status, self.redact(reason), clean)

    def _failed(self, operation: str, status_code: int, payload: Any) -> Outcome:
        return self._outcome(
            "failed", f"{operation} returned {status_code}: {self._body_text(payload)}", http_status=status_code
        )

    # -- capability advertisement ------------------------------------------

    def capabilities(self) -> frozenset[str]:
        """Forgejo can queue, auto-merge, require approvals and rebase on a new base."""
        return FORGE_CAPABILITIES

    def _required_approvals(self, repo: str, target_branch: str) -> int | None:
        """``required_approvals`` of the target's branch protection.

        ``None`` means the protection could NOT be read -- a transport error
        or any non-200 that is not a plain "no such protection". That is a
        different fact from ``0`` ("the forge reported an unprotected
        target"), and the two must not be confused: a failed read that
        silently became ``0`` would downgrade a protected branch to
        unprotected, and an approval gate that trusts ``0`` would then let
        an under-approved change through.

        The branch name is the LAST path segment of the protection URL, so it is
        percent-encoded whole: ``safe=''`` turns the ``/`` in ``feature/foo``
        into ``%2F``. With the default ``safe='/'`` the slash survives and the
        request addresses ``.../branch_protections/feature/foo``, a path Forgejo
        does not route -- a slash branch would silently read as unprotected.
        """
        branch_segment = quote(target_branch, safe="")
        status, payload = self._request("GET", f"{self._repo_path(repo)}/branch_protections/{branch_segment}")
        if status == 404:
            # The forge answered "no protection on this branch": genuinely
            # unprotected, which is a count of zero.
            return 0
        if status != 200 or not isinstance(payload, Mapping):
            return None
        try:
            return int(payload.get("required_approvals") or 0)
        except (TypeError, ValueError):
            return None

    def _checks(self, repo: str, sha: str) -> dict[str, str] | None:
        """Latest state per context for one commit, as neutral check states.

        ``None`` means the status list could NOT be read. An empty mapping
        means the forge reported no checks at all; ``None`` means it did not
        answer, and a caller must not read the second as the first.
        """
        if not sha:
            return {}
        status, payload = self._request("GET", f"{self._repo_path(repo)}/commits/{quote(sha)}/statuses")
        if status != 200 or not isinstance(payload, list):
            return None
        checks: dict[str, str] = {}
        for entry in payload:
            if not isinstance(entry, Mapping):
                continue
            context = str(entry.get("context") or "").strip()
            if not context:
                continue
            # Forgejo lists newest first; the first entry for a context wins.
            checks.setdefault(context, map_check_state(entry.get("status")))
        return checks

    # -- mapping -----------------------------------------------------------

    def to_change(self, repo: str, raw: Mapping[str, Any], *, required_approvals: Any = _UNREAD) -> Change:
        """Map one Forgejo pull-request object to a :class:`Change` (checks fetched separately).

        ``required_approvals`` is passed in when the caller already read the
        branch protection (a listing reads it once per target branch). The
        default :data:`_UNREAD` means "not read yet", so the protection is read
        here; an explicit ``None`` means "the protection could not be read" and
        is carried through to the record as ``None``.
        """
        head = raw.get("head") if isinstance(raw.get("head"), Mapping) else {}
        base = raw.get("base") if isinstance(raw.get("base"), Mapping) else {}
        user = raw.get("user") if isinstance(raw.get("user"), Mapping) else {}
        head_sha = str(head.get("sha") or "")
        merged = bool(raw.get("merged"))
        number = _as_int(raw.get("number"))
        target = str(base.get("ref") or "")
        if required_approvals is _UNREAD:
            required_approvals = self._required_approvals(repo, target)
        return Change(
            repo=repo,
            number=number,
            head_branch=str(head.get("ref") or ""),
            head_sha=head_sha,
            target_branch=target,
            author=str(user.get("login") or user.get("username") or ""),
            # The state is reported as the forge stated it. A state this port
            # cannot map stays ``unknown`` (a member of ``CHANGE_STATES``): a
            # draft or locked pull must not be read as an active one, and a
            # write path that acts on it would act on a pull nobody verified.
            state=map_change_state(state=raw.get("state"), merged=merged),
            mergeable=bool(raw.get("mergeable")),
            checks=self._checks(repo, head_sha),
            approvals=_as_int(raw.get("approvals")),
            required_approvals=required_approvals,
            merged=merged,
        )

    def _get_raw(self, repo: str, number: int) -> tuple[int, Any]:
        return self._request("GET", f"{self._repo_path(repo)}/pulls/{number}")

    def _require_open(self, repo: str, number: int) -> tuple[Change | None, Outcome | None]:
        """``(change, None)`` for an open change, else ``(None, refusal)``.

        A change the forge cannot produce is a refusal, never a blank
        ``Change``: a sentinel with empty fields is indistinguishable from a
        real change whose fields failed to parse, and a caller that merges on
        one would be acting on nothing.
        """
        current = self.get_change(repo, number)
        if current is None:
            return None, self._outcome("refused", "change_not_found", number=number)
        if current.state != "open":
            # A state the port cannot map is ``unknown``: the write paths
            # refuse it rather than guess that it is an active change.
            return None, self._outcome("refused", f"change {number} is {current.state}", number=number)
        return current, None

    # -- read operations ---------------------------------------------------

    #: How many changes one listing page holds. Forgejo's own default is 50,
    #: and it silently truncates a longer listing, so the page size is asked
    #: for explicitly and the pages are walked.
    PAGE_SIZE = 50

    def _list_pages(self, repo: str, *, state: str) -> list[Mapping[str, Any]]:
        """Every change of a repo, walking the pages.

        A single un-paginated listing returns only the forge's default page
        (50), so a repo with more open changes than that silently loses the
        rest -- and a lookup that missed an existing change would open a
        duplicate for it. The pages are walked until one comes back short.

        A page that FAILS raises: a truncated listing that reads as "no such
        change" is exactly how a duplicate pull gets opened.
        """
        collected: list[Mapping[str, Any]] = []
        page = 1
        while True:
            status, payload = self._request(
                "GET",
                f"{self._repo_path(repo)}/pulls?state={quote(state)}&limit={self.PAGE_SIZE}&page={page}",
            )
            if status != 200 or not isinstance(payload, list):
                raise ForgejoRequestError(self._failed("list_changes", status, payload))
            collected.extend(entry for entry in payload if isinstance(entry, Mapping))
            if len(payload) < self.PAGE_SIZE:
                return collected
            page += 1

    def list_changes(self, repo: str, *, state: str | None = None) -> list[Change]:
        """Open changes of a repo (``state='all'`` lists settled ones too).

        ``mergeable`` is not asked for: Forgejo computes the merge for it, and
        a listing does not need that. Use :meth:`get_change` when it matters.
        """
        filter_state = state or self._state_filter or "open"
        payload = self._list_pages(repo, state=filter_state)
        # One protection read per DISTINCT target branch, so a listing costs
        # M+1 requests for M distinct targets rather than N+1 for N changes
        # (a repo listing 20 changes into 2 branches costs 3 protection reads,
        # not 21 -- plus one commit-status read per change, which the change
        # record needs and which is not avoidable).
        # Forgejo has no batch protection read, so M+1 is the floor here.
        required_by_branch: dict[str, int | None] = {}
        changes = []
        for raw in payload:
            base = raw.get("base") if isinstance(raw.get("base"), Mapping) else {}
            target = str(base.get("ref") or "")
            if target not in required_by_branch:
                required_by_branch[target] = self._required_approvals(repo, target)
            changes.append(self.to_change(repo, raw, required_approvals=required_by_branch[target]))
        return changes

    def get_change(self, repo: str, number: int) -> Change | None:
        """The change as the forge sees it now, ``mergeable`` included.

        ``None`` means the change could NOT be read: the forge has no such
        change (404), the read failed, or the body was not a change object.
        It is deliberately NOT a blank ``Change``: an empty sentinel carries a
        number and nothing else, which a caller could mistake for a real
        change with an unread head. Every other method here turns the
        ``None`` into a ``refused`` Outcome.

        The status decides, not the body's type: a JSON error body is a
        ``Mapping`` too, so a 500 with ``{"message": ...}`` must not be
        mapped into a change with number 0 and an empty head.
        """
        status, payload = self._get_raw(repo, number)
        if status != 200:
            return None
        if not isinstance(payload, Mapping):
            return None
        return self.to_change(repo, payload)

    def _find_change(self, repo: str, *, head_branch: str, target_branch: str, states: frozenset[str]) -> Change | None:
        """The first change from ``head`` into ``target`` whose state is in ``states``.

        ``None`` when the pair has no change in any of ``states``.

        A listing that FAILED also reads as ``None``, and that is a real
        hazard: the caller cannot tell "no such pair" from "could not ask",
        and would then try to open a pull the forge may already have. The
        listing failure is therefore raised, not swallowed: a caller that
        wants to open a change must not create a duplicate because the
        listing was briefly unavailable.
        """
        payload = self._list_pages(repo, state="all")
        # One protection read per DISTINCT target branch, the same M+1
        # discipline :meth:`list_changes` uses: the find_* family must not
        # re-read the protection once per pull it inspects.
        required_by_branch: dict[str, int | None] = {}
        for raw in payload:
            if not isinstance(raw, Mapping):
                continue
            head = raw.get("head") if isinstance(raw.get("head"), Mapping) else {}
            base = raw.get("base") if isinstance(raw.get("base"), Mapping) else {}
            if str(head.get("ref") or "") != head_branch or str(base.get("ref") or "") != target_branch:
                continue
            target = str(base.get("ref") or "")
            if target not in required_by_branch:
                required_by_branch[target] = self._required_approvals(repo, target)
            change = self.to_change(repo, raw, required_approvals=required_by_branch[target])
            if change.state in states:
                return change
        return None

    def find_change(self, repo: str, *, head_branch: str, target_branch: str) -> Change | None:
        """The OPEN change from ``head_branch`` into ``target_branch``, or None.

        Only an open change is ever returned, because that is what the name and
        the callers assume: a caller that finds one patches its title/body or
        approves it. A settled change is not an open one, so this lookup asks
        Forgejo for ``state=all`` (to see the whole pair) and then filters to
        ``open`` -- a merged or closed pull for the same pair is *not* a result
        here. Use :meth:`find_settled_change` or :meth:`find_any_change` for
        those.
        """
        return self._find_change(repo, head_branch=head_branch, target_branch=target_branch, states=frozenset({"open"}))

    def find_settled_change(self, repo: str, *, head_branch: str, target_branch: str) -> Change | None:
        """The merged or closed change for the pair, or None -- never an open one.

        This is the lookup :meth:`open_or_update_change` consults so it does not
        try to open a second pull for a pair Forgejo already has a settled pull
        for. Keeping it separate is what lets :meth:`find_change` mean exactly
        what it says.
        """
        return self._find_change(repo, head_branch=head_branch, target_branch=target_branch, states=SETTLED_STATES)

    def find_any_change(self, repo: str, *, head_branch: str, target_branch: str) -> Change | None:
        """The change for the pair in any state: open, merged or closed."""
        return self._find_change(
            repo,
            head_branch=head_branch,
            target_branch=target_branch,
            states=frozenset({"open"}) | SETTLED_STATES,
        )

    def find_live_change(self, repo: str, *, head_branch: str, target_branch: str) -> Change | None:
        """The change for the pair that still exists: ``open`` or ``unknown``.

        ``unknown`` counts as live because it means the forge reported a
        state this port cannot map (a draft, a locked pull): the pull is
        there, so a second one must not be opened for the same pair.
        """
        return self._find_change(
            repo,
            head_branch=head_branch,
            target_branch=target_branch,
            states=LIVE_STATES,
        )

    # -- write operations --------------------------------------------------

    def open_or_update_change(
        self, repo: str, *, head_branch: str, target_branch: str, title: str, body: str = ""
    ) -> Change:
        """Open a change, or update the title/body of the open one (idempotent).

        Calling it twice with the same arguments performs no second create:
        the second call PATCHes the existing change instead.

        A pair that already has a *settled* change (merged or closed) is reused,
        not reopened: Forgejo refuses a second pull for the same pair, and
        re-opening a merged one is never what a caller wants. That lookup is
        :meth:`find_settled_change`, kept separate from :meth:`find_change` so
        the latter never reports a settled pull as open.

        The title/body the caller passed ARE applied to a settled change too:
        the change is still open for a title/body edit (a merged pull can be
        re-titled), and handing back a change whose title was never sent
        would tell the caller the update landed when it did not.
        """
        existing = self.find_change(repo, head_branch=head_branch, target_branch=target_branch)
        if existing is None:
            settled = self.find_settled_change(repo, head_branch=head_branch, target_branch=target_branch)
            if settled is not None:
                # Nothing to create: the pair already has its pull. The title
                # and body are still applied, so the caller gets the change it
                # asked for rather than one with a stale title.
                status, payload = self._request(
                    "PATCH", f"{self._repo_path(repo)}/pulls/{settled.number}", body={"title": title, "body": body}
                )
                if status == 200 and isinstance(payload, Mapping):
                    return self.to_change(repo, payload)
                raise ForgejoRequestError(self._failed("update_change", status, payload))
            # A pull for the pair that the forge reports in a state this port
            # cannot map (a draft, a locked pull) is still a pull: Forgejo
            # refuses a second one for the same pair, so it is updated rather
            # than duplicated.
            live = self.find_live_change(repo, head_branch=head_branch, target_branch=target_branch)
            if live is not None:
                status, payload = self._request(
                    "PATCH", f"{self._repo_path(repo)}/pulls/{live.number}", body={"title": title, "body": body}
                )
                if status == 200 and isinstance(payload, Mapping):
                    return self.to_change(repo, payload)
                raise ForgejoRequestError(self._failed("update_change", status, payload))
        if existing is not None:
            status, payload = self._request(
                "PATCH", f"{self._repo_path(repo)}/pulls/{existing.number}", body={"title": title, "body": body}
            )
            if status == 200 and isinstance(payload, Mapping):
                return self.to_change(repo, payload)
            # Returning ``existing`` here would hand back the PRE-update change
            # and let the caller believe the title/body landed. The change does
            # exist but was not updated, so this is the same cannot-deliver
            # failure as a create, and it surfaces the same way.
            raise ForgejoRequestError(self._failed("update_change", status, payload))
        status, payload = self._request(
            "POST",
            f"{self._repo_path(repo)}/pulls",
            body={"head": head_branch, "base": target_branch, "title": title, "body": body},
        )
        if status not in (200, 201) or not isinstance(payload, Mapping):
            raise ForgejoRequestError(self._failed("open_change", status, payload))
        return self.to_change(repo, payload)

    def to_provider_check_state(self, state: str) -> str | None:
        """The Forgejo status to publish for ``state``; ``None`` when there is none.

        Accepts both vocabularies:

        * a neutral state (``success``/``pending``/``failure``/``error``) --
          the normal case, returned from :data:`PROVIDER_CHECK_STATE`;
        * a Forgejo spelling (``running``), which is normalised to neutral by
          :func:`map_check_state` and then rewritten (``running`` ->
          ``pending`` -> ``pending``).

        Anything neither vocabulary knows yields ``None``, so the caller is
        rejected instead of a status being invented.
        """
        neutral = map_check_state(state)
        if neutral == "unknown" and state in PROVIDER_CHECK_STATE:
            # ``map_check_state`` predates the write direction; a neutral state
            # it does not know is still valid to publish.
            neutral = state
        return PROVIDER_CHECK_STATE.get(neutral)

    def set_check(self, repo: str, sha: str, *, context: str, state: str, description: str = "") -> Outcome:
        """Publish a commit status. ``state`` is a neutral state (or a Forgejo one)."""
        provider_state = self.to_provider_check_state(state)
        if provider_state is None:
            return self._outcome("rejected", f"unknown check state {state!r}", context=context)
        # ``description`` is sent verbatim: it is the caller's data, and a
        # redaction pass over it would post "<redacted>" where the caller wrote
        # something else. Redaction belongs on the way OUT (Outcomes, reprs),
        # never on a request body.
        status, payload = self._request(
            "POST",
            f"{self._repo_path(repo)}/statuses/{quote(sha)}",
            body={"state": provider_state, "context": context, "description": description},
        )
        if status not in (200, 201):
            return self._failed("set_check", status, payload)
        return self._outcome("set", "", context=context, state=provider_state, sha=sha)

    def ensure_branch_protection(
        self,
        repo: str,
        branch: str,
        *,
        required_approvals: int = 0,
        status_check_contexts: tuple[str, ...] = (),
        enable_push: bool = True,
    ) -> Outcome:
        """Create the branch protection that makes ``required_approvals``/checks real."""
        body = {
            "branch_name": branch,
            "required_approvals": int(required_approvals),
            "enable_status_check": bool(status_check_contexts),
            "status_check_contexts": list(status_check_contexts),
            "enable_push": bool(enable_push),
        }
        status, payload = self._request("POST", f"{self._repo_path(repo)}/branch_protections", body=body)
        if status not in (200, 201):
            return self._failed("branch_protection", status, payload)
        return self._outcome("protected", "", branch=branch, required_approvals=int(required_approvals))

    def approve(self, repo: str, number: int, *, body: str = "") -> Outcome:
        """Submit an APPROVED review, once.

        Forgejo refuses a second review from the same user with an error; a
        caller re-driving an approval after a restart must not fail on that,
        so an existing approval is reported as ``already_approved``.

        An approval is only issued when the approval requirement was READ.
        If the branch protection could not be read, the requirement is
        unknown and the operation is refused: treating it as zero would
        approve a change that the gate was supposed to hold back.
        """
        current, refusal = self._require_open(repo, number)
        if refusal is not None:
            return refusal
        if current.required_approvals is None:
            return self._outcome(
                "refused",
                f"branch protection for {current.target_branch} could not be read",
                number=number,
            )
        if current.approvals >= max(1, current.required_approvals):
            return self._outcome("already_approved", "", number=number, approvals=current.approvals)
        status, payload = self._request(
            "POST",
            f"{self._repo_path(repo)}/pulls/{number}/reviews",
            # Sent verbatim, like the status description: a review body is the
            # caller's text, and redacting it would post "<redacted>" to the
            # forge in place of what was written. Redaction is for what we hand
            # back, never for a request.
            body={"event": "APPROVED", "body": body},
        )
        if status not in (200, 201):
            return self._failed("approve", status, payload)
        return self._outcome("approved", "", number=number)

    def _merge_body(self) -> dict[str, Any]:
        """The one merge request body. ``Do`` is never a force or a rebase variant."""
        return {"Do": "merge", "merge_when_checks_succeed": True}

    def merge(self, repo: str, number: int, *, head_sha: str | None = None) -> Outcome:
        """Schedule the merge with Forgejo, which lands it when the checks pass.

        Because every merge is sent with ``merge_when_checks_succeed: true``,
        a 2xx means ``merge_scheduled``: the pull request is NOT necessarily
        merged yet, and the caller confirms with :meth:`get_change` (its
        ``merged`` flag) on a later tick. A repeat call for a change that did
        merge reports ``merged``/``already`` without a second merge request.

        ``checks_pending`` (405, "Not all required status checks successful")
        is a wait state, not an error. ``refused`` covers a change that cannot
        be merged at all (``not_mergeable``) and a stale queue entry whose head
        moved (``head_moved``); ``change_not_found`` for an unknown number.
        """
        current = self.get_change(repo, number)
        if current is None:
            return self._outcome("refused", "change_not_found", number=number)
        if current.state == "merged" or current.merged:
            return self._outcome("merged", "", number=number, already=True)
        if current.state != "open":
            # ``unknown`` lands here too: the forge reported a state this
            # port cannot map (a draft, a locked pull), so the pull is not an
            # active change and must not be merged.
            return self._outcome("refused", f"change {number} is {current.state}", number=number)
        if head_sha and current.head_sha != head_sha:
            return self._outcome("refused", "head_moved", number=number, expected=head_sha, actual=current.head_sha)
        if not current.mergeable:
            return self._outcome("refused", "not_mergeable", number=number)
        status, payload = self._request(
            "POST", f"{self._repo_path(repo)}/pulls/{number}/merge", body=self._merge_body()
        )
        if status in (200, 201):
            # ``merge_when_checks_succeed`` is true, so Forgejo answers 201 for
            # a scheduled merge; 200 means it landed already. Rather than
            # bet on that split, ask the change: its ``merged`` flag is the
            # fact a caller relies on.
            #
            # A 404 here canNOT mean "not merged". The merge call succeeded, so
            # the pull existed a moment ago; the usual cause is that it merged
            # and the head branch was deleted (or the pull auto-closed). Reading
            # that as ``merged=False`` would report a scheduled merge for a
            # merge that already happened -- the exact race this read is meant
            # to close. A 2xx followed by "gone" is therefore reported as
            # merged, with ``gone=True`` so the caller knows the change can no
            # longer be read back.
            read_status, payload = self._get_raw(repo, number)
            gone = read_status == 404
            if gone:
                merged = True
            elif read_status != 200 or not isinstance(payload, Mapping):
                # A 2xx merge followed by a non-404 read-back failure is NOT a
                # scheduled merge: the merge call succeeded, so the pull exists
                # (or just merged). Reporting it as ``merge_scheduled`` would
                # make the caller retry a merge that already happened. Report
                # ``failed`` with the read-back status so the caller can
                # inspect the change on its next tick.
                return self._outcome(
                    "failed",
                    f"merge_read_back returned {read_status}: {self._body_text(payload)}",
                    http_status=read_status,
                    read_back_status=read_status,
                    merge_status=status,
                )
            else:
                merged = bool(payload.get("merged"))
            return self._outcome(
                "merged" if merged else "merge_scheduled",
                "",
                number=number,
                http_status=status,
                merged=merged,
                gone=gone,
            )
        if status == 405:
            return self._outcome(
                "checks_pending",
                "checks_pending",
                number=number,
                detail=self._body_text(payload),
            )
        return self._failed("merge", status, payload)

    def refresh_on_base(self, repo: str, number: int) -> Outcome:
        """Ask Forgejo to rebase the change onto its base (``style=rebase``).

        Never a git command and never a force: the server updates the branch.
        A 200 means the update started. A 409 is the conflict case the caller
        acts on; 404/422 mean the change cannot be refreshed at all. All are
        ``refused`` -- the difference is carried in the reason, so a caller can
        tell a rebase conflict from a change that is gone.
        """
        status, payload = self._request("POST", f"{self._repo_path(repo)}/pulls/{number}/update?style=rebase")
        if status == 200:
            return self._outcome("refreshed", "", number=number)
        if status == 409:
            return self._outcome(
                "refused", f"refresh conflict (409): {self._body_text(payload)}", number=number, conflict=True
            )
        if status in (404, 422):
            return self._outcome(
                "refused", f"refresh returned {status}: {self._body_text(payload)}", number=number, conflict=False
            )
        if status == 405:
            # The forge refused the METHOD, not this change: the pull-update
            # endpoint does not accept it (an old or misconfigured Forgejo).
            # That is a deployment problem the caller must see, and calling it
            # "refused" would invite it to retry or give up on a good change.
            return self._failed("refresh", status, payload)
        return self._failed("refresh", status, payload)

    def close_change(self, repo: str, number: int) -> Outcome:
        """Close without merging. Never deletes the branch, never force-updates it."""
        current = self.get_change(repo, number)
        if current is None:
            return self._outcome("refused", "change_not_found", number=number)
        if current.state == "closed":
            return self._outcome("already_closed", "", number=number)
        if current.state == "merged":
            return self._outcome("refused", f"change {number} is merged", number=number)
        if current.state != "open":
            # ``unknown`` lands here too: a state this port cannot map is not
            # an active change, so it is not closed on a guess.
            return self._outcome("refused", f"change {number} is {current.state}", number=number)
        status, payload = self._request("PATCH", f"{self._repo_path(repo)}/pulls/{number}", body={"state": "closed"})
        if status not in (200, 201):
            return self._failed("close_change", status, payload)
        return self._outcome("closed", "", number=number)


class ForgejoRequestError(RuntimeError):
    """A create that a caller must see: the change does not exist and could not be opened."""

    def __init__(self, outcome: Outcome) -> None:
        super().__init__(outcome.reason)
        self.outcome = outcome
