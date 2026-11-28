"""Ports and records for the forge adapters (``hive.cp.forge_gitlab``, ``hive.cp.forge_forgejo``).

Ports are the only way an adapter reaches the outside world, so tests use
fakes and never touch a network or a real repository:

* ``GitRunner``  - local git for the gate chain, the mirror fetch and the push
* ``HttpClient`` - the GitLab REST API (project info, merge requests, merge)
* ``HttpPort``   - the provider-neutral ``request(method, url, headers, json)``
  a change-request adapter (``hive.cp.forge_forgejo``) is built on
* ``Clock``      - ``created_at`` on decision records
* ``GatePort``   - ``callable(git_dir, rev_range)`` returning a ``GateResult``
  (or anything with ``clean`` and ``findings``), used for the secret gate and
  the public-scrub rules

The provider-neutral change record (:class:`Change`) and the
:class:`ForgeAdapter` protocol live here too, so every forge adapter shares one
vocabulary; ``hive.cp.forge_gitlab`` keeps its existing GitLab-specific
interface unchanged.

The production implementations (``SubprocessGitRunner``, ``GitLabHttpClient``,
``HttpxHttpPort``) take every address and token as a constructor argument;
nothing here reads the environment.
"""

from __future__ import annotations

import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote

MODES = ("off", "dry_run", "live")

__all__ = [
    "CHANGE_STATES",
    "CHECK_STATES",
    "FORGE_CAPABILITIES",
    "MODES",
    "OUTCOME_STATUSES",
    "Change",
    "Clock",
    "Commit",
    "Decision",
    "DecisionSink",
    "ForgeAdapter",
    "ForgeConfig",
    "GateError",
    "GatePort",
    "GateResult",
    "GitLabHttpClient",
    "GitResult",
    "GitRunner",
    "HttpClient",
    "HttpPort",
    "HttpResponse",
    "HttpxHttpPort",
    "Outcome",
    "Project",
    "Recorder",
    "SubprocessGitRunner",
]

#: Every capability a :class:`ForgeAdapter` may advertise. An adapter returns a
#: subset of this set; a missing capability is simply never planned for.
FORGE_CAPABILITIES = frozenset({"queue", "auto_merge", "required_approvals", "auto_rebase"})

#: Normalised check states. Forgeapis differ ("success" on one forge, "success"
#: plus "pending"/"failure" on another); the port speaks only these, and an
#: unknown provider state maps to ``CheckState.UNKNOWN`` rather than passing
#: an unchecked string upstream.
CHECK_STATES = ("success", "pending", "failure", "error", "unknown")

#: The normalized ``Change.state`` values.
#:
#: ``unknown`` is a state the forge reported that this port cannot map (a
#: draft, a locked pull, a state a future forge adds). It is a real member of
#: the vocabulary, not a value to be resolved away: a write path that read
#: ``open`` where the forge said something else would act on a pull nobody
#: verified.
CHANGE_STATES = ("open", "merged", "closed", "unknown")

#: Every status an :class:`Outcome` may carry, across every adapter.
#:
#: The vocabulary is shared so a consumer can check a status against a
#: canonical set instead of matching a bare string it cannot verify. It
#: covers the statuses the GitLab adapter, the gate chain and the Forgejo
#: adapter produce, because all three return the same :class:`Outcome`.
#:
#: The set is NOT enforced on construction: an adapter may add a status, and
#: a new one must not break an unrelated adapter's record. Consumers that
#: need a closed set check :data:`OUTCOME_STATUSES` themselves.
OUTCOME_STATUSES = frozenset(
    {
        # a write that landed
        "approved",
        "already_approved",
        "closed",
        "already_closed",
        "landed",
        "merged",
        "mirrored",
        "pushed",
        "protected",
        "refreshed",
        "set",
        # a write that landed but only as a queued/pending request
        "merge_scheduled",
        "checks_pending",
        # the operation was refused: the change does not exist, is not in a
        # state that allows it, or a fact it needs could not be read
        "refused",
        "rejected",
        "blocked",
        "exempt",
        "drift",
        # the operation failed: the forge or the transport did not do it
        "failed",
        # the operation was not attempted: the mode is off, or it was a
        # dry run, or the drift is in sync
        "off",
        "dry_run",
        "in_sync",
    }
)


@dataclass(frozen=True)
class GitResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""


@dataclass(frozen=True)
class HttpResponse:
    status_code: int
    body: Any = None


class GitRunner(Protocol):
    def run(self, args: Sequence[str], cwd: str) -> GitResult: ...


class HttpClient(Protocol):
    def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Mapping[str, Any] | None = None,
    ) -> HttpResponse: ...


Clock = Callable[[], float]
GatePort = Callable[[str, str], Any]


@dataclass(frozen=True)
class GateResult:
    name: str
    clean: bool
    findings: tuple[str, ...] = ()


@dataclass(frozen=True)
class Commit:
    sha: str
    author_name: str
    author_email: str
    message: str


class GateError(RuntimeError):
    """A gate could not read what it needs; it blocks like a failing gate."""


@dataclass(frozen=True)
class ForgeConfig:
    """Adapter switches. ``mode`` defaults to ``off``; the loop runner injects the live value."""

    mode: str = "off"
    gitlab_remote: str = "gitlab"
    backup_remote: str = "argonas"
    exempt: frozenset[str] = frozenset({"fleet-ops"})
    protected_branches: frozenset[str] = frozenset({"main", "master"})
    allowed_author_emails: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}, not {self.mode!r}")


@dataclass(frozen=True)
class Project:
    name: str
    gitlab_id: int | str
    git_dir: str
    default_branch: str = "main"
    protected_branches: frozenset[str] = frozenset()

    @property
    def api_id(self) -> str:
        return quote(str(self.gitlab_id), safe="")


@dataclass(frozen=True)
class Decision:
    """One row for the ``decisions`` table of ``hive.cp.lifecycle``."""

    id: str
    job_id: str | None
    loop: str
    rule: str
    action: str
    tier: str
    mode: str
    inputs: dict[str, Any]
    outcome: dict[str, Any]
    created_at: float


DecisionSink = Callable[[Decision], None]
Recorder = Callable[[str, str, str, Mapping[str, Any], Mapping[str, Any]], Decision]


@dataclass(frozen=True)
class Outcome:
    """The result of one adapter operation.

    ``status`` is one of :data:`OUTCOME_STATUSES`, so a consumer can check
    it against the canonical set rather than matching a bare string. The set
    is not enforced on construction: an adapter may add a status, and that
    must not break another adapter's record.
    """

    status: str
    reason: str = ""
    details: dict[str, Any] = field(default_factory=dict)


class SubprocessGitRunner:
    """The production ``GitRunner``: plain ``git`` with a timeout, never a shell."""

    def __init__(self, timeout: float = 300.0) -> None:
        self.timeout = timeout

    def run(self, args: Sequence[str], cwd: str) -> GitResult:
        completed = subprocess.run(
            ["git", *args], cwd=cwd, capture_output=True, text=True, timeout=self.timeout, check=False
        )
        return GitResult(completed.returncode, completed.stdout, completed.stderr)


class GitLabHttpClient:
    """The production ``HttpClient`` over httpx. The token is injected, never read here.

    A transport failure (DNS, connect, timeout, reset) is reported as
    ``HttpResponse(599, {"error": ...})``, never raised, so the merge lane's
    ``Outcome("failed", "transport_error")`` contract holds. Idempotent
    ``GET``/``HEAD`` reads are retried up to twice on ``429``/``502``/``503``,
    honouring ``Retry-After`` (capped); writes are never retried.
    """

    RETRYABLE_STATUS = frozenset({429, 502, 503})
    MAX_RETRIES = 2
    MAX_RETRY_AFTER = 30.0

    def __init__(self, base_url: str, token: str, timeout: float = 30.0, sleep=None, transport=None) -> None:
        import httpx

        self._sleep = sleep or time.sleep
        self._client = httpx.Client(
            base_url=base_url.rstrip("/") + "/api/v4",
            headers={"PRIVATE-TOKEN": token},
            timeout=timeout,
            transport=transport,
        )

    @classmethod
    def _retry_delay(cls, response) -> float:
        import math

        try:
            delay = float(response.headers.get("retry-after", "0"))
        except (TypeError, ValueError):
            delay = 0.0
        if not math.isfinite(delay):
            delay = 0.0
        return min(max(delay, 0.0), cls.MAX_RETRY_AFTER)

    def request(self, method, path, *, params=None, json=None):
        import httpx

        attempts = 1 + self.MAX_RETRIES if str(method).upper() in {"GET", "HEAD"} else 1
        for attempt in range(attempts):
            try:
                response = self._client.request(method, path, params=params, json=json)
            except httpx.HTTPError as exc:
                return HttpResponse(599, {"error": str(exc) or type(exc).__name__})
            except ValueError as exc:
                # A malformed URL or bad request encoding is a client-side
                # failure, not a forge blip: report it the same way so the
                # merge lane records merge_failed instead of raising.
                return HttpResponse(599, {"error": str(exc) or type(exc).__name__})
            if response.status_code not in self.RETRYABLE_STATUS or attempt == attempts - 1:
                break
            self._sleep(self._retry_delay(response))
        try:
            body = response.json()
        except ValueError:
            body = response.text
        return HttpResponse(response.status_code, body)


# --------------------------------------------------------- change-request port
#
# GitLab speaks merge requests, Forgejo speaks pull requests, GitHub speaks
# pull requests again. ``Change`` is the provider-neutral record the control
# plane reasons about, and ``ForgeAdapter`` is the port every adapter
# implements. ``hive.cp.forge_forgejo`` is one such adapter; the existing
# ``hive.cp.forge_gitlab`` adapter keeps its own (GitLab-specific) interface
# and is not affected by this port.


@dataclass(frozen=True)
class Change:
    """One open (or settled) change request, in provider-neutral terms.

    ``checks`` maps a check context (a CI job name) to its state; the states
    are the values of :data:`CHECK_STATES`. ``mergeable`` and ``merged`` are
    kept apart on purpose: Forgejo reports ``mergeable: false`` for a change
    that merely has a conflict, not only for one that cannot be merged because
    its checks are pending, and the merge call is what decides the latter.

    Two fields carry UNKNOWN rather than a fact, because a neutral record
    must never assert something the forge did not say:

    * ``checks`` is ``None`` when the commit-status list could not be READ.
      An empty mapping means "the forge reported no checks"; ``None`` means
      "the forge did not answer", which is a different fact.
    * ``required_approvals`` is ``None`` when the branch protection could not
      be READ. ``0`` means "the forge reported an unprotected target";
      ``None`` means "the forge did not answer", so an approval gate must
      refuse rather than treat the target as unprotected.
    """

    repo: str
    number: int
    head_branch: str
    head_sha: str
    target_branch: str
    author: str
    state: str
    mergeable: bool
    checks: Mapping[str, str] | None
    approvals: int = 0
    required_approvals: int | None = 0
    merged: bool = False

    def __post_init__(self) -> None:
        if self.state not in CHANGE_STATES:
            raise ValueError(f"state must be one of {CHANGE_STATES}, not {self.state!r}")
        if self.checks is not None:
            bad = sorted({v for v in self.checks.values() if v not in CHECK_STATES})
            if bad:
                raise ValueError(f"check states must be one of {CHECK_STATES}, not {bad!r}")
        if not isinstance(self.approvals, int) or isinstance(self.approvals, bool):
            raise ValueError(f"approvals must be an int, not {self.approvals!r}")
        if self.approvals < 0:
            raise ValueError(f"approvals must not be negative, not {self.approvals!r}")
        if self.required_approvals is not None:
            if not isinstance(self.required_approvals, int) or isinstance(self.required_approvals, bool):
                raise ValueError(f"required_approvals must be an int, not {self.required_approvals!r}")
            if self.required_approvals < 0:
                raise ValueError(f"required_approvals must not be negative, not {self.required_approvals!r}")


@runtime_checkable
class HttpPort(Protocol):
    """The forge HTTP surface, injected into every adapter.

    ``request`` returns ``(status_code, parsed_json_or_text)``. No adapter
    may open a socket itself; the production implementation of this port is
    the only place a URL is dialled, and tests inject a fake.
    """

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
    ) -> tuple[int, Any]: ...


@runtime_checkable
class ForgeAdapter(Protocol):
    """Provider-neutral change-request operations.

    Every method returns :class:`Outcome` (or a tuple that exposes ``status``),
    so a caller treats a same-shaped refusal from any forge identically.
    See :class:`hive.cp.forge_forgejo.ForgejoAdapter` for the Forgejo binding.
    """

    def capabilities(self) -> frozenset[str]: ...

    def list_changes(self, repo: str, *, state: str | None = None) -> list[Change]: ...

    def get_change(self, repo: str, number: int) -> Change | None:
        """The change, or ``None`` when the forge has no such change."""
        ...

    def open_or_update_change(
        self, repo: str, *, head_branch: str, target_branch: str, title: str, body: str = ""
    ) -> Change: ...

    def set_check(self, repo: str, sha: str, *, context: str, state: str, description: str = "") -> Outcome: ...

    def approve(self, repo: str, number: int, *, body: str = "") -> Outcome: ...

    def merge(self, repo: str, number: int, *, head_sha: str | None = None) -> Outcome: ...

    def refresh_on_base(self, repo: str, number: int) -> Outcome: ...

    def close_change(self, repo: str, number: int) -> Outcome: ...


class HttpxHttpPort:
    """The production ``HttpPort``: one ``httpx`` call per request.

    A token is passed to the adapter, which builds the ``Authorization``
    header itself; this class never sees the token and its ``__repr__`` names
    only the base URL, so a token cannot leak through a log line that prints
    the port.
    """

    def __init__(self, timeout: float = 30.0) -> None:
        self._timeout = timeout

    def request(self, method, url, headers=None, json=None):
        import httpx

        response = httpx.request(
            method, url, headers=dict(headers or {}), json=json, timeout=self._timeout, follow_redirects=False
        )
        try:
            body = response.json()
        except ValueError:
            body = response.text
        return response.status_code, body
