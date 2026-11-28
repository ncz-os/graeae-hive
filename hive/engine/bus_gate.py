"""The bus side of the contract: verify a review child's envelope and count or refuse.

``HIVE_ENGINE_GATE`` (default ``off``):

* ``off``      -- :func:`screen` returns the verdict untouched and records nothing
* ``dry_run``  -- the verdict is untouched; the check is written beside it as
                  ``result.review_envelope_check`` and tallied in a JSON counter file
                  (``HIVE_ENGINE_GATE_STATS``, default ``/var/lib/hive-bus/engine-gate.json``)
* ``enforce``  -- an unsigned or invalid envelope makes the verdict unusable (None), so a
                  review completes a row only with a valid signature, a head that matches
                  the delivered head and a named non-author-family model

Under ``enforce`` the reconcile also records the check on the review CHILD (``review_dispatch``), and the control plane and the
doctor read it (``hive.review_verdict.gate_refusal``): a child the gate refused never reaches a merge quorum. Lane-B rows are
never gated. The full list of what differs from before the staged rollout is in
``docs/control-plane/ENGINE-GATE-ENFORCE-ROLLOUT.md`` (top of the file and section 0).

Staged enforcement (the switches below default empty):

* ``HIVE_ENGINE_GATE_ENFORCE_SOURCES`` -- ``enforce`` applies only to the listed sources
  (``[kind:]host[/lane]``, ``*`` per part; e.g. ``zeroclaw:achilles/direct``; a ``/direct`` pattern covers the claimant
  host whatever lane its worker reports). A source outside the
  list is tally-only with a typed ``*_source_exempt`` reason. A source IN the list fails closed.
  A malformed list enforces everything (never silently exempts).
* ``HIVE_ENGINE_GATE_ENFORCE_CLASSES`` -- ``enforce`` applies only to the listed refusal classes
  (``stale_head``, ``no_envelope``, ...). Others are tally-only (``class_not_enforced``).
* ``HIVE_ENGINE_GATE_COMMENT_POLICY`` -- ``refuse`` (default) | ``accept`` | ``engine``: what to
  do when the reported verdict is zoder's ``comment`` and the signed engine word is
  approve/request_changes (the engine maps comment to one of them deterministically). ``engine`` acts only while
  ``HIVE_CP_COMMENT_AS_APPROVE`` is on (it is that rule under a second switch); otherwise it acts as ``refuse``.

A signed envelope whose head is not the head the row is judged at is a STALE review (the branch
moved), not a fraud signal: it has its own class (``stale_head``) and counter, and the reconcile
records it as typed evidence that asks for a re-review instead of "no usable verdict".

The worker's ``HIVE_DELIVERY_ENGINE=enforce`` is a separate switch (an alias of ``on``): it goes straight
from off to on, with no shadow step.

Pure except for the counter file; the one call site is the bus's review reconcile
(``hive/bus/domain/review_dispatch.py``), added as a two-line hook:

    verdict = bus_gate.screen(verdict, child_result, delivered_head=..., author_family=..., family_of=...)
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
import time
from collections.abc import Callable, Mapping
from pathlib import Path

from hive import review_verdict
from hive.core import lane_b
from hive.engine import envelope as env_mod

try:  # POSIX only; the tally lock is best effort and the gate never depends on it
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

GATE_ENV = "HIVE_ENGINE_GATE"
MIN_VERSION_ENV = "HIVE_ENGINE_MIN_VERSION"
MIN_HEAD_LEN = 7
VERSION_PREFIX = "hive-engine/"
#: verdict words that never need the head bound; any other word (``approved``, ``lgtm``, "") is treated as an approve
NON_APPROVE_WORDS = ("request_changes", "comment")
STATS_ENV = "HIVE_ENGINE_GATE_STATS"
DEFAULT_STATS = "/var/lib/hive-bus/engine-gate.json"
MODES = ("off", "dry_run", "enforce")
CHECK_FIELD = "review_envelope_check"

ENFORCE_SOURCES_ENV = "HIVE_ENGINE_GATE_ENFORCE_SOURCES"
ENFORCE_CLASSES_ENV = "HIVE_ENGINE_GATE_ENFORCE_CLASSES"
COMMENT_POLICY_ENV = "HIVE_ENGINE_GATE_COMMENT_POLICY"
DECISIONS_ENV = "HIVE_ENGINE_GATE_LOG"
COMMENT_POLICIES = ("refuse", "accept", "engine")
DECISIONS_MAX_BYTES = 16 * 1024 * 1024
UNKNOWN_SOURCE = "(unknown)"

# Intrinsic refusal classes: what is wrong with a review, independent of any enforcement setting.
CLASS_OK = "ok"
CLASS_NO_ENVELOPE = "no_envelope"
CLASS_BAD_SHAPE = "bad_shape"
CLASS_KEY_UNKNOWN = "key_unknown"
CLASS_BAD_SIGNATURE = "bad_signature"
CLASS_STALE_HEAD = "stale_head"
CLASS_HEAD_INVALID = "head_invalid"
CLASS_VERDICT_DISAGREEMENT = "verdict_disagreement"
CLASS_COMMENT_APPROVE = "comment_to_approve"
CLASS_COMMENT_REQUEST_CHANGES = "comment_to_request_changes"
CLASS_BINDING = "binding"
CLASS_ENGINE_VERSION = "engine_version"
CLASS_NO_MODEL = "no_model"
CLASS_FAMILY = "family"
#: classes whose refusal depends on HIVE_ENGINE_GATE_COMMENT_POLICY
POLICY_CLASSES = frozenset({CLASS_COMMENT_APPROVE, CLASS_COMMENT_REQUEST_CHANGES})
KNOWN_CLASSES = frozenset(
    {
        CLASS_NO_ENVELOPE,
        CLASS_BAD_SHAPE,
        CLASS_KEY_UNKNOWN,
        CLASS_BAD_SIGNATURE,
        CLASS_STALE_HEAD,
        CLASS_HEAD_INVALID,
        CLASS_VERDICT_DISAGREEMENT,
        CLASS_COMMENT_APPROVE,
        CLASS_COMMENT_REQUEST_CHANGES,
        CLASS_BINDING,
        CLASS_ENGINE_VERSION,
        CLASS_NO_MODEL,
        CLASS_FAMILY,
    }
)
_HEX = re.compile(r"^[0-9a-f]+$")
_TOKEN = re.compile(r"^[A-Za-z0-9_.()-]+$")


def mode(env: dict | None = None) -> str:
    env = os.environ if env is None else env
    value = str(env.get(GATE_ENV) or "off").strip().lower()
    return value if value in MODES else "off"


def _envelope_verdict_word(envelope) -> str:
    """The verdict word an envelope carries, or "" for any shape that is not a dict chain (never raises)."""
    sections = envelope.get("sections") if isinstance(envelope, dict) else None
    verdict = sections.get("verdict") if isinstance(sections, dict) else None
    word = verdict.get("verdict") if isinstance(verdict, dict) else None
    return str(word).strip().lower() if isinstance(word, str) else ""


def _non_approve(word: str) -> bool:
    """Whether ``word`` is a known non-approve verdict (``-`` and ``_`` are the same spelling)."""
    return word.replace("-", "_") in NON_APPROVE_WORDS


def _version_tuple(value) -> tuple[int, ...] | None:
    """``hive-engine/X.Y.Z`` (that exact prefix, or none) as a tuple of ints, or None when it is not dotted numbers."""
    text = str(value or "").strip()
    if text.startswith(VERSION_PREFIX):
        text = text[len(VERSION_PREFIX) :]
    elif "/" in text:
        return None
    parts = text.split(".")
    # a part is capped at 9 digits: int() of a longer one can raise (Python's digit limit) and no real version needs it
    if not text or not all(p.isascii() and p.isdigit() and len(p) <= 9 for p in parts):
        return None
    return tuple(int(p) for p in parts)


def _check_version(envelope: dict, floor) -> str:
    """The refusal reason when the envelope's engine_version is below ``floor`` or unreadable, else ''."""
    want = _version_tuple(floor)
    if want is None:
        return f"engine version floor {str(floor)[:40]!r} is not a dotted number"
    got_raw = (envelope.get(env_mod.RESULT_FIELD) or {}).get("engine_version")
    got = _version_tuple(got_raw)
    if got is None:
        return f"engine_version {str(got_raw)[:40]!r} is unparseable"
    width = max(len(got), len(want))
    if got + (0,) * (width - len(got)) < want + (0,) * (width - len(want)):
        return f"engine_version {got_raw} is below the floor {floor}"
    return ""


def comment_policy_configured(env: dict | None = None) -> str:
    """The ``HIVE_ENGINE_GATE_COMMENT_POLICY`` value as set: ``refuse`` (default) | ``accept`` | ``engine``."""
    env = os.environ if env is None else env
    value = str(env.get(COMMENT_POLICY_ENV) or "refuse").strip().lower()
    return value if value in COMMENT_POLICIES else "refuse"


def effective_comment_policy(value: str, env: dict | None = None) -> str:
    """``value`` as it acts: ``engine`` is honoured only while ``HIVE_CP_COMMENT_AS_APPROVE`` is on (else ``refuse``).

    ``engine`` rewrites zoder's ``comment`` to the engine's ``approve`` in the verdict the reconcile reads: that is the
    control plane's own comment-as-approve rule, which has its own switch (default off in prod). A second switch must
    not be able to turn it on, so the engine policy is tied to that flag with the same parse
    (``review_verdict.comment_as_approve_enabled``) and ignored (``refuse``) while the flag is unset.
    """
    if value == "engine" and not review_verdict.comment_as_approve_enabled(env):
        return "refuse"
    return value


def comment_policy(env: dict | None = None) -> str:
    """The comment policy in force: ``refuse`` (default) | ``accept`` | ``engine`` (only with the CP flag on)."""
    return effective_comment_policy(comment_policy_configured(env), env)


def _verdict_disagreement(envelope, verdict) -> dict:
    """``{}`` when the caller's verdict word equals the signed envelope's, else the typed disagreement.

    ``{"reason", "class", "reported", "engine"}``. The engine's word is always approve or request_changes:
    zoder's ``comment`` (non-blocking findings) is mapped by ``hive.engine.verdict.normalize`` to request_changes
    when a finding is critical/high and to approve otherwise, while the phase-1 reviewer record keeps the raw
    ``comment``. That one pair is its own class (``comment_to_*``) so a policy can accept it; every other
    difference (an unsigned approve over a signed request_changes) stays ``verdict_disagreement``.
    """
    if not isinstance(verdict, dict):
        return {}
    word = _envelope_verdict_word(envelope)
    claimed = verdict.get("verdict")
    claimed = claimed.strip().lower() if isinstance(claimed, str) else ""
    claimed_norm, word_norm = claimed.replace("-", "_"), word.replace("-", "_")
    if claimed_norm == word_norm:
        return {}
    reason = f"envelope verdict {word[:40]!r} differs from the reported verdict {claimed[:40]!r}"
    cls = CLASS_VERDICT_DISAGREEMENT
    if claimed_norm == "comment" and word_norm == "approve":
        cls = CLASS_COMMENT_APPROVE
    elif claimed_norm == "comment" and word_norm == "request_changes":
        cls = CLASS_COMMENT_REQUEST_CHANGES
    return {"reason": reason, "class": cls, "reported": claimed, "engine": word_norm}


_HEAD_REFUSAL = "envelope head_sha does not match the delivered head"


def _head_hook_answer(head_matches, envelope_head: str, delivered_head: str) -> dict:
    """Run the caller's head hook; only a literal ``True`` accepts (an awaitable is closed and refused). Never raises.

    A plain ``False`` is a stale head (the hook says the reviewed commit is not the delivered one); a raising or
    non-bool hook is a ``head_invalid`` refusal (nothing was decided).
    """
    try:
        result = head_matches(envelope_head, delivered_head)
    except Exception as exc:  # noqa: BLE001 - the hook never raises into the reconcile
        return {
            "valid": False,
            "reason": _HEAD_REFUSAL,
            "class": CLASS_HEAD_INVALID,
            "head_error": str(exc)[:200],
        }
    if result is True:
        return {}
    if result is False:
        return {
            "valid": False,
            "reason": _HEAD_REFUSAL,
            "class": CLASS_STALE_HEAD,
            "stale": True,
        }
    close = getattr(result, "close", None)
    if callable(close):
        with contextlib.suppress(Exception):  # best effort, the answer is already a refusal
            close()
    return {
        "valid": False,
        "reason": f"head_matches returned {type(result).__name__}, not True",
        "class": CLASS_HEAD_INVALID,
    }


def _verify_class(reason: str) -> str:
    """The class of a refusal ``verify_with_keys`` reported (no head check happens there any more)."""
    if reason == "no_envelope":
        return CLASS_NO_ENVELOPE
    if reason.startswith("bad_shape"):
        return CLASS_BAD_SHAPE
    if reason == "key_unknown":
        return CLASS_KEY_UNKNOWN
    return CLASS_BAD_SIGNATURE  # key_id mismatch or HMAC failure


def _refuse(answer: dict, cls: str, reason: str, **extra) -> None:
    answer.update(valid=False, reason=reason, **{"class": cls}, **extra)


def check(
    child_result: dict,
    *,
    keys: dict[str, bytes],
    delivered_head: str | None = None,
    author_family: str | None = None,
    family_of: Callable[[str], str | None] | None = None,
    expect_job_id: str | None = None,
    expect_repo: str | None = None,
    min_engine_version: str | None = None,
    head_matches: Callable[[str, str], bool] | None = None,
    env: dict | None = None,
    verdict: dict | None = None,
    comment_policy_value: str | None = None,
) -> dict:
    """Signature + head + binding + engine version + reviewer family, as one dict. Never raises.

    ``verdict`` (the caller's unsigned verdict) must name the same word as the signed envelope.
    The answer carries ``class`` (the intrinsic refusal class, ``ok`` when valid) and ``stale`` (True when a
    correctly signed approve names another head than the one the row is judged at: the branch moved, so the review
    is for an older head -- neither a verdict for the new head nor a fraud signal).

    ``expect_job_id`` / ``expect_repo`` refuse an envelope minted for another job or repo.
    ``min_engine_version`` (else ``HIVE_ENGINE_MIN_VERSION``) is a dotted-number floor.
    ``head_matches(envelope_head, delivered_head)`` replaces head equality for an approve verdict
    only (a verdict-only descendant of the reviewed head); the signature is still checked first.
    ``comment_policy_value`` (else ``HIVE_ENGINE_GATE_COMMENT_POLICY``) decides the ``comment_to_*`` classes.
    """
    envelope = child_result.get("review_envelope") if isinstance(child_result, dict) else None
    verdict_word = _envelope_verdict_word(envelope)
    # The head is bound for everything except a known non-approve word: an approval must cover the head the row is
    # judged at, while a request_changes of another commit (a fresh clone reviews the branch tip at claim time) is
    # still a real verdict that can complete nothing (first dry_run tally 2026-11-12: 2 of 3 post-fix mismatches).
    # The word is the signed envelope's, and screen() refuses a caller verdict that names another word.
    bind_head = delivered_head if not _non_approve(verdict_word) else None
    loose_head = head_matches is not None and bool(bind_head) and not _non_approve(verdict_word)
    # the head is compared below, AFTER the signature: a head that differs on a correctly signed envelope is a stale
    # review, which must not look like (or be tallied as) a bad signature
    answer = env_mod.verify_with_keys(envelope, keys, expect_head=None)
    answer["class"] = CLASS_OK if answer["valid"] else _verify_class(answer["reason"])
    answer["stale"] = False
    answer["envelope_head"] = str(envelope.get("head_sha") or "")[:40] if isinstance(envelope, dict) else None
    answer["expected_head"] = str(delivered_head or "")[:40] or None
    answer["head_bound"] = bool(bind_head)
    answer["family_ok"] = None
    answer["family_checked"] = False
    # A stale head is decided LAST: it is only recorded here, and every other check (verdict word, binding, engine version,
    # model, family) is still evaluated as if the head matched. Whatever fails there is the refusal, with its own class; a
    # review that passes all of them and has only a stale head is the only one ``screen()`` may grant ``pending`` to (the
    # expected-head window), and it carries the signed model and the family result either way.
    stale_head_reason = None
    if answer["valid"] and bind_head and not loose_head:
        envelope_head = str(envelope.get("head_sha") or "").strip().lower()
        if not env_mod.same_head(envelope_head, bind_head):
            sha_like = len(envelope_head) >= MIN_HEAD_LEN and bool(_HEX.match(envelope_head))
            if sha_like:
                stale_head_reason = _HEAD_REFUSAL
            else:
                _refuse(answer, CLASS_HEAD_INVALID, _HEAD_REFUSAL)
    elif not answer["valid"] and bind_head and not loose_head and isinstance(envelope, dict):
        # The signature (or the shape) already failed, so the head cannot be trusted either, but it still names another
        # commit than the one the row is judged at: that is a stale review whose refusal class is something else. Say so,
        # so a staged enforce of ``stale_head`` still refuses it.
        forged_head = str(envelope.get("head_sha") or "").strip().lower()
        if (
            len(forged_head) >= MIN_HEAD_LEN
            and _HEX.match(forged_head)
            and not env_mod.same_head(forged_head, bind_head)
        ):
            answer["stale_head_also"] = True
    if answer["valid"]:
        disagreement = _verdict_disagreement(envelope, verdict)
        if disagreement:
            answer["class"] = disagreement["class"]
            answer["reported_verdict"] = disagreement["reported"]
            answer["engine_verdict"] = disagreement["engine"]
            configured = comment_policy_value or comment_policy_configured(env)
            policy = effective_comment_policy(configured, env)
            if configured != policy:
                answer["comment_policy_ignored"] = configured
            if disagreement["class"] in POLICY_CLASSES and policy in (
                "accept",
                "engine",
            ):
                # the signed engine word is compatible with zoder's comment: the review stands. ``engine`` also
                # replaces the reported word with the engine's in the verdict the reconcile reads (screen()).
                answer["comment_policy"] = policy
                answer["verdict_rewrite"] = disagreement["engine"] if policy == "engine" else None
            else:
                answer.update(valid=False, reason=disagreement["reason"])
    if answer["valid"] and head_matches is not None and not delivered_head and not _non_approve(verdict_word):
        # an approve is never silently left unbound once the caller opted into the head seam
        _refuse(
            answer,
            CLASS_HEAD_INVALID,
            "approve verdict cannot be head-checked without a delivered head",
        )
    if answer["valid"] and loose_head:
        envelope_head = str(envelope.get("head_sha") or "").strip()
        if len(envelope_head) < MIN_HEAD_LEN:
            # no hook decides on a missing or abbreviated head
            _refuse(
                answer,
                CLASS_HEAD_INVALID,
                "envelope head_sha is empty or too short to compare",
            )
        else:
            answer.update(_head_hook_answer(head_matches, envelope_head, delivered_head))
    if answer["valid"] and isinstance(envelope, dict):
        for label, want, got in (
            ("job_id", expect_job_id, envelope.get("job_id")),
            ("repo", expect_repo, envelope.get("repo")),
        ):
            if want is None:
                continue
            if not str(want):
                _refuse(answer, CLASS_BINDING, f"expected {label} is empty")
            elif not got or not isinstance(got, str):
                _refuse(answer, CLASS_BINDING, f"envelope {label} is missing or empty")
            elif got != str(want):
                _refuse(
                    answer,
                    CLASS_BINDING,
                    f"envelope {label} {got[:80]!r} does not match the expected {str(want)[:80]!r}",
                )
            if not answer["valid"]:
                break
    if answer["valid"] and isinstance(envelope, dict):
        floor = min_engine_version or (os.environ if env is None else env).get(MIN_VERSION_ENV)
        if floor:
            reason = _check_version(envelope, floor)
            if reason:
                _refuse(answer, CLASS_ENGINE_VERSION, reason)
    if answer["valid"] and isinstance(envelope, dict):
        section = envelope["sections"].get("verdict")
        model = str(section.get("model") or "") if isinstance(section, dict) else ""
        answer["model"] = model or None
        if not model:
            _refuse(answer, CLASS_NO_MODEL, "verdict names no model")
        elif author_family and family_of is not None:
            try:
                fam = family_of(model)
            except Exception as exc:  # noqa: BLE001 - the hook never raises into the reconcile
                fam = None
                answer["family_error"] = str(exc)[:200]
            answer["family_ok"] = bool(fam) and fam != author_family
            answer["family_checked"] = True
            if not answer["family_ok"]:
                _refuse(
                    answer,
                    CLASS_FAMILY,
                    f"reviewer family {fam!r} is the author family or unknown",
                )
    if stale_head_reason is not None:
        if answer["valid"]:
            _refuse(answer, CLASS_STALE_HEAD, stale_head_reason, stale=True)
        else:
            answer["stale_head_also"] = True  # another check refused it first, and it also names another head
    answer["checked_at"] = time.time()
    return answer


# ---------------------------------------------------------------------------
# sources: who a review came from, and which sources a staged enforce covers
# ---------------------------------------------------------------------------


def source_of(claimed_by) -> tuple[str, str]:
    """``(kind, host)`` of a claimant URN ``urn:agent:<kind>:<host>:<id>``; ``("(unknown)", "(unknown)")`` otherwise.

    The claimant is assigned by the bus at claim time, not reported by the worker, so a worker cannot strip it to
    leave an enforced source.
    """
    parts = str(claimed_by or "").split(":")
    if len(parts) >= 4 and parts[0] == "urn" and parts[1] == "agent" and parts[2] and parts[3]:
        return parts[2], parts[3]
    return UNKNOWN_SOURCE, UNKNOWN_SOURCE


def lane_of(child_result) -> str:
    """How the review was produced, from the shape of the child result (worker-reported, never trusted for security).

    ``seat`` (the STUDIO seat daemon), ``loop`` (the authoring loop's embedded review, which the engine does not
    wrap), ``direct`` (a direct review job: the engine's path) or ``other``.
    """
    if not isinstance(child_result, dict):
        return "other"
    # ``review_direct`` first: a result that carries it is a direct review whatever else it reports, so a listed source
    # cannot step out of a ``/direct`` scope by adding a ``via`` or ``loop_result`` field beside it
    if child_result.get("review_direct"):
        return "direct"
    if child_result.get("via") == "seatreview":
        return "seat"
    if child_result.get("loop_result"):
        return "loop"
    return "other"


def source_label(kind: str, host: str, lane: str) -> str:
    return f"{kind}:{host}/{lane}"


def parse_enforce_sources(
    value: str | None,
) -> tuple[list[tuple[str, str, str]] | None, str]:
    """``(patterns, error)`` for ``HIVE_ENGINE_GATE_ENFORCE_SOURCES``.

    Tokens are comma separated ``[kind:]host[/lane]`` where each part is a literal or ``*``. ``patterns`` is None when
    every source is enforced: an empty value, ``*``, or a malformed list (``error`` then says why -- a typo must
    never silently exempt a source, so the gate falls back to enforcing all of them).
    """
    tokens = [t.strip() for t in str(value or "").replace(";", ",").split(",") if t.strip()]
    if not tokens:
        return None, ""
    patterns: list[tuple[str, str, str]] = []
    for token in tokens:
        rest, _, lane = token.partition("/")
        kind, colon, host = rest.partition(":")
        if not colon:
            kind, host = "*", rest
        lane = lane or "*"
        for part in (kind, host, lane):
            if part != "*" and not _TOKEN.match(part):
                return None, f"invalid source token {token[:60]!r}"
        patterns.append((kind, host, lane))
    if ("*", "*", "*") in patterns:
        return None, ""
    return patterns, ""


def source_in_scope(patterns: list[tuple[str, str, str]] | None, kind: str, host: str, lane: str) -> bool:
    """Whether the claimant's source is inside a staged enforce.

    ``kind`` and ``host`` come from the claimant URN the bus assigned. ``lane`` is what the worker reported, so a
    ``/direct`` pattern matches the claimant host whatever lane it reports: a signing host's reviews are all expected
    to carry its signature, and a worker must not be able to leave the scope by reporting ``seat`` or ``loop``. The
    other lanes (``seat``, ``loop``, ``other``) are matched on the reported lane, as an explicit opt-in.
    """
    if patterns is None:
        return True
    return any(
        all(p in ("*", v) for p, v in zip(pat[:2], (kind, host), strict=True)) and pat[2] in ("*", "direct", lane)
        for pat in patterns
    )


def parse_enforce_classes(value: str | None) -> tuple[frozenset[str] | None, str]:
    """``(classes, error)`` for ``HIVE_ENGINE_GATE_ENFORCE_CLASSES``; None enforces every class (also when malformed)."""
    tokens = [t.strip().lower() for t in str(value or "").replace(";", ",").split(",") if t.strip()]
    if not tokens or "*" in tokens:
        return None, ""
    unknown = [t for t in tokens if t not in KNOWN_CLASSES]
    if unknown:
        return None, f"unknown class {unknown[0][:40]!r}"
    return frozenset(tokens), ""


def _exempt_reason(answer: dict, *, in_scope: bool) -> str:
    """The typed reason a refusal is tally-only under a staged enforce ('' when it is enforced)."""
    if answer.get("pending"):
        return "head_source_older"
    if not in_scope:
        if not answer.get("signed"):
            return "unsigned_source_exempt"
        if answer.get("stale"):
            return "stale_source_exempt"
        return "invalid_source_exempt"
    return "class_not_enforced"


# ---------------------------------------------------------------------------
# tally
# ---------------------------------------------------------------------------


def _count(value) -> int:
    """A counter read back from the stats file: any non-int (a corrupt file) restarts at 0."""
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _table(stats: dict, name: str) -> dict:
    if not isinstance(stats.get(name), dict):
        stats[name] = {}
    return stats[name]


def record(answer: dict, *, stats_path: str | Path | None = None, env: dict | None = None) -> None:
    """Tally ``answer`` into the counter file (best effort, atomic replace).

    ``invalid`` counts signed refusals that are not stale; ``stale`` counts correctly signed reviews of an older head
    (``seen == valid + invalid + stale + unsigned`` holds for every answer). ``by_class`` is the intrinsic class,
    ``by_source`` is ``{<kind>:<host>/<lane>: {class: n}}`` (the table ``hive.engine.gate_report`` projects from),
    ``exempt`` / ``by_exempt`` count refusals a staged enforce left tally-only, ``refused`` those it enforced.
    """
    env = os.environ if env is None else env
    path = Path(stats_path or env.get(STATS_ENV) or DEFAULT_STATS)
    # read-modify-write under an exclusive lock on a sidecar file: two screens racing on one stats file used to lose
    # one of the two increments (the lock is best effort -- a host that cannot lock tallies as it did before)
    with _stats_lock(path):
        _record_locked(answer, path)


@contextlib.contextmanager
def _stats_lock(path: Path):
    handle = None
    if fcntl is not None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = open(path.with_name(path.name + ".lock"), "a")  # noqa: SIM115 - closed in the finally below
            fcntl.flock(handle, fcntl.LOCK_EX)
        except OSError:
            if handle is not None:
                handle.close()
            handle = None
    try:
        yield
    finally:
        if handle is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(handle, fcntl.LOCK_UN)
            handle.close()


def _record_locked(answer: dict, path: Path) -> None:
    try:
        stats = json.loads(path.read_text()) if path.exists() else {}
    except (OSError, ValueError):
        stats = {}
    if not isinstance(stats, dict):
        stats = {}
    for counter in (
        "seen",
        "signed",
        "valid",
        "unsigned",
        "invalid",
        "stale",
        "stale_also",
        "exempt",
        "refused",
    ):
        stats[counter] = _count(stats.get(counter))
    for table in ("by_reason", "by_host", "by_class", "by_source", "by_exempt"):
        _table(stats, table)
    stats["seen"] += 1
    if answer.get("signed"):
        stats["signed"] += 1
    else:
        stats["unsigned"] += 1
    if answer.get("valid"):
        stats["valid"] += 1
    elif answer.get("signed") and answer.get("stale"):
        stats["stale"] += 1
    elif answer.get("signed"):
        stats["invalid"] += 1
    if answer.get("stale_head_also"):
        stats["stale_also"] += 1  # stale AND refused (or exempt) under another class: counted with the stale ones
    if answer.get("exempt"):
        stats["exempt"] += 1
        stats["by_exempt"][str(answer["exempt"])] = _count(stats["by_exempt"].get(str(answer["exempt"]))) + 1
    elif answer.get("enforced") and not answer.get("valid"):
        stats["refused"] += 1
    reason = str(answer.get("reason") or "")[:120]
    stats["by_reason"][reason] = _count(stats["by_reason"].get(reason)) + 1
    host = str(answer.get("host") or "(none)")
    stats["by_host"][host] = _count(stats["by_host"].get(host)) + 1
    cls = str(answer.get("class") or CLASS_OK)
    stats["by_class"][cls] = _count(stats["by_class"].get(cls)) + 1
    source = str(answer.get("source") or "")
    if source:
        row = stats["by_source"].get(source)
        if not isinstance(row, dict):
            row = stats["by_source"][source] = {}
        row[cls] = _count(row.get(cls)) + 1
    stats["updated_at"] = time.time()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".engine-gate.")
        with os.fdopen(fd, "w") as fh:
            json.dump(stats, fh, sort_keys=True)
        os.replace(tmp, path)
    except OSError:
        pass


def decisions_path(*, stats_path: str | Path | None = None, env: dict | None = None) -> Path | None:
    """The JSONL decision log beside the stats file (``HIVE_ENGINE_GATE_LOG`` overrides; ``off`` disables)."""
    env = os.environ if env is None else env
    override = str(env.get(DECISIONS_ENV) or "").strip()
    if override.lower() == "off":
        return None
    if override:
        return Path(override)
    stats = Path(stats_path or env.get(STATS_ENV) or DEFAULT_STATS)
    return stats.with_name(f"{stats.stem}-decisions.jsonl")


#: the answer fields a decision line keeps (no envelope bodies, nothing secret)
_DECISION_FIELDS = (
    "mode",
    "source",
    "lane",
    "host",
    "signed",
    "valid",
    "class",
    "stale",
    "reason",
    "enforced",
    "exempt",
    "envelope_head",
    "expected_head",
    "reported_verdict",
    "engine_verdict",
    "comment_policy",
    "model",
    "family_checked",
    "cutover_unset",
    "pending",
    "stale_head_also",
)


def log_decision(
    answer: dict,
    *,
    child_id: str | None = None,
    claimed_by: str | None = None,
    stats_path: str | Path | None = None,
    env: dict | None = None,
) -> None:
    """Append one JSON line per screened review (best effort): the input of ``gate_report`` windows and dedupe."""
    path = decisions_path(stats_path=stats_path, env=env)
    if path is None:
        return
    line = {
        "ts": time.time(),
        "child": str(child_id or ""),
        "claimed_by": str(claimed_by or "")[:120],
    }
    line.update({k: answer[k] for k in _DECISION_FIELDS if k in answer})
    if isinstance(line.get("reason"), str):
        line["reason"] = line["reason"][:160]
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            if path.stat().st_size > DECISIONS_MAX_BYTES:
                os.replace(path, path.with_name(path.name + ".1"))
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o640)
        try:
            os.write(fd, (json.dumps(line, sort_keys=True) + "\n").encode("utf-8"))
        finally:
            os.close(fd)
    except OSError:
        pass


def screen(
    verdict: dict | None,
    child_result: dict,
    *,
    delivered_head: str | None = None,
    author_family: str | None = None,
    family_of: Callable[[str], str | None] | None = None,
    keys: dict[str, bytes] | None = None,
    env: dict | None = None,
    stats_path: str | Path | None = None,
    expect_job_id: str | None = None,
    expect_repo: str | None = None,
    min_engine_version: str | None = None,
    head_matches: Callable[[str, str], bool] | None = None,
    claimed_by: str | None = None,
    child_id: str | None = None,
    row: Mapping | None = None,
    defer: list | None = None,
    head_source_older: bool = False,
) -> dict | None:
    """The hook: the verdict the reconcile should use after the gate.

    Writes ``child_result[CHECK_FIELD]`` in dry_run and enforce so the row shows what was
    checked; the caller persists the child result only if it already does.

    ``claimed_by`` (the review child's claimant URN) names the source; with
    ``HIVE_ENGINE_GATE_ENFORCE_SOURCES`` set, ``enforce`` refuses only reviews of listed sources, and a refusal from
    any other source stays tally-only (``exempt``: ``unsigned_source_exempt`` / ``invalid_source_exempt`` /
    ``stale_source_exempt``). ``HIVE_ENGINE_GATE_ENFORCE_CLASSES`` narrows enforcement to named refusal classes.
    A stale head returns None like any refusal but the check carries ``stale: True`` so the reconcile can record it
    as typed evidence that asks for a re-review.

    ``row`` (the parent row's ``repo`` / ``project``) is matched against the gate's lane-B predicate
    (``hive.core.lane_b.gate_hit``: repo / project path segments only, never the branch or the description): a lane-B row
    (riskyeats, etlantis, calliope) is never gated, whatever the mode, the scope or the class -- the verdict is returned
    untouched and nothing is recorded or tallied.

    ``head_source_older`` (the caller read the control plane's facts and they are OLDER than the moment the review took
    its clone of the branch: the expected head may simply not have caught up with the tip the reviewer saw): a correctly
    signed review whose head differs from the expected one is then ``pending``, not refused. Under enforce only, and for the
    ``stale_head`` class only (never unsigned, bad-signature, family, binding...). The check records ``pending: True``
    and ``exempt: head_source_older``; the verdict comes back with its head REPLACED by the signed head, so the reconcile can
    never complete a row from an unsigned claim of the delivered head over an older signed one, and the control plane (which
    binds to the signed head, ``review_verdict.gate_signed_head``) judges the review at its own judged head on every tick
    after its facts refresh.

    ``defer`` (a list): the tally and the decision log are file writes that cannot be rolled back, so a caller that is
    inside a database transaction passes a list and runs the appended callables AFTER its commit (a transition that rolls
    back and is retried is then tallied once, and no file lock is taken while the transaction is open).
    """
    current = mode(env)
    if current == "off":
        return verdict
    if row is not None and lane_b.gate_hit(row, env):
        return verdict
    keys = env_mod.load_keys_dir(env=env) if keys is None else keys
    answer = check(
        child_result,
        keys=keys,
        delivered_head=delivered_head,
        author_family=author_family,
        family_of=family_of,
        expect_job_id=expect_job_id,
        expect_repo=expect_repo,
        min_engine_version=min_engine_version,
        head_matches=head_matches,
        env=env,
        verdict=verdict,
    )
    answer["mode"] = current
    kind, host, lane = (*source_of(claimed_by), lane_of(child_result))
    answer["source"] = source_label(kind, host, lane)
    answer["lane"] = lane
    patterns, sources_error = parse_enforce_sources((os.environ if env is None else env).get(ENFORCE_SOURCES_ENV))
    classes, classes_error = parse_enforce_classes((os.environ if env is None else env).get(ENFORCE_CLASSES_ENV))
    if sources_error or classes_error:
        answer["scope_error"] = sources_error or classes_error
    in_scope = source_in_scope(patterns, kind, host, lane)
    # a review that is stale AND fails another check is filed under the other class (``stale_head_also``): a staged enforce
    # of ``stale_head`` must refuse it too, or every replay of an old envelope with one more fault would pass stage 1
    class_enforced = (
        classes is None
        or answer["class"] in classes
        or (answer.get("stale_head_also") is True and CLASS_STALE_HEAD in classes)
    )
    pending = (
        current == "enforce"
        and head_source_older
        and answer["class"] == CLASS_STALE_HEAD
        and answer.get("signed") is True
        and in_scope
        and class_enforced
    )
    if pending:
        answer["pending"] = True
    answer["enforced"] = current == "enforce" and in_scope and class_enforced and not pending
    if current == "enforce" and not answer["valid"] and not answer["enforced"]:
        answer["exempt"] = _exempt_reason(answer, in_scope=in_scope)
    if (
        current == "enforce"
        and review_verdict.gate_failclosed_applies(env)
        and review_verdict.gate_enforced_since(env) is None
    ):
        # the readers' fail-closed read is off until the cutover is set: say so in the check and the decision log
        answer["cutover_unset"] = True
    if isinstance(child_result, dict):
        child_result[CHECK_FIELD] = answer
    tally = [
        lambda: record(answer, stats_path=stats_path, env=env),
        lambda: log_decision(
            answer,
            child_id=child_id,
            claimed_by=claimed_by,
            stats_path=stats_path,
            env=env,
        ),
    ]
    if defer is None:
        for write in tally:
            write()
    else:
        defer.extend(tally)
    if current != "enforce":
        return verdict
    if not answer["valid"]:
        if answer.get("pending") and isinstance(verdict, dict):
            signed_head = answer.get("envelope_head") or None
            rewritten = {**verdict, "head": signed_head, "gate_pending": True}
            if "head_sha" in verdict:
                rewritten["head_sha"] = signed_head
            return rewritten
        return verdict if not answer["enforced"] else None
    if answer.get("verdict_rewrite") and isinstance(verdict, dict) and answer["enforced"]:
        # ``engine`` comment policy: the engine's signed word replaces zoder's ``comment`` in the verdict the reconcile
        # reads (the reported word is kept beside it)
        return {
            **verdict,
            "verdict": answer["verdict_rewrite"],
            "reported_verdict": answer.get("reported_verdict"),
        }
    return verdict
