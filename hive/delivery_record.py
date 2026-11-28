"""The typed DELIVERY RECORD and REVIEW RECORD (2026-11-25).

A work job's result used to be a free-form dict (25 shapes, 82 keys on the
latest 1000 rows), so every reader -- the merge pass, the doctor, the
dashboard -- carried a decision tree for every historical spelling. This
module is the ONE definition of what a delivery and a review look like, so
that merging is a pure function of two typed records:

* ``result.delivery_record``  what the worker pushed (written by the worker's
  finalizer from git, never by the model),
* ``result.review_record``    which commit a reviewer judged, and how.

Field names follow the bus row and the control plane: ``claimed_model`` is the
author model, ``delivered_head`` the pushed commit, and a review carries
``verdict_head``, ``review_verdict`` and ``review_model``.

Everything here is a pure function over plain dicts (stdlib only): the same
file ships to the worker, the bus and the tools. Callers supply the two things
that need the outside world -- the model-family resolver and git ancestry.

Design: ``docs/design/MERGE-SYSTEM-20261125.md``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable
from typing import Any

SCHEMA_VERSION = 1

#: The marker line a model prints before its JSON declaration.
MARKER = "DELIVERY-RECORD"
REVIEW_MARKER = "REVIEW-RECORD"

#: The file a driver that can write inside ``.git`` leaves the declaration in.
#: Inside ``.git`` it is never tracked, never listed as untracked and goes
#: away with the workspace.
DECLARED_FILE = ".git/hive-delivery-record.json"
REVIEW_DECLARED_FILE = ".git/hive-review-record.json"

SOURCE_FINALIZER = "finalizer"
SOURCE_LEGACY = "legacy-migration"
SOURCES = (SOURCE_FINALIZER, SOURCE_LEGACY)

TEST_STATUSES = ("passed", "failed", "not_run")
ATTRIBUTION_OK = ("clean", "stripped")
ATTRIBUTION_STATUSES = (*ATTRIBUTION_OK, "violation", "unchecked")
REVIEW_VERDICTS = ("approve", "request_changes", "comment")

#: Branches no job may deliver ONTO and, unless a kind is explicitly allowed,
#: may not be based on: the default lines and every deploy/rollout line.
PROTECTED_EXACT = ("main", "master")
PROTECTED_PREFIXES = ("deploy/", "rollout/", "deployment/")

#: The base naming convention: a snapshot cut for one topic.
_SNAPSHOT_RE = re.compile(r"^(?P<topic>.+)-(?:start|base)-(?P<date>\d{8})$")

_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_BRANCH_RE = re.compile(r"^[A-Za-z0-9._/@+()\-]+$")
_PLACEHOLDER_MODELS = frozenset({"", "auto", "unknown", "none", "null", "n/a", "-", "reviewer", "author"})
MAX_PATHS = 200
MAX_COMMANDS = 20
MAX_TEXT = 500
# Bounds on lists that arrive from a worker or a model (never trusted for size).
MAX_PATH_LEN = 1024  # one path; a longer one is dropped and the summary says truncated
MAX_LISTED_FILES = 20000  # entries read from a files list before it is cut
MAX_REVIEWERS = 16  # reviewers kept from one verdict
MAX_MODEL_LEN = 200  # one model id
MAX_FINDINGS = 1000  # findings counted from one verdict
MAX_TOKENS = 10**13  # a token count above this is not a count
MAX_COST_USD = 1_000_000.0  # a cost above this is not a cost

# ---- reason codes ---------------------------------------------------------
# One closed vocabulary. A reader matches on these, never on prose.

RECORD_MISSING = "record_missing"
RECORD_INVALID = "record_invalid"
DECLARATION_MISSING = "declaration_missing"
DECLARATION_INVALID = "declaration_invalid"
DECLARATION_MISMATCH = "declaration_mismatch"
VERDICT_HEAD_MISSING = "verdict_head_missing"
REVIEW_RECORD_INVALID = "review_record_invalid"
BASE_REQUIRED = "base_branch_required"
BASE_MISSING = "base_branch_missing"
BASE_PROTECTED = "base_branch_protected"
BASE_UNVERIFIED = "base_branch_unverified"
BASE_SAME_AS_HEAD = "base_branch_is_head"
HEAD_PROTECTED = "head_branch_protected"
REVIEW_PARENT_REQUIRED = "review_parent_required"
LEGACY_UNMIGRATABLE = "legacy_unmigratable"


#: What ``errors`` may hold next to a declaration code: the declaration's own
#: field names (and ``no_block``). Closed, like the codes; an over-size or
#: malformed list is reported under its field, never under a new word.
DECLARATION_ERRORS = frozenset(
    {"no_block", "schema_version", "delivered_head", "base_sha", "files_changed", "tests", "head_branch"}
)


#: What ``validate_review`` may return: the review record's own field names.
REVIEW_ERRORS = frozenset(
    {"not_an_object", "schema_version", "verdict_head", "review_verdict", "reviewers", "review_model"}
)


def is_sha(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA_RE.match(value))


def is_branch(value: Any) -> bool:
    if not isinstance(value, str) or not value or len(value) > 255 or not _BRANCH_RE.match(value):
        return False
    if value.startswith(("/", ".", "-", "@")) or value.endswith(("/", ".", ".lock")):
        return False
    return ".." not in value and "//" not in value and "@{" not in value


def safe_text(value: Any, limit: int = 200) -> str:
    """An untrusted string made safe to log or to return in an error: one line, bounded.

    Control characters (newline, carriage return, escape, ...) become spaces, so a
    value can never start a forged log line or split a response; runs of space
    collapse; the result is cut to ``limit`` characters.
    """
    try:
        text = str(value if value is not None else "")
    except Exception:  # noqa: BLE001 -- an object whose str() raises is not worth a 500
        return ""
    cleaned = "".join(ch if ch.isprintable() else " " for ch in text[: limit * 4])
    return " ".join(cleaned.split())[:limit]


def named_model(value: Any) -> str:
    """A model name, or ``""`` for a placeholder (``auto``, ``unknown``...) or an over-long one."""
    if not isinstance(value, str):
        return ""
    text = value.strip()
    if len(text) > MAX_MODEL_LEN or not text.isprintable():
        return ""
    return "" if text.lower() in _PLACEHOLDER_MODELS or text.startswith("(") else text


def is_protected_branch(branch: Any) -> bool:
    text = str(branch or "").strip()
    return text in PROTECTED_EXACT or text.startswith(PROTECTED_PREFIXES)


def is_snapshot_base(branch: Any) -> bool:
    """``<topic>-start-YYYYMMDD`` / ``<topic>-base-YYYYMMDD``."""
    return bool(_SNAPSHOT_RE.match(str(branch or "").strip()))


def base_class(branch: Any) -> str:
    """``protected`` | ``snapshot`` | ``branch`` | ``none``."""
    text = str(branch or "").strip()
    if not text:
        return "none"
    if is_protected_branch(text):
        return "protected"
    return "snapshot" if is_snapshot_base(text) else "branch"


# ---- submit: base policy ----------------------------------------------------


def parse_allow(raw: Any) -> tuple[tuple[str, str], ...]:
    """``"build:merge,release:@cix-installer"`` -> ``((kind_prefix, repo|""), ...)``."""
    out: list[tuple[str, str]] = []
    for item in str(raw or "").split(","):
        item = item.strip()
        if not item:
            continue
        kind, _, repo = item.partition("@")
        if kind.strip():
            out.append((kind.strip().lower(), repo.strip().lower()))
    return tuple(out)


def protected_base_allowed(kind: Any, repo: Any, allow: Iterable[tuple[str, str]]) -> bool:
    kind_text, repo_text = str(kind or "").lower(), str(repo or "").lower()
    return any(kind_text.startswith(prefix) and (not only or only == repo_text) for prefix, only in allow)


def submit_problems(
    *,
    kind: Any,
    repo: Any,
    head_branch: Any,
    base_branch: Any,
    base_state: str | None,
    delivers: bool,
    is_review: bool,
    parent_job_id: Any = None,
    allow: Iterable[tuple[str, str]] = (),
) -> list[tuple[str, str]]:
    """What is wrong with a submit, as ``(code, detail)`` pairs (empty = fine).

    ``delivers`` is whether the kind must end in a commit; ``base_state`` is the
    origin probe answer for ``base_branch`` (``exists`` / ``missing`` /
    ``probe_unavailable``) or ``None`` when no trusted remote exists.
    """
    problems: list[tuple[str, str]] = []
    head, base = str(head_branch or "").strip(), str(base_branch or "").strip()
    if is_review:
        # Every review kind, whether or not it names a repo and a branch: a review
        # that names nothing it reviews can never be matched to a delivery.
        if not str(parent_job_id or "").strip():
            problems.append((REVIEW_PARENT_REQUIRED, "a review job must name the job it reviews in parent_job_id"))
        return problems
    if not delivers or not repo:
        return problems
    if head and is_protected_branch(head):
        problems.append(
            (HEAD_PROTECTED, f"head_branch {head!r} is a default or deploy line; a job delivers onto its own branch")
        )
    if not base:
        problems.append((BASE_REQUIRED, "a job that delivers commits must name the base_branch its work is cut from"))
        return problems
    if base == head:
        problems.append((BASE_SAME_AS_HEAD, f"base_branch and head_branch are both {base!r}"))
    if is_protected_branch(base) and not protected_base_allowed(kind, repo, allow):
        problems.append(
            (
                BASE_PROTECTED,
                f"base_branch {base!r} is a default or deploy line; cut a '<topic>-start-YYYYMMDD' "
                "snapshot branch from it and base the job on that",
            )
        )
    if base_state == "missing":
        problems.append(
            (BASE_MISSING, f"base_branch {safe_text(base)!r} is not a branch of {safe_text(repo)!r} on origin")
        )
    elif base_state != "exists":
        problems.append(
            (
                BASE_UNVERIFIED,
                f"base_branch {safe_text(base)!r} could not be checked against origin "
                f"({safe_text(base_state) or 'no remote'})",
            )
        )
    return problems


# ---- the delivery record ----------------------------------------------------


def _text(value: Any, limit: int = MAX_TEXT) -> str:
    return " ".join(str(value or "").split())[:limit]


def normalize_tests(value: Any) -> dict:
    """``{"status", "commands", "summary"}`` from whatever a declaration carried."""
    raw = value if isinstance(value, dict) else {}
    status = str(raw.get("status") or "").strip().lower().replace("-", "_").replace(" ", "_")
    if status in ("pass", "ok", "green", "success"):
        status = "passed"
    elif status in ("fail", "red", "error"):
        status = "failed"
    elif status in ("", "none", "skipped", "notrun", "n/a"):
        status = "not_run"
    commands = raw.get("commands")
    if isinstance(commands, str):
        commands = [commands]
    commands = [_text(c) for c in (commands if isinstance(commands, list) else []) if _text(c)][:MAX_COMMANDS]
    return {"status": status, "commands": commands, "summary": _text(raw.get("summary"))}


#: The attribution statuses the worker emits (``enforce_attribution`` in the
#: worker), and what each means for a record. This is the WHOLE accepted set:
#: any other word, a missing report, an empty report or a null status is
#: ``unchecked``. Common-sounding aliases (``ok``, ``none``, ``passed``...) are
#: NOT accepted: no worker emits them, so one arriving proves nothing.
ATTRIBUTION_WORDS = {
    "clean": "clean",  # every commit checked, no model credit
    "stripped": "stripped",  # credit found and removed before the push
    "violation": "violation",  # a commit still credits a model
    "check_failed": "violation",  # the check could not complete: never read as clean
    "nothing_delivered": "unchecked",  # no commits were checked, so nothing is vouched for
}


def attribution_status(attribution: Any) -> str:
    """Fold the worker's attribution report into one of ``ATTRIBUTION_STATUSES``."""
    raw = attribution.get("status") if isinstance(attribution, dict) else attribution
    word = raw.strip().lower() if isinstance(raw, str) else ""
    return ATTRIBUTION_WORDS.get(word, "unchecked")


def files_summary(paths: Any) -> dict:
    """``{count, paths, truncated}``, bounded: at most ``MAX_LISTED_FILES`` entries are
    read, an over-long path is dropped, ``MAX_PATHS`` are listed; any cut sets ``truncated``."""
    listed = paths if isinstance(paths, list) else []
    read = listed[:MAX_LISTED_FILES]
    names = sorted({p for p in read if isinstance(p, str) and p and len(p) <= MAX_PATH_LEN})
    dropped = len(listed) > len(read) or any(isinstance(p, str) and len(p) > MAX_PATH_LEN for p in read)
    return {"count": len(names), "paths": names[:MAX_PATHS], "truncated": dropped or len(names) > MAX_PATHS}


def usage_fields(source: Any) -> dict:
    """``tokens_in`` / ``tokens_out`` / ``cost_usd`` / ``cost_estimated``, ``None`` where unknown.

    Recorded so cost can be read per approved, landed job. A cost of 0 is NOT a
    cost: the engine ledger writes 0.0 with ``cost_unknown`` for routes it has
    no price for, so a bare zero, a negative, a non-number, a non-finite or
    absurd figure, or an explicit ``cost_unknown`` all become ``None``. A zero
    the source declares KNOWN (``cost_unknown: false``) is a real zero. Never
    raises, whatever the input. ``cost_estimated`` says whether the
    figure was computed from a price table (true) or reported by the provider
    (false); it is ``None`` whenever the cost is.
    """
    source = source if isinstance(source, dict) else {}

    def count(value: Any) -> int | None:
        if not isinstance(value, int) or isinstance(value, bool):
            return None
        return value if 0 < value <= MAX_TOKENS else None

    # A zero is a cost only when its source says the cost is KNOWN: an explicit
    # ``cost_unknown: false``, or a record's own ``cost_estimated`` flag.
    unknown = source.get("cost_unknown")
    says_known = unknown is False or isinstance(source.get("cost_estimated"), bool) and "cost_unknown" not in source
    cost: float | None = None
    raw = source.get("cost_usd")
    if not unknown and isinstance(raw, (int, float)) and not isinstance(raw, bool):
        try:
            value = float(raw)  # an oversized int raises OverflowError
        except (OverflowError, ValueError, TypeError):
            value = float("nan")
        if value == value and 0 <= value <= MAX_COST_USD and (value > 0 or says_known):
            cost = value
    estimated = source.get("cost_estimated")
    return {
        "tokens_in": count(source.get("tokens_in")),
        "tokens_out": count(source.get("tokens_out")),
        "cost_usd": cost,
        "cost_estimated": (estimated if isinstance(estimated, bool) else False) if cost is not None else None,
    }


def with_usage(record: dict, source: Any) -> dict:
    """``record`` with every usage field it does not know yet filled from ``source``."""
    known = usage_fields(record)
    extra = usage_fields(source)
    out = dict(record)
    for key in ("tokens_in", "tokens_out"):
        out[key] = known[key] if known[key] is not None else extra[key]
    if known["cost_usd"] is not None:
        out["cost_usd"], out["cost_estimated"] = known["cost_usd"], known["cost_estimated"]
    else:
        out["cost_usd"], out["cost_estimated"] = extra["cost_usd"], extra["cost_estimated"]
    return out


def build(
    *,
    repo: Any,
    base_branch: Any,
    head_branch: Any,
    evidence: dict,
    author_model: Any,
    family_of: Callable[[str], str] | None = None,
    attribution: Any = None,
    tests: Any = None,
    declared: dict | None = None,
    source: str = SOURCE_FINALIZER,
    usage: Any = None,
) -> dict:
    """The typed record, from git evidence. It may be invalid: see :func:`validate`.

    ``author_model`` is recorded as ``claimed_model``, the name the bus row and
    the control plane already use for the model that wrote the work. ``usage``
    is anything carrying token and cost figures (:func:`usage_fields`).

    ``evidence`` is the worker's ``completion_evidence`` (or a legacy result
    carrying the same keys): ``base_sha``, ``head_sha``, ``commits``,
    ``files_changed``, ``pushed``/``remote_verified``, ``remote_sha``.
    """
    evidence = evidence if isinstance(evidence, dict) else {}
    model = named_model(author_model)
    family = ""
    if model and family_of is not None:
        try:
            family = str(family_of(model) or "")
        except Exception:  # noqa: BLE001 -- an unreadable table must not lose the record
            family = ""
    commits = evidence.get("commits")
    head = str(evidence.get("head_sha") or "").strip().lower()
    remote_sha = str(evidence.get("remote_sha") or "").strip().lower()
    remote_verified = evidence.get("remote_verified") is True and (not remote_sha or remote_sha == head)
    record = {
        "schema_version": SCHEMA_VERSION,
        "source": source,
        "repo": str(repo or "").strip(),
        "base_branch": str(base_branch or "").strip(),
        "base_sha": str(evidence.get("base_sha") or "").strip().lower(),
        "head_branch": str(head_branch or evidence.get("branch") or "").strip(),
        "delivered_head": head,
        "commits": len(commits) if isinstance(commits, list) else 0,
        "files": files_summary(evidence.get("files_changed")),
        "tests": normalize_tests(tests if tests is not None else (declared or {}).get("tests")),
        "claimed_model": model,
        "author_family": family,
        "attribution": attribution_status(attribution),
        "pushed": evidence.get("pushed") is True or remote_verified,
        "remote_verified": remote_verified,
        **usage_fields(usage),
    }
    if declared is not None:
        record["declared"] = declared
    return record


def validate(record: Any) -> list[str]:
    """Why ``record`` is not a valid delivery record (empty list = valid)."""
    if not isinstance(record, dict):
        return ["not_an_object"]
    errors: list[str] = []
    if record.get("schema_version") != SCHEMA_VERSION:
        errors.append("schema_version")
    if record.get("source") not in SOURCES:
        errors.append("source")
    if not _text(record.get("repo")):
        errors.append("repo")
    base, head = record.get("base_branch"), record.get("head_branch")
    if not is_branch(base):
        errors.append("base_branch")
    if not is_branch(head) or is_protected_branch(head):
        errors.append("head_branch")
    if base and base == head:
        errors.append("base_is_head")
    if not is_sha(record.get("base_sha")):
        errors.append("base_sha")
    if not is_sha(record.get("delivered_head")):
        errors.append("delivered_head")
    elif record.get("delivered_head") == record.get("base_sha"):
        errors.append("empty_delivery")
    commits = record.get("commits")
    if not isinstance(commits, int) or isinstance(commits, bool) or commits < 1:
        errors.append("commits")
    files = record.get("files")
    if (
        not isinstance(files, dict)
        or not isinstance(files.get("count"), int)
        or files["count"] < 1
        or not isinstance(files.get("paths"), list)
        or not files["paths"]
        or len(files["paths"]) > MAX_PATHS
        or not all(isinstance(p, str) and p and len(p) <= MAX_PATH_LEN for p in files["paths"])
    ):
        errors.append("files")
    tests = record.get("tests")
    if not isinstance(tests, dict) or tests.get("status") not in TEST_STATUSES:
        errors.append("tests")
    elif tests.get("status") == "failed":
        errors.append("tests_failed")
    if not named_model(record.get("claimed_model")):
        errors.append("claimed_model")
    elif not _text(record.get("author_family")):
        errors.append("author_family")
    for key in ("tokens_in", "tokens_out"):
        value = record.get(key)
        if value is not None and (not isinstance(value, int) or isinstance(value, bool) or not 0 < value <= MAX_TOKENS):
            errors.append(key)
    cost = record.get("cost_usd")
    if cost is not None and (
        not isinstance(cost, (int, float)) or isinstance(cost, bool) or not 0 <= cost <= MAX_COST_USD
    ):
        errors.append("cost_usd")  # unknown is null; a recorded 0 is a reported, known zero
    if (record.get("cost_estimated") is None) != (cost is None) or (
        cost is not None and not isinstance(record.get("cost_estimated"), bool)
    ):
        errors.append("cost_estimated")
    attribution = record.get("attribution")
    if attribution not in ATTRIBUTION_STATUSES:
        errors.append("attribution")
    elif attribution not in ATTRIBUTION_OK:
        errors.append(f"attribution_{attribution}")
    if record.get("pushed") is not True or record.get("remote_verified") is not True:
        errors.append("not_pushed")
    return errors


def is_valid(record: Any) -> bool:
    return not validate(record)


# ---- the model's declaration ------------------------------------------------


def _json_objects_after(text: str, marker: str) -> list[dict]:
    found: list[dict] = []
    decoder = json.JSONDecoder()
    for match in re.finditer(re.escape(marker), text):
        start = text.find("{", match.end())
        # The object must open close to the marker (a fence line at most):
        # a marker mentioned in prose must not adopt an unrelated object.
        if start < 0 or start - match.end() > 40:
            continue
        try:
            obj, _ = decoder.raw_decode(text, start)
        except (ValueError, RecursionError):
            continue
        if isinstance(obj, dict):
            found.append(obj)
    return found


def _string_leaves(value: Any, marker: str, depth: int = 0) -> Iterable[str]:
    if depth > 8:
        return
    if isinstance(value, str):
        if marker in value:
            yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _string_leaves(item, marker, depth + 1)
    elif isinstance(value, list):
        for item in value:
            yield from _string_leaves(item, marker, depth + 1)


#: The choice strings the contract examples print where a model must pick one.
_TESTS_CHOICES = " | ".join(TEST_STATUSES)
_VERDICT_CHOICES = " | ".join(REVIEW_VERDICTS)
_SEVERITY_CHOICES = "critical | high | medium | low | info"
_TEMPLATE_CHOICES = frozenset({_TESTS_CHOICES, _VERDICT_CHOICES, _SEVERITY_CHOICES})


def _template_value(value: Any) -> bool:
    return isinstance(value, str) and (value.lstrip().startswith("<") or value.strip() in _TEMPLATE_CHOICES)


def _is_template(obj: dict, key: str) -> bool:
    """An echo of a contract's own example: its values are ``<...>`` hints or ``a | b`` choices."""
    if _template_value(obj.get(key)):
        return True
    for value in obj.values():
        if _template_value(value):
            return True
        if isinstance(value, dict) and any(_template_value(v) for v in value.values()):
            return True
    return False


def parse_declared(text: Any, *, marker: str = MARKER, key: str = "delivered_head") -> dict | None:
    """The LAST declaration in a driver's output, or ``None``.

    The block is the marker line followed by a JSON object (fenced or not).
    Output that arrives wrapped in JSON (a loop record quoting the author's
    final message) is searched inside its string values too. The echo of the
    contract's example, whose values are ``<...>`` hints, never counts.
    """
    if not isinstance(text, str) or marker not in text:
        return None
    candidates = list(_json_objects_after(text, marker))
    for line in text.splitlines():
        if marker not in line or len(line) > 4_000_000:
            continue
        if '\\"' in line:
            # One level of JSON string escaping (a pretty-printed record quoting
            # the message on one line): undo it and look again.
            plain = line.replace("\\n", "\n").replace('\\"', '"').replace("\\\\", "\\")
            candidates.extend(_json_objects_after(plain, marker))
        # A whole-line JSON record, bare or behind a ``PREFIX {json}`` tag.
        brace = line.find("{")
        if brace < 0 or brace > 64:
            continue
        try:
            wrapped = json.loads(line[brace:])
        except (ValueError, RecursionError):
            continue
        for leaf in _string_leaves(wrapped, marker):
            candidates.extend(_json_objects_after(leaf, marker))
    real = [obj for obj in candidates if not _is_template(obj, key)]
    shaped = [obj for obj in real if is_sha(str(obj.get(key) or "").strip().lower())]
    chosen = shaped or real
    return chosen[-1] if chosen else None


def load_declared(file_text: Any, output_text: Any, *, marker: str = MARKER, key: str = "delivered_head"):
    """``(declaration, source)`` preferring the file: ``file`` | ``output`` | ``none``."""
    if isinstance(file_text, str) and file_text.strip():
        try:
            obj = json.loads(file_text)
        except (ValueError, RecursionError):
            obj = None
        if isinstance(obj, dict) and not _is_template(obj, key):
            return obj, "file"
    obj = parse_declared(output_text, marker=marker, key=key)
    return (obj, "output") if obj is not None else (None, "none")


def check_declared(
    declared: dict | None,
    evidence: dict,
    *,
    head_branch: Any = None,
    is_ancestor: Callable[[str, str], bool] | None = None,
    source: str = "none",
    worker_owns_git: bool = False,
) -> dict:
    """Compare the model's declaration with git. Returns the ``declared`` block.

    ``worker_owns_git`` is the sandboxed driver whose edits the worker commits
    and pushes: its model cannot know a commit id, so only ``files_changed``
    and ``tests`` are declared and compared.

    ``{"present", "source", "code", "errors"}``: ``code`` is ``None`` when the
    declaration is present and agrees with git, else one of
    ``DECLARATION_MISSING`` / ``DECLARATION_INVALID`` / ``DECLARATION_MISMATCH``.
    Git is the authority; the declaration is the model's account of it.
    """
    if not isinstance(declared, dict):
        return {"present": False, "source": "none", "code": DECLARATION_MISSING, "errors": ["no_block"]}
    evidence = evidence if isinstance(evidence, dict) else {}
    shape: list[str] = []
    if declared.get("schema_version") != SCHEMA_VERSION:
        shape.append("schema_version")
    head = str(declared.get("delivered_head") or "").strip().lower()
    base = str(declared.get("base_sha") or "").strip().lower()
    if not worker_owns_git:
        if not is_sha(head):
            shape.append("delivered_head")
        if not is_sha(base):
            shape.append("base_sha")
    files = declared.get("files_changed")
    if not isinstance(files, list):
        shape.append("files_changed")
    elif len(files) > MAX_LISTED_FILES or not all(isinstance(p, str) and 0 < len(p) <= MAX_PATH_LEN for p in files):
        # Too many entries, a non-string, an empty or an over-long path: all the one field.
        shape.append("files_changed")
    if normalize_tests(declared.get("tests"))["status"] not in TEST_STATUSES or not isinstance(
        declared.get("tests"), dict
    ):
        shape.append("tests")
    if shape:
        return {"present": True, "source": source, "code": DECLARATION_INVALID, "errors": shape}
    mismatch: list[str] = []
    if not worker_owns_git and head != str(evidence.get("head_sha") or "").lower():
        mismatch.append("delivered_head")
    actual_base = str(evidence.get("base_sha") or "").lower()
    if not worker_owns_git and base != actual_base:
        ancestor = False
        if is_ancestor is not None and is_sha(head):
            try:
                ancestor = bool(is_ancestor(base, head))
            except Exception:  # noqa: BLE001 -- an unanswered question is not agreement
                ancestor = False
        if not ancestor:
            mismatch.append("base_sha")
    if sorted(set(files)) != sorted({p for p in evidence.get("files_changed") or [] if isinstance(p, str)}):
        mismatch.append("files_changed")
    want_branch = str(head_branch or evidence.get("branch") or "").strip()
    got_branch = str(declared.get("head_branch") or "").strip()
    if want_branch and got_branch != want_branch and not (worker_owns_git and not got_branch):
        mismatch.append("head_branch")
    return {
        "present": True,
        "source": source,
        "code": DECLARATION_MISMATCH if mismatch else None,
        "errors": mismatch,
    }


# ---- the review record ------------------------------------------------------

_VERDICT_WORDS = {
    "approve": "approve",
    "approved": "approve",
    "request_changes": "request_changes",
    "changes_requested": "request_changes",
    "needs_changes": "request_changes",
    "reject": "request_changes",
    "rejected": "request_changes",
    "comment": "comment",
}


def normalize_verdict(value: Any) -> str:
    word = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    return _VERDICT_WORDS.get(word, "")


def _evidence_head(container: Any) -> str:
    if not isinstance(container, dict):
        return ""
    for key in ("verdict_head", "reviewed_head", "head_sha", "head"):
        value = container.get(key)
        if isinstance(value, str) and is_sha(value.strip().lower()):
            return value.strip().lower()
    return ""


def verdict_head(result: Any) -> str:
    """The ONE commit a review result says its verdict was given on, or ``""``.

    ``verdict_head`` is the control plane's name for it. Read order: the typed
    ``review_record``, the top-level ``verdict_head``, then the read aliases of
    older rows (top-level ``reviewed_head``, ``review_evidence``,
    ``reviewer.head``). Only a full commit id counts.
    """
    if not isinstance(result, dict):
        return ""
    record = result.get("review_record")
    head = (
        _evidence_head({k: v for k, v in record.items() if k in ("verdict_head", "reviewed_head")})
        if isinstance(record, dict)
        else ""
    )
    if head:
        return head
    for key in ("verdict_head", "reviewed_head"):
        top = result.get(key)
        if isinstance(top, str) and is_sha(top.strip().lower()):
            return top.strip().lower()
    evidence = result.get("review_evidence")
    head = _evidence_head(evidence)
    if not head and isinstance(evidence, dict):
        head = _evidence_head(evidence.get("verdict"))
    if not head:
        reviewer = result.get("reviewer")
        value = reviewer.get("head") if isinstance(reviewer, dict) else None
        if isinstance(value, str) and is_sha(value.strip().lower()):
            head = value.strip().lower()
    return head


def build_review(
    *,
    result: dict,
    parent_job_id: Any = None,
    family_of: Callable[[str], str] | None = None,
    declared: dict | None = None,
) -> dict:
    """The typed review record from a review result (and the model's block).

    Field names are the control plane's: ``verdict_head`` (the commit the
    verdict was given on), ``review_verdict`` and ``review_model``.
    ``reviewers`` keeps every named reviewer of a multi-reviewer verdict for
    the quorum; ``review_model`` is the first of them.
    """
    declared = declared if isinstance(declared, dict) else {}
    evidence = result.get("review_evidence") if isinstance(result, dict) else None
    entries = (evidence or {}).get("reviewers") if isinstance(evidence, dict) else None
    if not isinstance(entries, list) or not entries:
        entries = declared.get("reviewers") if isinstance(declared.get("reviewers"), list) else []
    if not entries and named_model(declared.get("review_model")):
        entries = [{"model": declared.get("review_model"), "verdict": declared.get("review_verdict")}]
    entries = entries if isinstance(entries, list) else []
    reviewers = []
    # ``truncated`` means a NAMED reviewer was left out: one past the cap, one whose
    # model id is over-long, or anything beyond the bounded scan. Junk entries do not count.
    scan = entries[: MAX_REVIEWERS * 8]
    reviewers_cut = len(entries) > len(scan)
    for entry in scan:
        if not isinstance(entry, dict):
            continue
        raw_model = entry.get("model")
        model = named_model(raw_model)
        if not model:
            reviewers_cut = reviewers_cut or (isinstance(raw_model, str) and len(raw_model.strip()) > MAX_MODEL_LEN)
            continue
        if len(reviewers) >= MAX_REVIEWERS:
            reviewers_cut = True
            continue
        family = ""
        if family_of is not None:
            try:
                family = str(family_of(model) or "")
            except Exception:  # noqa: BLE001
                family = ""
        reviewers.append({"model": model, "family": family, "verdict": normalize_verdict(entry.get("verdict"))})
    head = verdict_head(result)
    if not head:
        head = _evidence_head(declared)
    verdict = (
        normalize_verdict(declared.get("review_verdict"))
        or normalize_verdict(declared.get("verdict"))
        or (reviewers[0]["verdict"] if reviewers else "")
    )
    findings = declared.get("findings")
    findings = findings if isinstance(findings, list) else []
    return {
        "schema_version": SCHEMA_VERSION,
        "parent_job_id": str(parent_job_id or "").strip(),
        "verdict_head": head,
        "review_verdict": verdict,
        "review_model": reviewers[0]["model"] if reviewers else "",
        "reviewers": reviewers,
        "findings": len([f for f in findings[:MAX_FINDINGS] if isinstance(f, dict)]),
        # True when reviewers were cut (too many, or a model id too long) or findings capped.
        "truncated": reviewers_cut or len(findings) > MAX_FINDINGS,
    }


def validate_review(record: Any) -> list[str]:
    if not isinstance(record, dict):
        return ["not_an_object"]
    errors: list[str] = []
    if record.get("schema_version") != SCHEMA_VERSION:
        errors.append("schema_version")
    if not is_sha(record.get("verdict_head")):
        errors.append("verdict_head")
    if record.get("review_verdict") not in REVIEW_VERDICTS:
        errors.append("review_verdict")
    reviewers = record.get("reviewers")
    if not isinstance(reviewers, list) or not reviewers:
        errors.append("reviewers")
    elif len(reviewers) > MAX_REVIEWERS:
        errors.append("reviewers")  # over the cap: reported under its field
    elif not all(
        isinstance(r, dict) and named_model(r.get("model")) and len(str(r.get("model"))) <= MAX_MODEL_LEN
        for r in reviewers
    ) or record.get("review_model") != reviewers[0].get("model"):
        errors.append("review_model")
    return errors


# ---- legacy rows ------------------------------------------------------------


def legacy_author(row: dict) -> str:
    """The author model of a row written before the typed record existed."""
    result = row.get("result") if isinstance(row.get("result"), dict) else {}
    models = result.get("models") if isinstance(result.get("models"), dict) else {}
    for value in (models.get("author"), result.get("author_model"), row.get("claimed_model")):
        if isinstance(value, dict):
            value = value.get("model")
        model = named_model(value)
        if model:
            return model
    return ""


def from_legacy(row: Any, *, family_of: Callable[[str], str] | None = None) -> tuple[dict | None, list[str]]:
    """Classify a pre-contract row: ``(record, [])`` or ``(None, errors)``.

    A legacy row migrates only when its own result already holds everything the
    typed record needs (the worker has recorded ``head_sha``/``base_sha`` since
    October); nothing is guessed. Its push is taken as verified only when the
    row says so. ``tests`` is ``not_run``: nothing recorded what was run.
    """
    if not isinstance(row, dict):
        return None, ["not_an_object"]
    result = row.get("result") if isinstance(row.get("result"), dict) else {}
    existing = result.get("delivery_record")
    if isinstance(existing, dict) and not validate(existing):
        return existing, []
    evidence = dict(result)
    if (
        evidence.get("remote_verified") is not True
        and evidence.get("pushed") is True
        and not evidence.get("remote_sha")
    ):
        # The codex path recorded a verified push as ``pushed`` alone.
        evidence["remote_verified"] = True
    record = build(
        repo=row.get("repo"),
        base_branch=row.get("base_branch") or row.get("branch_created_from"),
        head_branch=row.get("head_branch"),
        evidence=evidence,
        author_model=legacy_author(row),
        family_of=family_of,
        attribution=result.get("attribution"),
        tests={"status": "not_run", "summary": "legacy row: tests were not recorded"},
        source=SOURCE_LEGACY,
        usage={
            **result,
            "tokens_in": row.get("tokens_in") or result.get("tokens_in"),
            "tokens_out": row.get("tokens_out") or result.get("tokens_out"),
        },
    )
    errors = validate(record)
    return (record, []) if not errors else (None, errors)


# ---- the contract text ------------------------------------------------------


def author_contract(
    *, repo: Any, head_branch: Any, base_branch: Any, remote: str = "origin", worker_owns_git: bool = False
) -> str:
    """The fixed DELIVERY CONTRACT block appended to every work job's brief.

    ``worker_owns_git`` is the sandboxed driver (it cannot write ``.git``): the
    worker commits and pushes its edits, so its contract has no git steps and
    its declaration no commit ids.
    """
    head = str(head_branch or "(the checked-out job branch)")
    base = str(base_branch or "(the branch this workspace was cloned from)")
    tests = {
        "status": _TESTS_CHOICES,
        "commands": ["<each test or lint command you actually ran>"],
        "summary": "<one line: counts, or why nothing was run>",
    }
    opening = (
        "\n\n=== DELIVERY CONTRACT (schema "
        f"{SCHEMA_VERSION}; fixed for every job; a delivery that does not follow it is refused) ===\n"
        f"Repository: {repo or '(this checkout)'}. Work branch: {head}. Base: {base}.\n"
    )
    closing = (
        " Report tests honestly: `failed` or `not_run` with a reason is accepted for review; a false "
        "`passed` is not. A missing or wrong block fails the job and you get one corrective attempt.\n"
        "=== END DELIVERY CONTRACT ==="
    )
    if worker_owns_git:
        example = {
            "schema_version": SCHEMA_VERSION,
            "head_branch": head,
            "files_changed": ["<every path you created, changed or deleted, relative to the repository root>"],
            "tests": tests,
        }
        return (
            opening + "Steps, in this order:\n"
            "1. Edit only inside this workspace. Leave your edits uncommitted: the worker commits them on "
            f"{head}, has them reviewed and pushes them to the fleet origin after you exit.\n"
            "2. Do not run git commit, git push, git remote or any command that publishes anything. Never "
            "write to GitHub, GitLab or any public forge.\n"
            "3. Run the tests and linters that cover what you changed, and record the exact commands.\n"
            "4. As the LAST thing in your final message print the marker line and one JSON object, exactly "
            "this shape:\n"
            f"{MARKER}\n"
            "```json\n" + json.dumps(example, indent=2) + "\n```\n"
            "The worker checks files_changed against the commit it makes from your edits." + closing
        )
    example = {
        "schema_version": SCHEMA_VERSION,
        "head_branch": head,
        "delivered_head": "<full 40-character sha printed by: git rev-parse HEAD (after the push)>",
        "base_sha": "<full 40-character sha printed by: git merge-base HEAD " + remote + "/" + base + ">",
        "files_changed": ["<every path printed by: git diff --name-only BASE_SHA HEAD>"],
        "tests": tests,
    }
    return (
        opening + "Git steps, in this order:\n"
        f"1. Work only on {head} in this workspace. Never commit to or push main, master, or any deploy/, "
        "rollout/ or deployment/ branch. Do not create other branches or tags.\n"
        "2. Commit with explicit paths (never `git add -A`). One logical change per commit. Subject: "
        "imperative, at most 72 characters, no job id. Keep the configured Git author. No Co-Authored-By, "
        "no tool, model or assistant names, no session links, anywhere in a commit message.\n"
        "3. Run the tests and linters that cover what you changed, and record the exact commands.\n"
        f"4. Push once, to the fleet origin only: `git push -u {remote} {head}`. Never add a remote, never "
        "push to GitHub, GitLab or any public forge, never open a pull or merge request, never force-push.\n"
        f"5. Confirm the push: `git ls-remote {remote} refs/heads/{head}` must print the same sha as "
        "`git rev-parse HEAD`, and `git status --porcelain` must print nothing.\n"
        "6. As the LAST thing in your final message print the marker line and one JSON object, exactly "
        f"this shape, and write the same JSON object to the file {DECLARED_FILE} if you can write there:\n"
        f"{MARKER}\n"
        "```json\n" + json.dumps(example, indent=2) + "\n```\n"
        "The worker checks every field against git: delivered_head must be the pushed tip, base_sha must be "
        "an ancestor of it, files_changed must equal the real diff." + closing
    )


def corrective_note(check: Any) -> str:
    """What the retry of a job refused for its declaration is told first."""
    check = check if isinstance(check, dict) else {}
    errors = ", ".join(str(e) for e in check.get("errors") or []) or "no block found"
    return (
        "CORRECTIVE ATTEMPT (the only one): your previous attempt's commits are already on the work branch, "
        f"but its {MARKER} block was refused ({check.get('code') or DECLARATION_MISSING}: {errors}). Do not "
        "redo the work. Check the branch (`git log`, `git status`), fix only what is wrong, make sure the "
        f"branch is pushed, then print a correct {MARKER} block as the DELIVERY CONTRACT below describes.\n\n"
    )


def reviewer_contract(*, head_branch: Any, verdict_head: Any = None, parent_job_id: Any = None) -> str:
    """The fixed REVIEW CONTRACT block appended to every review job's brief.

    The example carries no angle-bracket placeholders: a review brief names
    real refs only. Its ``verdict`` choice strings are what mark an echo of it
    as the template.
    """
    example = {
        "schema_version": SCHEMA_VERSION,
        "parent_job_id": str(parent_job_id or "id of the delivery job under review"),
        "verdict_head": str(verdict_head or "full 40-character sha of the commit you reviewed"),
        "review_verdict": _VERDICT_CHOICES,
        "review_model": "your exact model id",
        "findings": [
            {
                "severity": _SEVERITY_CHOICES,
                "file": "path/of/the/file",
                "line": 0,
                "summary": "what is wrong and the evidence",
            }
        ],
    }
    return (
        f"\n\n=== REVIEW CONTRACT (schema {SCHEMA_VERSION}; fixed for every review) ===\n"
        f"Review exactly one commit: the tip of {head_branch or '(the author branch)'}"
        + (f", which must be {verdict_head}; if the branch tip differs, stop and say so" if verdict_head else "")
        + ". Your verdict covers that commit and no other.\n"
        "As the LAST thing in your final message print the marker line and one JSON object, exactly this "
        f"shape (also write it to {REVIEW_DECLARED_FILE} if you can write there):\n"
        f"{REVIEW_MARKER}\n"
        "```json\n" + json.dumps(example, indent=2) + "\n```\n"
        "A review without a JSON verdict naming its model and the reviewed commit is not an approval: "
        "prose, an empty answer or a truncated answer counts as no review.\n"
        "=== END REVIEW CONTRACT ==="
    )
