"""Signed engine envelopes (the ic-engine contract, schema ``hive-review/v1``).

An envelope is a versioned dict the engine fills section by section and signs:

    {schema_version, generated_at, job_id, repo, host, key_id,
     base_sha, head_sha, diff_sha256,
     outcome: {code, detail},
     sections: {name: {...}}, section_meta: {name: {status, computed_at, error}},
     failed_sections: [name],
     review_result: {hmac, engine_version, command, run_id}}

``sign`` = HMAC-SHA256 over the canonical JSON (``sort_keys=True``,
``separators=(",", ":")``) with ``review_result.hmac`` blanked.  ``validate``
checks the schema version, the required fields, the outcome code and then
``hmac.compare_digest``.  Keys are per host: 32+ random bytes in a 0600 regular
file (the fleet secret-gate custody rules), generated on the host at install time
by :func:`ensure_host_key`; the bus holds a copy per host under a keys directory
and picks it by the envelope's ``host``, cross-checked against ``key_id``.

Nothing here logs or prints key material.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import hmac
import json
import os
import secrets
import stat
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from hive.engine import ENGINE_VERSION
from hive.engine.outcomes import CODES

SCHEMA_VERSION = "hive-review/v1"
DELIVERY_SCHEMA_VERSION = "hive-delivery/v1"
KNOWN_SCHEMAS = frozenset({SCHEMA_VERSION, DELIVERY_SCHEMA_VERSION})

KEY_FILE_ENV = "HIVE_ENGINE_KEY_FILE"
KEYS_DIR_ENV = "HIVE_ENGINE_KEYS_DIR"
DEFAULT_KEY_FILE = "~/.config/hive-engine/host.key"
DEFAULT_KEYS_DIR = "/etc/hive-bus/engine-keys"
KEY_BYTES = 32

RESULT_FIELD = "review_result"
REQUIRED_FIELDS = (
    "schema_version",
    "generated_at",
    "job_id",
    "repo",
    "host",
    "key_id",
    "outcome",
    "sections",
    "section_meta",
    "failed_sections",
    RESULT_FIELD,
)


class EnvelopeError(ValueError):
    """A malformed envelope, a bad signature or unusable key material."""


class KeyError_(EnvelopeError):
    """Key custody problem (missing, wrong mode, too short, symlink)."""


def utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# keys
# ---------------------------------------------------------------------------


def default_key_path(env: dict | None = None) -> Path:
    env = os.environ if env is None else env
    return Path(env.get(KEY_FILE_ENV) or DEFAULT_KEY_FILE).expanduser()


def load_key(path: Path | str) -> bytes:
    """Read a signing key with the fleet custody rules: regular file, 0600, >= 32 bytes, no symlink."""
    path = Path(path)
    try:
        info = path.lstat()
    except OSError as exc:
        raise KeyError_(f"cannot stat key {path}: {exc.strerror}") from exc
    if stat.S_ISLNK(info.st_mode):
        raise KeyError_(f"key {path} is a symlink; refusing")
    if not stat.S_ISREG(info.st_mode):
        raise KeyError_(f"key {path} is not a regular file")
    if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise KeyError_(
            f"key {path} must be 0600 (mode is {oct(info.st_mode & 0o777)})"
        )
    try:
        key = path.read_bytes()
    except OSError as exc:
        raise KeyError_(f"cannot read key {path}: {exc.strerror}") from exc
    if len(key) < KEY_BYTES:
        raise KeyError_(f"key {path} must be at least {KEY_BYTES} bytes")
    return key


def key_id_for(key: bytes) -> str:
    """A public, non-reversible identifier of a key (never the key)."""
    return hashlib.sha256(b"hive-engine/key-id\x00" + key).hexdigest()[:16]


def ensure_host_key(
    path: Path | str | None = None, env: dict | None = None
) -> tuple[Path, str]:
    """Create the host signing key if absent (0600, O_EXCL, 32 random bytes); return ``(path, key_id)``.

    Never overwrites an existing key. An existing file that fails custody checks raises, so a
    world-readable or truncated key is fixed by a person, not silently replaced.
    """
    path = Path(path) if path is not None else default_key_path(env)
    if path.is_symlink():
        # the same rule load_key enforces: a (possibly dangling) symlink is never followed into a key write
        raise KeyError_(f"key {path} is a symlink; refusing")
    if not path.exists():
        if not path.parent.exists():
            # only a directory this call creates gets 0700; a pre-existing parent (a config dir shared with
            # other tools, or a configured key dir) keeps the mode its owner gave it
            path.parent.mkdir(parents=True, exist_ok=True)
            with contextlib.suppress(OSError):
                path.parent.chmod(0o700)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(path), flags, 0o600)
        except FileExistsError:
            # another worker on this host won the race; its key is the host key. It may still be
            # writing the 32 bytes, so the custody read below is retried briefly before it is an error.
            fd = None
            for _ in range(20):
                try:
                    return path, key_id_for(load_key(path))
                except KeyError_:
                    time.sleep(0.05)
        if fd is not None:
            try:
                os.write(fd, secrets.token_bytes(KEY_BYTES))
            finally:
                os.close(fd)
    return path, key_id_for(load_key(path))


def load_keys_dir(
    directory: Path | str | None = None, env: dict | None = None
) -> dict[str, bytes]:
    """The bus side: ``{host: key}`` from ``<dir>/<host>.key`` files that pass custody checks.

    A file that fails the checks is skipped (its host then verifies as ``key_unknown``) rather
    than taking the whole directory down.
    """
    env = os.environ if env is None else env
    directory = (
        Path(directory)
        if directory is not None
        else Path(env.get(KEYS_DIR_ENV) or DEFAULT_KEYS_DIR)
    )
    keys: dict[str, bytes] = {}
    if not directory.is_dir():
        return keys
    for entry in sorted(directory.iterdir()):
        if entry.suffix != ".key" or not entry.stem:
            continue
        try:
            keys[entry.stem] = load_key(entry)
        except EnvelopeError:
            continue
    return keys


# ---------------------------------------------------------------------------
# envelopes
# ---------------------------------------------------------------------------


def new_envelope(
    *,
    job_id: str,
    repo: str,
    host: str,
    command: str,
    key_id: str,
    schema_version: str = SCHEMA_VERSION,
    run_id: str | None = None,
) -> dict:
    return {
        "schema_version": schema_version,
        "generated_at": utc_now_iso(),
        "job_id": str(job_id or ""),
        "repo": str(repo or ""),
        "host": str(host or ""),
        "key_id": str(key_id or ""),
        "base_sha": "",
        "head_sha": "",
        "diff_sha256": "",
        "outcome": {"code": "", "detail": ""},
        "sections": {},
        "section_meta": {},
        "failed_sections": [],
        RESULT_FIELD: {
            "hmac": "",
            "engine_version": ENGINE_VERSION,
            "command": str(command or ""),
            "run_id": run_id or uuid.uuid4().hex,
        },
    }


def set_section(
    envelope: dict, name: str, data: Any, *, source: str = "engine"
) -> None:
    envelope["sections"][name] = data
    envelope["section_meta"][name] = {
        "status": "ok",
        "computed_at": utc_now_iso(),
        "source": source,
    }
    if name in envelope["failed_sections"]:
        envelope["failed_sections"].remove(name)


def fail_section(
    envelope: dict, name: str, error: str, *, source: str = "engine"
) -> None:
    envelope["section_meta"][name] = {
        "status": "failed",
        "computed_at": utc_now_iso(),
        "source": source,
        "error": str(error)[:2000],
    }
    if name not in envelope["failed_sections"]:
        envelope["failed_sections"].append(name)


def set_outcome(envelope: dict, code: str, detail: str = "") -> None:
    if code not in CODES:
        raise EnvelopeError(f"unknown outcome code {code!r}")
    envelope["outcome"] = {"code": code, "detail": str(detail or "")[:4000]}


def canonical_payload(envelope: dict) -> str:
    payload = copy.deepcopy(envelope)
    payload.setdefault(RESULT_FIELD, {})["hmac"] = ""
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def sign(envelope: dict, key: bytes) -> str:
    return hmac.new(
        key, canonical_payload(envelope).encode("utf-8"), hashlib.sha256
    ).hexdigest()


def attach_hmac(envelope: dict, key: bytes) -> dict:
    envelope["key_id"] = key_id_for(key)
    envelope[RESULT_FIELD]["hmac"] = sign(envelope, key)
    return envelope


MIN_HEAD_PREFIX = 7


def same_head(left: Any, right: Any) -> bool:
    """Two shas name the same commit: equal, or one is a prefix of the other and at least 7 hex chars long.

    A short prefix (one or two characters) would bind an envelope to almost any head; git's own abbreviation
    floor is the minimum accepted here.
    """
    a = str(left or "").strip().lower()
    b = str(right or "").strip().lower()
    if not a or not b:
        return False
    if a == b:
        return True
    shorter, longer = (a, b) if len(a) < len(b) else (b, a)
    return len(shorter) >= MIN_HEAD_PREFIX and longer.startswith(shorter)


def check_shape(envelope: Any) -> None:
    """Schema checks only (no key needed). Raises :class:`EnvelopeError`."""
    if not isinstance(envelope, dict):
        raise EnvelopeError("envelope must be a dict")
    missing = sorted(set(REQUIRED_FIELDS).difference(envelope))
    if missing:
        raise EnvelopeError(f"envelope missing required fields: {missing}")
    if not isinstance(envelope["schema_version"], str) or envelope["schema_version"] not in KNOWN_SCHEMAS:
        raise EnvelopeError(
            f"unsupported envelope schema_version: {envelope['schema_version']!r}"
        )
    if not isinstance(envelope["sections"], dict):
        raise EnvelopeError("envelope sections must be a dict")
    if not isinstance(envelope["section_meta"], dict):
        raise EnvelopeError("envelope section_meta must be a dict")
    if not isinstance(envelope["failed_sections"], list):
        raise EnvelopeError("envelope failed_sections must be a list")
    outcome = envelope["outcome"]
    code = outcome.get("code") if isinstance(outcome, dict) else None
    if not isinstance(code, str) or code not in CODES:
        raise EnvelopeError("envelope outcome.code is missing or unknown")
    result = envelope[RESULT_FIELD]
    if not isinstance(result, dict):
        raise EnvelopeError(f"envelope {RESULT_FIELD} must be a dict")
    for key in ("hmac", "engine_version", "command", "run_id"):
        if not result.get(key):
            raise EnvelopeError(f"envelope {RESULT_FIELD} missing {key}")


def validate(envelope: Any, key: bytes, *, expect_head: str | None = None) -> None:
    """Schema + key id + signature (+ optional head binding). Raises :class:`EnvelopeError`."""
    check_shape(envelope)
    if envelope["key_id"] != key_id_for(key):
        raise EnvelopeError("envelope key_id does not match the verification key")
    expected = sign(envelope, key)
    signature = envelope[RESULT_FIELD]["hmac"]
    if not isinstance(signature, str) or not signature.isascii() or not hmac.compare_digest(signature, expected):
        raise EnvelopeError("envelope HMAC validation failed")
    if expect_head and not same_head(envelope.get("head_sha"), expect_head):
        raise EnvelopeError("envelope head_sha does not match the delivered head")


def verify_with_keys(
    envelope: Any, keys: dict[str, bytes], *, expect_head: str | None = None
) -> dict:
    """The bus side answer: ``{"signed", "valid", "reason", "host", "key_id", "outcome"}``.

    Never raises. ``signed`` is whether an envelope with the right shape and a non-empty hmac
    was presented at all; ``valid`` only when a key for its host verified it.
    """
    answer = {
        "signed": False,
        "valid": False,
        "reason": "",
        "host": None,
        "key_id": None,
        "outcome": None,
    }
    if not isinstance(envelope, dict):
        answer["reason"] = "no_envelope"
        return answer
    try:
        check_shape(envelope)
    except EnvelopeError as exc:
        answer["reason"] = f"bad_shape: {exc}"
        return answer
    answer.update(
        host=envelope.get("host"),
        key_id=envelope.get("key_id"),
        outcome=envelope["outcome"].get("code"),
    )
    answer["signed"] = bool(envelope[RESULT_FIELD].get("hmac"))
    key = keys.get(str(envelope.get("host") or ""))
    if key is None:
        answer["reason"] = "key_unknown"
        return answer
    try:
        validate(envelope, key, expect_head=expect_head)
    except EnvelopeError as exc:
        answer["reason"] = str(exc)
        return answer
    answer.update(valid=True, reason="ok")
    return answer
