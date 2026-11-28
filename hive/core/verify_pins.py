"""Immutable Git inputs on deterministic verify jobs, transported in their persisted brief."""

import re
from collections.abc import Mapping

MARKER = "VERIFY_COMMITS_V1"
_COMMIT = r"(?:[0-9a-f]{40}|[0-9a-f]{64})"
_PAIR = re.compile(rf"{MARKER} ({_COMMIT}) ({_COMMIT})")


def full_commit(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(_COMMIT, value) is not None


def parse(description: str) -> tuple[str, str] | None:
    lines = [line for line in description.splitlines() if line.strip().startswith("VERIFY_COMMITS_")]
    if not lines:
        return None
    match = _PAIR.fullmatch(lines[0]) if len(lines) == 1 else None
    if not match or len(match[1]) != len(match[2]):
        raise ValueError("invalid_verify_pin")
    return match[1], match[2]


def line(head: str, base: str) -> str:
    value = f"{MARKER} {head} {base}"
    if parse(value) != (head, base):
        raise ValueError("invalid_verify_pin")
    return value


def refusal(description: str, result: Mapping) -> str | None:
    try:
        pair = parse(description)
    except ValueError:
        return "invalid_verify_pin"
    if pair and (result.get("head_sha"), result.get("base_sha")) != pair:
        return "verify_pin_mismatch"
    return None
