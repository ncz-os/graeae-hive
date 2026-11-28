"""Signing for reviews the engine does not wrap: the STUDIO seat daemon and any other non-engine submitter.

A seat review (``seatreview.py``: the agy / Freebuff / Claude seats) and a review a script submits through the bus run
no worker with the engine, so they carry no envelope and ``HIVE_ENGINE_GATE=enforce`` would refuse every one of them.
This is the small signing path for them: the submitter signs the review it reports with a key of its own, in the SAME
envelope contract (``hive-review/v1``, HMAC-SHA256) the bus already verifies, so the bus needs no new verifier:

* the submitter has a per-source key (``python3 -m hive.engine keygen --path <dir>/<source>.key``; the source name is
  the envelope's ``host``, e.g. ``seat-agy``); the bus holds a copy as ``$HIVE_ENGINE_KEYS_DIR/<source>.key`` (0600),
  distributed by the orchestrator exactly like a host key (``deploy/hive-engine-key.sh --export``, never in a log);
* after it has its verdict it calls :func:`sign_review` and puts the result in ``result["review_envelope"]``. ``job_id`` is the
  id of the REVIEW CHILD the seat is completing (the job it PATCHes done), never the parent's or the reviewed row's id: the
  bus refuses an envelope minted for another job (``binding``). ``repo`` is the child's ``repo``, else its ``project``:

      from hive.engine import bus_sign
      result["review_envelope"] = bus_sign.sign_review(
          job_id=review_child_id, repo=repo, source="seat-agy", key=bus_sign.load_source_key("seat-agy"),
          head_sha=reviewed_head, verdict="approve", model="gemini-3.8-flash", base_sha=merge_base, findings=3,
      )

What this proves, and what it does not: the bus learns that the holder of the ``seat-agy`` key reported THIS verdict
(word, model, head) for THIS job, unmodified, and the gate then applies the same head / family / disagreement checks as
for an engine host. It does not prove the seat reviewed the diff (the engine host's envelope binds a diff hash the
engine computed itself; a seat has no engine to compute one). That is why seat reviews stay tally-only until the seat
signs, and why the bus never signs on a submitter's behalf (a bus signature over unverified input would make the gate
verify its own output).

Stdlib only, no key material in any return value or message.
"""

from __future__ import annotations

import os
from pathlib import Path

from hive.engine import envelope as env_mod

#: ``review_result.command`` of a submitter-signed review (the engine host's is ``review``)
COMMAND = "submitter-review"
_SOURCE_OK = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")


def valid_source(source: str) -> bool:
    """A key file stem: no path separator, no leading dot, never empty (the bus resolves ``<keys_dir>/<source>.key``)."""
    text = str(source or "")
    return bool(text) and not text.startswith(".") and all(ch in _SOURCE_OK for ch in text) and len(text) <= 64


def source_key_path(source: str, env: dict | None = None) -> Path:
    """Where the submitter keeps its key: ``$HIVE_ENGINE_SOURCE_KEYS_DIR`` (default ``~/.config/hive-engine``)."""
    if not valid_source(source):
        raise env_mod.EnvelopeError(f"invalid source name {str(source)[:40]!r}")
    env = os.environ if env is None else env
    base = Path(env.get("HIVE_ENGINE_SOURCE_KEYS_DIR") or "~/.config/hive-engine").expanduser()
    return base / f"{source}.key"


def load_source_key(source: str, env: dict | None = None) -> bytes:
    """The submitter's key with the fleet custody rules (regular file, 0600, >= 32 bytes, no symlink)."""
    return env_mod.load_key(source_key_path(source, env))


def ensure_source_key(source: str, env: dict | None = None) -> tuple[Path, str]:
    """Create the submitter's key if absent; ``(path, key_id)`` (never overwrites, see ``ensure_host_key``)."""
    return env_mod.ensure_host_key(source_key_path(source, env))


def sign_review(
    *,
    job_id: str,
    repo: str,
    source: str,
    key: bytes,
    head_sha: str,
    verdict: str,
    model: str,
    base_sha: str = "",
    summary: str = "",
    findings: int = 0,
    run_id: str | None = None,
) -> dict:
    """A signed ``hive-review/v1`` envelope for a review the submitter ran itself.

    ``head_sha`` is the commit the reviewer was shown (the bus binds an approve to the head the row is judged at);
    ``verdict`` is the word the submitter reports to the bus, which must equal the signed one. ``model`` must name the
    reviewer (the family rule needs it). Raises :class:`hive.engine.envelope.EnvelopeError` on an unusable source name
    or an empty head/verdict/model: a half-filled envelope is never signed.
    """
    if not valid_source(source):
        raise env_mod.EnvelopeError(f"invalid source name {str(source)[:40]!r}")
    word = str(verdict or "").strip().lower().replace("-", "_")
    if not word:
        raise env_mod.EnvelopeError("verdict is empty")
    if not str(head_sha or "").strip():
        raise env_mod.EnvelopeError("head_sha is empty")
    if not str(model or "").strip():
        raise env_mod.EnvelopeError("model is empty")
    envelope = env_mod.new_envelope(
        job_id=job_id,
        repo=repo,
        host=source,
        command=COMMAND,
        key_id=env_mod.key_id_for(key),
        run_id=run_id,
    )
    envelope["head_sha"] = str(head_sha).strip()
    envelope["base_sha"] = str(base_sha or "").strip()
    env_mod.set_section(
        envelope,
        "verdict",
        {
            "verdict": word,
            "model": str(model).strip(),
            "summary": str(summary or "")[:600],
            "findings": int(findings or 0),
        },
        source="submitter",
    )
    env_mod.set_outcome(envelope, "done", f"signed by {source}")
    return env_mod.attach_hmac(envelope, key)
