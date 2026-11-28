"""Ship individual zoder ledger rows or a completed Codex exec token total."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, build_opener

from hive.bus.domain.spend import CALL_LOOKBACK, codex_event_id, codex_tokens, validate_call
from hive.tools.spend_collect import _NoRedirect

BATCH_LINES = 500
MAX_LINE_BYTES = 64 * 1024


def _timestamp(value):
    if type(value) in (int, float):
        return value
    if isinstance(value, str):
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None:
            return stamp.timestamp()
    raise ValueError("expected timezone-aware call timestamp")


def ledger_call(line, event_id, now):
    try:
        raw = json.loads(line)
        if not isinstance(raw, dict) or type(raw.get("calls")) is not int or raw["calls"] != 1:
            return None
        tags = raw.get("tags") or {}
        if not isinstance(tags, dict):
            return None
        stamp = _timestamp(raw.get("ts", raw.get("timestamp")))
        if stamp < now - CALL_LOOKBACK:
            return None
        provider, model = raw.get("provider") or tags.get("provider"), raw.get("model") or tags.get("model")
        if isinstance(model, str) and not provider and "/" in model:
            provider = model.split("/", 1)[0]
        call = {
            "event_id": event_id,
            "calls": 1,
            "observed_at": stamp,
            "provider": provider,
            "model": model,
            "tokens_in": raw["tokens_in"],
            "tokens_out": raw["tokens_out"],
            "cache_hit_tokens": tags.get("cache_hit_tokens") or 0,
            "job_id": tags.get("job_id", raw.get("job_id")),
            "auth_method": tags.get("auth_method") if tags.get("auth_method") in ("api", "subscription") else None,
        }
        validate_call(call, now)
        return call
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return None


def _line(stream):
    first = stream.readline(MAX_LINE_BYTES)
    rest = first
    while len(rest) == MAX_LINE_BYTES and not rest.endswith(b"\n"):
        rest = stream.readline(MAX_LINE_BYTES)
    return (first if rest is first else b"") if rest.endswith(b"\n") else None


def ship_ledger(ledger, checkpoint, host, post, *, now=None):
    now = time.time() if now is None else now
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    with checkpoint.with_suffix(checkpoint.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            saved = json.loads(checkpoint.read_text())
        except FileNotFoundError:
            saved = {}
        with ledger.open("rb") as stream:
            stat = os.fstat(stream.fileno())
            first = _line(stream)
            if first is None:
                return 0
            identity = f"{host}:{stat.st_dev}:{stat.st_ino}:{hashlib.sha256(first).hexdigest()}"
            offset = saved.get("offset", 0) if saved.get("ledger") == identity else 0
            stream.seek(offset if 0 <= offset <= stat.st_size else 0)
            count = 0
            while True:
                batch = []
                complete = 0
                offset = stream.tell()
                for _ in range(BATCH_LINES):
                    start = stream.tell()
                    line = _line(stream)
                    if line is None:
                        break
                    complete += 1
                    offset = stream.tell()
                    if line:
                        event_id = hashlib.sha256(f"{identity}:{start}:".encode() + line).hexdigest()
                        call = ledger_call(line, event_id, now)
                        if call:
                            batch.append(call)
                if batch:
                    post(batch)
                    count += len(batch)
                if complete:
                    temporary = checkpoint.with_suffix(checkpoint.suffix + ".tmp")
                    temporary.write_text(json.dumps({"ledger": identity, "offset": offset}))
                    temporary.replace(checkpoint)
                if complete < BATCH_LINES:
                    return count


def ship_codex(path, job_id, model, host, post, *, started):
    with path.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        stream.seek(max(0, stat.st_size - 128 * 1024))
        tail = stream.read().decode("utf-8", "replace")
    total = codex_tokens(tail)
    if total is None:
        raise ValueError("missing Codex token footer")
    event_id = codex_event_id(host, job_id, started)
    post(
        [
            {
                "event_id": event_id,
                "calls": 1,
                "observed_at": stat.st_mtime,
                "provider": "codex",
                "model": model,
                "tokens_total": total,
                "job_id": job_id,
            }
        ]
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bus", default=os.getenv("HIVE_SPEND_BUS_URL"))
    parser.add_argument("--actor", default=os.getenv("HIVE_SPEND_ACTOR"))
    parser.add_argument("--ledger", type=Path, default=Path.home() / ".zoder" / "ledger.jsonl")
    parser.add_argument("--checkpoint", type=Path, default=Path.home() / ".zoder" / "hive-spend-offset.json")
    parser.add_argument("--codex-output", type=Path)
    parser.add_argument("--job-id")
    parser.add_argument("--model")
    parser.add_argument("--claimed-at", type=float, help="job claim start timestamp")
    args = parser.parse_args(argv)
    actor = (args.actor or "").split(":")
    token = os.getenv("HIVE_SPEND_INGEST_TOKEN")
    if len(actor) < 5 or actor[:3] != ["urn", "agent", "system"] or not args.bus or not token:
        parser.error("a bus URL, registered system actor and HIVE_SPEND_INGEST_TOKEN are required")
    parsed = urlsplit(args.bus)
    if (
        parsed.scheme != "https"
        and not (parsed.scheme == "http" and parsed.hostname in {"localhost", "127.0.0.1", "::1"})
    ) or not parsed.hostname:
        parser.error("the bus URL must use HTTPS or loopback HTTP")
    if args.codex_output and not (args.job_id and args.model and args.claimed_at is not None):
        parser.error("--codex-output requires --job-id, --model and --claimed-at")
    headers = {"Content-Type": "application/json", "X-Hive-Actor": args.actor, "X-Hive-Spend-Token": token}
    if shared_secret := os.getenv("HIVE_SHARED_SECRET"):
        headers["X-Hive-Token"] = shared_secret
    opener = build_opener(_NoRedirect())

    def post(calls):
        request = Request(args.bus.rstrip("/") + "/v1/stats/spend/calls", json.dumps(calls).encode(), headers)
        with opener.open(request, timeout=20) as response:
            result = json.load(response)
            if result["inserted"] + result["ignored"] != len(calls):
                raise ValueError("incomplete acknowledgment")

    try:
        if args.codex_output:
            ship_codex(args.codex_output, args.job_id, args.model, actor[3].lower(), post, started=args.claimed_at)
        else:
            ship_ledger(args.ledger, args.checkpoint, actor[3].lower(), post)
    except (OSError, ValueError, KeyError, TypeError):
        print("Spend shipping failed. Acknowledged ledger batches are checkpointed.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
