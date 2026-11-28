#!/usr/bin/env python3
"""Run a command while holding a Hive subscription slot."""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import suppress
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hive.core.alibaba_plan import cooling_response

TEMPFAIL = 75


class BusUnavailable(Exception):
    pass


class RequestRejected(Exception):
    pass


def post(path, payload=None, *, timeout=5):
    url = os.environ.get("HIVE_BUS_URL") or os.environ.get("HIVE_URL")
    if not url:
        raise BusUnavailable("set HIVE_BUS_URL or HIVE_URL")
    try:
        request = Request(
            url.rstrip("/") + "/v1/slots" + path,
            json.dumps(payload).encode(),
            {"Content-Type": "application/json"},
            method="POST",
        )
        request.add_unredirected_header("X-Hive-Actor", os.getenv("HIVE_ACTOR_URN", ""))
        token = os.getenv("HIVE_SHARED_SECRET")
        if token:
            request.add_unredirected_header("X-Hive-Token", token)
        with urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except HTTPError as exc:
        with exc:
            if exc.code == 409:
                try:
                    detail = json.load(exc)
                    reason = (
                        f"{detail['provider']} slot unavailable ({detail['held']}/{detail['cap']} held), "
                        f"retry in about {detail['retry_after_s']}s"
                    )
                except (ValueError, KeyError, TypeError):
                    reason = "slot unavailable (HTTP 409)"
                raise RequestRejected(reason) from exc
            if exc.code < 500:
                raise RequestRejected(f"bus rejected slot request (HTTP {exc.code})") from exc
        raise BusUnavailable(f"bus returned HTTP {exc.code}") from exc
    except (URLError, OSError, ValueError, HTTPException) as exc:
        raise BusUnavailable("bus unavailable or returned an invalid response") from exc


def message(text):
    print(f"provider_slot: {text}", file=sys.stderr)


def stop_group(child, signum, grace):
    with suppress(ProcessLookupError):
        os.killpg(child.pid, signum)
    # Keep the child unreaped until the final signal, so its group ID is
    # still reserved even if the command exits at the first signal.
    time.sleep(grace)
    with suppress(ProcessLookupError):
        os.killpg(child.pid, signal.SIGKILL)
    child.wait()


def plan_error(line, *, stderr):
    try:
        event = json.loads(line)
        if isinstance(event, dict) and event.get("type") == "error":
            return cooling_response(event, diagnostic=True)
    except (ValueError, RecursionError):
        pass
    return stderr and cooling_response(line, diagnostic=True)


def relay_plan_output(stream, target, report_cooling, *, stderr=False):
    """Relay output while inspecting only structured errors and stderr diagnostics."""
    with stream:
        for raw in iter(lambda: stream.readline(65536), b""):
            line = raw.decode(errors="replace")
            if hasattr(target, "buffer"):
                target.buffer.write(raw)
            else:
                target.write(line)
            target.flush()
            if plan_error(line, stderr=stderr):
                report_cooling()


def run(args):
    received = None
    lease_id = None
    child = None
    reporters = []
    cooling_lock = threading.Lock()
    cooled = False
    provider = args.provider.strip().lower()
    alibaba = provider in {"alibaba", "alibaba-plan"} or provider.startswith("alibaba-plan-")
    plan = alibaba or provider.endswith("-plan") or provider in {
        "mimo", "xiaomi", "xiaomi-mimo", "xiaomi-mimo-pro", "minimax", "minimax-flash", "minimax-m3",
    }
    fail_open = args.fail_open and not plan
    timeout = min(5, args.ttl / 3)
    grace = min(2, args.ttl / 3)

    def on_signal(signum, _frame):
        nonlocal received
        received = signum

    def report_cooling():
        nonlocal cooled
        with cooling_lock:
            if cooled:
                return
            try:
                post(f"/{lease_id}/cool", timeout=timeout)
                cooled = True
            except (BusUnavailable, RequestRejected) as exc:
                message(f"cooling report failed: {exc}")

    handlers = {sig: signal.signal(sig, on_signal) for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        next_renewal = time.monotonic() + args.ttl / 3
        try:
            lease = post(
                "/acquire",
                dict(
                    provider=args.provider,
                    holder=args.holder,
                    holder_kind=args.kind,
                    host=args.host,
                    ttl_s=args.ttl,
                    job_id=args.job_id,
                ),
                timeout=timeout,
            )
            lease_id_value = lease["lease_id"]
            if not isinstance(lease_id_value, str) or not lease_id_value:
                raise BusUnavailable("invalid slot lease")
            lease_id = lease_id_value
            if plan and time.monotonic() >= next_renewal:
                message("slot acquisition took too long")
                return TEMPFAIL
        except RequestRejected as exc:
            message(exc)
            return TEMPFAIL
        except (BusUnavailable, KeyError, TypeError) as exc:
            message(exc)
            if not fail_open:
                return TEMPFAIL
        if received:
            return 128 + received

        try:
            command = args.command
            if alibaba and sys.platform == "linux":
                command = [sys.executable, __file__, "--exec-parent", str(os.getpid()), *command]
            child = subprocess.Popen(
                command, start_new_session=True,
                stdout=subprocess.PIPE if alibaba else None,
                stderr=subprocess.PIPE if alibaba else None,
            )
            if alibaba:
                for stream, target, stderr in ((child.stdout, sys.stdout, False), (child.stderr, sys.stderr, True)):
                    reporter = threading.Thread(
                        target=relay_plan_output, args=(stream, target, report_cooling),
                        kwargs={"stderr": stderr}, daemon=True,
                    )
                    reporter.start()
                    reporters.append(reporter)
        except OSError as exc:
            message(exc)
            return 127 if isinstance(exc, FileNotFoundError) else 126

        while True:
            if received:
                stop_group(child, received, grace)
                return 128 + received
            if alibaba and sys.platform == "linux":
                exited = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                if exited is not None:
                    with suppress(ProcessLookupError):
                        os.killpg(child.pid, signal.SIGKILL)
                    status = child.wait()
                else:
                    status = None
            else:
                status = child.poll()
            if status is not None:
                return status if status >= 0 else 128 - status
            now = time.monotonic()
            if lease_id and now >= next_renewal:
                next_renewal = now + args.ttl / 3
                try:
                    response = post(f"/{lease_id}/renew", {"ttl_s": args.ttl}, timeout=timeout)
                    if not isinstance(response, dict) or response.get("lease_id") != lease_id:
                        raise BusUnavailable("invalid slot renewal")
                except (BusUnavailable, RequestRejected) as exc:
                    message(f"renewal failed: {exc}")
                    if not fail_open:
                        stop_group(child, signal.SIGTERM, grace)
                        return TEMPFAIL
            time.sleep(min(0.1, args.ttl / 6))
    finally:
        if child is not None and child.returncode is None:
            stop_group(child, signal.SIGTERM, grace)
        for reporter in reporters:
            reporter.join(timeout=timeout + 0.25)
        if lease_id:
            try:
                post(f"/{lease_id}/release", timeout=timeout)
            except (BusUnavailable, RequestRejected) as exc:
                message(f"release failed: {exc}")
        for sig, handler in handlers.items():
            signal.signal(sig, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    launch = sub.add_parser("run")
    launch.add_argument("--provider", required=True)
    launch.add_argument("--holder", required=True)
    launch.add_argument("--kind", required=True, choices=["hive_job", "lieutenant", "session", "tool"])
    launch.add_argument("--host", default=socket.gethostname())
    launch.add_argument("--job-id")
    launch.add_argument("--ttl", type=int, default=1800)
    mode = launch.add_mutually_exclusive_group()
    mode.add_argument("--fail-open", action="store_true")
    mode.add_argument("--fail-closed", dest="fail_open", action="store_false")
    launch.set_defaults(fail_open=False)
    launch.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ["--"]:
        args.command.pop(0)
    if not args.command:
        launch.error("a command is required after --")
    if not 1 <= args.ttl <= 86400:
        launch.error("--ttl must be between 1 and 86400 seconds")
    return run(args)


def exec_parent_bound(parent, command):
    """Kill the immediate command if its lease-holding wrapper dies on Linux."""
    import ctypes

    if ctypes.CDLL(None).prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
        return TEMPFAIL
    try:
        os.execvp(command[0], command)
    except OSError as exc:
        message(exc)
        return 127 if isinstance(exc, FileNotFoundError) else 126


if __name__ == "__main__":
    if sys.argv[1:2] == ["--exec-parent"]:
        sys.exit(exec_parent_bound(int(sys.argv[2]), sys.argv[3:]))
    sys.exit(main())
