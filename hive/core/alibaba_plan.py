"""Client for the fleet-wide Alibaba plan execution lease."""

import contextlib
import io
import json
import math
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import uuid
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

PROVIDER = "alibaba-plan"
RUNGS = frozenset({"alibaba_flash", "alibaba_max", "alibaba_max_preview"})
TTL = 60
HTTP_TIMEOUT = 3
_STATUS_PREFIX = r'\b(?:HTTP(?:/\d(?:\.\d)?)?(?: error)?[=:\s]+|status(?:[ _]?code)?["\s:=]+)'
_QUOTA_STATUSES = {"402", "429"}
_DENIAL_STATUSES = {"401", "403"}
_STATUS_FIELDS = ("status", "status_code", "statusCode", "code")
_ERROR_FIELDS = ("message", "detail", "data", "error")
_QUOTA_NOTICE = re.compile(
    _STATUS_PREFIX + r"(?:402|429)\b|"
    r"\b(?:insufficient_quota|quota[_ ]exceeded|Throttling\.(?:RateQuota|AllocationQuota)|"
    r"(?:token plan|subscription) usage limit (?:reached|exceeded))\b",
    re.I,
)
_DENIAL_NOTICE = re.compile(
    _STATUS_PREFIX + r"(?:401|403)\b|"
    r"\b(?:account|(?:token )?plan|subscription) (?:is |has been )?(?:banned|suspended)\b",
    re.I,
)
_PLAN_ATTRIBUTION = re.compile(r"\b(?:Alibaba|DashScope|token[- ]plan)\b", re.I)
_PROVIDER_DIAGNOSTIC = re.compile(
    r"API(?:Call)?Error|^(?:Error:|HTTP\b|(?:account|token plan|subscription)\b)",
    re.I,
)


def _plan_attribution(value):
    if isinstance(value, dict):
        return any(
            _plan_attribution(value.get(key))
            for key in ("provider", "model", "url", "message", "detail", "data", "error")
        )
    return isinstance(value, str) and (bool(_PLAN_ATTRIBUTION.search(value)) or plan_alias(value))


def cooling_response(error, *, diagnostic=False):
    """Recognize plan stop signals, requiring attribution for unscoped denials."""
    attributed = not diagnostic or _plan_attribution(error)
    if diagnostic and isinstance(error, str) and not (attributed or _PROVIDER_DIAGNOSTIC.search(error.strip())):
        return False
    return _cooling_response(error, attributed=attributed, allow_status=type(error) is int and not diagnostic)


def _cooling_response(error, *, attributed, allow_status=False):
    if isinstance(error, dict):
        return any(
            _cooling_response(error.get(key), attributed=attributed, allow_status=key in _STATUS_FIELDS)
            for key in (*_STATUS_FIELDS, *_ERROR_FIELDS)
        )
    if not isinstance(error, (int, str)):
        return False
    value = str(error).strip().lower()
    if allow_status and (value in _QUOTA_STATUSES or (attributed and value in _DENIAL_STATUSES)):
        return True
    if value == "429_spent_quota" or _QUOTA_NOTICE.search(value):
        return True
    return attributed and (value in {"ban", "banned", "suspended"} or bool(_DENIAL_NOTICE.search(value)))


def plan_endpoint(url):
    try:
        host = urlsplit(str(url or "")).hostname or ""
    except ValueError:
        return False
    return host.startswith("token-plan.") and host.endswith(".aliyuncs.com")


def _normalized_routes(route):
    names = (
        part.strip().lower().removeprefix("route:").split("=", 1)[0].strip()
        for part in str(route or "").split(",")
    )
    return tuple(name for name in names if name)


def plan_alias(route):
    return any(
        name in RUNGS or name == PROVIDER or name.startswith(
            ("alibaba-plan/", "alibaba-plan-", "alibaba_plan_", "custom.alibaba_plan_")
        )
        for name in _normalized_routes(route)
    )


def plan_route_in_config(route, config):
    if not config:
        return False
    agents = config.get("agents") or {}
    models = (config.get("providers") or {}).get("models") or {}
    for name in _normalized_routes(route):
        ref = str((agents.get(name) or {}).get("model_provider") or name)
        if plan_alias(ref):
            return True
        namespace, separator, key = ref.partition(".")
        profile = models.get(ref)
        if not profile and separator:
            profile = (models.get(namespace) or {}).get(key)
        if profile and plan_endpoint(profile.get("base_url") or profile.get("uri")):
            return True
    return False


def configured_plan_route(route, env=None):
    if plan_alias(route):
        return True
    if not _normalized_routes(route):
        return False
    env = os.environ if env is None else env
    path = Path(env.get("HIVE_ZODER_CONFIG") or "~/.zoder/config.toml").expanduser()
    try:
        with path.open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError):
        return False
    return plan_route_in_config(route, config)


def post(path, body=None, *, actor=None, env=None):
    env = os.environ if env is None else env
    bus = env.get("HIVE_BUS_URL") or env.get("HIVE_URL")
    if not bus:
        return None
    headers = {"Content-Type": "application/json", "X-Hive-Actor": actor or env.get("HIVE_ACTOR_URN", "")}
    if env.get("HIVE_SHARED_SECRET"):
        headers["X-Hive-Token"] = env["HIVE_SHARED_SECRET"]
    try:
        request = Request(bus.rstrip("/") + "/v1/slots" + path, json.dumps(body).encode(), method="POST")
        for name, value in headers.items():
            request.add_unredirected_header(name, value)
        with urlopen(request, timeout=HTTP_TIMEOUT) as response:
            result = json.load(response)
        return result if isinstance(result, dict) else None
    except (OSError, ValueError, HTTPException):
        return None


class Lease:
    def __init__(self, lease_id, started, *, actor=None, env=None, ttl=TTL):
        self.id = lease_id
        self.actor = actor
        self.env = env
        self.ttl = ttl
        self.renew_at = started + ttl / 3

    @classmethod
    def acquire(cls, *, job_id=None, actor=None, host=None, env=None, ttl=TTL):
        started = time.monotonic()
        result = post(
            "/acquire",
            {
                "provider": PROVIDER, "holder": f"job-launch:{job_id}" if job_id else str(uuid.uuid4()),
                "holder_kind": "hive_job" if job_id else "tool",
                "host": host or socket.gethostname(), "job_id": job_id, "ttl_s": ttl,
            },
            actor=actor, env=env,
        )
        lease_id = (result or {}).get("lease_id")
        if not isinstance(lease_id, str) or not lease_id:
            return None
        lease = cls(lease_id, started, actor=actor, env=env, ttl=ttl)
        if time.monotonic() >= lease.renew_at:
            lease.release()
            return None
        return lease

    def _post(self, operation, body=None):
        return post(f"/{self.id}/{operation}", body, actor=self.actor, env=self.env)

    def renew_if_due(self):
        started = time.monotonic()
        if started < self.renew_at:
            return True
        result = self._post("renew", {"ttl_s": self.ttl})
        if not result or result.get("lease_id") != self.id:
            return False
        self.renew_at = started + self.ttl / 3
        return True

    def cool(self):
        return self._post("cool")

    def release(self):
        self._post("release")


def guarded_read(request, *, urlopen, timeout, limit=None, env=None):
    """Read one direct, non-streaming request under its own lease."""
    if not plan_endpoint(request.full_url):
        with urlopen(request, timeout=timeout) as response:
            return response.read() if limit is None else response.read(limit)
    # Allow enough time to abort a blocking socket operation on renewal loss.
    ttl = TTL if timeout is None else math.ceil(max(TTL, min(86400, timeout * 3)))
    lease = Lease.acquire(env=env, ttl=ttl)
    if lease is None:
        raise PlanUnavailable()
    done = threading.Event()
    lost = threading.Event()
    transport = None

    def heartbeat():
        while not done.wait(max(0, lease.renew_at - time.monotonic())):
            if not lease.renew_if_due():
                lost.set()
                if transport is not None:
                    with contextlib.suppress(OSError):
                        transport.shutdown(socket.SHUT_RDWR)
                return

    holder = threading.Thread(target=heartbeat, daemon=True)
    holder.start()
    try:
        with urlopen(request, timeout=timeout) as response:
            # urllib's HTTPResponse owns the open socket while reading a body.
            transport = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
            if lost.is_set():
                raise PlanUnavailable()
            raw = response.read() if limit is None else response.read(limit)
        if lost.is_set():
            raise PlanUnavailable()
        try:
            payload = json.loads(raw)
            error = payload.get("error") if isinstance(payload, dict) else None
            if cooling_response(error):
                lease.cool()
        except (ValueError, TypeError):
            pass
        return raw
    except HTTPError as exc:
        with exc:
            try:
                raw = exc.read(2048)
            except OSError:
                raw = b""
        try:
            payload = json.loads(raw)
        except (ValueError, TypeError):
            payload = None
        if (
            cooling_response(exc.code)
            or cooling_response(raw.decode(errors="replace"))
            or cooling_response(payload)
        ):
            lease.cool()
        raise HTTPError(exc.url, exc.code, exc.reason, exc.headers, io.BytesIO(raw)) from exc
    finally:
        done.set()
        holder.join()
        lease.release()


class PlanUnavailable(OSError):
    pass


# Install the parent-death signal in a single-threaded launcher so a worker
# killed between starting the subprocess and beginning its heartbeat cannot
# leave that subprocess running after the lease expires.
PARENT_GUARD = """
import ctypes
import os
import signal
import sys

parent = int(sys.argv[1])
if ctypes.CDLL(None).prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
    sys.exit(75)
try:
    os.execvp(sys.argv[2], sys.argv[2:])
except OSError as exc:
    print(exc, file=sys.stderr)
    sys.exit(127 if isinstance(exc, FileNotFoundError) else 126)
"""


def guarded_command(command):
    if sys.platform == "linux":
        return [sys.executable, "-c", PARENT_GUARD, str(os.getpid()), *command]
    return command


def run_guarded(command, *, cwd, env, timeout):
    """Run a standalone plan invocation with heartbeat and bounded cleanup."""
    lease = Lease.acquire(env=env)
    if lease is None:
        raise PlanUnavailable()
    try:
        # File-backed output can drain while the leader stays waitable, even
        # if a descendant inherits either output stream.
        with (
            tempfile.TemporaryFile(mode="w+t") as stdout_file,
            tempfile.TemporaryFile(mode="w+t") as stderr_file,
            subprocess.Popen(
                guarded_command(command), cwd=cwd, env=env, start_new_session=True,
                stdout=stdout_file, stderr=stderr_file,
            ) as child,
        ):
            deadline = time.monotonic() + timeout
            try:
                while (remaining := deadline - time.monotonic()) > 0:
                    if not lease.renew_if_due():
                        raise PlanUnavailable()
                    if hasattr(os, "WNOWAIT"):
                        exited = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG) is not None
                    else:
                        exited = child.poll() is not None
                    if exited:
                        break
                    time.sleep(min(0.1, remaining))
                else:
                    raise subprocess.TimeoutExpired(command, timeout)
            finally:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                child.wait()
            stdout_file.seek(0)
            stderr_file.seek(0)
            stdout, stderr = stdout_file.read(), stderr_file.read()
            if any(cooling_response(line, diagnostic=True) for line in stderr.splitlines()):
                lease.cool()
            return subprocess.CompletedProcess(command, child.returncode, stdout, stderr)
    finally:
        lease.release()
