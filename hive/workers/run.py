"""Unified harness worker loop.

One loop for every harness. The per-harness differences live in the Phase-B
adapters (`hive/harness/*`): the loop only does register → heartbeat → claim →
execute → complete/fail, and folds telemetry into the job result.

Transport: REST via the adapter (sync urllib). MCP is the *interactive* surface
(a human session calling hive_job_* tools), not the worker mechanism. WSS is not
used (the fleet dropped it).

Usage:
    from hive.harness import get_harness_adapter
    from hive.workers.run import HarnessWorker

    adapter = get_harness_adapter("codex")
    adapter._executor = codex_executor(binary="codex")   # CLI hook
    HarnessWorker(adapter, host="hydra").run_forever()
"""

from __future__ import annotations

import logging
import os
import socket
import subprocess
import time
from collections.abc import Callable
from typing import Any

import hive
from hive.engine import container as engine_container
from hive.harness.base import HarnessRegistration
from hive.harness.generic import GenericAdapter
from hive.workers import host_gates

logger = logging.getLogger("hive.worker")


def resolve_worker_version(explicit: str | None = None) -> str:
    """Which build this worker registers as: explicit arg > HIVE_WORKER_BUILD > package."""
    if explicit:
        return explicit
    build = (os.environ.get("HIVE_WORKER_BUILD") or "").strip()
    if build:
        return build
    return hive.__version__


# The engine image digest is a host property, not a per-heartbeat fact: probe
# once per process (5 s cap) and reuse the answer, including None.
_ENGINE_DIGEST: dict[str, Any] = {"ready": False, "value": None}


def _reset_engine_digest_cache() -> None:
    """Forget the cached engine digest (tests; the loop never calls this)."""
    _ENGINE_DIGEST["ready"] = False
    _ENGINE_DIGEST["value"] = None


def resolve_engine_digest() -> str | None:
    """Digest of the ``localhost/hive-engine`` image this host would launch.

    ``HIVE_ENGINE_DIGEST`` wins when set; otherwise ``<runtime> image inspect``
    via :func:`hive.engine.container.detect_runtime`. Any failure (no runtime,
    missing image, timeout, ...) yields None — this never raises.
    """
    try:
        if _ENGINE_DIGEST["ready"]:
            return _ENGINE_DIGEST["value"]
        env_digest = (os.environ.get("HIVE_ENGINE_DIGEST") or "").strip()
        if env_digest:
            # Explicit env: cheap to re-read, stays live if the env changes.
            return env_digest
        runtime = engine_container.detect_runtime()
        if not runtime:
            value = None
        else:
            out = subprocess.run(
                [runtime, "image", "inspect", "--format", "{{.Digest}}", engine_container.IMAGE],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            value = out.stdout.strip() or None if out.returncode == 0 else None
        _ENGINE_DIGEST["ready"] = True
        _ENGINE_DIGEST["value"] = value
        return value
    except Exception:  # noqa: BLE001 - digest must never break the loop
        return None


class HarnessWorker:
    """Drive one harness adapter as an autonomous worker."""

    def __init__(
        self,
        adapter: GenericAdapter,
        *,
        urn: str | None = None,
        host: str = "",
        capabilities: list[str] | None = None,
        version: str | None = None,
        working_set: dict[str, Any] | None = None,
        poll_interval: float = 30.0,
        heartbeat_interval: float = 15.0,
        claim_timeout_retries: int = 3,
    ) -> None:
        self.adapter = adapter
        self.urn = urn
        self.host = host or socket.gethostname().split(".")[0]
        self.capabilities = capabilities or []
        self.version = resolve_worker_version(version)
        # What this worker is touching — files/languages/architectures/repo — so
        # peers can see it (advertised on heartbeat; read via peers_working_set).
        self.working_set: dict[str, Any] = working_set or {}
        self.poll_interval = poll_interval
        self.heartbeat_interval = heartbeat_interval
        self.claim_timeout_retries = claim_timeout_retries
        self._last_heartbeat = 0.0
        self._last_message_ts = 0.0
        # Host gates (NG-GH-70): evaluated before every claim. ``_directives``
        # holds the last heartbeat answer's directives (e.g. "drain"); ``gates``
        # holds the last evaluated {draining, build_busy, disk_full} triple.
        self._directives: list[str] = []
        self.gates: dict[str, bool] = {
            "draining": False,
            "build_busy": False,
            "disk_full": False,
        }
        # Optional peer-message callback (awareness/coordination): called with
        # each new message addressed to this worker (+ broadcasts).
        self.on_message: Callable[[dict[str, Any]], None] | None = None

    # -- lifecycle ----------------------------------------------------------

    def register(self) -> str:
        if self.urn:
            return self.urn
        reg = HarnessRegistration(
            harness_kind=self.adapter.harness_kind,
            harness_version=self.version,
            capabilities=self.capabilities,
            cost_tier=self.adapter.cost_tier,
            host=self.host,
        )
        self.urn = self.adapter.register(reg)
        self._last_heartbeat = time.time()
        logger.info("registered %s as %s", self.adapter.harness_kind, self.urn)
        return self.urn

    def _maybe_heartbeat(self, *, force: bool = False) -> None:
        now = time.time()
        if force or now - self._last_heartbeat >= self.heartbeat_interval:
            payload: dict[str, Any] = {"status": "online", "host": self.host}
            if self.working_set:
                payload["working_set"] = self.working_set
            # Which engine image this host would launch (None when unknown);
            # never raises, never blocks the loop.
            payload["engine_digest"] = resolve_engine_digest()
            # Advertise the current gate state so the bus can see why this
            # worker is idle; gates never raise, so this is always safe.
            try:
                gates = host_gates.evaluate(self._directives)
            except Exception:  # noqa: BLE001 - gates must not break heartbeats
                gates = {"draining": False, "build_busy": False, "disk_full": False}
            self.gates = gates
            payload.update(gates)
            try:
                answer = self.adapter.heartbeat(self.urn, payload)
                self._last_heartbeat = now
                # Record bus directives (e.g. "drain") for the next claim gate.
                try:
                    self._directives = host_gates.extract_directives(answer)
                except Exception:  # noqa: BLE001 - a bad answer must not wedge us
                    self._directives = []
            except Exception as e:  # noqa: BLE001 - keep the loop alive
                logger.warning("heartbeat failed for %s: %s", self.urn, e)

    def set_working_set(self, **fields: Any) -> None:
        """Replace/merge the advertised working set; sent on the next heartbeat."""
        self.working_set.update({k: v for k, v in fields.items() if v is not None})
        self._maybe_heartbeat(force=True)

    def offload(
        self,
        *,
        kind: str,
        description: str | None = None,
        required_capabilities: list[str] | None = None,
        eligible_kinds: list[str] | None = None,
        project: str | None = None,
        parent_job_id: str | None = None,
    ) -> dict[str, Any]:
        """Hand work to another worker: submit a capability-routed sub-job.

        The bus arbitrates the claim (no double-work); ``parent_job_id`` records
        the lineage. Announce intent so peers know before the claim.
        """
        self.announce(
            f"job.offered:{kind}",
            {"by": self.urn, "kind": kind, "eligible_kinds": eligible_kinds},
        )
        return self.adapter.submit_job(
            submitter_urn=self.urn,
            kind=kind,
            description=description,
            required_capabilities=required_capabilities,
            eligible_kinds=eligible_kinds,
            project=project,
            parent_job_id=parent_job_id,
        )

    # -- awareness / communication / coordination ---------------------------

    def announce(self, topic: str, payload: dict[str, Any], *, to_urn: str | None = None) -> None:
        """Publish a Hive message (to_urn=None broadcasts) so peers can react."""
        try:
            self.adapter.publish_message(from_urn=self.urn, topic=topic, payload=payload, to_urn=to_urn)
        except Exception as e:  # noqa: BLE001
            logger.warning("announce(%s) failed: %s", topic, e)

    def poll_messages(self) -> list[dict[str, Any]]:
        """Fetch messages for this worker (+ broadcasts) since the last poll.

        Each new message is delivered to ``self.on_message`` if set. Returns the
        raw list. Never raises — a message-poll failure must not stop work.
        """
        try:
            msgs = self.adapter.list_messages(
                to_urn=self.urn,
                since=self._last_message_ts or None,
                limit=50,
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("message poll failed: %s", e)
            return []
        for m in msgs:
            self._last_message_ts = max(self._last_message_ts, float(m.get("ts") or 0))
            if self.on_message is not None:
                try:
                    self.on_message(m)
                except Exception:  # noqa: BLE001
                    logger.exception("on_message handler raised for %r", m.get("id"))
        return msgs

    # -- one unit of work ---------------------------------------------------

    def run_once(self) -> bool:
        """Claim and run one job.

        Returns True if a job was CLAIMED — whether it then succeeded or failed
        (a handled job means the loop should poll again immediately, no sleep).
        Returns False only when nothing was claimable.

        Host gates are evaluated BEFORE the claim: while draining, build-busy,
        or disk-full, no claim is attempted and False is returned. A running
        job is never interrupted — gates only guard the claim.
        """
        self._maybe_heartbeat()
        try:
            gates = host_gates.evaluate(self._directives)
        except Exception:  # noqa: BLE001 - gates must not break the loop
            gates = {"draining": False, "build_busy": False, "disk_full": False}
        self.gates = gates
        if host_gates.blocked(gates):
            tripped = sorted(k for k, v in gates.items() if v)
            logger.info("worker gated (%s); skipping claim", ",".join(tripped))
            return False
        job = self.adapter.claim(self.urn)
        if not job:
            return False
        job_id = job.get("id")
        if not job_id:
            logger.warning("claim returned a job without id: %r", job)
            return False
        logger.info("claimed %s (%s)", job_id, job.get("kind"))
        try:
            result = self.adapter.execute(self.urn, job)
        except Exception as e:  # noqa: BLE001 - execution and reporting are separate
            logger.exception("job %s execution raised", job_id)
            result = {"error": str(e), "exception_type": type(e).__name__}
        failed = bool(result.get("error")) or result.get("exit_code", 0) != 0
        try:
            if failed:
                # Keep stderr/exit code and provider evidence intact for the
                # bus's infrastructure retry policy; prose alone loses cause.
                if hasattr(self.adapter, "fail_result"):
                    self.adapter.fail_result(self.urn, job_id, result)
                else:
                    self.adapter.fail(self.urn, job_id, result.get("error") or str(result))
            else:
                self.adapter.complete(self.urn, job_id, result)
                logger.info("completed %s", job_id)
        except Exception as e:  # noqa: BLE001
            # A lost completion response is not a failed execution. Sending a
            # subsequent failure can overwrite a successfully committed done.
            logger.error("result-report for %s failed: %s", job_id, e)
        return True

    def run_forever(self, *, max_iterations: int | None = None) -> None:
        """Poll-claim-execute until stopped. Sleeps ``poll_interval`` when idle."""
        self.register()
        self._maybe_heartbeat(force=True)
        self.announce(
            "worker.online",
            {"host": self.host, "capabilities": self.capabilities, "urn": self.urn},
        )
        iterations = 0
        while max_iterations is None or iterations < max_iterations:
            iterations += 1
            self.poll_messages()
            try:
                handled = self.run_once()
            except KeyboardInterrupt:
                logger.info("worker interrupted; exiting")
                return
            except Exception as e:  # noqa: BLE001 - never let the loop die
                logger.exception("run_once error: %s", e)
                handled = False
            if not handled:
                time.sleep(self.poll_interval)


def main(adapter_factory: Callable[[], GenericAdapter], argv: list[str] | None = None) -> int:
    """Thin CLI entrypoint: build an adapter, run the loop.

    Each harness's console script passes its own ``adapter_factory`` (codex,
    claude, opencode, zoder). Kept dependency-free so it works under any harness.
    """
    import argparse

    ap = argparse.ArgumentParser(description="Hive harness worker")
    ap.add_argument("--urn", default=None, help="reuse an existing agent URN (skip register)")
    ap.add_argument("--host", default="", help="hostname for registration/heartbeat")
    ap.add_argument("--poll", type=float, default=30.0)
    ap.add_argument("--heartbeat", type=float, default=15.0)
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    worker = HarnessWorker(
        adapter_factory(),
        urn=args.urn,
        host=args.host,
        poll_interval=args.poll,
        heartbeat_interval=args.heartbeat,
    )
    worker.run_forever()
    return 0
