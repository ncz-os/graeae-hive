"""Signed worker routing and application status."""

import hmac
import time
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field

from hive.bus.deps import hive_repo, require_mutation_actor
from hive.core import route_manifest as manifest
from hive.persistence import route_manifest as store

router = APIRouter(prefix="/v1/route-manifest")


class AppliedReport(BaseModel):
    host: Annotated[str, Field(max_length=253)]
    manifest_version: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    status: Literal["applied", "rejected", "stale"]
    reason: Annotated[str, Field(max_length=1024)] | None = None


def _host(value: str) -> str:
    try:
        return manifest.normalize_host(value)
    except ValueError:
        raise HTTPException(404, "Unknown manifest host") from None


def _snapshot():
    try:
        return manifest.snapshot()
    except (OSError, ValueError):
        raise HTTPException(503, "Route manifest configuration unavailable") from None


async def refresh_publication(repo):
    """Persist a new generation from the bus lifecycle."""
    if not manifest.master_key():
        return
    try:
        snapshot = _snapshot()
        async with repo.connection() as tx:
            previous, _ = await store.publication(tx)
        if previous == snapshot.generation:
            return
        async with repo.connection() as tx:
            await store.lock_publication(tx)
            previous, seq = await store.publication(tx)
            snapshot = _snapshot()
            if previous != snapshot.generation:
                await store.publish(tx, snapshot.generation, seq + 1)
            await tx.commit()
    except HTTPException:
        # Requests translate invalid input files to 503 until they are repaired.
        return


async def _published_sequence(tx, snapshot):
    generation, seq = await store.publication(tx)
    if generation != snapshot.generation:
        raise HTTPException(503, "Route manifest generation has not been published")
    return seq


@router.get(
    "",
    responses={
        304: {"description": "Manifest content unchanged"},
        503: {"description": "Manifest unavailable"},
    },
)
async def get_manifest(host: str = "default", if_none_match: Annotated[str | None, Header()] = None):
    """Fetch a signed route manifest for the requested host."""
    try:
        name = manifest.normalize_host(host)
    except ValueError:
        name = "default"
    master = manifest.master_key()
    if not master:
        raise HTTPException(503, "Route manifest signing unavailable")
    snapshot = _snapshot()
    async with hive_repo().connection() as tx:
        seq = await _published_sequence(tx, snapshot)
    document = snapshot.body(name)
    body = manifest.canonical_json({**document, "manifest_seq": seq})
    version = document["manifest_version"]
    etag = f'"{version}"'
    signature = hmac.digest(manifest.derive_key(master, name), body, "sha256").hex()
    headers = {
        "ETag": etag,
        "X-Manifest-Signature": signature,
        "X-Manifest-Sequence": str(seq),
        "Cache-Control": "no-cache",
    }
    if any(tag.strip().removeprefix("W/") in {etag, "*"} for tag in (if_none_match or "").split(",")):
        return Response(status_code=304, headers=headers)
    return Response(body, media_type="application/json", headers=headers)


@router.post(
    "/applied",
    responses={
        401: {"description": "Missing actor or invalid token"},
        403: {"description": "Actor cannot report for this host"},
        404: {"description": "Unknown manifest host"},
        503: {"description": "Manifest unavailable"},
    },
)
async def applied(
    req: AppliedReport,
    request: Request,
    actor: Annotated[str, Depends(require_mutation_actor)],
    x_manifest_signature: Annotated[str | None, Header()] = None,
):
    """Record the outcome of a manifest application by an active actor on that host."""
    snapshot = _snapshot()
    master = manifest.master_key()
    if not master:
        raise HTTPException(503, "Route manifest signing unavailable")
    async with hive_repo().connection() as tx:
        async with tx.execute("SELECT host FROM agents WHERE urn=?", (actor,)) as cursor:
            row = await cursor.fetchone()
        try:
            registered_host = manifest.normalize_host((row and row[0]) or "")
        except ValueError:
            raise HTTPException(403, "Actor must be registered on the reporting host") from None
        host = _host(req.host)
        # A host outside the inventory/registry is known through its active registered agent (2026-11-24: the fleet
        # worker hosts have no registry rows, and adding one changes their zoder tables); the actor check below is
        # what authorises the report either way.
        if not manifest.is_known_host(host, snapshot) and registered_host != host:
            raise HTTPException(404, "Unknown manifest host")
        if registered_host != host:
            raise HTTPException(403, "Actor must be registered on the reporting host")
        try:
            if req.reason is not None and len(req.reason.encode("utf-8")) > 1024:
                raise ValueError("Report reason too long")
            manifest.check_for_secrets(req.reason)
            body = manifest.canonical_json(await request.json())
        except ValueError:
            raise HTTPException(422, "Invalid manifest report") from None
        expected = hmac.digest(manifest.derive_key(master, host), body, "sha256").hex().encode("ascii")
        if not hmac.compare_digest(expected, (x_manifest_signature or "").encode("utf-8")):
            raise HTTPException(403, "Invalid manifest report signature")
        await store.lock_publication(tx)
        await store.report(tx, host, req.manifest_version, req.status, req.reason, time.time())
        await tx.commit()
    return {"host": host, "status": req.status}


@router.get("/status", responses={503: {"description": "Manifest unavailable"}})
async def status():
    """Audit application status across known manifest hosts."""
    snapshot = _snapshot()
    async with hive_repo().connection() as tx:
        seq = await _published_sequence(tx, snapshot)
        reports = await store.reports(tx)
    now = time.time()
    hosts = {}
    # known hosts plus every host that has reported (a host known only through its registered agent)
    for host in sorted(manifest.known_hosts(snapshot.variants) | {h for h in reports if h != "default"}):
        version, applied_at, last_status, reported_version, reported_at, last_reason, rejection = reports.get(
            host, (None,) * 7
        )
        current = snapshot.body(host)["manifest_version"]
        hosts[host] = {
            "manifest_version": current,
            "applied_version": version,
            "current": version == current,
            "age_s": None if applied_at is None else max(0, now - float(applied_at)),
            "last_status": last_status,
            "reported_version": reported_version,
            "reported_at": None if reported_at is None else float(reported_at),
            "last_reason": last_reason,
            "last_rejection_reason": rejection,
        }
    return {"manifest_seq": seq, "hosts": hosts}
