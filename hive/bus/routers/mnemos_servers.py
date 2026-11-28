"""``GET /v1/mnemos/servers``: every mnemos server's status and federation status.

Read-only and anonymous like every other listing, and the feed behind the
dashboard's MNEMOS SERVERS panel (operator order 2026-11-05). The route is a
thin shell: the server list, the probes and the derivation live in
``hive/core/mnemos_servers.py``, which takes an injectable fetcher so the tests
drive it with fakes (``FLEET_FETCHER`` below is the seam the endpoint test
patches).

Nothing here reads or writes a bus table: the answer is a live probe of the
mnemos servers named by ``HIVE_MNEMOS_SERVERS_FILE`` (or the documented default
pair), bounded by a per-call timeout so a hanging server costs one timeout and
never the endpoint's deadline.
"""

from __future__ import annotations

from fastapi import APIRouter

from hive.core import mnemos_servers as _ms

router = APIRouter()

#: The probe seam. ``snapshot`` calls it as ``fetcher(url, timeout)`` and
#: expects ``(status, decoded body)``; tests replace it with a fake fleet.
FLEET_FETCHER = _ms.http_fetcher


@router.get("/v1/mnemos/servers")
async def list_mnemos_servers():
    """One card per mnemos server: state, memories, federation peers, replica lag."""
    return await _ms.snapshot(fetcher=FLEET_FETCHER)
