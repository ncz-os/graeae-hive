"""Offered work must participate in lease recovery, including ownerless rows."""

from hive.bus.domain.reaper import select_orphan_claims
from test_reaper_lease_edges_20261031 import T0, _RepoCase


class OfferRecoveryTests(_RepoCase):
    async def test_expired_and_ownerless_offers_recover_but_fresh_offer_survives(self):
        repo = await self._repo()
        urn = await self._agent(repo)
        for name, owner, lease in (("expired", urn, -1), ("ownerless", None, None), ("fresh", urn, 1800)):
            await self._claim_row(repo, name, owner, lease_off=lease)
            async with repo.connection() as tx:
                await repo.patch_job_status(
                    tx,
                    name,
                    sets={
                        "status": "offered",
                        "claimed_at": None if owner is None else T0,
                        "last_update_at": None if owner is None else T0,
                    },
                )
                await tx.commit()
        async with repo.connection() as tx:
            candidates = await repo.select_orphan_claim_candidates(
                tx,
                now=T0,
                hard_cutoff=T0 - 14400,
                default_cutoff=T0 - 1800,
            )
            orphans = select_orphan_claims(
                [row[:6] for row in candidates], now=T0, hard_max_age=14400, stale_after=1800
            )
            self.assertEqual({jid for jid, owner in orphans}, {"expired", "ownerless"})
            snapshots = {row[0]: row for row in candidates}
            # A concurrent renewal defeats recovery via the existing CAS.
            await repo.patch_job_status(tx, "expired", sets={"claim_lease_expires_at": T0 + 1800})
            self.assertEqual(await repo.requeue_orphan_job(tx, snapshots["expired"]), 0)
            self.assertEqual(await repo.requeue_orphan_job(tx, snapshots["ownerless"]), 1)
            await tx.commit()
