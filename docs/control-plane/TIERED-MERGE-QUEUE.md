# Tiered merge queue

`HIVE_CP_MERGE_VERIFY_MODE=off` is the default. `tiered` opts the existing
merge and verifier loops into the queue; their existing live switches, approvals,
protected-target refusal, secret gate and lane limits still apply. The existing
fast-forward path needs no merged-tree verification in either mode.

Tiered mode requires explicit exact-head approval from scored non-author reviewers
meeting the job's review floor and a green suite at that exact head. Git computes
the merge-base and both changed-path sets. Disjoint, clean changes land without a
merged-tree child. Overlapping changes share one candidate and verification child,
with up to `HIVE_CP_MERGE_BATCH_MAX` members (default 4), in UUIDv7 creation order.
Conflicting heads are excluded. A red group is split into halves; an isolated red
member takes the existing refresh path. Verification charges belong to the members
actually included, never waiters or skipped conflicts. Hourly merge limits continue
to count members, even though a batch has only one target CAS.

Canonical commit bytes give identical ordered batches on the same target identical
SHAs across restarts, including after scratch-ref deletion. The SSH port uses the
narrow `hash-object -t commit -w --stdin` contract in the tracked forced-command
script. An older host script refuses this operation explicitly; no fallback lands
an unverified candidate.

Queue state, cached verdicts, submission records, landing intent and lane holds pass
through `HiveMindRepository` on the control-plane store transaction. Revision CAS
rejects stale state writers. Intent is durable before target CAS so a restarted
process can recover a landing whose decision record was interrupted.

The verifier loop schedules one read-only post-merge child per lane, coalesced and
debounced by `HIVE_CP_POST_MERGE_VERIFY_DEBOUNCE_S` (default 300). The child checks
the exact target tip against the pinned pre-landing base. A premerge green cache
entry cannot satisfy this check: completion needs the exact post-check child's
result. A red result persists a lane hold and an operator question naming the last
landed batch. Holds require operator resolution; restart does not clear them.

`HIVE_CP_POST_MERGE_AUTOREVERT=1` additionally enables a revert commit for the last
batch, only while it is still the target tip. It uses the same protected-target,
secret, ancestry and target-CAS boundary. The hold and operator question remain
after rollback. The default is off. No deployment is triggered by this queue.
