# Shared GPU slots

In live mode, the bus admits both author and review jobs against each engine's
declared or measured slots. The review reserve is included in those slots. The
split gives reviews their reserve and divides the remaining slots under demand.
During contention with queued authoring, the first engine keeps up to six of
its non-reserved slots available to authors by default.
`HIVE_GPU_POOL_<ENGINE>_AUTHOR_FLOOR` configures this minimum within the split.
Later engines default to zero. The existing backlog override can lend unused
reserve to authors.

The bus checks the job's share and total held slots within the same transaction
as the claim. Live admission uses the transaction locks in SQLite, PostgreSQL,
and Oracle. If the pool read fails, the claim must retry. When demand changes,
existing leases may temporarily exceed the new share and drain without
preemption. The split replaces the legacy lease and route caps for work it
governs. Engine telemetry can still apply backpressure.

The bus recognizes configured launch routes, claim aliases, and bound provider
identities. Arete recognizes `custom.coder` and `custom.reviewer` by default.
`HIVE_GPU_POOL_<ENGINE>_PROVIDERS` overrides those defaults or adds aliases for
another engine. Legacy `local` and `zoder` claims with no route or model use the
default engine. Verify jobs run tests and use zero GPU slots. Workers can
continue with their current registration, claim, and provenance reporting.

The Fleet dashboard and `GET /v1/cp/gpu-pool` show the slot count, review reserve,
held authors and reviews, and queued jobs by primary engine. Unpinned demand is
shown under the default engine. The `over` flag marks holdings above either
current share or the engine total.
