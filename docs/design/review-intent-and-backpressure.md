# Review intent and backpressure

The supplied 24-hour bus sample contains 335 review jobs among 582 submissions. They cover 91 branches, with 15–23 reviews on each of the five busiest branches. Of 303 cancellations, 160 were reviews. The p90 claim wait was 17.8 minutes for review, 0.7 for verification and zero for builds. Review execution took 4.8 minutes at the median and 19.8 at p90. A branch can advance during the sample, so reviews per branch alone cannot establish duplicate reviews of one commit.

## Dispatch and settlement on main

- The bus dispatches through review_dispatch.dispatch_needs_review. The legacy transition, admin reviewer and doctor paths share the parent marker and child listing. The function reuses live children and checks finished verdicts. Its caps count siblings of the requesting job. Two parents delivering the same head have independent listings.
- The admin review route translates a childless dispatch to HTTP 409 before committing. Dispatch can already have closed an empty delivery and emitted its closure event in that transaction. Rolling that back lets the same request recur.
- The Freebuff feed submits a review directly through the jobs API. The verifier submits a separate verification job keyed by parent and head. The automatic fix round submits an authoring job on the same branch. Its new delivery needs a fresh review.
- The orphan failure classifier can resubmit a failed child under that row's retry budget. It assumes reviewer availability when classifying the failure. A replacement child has its own budget.
- Review timers classify an existing review, verify or triage child as report_dead when it lacks a usable verdict and the parent has settled or the timer permits closure. The orphan classifier marks a failed report on an open parent failed_row_report after its retry dispositions. These account for 97 and 72 cancellations in the supplied sample. Preserve the children and their evidence. Removing these dispositions would strand existing rows.
- The other supplied reasons were reviewer_unavailable (38), failed_row_empty_diff (28), superseded (17), review_ttl_expired (12), suite_unmeasurable (11), report_consumed (9) and codex_delivery_failed (4).
- The bus job list showed A7 cancelled, A10 claimed and the merge-train recut awaiting review. A7 specifies HIVE_REVIEW_INFRA_RETRY_MAX with a default of three. A10 owns route eligibility and the recut owns merge execution.

## Proposed persistence and admission

Key the request by project, source branch and full delivered commit. Persist the base commit and policy used for admission. Associate each interested parent with the intent. A child retains its original parent for provenance. Replay a verified verdict to another parent through its evidence and author-independence checks. Conflicting bases or incompatible reviewer requirements need an explicit disposition before reusing evidence. Verification has its own outcome and cannot satisfy code review.

Reserve the intent and child in a single bus transaction. Serialize new attempts on the intent across dispatch, generic submission and failed-child requeue. Count each infrastructure failure once per attempt, including retries of the same job ID. On exhaustion retain the failure, attempt count and head. A changed commit gets a fresh budget. Keep request-changes fix rounds under the existing authoring budget.

Capture the reviewer's patch byte count and limit, commits behind the resolved base, conflicts and empty-diff proof before queuing. Check branch policy against the intended project and role of each ref. Main is a normal review target. Missing facts require a visible pending state. Store the gate result so repeated ticks do not repeat Git work. Expose intent state counts and a distribution of child counts on the stats API, including zero-child refusals.

## Migration and rollback

Use additive tables and indexes with CREATE IF NOT EXISTS on both persistence engines. Adopt existing active children when their exact head can be established. Preserve existing claim, lease, author-family and merge checks. Roll back new dispatch by disabling intent admission while retaining the additive tables and evidence. No historical job deletion or reclassification is required.

## Existing cross-parent mechanisms

The doctor's review_queue_submit consults review_children_gate across a snapshot of the latest 1,000 jobs. Its identity includes the review lane. An offered child was absent from its set of live states. The snapshot and later POST are separate operations. The verifier already keeps a verify_ledger by repository, requested head, target and policy. Retain that measurement cache. The reviewer's quorum can require two distinct non-author families on the same head. Record each qualifying verdict and request only the missing family.

## Implemented admission and operations

SQLite and PostgreSQL initialize the same additive DDL after the jobs columns exist. The repository is part of the identity because a project tag can cover multiple repositories. Jobs with no project use the repository as the project. An insert or conflict update serializes admission on that identity. The child association, counter and job insert share a transaction. On first admission, Hive adopts historical children whose briefs pin the full commit. An unpinned legacy child holds off a replacement only when its recorded head matches the requested commit. Its verdict stays with its original parent. The first live review represents the intent until it finishes.

Direct review submissions can prepare the Git facts synchronously. A needs-review transition can already hold the bus write transaction, so it records a pending request. The writer process measures the delivery off the event loop, outside a database transaction, then resumes the legacy dispatcher. Probe leases recover after interruption. A missing source or base ref records branch_missing or base_missing and prevents child creation. A transient mirror failure records facts_unavailable and is retried after one minute, up to HIVE_REVIEW_INFRA_RETRY_MAX probe attempts. Exhaustion records facts_unavailable_exhausted. The probe needs read access to a catalogued ARGONAS bare repository or its mounted copy.

The base must be the repository default, main, master or a configured deployment target or alias. Protected source branches cannot enter review. Admission verifies the current branch tip, counts commits behind the resolved base, measures the patch from the merge base and checks divergent tips with merge-tree. Temporary Git objects keep the calculation off shared object storage. The default behind limit is 100 commits, configurable with HIVE_REVIEW_MAX_BEHIND. The default patch limit is 400,000 bytes, also recorded in historical reviewer diagnostics. The reviewed commit's review.toml can specify review.max_diff_bytes. HIVE_REVIEW_MAX_DIFF_BYTES takes precedence so operators can match a deployed CLI override.

Only review children contribute infrastructure failures. The bus counts each review child attempt once, including archived results, with HIVE_REVIEW_INFRA_RETRY_MAX defaulting to three failed attempts; review_ttl_expired contributes at most one failure per head. Verification keeps its own active child and its existing target-sensitive measurement ledger. A review and a verification can run concurrently. Bookkeeping dispositions still retain the original child evidence. A separate read of the latest 1,000 bus jobs found 107 review and 24 verify children marked failed_row_report, and 88 review and 68 verify children marked report_dead. This was a different window from the supplied 24-hour measurement.

The existing worker stats endpoint accepts include_review_intents=true. Its review_intents object contains counts by state and a histogram keyed by the number of review jobs created, including zero. Terminal parent evidence contains the head, disposition and available measurements.

HIVE_REVIEW_INTENTS=0 restores legacy admission on restart. HIVE_REVIEW_PREFLIGHT=0 disables the Git gate independently. The additive tables can stay in place across a rollback. Claiming, route selection, lease renewal, authoring fix rounds and the merge train continue through their existing entry points. A cross-parent verdict can change another parent's eligibility, so HIVE_REVIEW_SHARE_SIGNED_VERDICTS defaults off. Enabling it also requires engine enforcement, a matching signed head and merge base, known independent authorship, and a reviewer that satisfies the receiving tier for an approval. Same-parent reuse follows existing evidence rules. Legacy work without repository or branch identity keeps its original behavior.

The live reviewer's primary action calls the admin review route. Freebuff, doctor queue submissions and verifier jobs use generic job creation. Orphan recovery calls the batch admin requeue route. Enforcement at these bus transaction boundaries covers callers that bypass a particular planner. The admin reclassification path and both automatic retry paths also consult the intent. A7 was cancelled when inspected. The shared limit uses its requested name and default. A10 route pooling and merge-train execution remain separately owned.

## Verification commands

The final serial suite used the following command in both the job workspace and a read-only ARGONAS main archive with the workspace edits overlaid. Unsetting HIVE_URL satisfies the repository test guard. The initial test invocation inherited the live URL and the guard stopped collection.

```bash
env -u HIVE_URL python3 -m pytest -q -p no:cacheprovider -p no:xdist -o addopts='' \
  tests/persistence_contract \
  tests/test_review_preflight.py \
  tests/test_engine_bus_gate.py \
  tests/cp/test_admin_review_endpoint_20261105.py \
  tests/cp/test_freebuff_feed_wire_20261108.py \
  tests/cp/test_review_verify_head_lifetime_gate_20261116.py \
  tests/cp/test_anthropic_seat_author_shapes_20261113.py \
  tests/cp/test_failed_row_causes_20261111.py \
  tests/cp/test_review_timers_20261107.py \
  tests/cp/test_live_fix_round_20261107.py \
  tests/cp/test_fix_round_attempts_20261115.py \
  tests/cp/test_reviewer.py \
  tests/cp/test_verification_retry_20261106.py \
  tests/cp/test_pending_review_cycle_20261117.py \
  tests/cp/test_orphan_live_kinds_20261111.py \
  test_review_dispatch_transaction.py \
  test_review_child_uuid7_20261107.py \
  test_review_stale_child_20261105.py \
  test_admin_requeue_archive_20261030.py \
  test_stats_characterisation_20261107_branch.py \
  tests/test_stats_characterisation_20261107.py \
  test_reclassify_fields_20261031.py \
  test_submit_job_20261029.py \
  test_auto_retry_protection.py \
  test_empty_diff_close_20261110.py \
  test_schema_ddl_20261031.py \
  test_doctor_grind_until_green_20261101.py
```

The unchanged ARGONAS main archive was also tested with this command before overlaying the edits.

```bash
env -u HIVE_URL python3 -m pytest -q -p no:cacheprovider -p no:xdist -o addopts='' test_schema_ddl_20261031.py test_doctor_grind_until_green_20261101.py
```
