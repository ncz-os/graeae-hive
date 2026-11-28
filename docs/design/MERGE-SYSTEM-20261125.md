# Merge system: typed records, enforced at the door

Date: 2026-11-25. Status: implemented behind flags, not deployed.

## The problem, measured

On 2026-11-25 the merge pass held 73 rows and merged none. The latest 1000
bus jobs carried 174 distinct `base_branch` values (one of them the string
`ARGONAS`), 25 shapes of `result` with 82 keys, the delivered commit under
`head_sha` on 655 rows and the reviewed commit under `reviewed_head` on 137.

The conventions existed (base naming, review rows name their parent, a
structured verdict names its model, never base a job on a deploy line), but
only as documents. The bus accepted any `base_branch` string and any result
dict, so every reader grew a decision tree for every historical spelling: the
merge pass reads the delivered head from five places and the reviewer from
eight.

## The decision

Two typed records, one definition (`hive/delivery_record.py`), written by
code and checked where rows enter the bus. Merging is a pure function of them.

### Delivery record: `result.delivery_record`

Written by the worker's finalizer from git. The model never writes it.

| field | meaning | rule |
|---|---|---|
| `schema_version` | `1` | exact |
| `source` | `finalizer`, or `legacy-migration` for a converted old row | one of the two |
| `repo` | repo the job named | equals the job row |
| `base_branch` | branch the work was cut from | a valid branch name, not the head |
| `base_sha` | commit the work was cut from | full sha, ancestor of the head |
| `head_branch` | the job's own branch | equals the job row; never a default or deploy line |
| `delivered_head` | the exact commit the worker pushed | full sha, differs from `base_sha` |
| `commits` | commits between base and head | at least 1 |
| `files` | `{count, paths (first 200, sorted), truncated}` | at least 1 path |
| `tests` | `{status: passed / failed / not_run, commands, summary}` | `failed` makes the record invalid |
| `claimed_model` | the model that wrote the work (the bus row's name for it) | a named model |
| `author_family` | its family | not empty |
| `attribution` | `clean`, `stripped`, `violation`, `unchecked` | only the first two are valid |
| `pushed`, `remote_verified` | the origin holds `delivered_head` | both true |
| `declared` | `{present, source, code}`: how the model's own account compared | informational |
| `tokens_in`, `tokens_out` | usage of the attempt | optional; a positive integer or null |
| `cost_usd`, `cost_estimated` | cost of the attempt, and whether it is a price-table estimate | optional; null when unknown. A bare zero is unknown (the engine ledger writes 0.0 with `cost_unknown` for unpriced routes); a zero the source declares known (`cost_unknown: false`) is recorded as 0.0 |

### Review record: `result.review_record` (and `result.verdict_head`)

The names are the control plane's (`hive/cp/runner.py`): `verdict_head`,
`review_verdict`, `review_model`. `reviewed_head` is still read from older rows.

| field | rule |
|---|---|
| `schema_version` | `1` |
| `parent_job_id` | the delivery job reviewed |
| `verdict_head` | full sha. On a review job the finalizer sets it to the commit the workspace was checked out at; a verdict that claims another commit is invalid |
| `review_verdict` | `approve`, `request_changes` or `comment` |
| `review_model` | the first named reviewer model |
| `reviewers` | every named reviewer of the verdict, `{model, family, verdict}`, for the quorum; at least one |
| `findings` | count |

A review counts only when `verdict_head == delivered_head`, it is a structured
verdict from a named model, the model is in a strong family, and its family is
not the author's. The quorum rules themselves are unchanged.

### The merge function

1. **Record**: does the row carry a valid delivery record?
2. **Review**: did a strong, non-author, structured review approve exactly `delivered_head`?
3. **Target**: is the record's base an allowed target (the repo's allowlist, or its lane-integration rule)?

Three yes answers merge. Anything else is one reason code:

| question | codes |
|---|---|
| scope | `excluded`, `not_a_delivery` |
| record | `record_missing`, `record_invalid` |
| review | `review_missing`, `review_stale_head`, `review_unstructured`, `review_rejected`, `review_blocking_finding`, `review_weak_only`, `review_author_family` |
| target | `repo_not_configured`, `repo_disabled`, `target_not_allowed` |

The function lives in fleet-ops `gitops/fleet/merge-pass/merge_pass/gate.py`.
How a merge is carried out (ancestor checks, the merged-tree suite,
dry-run-only repos, the riskyeats guards, never touching a deploy line that is
not a listed target) is unchanged and still in `Pass.handle`.

Next to a declaration code, `errors` names the declaration fields at fault and
nothing else (`DECLARATION_ERRORS`: `no_block`, `schema_version`,
`delivered_head`, `base_sha`, `files_changed`, `tests`, `head_branch`). An
over-size or malformed list is reported under its field. A review record's
errors are its field names too (`REVIEW_ERRORS`: `schema_version`,
`verdict_head`, `review_verdict`, `reviewers`, `review_model`); more reviewers
than the cap is `reviewers`.

Every number and string that arrives from a worker or a submitter is parsed
without raising: an oversized integer, a non-finite or absurd cost, a string or
a boolean where a number belongs all read as unknown. A model id is at most
`MAX_MODEL_LEN` printable characters, and any submitter-supplied name is
reduced to one bounded line with no control characters (`safe_text`) before it
is logged or returned in a refusal.

## Enforcement at the bus

`hive/bus/domain/delivery_gate.py`, called from `hive/bus/routers/jobs.py`.
`HIVE_DELIVERY_GATE` = `off` | `warn` (default) | `enforce`.

| where | refused in `enforce` | code |
|---|---|---|
| submit, work job | no `base_branch` | `base_branch_required` (422) |
| submit, work job | base is not a branch of the repo on origin | `base_branch_missing` (422) |
| submit, work job | origin did not answer | `base_branch_unverified` (503, retry) |
| submit, work job | base is `main`, `master`, `deploy/*`, `rollout/*`, `deployment/*` and the kind is not allowed | `base_branch_protected` (422) |
| submit, work job | head is a default or deploy line, or equals the base | `head_branch_protected`, `base_branch_is_head` (422) |
| submit, any `review:` kind | no `parent_job_id` | `review_parent_required` (422) |
| PATCH `done`, work job | no valid delivery record | row becomes `needs-review`, `failure_reason` = `record_missing` / `record_invalid`, HTTP 409 |
| PATCH `done`, work job | the record's declared author does not match the bus row | same, with `author_family_mismatch`, `claimed_model_mismatch` or `claimed_model_unverified` in `errors` |
| PATCH `done`, code review | no reviewed commit | row becomes `failed`, `failure_reason` = `verdict_head_missing`, HTTP 409 |

`HIVE_PROTECTED_BASE_ALLOW` lists the kinds that may use a protected base, as
`kind-prefix[@repo]`, comma separated. It is empty by default.

`warn` is behaviour-neutral. The same checks run and each outcome is one log
line on `hive.bus.jobs` (`delivery_gate warn submit ...`,
`delivery_gate warn job=... code=... errors=...`). The stored result, the
status and every response are exactly what they are with the gate off, and the
bus makes no origin probe of its own.

`enforce` also normalizes at the door. A worker that predates the contract
still sends `head_sha`, `base_sha`, `commits`, `files_changed` and its push
proof; the bus derives the typed record from those fields
(`source: legacy-migration`) and writes it onto the row, with the PATCH token
counts when the worker gave none. A review's commit, wherever the reviewer put
it, is copied to `result.verdict_head`. Readers then look in one place whatever
the worker version. The bus's own cost estimate stays where it already is
(`estimated_cost_usd` on the row, `result.cost_estimate`); the record carries
only what the attempt reported.

The merge gate bans the author's family from approving, so the author a
record declares is not taken on the worker's word. The bus compares it with
what it holds itself: `author_family` must be the family its own table (the one
the reviewer rules use) gives for the declared `claimed_model`, and that family
must be the family of the model the row names (the model this PATCH stamps, else
the one stored at claim). A row that names no model, or a missing table,
verifies nothing and is refused as `claimed_model_unverified`. A worker that
misreports its model consistently, on the row and in the record, is outside
what the bus can see.

A finished row whose result is absent or not an object has no record in it:
`record_missing` for a work job, `verdict_head_missing` for a code review. That
is decided before any field is read, so it is a refusal (or a warn log line)
and never an error.

The attribution words accepted are exactly the ones the worker emits
(`ATTRIBUTION_WORDS`): `clean`, `stripped`, `violation`, `check_failed` (read
as a violation) and `nothing_delivered` (read as unchecked). Any other word,
`ok` and `none` included, and a report that is absent, empty or has no status
is `unchecked`, never `clean`. A cost the worker measured for only part of a
job (another source was unknown or unpriced) is recorded with
`cost_estimated: true`. In `warn`, a file list longer than the cap is logged
from its raw length. A base probe that fails for a reason other than origin not
answering is a 422 (`base_branch_unverified`, `probe_error`), never a 500. In
`warn`, a result from an older worker is judged on a sample of its file list
(`WARN_FILES_SAMPLE`), so the log line costs little.

The PATCH check runs before any status-specific handling, on the connection
the update already holds (one keyed read of the row's repo and branches), so
everything after it sees the final status. Lists that arrive from a worker or a
model are bounded (`MAX_PATHS`, `MAX_PATH_LEN`, `MAX_LISTED_FILES`,
`MAX_REVIEWERS`, `MAX_MODEL_LEN`, `MAX_FINDINGS`): an over-size declaration is
refused with a reason, an over-size list is cut and marked `truncated`. When
admission did not probe the base (a job with no `head_branch`), enforce asks
origin itself: cached, off the event loop, and cut off after the probe timeout
plus one second as `base_branch_unverified` (503).

### Who submits reviews without a parent (audit, 2026-11-25)

Enforce refuses every `review:` kind that names no `parent_job_id`. Callers in
this repository, all of which already send it:

| caller | where | parent |
|---|---|---|
| control plane review submit | `hive/cp/reviewer.py:1080` | the delivery row |
| control plane Freebuff review | `hive/cp/live_reviewer.py:430` (and `:218`) | the delivery row |
| direct review (admin endpoint) | `hive/bus/routers/admin.py:924` `admin_submit_review` | `req.job_id`; children are listed by parent at `:984` |
| bus review dispatch | `hive/bus/domain/review_dispatch.py:998` | the delivery row (written by the bus, not through submit) |
| doctor review of a row | `hive/core/doctor_core.py:445`, `:1555` | the row |
| doctor-owned review | `hive/workers/doctor_review.py:2301` | the row |
| doctor remediation review | `hive/workers/doctor_remediation.py:5432` | the work row |

Outside the repository: of the latest 1000 bus jobs, 271 were `review:` kinds
and one had no parent, a `review:build:zeroclaw` submitted by hand from an
orchestrator session. The fix for that caller, and for any script that posts a
review itself, is to pass the delivery job's id as `parent_job_id`, or to use
the direct-review endpoint, which sets it. Before the bus goes to `enforce`,
run it in `warn` and read the log for `review_parent_required`: every line is
a caller still to fix, and nothing is refused meanwhile.

## Instructing the agents

`deploy/hive_worker.py` `job_delivery_brief()` is the single place every
driver's prompt (zeroclaw, zoder, codex) gets its delivery paragraph. It now
appends a fixed block from `hive/delivery_record.py`:

* work jobs: **DELIVERY CONTRACT** (git steps, commit format, push to the
  fleet origin only, and a final `DELIVERY-RECORD` JSON block),
* review jobs: **REVIEW CONTRACT** (one commit, a final `REVIEW-RECORD` block).

The model declares; the finalizer decides. `attach_delivery_record()` builds
the record from `completion_evidence` (git), reads the model's block from
`.git/hive-delivery-record.json` or from the driver output, and compares it
with git: `delivered_head` is the pushed tip, `base_sha` an ancestor,
`files_changed` the real diff. A wrong declaration never changes the record;
it is reported as `declaration_missing`, `declaration_invalid` or
`declaration_mismatch`.

`HIVE_DELIVERY_CONTRACT` = `off` | `observe` (default) | `enforce`. In
`enforce` a delivered job whose declaration is missing or wrong fails with that
code and `retryable: true`. The bus re-queues it, the retry's brief opens with
a corrective note naming what was refused, and its delivery boundary is the
first attempt's `base_sha` so the commits already pushed still count. A second
refusal is final (`retryable: false`).

## Old rows

Nothing is rewritten in place. `merge_pass/legacy.py` converts a pre-contract
row into the typed shapes when the row already holds every fact (nothing is
guessed) and hands it to the same gate; it is the only module that reads the
old spellings and is deleted when no such row is left. Its retirement rule is
the operator's: merge onward when approved; cancel a held row untouched for
more than five days with no queued or running job for its branch; never delete
a branch. `python3 -m merge_pass.gate_report` prints that list read-only.

## Rollout order

1. Bus in `warn` and merge pass in `shadow`: no behaviour change. The bus log
   shows what enforce would refuse and the pass report shows the gate's code
   (old rows are judged through the merge pass's converter).
2. Worker with the contract in `observe` (needs a port to the worker rollout
   line): prompts carry the contract, records come from the finalizer.
3. When the share of deliveries with a clean declaration is acceptable:
   worker `enforce`.
4. Bus `enforce`, after the submitters use snapshot bases and
   `HIVE_PROTECTED_BASE_ALLOW` names the kinds that need a protected base.
5. Merge pass `enforce`, then `legacy = false` once the old rows are settled.

## Not in this change

* The inline review of a zoder loop does not yet produce a `review_record` on
  the work row; a delivery needs a review job (control plane).
* `hive/delivery_record.py` here is the source. fleet-ops carries a copy for
  the merge pass, refreshed only by its `sync_delivery_record.py` from a
  graeae-hive commit, and checked byte for byte against that commit.
