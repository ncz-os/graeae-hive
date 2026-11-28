# Doctor closure: threat model and accepted risks

Design and knobs: `docs/DOCTOR_REMEDIATION.md`, section "Doctor autonomy".
Code: `hive/workers/doctor_closure.py`, `settle_obsolete_delivery` in
`hive/workers/doctor_remediation.py`.

## Threat model

Bus rows are written only by authenticated fleet components (doctor,
workers, bus, orchestrator), never by an untrusted party. The closure defends
against REALISTIC failures: stale-write races between the doctor and workers
(every write re-reads the row first), truncated listings, timeouts and 503s,
a weak local reviewer (cerberus, tydeus) being counted as strong (only the
route that RAN the review counts), an author or a grind fixer approving its
own commit, and a later strong request for changes not revoking an earlier
approval.

## Not defended (accepted risk)

- **A row writer that forges reviewer identity.** The runner is read from
  the bus's own `claimed_model`; a component that writes a false
  `claimed_model` (or false verdict evidence) is trusted. Pinned by
  `test_doctor_closure_20261102.py::test_the_recorded_runner_is_trusted_as_written`.

- **A forged request for changes.** A cleanly finished review run by a
  strong route revokes an older approve; nothing proves that review was
  not fabricated by a fleet component. Same reason: rows are written by
  trusted components only.
- **The WIP-only requeue has no result compare-and-set** (Codex round 14,
  accepted by the orchestrator). After the same-delivery re-read the requeue
  is one plain admin reclassify to `queued`. The window is one HTTP round trip;
  a row in `needs-review` has no worker holding it, so the only concurrent
  writer can be another doctor pass or the orchestrator; and the bus requeue
  ARCHIVES the previous result into `job_result_history` (recoverable), it does
  not destroy it. A real CAS needs an expected-result precondition on the bus
  requeue path (`archive_and_requeue_job`), tracked as a follow-up, not in this
  branch. Pinned by
  `test_doctor_settle_obsolete_delivery_20261102.py::test_accepted_risk_the_wip_only_requeue_proceeds_after_the_same_delivery_re_read`
  and `test_bus_result_cas_20261102.py::test_accepted_risk_a_requeue_archives_the_previous_result`.

- **A newer row of the same task is trusted to cover a never-pushed head**
  (round 2, gap 3). The unpushed commits exist only in a worker workspace, so
  nothing can compare them with the merged sibling; the task slug (repo +
  branch without its date / `-rN` / `-rebase` suffix), the newer start time
  and a git-proven merge of a real delivery are the evidence, recorded in
  `result.superseded_evidence`. Pinned by
  `test_doctor_autonomy2_rows_20261102.py::test_a_newer_merged_row_of_the_same_task_supersedes_a_never_pushed_head`.
- **A delivered doctor continuation is trusted to carry the task.** Its brief
  is the same task verbatim; the original is cancelled when the continuation
  pushed a non-empty delivery, without comparing content. The continuation's
  own review decides its quality.
- **The doctor supervisor's plans are untrusted model output** (2026-11-03,
  `docs/DOCTOR_SUPERVISOR.md`). Shadow by default: only read tools run. In
  live mode a schema-valid, in-scope, precondition-passing safe-write step is
  executed even when the model's diagnosis is wrong (bounded by the per-day
  caps, the row's retry budget, the CAS re-read and the promotion criteria);
  gated steps (hosts, restarts, deploys, merges, deletions, keys, spending)
  are never executed. Its requeue stays a proposal until the bus requeue path
  takes an expected-result precondition; its cancel is a result CAS on every
  decision field.
- **The watchdog runs inside the doctor process.** A dead process is
  systemd's (`Restart=always` on the quadlet); a hung interpreter that also
  stops the daemon thread is caught only by the SLO going quiet.

## Doctor-owned strong reviews (2026-11-02)

Code: `hive/workers/doctor_review.py`, `hive/workers/route_breaker.py`;
data: `hive/core/review/` (`system-prompt.txt` = the one versioned base
prompt, pinned by test; `profiles.json` = per-route JSON enforcement, prefill,
temperature, token cap, stripping, addendum, timeout, response cap, price;
`conformance.json` = the probe fixture). Kill switch `HIVE_DOCTOR_OWNED_REVIEW=0`
(back to Hive review jobs).

Why: a Hive review job's `preferred_models` is a preference, so a job asked
for Muse ran on whatever worker was free; MiniMax timed out on a spent Token
Plan; Muse answered prose with no repair; review jobs queued behind coding.

* The doctor builds the prompt from the read-only mirror (`git diff
  target...head`): whole, or per-file groups whose union is checked against
  `--name-only`, or `too_large` (owner: author). Never a truncated diff.
* It calls the route directly; prose or invalid JSON gets ONE repair call;
  empty, truncated, wrong-head or self-contradictory replies never approve. A
  reply served by another model family than requested is `substituted`.
* One attempt walks the strong ladder (author, fixer and weak families never
  used; Muse contributor tier only for the approved repos) and fails over at
  once on any error class, bounded by `HIVE_DOCTOR_REVIEW_ATTEMPT_ROUTES` and
  `HIVE_DOCTOR_REVIEW_ATTEMPT_WALL_SEC`. Route failures never spend a head
  attempt.
* A route reviews only after it passed the conformance probe (finds the planted
  defect, approves the clean variant, valid JSON both times), re-run every
  24 h and on a model or prompt-version change, never in a dry run.
* Breakers (shared with the doctor's own triage/fix chain, in the durable
  store): quota/credit until the known reset (MiniMax quota API) or 15 min ->
  6 h; 3 timeouts/5xx in 10 min open 15 min then half-open one probe; auth until
  the key changes, one alert on `orchestrator.coordination`.
* Every strong route open or failed: the row parks with `doctor_next.reason =
  all_reviewers_unavailable`, the routes and reasons, and `next_attempt_at` =
  the earliest reset; it ages the SLO only after 2 h. Codex (its confined Hive
  route) is the last resort when the roster offers it; the Hive review job is
  otherwise used only when the doctor has no strong route at all (`delegated`).
* Caps: `HIVE_DOCTOR_REVIEW_MAX_CONCURRENT` (3, an upper bound), per-route
  `max_concurrent` (from the role table), the closure's per-sweep start cap,
  `HIVE_DOCTOR_REVIEW_DAILY_USD` (5.0, from usage x profile price, shown on the
  stats line).
* Strong routes (2026-11-02) are exactly the merge-pass quorum's: Muse,
  DeepSeek, MiniMax and Nemotron Ultra (`is_strong_reviewer` asks the quorum's
  own reading for the families it adds, model by model). MiniMax is asked only
  while its quota guard (`GET /coding_plan/remains`, both windows >= 10%) says
  usable, and on the Flash tier (`review_model` in `profiles.json`). The EIH
  routes (Nemotron Ultra, GLM) are `last_resort`: tried only once Muse and
  off-peak DeepSeek are busy or unusable, 90 s per call, rolling success over
  the last 20 calls (under 50%: probe only, one trial at a time, until a trial
  succeeds) and a 7-day per-ET-hour history that orders EIH routes but never
  skips one. `z-ai/glm-5.3` is skipped ("not strong in the merge-pass
  quorum") until fleet-ops' quorum names that spelling; MiMo never reviews.
  Among eligible routes the pick spreads by in-flight share of each route's cap.
  Metered reseller GLM (`zai-org/glm-5.3-flash`, `zai-org/glm-5.3` on Arcee) is
  profile data only (`reseller-glm*`: tier 3, after everything else, per-route
  `daily_cap_usd` 1.50 under the global cap, actual cost from the usage block
  with cached-token prices, shown per route on the stats line). It is not in
  the fallback `reviewer-roster.json` (that roster feeds the Hive review queue,
  which has no per-route cap); the doctor sees it when the fleet config lists
  the route, and it counts only once the quorum names the spelling.
* Dispatcher: the closure only ENQUEUES (one review per row and head,
  `HIVE_DOCTOR_REVIEW_QUEUE_MAX` 32); a queued review binds the best route of
  its ladder with a free slot when it is dispatched, and every finished review
  dispatches the next, so freed slots fill between sweeps. A finished verdict
  is recorded on the row at once (`record_direct_completion`: fresh read, the
  closure's own absorb rule, the compare-and-set PATCH); a lost write is
  retried by the next sweep's drain. Shutdown drops the queue and records
  nothing after it.
* One board snapshot per cycle (`HIVE_DOCTOR_BOARD_SNAPSHOT`, see
  `hive/workers/board_snapshot.py`), mirror fetches for different repos in
  parallel (`HIVE_DOCTOR_GIT_FETCH_WORKERS` 4), and an adaptive remediation
  tick: `HIVE_DOCTOR_TICK_MIN_SEC` (15) while a doctor-owned review is pending,
  `HIVE_DOCTOR_TICK_MAX_SEC` (120) when the last sweep found nothing to do
  (`HIVE_DOCTOR_ADAPTIVE_TICK=0` restores the fixed interval). The stats line
  carries `lead d>v= v>m= open_v=` (median/slowest minutes, delivered ->
  verdict -> merge_ready, rows seen by this process).
* The verdict is recorded in `review_state.doctor_reviews` and read back by the
  closure and the grind as a review child whose `claimed_model` is the model
  that answered.

Not defended (doctor-owned review):

- **A finished review is held in memory until the row records it.** A doctor
  restart in between loses it; the row retries (one more model call), it is
  never approved from a lost result.
- **The spend line is an estimate** (provider usage x the profile's ceiling
  price), not the provider's bill; the daily cap is a runaway backstop.
- **The daily cap is checked, not reserved** (Codex round 2). It is re-read
  before every paid call and before every probe, but calls already in flight
  are not reserved, so the cap can be overshot by at most
  `HIVE_DOCTOR_REVIEW_MAX_CONCURRENT` calls' worth. A route's own
  `daily_cap_usd` is checked the same way and can be overshot by at most that
  route's `max_concurrent` calls' worth (one call for a reseller route at
  concurrency 1, ~$0.10 for `zai-org/glm-5.3`); pinned by
  `test_a_route_cap_overshoot_is_bounded_by_its_concurrency`.
  A provider that answers 400 to the JSON mode gets one more call without it;
  that retry is part of the same call and is not re-checked.
- **The provider's `model` field is trusted** to name the model that answered;
  a provider that mislabels its own reply is out of scope.

## Review providers: Anthropic, xAI and the Codex rung (2026-11-02)

Code: `hive/workers/doctor_review.py` (`chat_anthropic`, `extra_routes`,
`codex_gate`), `hive/workers/route_breaker.py` (`classify_anthropic`, the
`credit` class); data: `hive/core/review/profiles.json` (`routes`, `codex`,
`high_risk_globs` and one profile per model). Tests:
`test_doctor_review_providers_20261102.py`.

### Provider matrix

Key NAMES only; values live in the doctor's environment
(`/etc/nclawzero/doctor-env`, read by the zc-doctor quadlet). A missing key
disables exactly its row; the stats line names each doctor route's state
(`route anthropic: disabled: HIVE_DOCTOR_ANTHROPIC_REVIEW is not 1`).

| route | family | model(s) | key env | order | own cap | switch (default) |
|---|---|---|---|---|---|---|
| `meta-muse` (fleet config) | meta | `muse-spark-1.3`, contributor tier on the approved repos | `META_MUSE_API_KEY` | tier 0, first | overall cap | fleet config |
| `deepseek-direct` (fleet config) | deepseek | `deepseek-flash` | `DEEPSEEK_API_KEY` | tier 0 (tier 2 in its 2x peak window) | overall cap | fleet config |
| `xai-direct` (profiles.json) | xai | `grok-4.7` | `XAI_API_KEY` | tier 0, after DeepSeek | $2/day (`HIVE_DOCTOR_XAI_DAILY_USD`) | `HIVE_DOCTOR_XAI_REVIEW` (1) |
| `minimax-m3` (fleet config) | minimax | `MiniMax-M3.1-Flash` | `MINIMAX_API_KEY` | tier 0, quota guard | Token Plan | fleet config |
| `nvidia-eih` / `nvidia-eih-glm` (fleet config) | nvidia / zhipu | Nemotron Ultra / `z-ai/glm-5.3` | `NVIDIA_API_KEY` | tier 1 (last resort) | free | fleet config |
| reseller GLM (fleet config) | zhipu | `zai-org/glm-5.3(-flash)` | the fleet config's key env | tier 3 | $1.50/day | fleet config |
| `anthropic` (profiles.json) | anthropic | `claude-sonnet-5-5`; `claude-haiku-5-5` under 20000 diff bytes; `claude-opus-5-5` on high-risk paths only | `ANTHROPIC_REVIEW_API_KEY` (never `ANTHROPIC_API_KEY`) | tier 4, last; FIRST on a high-risk row | $6/day (`HIVE_DOCTOR_ANTHROPIC_DAILY_USD`), added to the overall cap while enabled | `HIVE_DOCTOR_ANTHROPIC_REVIEW` (0) |
| `codex-worker` (Hive roster) | openai | `gpt-6-luna` | none in the doctor: the confined codex worker holds the OAuth | delegated, after every direct route | 4 reviews/day, 1 in flight | `HIVE_DOCTOR_CODEX_REVIEW` (0) and the worker's own `HIVE_REVIEW_CODEX_ENABLED` |

Every route still passes the conformance probe (each Anthropic model on its
own), the per-route breaker, the overall daily cap
(`HIVE_DOCTOR_REVIEW_DAILY_USD`, 5.0) and its own cap, re-checked before every
paid call. A family never reviews its own author's row: an author named
`claude-*`, an Opus / Sonnet / Haiku / Fable agent, `claude-code`, or a branch
whose first segment is one of those names (`opus/...`, `sonnet/...`) counts as
`anthropic` for this rule, in the doctor's plan, in the served-model check and
in the closure's approve check.

**Dependency (not in this repo): the fleet-ops merge-pass quorum.** The
doctor asks only routes the quorum counts as strong (`anthropic` and `xai`
are in `QUORUM_DECIDES_FAMILIES`), and the closure never records an approve
the quorum would refuse. Until fleet-ops names the `anthropic` and `xai`
families and the vendored copy (`tests/fixtures/merge_pass_contract`) and the
mirror in `doctor_closure.py` are updated from it, both routes are skipped
with "not strong in the merge-pass quorum" even when enabled (Opus alone is a
doctor-only strong name, and its approve is still refused by the closure).

### Anthropic route: enable procedure (operator)

1. Place the key in `/etc/nclawzero/doctor-env` as
   `ANTHROPIC_REVIEW_API_KEY=<key>` (mode 0600; the doctor reads only this
   name, and never logs or prints it).
2. Set `HIVE_DOCTOR_ANTHROPIC_REVIEW=1` in the same file (both are required;
   the monthly credits arrive 2026-11-16, so it stays 0 until then).
   Optional: `HIVE_DOCTOR_ANTHROPIC_DAILY_USD` (default 6.0, about $200 a
   month), `HIVE_DOCTOR_REVIEW_DAILY_USD` (the overall cap before the raise).
3. Restart zc-doctor (`sudo systemctl restart zc-doctor.service` on PYTHIA, a system quadlet). The
   stats line then reads `route anthropic: enabled cap $6.00` and
   `spend_today=$x/11.00`; the first sweep runs the conformance probes
   (two calls per model).

### Anthropic cost model

Messages API usage x the profile price (source:
https://platform.claude.com/docs/en/about-claude/pricing, read 2026-11-02),
per million tokens: Sonnet 5.5 $2 input / $10 output / $0.10 cache hit /
$2.50 cache write; Haiku 5.5 $0.10 / $0.50 / $0.01 / $0.125 (prompts up to
100,000 tokens, which the 20000-byte small-diff rule guarantees); Opus 5.5
$4 / $20 / $0.20 / $5. `input_tokens` is uncached input; cache reads and writes
are priced from their own fields. One review of a 120 KB group (about 35k
input tokens, 2k output) costs about $0.09 on Sonnet, $0.18 on Opus. The
route's own cap ($6) is checked before every call and can be overshot by at
most its `max_concurrent` (2) calls in flight.

Error mapping: 429 rate limit, 529 / 5xx overload (short breaker), 401 / 403
auth (open until the key changes, one alert), 400 or 402 naming the credit
balance or billing: `credit` (open until funded, one half-open call every
`HIVE_DOCTOR_BREAKER_CREDIT_RECHECK_SEC`, 6 h, ONE `route_credit_exhausted`
alert on `orchestrator.coordination` per episode; never spends a head
attempt). `stop_reason` `max_tokens` is truncated and `refusal` is a refusal:
neither is ever a verdict. Any other 400 retries once without
`output_config.format`.

### xAI route

OpenAI-compatible (`https://api.x.ai/v1`), `grok-4.7` (prices from
https://docs.x.ai/docs/models read 2026-11-02: $2.00 input, $0.50 cached,
$6.00 output per MTok under 200k prompt tokens; $4.00 / $1.00 / $12.00 at
or over 200k, which one review call cannot reach). A 402 or a quota reply is
a spent prepaid balance (`credit`). On by default once `XAI_API_KEY` is in
`/etc/nclawzero/doctor-env`; `HIVE_DOCTOR_XAI_REVIEW=0` turns it off.

### Codex rung

The doctor never calls OpenAI and holds no OpenAI key: Codex review is the
existing delegated rung, a Hive review job only the confined codex worker may
claim (it holds the OAuth through PYTHIA's master token). Gate
(`DoctorReviewer.codex_gate`), all of:

* `HIVE_DOCTOR_CODEX_REVIEW=1` (default 0);
* the row is not OpenAI-authored;
* the row touches a high-risk path (`high_risk_globs`: deploy, migrations,
  security / secrets / auth, persistence and state, doctor and merge-pass
  code, the review data) with no direct route able to approve it, or every
  configured strong route is breaker- or quota-open for the row;
* at most `daily_max` (4) submitted per UTC day and `max_in_flight` (1) at
  once (durable ledger; a finished child releases its slot, a child older
  than the closure's review timeout stops holding it);
* model `gpt-6-luna`; `gpt-6.2-sol` only when the row carries the operator's
  marker `codex_review_model: gpt-6.2-sol`. A marker naming either
  `gpt-6.2-astra` or `gpt-6-astra` refuses the rung.

A refused gate parks the row with the reason under `codex-worker`. The verdict
is read like any review child: structured JSON on the exact head, recorded
with the model that answered. Operator steps: set `HIVE_DOCTOR_CODEX_REVIEW=1`
in `/etc/nclawzero/doctor-env` and restart zc-doctor; to allow Sol for one
row, write `codex_review_model: gpt-6.2-sol` on that row.

Not defended (review providers):

- **The credit wall is read from the reply text.** A 400 whose message does
  not name the credit balance or billing is a config error (no breaker); the
  next call fails the same way and fails over.
- **The Codex ledger is the doctor's own store.** A Codex review submitted by
  another component is not counted; a doctor restart with an in-memory store
  forgets the day's count (the live doctor uses the durable store).
- **High-risk at plan time reads `result.files_changed`.** A row that does not
  list its files keeps the Anthropic route last; the model choice (Opus) still
  reads the real diff.

## Approvals the merge-pass quorum refuses are demoted

Live 2026-11-02: rows sat in `review_state.state = approved_mergeable` on a
`cerberus-reviewer` / `tydeus-reviewer` approve, an approve with no reviewer,
or an approve of an older head, while the merge pass answered `not
mergeable: needs strong reviewer`. Before its strong review the closure now
checks the recorded `approved_mergeable` / `approved` blocks: one block on the
delivered head naming a reviewer that the merge-pass quorum (fleet-ops
`merge_pass/quorum.py` defaults, mirrored and pinned against the vendored
copy) counts as strong, outside the author's family, keeps the approval; a
doctor-only strong name (`opus`) does not. The closure itself never records a
strong approve the same check refuses, so it cannot oscillate. Otherwise the row is demoted:

- `state` back to `awaiting_review`; `approved`, `approved_mergeable`,
  `reviewer_model`, `reviewed_sha` cleared;
- each refused block appended VERBATIM to `tried[]` as
  `{failure: weak_approval_not_quorum, reason: weak_only | no_reviewer |
  stale_head | author_family, approval, approval_keys, head, ...}`. Nothing is
  deleted, and the obsolete-delivery proof still reads its head;
- `strong_review_handoff = {head, reason, at}`: for that head the review queue
  returns `strong_review_owned` (it never re-reads the weak child and
  re-records the approval), and the closure does not wait on the queue;
- the strong review is planned in the same decision, written through the same
  compare-and-set PATCH; `merge_ready` is cleared (it is only set on a strong
  approve proved this sweep).

A row the round-2 autonomy routes (stale base, never pushed) is demoted the
same way without a review; a repo in `HIVE_DOCTOR_UPSTREAM_PR_REPOS`
(orchestrator upstream-PR queue) is never demoted. Idempotent: a demoted row
has no approval left to judge. A new head ends the
handoff (the review queue resumes on it). The sweep summary lists
`demoted: {job: reason}`, also in a dry run (nothing written).

## Compare-and-set on every closure write

Both bus write routes take an optional `expected_result_fields` (absent for
every other caller, old behaviour kept): `PATCH /v1/jobs/{id}` answers 409 and
`POST /v1/admin/jobs/reclassify` reports `skipped_conflict` unless every
listed top-level result key still holds the given value, checked in the
write's own transaction, and the write itself is a result compare-and-set.
The closure annotation sends the fields it decided on (`review_state`, head,
commits, markers, `remote_verified`); the obsolete cancel sends the proven
`head_sha`, `commits` and `review_state`. A newer review decision or delivery
written after the doctor's read is therefore never overwritten or cancelled;
the doctor re-decides on the next sweep. Rollback note: the field is
optional, so an older bus that ignores it degrades to the re-read guard.

## Consumer contract (fleet-ops merge pass)

The closure records `review_state.state = approved_mergeable`,
`reviewer_model`, `reviewed_sha`, `author_model` and `result.merge_ready`
on a row that stays `needs-review` (the review queue IS the triage queue).
The vendored copy (`tests/fixtures/merge_pass_contract`, fleet-ops main
`bfedc7a`) reads `needs-review` as the review queue, not "in flight", and keys
rows on `head_branch`; the earlier consumer gap (brief B1) is closed there.

## Author gap: no row waits on an author nobody runs (2026-11-02)

Code: `hive/workers/doctor_author_gap.py` (planner `plan()`, executor
`Runner`), wired into `closure_sweep(author_gap=...)` by
`doctor._author_gap_runner`; chunked review in `doctor_review.diff_plan`;
verification kinds in `hive/core/verification.json` (+ `verification.py`);
tests `test_doctor_author_gap_20261102.py`, `test_doctor_review_chunked_20261102.py`,
`test_hive_verifier_collection_20261102.py`.

Measured 2026-11-02 19:15 ET: 18 needs-review rows, oldest 29 h, SLO alarm
firing. Root causes found on the live board and in the doctor log:

* **The fix landed and the row never saw it.** The grind's in-place fix jobs
  delivered and pushed (01a19e32-5229 pushed 36b5b5dd on
  hv/zf-d8-cooldown-20261031-r1), but the work row kept its old `head_sha`, so
  every sweep re-read the old head's findings and logged
  `continuation: stall -- the same finding fingerprint survived the fix on
  b227b2c12a89 (round 1)`. Three of the seven request_changes rows were this.
* request_changes rows whose grind had stopped (stall, cap, no fixer) had no
  next action; too_large rows waited on an "author" who cannot split a
  vendored kernel patch; a stale_base row waited 29 h on a sibling.
* `base run incomplete` (mnemos x3): mnemos master has one module that fails
  to import (`tests/test_live_e2e.py`); pytest aborted the whole session
  (exit 2) and the verifier read that as an incomplete base run, forever.
* `no suite known` (amd64-kernel-t2 x3): a patch-series repo has no unit suite.

### State machine (one decision per row per sweep)

| row | condition | action | owner |
|---|---|---|---|
| work | `result.superseded_by` names a row of the same repo | cancel with `superseded_evidence` (CAS on head, commits, review_state, marker) | doctor |
| work | marker names nothing / another repo | `superseded_marker_invalid` | orchestrator |
| work | a fix child on the row's own branch finished, pushed, non-empty, and git proves the row's head is its ancestor | `adopt_fix_head`: `head_sha`, `commits`, `remote_sha`, `fix_adopted[]` (CAS PATCH); no review this sweep, the new head is reviewed next | doctor |
| work | strong request_changes, a fix in flight on the branch | `fix_in_flight` | doctor |
| work | strong request_changes, < 30 min old and the grind has not given up | `grind_grace` (the grind fixes in place) | doctor |
| work | strong request_changes, grind stopped or grace over, attempts < 3 | `dispatch_fix`: one in-place fix (`grind_spec` shape, key `doctor-authorgap:<row>:<head12>:a<N>`) on the ladder rung | doctor |
| work | same, rung has no usable model | `no_fixer_available`, retried next sweep | doctor |
| work | same, valve or daily cap reached | `dispatch_capped` | doctor |
| work | 3 doctor fixes did not clear it, or the row names no branch | `author_gap_exhausted` with the decision | orchestrator |
| work | `too_large` from the current (chunked) plan | `split_required` with a split proposal | orchestrator |
| verify | `no suite known` on a `kind: none` repo, parent open | settle (cancel, record kept) | doctor |
| verify | `base run incomplete`, parent open | settle, clear the parent's verify marker for that tip ONCE so the gates are asked again | doctor |
| any | owner author/doctor for more than 4 h and no doctor action in 4 h | same reason, `owner: orchestrator`, `action` ends with `decision: ...` | orchestrator |

"Strong request_changes" = the newest cleanly finished review on the exact head
RUN by a strong route (`is_strong_reviewer` on `claimed_model`/`ran_as`), not
the author's family, with located findings (blocking ones in the brief when
there are any, else all). The fix ladder (attempt N starts at rung N, an
unusable rung moves up, never down; the requesting reviewer's family never
fixes; never EIH, never Anthropic, never astra or sol):

1. `qwen38` (TYDEUS)
2. `MiniMax-M3.1-Flash` (Token Plan usable: 5 h >= 25 %, weekly >= 30 %), `deepseek-flash` (off-peak), `mimo-v2.6-flash` (bulk)
3. `MiniMax-M3` (not tight), `deepseek-flash` (off-peak)
4. `gpt-6-luna` on the confined codex worker, only with `HIVE_DOCTOR_AUTHOR_GAP_CODEX=1`

A model this module dispatched is added to the closure's `fixers`: its family
never approves the commit it wrote. While a doctor fix is open on the row's
current head the grind (`continue_one`) answers `doctor author-gap fix in
flight` and submits nothing.

### Chunked review (part B)

`diff_plan` slices a file over the per-call cap at hunk, then line,
boundaries (each part repeats the file header; a continued hunk starts with
`@@ (continued ...`; the slices are checked to rebuild the file's diff
exactly) and packs parts like files. Every group is reviewed; the verdicts
merge with the existing rule (all approve or the verdict is request_changes,
all findings kept). Above `HIVE_DOCTOR_REVIEW_HARD_CAP_BYTES` or more groups
than `HIVE_DOCTOR_REVIEW_CHUNK_MAX_GROUPS` the plan answers `too_large` with a
`split_required:` detail and the per-file sizes; the author gap turns that into
the orchestrator's `split_required` with a proposal (largest files to review
apart by provenance). A `too_large` record without the current
`plan_version` (written by the whole-file plan) is planned again once.

### Verification kinds (part E)

`hive/core/verification.json` lists repos with no unit suite as
`{"kind": "none", "justification": ...}` (today: amd64-kernel-t2). The doctor's
gates for such a repo are `clean: true` with `detail: "not applicable
(verification kind none): <justification>"`, never requested from the
verifier; the verifier answers such a request `verification not applicable`.
A `none` without a justification is ignored (unknown). The verifier now runs
pytest with `--continue-on-collection-errors`: a module that fails to import is
one failing id, known when the base has it, new when the head adds it.
`strong_review_failed` now names the newest failure's detail, the attempt
count and the ladder (`(the only strong route for this row)` when it has one).

### Switches and caps

| env | default | effect |
|---|---|---|
| `HIVE_DOCTOR_AUTHOR_GAP` | 1 | master kill switch (0: the closure's own doctor_next only) |
| `HIVE_DOCTOR_AUTHOR_GAP_DRY_RUN` | 0 | plan and log, write nothing (also the global doctor dry runs) |
| `HIVE_DOCTOR_AUTHOR_GAP_ADOPT` / `_DISPATCH` / `_SUPERSEDE` / `_SETTLE_VERIFY` | 1 | per-action switches |
| `HIVE_DOCTOR_AUTHOR_GAP_CODEX` | 0 | the gpt-6-luna rung |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_ATTEMPTS` | 3 | doctor fixes per row |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_OPEN` | 4 | doctor fixes open at once (valve) |
| `HIVE_DOCTOR_AUTHOR_GAP_DAILY_MAX` | 12 | doctor fixes per UTC day (reserved before the submit) |
| `HIVE_DOCTOR_AUTHOR_GAP_GRACE_MIN` | 30 | the grind's head start on a new request for changes |
| `HIVE_DOCTOR_AUTHOR_GAP_MAX_AGE_HOURS` | `HIVE_DOCTOR_SLO_MAX_AGE_HOURS` (4) | the part-F age limit |
| `HIVE_DOCTOR_AUTHOR_GAP_OPEN_TTL_HOURS` | 6 | an open fix stops holding its valve slot |
| `MM_WEEKLY_TIGHT_PCT` / `MM_INTERVAL_TIGHT_PCT` | 30 / 25 | MiniMax tight (no authoring) |
| `HIVE_DOCTOR_REVIEW_CHUNKED` | 1 | chunked review (0: whole-file rule) |
| `HIVE_DOCTOR_REVIEW_CHUNK_MAX_GROUPS` | 8 | review calls per chunked review |
| `HIVE_DOCTOR_REVIEW_HARD_CAP_BYTES` | 600000 | above it: split_required |
| `HIVE_VERIFICATION_KINDS_FILE` | `hive/core/verification.json` | the kinds file |

Durable store keys: `remediation:author_gap:row:<id>` (attempts, adoption,
`last_action_at`), `remediation:author_gap:open` (open fix job ids),
`remediation:author_gap:day:<YYYYMMDD>`, `remediation:author_gap:verify_reset:<row>:<tip12>`.
Every action is one `{"event": "doctor.remediation", "cause": "author_gap", ...}`
log line and is counted in the closure summary under `author_gap`.

### Live replay (2026-11-03T00:31Z, `tests/fixtures/author_gap_live_20261102.json`)

The planner, fed the read-only board, decides (the test prints and pins it):
adopt the delivered fix on 01a19dc2-a120 (zoder), 01a19dc2-9e63 (graeae-hive),
01a1988a-7f27 (fleet-ops); dispatch a qwen38 fix on 01a19873-2191, 01a19cc5-056c,
01a19d03-1a89 and the branchless follow-up 01a19e1b-929d; settle the six verify
rows (3 mnemos base-incomplete, 3 amd64-kernel-t2 not applicable); review
01a19c7e-3ffe (182 KB) in chunks; `split_required` for 01a19a28-8cc4 (1.6 MB:
review the APFS (910 KB) and t2bce (438 KB) vendored patches apart);
`decision_needed` (orchestrator) for the 29 h stale-base 01a19562-f835;
unchanged: merge_ready 01a19c7e-3da4, upstream PR queue 01a198b3-2b65, and the
two Muse-truncated rows 01a19dfb-5723 / 01a1988f-4c65 (still inside their
strong-review attempts, now with `finish_reason=length` and "the only strong
route" in their reason).

### Not defended (author gap)

- **A delivered fix is adopted on git ancestry alone.** The fix child is the
  row's own child on the row's own branch; its content is judged by the next
  strong review of the adopted head, never assumed good.
- **The `superseded_by` marker is trusted as written** (fleet components and the
  orchestrator are trusted); the cancel still compare-and-sets on the delivery
  and the marker, and keeps the record.
- **The open-fix valve is the doctor's own store**; a fix submitted by another
  component is not counted (the in-flight child check still blocks a second
  fix on the same branch).
- **`kind: none` gates are clean by declaration.** The justification is the
  record; a repo listed there by mistake skips the unit gate until it is
  removed from the file.
- **The grace period is time-based.** A grind that is about to act after the
  grace still sees the doctor's open fix and stands down; a grind fix
  submitted in the same instant as a doctor fix can race once (both in place on
  the branch; the second push fails or rebases, nothing is lost).

### Operator runbook

* See what it would do: `HIVE_DOCTOR_AUTHOR_GAP_DRY_RUN=1` in
  `/etc/nclawzero/doctor-env`, restart zc-doctor, read the `author_gap` lines.
* Stop it: `HIVE_DOCTOR_AUTHOR_GAP=0` (or one per-action switch) and restart.
* Mark a row superseded: `POST /v1/admin/jobs/reclassify` with
  `{"job_ids": [<row>], "status": "needs-review", "fields": {"superseded_by":
  {"job": "<newer row>", "reason": "..."}}}`; the next sweep cancels it with
  evidence.
* Allow the Codex rung: `HIVE_DOCTOR_AUTHOR_GAP_CODEX=1` (luna only).
* A row with `owner: orchestrator` and `decision: ...` in its action is waiting
  for exactly that decision.

## Truncated reviews, terminal states, review capacity (2026-11-03)

Tests `test_doctor_trunc_terminal_20261103.py`; live data in
`tests/fixtures/doctor_trunc_terminal_live_20261103.json` (board read
2026-11-03T02:23Z, doctor journal, and the doctor's own review request replayed
from STUDIO against Muse and DeepSeek).

### Root causes (live)

* **All four `strong_review_failed` rows were truncation.** 01a1988a-7f27,
  01a19c7e-3ffe, 01a1988f-4c65 (Muse, the last at 6/6 attempts) and
  01a19eba-2743 (DeepSeek; its Muse fallback was `busy 1/1`). Replaying the
  exact request: Muse `completion_tokens 8192, reasoning_tokens 8190`, content
  empty; DeepSeek `8192 / 8192 reasoning`, content empty. The reasoning used
  the whole 8192-token cap. The one "repair" call sent the same cap and
  truncated too (every live `tried` entry reads `repaired: true`). The same
  request answered a valid verdict at 24576 (Muse, 12562 used, 122 s), with
  `reasoning_effort=low` (Muse, 3072 used, 32 s) and at 32768 (DeepSeek, 26969
  used, 127 s). `review_missing` entries are tickets lost on a doctor restart
  (a route failure, no attempt spent).
* **01a19e1b-929d got two doctor fixes on one head 22 s apart** (qwen38 at
  02:03:52Z, mimo at 02:04:14Z), then `no_fixer_available` with no deadline.
  The row is a `followup:` row, so its in-place fixes are `followup:` jobs too,
  and `fix_children` skipped every `followup:` child: the doctor saw neither
  its fix in flight nor the delivered MiMo fix (5cfc9e44 on the branch). Rung 3
  was empty (MiniMax tight, DeepSeek peak, Codex off).
* **01a19873-2191 (31.5 h, the `backlog_age` alarm).** From the journal: 20:24Z
  Nov 1 handed to the review queue; the review JOBS pushed commits onto the work
  branch (7a78f364, db0cb477, 5de2c857), so the delivered head 4dd0ce59 was never
  the reviewed head (`doctor_reason`: "a human or the owner must confirm the
  branch tip") while `doctor_next` stayed `owner: doctor` and remediation logged
  `healthy_row` 1537 times. The continuation logged "no blocking finding on the
  tip" for 22 h until the doctor-owned Muse review asked for changes (21:10Z Nov
  2). The grind's fix (deepseek-flash, 21:36Z) delivered nothing, the grind
  stalled, and nothing acted until the author gap dispatched qwen38 (02:03Z).
  Nothing ever handed it to a human.

### What changed

* **Length retry** (`doctor_review.review_on_route`): a `finish_reason=length`
  reply on a profile with `length_retry_max_tokens` (or
  `length_retry_reasoning_effort`) is asked ONCE more with that budget instead
  of the repair call; the daily budget is asked first and both calls are
  counted. A profile without the knobs keeps the old single repair. The failure
  detail names the token use: `finish_reason=length (8192 completion tokens of
  max_tokens 8192, 8190 reasoning)`.
* **Chunked fallback** (`DoctorReviewer._chunk_after_truncation`): still
  truncated after the retry, the same route reviews the head once more with the
  per-call cap halved (floor `HIVE_DOCTOR_REVIEW_TRUNC_MIN_CAP_BYTES`), through
  `diff_plan` (every file, every line once, at most `CHUNK_MAX_GROUPS` calls,
  budget before each). The entry records `chunked_after_truncation`.
* Profiles `muse` and `deepseek`: `max_tokens` 16384, `length_retry_max_tokens`
  32768, `max_concurrent` 2; `version` 2026-11-03.1 (every route re-runs its
  conformance probe once).
* `doctor_next` reason `strong_review_truncated` when the last failure is a
  truncation (the action carries the token note).
* **Author gap:** `fix_children` counts `followup:` children of a `followup:`
  row; a doctor fix still open in the valve on the current head is
  `fix_in_flight` even when the child listing lags; `no_fixer_available` names
  every rung's reason (`rung 3: MiniMax-M3: MiniMax tight, deepseek-flash:
  DeepSeek peak; rung 4: gpt-6-luna: Codex rung off`) and after
  `HIVE_DOCTOR_AUTHOR_GAP_NO_FIXER_HOURS` it is the orchestrator's with
  `decision: enable the Codex rung (HIVE_DOCTOR_AUTHOR_GAP_CODEX=1), name a fixer
  model, or cancel the row`.
* **No progress = a human decision** (`enforce_progress`): the ledger records
  the head the doctor first saw (`progress`); a row owned by author/doctor whose
  head has not moved, with no strong verdict or adoption on it, for
  `HIVE_DOCTOR_AUTHOR_GAP_NO_PROGRESS_HOURS`, and with nothing running
  (`fix_in_flight`, `awaiting_strong_review`, `review_in_flight`,
  `direct_review_started`, `grind_grace`), becomes `owner: orchestrator` with
  one `decision:` line. The clock starts at first sight, so a deploy does not
  escalate the board at once.
* **Stats and SLO:** the stats line carries `doctor_working=N needs_human=M[ids]`;
  a row owned by the orchestrator or operator (except `upstream_pr_queue`,
  `triage_report`) is a `needs_human` entry `{job, reason, decision}`; the
  alarm payload lists them (12 at most, exact count in `needs_human_count`) next
  to `doctor_working`, and `needs_human` is its own breach
  (`HIVE_DOCTOR_SLO_NEEDS_HUMAN=0`: listed, never a breach). `backlog_age` still
  counts only rows the doctor owns.

### Capacity: is a cap binding, do we need threads? (journal 00:24-02:24Z)

| measure (172 sweeps) | value |
|---|---|
| sweep duration | p50 5.7 s, p90 22.8 s, max 49.2 s; one sweep every 41 s on average |
| global review slots (`HIVE_DOCTOR_REVIEW_MAX_CONCURRENT` 3) | 0/3 in 10, 1/3 in 44, 2/3 in 52 readings; never 3/3; `queued` always 0 |
| per-sweep start cap (10) | at most 2 reviews started in any sweep |
| per-route concurrency (fleet config: 1) | `meta-muse: busy 1/1` 128 times, `deepseek-direct: busy 1/1` 20 times; 1-5 rows `direct_review_waiting` in 57 sweeps |
| slot hold of a truncated Muse call | 160-300 s each (first call plus a useless repair) |
| review spend | $1.49 of $5.00 at 02:24Z |
| continuation hourly brake (6/h) | reached 10 times, 10 rows skipped |
| author-gap valve / daily cap | 3 dispatches since it went live at 02:03Z; never capped |

Answer: no threads. The sweep loop is not the bottleneck (seconds of work every
~41 s); reviews are I/O bound and already run in the review pool, whose
global cap was never full. The binding limit was **one slot per paid route**
(Muse, DeepSeek), made worse by truncated calls holding that slot for minutes.
Fix: the truncation work above, plus a profile `max_concurrent` (Muse and
DeepSeek 2) that only RAISES the fleet route's value, bounded by
`HIVE_DOCTOR_REVIEW_ROUTE_MAX_CONCURRENT` (default 2, never above the global
slots); the daily review budget is still asked before every paid call. The
continuation brake is binding too but is a spend/safety brake for grind fixes
and is unchanged.

### Switches

| env | default | effect |
|---|---|---|
| `HIVE_DOCTOR_REVIEW_TRUNC_CHUNK` | 1 | chunked retry after a still-truncated review (0: off) |
| `HIVE_DOCTOR_REVIEW_TRUNC_MIN_CAP_BYTES` | 8000 | smallest per-call cap of that retry |
| `HIVE_DOCTOR_REVIEW_ROUTE_MAX_CONCURRENT` | 2 | ceiling of a profile's `max_concurrent` raise (never above `HIVE_DOCTOR_REVIEW_MAX_CONCURRENT`) |
| `HIVE_DOCTOR_AUTHOR_GAP_NO_FIXER_HOURS` | 2 | `no_fixer_available` becomes the orchestrator's decision |
| `HIVE_DOCTOR_AUTHOR_GAP_NO_PROGRESS_HOURS` | 12 | no head move / verdict with nothing running: the orchestrator's decision |
| `HIVE_DOCTOR_SLO_NEEDS_HUMAN` | 1 | `needs_human` is an SLO breach (0: listed only) |

The author-gap rules sit behind `HIVE_DOCTOR_AUTHOR_GAP` (and its dry run);
profile knobs are data in `hive/core/review/profiles.json`.

### Not defended

* **The token budget is per profile, not per request.** A reasoning model that
  needs more than `length_retry_max_tokens` for one group still truncates; the
  chunked retry is the only further step, then the closure's normal failure
  path (attempts, backoff, `strong_review_exhausted`).
* **Raising a paid route to 2 slots doubles its burst spend rate**; the daily
  review budget (checked before every call) is the bound, not the slot count.
* **"No progress" is the doctor's own record of the head**; a head that moves
  outside the bus (a force push the row never reports) is seen only when the row
  reports it.

## Idle capacity (2026-11-03)

Operator: "[The doctor] sits idle a lot." Measured from the zc-doctor log
(60 min to 03:30Z, doctor at 100234e): sweeps 13.9 s every 30-60 s; review
slots 0/3 busy 19% of samples, 1/3 58%; fixes open 1-3 of 4; ~1,700
remediation evaluations an hour, ~1,650 of them `no_change` re-derivations of
unchanged rows; three DeepSeek-authored rows in `strong_review_truncated` with
"ladder meta-muse (the only strong route for this row)".

### Root causes (live)

* **Route ladder.** The doctor's mirror of the merge-pass quorum
  (`doctor_closure._QUORUM_*`) predated fleet-ops `9eab45e` (GLM, Claude) and
  `fc48bb4` (xAI), both deployed on PYTHIA at 02:02Z. `z-ai/glm-5.3` and
  `grok-4.7` read "not strong in the merge-pass quorum", so the planner
  skipped them before the key or probe check: xai-direct (key in the
  container since 02:00Z) was never probed. For the three rows the rest was
  legitimate: author family deepseek, MiniMax weekly quota exhausted until
  2026-11-06, nvidia-eih failed its probe (`rejected_clean_variant`). Muse was
  the one route left, and each truncation waited out a 10-120 min backoff
  before asking Muse again.
* **Churn.** Every sweep re-derived the same answer for every row.
* **Nothing proactive.** Rows waiting on the merge pass, authors or builders
  left slots idle.

### What changed

* The quorum mirror and the vendored contract copy equal fleet-ops main; the
  model-by-model parity test covers the GLM, Grok and Claude spellings.
* `DoctorReviewer.probe_sweep()` (after every closure sweep): every configured
  strong route whose conformance record is due is probed, row or no row (key,
  breaker, quota guard, spend caps and the global concurrency cap apply).
* `plan(failed=...)`: a route that failed on this head (truncated, timeout,
  busy, invalid reply...) sorts after every untried route. A backoff earned by
  that route is skipped when an untried eligible family exists; a row at the
  attempt cap may spend `HIVE_DOCTOR_CLOSURE_EXTRA_FAMILY_ATTEMPTS` more, on
  untried families only. Diff, head and budget failures never move the ladder.
  DeepSeek stays eligible in its 2x window (reviews are operator-blocking),
  ordered last, under the daily cap.
* `doctor_idle.EvalSkip`: the remediate, merged-settle, obsolete-settle and
  continuation halves answer an unchanged row with its last `no_change`
  outcome. Fingerprint: status, delivered head, branches, the result without
  the merge pass's `at`, plus the half's external revision (repo epoch for the
  settle halves, the row's children for the continuation). TTL 5 min, earlier
  when the row carries a live timer. Only `no_change` is kept. The closure,
  `doctor_next` and the SLO watchdog are never skipped.
* `doctor_proactive`: idle slots take bounded work, in order: (a) re-request
  the doctor's merged-tree verification for an approved row the merge pass
  blocked for an infrastructure reason, only when that reason changed; (b)
  pre-verify approved rows whose gates have not run; (c) up to 2 extra closure
  review starts when the last sweep hit its start cap and review slots are idle
  (spend guard first); (d) 1 extra autonomy write (rebase continuation) when the
  last sweep ran out of budget and fix slots are idle. Never lane B, RiskyEats,
  kernel/image repos or host-pinned rows. Events: `doctor.proactive`.
* `doctor_idle.Utilization`: stats line `util_15m reviews=a/3 fixes=b/4 evals
  evaluated=.. skipped=.. acted=.. idle_review=[...] idle_fix=[...]` and the
  status record's `utilization` section.
* Backlog noise (orchestrator): report rows (review/verify/triage) are counted
  as `reports=N`, not in the backlog SLO; needs-review report rows get a
  `doctor_next` on their first sweep; a failed review child with no verdict is
  settled while its parent is reworked; a review child recorded in its parent's
  `tried` is settled; a verify row whose answer is the doctor's gate record is
  settled with one compare-and-set; a work row that failed on ENOSPC is an
  infra retry once its host reports free space (`/v1/hosts`), and one whose
  zoder cancel was never acknowledged (exit 20/50) on a run that delivered
  nothing is an infra retry (the existing capped requeue).

* Merge-pass blocks (orchestrator, fleet-ops `c702c29`): a `merge_ready` row
  whose `result.merge_pass` for the same head is `blocked` / `needs_human` /
  an escalation reads `doctor_next = {reason: merge_pass_blocked_<class>,
  owner: operator (or the pass's owner), action: "...; decision: <line>"}` and
  counts in `needs_human`, never "merge pass merges ...". Classes:
  `environment`, `configuration`, `conflict`, `build`, `tests`, `other`. Only
  `environment` is retried by the doctor (proactive (a)), and only when the
  class CHANGED into `environment` since the doctor last saw the row (a
  reworded reason in the same class never re-asks): the earlier verify
  request's cap is cleared once with a fresh key, at most
  `HIVE_DOCTOR_PROACTIVE_MAX_BLOCKED_RETRIES` times per (row, tip). Live
  examples: 01a19dc2-a120 (zoder, cargo not found: environment),
  01a19eba-2743 (graeae-hive, base suite could not run: environment),
  01a19dfb-5723 (mnemos, merged tree did not compile: build).

### Switches

| env | default | effect |
|---|---|---|
| `HIVE_DOCTOR_MERGE_PASS_BLOCKS` | 1 | a pass block on a merge_ready head is the operator's decision |
| `HIVE_DOCTOR_REVIEW_PROBE_SWEEP` | 1 | probe due strong routes every sweep |
| `HIVE_DOCTOR_CLOSURE_LADDER_ADVANCE` | 1 | next untried family now, not after the route's backoff |
| `HIVE_DOCTOR_CLOSURE_EXTRA_FAMILY_ATTEMPTS` | 3 | attempts past the cap, untried families only |
| `HIVE_DOCTOR_EVAL_SKIP` / `_TTL_SEC` / `_TIMER_FLOOR_SEC` | 1 / 300 / 30 | churn guard |
| `HIVE_DOCTOR_UTIL_WINDOW_SEC` | 900 | utilisation window |
| `HIVE_DOCTOR_PROACTIVE` / `_DRY_RUN` | 1 / 0 | proactive work (also needs `HIVE_DOCTOR_AUTHOR_GAP` and `HIVE_DOCTOR_REMEDIATE`) |
| `HIVE_DOCTOR_PROACTIVE_MAX_VERIFY` / `_MAX_REVIEW_BONUS` / `_MAX_REFRESH_BONUS` / `_MAX_BLOCKED_RETRIES` | 2 / 2 / 1 / 2 | per-sweep caps |
| `HIVE_DOCTOR_PROACTIVE_EXCLUDE_REPOS` / `_HARDWARE_RE` | `riskyeats` / `kernel\|image\|yocto\|bsp\|meta-cix\|firmware\|bootloader` | never proactive |
| `HIVE_DOCTOR_BACKLOG_EXCLUDE_REPORTS` | 1 | reports counted apart from the backlog |
| `HIVE_DOCTOR_ANNOTATE_REPORTS` | 1 | doctor_next on needs-review report rows |
| `HIVE_DOCTOR_SETTLE_FAILED_REPORTS` / `_SETTLE_RECORDED_VERIFY` | 1 / 1 | report settles |
| `HIVE_DOCTOR_FIXED_INFRA_RETRY` / `HIVE_DOCTOR_INFRA_ENOSPC_MIN_FREE_GB` | 1 / 20 | proven-fixed infra retries |

### Not defended

* A base branch that moves without any row of its repo changing is noticed by
  the merged/obsolete halves only when the 5 min TTL expires.
* Route health changes do not invalidate the remediate half's skip (TTL only).
* A failed row is classified in `failed_next` but never annotated (a PATCH
  would stamp a new `ended_at`).
* The proactive verify cannot change the merge pass's own environment: when
  the doctor's gates are already recorded the row is left to the pass.

## Reviewer rotation and the Muse truncation fix (2026-11-03)

- Root cause of Muse `truncated`: the doctor sent no `reasoning_effort`, and
  Muse reasons until the cap. Replay of row 01a1988f (head d860447, 171 KB in
  2 groups, 23,771 prompt tokens each): group 1 at max_tokens 16384 ended
  `finish_reason=length`, 16,382 reasoning tokens, empty content. The same
  request needed 27,223 completion tokens at the provider default, 11,982 at
  `medium`, 4,450 at `low`. The Muse profile now sends `medium` with
  max_tokens 24576; the one length retry is 32768 at `low`.
- Per-head ledger (`strong_review.burned`): a family that answered
  unsatisfactorily on a head (truncated, empty, prose, invalid JSON, wrong
  head, substituted, 5xx, timeout) is never asked again on that head; the
  next eligible family goes at once. The row is `strong_review_exhausted` only
  when every eligible family failed once; while an untried family is only
  quota- or breaker-walled the row parks as `all_reviewers_unavailable`.
  The review queue skips a failed family while another is untried.
- Availability is not a review failure: HTTP 410 (`gone`) opens the route's
  breaker until the next UTC midnight with one alert; a 429 opens a
  `HIVE_DOCTOR_BREAKER_RATE_LIMIT_SEC` (120 s) cooldown at once. Neither burns
  the family on the head.
- Rotation order: Muse, DeepSeek (off-peak), Nemotron-ultra, MiniMax, Arcee
  GLM (`zai-org/glm-5.3`, paid, capped), Anthropic, then the gated Codex rung.
  EIH reviews only with Nemotron-ultra (`never_review` on `nvidia-eih-glm`).
