# Engine gate: making `HIVE_ENGINE_GATE=enforce` safe (staged rollout)

Lane A, 2026-11-14. Code: `hive/engine/bus_gate.py` (classes, stale head, sources, comment policy, decision log),
`hive/engine/gate_report.py` (projections), `hive/engine/bus_sign.py` (submitter signing),
`hive/bus/domain/review_dispatch.py` (typed stale evidence). Design background:
`docs/control-plane/REVIEW-ENGINE-20261110.md`, `hive/engine/README.md`.

Production stays `HIVE_ENGINE_GATE=dry_run` until the orchestrator deploys this branch after the lane B review. With
`HIVE_ENGINE_GATE` `off` or `dry_run` nothing a review child or a reader sees changes (the dry_run tally differs in two
ways, below). With every new switch empty, `enforce` behaves as before this change **except** for the items listed here
(a plain "exactly as before" claim was wrong and is withdrawn):

* a correctly signed review of another head is `stale`, not `invalid`, in the tally (`invalid` no longer includes stale, in
  `dry_run` as well: the stats meaning of `invalid` changed);
* `review_dispatch` writes typed stale evidence (`stale_head: true`) instead of "no usable verdict", and skips the
  needs-review write when the row's evidence already covers the judged head;
* the envelope must have been minted for the review child's job id (and its repo, when the child has one);
* lane-B rows (riskyeats, etlantis, calliope) are never gated (section 0.4);
* `HIVE_ENGINE_GATE_COMMENT_POLICY=engine` is ignored unless `HIVE_CP_COMMENT_AS_APPROVE` is on (section 0.6);
* `enforce` now records the check on the review child and the control plane / doctor read it (section 0.1);
* refused review children no longer drain the row's review caps (section 0.5).

The decision log keeps one rotation only (`engine-gate-decisions.jsonl.1`, rotated at 16 MiB): `gate-report --hours` windows
longer than the two files cover read less than they say. Read the log before it rotates, or raise `DECISIONS_MAX_BYTES`.

## 0. Lane B's REVISE (2026-11-14): what binds the merge, what does not

Lane B accepts **stage 1** (`ENFORCE_CLASSES=stale_head` only) with this revision. **Stage 2 and later need everything in this
section deployed**, and the stage 2+ gates below (section 6) were re-derived for it.

### 0.1 Enforce binds the merge quorum (was the HIGH)

The control plane's quorum (`runner.child_review_facts` -> `approve_models_at_head` -> `_merge_approvals_meet`, the lifecycle
marker `child_review_marker`, `strong_changes_objector`, `review_children`) reads the review CHILD's own unsigned result, never
the parent's evidence. The gate's check used to be copied only to the parent, so a child it refused (unsigned; a signed envelope
for an older head over an unsigned claim of the delivered head; an envelope model of the author's family over an unsigned
`reviewer.model` of another) still counted toward a merge. Now:

* under `HIVE_ENGINE_GATE=enforce` the reconcile writes the check on the **child's own result**, in the same transaction and
  the same commit as the done status (`_record_gate_check_on_child`); a write that cannot land raises, the whole PATCH rolls
  back and the worker retries: never a silent approve. `off` and `dry_run` write nothing to the child. (First revision of this
  branch ran the reconcile AFTER `upsert_worker_kind_stats` / `cache_store`, which commit the caller's transaction, so the done
  status was already durable when the check was written; the PATCH handler now reconciles before them, 0.8.)
* `hive.review_verdict.gate_refusal(result)` is the one reader: a check with `enforced is True` and `valid is False`. A refused
  child speaks no verdict, head or model in `child_review_facts` (so no marker, no quorum entry, no strong-changes objection),
  is not a `_finished_review`, never wins `review_children` over a child the gate accepted, and is not a standing review marker
  for the dispatch (`finished_marker_stands`). A tally-only refusal (`exempt`, `class_not_enforced`) has `enforced: False` and counts
  as before.
* the doctor's and the control plane's write-backs both read a child through `doctor_core._review_child_outcome` (the doctor's
  `patch_review_state` path and `hive.cp.review_writeback.transition`): a refused child is `reviewer_failure: engine_gate_refused`
  there, never an approve or a request_changes written into `review_evidence` (was MEDIUM).
* the model the quorum counts is the **signed** one when the gate verified it (`gate_signed_model`: enforced and valid check):
  one signed review can no longer fill two distinct-family seats under model names the worker chose.

Honest limits (see 0.8 for the fail-closed read that closes most of them):

* a worker-reported check is not trusted: `screen()` overwrites it on every done-PATCH under enforce, and the readers honour a
  recorded check only while they run with `HIVE_ENGINE_GATE=enforce` themselves. It is not signed: between a worker's own write
  of the field and the next reconcile of that child the stored value is the worker's. On a lane-B row nothing screens, and a
  refusal a worker writes there only drops its own review (the control plane never acts on lane-B rows anyway).
* **the bus, the control plane and the doctor must carry the same switches** (`HIVE_ENGINE_GATE`, `HIVE_ENGINE_GATE_ENFORCED_SINCE`,
  `HIVE_ENGINE_GATE_RECORDED`, `HIVE_CP_COMMENT_AS_APPROVE`): they are separate systemd units with separate environments. A
  reader that does not enforce reads nothing recorded; a bus that does not enforce records nothing, so a control plane that
  enforces over a non-enforcing bus drops every child after the cutover.
* the envelope binds the head and the verdict word, not the unsigned `reviewer.model` text; the quorum uses the signed model
  (above), but the unsigned text is still what a person sees in `review_evidence`.
* **rollback** is the REVERSE of the flip order and the readers go first (section 6): set `HIVE_ENGINE_GATE` back to `off` (or
  `dry_run`) on the control plane and the doctor, so they read no recorded check at all and the quorum reads as it did before the
  gate; only then turn the bus down. A bus turned down first leaves a reader that still enforces over children the bus no longer
  screens: with the cutover set, every child that ends after it carries no check and is dropped, and every merge stalls.
  `HIVE_ENGINE_GATE_RECORDED=ignore` does the same while a reader stays in enforce; it reverts only on `ignore`, `ignored`, `off`,
  `no`, `false`, `0` (any other value, a typo included, keeps honouring the records).

### 0.2 Scope by claimant, not by reported lane (was MEDIUM)

`HIVE_ENGINE_GATE_ENFORCE_SOURCES` matched `[kind:]host/lane` with the lane read from worker-reported fields, and `lane_of` read
`via` / `loop_result` before `review_direct`, so a listed source (`zeroclaw:hydra/direct`) left the scope by reporting the seat
or loop lane. Now: `review_direct` decides first (a result that carries it is `direct` whatever else it carries), and a
`/direct` pattern matches the **claimant host** whatever lane it reports (the claimant URN is bus-assigned; the lane is a claim).
A pattern naming another lane (`*:*/seat`, `x/loop`) is still matched on the reported lane, as an explicit opt-in.
Consequence, visible in `gate-report` before enabling: stage 2 now also refuses the signing hosts' unsigned **loop-lane** reviews
(8 in the sample, achilles), which the old reading exempted. The stage tables below carry the new numbers.

### 0.3 Envelope bound to the review job and repo (was MEDIUM)

`reconcile_review_parent` passes `expect_job_id=<the review child's id>` and `expect_repo=<the child's repo, else its project>`
(None when the child has neither: an empty expectation is refused by the gate). The engine signs the job it runs, i.e. the review
child. **Every `bus_sign.sign_review(job_id=...)` caller (the seat daemon, any script) must pass the REVIEW CHILD's id, never the
parent's or the reviewed row's id**; the envelope's `repo` is the child's `repo`, else its `project`.
A valid envelope minted for another job or repo is refused (`binding`) even when its head matches.

### 0.4 Lane B is never gated (was MEDIUM)

`screen(..., row=...)` takes the parent's `repo` and `project` and returns the verdict untouched, records nothing, tallies
nothing and persists nothing when `hive.core.lane_b.gate_hit(row)` in **every** mode, scope and class. There is no exception
and no switch. Those rows keep their pre-gate behaviour, including unsigned reviews counting.

For a gate a wide match is fail-open (the row is never gated), so the gate does NOT use the wide refusal-side predicate
(`lane_b.hit`: word-prefix over repo, branch, project and the first 800 characters of the description). `gate_hit` matches path
**segments** of `repo` / `project` only: a segment that is a lane-B token or starts with one followed by `-`, `_` or `.`
(`riskyeats`, `RiskyEats.git`, `ncz-os/riskyeats`, `riskyeats-staging`, `etlantis_core`). `myriskyeats`, `risky-eats`, `etl-antis` stay
gated, and a graeae-hive row whose branch or text mentions calliope is gated. `HIVE_CP_LIVE_EXCLUDE_REPOS` still adds tokens, but
the gate ignores any addition that would match graeae-hive, mnemos, zoder or fleet-ops (or a word-prefix of them), so the variable
cannot turn the gate off for a whole non-lane-B repo.

### 0.5 Refused children and the review caps (was MEDIUM) -- the decision

Problem: refused reviews counted toward `MAX_REVIEWS_PER_ROW` (96) and `MAX_REVIEWS_PER_HEAD` (12), and at a cap the dispatcher
returned `None` with nothing asking, escalating or preferring a signing reviewer; at ~47.8 % refused under plain enforce a row
drained to the cap on reviews that never counted.

Decision (implemented in `review_dispatch.review_cap_reached`, used by the dispatch and by the admin `/review` path):

1. a gate-refused child (`gate_refusal`) does **not** count toward the row cap (96) or the per-head cap (12);
2. refused children have their own caps: `HIVE_REVIEW_MAX_REFUSED_PER_HEAD` (default **4**) and `HIVE_REVIEW_MAX_REFUSED_PER_ROW`
   (default 24, a backstop across heads);
3. before the refused cap (after the **first** refusal at a head) the next ask says so in its brief ("N earlier review(s) of this head
   were refused by the engine gate (<classes>): the verdict must be signed"), the parent records `review_gate_refusals`
   (`head`, `count`, `classes`, `sources`, `prefer_signing`, `children`), and when the refusal was an unsigned class
   (`no_envelope`, `bad_shape`, `key_unknown`, `bad_signature`) the re-ask drops any `hard:review-seat:*` capability, because a seat that
   did not sign would be refused again. The brief and `review_gate_refusals.hosts` also name the hosts the refusals came from.
   **Limit, stated precisely:** nothing excludes the refused host, route or family from the next claim. The bus has no
   exclude list on a job (`failed_hosts` is read only by the placer in live mode, `eligible_hosts` is a pin the host-pin rule
   forbids), and the control plane's `pick_route` has no notion of "signs". So a non-signing host that keeps claiming the
   re-asks can spend the 4 per head before a signing route gets a turn. The caps bound that cost; they do not prevent it.
   **Stage 2 therefore requires `HIVE_REVIEW_REFUSED_MAX_S` set (non-zero) on the control plane**, so a row that reaches the cap
   reaches a person, and the count of rows carrying `review_gate_refused` is watched;
4. at the refused cap the dispatch returns `None` and writes **typed evidence** on the parent once (`review_gate_refused`:
   `cap`, `count`, `head`, `classes`, `sources`, and `doctor_reason` = "review cap: the engine gate refused too many reviews of this
   head; a person or a reviewer that signs is needed"); the admin `/review` path answers 409 `review_exists`, which the control
   plane's refused-review timer already counts (`HIVE_REVIEW_REFUSED_MAX_S`) and the escalation ladder reads. With that timer at
   its default (0, off) the row is visible on the dashboard through `review_gate_refused` but nothing asks a person: set the timer
   or watch the count of rows carrying `review_gate_refused` before stage 2.

With nothing refused (gate off, dry_run, staged enforce that refuses nothing) the caps are exactly the old two checks.

### 0.6 Comment policy `engine` is tied to `HIVE_CP_COMMENT_AS_APPROVE` (was MEDIUM)

`HIVE_ENGINE_GATE_COMMENT_POLICY=engine` rewrote a `comment` to the engine's `approve`: the control plane's comment-as-approve
rule under a second switch. It is now ignored (treated as `refuse`, the check carries `comment_policy_ignored: engine`) unless
`HIVE_CP_COMMENT_AS_APPROVE` is on, parsed by the same function (`review_verdict.comment_as_approve_enabled`). `accept` never
turns a comment into an approve and is unchanged. Production leaves the flag unset. The bus and the control plane are separate
units: the flag must have the same value on both, or the bus rewrites a comment the control plane then reads under another rule.

### 0.8 Second revision (lane B re-review of 8799e688)

* **Atomicity.** `update_job` (the PATCH handler) now calls `reconcile_review_parent` immediately after the retry decision and before
  the stats / cache helpers that commit the caller's transaction (it used to run last, after them). The gate check, the done status
  and the parent's evidence commit together; a failed child write rolls the PATCH back, and a retry is a clean first attempt.
  The admin `report_attach` reclassify path reconciles inside its own transaction as before.
* **No double tally.** `screen(..., defer=list)` / `reconcile_review_parent(after_commit=list)` hand the tally and decision-log
  writes back instead of running them; the bus runs them after the commit, in a worker thread (`run_after_commit`), so a rolled-back
  and retried transition is tallied once and the file lock is never taken on the event loop while a transaction is open.
  Callers that pass nothing keep the old immediate behaviour.
* **Fail-closed read after a cutover.** `HIVE_ENGINE_GATE_ENFORCED_SINCE` (epoch seconds or ISO-8601, e.g. `2026-11-15T01:00:00Z`; set
  on the bus, the control plane and the doctor, at the moment `enforce` goes live; see 0.9 for what is rejected). With a reader in enforce and the cutover set, a
  review child that **ended at or after the cutover and carries no `review_envelope_check`** is dropped like a refused one
  (`review_verdict.gate_unscreened`): a cancelled `report_consumed` child, a `needs-review` one that was never reconciled, and a child
  whose result was replaced by a writer that did not carry the field. Children that ended before the cutover keep counting; lane-B
  rows are never dropped; a child with a tally-only check (exempt source, class not enforced) counts. An unreadable cutover value reads
  as 0 (everything unscreened is dropped: a typo must not keep old children counting). **With no cutover set the fail-closed read is
  off** and only recorded refusals bind (the 0.1 behaviour): setting the cutover is a required step of the stage 1 flip, listed in
  section 6, because without it a consumed or never-screened child still counts. A child with no usable clock that has ended is treated
  as after the cutover.
* **Doctor and write-backs** read the same predicate (`gate_drops_child`) through `_review_child_outcome`.
* **Readers honour recorded checks only while they enforce themselves** (`gate_recorded_honored`), so a worker-written
  `{enforced: true, valid: true, model: X}` sets nothing in `off` / `dry_run`, and under enforce the bus overwrites it at the next
  reconcile. A signature on the check (a bus-held key the control plane would verify) was not built: it needs key material in two more
  units. Candidate follow-up.
* **Lane-B predicate for the gate** narrowed to repo / project segments (0.4).

### 0.9 Third revision (lane B round 4)

* **A worker never writes the check.** `update_job` removes `review_envelope_check` from every worker PATCH (every status, before
  anything is stored), and the readers treat a child as screened only when it is **done** and carries a check in the exact shape
  the bus writes (`mode: enforce`, boolean `enforced` and `valid`, a `class`). A `{}`, a half-filled check, or a valid-looking check
  with a model on a needs-review, running, cancelled or `failed_completion` child screens nothing. A lane-B row is never screened, so
  a check on it names no verified model (`gate_signed_model(rows=...)`). Writers other than the PATCH (an orchestrator's
  `reclassify` fields, direct SQL) are trusted and not stripped.
* **Only done children carrying a bus-written check count** under the fail-closed read: every other status is dropped if it last
  moved at or after the cutover. The status is lower-cased and trimmed first. "Last moved" is `ended_at`, else `last_update_at`,
  else `started_at`, in that order (pinned by a test); with no clock at all the child is read as after the cutover.
* **The cutover cannot fail open.** Garbage, `nan`, `inf`, a negative or zero value, a **millisecond epoch** (above 1e11, never converted)
  and a time more than five minutes in the future all read as 0 (everything unscreened is dropped). A time with no zone is read as UTC; use
  `Z`. Take the value AFTER the bus restart.
* **Enforce with no cutover is no longer silent.** The fail-closed read stays off (and an unsigned approve still counts), but a reader
  logs a WARNING once per process and the bus writes `cutover_unset: true` into every check and decision-log line while the enforced
  class set reaches the unsigned classes (alert on it before stage 2).
* **Stage 1 is stale-only, on the readers too.** The fail-closed read applies only when the reader's `HIVE_ENGINE_GATE_ENFORCE_CLASSES`
  (same value as the bus) is unset, `*`, malformed, or names an unsigned class (`no_envelope`, `bad_shape`, `key_unknown`,
  `bad_signature`). With `stale_head` alone it is off: a `report_consumed` approve the control plane counts today keeps counting at
  stage 1; recorded stale refusals still drop. The consequence to expect at stage 2 (classes unset or widened): children that end after
  the cutover without a done reconcile stop counting, and a row whose CRITICAL quorum rested on one goes back to review.
* **The gate's lane-B match is the LAST path segment** of `repo` / `project` (`ncz-os/riskyeats`, `https://gitlab.com/ncz-os/riskyeats.git`,
  `git@gitlab.com:ncz-os/riskyeats.git` match; an org or a host never does), so `HIVE_CP_LIVE_EXCLUDE_REPOS=ncz-os` (or `gitlab.com`,
  `https:`) cannot exempt `ncz-os/graeae-hive` or its URL forms.

### 0.10 The expected head against the head the control plane judges (lane B round 5, 2026-11-14)

Lane B rolled stage 1 back after six `stale_head` refusals (all lane `direct`, ultra x5, achilles x1). Read-only analysis of the
live rows (bus `GET /v1/jobs`, `/v1/cp/decisions`, ARGONAS `ls-remote`) and the code:

**Where the bus takes the gate's expected head.** `reconcile_review_parent` computes
`judged_head or await judged_head_of_row(parent_id) or result.head_sha` and passes it as `screen(delivered_head=...)`. Callers
(`jobs.py` PATCH done, `admin.py` report_attach reclassify) pass no `judged_head`, so it is `judged_head_of_row`: the bus
reads the control plane's `lifecycle.inputs_json` from `cp.db` and applies `hive.cp.heads.judged_head` (`delivered_head`, else
`head_sha`). It is NOT the parent's `result.head_sha` unless the facts are missing. The bus already reads the CP's judged head
(no network call); what it read was a head that FLAPPED.

**Where the CP sets it, and why they differ.** `backfill_lifecycle` rebuilds every row's facts from scratch each tick
(`extra = {...}` from the bus row): `head_sha` is the row's own first push (`_delivered_head_of`) and `delivered_head` the
first push from `child_review_facts`; both are overwritten with the branch tip (`tip_now`) only when (a) the row is the newest
done/needs-review row of its (repo, branch), (b) the ancestry check answered "unmerged" THIS tick and (c) the answer carries a
commit id. The check (`_delivered_unmerged_sync`) runs under a per-tick budget (`UNMERGED_CHECKS_PER_TICK` 40) with a 300 s TTL
and a 1800 s stale bound; a row whose key is unanswered is UNKNOWN and fell back to the first push for that tick. The decision
log shows the flip: 01a1ca38 verifier `head 1a7fa5cf` (the tip) 08:07/08:11, reviewer `delivered_head 669754a8` (first push)
08:27/08:37; 01a1c61d reviewer `delivered 7ecef005` (the tip) 08:11/08:16, `daaa599e` (first push) 08:42; the zeroclaw row
`delivered 2e8cb45d` at the 11-13 00:37 quorum (`mark_merge_ready`, approve models muse/cerberus/deepseek) and `d7bdd1f2` in
64 of the 65 decisions since. The engine reviews the branch tip at claim time, so its envelope head was the tip in all six
(`ls-remote` on ARGONAS: 1a7fa5cf, 5b3d5ebb, e171c7a2, 7ecef005, c5ed40cf and, in zeroclaw.git, 2e8cb45d are the current branch
tips). The gate compared the tip with a facts snapshot that had fallen back to the first push. Not provable from the logs: which of
budget, TTL or a port that could not read the ref made each tick unknown (no fact recorded it; `tip_state`, below, now does).

**What the merge train merges.** `live_executor` hands the handler the lifecycle row (`handler(client, entry, row)`,
`live_executor.py` ~588; the row is `runner.lifecycle_rows`: lifecycle columns plus the facts). `live_mergetrain.merge` reads
`head = str((row or {}).get("head_sha") or "")` (~1103), then `port.fast_forward(repo, target, head, expected_old)` (~1174) and
refuses unless the update-ref answers `head`. The facts' `head_sha` is the tip when `tip_now` applied, else the first push
(`runner` ~2646-2666, 2698-2701), and `delivered_head` is set with it: the train merges the CP's judged head of that tick. It
compares the reviewed head to nothing inside `merge()`: the exact-head check is upstream, in the decision (`child_review_marker`
derives `approved_mergeable` only when the reviewed head equals the judged head of the tick; `needs_strong_review` re-checks
`verdict_head` against `delivered_head`/`head_sha`, ~3707-3722).

**The fix (three parts, default unchanged with the gate off).**

1. *The judged tip no longer flaps (CP).* An UNKNOWN ancestry check keeps the row's previous tip (`judged_tip` fact), for the newest
   delivered row of the branch only; a definite answer (merged, not the newest, no tip) drops it, as an unknown merge check already
   keeps the previous state. New facts: `judged_tip`, `tip_checked_at` (when the tip was read), `tip_state` (`applied`, `carried`,
   `unknown`: why the judged head is or is not the tip), `tip_carry_age_s` (while carried) and `tip_carry_expired`. **The carry has a
   cap, `TIP_CARRY_MAX_S` = 1800 s from the tip read it rests on** (no read time on the facts: not carried). Past it the row drops
   back to its own head with `tip_state: unknown` and `tip_carry_expired: true` (one tick), no `judged_tip`, and is HELD there:
   nothing merge-ready is derived from a tip nobody has seen for that long, and a force-push or rebase cannot be judged at the old
   tip. The backfill summary counts `tip_carried` and `tip_carry_expired` per tick; a row carried for more than 1800 s cannot exist.
   **This change is in EVERY gate mode** (CP side, no switch): the facts stop flapping and the new facts are written even with
   `HIVE_ENGINE_GATE=off` or `dry_run`. It is benign (the judged head is steadier, `stale_head` lines whose envelope head is the
   row's `judged_tip` drop to about 0 in dry_run), but it is a behaviour change in dry_run and belongs in the deploy note.
2. *The window (bus).* Under enforce, a correctly signed review whose head differs from the expected one is `pending`, not refused,
   when the control plane's knowledge of the tip (`tip_checked_at`, else the facts' `updated_at`) is OLDER than the moment the review
   claimed its clone (`claimed_at`, else `started_at`): the expected head may simply not have caught up. A stale head is decided
   LAST: `check()` records it and still evaluates the verdict word, the job and repo binding, the engine version, the model and
   the family as if the head matched, so whatever fails there is the refusal, with its own class (`binding`, `engine_version`,
   `no_model`, `family`, `verdict_disagreement`; `stale_head_also: true` on the check). Only a review whose ONLY failing check is
   the head, with a valid signature, can be pending, and its check carries the signed model and the family result. The
   unsigned and bad-signature classes never reach it. The check records `pending: true`,
   `exempt: head_source_older`, `enforced: false`, and the verdict comes back with its head REPLACED by the signed head, so the bus
   can never complete a row from an unsigned claim of the delivered head over an older signed one. No facts, or no claim time, is not
   "older": the default (refuse) stands. A review that arrives with facts fresher than its clone and a different head is refused,
   permanently, as before (the control plane looked after the clone and still judges another head).
3. *The control plane binds to the signed head (CP).* Under enforce the quorum, the marker and the facts take the head the
   envelope SIGNED (`review_verdict.gate_signed_head`: a valid enforced check or a pending one) instead of the worker's unsigned
   claim. A pending review is therefore judged at the CP's own judged head on every tick: before the refresh its signed head names
   the tip while the row is judged at the first push (not counted); after the refresh they match (counted) with no bus
   re-evaluation needed; a replayed older envelope never matches either.

**The staleness window, defined.** It opens when the review claims its clone after the moment the CP last READ the tip
(`tip_checked_at`; it does not move on an unknown tick) and closes when the CP's facts judge the signed head. With a fresh tip
read that is until the next tick (cache TTL 300 s); **while a carry lasts it is until the tip is read again or the carry expires,
at most 1800 s**, because `tip_checked_at` does not refresh on an unknown tick. A review inside it is `pending` on the bus:
the parent gets "approved, but reviewed head X differs from delivered head Y" evidence (no completion) and the CP counts the
same child at its signed head (and its SIGNED model) as soon as its facts judge X. After a force-push inside the carry, reviews of
the new tip stay pending and never count at the carried old tip; past the cap the row is held at its own head until the ancestry
check answers.

*A pending child is the row's review in waiting.* The dispatch and the admin `/review` path do not ask again while a pending
child's check is younger than `HIVE_REVIEW_PENDING_WINDOW_S` (default 1800 s): the dispatch returns that child, the admin path answers
409 `review_exists`. Past the window the parent is stamped with typed evidence `review_gate_pending_stale` (`child`, `signed_head`,
`judged_head`, `checked_at`, `window_s`, `reason`) and a re-review is asked as usual, so a pending child that the control plane never
judged is visible on the row instead of churning against the 12 per head cap. Residual cost: while pending the bus does not complete
the row itself; the CP's merge-ready path does.

**Fixtures.** `tests/test_engine_gate_heads_20261114.py` runs the six live rows' shas through `runner.backfill_lifecycle` (the real
backfill, with a programmable port answer per tick), the bus reading the same store, and the real reconcile: the three false
positives (01a1ca38, 01a1cbb0, 01a1c0ca: envelope == tip) are ACCEPTED; 01a1c61d (facts never saw the tip: 7ecef005 against
daaa599e) and the zeroclaw parent (judged at its own d7bdd1f2, not the newest row) are REFUSED; the window test shows
pending-then-counted; the zeroclaw carry case (newest row, ancestry unknown for four ticks, then answered) is accepted; the
carry holds to the cap and expires past it; round 6 probes (another job and repo, an author-family signed model, a signed review
naming no model, a version below the floor, a contradiction) are refused in the window. Lane B's reading of 01a1c61d and the zeroclaw row as "true" mismatches rests on one snapshot of the facts:
both were judged at the tip in earlier ticks of the same log. With the carry they would have stayed there.

### 0.11 Stage 1 and the stale reviews that fail another check (lane B round 7)

Deciding the stale head last (0.10) filed a review that is stale AND fails another check under the OTHER class
(`stale_head_also: true`). With `HIVE_ENGINE_GATE_ENFORCE_CLASSES=stale_head` that class was `class_not_enforced`, so the worker's
verdict came back untouched and every cross-job replay of an old envelope passed stage 1 (probes: old head minted for another
job, old head with an author-family signed model, old head with no model). Fixed: a class is in scope when it is listed, or
when the review is `stale_head_also` and `stale_head` is listed. `stale_head_also` is also set when the signature or the shape
already failed (a forged envelope that names another commit than the judged one is stale as well as forged); a bad signature at
the JUDGED head is not. Nothing else widens: with the same faults at the judged head, stage 1 still leaves them alone.
`stale_head_also` is on the check, in the decision log and counted in the tally (`stale_also`); `gate-report` counts such rows with the
stale ones (a `stale_head` scope includes them, they change nothing for a row that was never completable, and they are not
"excess"); the stage 1 projection from the cumulative tally (`by_source`) cannot see them, only the decision log can.
Backfill summary (the tick report's `backfill`): `tip_unknown` (rows whose ancestry check was unknown this tick; `tip_carried` plus
the held ones), `tip_carried`, `tip_carry_expired`.

**Deploy note, behaviour changes in every gate mode.** The CP carry (0.10) and its facts are written with the gate off. One
consequence beyond a steadier judged head: on a carried tick a `merge_ready` row can merge at the carried tip (at most 1800 s old, and
REVIEWED at that head), where before it waited for the first-push judgement.

### 0.7 Older gaps, reproduced at base

| gap | status |
| --- | --- |
| tally file read-modify-write without a lock loses counts | fixed (`flock` on `<stats>.lock`, best effort; test with 8 threads) |
| `author_family` unknown skips the family check | not refused (it would refuse every review of a row with no recorded author); the check now carries `family_checked: false` so the decision log and `gate-report` can count them. Documented gap |
| 12-hex prefix of the delivered head binds as valid (`same_head` accepts a 7+ hex prefix) | documented, pinned by lane B's own acceptance test (`abbreviated head of 7 or more matches`); the engine writes full heads. Candidate follow-up: require full length when the delivered head is full |
| `delivered_head` None leaves an approve unbound | documented: the reconcile cannot complete a row with no delivered head (`exact_head` is false), and the check records `head_bound: false`; only the `head_matches` seam refuses it |

## 1. The numbers, verified

Tally on the bus host (`engine-gate.json`, 2026-11-14 about 04:55Z): seen 1217, signed 809, valid 635, unsigned 408, invalid 174.

| check | result |
| --- | --- |
| `signed + unsigned` = 809 + 408 | 1217 = seen |
| `valid + invalid` = 635 + 174 | 809 = signed |
| invalid reasons 148 head + 24 verdict word + 2 family | 174 |
| enforce would refuse `unsigned + invalid` = 408 + 174 | 582 = **47.8 %** of 1217 |

Tally semantics that matter when reading it (from `bus_gate.record` / `review_dispatch.reconcile_review_parent`):

* `seen` counts **reconciles**, not review children. The bus reconciles a child on its done PATCH, on an admin reclassify and
  on a doctor sweep, and the reconcile code itself notes a child can be reconciled again. The new decision log
  (`engine-gate-decisions.jsonl`, one line per screen with the child id) is deduplicated per child by the report.
* The gate runs before the parent checks, so reviews of rows the bus ignores anyway (triage parents, other owners) are tallied too.
* Reasons are checked in a fixed order (signature, **head**, verdict word, version, model, family). A review that has both a
  stale head and a `comment` verdict is counted once, as a head mismatch: the 148 hide part of the verdict-word class.
* `by_host` only carries signed reviews' envelope host; all 408 unsigned are `(none)`. The old tally cannot say which source
  is unsigned. The new `by_source` table (`<kind>:<host>/<lane>`) can.

### What each refused class is

| class | count | legitimate refusal or artefact | treatment |
| --- | --- | --- | --- |
| `stale_head` (envelope head != judged head) | 148 | artefact. The branch moved (fix rounds) after the review ran. The signature is good. A real stale approve never completed the row today either (its reviewed head is not the delivered head: reconcile says "review HEAD does not match delivered HEAD"), so refusing it costs nothing. The one case it does change is a child whose unsigned result claims the delivered head while its signed envelope names an older one: dry_run lets that claim complete the row, enforce stops it, which is the point | its own class and counter, typed evidence, re-review (section 2) |
| `comment_to_approve` / `comment_to_request_changes` | 24 (more once stale no longer hides them) | artefact of a word mapping, not fraud (section 4) | `HIVE_ENGINE_GATE_COMMENT_POLICY` |
| `family` (reviewer family is the author's, or unknown) | 2 | legitimate: this is the rule the gate exists to enforce (the reviewer's family is the author's, or cannot be resolved) | stays refused |
| `no_envelope`, source a seat | about a quarter of recent reviews | coverage gap, not a bad review: the STUDIO seat daemon (agy, Freebuff, Claude seats) runs no engine | submitter signing (section 3) |
| `no_envelope`, lane `loop` (any host, signing hosts included) | about a fifth of recent reviews | coverage gap: the review ran inside the authoring loop (`loop_result` in the result, no `review_direct`), a path the engine does not wrap. argos, cerberus, minos, tydeus and the pool hosts have no engine on at all | needs a worker change (section 3) |
| `no_envelope`, lane `direct` on a signing host | 8 of 31 ultra direct reviews in the sample | legitimate refusal of a real fault, and fixable: all 8 came from ONE worker process on ultra (claimant id ending `...59a0f5dc27f7`) whose result has no `engine_shadow` / `engine_outcome` key, i.e. that process runs without `HIVE_REVIEW_ENGINE`. Every other ultra worker signs | restart or fix that one worker's env (orchestrator) |
| `bad_signature`, `key_unknown`, `bad_shape` | not seen in the tally | legitimate | stays refused |

Sample used for the lane split (structure only, no keys): the 245 done review children with a parent among the newest 1000 jobs on
the bus (about the last 10 hours, `/v1/jobs?since=`). It is a different window from the cumulative tally: seats were 67 of 245 reviews
there, so "enforce everything" projects to 62.9 % in that window versus 47.8 % cumulative.

## 2. Stale head (the 148)

A review whose **correctly signed** envelope names another head than the one the row is judged at is stale. It is neither a
verdict for the new head nor a fraud signal.

* `bus_gate.check` now verifies the signature first and compares heads second. A head difference on a good signature is
  `class: stale_head`, `stale: true`, reason text unchanged (`envelope head_sha does not match the delivered head`). A bad
  signature on a mismatched head stays `bad_signature` (a forged envelope never reads as merely stale). An empty, abbreviated
  or non-hex head is `head_invalid`, not stale.
* Counters: `stale` is its own counter. `invalid` no longer includes it; `seen = valid + invalid + stale + unsigned`.
  `by_class` carries the same split and `by_source` the per-source one.
* Under `enforce` the screen still returns None (it cannot count as a verdict for the new head), but the reconcile now writes
  **typed evidence** instead of "review result has no usable verdict":
  `{verdict: null, reason: "stale review: its signed head ...", stale_head: true, reviewed_head: <old>, delivered_head: <new>}`.
  `reviewed_head` is what `stale_review_reason` reads as "evidence is for an older head", so the row is owed a re-review of the
  judged head through the existing path (no new mechanism).
* It does not poison the row: if the parent's current evidence already covers the judged head, the late stale review is logged
  and ignored and the parent is left untouched. A request_changes of another head is still a valid, non-head-bound verdict
  (unchanged).
* A stale review from a source outside the enforce list is `stale_source_exempt` (tally only).
* Not built (and not needed for this): the `head_matches` seam that would accept a verdict-only descendant of the reviewed head.

## 3. Unsigned by source

### 3.1 Per-source enforcement (built)

`HIVE_ENGINE_GATE_ENFORCE_SOURCES` (bus env, default empty = every source, i.e. the old behaviour). Comma-separated tokens
`[kind:]host[/lane]`; each part is a literal or `*`:

* `zeroclaw:achilles/direct`: worker host achilles, direct-review lane only
* `hydra`: any kind on host hydra, any lane
* `*:*/seat`: every seat review; `*/direct`: every direct review; `(unknown)`: reviews with no claimant URN
* `*` anywhere alone means everything.

The source comes from the review child's **claimant URN** (`urn:agent:<kind>:<host>:<id>`, assigned by the bus at claim time, not
reported by the worker). The lane (`direct`, `loop`, `seat`, `other`) is read from the child result shape and is worker-reported, so since the REVISE a
`/direct` pattern covers the claimant host whatever lane it reports (section 0.2); the lane is still a classification for the
other patterns, not a security boundary (a host that holds a signing key is trusted anyway: this gate catches mistakes and
shortcuts, not a compromised worker).

Behaviour under `HIVE_ENGINE_GATE=enforce`:

| source | unsigned | signed but refused |
| --- | --- | --- |
| in the list | refused (returns None), fail closed | refused |
| not in the list | tally only, `exempt: unsigned_source_exempt` | tally only, `invalid_source_exempt` (`stale_source_exempt` for a stale head) |

Fail-closed rules: a listed source is never exempted by anything but being valid; a malformed list (bad token, partial wildcard
such as `ach*`) enforces **everything** and records `scope_error` on the check, so a typo cannot silently exempt a source; a claimant
that is not a URN is the source `(unknown):(unknown)` and is exempt under a list unless the list names `(unknown)` or `*`.
Weakness to know: a typo that is a *valid* token (`achiles`) enforces nothing for the real host. `gate-report` prints
"WARNING sources matching nothing observed" for any token that matches no source it has seen; check it before flipping.

`HIVE_ENGINE_GATE_ENFORCE_CLASSES` (default empty = all) narrows enforcement to named refusal classes (`stale_head`,
`no_envelope`, ...). Anything else is tally-only with `exempt: class_not_enforced`. An unknown class name enforces everything.
It exists so stage 1 can enforce the stale class alone.

### 3.2 Signing for seat and API-route reviews (built as a seam; the seat daemon and key provisioning remain)

`hive/engine/bus_sign.py` signs the review a non-engine submitter ran, in the same `hive-review/v1` envelope the bus verifies,
with a per-source key under the existing `HIVE_ENGINE_KEYS_DIR/<source>.key` layout (the envelope's `host` is the source name,
for example `seat-agy`). The bus needs no new verifier: head binding, family, verdict agreement and version checks all apply.

What is built: `sign_review(...)`, `ensure_source_key`, `load_source_key`, `python3 -m hive.engine sign-review ...`, tests
(signed seat review verified under enforce, forged and stale variants refused).

What remains (not in this repository, so not done here):

1. The STUDIO seat daemon (`seatreview.py`) calls `bus_sign.sign_review(...)` with the head the seat reviewed and the verdict and
   model it reports, and attaches the result as `result["review_envelope"]` when it PATCHes the child done. One key per seat
   source (agy, freebuff, claude seat), generated on STUDIO with `python3 -m hive.engine keygen --path <dir>/seat-agy.key`.
2. The orchestrator copies each public-by-key file into the bus host's `HIVE_ENGINE_KEYS_DIR` (0600, bus user) with the same step
   used for host keys. The key never goes in a log, commit or job result.
3. API routes (Muse, Gemini, DeepSeek) completed by a script or by the bus itself: the submitter must hold a source key and
   call the same function. **The bus must not sign on a submitter's behalf**: a signature over unverified input makes the gate
   verify its own output.
4. The `loop` lane (reviews run inside the authoring loop; argos, cerberus, minos, tydeus, pool hosts, and the stray loop reviews
   on achilles/typhon/ultra): the worker must either route those through the engine or sign the loop's result with its host key.
   That change is in the worker, which is not in this checkout. Until then the lane stays outside the enforce list (stage 4 needs it).

Honest limit of 3.2: a seat's envelope proves "the holder of the seat key reported this verdict for this head and job, unaltered".
It does not prove the seat reviewed the diff (an engine host's envelope binds a diff hash the engine computed itself).

## 4. Verdict disagreements (the 24)

Why they exist: the phase-1 reviewer record keeps zoder's raw per-reviewer verdict, which can be `comment` ("non-blocking
findings"). The engine normalises it deterministically (`hive.engine.verdict.normalize`): `comment` becomes `request_changes` when any
finding is `critical` or `high`, else `approve`. The signed envelope carries the engine's word; the result's `reviewer.verdict`
carries `comment`; the bus compares the two and calls them different. In a sample of 36 signed reviews with a reported `comment`:
31 were engine `approve`, 5 engine `request_changes`. Today's reconcile treats a bare `comment` as "did not approve", so the
engine word is the more informative one.

Engine is authoritative for this one pair, with a safe transition. `HIVE_ENGINE_GATE_COMMENT_POLICY`:

| value | gate | reconcile reads |
| --- | --- | --- |
| `refuse` (default, today) | the pair is refused (`comment_to_approve` / `comment_to_request_changes`) | n/a |
| `accept` | the review is valid, class kept for the report | the reported `comment` unchanged (behaviour as today) |
| `engine` | valid, **only while `HIVE_CP_COMMENT_AS_APPROVE` is on** (else it acts as `refuse`, section 0.6) | the verdict word replaced by the engine's (`approve` completes a row exactly as an approve does), `reported_verdict: comment` kept beside it |

Only `comment` is mapped. A real contradiction (the unsigned child says `approve` over a signed `request_changes`) is always
refused (`verdict_disagreement`), under every policy. `engine` only rewrites under `enforce`, only for enforced sources and classes,
and only in the verdict the reconcile reads (the child's own result is untouched). Moving from `accept` to `engine` makes
`comment`+approve reviews complete rows: that changes row outcomes, so it is the operator's call (section 6, decision 1).

## 5. Measuring before flipping

```
python3 -m hive.engine gate-report [--hours 24] [--comment-policy accept] [--threshold 2.0] [--json]
                                   [--stats <engine-gate.json>] [--decisions <log>] [--jobs-json <listing>]
                                   [--scope 'name=<sources>[;classes=<classes>]']
```

Reads the decision log (windowed, one row per child), else the tally's `by_source`, else the old tally's `by_reason`, or a
`/v1/jobs` listing. Prints, per stage and per custom scope: reviews in scope, refused, stale (behaviour-neutral), **excess**
(refused minus stale: the refusals that cost throughput), the percentages, the unmatched-token warning and the gate verdict. The
log and the tally live beside each other (`HIVE_ENGINE_GATE_STATS`; production
`/srv/agent-bus/state/engine-gate.json` and `engine-gate-decisions.jsonl`, readable by the bus user and root).

Projection from today's data (comment policy `accept`; sample numbers are the structural replay of the 245-review window, so
signature and stale rejections are not in them; the tally supplies those):

| scope | in scope | refused | excess | note |
| --- | --- | --- | --- | --- |
| enforce everything today (no staging, policy `refuse`) | 1217 (tally) | 582 | 582 (47.8 %); stale is 148 of it | the situation to avoid; 62.9 % structurally in the last 10 h |
| stage 1: `ENFORCE_CLASSES=stale_head` | all | 148 (12.2 % of the tally) | 0 | every refusal is behaviour-neutral |
| stage 2: signing hosts (the `/direct` pattern covers the whole host since the REVISE) | 135 of 245 plus the signing hosts' loop-lane reviews | 8 plus the unsigned loop-lane reviews of those hosts | 8 = 5.9 % in scope before; **the loop-lane reviews are new excess** (achilles: 8 in the structural replay, `gate-report` has the live figure) | the 8 are the one ultra worker; 0 once it is fixed; plus the family refusals (about 0.25 % of signed); the loop-lane excess goes away only when the loop lane signs (section 3.2 item 4) |
| stage 3: stage 2 + seats | 202 of 245 | 75 | 75 = 37.1 % | the 67 unsigned seat reviews; falls to the stage 2 level once the seats sign |
| stage 4: everything | 245 | 118 | 118 = 48.2 % | the seats, plus the loop lane (43 reviews) and the stray ultra worker |

## 6. The staged plan

The bus unit's environment is where `HIVE_ENGINE_GATE=dry_run` is set today. Every change below is an environment change plus a
restart (announce it on the hive coordination topic first). Nothing in the rollout needs a code deploy after this branch
lands. **Who flips: the orchestrator**, after checking the gate with `gate-report`; the operator decides the open items at the end.

**Order, every stage and for the first flip.** The bus, the control plane and the doctor are three units with three environments, and
the readers drop what the bus has not screened, so the order matters:

1. **Bus first.** Set `HIVE_ENGINE_GATE=enforce`, the stage's `HIVE_ENGINE_GATE_ENFORCE_CLASSES` / `_SOURCES` / `_COMMENT_POLICY`, and
   `HIVE_ENGINE_GATE_ENFORCED_SINCE=<ISO time with Z>` taken AFTER the bus restart completes (never in the future, never a
   millisecond epoch: both read as 0). Restart the bus. **Confirm** a done review child written after the restart carries a
   `review_envelope_check` with `mode: enforce`, and that no check says `cutover_unset`.
2. **Then the control plane and the doctor**, with the same `HIVE_ENGINE_GATE`, `..._ENFORCE_CLASSES` and `..._ENFORCED_SINCE`
   (`HIVE_ENGINE_GATE_RECORDED` unset), and the same `HIVE_CP_COMMENT_AS_APPROVE` as the bus. Restart them.
3. **Never the control plane or the doctor before the bus**: a reader that enforces over a bus that does not screen drops every
   child that ends after the cutover.

**Rollback is the same list in reverse:** control plane and doctor first (`HIVE_ENGINE_GATE=off`, or `HIVE_ENGINE_GATE_RECORDED=ignore`,
restart), THEN the bus (`dry_run` / `off`, restart). Moving the bus alone leaves a reader that still enforces and still has a cutover,
and every merge stalls on children nothing screens any more.

| stage | env on the bus | effect | advance when (over 24 h, from `gate-report --hours 24`) |
| --- | --- | --- | --- |
| 0 (now) | `HIVE_ENGINE_GATE=dry_run` | tally and decision log only | this branch deployed; the decision log fills; `gate-report` runs; the stray ultra worker is fixed |
| 1 stale typed | `HIVE_ENGINE_GATE=enforce` `HIVE_ENGINE_GATE_ENFORCE_CLASSES=stale_head` `HIVE_ENGINE_GATE_ENFORCED_SINCE=<ISO with Z, after the bus restart>` on the bus first, then the control plane and the doctor with the same three values (section 6 order; with `stale_head` alone the readers' fail-closed read is off, 0.9) | stale signed reviews become typed evidence that owes a re-review; every other class stays tally-only (`class_not_enforced`) | `stage1_stale_typed`: >= 20 reviews in scope and excess < 2 % (it is 0 by construction); check on a few rows that the re-review is dispatched (the per-row review cap, `MAX_REVIEWS_PER_ROW`, still bounds a row whose branch keeps moving) |
| 2 signing hosts (needs section 0 deployed; **cannot advance while the achilles loop lane is unsigned**: the `/direct` pattern covers the claimant host, so achilles' unsigned loop-lane reviews are enforced, about 17 excess of 141 = 12 % in the replay against the 2 % rule, until that lane signs or the host is left out of the list) | `HIVE_ENGINE_GATE=enforce` `HIVE_ENGINE_GATE_ENFORCE_SOURCES=zeroclaw:achilles/direct,zeroclaw:typhon/direct,zeroclaw:hydra/direct,zeroclaw:ultra/direct` `HIVE_ENGINE_GATE_COMMENT_POLICY=accept` | the four signing hosts' direct reviews are enforced and fail closed; all other sources tally-only (`unsigned_source_exempt`) | `stage2_signing_hosts`: excess < 2 % for 24 h, with 20 or more reviews, and each listed host individually clean in the per-source table |
| 3 seats and API routes | stage 2 value plus `,*:*/seat` (and each API source once it signs) | seat reviews enforced | seats sign (section 3.2 items 1-3); `stage3_plus_seats` excess < 2 % for 24 h |
| 4 all | `HIVE_ENGINE_GATE=enforce`, `HIVE_ENGINE_GATE_COMMENT_POLICY=accept`, no ENFORCE_SOURCES / ENFORCE_CLASSES | the contract of the design doc, phase 3 | the loop lane and the non-engine hosts sign or are retired (section 3.2 item 4); `stage4_all` excess < 2 % for 24 h |

Between stages: take a MNEMOS note of the `gate-report` output before and after, and keep the previous environment text for rollback.

**Rollback** (any stage, minutes): in the reverse order of the flip, readers first: `HIVE_ENGINE_GATE=off` (or `HIVE_ENGINE_GATE_RECORDED=ignore`)
on the control plane and the doctor, restart them; then `dry_run` / `off` on the bus (or narrower ENFORCE variables), restart it. **Turning
only the bus down is not a rollback** (see the order above). Nothing is migrated. Rows that got typed stale evidence are owed a re-review
anyway; rows completed under `engine` comment policy keep their evidence (`reported_verdict` shows what was reported). Refused reviews
are not lost, only not counted; the child results are untouched.

### Decisions that need the operator

1. **Comment policy** (`accept` vs `engine`). `accept` keeps today's outcomes; `engine` lets `comment`+approve reviews (about 28 % of
   the signed reviews in the 245-review sample: 36 of 127) complete rows. Recommendation: stage 2 with `accept`; move to `engine` as its own
   change once the sample of affected rows has been looked at.
2. **Loop lane**: route those reviews through the engine, sign them in the worker, or retire the lane. Stage 4 cannot happen
   without one of the three (about a fifth of recent reviews).
3. **Seat and API signing keys**: approval to provision per-seat keys on STUDIO and copy them to the bus host's keys directory.

### What this branch does not do

* It does not change any production environment, deploy, or restart anything.
* It does not sign for seats or API routes (the seat daemon and the key distribution are outside this repository).
* It does not screen a child that never reaches a done-PATCH (a consumed `report_consumed` child), and it does not give the
  control plane's `pick_route` a "signs" property (section 0.5 item 3 and section 0.1 limits).
* The tally file is now locked (section 0.7); the decision log (`O_APPEND` JSONL, one rotation) remains the figure to gate on.
