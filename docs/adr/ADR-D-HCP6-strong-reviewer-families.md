# ADR-D-HCP6: Strong reviewer families

**Date:** 2026-11-07  **Status:** Proposed  **Owner:** operator  **Decision id:** D-HCP6

---

## 1. Decision needed

We must name once, in one table, which model families count as a "strong
reviewer" — the kind whose single approval can send a change to merge.

Today three lists disagree and the sentence "strong families are deepseek,
openai, meta, opus; Anthropic never reviews" contradicts itself, so the same
approval can be strong in one loop and weak in another.

If we do nothing, review outcomes will keep depending on which code path
looked at them, and a merge gate will be quietly weaker than the operator
was told.

---

## 2. Context (verified evidence)

Each claim below was checked against the source at HEAD `8a39485c`.

**Families are already well defined in one place.** The family table is
`hive/core/model-families.json` (`deepseek`, `meta`, `openai`, `nvidia`,
`anthropic`, `xiaomi`, ...). `docs/REVIEW_QUEUE.md` says it is "the **one**
source of truth" for families.

**How many reviewers it takes to say yes differs by code path.**

| Code path | Where | Who counts as strong | Verified at |
| --- | --- | --- | --- |
| Hive control-plane reviewer loop | `hive/cp/reviewer.py` | `deepseek`, `openai`, `meta` | `STRONG_FAMILIES`, line 71 |
| Doctor (fleet fix loop) | `hive/workers/doctor_remediation.py` | `deepseek`, `meta`, `openai`, `opus` (model, not family) | `STRONG_REVIEW_FAMILIES`, line 2473; `QUORUM_DECIDES_FAMILIES`, line 2484 |
| Merge-pass quorum (fleet-ops) | mirrored in `hive/workers/doctor_closure.py` | `minimax`, `deepseek`, `meta`, `openai-codex`, `nvidia-nemotron-ultra`, `glm`, `anthropic`, `xai` | `_QUORUM_STRONG_FAMILIES`, line 561 |
| The backlog sentence this ADR answers | `docs/control-plane/RISKS.md` | "deepseek, openai, meta, opus; Anthropic never reviews" (opus is a model, not a family) | line 28 |

`opus` really is in the doctor's constant — `STRONG_REVIEW_FAMILIES =
("deepseek", "meta", "openai", "opus")` — but a tuple entry is not
automatically a family: `opus` is matched by a model-id regex (`_OPUS_RE`) at
line 2489 before the family table is consulted. Opus therefore counts as strong
in the doctor and merge-pass lists and *not* in the Hive control-plane list,
where `STRONG_FAMILIES` names only families.

So the same Anthropic/Opus approval is strong in the doctor and merge-pass
lists and *not strong* in the Hive control-plane list; MiniMax and Nemotron
Ultra are strong in the merge-pass and the doctor (only through
`QUORUM_DECIDES_FAMILIES`) but absent from the control-plane list.

**"Anthropic never reviews" is true in one place and false in another.** The
control-plane loop genuinely never picks Anthropic: `hive/review_queue.py`
line 99 puts `anthropic` in `FORBIDDEN_FAMILIES`, and `hive/cp/reviewer.py`
(comment above `STRONG_FAMILIES`, line 70, and `blocked_families()` around
line 384) removes that family before any pick. Yet the doctor's
`STRONG_REVIEW_FAMILIES` and the merge pass both list `anthropic` as strong,
so an Anthropic approval *is* the strong approval when either of those
decides. The two statements cannot both be the fleet rule; one is a
control-plane *pick* guard, the other a merge-pass *strength* allowance. In
short: in the control plane the `FORBIDDEN_FAMILIES` ban is a pick guard, not
a strength judgement.

**"Opus" is not a family.** `hive/workers/doctor_remediation.py` lines
2462–2466 say so directly: Opus answers `model:claude-opus-...` (or
`anthropic`), and is matched by a special-case regex `_OPUS_RE` "and ONLY
here, so the strong list stays the operator list". Writing "opus" in a strong
list therefore names a model, not a family, which is why the lists can never
agree by family name alone.

**MiMo is already excluded everywhere, consistently, and needs no change.** `mimo*` is family
`xiaomi` in `hive/core/model-families.json`; `NEVER_REVIEW_FAMILIES` in
`hive/review_queue.py` line 102; `_reviewable()` rejects `mimo*` twice
(`hive/review_queue.py` lines 811–814); `docs/REVIEW_QUEUE.md` line 112.
No change is needed here; the ADR records it so the rule is written down.

**The confined Codex worker is an `openai` route but a different animal from
a local `gpt-oss`.** `hive/core/reviewer-roster.json` marks the
`codex-worker` route `location: "worker"`, `flags.operator_only: true`,
`concurrency: 0` and a model ladder `gpt-6-luna / gpt-6.1-terra / gpt-6.2-sol`.
`hive/review_queue.py` line 77 names it `CODEX_ROUTE_ID = "codex-worker"`;
`codex_job_allowed()` (line 624) admits only ladder models plus the
operator-authorization model `gpt-6.2-astra`. The doctor treats the route as
strong only through that ladder check
(`hive/workers/doctor_remediation.py` lines 2653–2656); a local
`gpt-oss-20b` on CERBERUS is `openai` and never strong (lines 2664–2667).

**Muse is now contributor-only for every repo, which changes the *price* but
not the *family*.** Commit `ddd53509` (2026-11-07) makes every Muse route dial
`muse-spark-1.3-contributor` (`hive/workers/doctor_models.py` lines 115–122).
`docs/DOCTOR_MODELS.md` line 77 still says Muse contributor "never enters the
doctor's chain" — that sentence is **stale** and contradicts `ddd53509`.

### What in the backlog text I could NOT verify

1. **"strong reviewer families are … opus"** — `opus` is a model id, not a
   family in `hive/core/model-families.json`; it is treated specially in
   `hive/workers/doctor_remediation.py`. I could not find any file that
   defines "strong *families*" as including a family literally named `opus`.
2. **"Anthropic never reviews"** — I could not find a merge-pass rule that
   excludes Anthropic; `hive/workers/doctor_closure.py` and the mirrored
   `tests/fixtures/merge_pass_contract/merge_pass/quorum.py` both list
   `anthropic` as strong. I *could* verify the ban only in the Hive
   control-plane path (`FORBIDDEN_FAMILIES`).
3. **"Muse (meta) … nemotron-ultra"** — I could not find a single document
   that says the strong set is *exactly* deepseek + Muse + Nemotron Ultra.
   That combination is nowhere in the tree; the closest thing is the
   merge-pass list (which also includes minimax, glm, xai, anthropic,
   openai-codex) plus the doctor list.
4. **The backlog file itself** — `refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md`
   is not in this repository. I could only read the summary quoted in the
   task and locate the line in `docs/control-plane/RISKS.md`.

---

## 3. Options

### Option A — One table, mirroring the merge-pass quorum (recommended)

Adopt the merge-pass `STRONG_FAMILIES` as the single fleet rule, with the
per-model special cases (`opus` → `anthropic`, local `gpt-oss` → not strong,
Codex ladder → strong) written in prose next to it. The control-plane loop
keeps its additional `FORBIDDEN_FAMILIES` guard (Anthropic still never picked
by the Hive loop) — that guard is a pick guard, not a strength judgement.

- **Benefit:** the loop that decides merges and the loop that decides review
  outcomes agree; the doctor already reads the merge-pass list for the
  families it adds, so no already-strong approval gets weaker.
- **Cost:** a doc change and one shared constant later; no production change
  today.
- **Risk:** MiniMax, GLM and xAI become strong in the control-plane loop too,
  which slightly lowers the "one strong approval greens it" bar.
- **Reversibility:** high — it is one list.

### Option B — One table, mirroring the doctor list

Strong = deepseek, meta, openai (Codex ladder only), opus/anthropic, plus
the quorum-decided families. Essentially today's doctor rule, promoted.

- **Benefit:** matches what the doctor already enforces; the smallest
  behavioural delta.
- **Cost:** the control-plane loop gains MiniMax/Nemotron/GLM/xAI strength
  anyway (through the quorum-decided families), so the delta is near-identical
  to Option A with a more complicated explanation.
- **Risk:** two places already implement "quorum decides"; promoting it makes
  a *third* reader depend on an external table the repo does not own.
- **Reversibility:** high.

### Option C — Two named tiers

Strong (greens alone) = deepseek, meta, openai-codex. Everything else,
including Anthropic/Opus and MiniMax, must pair with a different family.

- **Benefit:** the highest bar; matches today's control-plane list and the
  "Anthropic never reviews" sentence literally.
- **Cost:** many doctor approvals today counted as strong become weak,
  meaning more second reviews and more time per row.
- **Risk:** the merge pass (fleet-ops) would count an approval the repo calls
  weak — the same disagreement, in the other direction.
- **Reversibility:** high.

### Option D — Do nothing and let each loop keep its list

- **Benefit:** zero work now.
- **Cost:** the disagreement stays, and any future audit finding re-opens it.
- **Risk:** a merge is gated by a list the operator cannot name.
- **Reversibility:** trivially — it is the current state.

---

## 4. Recommendation

**Choose Option A.** The merge-pass quorum is the list that actually gates a
merge, so aligning on it removes the only disagreement that can change an
outcome; the doctor already defers to it for the families it adds, so nothing
currently counted as strong becomes weak; and the write-up pins the three
real exceptions (`opus` is a model, local `gpt-oss` is not strong, the Codex
ladder is strong only when the route allows it) in the sentence the operator
already reads.

**Strongest argument against:** Option A makes MiniMax, GLM and xAI strong
in the Hive control-plane loop, so a row can go green on one of them without
the second independent approval that Option C would demand.

---

## 5. Implementation plan

Ordered; each step is independently reversible and none changes a merge
decision on its own.

1. **Write the rule down** (this ADR). Unblocks D-HCP6 itself.
2. **Name the backlog items** it unblocks. The referenced backlog file
   (`refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md`) is absent
   from this repository; by name, the items this ADR settles are: the
   strong-reviewer-family definition, the "Anthropic never reviews" sentence
   in `docs/control-plane/RISKS.md`, and whatever backlog item asked the
   doctor and the control plane to share a quorum.
3. **Fix the two contradictory documents, as a separate doc-only commit:**
   - `docs/REVIEW_QUEUE.md` — add the strong-family rule and say plainly that
     `FORBIDDEN_FAMILIES` is a *pick* guard, not a strength judgement;
   - `docs/DOCTOR_MODELS.md` line 77 — replace the stale "contributor never
     enters the doctor's chain" sentence with the `ddd53509` rule.
   Do not change `docs/control-plane/RISKS.md` in this ADR; it is a record of
   what was assumed, and rewriting it would hide the contradiction.
4. **Code (a follow-up, not this ADR):** move `STRONG_FAMILIES` in
   `hive/cp/reviewer.py` and `_QUORUM_STRONG_FAMILIES` in
   `hive/workers/doctor_closure.py` behind one shared constant, keeping the
   per-model exceptions in `is_strong_reviewer()` where they already live.

**Tests.** Documentation-only here; no behavioural test is added. The doc
pins that apply are `test_audit_doc_links_20261029.py` (no broken path or
undeclared env name) and `test_doc_links_no_missing_paths_20261106.py`. The
existing behavioural pins `tests/cp/test_reviewer.py:181`
(`{"deepseek","openai","meta"} <= STRONG_FAMILIES`) and
`test_doctor_throughput_20261102.py:194` already assert the current lists and
are unchanged by this ADR.

**Rollout.** Docs only; no deployment. The operator reads this ADR and either
accepts it (status Proposed → Accepted) or picks Option C.

**Rollback.** Revert the commit; nothing in production reads an ADR.

---

## 6. Open questions for the operator

1. Do you want **two tiers** (Option C: only deepseek/meta/openai-codex green
   alone) or the merge-pass list (Option A)? The ADR recommends A.
2. Is **Opus (Anthropic) allowed to be a strong reviewer** in the merge pass?
   The control plane bans the family outright; the merge pass lists it as
   strong. Which is the rule?
3. Should the **Hive control-plane loop keep banning Anthropic** even after
   adopting the merge-pass list? The recommendation is yes — the ban is
   about *picking*, not *strength* — but this is an operator call.
4. Is a **local `gpt-oss-20b` review** ever strong? Today it is not
   (`hive/workers/doctor_remediation.py` lines 2664–2667). Confirm.
5. Should **Muse contributor** count as strong for a repo that is not on the
   old five-repo contributor list? `ddd53509` says it is now the only Muse
   tier; `docs/DOCTOR_MODELS.md` has not caught up.

---

## 7. Status

**Proposed**, awaiting the operator's answer to the five open questions.
