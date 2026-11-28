## Deliverable 5 — Risks and what could not be verified

The sandbox had the repo only: no fleet, forge, production database or private merge-pass program. Seven items need checking before phase 1 and phase 2 are trusted.

| Could not verify | Why it matters | Check before relying on it |
|---|---|---|
| Checkout lags production: no `/v1/hive/triage` or 28-state classifier, no S1..S20 harness, 20 `HIVE_DOCTOR_*` knobs (+46 `DOCTOR_*`) not 138, no merge-pass.toml, no stale_base / fix_exhausted / burned / quorum markers | the 28 triage classes in the prototype are reconstructed from the brief and nearest code equivalents | diff production's triage enum against `disposition.Triage`; map 1:1 |
| `deploy/hive_worker.py` imports modules absent from the repo (`push_policy`, `codex_delivery`, `llm_roles`, `review_evidence`, `provenance`, `hive_budget`) | push-URL policy unreadable; design assumes workers keep pushing to ARGONAS and the train mirrors | read `push_policy` in the private tree; confirm no worker pushes to GitLab |
| worker heartbeat sends no arch/GPU/disk | phase 4 relies on system-watcher specs joined by host name | confirm every worker host runs a watcher and `AGENT_HOST` equals its hostname |
| private merge-pass program unreadable | lane semantics taken from the brief | export merge-pass.toml and one day of logs before phase 2 |
| GitLab permissions, protected branches, MR requirement | API merge may need a bot account or MR flow | check per repo; kernel/image likely want MRs even with apply=false |
| simulator calibration | durations are assumptions; legacy model gives 1.2 merges/h vs measured ~2/h and 9/day | replay one real day through `run_legacy`, tune `Params` before quoting targets |
| fixture-ERROR noise policy | retry-once could double suite cost if noise is common | count ERROR vs FAIL in last week's logs |

| Design risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| auto-retarget rebases a kernel branch onto the wrong target | medium | high | retarget AUTO, merge APPROVAL unless the lane has apply=true (kernel/image included since 2026-11-07); decision records both shas |
| accepting ≤medium findings at the cap lets defects through | medium | medium | follow-up issue auto-filed; weekly merged-at-cap report; risk=high repos accept low only |
| batching hides the culprit | low | medium | bisect on failure; batch 4 keeps it at ≤2 extra runs |
| base-suite cache serves a stale baseline | low | medium | key includes target sha; 24 h expiry; all-flaky introduced set triggers fresh baseline |
| closing an empty delivery that had unpushed work | low | high | close requires remote_sha == base_sha and clean worktree; otherwise review, never close |
| fairness starves a repo with long jobs | low | low | deficit charged by runtime; priority pre-emption at +3 |
| quarantine removes a GPU host for a route fault | medium | medium | route failures are host_fault=False; route saturation tracked in `routes` |
| mirror push fails, drift returns | medium | low | divergence alert at >0 for 1 h; retries AUTO, never force |
| two loops act on one row | low | medium | `owner_loop` is the lock; disposition acts only past timeout and records the override |
| a deleted knob was load-bearing | medium | low | each deletion listed per phase; `decisions` shows the firing rule within a day |

Assumptions: fleet-ops stays ARGONAS-only; strong reviewer families are deepseek, openai, meta, opus; Anthropic never reviews; severity scale critical/blocker/high/medium/low with only the top three blocking; a repo-owner field is added to `merge_lanes`.
