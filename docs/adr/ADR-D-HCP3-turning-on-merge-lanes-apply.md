# ADR-D-HCP3: Turning on `merge_lanes.apply`

**Status:** Proposed
**Date:** 2026-11-07
**Decision owner:** operator (Jason Perlow)
**Scope:** documentation only; this record changes no code

---

## 1. Decision needed

The control plane can move a lane's target branch by itself only when that
repository's row in the `merge_lanes` table has `apply = 1`; the loader
defaults every lane to `0`, so a merge-ready row is decided and then refused
(`lane_not_applied`). The decision: set `apply = 1` for the `graeae-hive` lane
only, leaving kernel and image approval-only. We need it now because reviewed,
approved, green branches otherwise wait for a human push — and if we do
nothing, nothing gets worse and nothing merges itself either.

---

## 2. Context (verified evidence)

Every claim below was checked against this repository's source at
`hv/adr-d-hcp3-20261107` (base `deploy/integrate-20261017`, `8a39485c`). Where
a statement comes from the backlog text or a design document and not from the
code, it says so.

### 2.1 What `apply` actually gates

* The column exists in the table: `hive/cp/merge_lanes.py:61-75` (`apply
  INTEGER` on `merge_lanes`).
* A lane loaded from the merge-pass table defaults to `apply = False`
  (`hive/cp/merge_lanes.py:171`) and kernel/image classes are forced to
  `False` whatever the table says (`hive/cp/merge_lanes.py:58`,
  `hive/cp/merge_lanes.py:186-187`).
* The executor refuses any merge whose decision does not carry `apply: true`:
  `hive/cp/live_mergetrain.py:547-549` (`Refused("lane_not_applied")`).
* With `apply = false` the decider forces `needs_approval` for a merge
  (`hive/cp/merge_lanes.py:427-434`) and for a merge after retarget
  (`hive/cp/merge_lanes.py:506-510`).
* The only git write is one compare-and-swap on the bare repository,
  `git update-ref <target> <head> <expected_old>`, never forced:
  `hive/cp/live_mergetrain.py:308-310`, `hive/cp/live_mergetrain.py:593-598`.

### 2.2 The other gates still stand with `apply` on

The executor checks these in order (`hive/cp/live_mergetrain.py:534-607`):

1. lane B exclusion — `:543-546`, against the hard-wired defaults
   `riskyeats`, `etlantis`, `calliope` (`hive/cp/bus_client.py:46-49`);
2. `apply` — `:548`; 3. a recorded approver — `:550`;
4. a non-author structured approve — `:552`;
5. base-suite cache fresh and green for the delivered head, unknown = refusal
   — `hive/cp/live_mergetrain.py:487-493`, `:235-275`;
6. the secret scan over every incoming commit — `:494-496`, `:277-306`;
7. a real fast-forward (`merge-base --is-ancestor`) — `:565`.

**Important, and not visible in the backlog text:** gate 3 is met
*automatically* on an applied lane. When the tier is `automatic`, the review
approved, `apply` true and `HIVE_CP_AUTO_APPROVE` not 0, the decider writes
`approved_by = "policy:non-author-approve"` (`hive/cp/runner.py:1913-1925`,
constant `:115`). So `apply = 1` on a green, approved, fast-forward branch
means an unattended merge, not a human click. The click
(`POST /v1/admin/cp/approve`, `hive/cp/approvals.py:47-67`,
`hive/bus/routers/cp_approve.py:25-42`) still matters for the
`needs_approval` decisions `apply = false` produces today — this is the
strongest argument against the recommendation (§4).

### 2.3 Two other switches a merge needs, both independent of `apply`

* **The loop must be `live`.** A `merge_train` mode other than `live`, or no
  `HIVE_CP_ACTOR_URN`, means no bus client is built and the tick runs as a dry
  run (`hive/cp/runner.py:3313-3317`, `hive/cp/live_executor.py:133-139`).
  The default `loop_control` mode for a loop with no row is `off`
  (`docs/API_REFERENCE.md`, `GET /v1/cp/loops`).
* **The action must be allow-listed per loop.** `merge` is only executed when
  it is named in `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN`; a loop with no list of
  its own allows nothing (`hive/cp/bus_client.py:119-150`,
  `hive/cp/live_executor.py:181-183`). The un-suffixed
  `HIVE_CP_LIVE_ACTIONS` is the disposition loop's list and nobody else's.
* **The loop's hourly budget must be above zero.** A budget of 0 is "nothing
  may run" (`hive/cp/live_executor.py:200-202`).
* Raising a stored `apply = 0` to `1` from the merge-pass table is refused on
  purpose (`hive/cp/merge_lanes.py:320-322`, `apply_flip_refused`); a direct
  SQL update of the row is not.

The third and fourth points are a **second inertness** the backlog sentence
does not mention: even with `apply = 1`, if the loop is not `live`, the actor
URN is unset, `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` does not name `merge`, or the
budget is 0, the train still does nothing. Anyone who flips only `apply` and
expects merges will be confused; §5 checks each of these before and after.

### 2.4 Which lane and which target

* The lane name is the repository name, the `merge_lanes` key
  (`hive/cp/merge_lanes.py:88-100`), and the decider looks it up by repo
  (`:409`).
* Elsewhere in this tree `graeae-hive` is the repo whose target is
  `deploy/integrate-20261017`
  (`hive/workers/doctor_remediation.py:6161`,
  `hive/cp/merge_train_sim.py:297`). The base of this ADR is the same branch.
* The fixture table in this repository, `tests/cp/fixtures/merge-pass.toml`,
  already shows `[repos.graeae-hive] apply = true` next to `kernel` and
  `installer` (image) at `apply = false`. It is a test fixture whose repo
  paths are placeholders; the **live** table is in a private repo
  (`tests/cp/fixtures/merge-pass.toml:1-2`) and cannot be read from here.

### 2.5 What I could NOT verify

* **The live merge-pass table.** Its path, sections and `apply` values are in
  a private repo, already recorded as unreadable (`docs/control-plane/RISKS.md:7`,
  `:10`). "False everywhere" is verified only for this tree's loader default
  (`hive/cp/merge_lanes.py:171`) and fixture, not for production rows.
* **The live `loop_control` row for `merge_train`**, its `actions_per_hour`,
  and the production environment file `/etc/hive/hive-cp-runner.env`
  (`deploy/hive-cp-runner.service:11`). The tree records neither.
* **The backlog item ids.** The file
  `refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md` does not exist in
  this repository or at this base, so §5 names backlog items by name, not id.
  Similarly I found **no identifier `D-HCP3` anywhere in the tree**; it is
  used here exactly as the task supplies it.
* **Two merge engines.** `hive/cp/merge_train.py` (lane runner with batching,
  bisect and a `Forge.push` in `live` mode, `:1-29`) is not called by the
  tick — only `decide_merge_lanes` is (`hive/cp/runner.py:3251-3258`), and I
  found no service or CLI starting `run_lanes` in this tree. So I cannot say
  whether `HIVE_LOOP_MERGE_TRAIN_MODE` or `merge_lanes.apply` governs
  production merges, and therefore cannot verify the backlog's claim that the
  train is "inert everywhere". This ADR covers the switch the code binds to
  `merge_lanes.apply`: `hive/cp/live_mergetrain.py`.

---

## 3. Options

### Option A — leave `apply = 0` everywhere (do nothing)

* **Benefit:** zero new risk; today's behaviour is exactly today's.
* **Cost:** every merge-ready branch still needs a human push. The queue grows
  with reviewer throughput, and the control plane only ever proposes.
* **Risk:** the existing flow depends on an external merge-pass program that
  is not in this repository (`docs/control-plane/RISKS.md:10`); if that
  program is the thing doing the merges, the "inert train" is only half the
  picture and nothing is actually stuck.
* **Reversibility:** trivially reversible (no change).

### Option B — flip `apply = 1` for the `graeae-hive` lane only (recommended)

* **Benefit:** one lane starts merging on its own, behind every gate in §2.2;
  kernel and image stay approval-only by construction
  (`hive/cp/merge_lanes.py:186-187`).
* **Cost:** an operator hour on the dry-run report and the go/no-go checks in
  §5; one row flips; the merge train becomes something that writes.
* **Risk:** the auto-approver (`hive/cp/runner.py:1913-1925`) means an applied
  lane merges without a human click once the review approves and the suite is
  fresh and green. The residual risk on this path is a *semantic* conflict
  that the merge-commit path (only with `HIVE_CP_MERGE_COMMIT=1`) does not
  test (`hive/cp/live_mergetrain.py:47-53`); the fast-forward path has no such
  gap because the head is the reviewed head.
* **Reversibility:** `apply = 0`, `HIVE_CP_AUTO_APPROVE=0`, `merge` out of
  `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN`, or loop mode `off` — four switches, each
  read every tick.

### Option C — flip `apply = 1` on all normal-class lanes

* **Benefit:** the whole factory merges unattended; biggest throughput gain.
* **Cost:** every repo's review verdict becomes a merge authority at once.
* **Risk:** an unreviewed or mis-approved branch on *any* lane lands on its
  target. Kernel and image are still protected by the loader, but nothing else
  is; there is no way to learn on one lane first.
* **Reversibility:** the same four switches, but the blast radius of a bad
  merge is one target per lane, so rollback is after the fact.

---

## 4. Recommendation

**Option B: flip `apply` to 1 for the `graeae-hive` lane, after D-HCP1,
keeping kernel and image approval-only.**

Reasoning: the lane switch is the finest-grained one that exists, the loader
already hard-protects kernel and image regardless of the table, and the
executor's other gates (approver, review, fresh green suite, secret scan,
fast-forward, lane B) do not depend on `apply` at all, so turning `apply` on
adds *merges*, not *new kinds of merge*. One lane is also the largest blast
radius anyone can reason about in a single afternoon, and every rollback is a
one-row change.

**The strongest argument against it:** on this lane, "apply on" is not "allow
a human to click merge" — it is "remove the human click": the decider writes
the policy approver automatically (`hive/cp/runner.py:1913-1925`), so the
reviewer's verdict plus a cached green suite *becomes* the merge authority.
If the reviewer quorum is weak on a given day, the lane inherits that
weakness with no second pair of eyes; the counter is that the same code path
refuses an unknown suite, a secret hit and a non-fast-forward, and that
`HIVE_CP_AUTO_APPROVE=0` restores the click.

---

## 5. Implementation plan

Dependency, D-HCP1: the approval record and approve endpoint. This ADR
treats it as done — `hive/cp/approvals.py` and
`hive/bus/routers/cp_approve.py` are in the tree.

1. **Baseline (read-only).** `GET /v1/cp/lanes`
   (`hive/bus/routers/cp_lifecycle.py:72-79`) for each lane's `apply` and
   mode; `GET /v1/cp/loops` for `merge_train`'s mode, budget and heartbeat.
2. **Dry-run report on the real rows.** The merge-lanes CLI
   (`hive/cp/merge_lanes.py:639-673`) over the live table and a merge-ready
   snapshot, `dry_run`. Expect every `graeae-hive` row to be `merge`,
   `retarget`, or `ask` with a named human — nothing silently skipped.
3. **Pre-flight.** `HIVE_MERGE_SSH_HOST` is set
   (`hive/cp/live_mergetrain.py:74`, `:159-170`) and the service user can read
   the `graeae-hive` bare repo on ARGONAS; the base-suite cache has a fresh
   row for the target tip; `HIVE_CP_MERGE_COMMIT` is decided (off in week 1: a
   non-fast-forward then waits, not merges).
4. **Turn the lane on.** One hand-written row,
   `UPDATE merge_lanes SET apply = 1 WHERE name = 'graeae-hive'` (the
   merge-pass sync refuses that flip, `hive/cp/merge_lanes.py:320-322`, so
   this is deliberately the operator's write).
5. **Turn the executor on for this loop only.** Put `merge` in
   `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` (`hive/cp/bus_client.py:119-150`) and
   set `PUT /v1/cp/loops/merge_train` to `live` with a small budget (e.g. 5
   per hour) (`docs/API_REFERENCE.md`, `PUT /v1/cp/loops/{loop}`). Do not
   touch `HIVE_CP_AUTO_APPROVE`; leave it at its default.
6. **First hour.** Expect `live_executed` on `merge` decisions and refusals
   only of the known kinds: `suite_unknown`, `suite_red`,
   `secret_gate_not_clean`, `cas_conflict`, `already_merged`,
   `clean_merge_commit_off`. Anything else is stop-and-look.
7. **First day.** The target tip moves only by fast-forward, each move one
   decision row naming the head; no `[refresh]` job for a branch that merges
   cleanly (`hive/cp/live_mergetrain.py:570-581`).

**Tests:** none added (no code changes). These existing tests pin the
behaviour the plan relies on and must stay green:
`tests/cp/test_merge_lanes.py` (loader, apply defaults, sync refusal),
`tests/cp/test_merge_approvals_20261105.py` (approved tier → automatic),
`tests/cp/test_auto_approve_and_suite_cache_20261106.py` (policy approver and
suite freshness), `tests/cp/test_retry_spiral_20261107.py` (refresh path),
`tests/cp/test_done_unmerged_20261106.py` (merge with `apply = 1`).

**Rollback** (any one of these is enough; all are one move):
`UPDATE merge_lanes SET apply = 0 WHERE name = 'graeae-hive'`; or
`PUT /v1/cp/loops/merge_train` with `mode: "off"`; or `HIVE_CP_AUTO_APPROVE=0`
plus a restart; or remove `merge` from
`HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` plus a restart. A merge already written
is a fast-forward of a reviewed head; undoing it means reverting that head on
the target branch like any other commit.

**Backlog items this unblocks** (by name; ids unreadable, §2.5):
* *Merge train on GitLab (migration step 2)* —
  `docs/control-plane/MIGRATION.md`: its exit criteria (`≥6 merges/h on the
  graeae-hive lane`, `base runs/merges ≤0.2`, `divergence 0`) cannot be
  measured while the train cannot merge.
* *Merge train lane runner (work breakdown rank 5,
  `docs/control-plane/WORK-BREAKDOWN.md`)*: its live half is blocked here.
* *`merge_lanes` table + loader (rank 3)*: the graeae-hive rows it retargets
  end in a merge only once this switch is on (its kernel rows stay
  approval-only).
* *Retire the private merge-pass program*: the rollback named in migration
  step 2 cannot be exercised while only that program merges.

---

## 6. Open questions for the operator

1. Is the private merge-pass program still running on this lane? If so, two
   things can move the same target; the CAS stops a concurrent move, not an
   alternating one.
2. Is the intended effect "merges without a click" (default
   `HIVE_CP_AUTO_APPROVE`) or "a click is still required"? If the latter,
   `apply = 1` alone does not deliver it; that needs `HIVE_CP_AUTO_APPROVE=0`
   or a rule change, which is a code decision and out of scope here.
3. What `actions_per_hour` should `merge_train` get for week 1, and is 5/h
   (one per twelve minutes) acceptable as a throttle?
4. Is `HIVE_CP_MERGE_COMMIT` to stay off for week 1? Off means a clean but
   non-fast-forward branch waits for a human, not that it merges.
5. Does `hive.cp.merge_train` (the `HIVE_LOOP_MERGE_TRAIN_MODE` lane runner
   with `Forge.push`) run anywhere in production? If yes, its `live` mode also
   pushes on `apply = true` lanes and this ADR covers only half of what is on.
6. Where does the real merge-pass table live, and can a copy be vendored for
   the dry-run report in step 2?

---

## 7. Status

**Proposed.** No code changes accompany this record. It is ready for the
operator's decision; nothing in it is applied until step 4 of §5 is run by a
human.

## 2026-11-17: graeae-hive default-line target

The default branch must be explicitly allowed, just like any other target.
`load_lanes_toml` already accepts it; `decide_retarget` returns
`base_is_target` with the job's base as the destination before consulting
ancestry. No default-branch inference or reverse-ancestry alias is needed.
For `[repos.graeae-hive]`, the exact replacement line is:

```toml
targets = ["main", "deploy/integrate-20261017"]
```

The tracked policy copy is
`tests/cp/fixtures/merge-pass-policy-20261107.toml`. No
`merge-pass.toml.snapshot` is tracked here. The upstream configuration is
`gitops/fleet/merge-pass/merge-pass.toml` in fleet-ops; its absolute checkout
path on PYTHIA is not established by this repository. Apply the same line
there before the next configuration sync. Do not sync the test fixture as a
production configuration: it contains other lanes' proposed settings.

Live decisions read the SQLite `merge_lanes` table on every tick, not TOML.
Its columns `target`, `targets_json`, and `aliases_json` persist the loaded
names. Preserve `aliases_json`, `apply`, `merge_policy`, caps, and all other
lanes. `rollout/*` remains protected by the executor even when a lane lists it.

### PYTHIA application command

After deploying the code through the normal release process, run the following
on PYTHIA. It resolves the actual running runner's database from its `--db`
argument or environment, with the same precedence as
`runner._connection_factory`, `store.cp_db_path`, and the SQLite repository
factory. It reads only the relevant environment keys and never displays the
service environment. The database is opened with `mode=rw` so an incorrect
path cannot create a new store. This command changes only the existing lane's
target names; no service restart is required for the database change.

```sh
train_pid=$(systemctl show hive-cp-runner.service --property MainPID --value)
sudo python3 - "$train_pid" <<'PY'
import json
import os
from pathlib import Path
import sqlite3
import sys

pid = int(sys.argv[1])
assert pid > 0, "runner must be running"
proc = Path('/proc') / str(pid)
keys = {'HIVE_BACKEND', 'HIVE_CP_STORE', 'HIVE_CP_DB', 'AGENT_BUS_DB'}
env = {}
for item in (proc / 'environ').read_bytes().split(b'\0'):
    key, sep, value = item.partition(b'=')
    if sep and key.decode() in keys:
        env[key.decode()] = os.fsdecode(value)
args = [os.fsdecode(a) for a in (proc / 'cmdline').read_bytes().split(b'\0') if a]
db = None
for i, arg in enumerate(args):
    if arg == '--db':
        db = args[i + 1]
    elif arg.startswith('--db='):
        db = arg.split('=', 1)[1]
if db is None:
    backend = (env.get('HIVE_BACKEND') or 'sqlite').strip().lower()
    if backend == 'sqlite':
        db = env.get('AGENT_BUS_DB', '/srv/agent-bus/agents.db')
    else:
        assert env.get('HIVE_CP_STORE', '').strip().lower() != 'bus', 'non-SQLite bus store requires separate handling'
        db = (env.get('HIVE_CP_DB') or '').strip()
        if not db:
            bus_db = (env.get('AGENT_BUS_DB') or '').strip()
            db = str(Path(bus_db).parent / 'cp.db') if bus_db else 'cp.db'
path = Path(db)
if not path.is_absolute():
    path = (proc / 'cwd').resolve() / path
with sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, timeout=30) as conn:
    conn.execute('BEGIN IMMEDIATE')
    before = conn.execute('SELECT target, targets_json, aliases_json, apply, merge_policy FROM merge_lanes WHERE name=?', ('graeae-hive',)).fetchone()
    assert before is not None, 'existing graeae-hive lane required'
    conn.execute('UPDATE merge_lanes SET target=?, targets_json=? WHERE name=?',
                 ('main', json.dumps(['main', 'deploy/integrate-20261017']), 'graeae-hive'))
    after = conn.execute('SELECT target, targets_json, aliases_json, apply, merge_policy FROM merge_lanes WHERE name=?', ('graeae-hive',)).fetchone()
    assert after[2:] == before[2:]
print('database:', path)
print('before:', before)
print('after:', after)
PY
```

On the next runner tick, inspect the graeae-hive main-based decisions: their
lane resolution must be `base_is_target` with destination `main` rather than
`unknown_history`. Approval, review, verification, secret, protected-target,
and CAS gates still decide whether each job can land. Updating the database
alone is temporary if a later fleet-ops sync still carries the old targets.
