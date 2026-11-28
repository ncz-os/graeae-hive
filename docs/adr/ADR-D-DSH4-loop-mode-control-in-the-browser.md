# ADR-D-DSH4: Loop mode control in the browser

**Status:** Proposed · **Date:** 2026-11-07 · **Decision owner:** operator (Jason Perlow)
**Scope:** documentation only; this record changes no code

## 1. Decision needed

The dashboard already shows every control loop's mode, but a human cannot change one there: the mode dropdown is hidden unless the bus says the feed is writable, and the bus never says that. The decision: whether an operator may switch a loop between `off`, `dry_run` and `live` from the browser at all, and if so whether the browser gets the admin tier (behind a confirm and a 409) or stays read-only until the bus grows a server-side `writable` flag. We need it now because an operator watching a stuck or runaway loop has to open a shell, and if we do nothing no loop gets switched wrongly from a browser either — the dashboard stays a monitor, which is exactly what it is safe at today.

## 2. Context (verified evidence)

Every claim below was checked against this repository's source at `hv/adr-d-dsh4-20261107` (base `deploy/integrate-20261017`, `8a39485c`). Where a statement comes from the backlog text or a design document and not from the code, it says so.

### 2.1 The read path exists and is anonymous

* `GET /v1/cp/loops` lists every known loop with mode, budget, heartbeat and the last tick: `hive/bus/routers/cp_decisions.py:173-237`. It is anonymous (`docs/AUTH_MATRIX.md:54`).
* The browser renders it as a table with a mode badge, heartbeat age, what the loop is doing now, and actions/errors in the hour: `static/dashboard.js:747-786` (`cpLoopsModel`), `:800-844` (`renderLoopsTable`), mounted at `:849-870`. The panel markup is `dashboard.html:139-146`.
* The browser also **derives** a loop list from `GET /v1/hive/status` when the control-plane feed is absent (`static/dashboard.js:759-785`), including the doctor's switches and `merge_pass`.

### 2.2 The write path exists, server-side, and is admin-gated

* `PUT /v1/cp/loops/{loop}` takes `{mode, actions_per_hour}` with `mode ∈ off | dry_run | live`: `hive/bus/routers/loops.py:15-17`, `:20-41`.
* Three gates apply, in this order: a registered **active** actor (`require_orchestrator_actor` → `require_mutation_actor`, `hive/bus/deps.py:317-332`, `:254-270`); the actor's registered kind must be an **orchestrator kind** (kind lookup `hive/bus/deps.py:309-315`, gate `:317-332`; the default set at `:277-280` includes `human`, the dashboard's own kind); and the **admin-tier bearer** `HIVE_BUS_ADMIN_TOKEN` must match (`hive/bus/deps.py:335-349`, `hive/bus/routers/loops.py:33-34`).
* Failure codes are pinned: 401 (no actor), 403 (not admin tier), 404 (unknown loop), 422 (bad mode or negative budget) — `tests/cp/test_loops.py:310-318`.
* Every change writes a `set_mode` decision row naming the actor, the previous mode and the new one, in the same transaction as the row update: `hive/cp/loops.py:219-251`, `:239-250`.
* A mode change **resets** the hour window (`actions_in_window = 0`) — `hive/cp/loops.py:231-234` — so a flip from `off` to `live` starts with a full budget.

### 2.3 What a mode actually does

* Each tick reads the mode afresh: `off` and `dry_run` never invoke the action, `live` invokes it within the per-hour budget, and a budget of 0 means nothing may run (`hive/cp/loops.py:113-195`, `:147-157`; `hive/cp/live_executor.py:199-202`).
* `live` alone is not enough for a live action: an actor URN must be set (`hive/cp/live_executor.py:133-139`), the action must be on that loop's own allow-list `HIVE_CP_LIVE_ACTIONS_<LOOP>` (`hive/cp/bus_client.py:124-150`, `:143-147`), a handler must be registered (`hive/cp/live_executor.py:184-185`), and lane-B repos are refused in every mode (`hive/cp/live_executor.py:186-189`).
* One loop's mode is read cross-process: the doctor watches the `reviewer` loop via `GET /v1/cp/loops` to know whether to hand review dispatch over (`hive/workers/doctor.py:4493-4504`). A browser flip therefore changes doctor behaviour within its cache window, not on a restart.

### 2.4 The browser control is written but can never appear

This is the part the backlog text does not state, and it changes the shape of the decision.

* The dashboard already has the control and the confirm: `static/dashboard.js:787-799` (`cpSetMode` — `confirm(...)`, then `PUT /v1/cp/loops/{loop}` with `actor: _myUrn` and `reason: 'dashboard operator'`), the per-row `<select>` (`:828-839`), and the comment "The control exists only when the bus served /v1/cp/loops with writable:true" (`:788`).
* The gate reads `feed.writable === true` (`static/dashboard.js:757`). **`GET /v1/cp/loops` never sends a `writable` key** — neither success response (`hive/bus/routers/cp_decisions.py:230-237`) nor either "store unavailable" response (`:182-191`, `:198-206`). A grep of `hive/` for `writable` finds only unrelated filesystem messages. So `m.writable` is always false and the dropdown never renders.
* The browser does **not** send the admin bearer. `api()` sets only `Content-Type` (`static/dashboard.js:23-31`), and `establishSession()` is an explicit no-op that adds no credential (`:17-22`). The dashboard registers with kind `human` (`:38-46`), which satisfies the kind gate but not `is_admin_tier`.
* Therefore, if the dashboard simply sent `writable: true` today, an operator flip would pass the confirm, reach the bus, and come back **403** — surfaced as "Mode change refused: loop control requires admin tier" (`hive/bus/routers/loops.py:33-34`, `static/dashboard.js:797`).
* The existing dashboard test pins the gate as a contract: source-string pins at `test_dashboard_doctor_status_20261102.py:272-277`, and the render behaviour in `test_loops_feed_with_mode_control` (`:406-455`) — with `writable: true` a confirmed flip PUTs the new mode, with `writable: false` no control renders. That feed is a hand-made fixture; nothing asserts the bus emits the key.

### 2.5 There is no 409 today

The backlog's "confirm + 409" describes nothing in the current code. There is no `If-Match`, no expected-mode field and no version column in `loop_control`: the `set_mode` write is an unconditional upsert (`hive/cp/loops.py:225-238`). Last writer wins. 409 is used elsewhere in the bus for other reasons (`hive/bus/routers/admin.py:452`, `:470`; `hive/bus/routers/upstream.py:77`) and is the right code for a lost update, but it would be new work here, not an existing behaviour.

### 2.6 What I could NOT verify

* **The backlog file and the item ids.** `refactor-research-20261031/BACKLOG-FROM-FABLE-20261107.md` is not in this repository at this base, so §5 names items by name. I also found **no identifier `D-DSH4` anywhere in the tree**; it is used here exactly as the task supplies it.
* **The production bus environment**, i.e. whether `HIVE_BUS_ADMIN_TOKEN` and the dashboard's `HIVE_SHARED_SECRET` are set where the bus actually runs (`docs/ENVIRONMENT.md:21`, `:90`). With the admin token unset, "admin tier" is a 403 for everyone (`hive/bus/deps.py:343-345`), which would make the confirm + 409 option inert in that deployment.
* **How the dashboard is opened in production** (same origin as the bus, or a separate static host). `static/dashboard.js:3` uses `location.origin`; a separate host would need CORS and a bearer the page cannot safely hold.
* **The backlog's claim that this is wanted at all.** No ticket, decision row or INBOX entry in this tree asks for browser mode control; the only adjacent text lists "loop modes" among what the operator console *shows* (`docs/control-plane/WORK-BREAKDOWN.md:22`).

## 3. Options

### Option A — Read-only browser (do nothing)

* **Benefit:** zero new attack surface; today's behaviour exactly; the dashboard cannot be the thing that turned a loop off. No code, no test change.
* **Cost:** every mode change still needs a shell, a bearer, and an active orchestrator actor. A runaway loop seen on the dashboard takes minutes to stop.
* **Risk:** an operator in a hurry reaches for `sqlite3` or `curl` with the admin token in shell history — arguably worse than a button.
* **Reversibility:** trivial (no change).

### Option B — Confirm + 409 now, gated only on the client (not the middle ground it looks like)

* **Benefit:** one click instead of a shell; every change is a `set_mode` decision row naming the human (`hive/cp/loops.py:239-250`), a better audit trail than a `sqlite3` update.
* **Cost:** the browser must carry the admin bearer — `HIVE_BUS_ADMIN_TOKEN` in a web page or a same-origin session cookie. Plus a one-line server change to send `writable`, plus new 409 work (§2.5).
* **Risk:** admin tier moved into JavaScript; every script that runs on that origin (and every browser extension) can then change any loop. A mis-click on a `live` loop spends its budget on real actions.
* **Reversibility:** remove the client gate, or unset the token; but a leaked token is irreversible without rotation.

### Option C — Confirm + 409 behind a server-side `writable` flag (backlog recommendation)

* **Benefit:** the bus decides whether the control may exist, so the switch can be turned off centrally (env) without a page deploy; the flag also gives a place to scope which loops are operator-switchable; the 409 stops two operators (or an operator and an agent) silently overwriting each other.
* **Cost:** two server changes (`GET` emits the flag; `PUT` accepts and checks an expected mode), one dashboard change (already written, §2.4), and tests. Explicitly more work than B.
* **Risk:** the flag is only as good as its auth story — a `writable: true` without the admin bearer still 403s (fail-closed, but it looks like a bug to an operator); and a 409 on an expected-mode check can teach operators to click through conflicts if the message is vague.
* **Reversibility:** the flag off removes the control on the next dashboard poll with no page deploy; the token can still be rotated.

### Option D — Writable with no confirm, no 409

* **Benefit:** fastest to click.
* **Cost:** none small; it drops both safeguards for no stated benefit.
* **Risk:** a mis-click on a `live` loop spends its hourly budget on real actions before anyone notices.
* **Reversibility:** yes, but after the actions already ran.

## 4. Recommendation

**Option C, and only after the operator approves the browser holding admin tier at all.** If the operator will not put the admin bearer in the browser, take Option A and make the read-only stance explicit in `docs/AUTH_MATRIX.md`; Option B is not a middle ground, because it is C with the token in the page and the flag missing.

Reasoning: the dashboard code for confirm + control is already written and tested against a fixture (`static/dashboard.js:787-839`, `test_dashboard_doctor_status_20261102.py:272-277`); the only missing piece is the bus telling the page it may write, and that piece should be an operator switch rather than a constant `true`. The 409 matters for a table with no version column (§2.5), but it is a small, additive change to a route that already validates and logs everything it writes.

**The strongest argument against it:** putting `HIVE_BUS_ADMIN_TOKEN` in a browser page turns every script that runs on that origin into a control-plane admin, and the dashboard is served from the bus itself (`static/dashboard.js:3`), so nothing separates "the page the operator trusts" from "any code the bus will serve".

## 5. Implementation plan

Dependencies: none inside this tree — no sibling decision record exists here, so nothing is blocked in the other direction. The rollout of the live loops (WORK-BREAKDOWN rows 4 and 19) assumes an operator can stop one; today that is the shell.

1. **Operator decision, in writing.** Approve or refuse the browser holding admin tier. Everything below is conditional on "approve" (open question 1).
2. **Name and default the flag.** A single server-side env, `HIVE_DASHBOARD_WRITABLE`, default `0`, read on the `GET` request (the same per-call env style as `hive/bus/deps.py:284-292`). Document it in `docs/ENVIRONMENT.md`.
3. **Emit `writable` on both success and unavailable responses** of `GET /v1/cp/loops` (`hive/bus/routers/cp_decisions.py:182-191`, `:198-206`, `:230-237`). The value is the flag AND admin-tier capability being configured on this bus, so the page never offers a control that can only 403. Never `true` when `HIVE_BUS_ADMIN_TOKEN` is unset (`hive/bus/deps.py:343-345`).
4. **Add the expected-mode check to `PUT`.** Optional body field `expected_mode`; when present and different from the stored mode, answer **409 `mode_conflict`** with the current mode in the body, and write nothing. An absent field keeps today's behaviour, so existing callers (the MCP bridge, `hive/mcp/surface.py:19`) are unchanged.
5. **Send it from the page.** `cpSetMode` already knows `prev` (`static/dashboard.js:789-799`); add `expected_mode: prev` to the body and, on a 409, refresh and say the loop was changed by someone else instead of the generic alert.
6. **Make a refused flip visible once.** A 403 kept as a plain `alert` is enough for now; do not build a retry.
7. **Shadow first.** Run one day with the flag on, on a single host with the token set, flipping only a `dry_run` loop, and check the `set_mode` decision row names the human actor.

**Tests** (all existing suites must stay green; these are the ones to extend):

* `tests/cp/test_loops.py:310-318` — add 409 for a stale `expected_mode`, and "no `set_mode` row written on 409".
* `test_dashboard_doctor_status_20261102.py:272-277` (source pins), `:406-455` (`test_loops_feed_with_mode_control` — the confirm, the PUT and the hidden-control-without-flag case); add the 409 path.
* `tests/cp/test_cp_store_endpoints.py` — the `writable` key on both GET shapes.
* `test_doc_links_no_missing_paths_20261106.py` — this ADR's backticked paths must resolve.

**Rollout:** ship the `GET` key and the `PUT` check with the flag defaulting `0` (no visible change), then turn the flag on per host in step 7.

**Rollback:** set `HIVE_DASHBOARD_WRITABLE=0` and restart the bus — the control disappears on the next dashboard poll; the `PUT` route itself is unchanged for every non-browser caller. Rotate `HIVE_BUS_ADMIN_TOKEN` if the tier decision is reversed.

**Backlog items this unblocks** (by name; ids unreadable, §2.6):

* *Loop runner skeleton — `loop_control`, modes, budget/hour, heartbeat, `PUT /v1/cp/loops/{loop}`* (`docs/control-plane/WORK-BREAKDOWN.md:10`): its acceptance ("`off` stops within a tick") is only testable by a human if a human can flip it.
* *Operator console page* (`docs/control-plane/WORK-BREAKDOWN.md:22`): lists "loop modes" among what the page shows; this decides whether that column is a control or a readout.
* *Doctor / reviewer hand-over* (`hive/workers/doctor.py:4470-4504`, `:4509`): the doctor hands review submission to the cp `reviewer` loop only while that loop reads `live`; the operator lever that reverses the hand-over (set the loop back to `dry_run`) is the shell until this lands.

## 6. Open questions for the operator

1. May the browser hold the admin tier at all? If no, this ADR closes as Option A and the dashboard stays a monitor.
2. If yes: same origin as the bus, or a separate host? A separate host needs a session cookie or a server-side proxy, not a token in JavaScript.
3. `HIVE_DASHBOARD_WRITABLE` as the flag name, default `0` — acceptable?
4. Which loops may the browser switch? All seven known loops (`hive/cp/loops.py:16-24`), only those with live executors, or a per-loop allow-list?
5. Is a 409 on a stale `expected_mode` required for the first version, or is a decision row plus last-writer-wins acceptable (today's behaviour)?
6. Should the control be hidden for a loop whose heartbeat is stale, or shown with a warning? A stale loop is the case an operator most wants to touch.
7. Who else holds a copy of `HIVE_BUS_ADMIN_TOKEN`, and is rotating it on a schedule an option if the browser ever held it?

## 7. Status

**Proposed.** No code changes accompany this record. Nothing in it is applied until the operator answers question 1 and step 5 of §5 is run.
