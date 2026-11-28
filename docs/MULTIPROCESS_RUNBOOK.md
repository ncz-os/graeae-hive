# Runbook: rolling the bus from 1 process to N, and back

Companion to [`MULTIPROCESS.md`](MULTIPROCESS.md). **Do not deploy this from a
task workspace — the operator deploys.** This is what they run.

Everything below is reversible in one step (see Rollback). Nothing changes until
`HIVE_BUS_WORKERS` and the read-worker units exist.

## Pre-flight

```bash
# 1. Where is the bus rooted? The unit assumes /etc/graeae and /var/lib/graeae.
sudo mkdir -p /etc/graeae /var/lib/graeae

# 2. haproxy availability (checked: 3.2.26-1 installs cleanly on this host)
sudo apt-get install -s -y haproxy     # dry-run, then drop -s
sudo apt-get install -y haproxy

# 3. Ship the units. The drop-in DIRECTORY must match each instance name.
sudo cp deploy/systemd/graeae-hive@.service /etc/systemd/system/
sudo cp -r deploy/systemd/graeae-hive@*.service.d /etc/systemd/system/
sudo cp deploy/multiprocess.env.example /etc/graeae/multiprocess.env
#    -> edit /etc/graeae/multiprocess.env: uncomment HIVE_BUS_WORKERS=5

# 4. Validate the front BEFORE touching systemd.
sudo cp deploy/haproxy/graeae-hive.cfg /etc/haproxy/graeae-hive.cfg
sudo haproxy -c -f /etc/haproxy/graeae-hive.cfg    # must print "Configuration file is valid"
```

## Rollout (no downtime window needed; reads stay served throughout)

```bash
# 1. Start the four READ workers first. They do no background work and claim
#    nothing; a mistake here cannot corrupt state.
for p in 5006 5007 5008 5009; do sudo systemctl enable --now graeae-hive@$p; done
sleep 3
for p in 5006 5007 5008 5009; do
  curl -fsS "http://127.0.0.1:$p/health" | grep -q '"healthy"' && echo "$p healthy" || echo "$p FAILED"
done

# 2. Confirm each read worker reports role=read and reaper not-run. This is the
#    single most important check: a worker that thinks it is the primary will
#    double-fire every scheduled job.
for p in 5006 5007 5008 5009; do
  curl -fsS "http://127.0.0.1:$p/health" | grep -q '"role":"read"' \
    || { echo "$p IS NOT A READ WORKER — STOP"; }
done

# 3. Confirm the primary is healthy and still owns the reaper.
curl -fsS http://127.0.0.1:5005/health

# 4. Point the front at the pair, then reload.
sudo systemctl enable --now haproxy
sudo systemctl reload haproxy
sudo haproxy -c -f /etc/haproxy/graeae-hive.cfg

# 5. Smoke it (spins up its own throwaway DB; does not touch production).
python3 scripts/multiprocess_smoke.py            # see below for the three proofs

## Health checks (NG2-HV-009)

Each backend probes `GET /health` and expects status 200 (`option httpchk
GET /health` + `http-check expect status 200`, `timeout check 3s`; `fall 3`
/ `rise 2` already come from `default-server`). A bus process whose DB probe
fails or whose reaper died still accepts TCP, so a TCP-only `check` would
keep it in rotation — the HTTP check pulls a 503 worker out instead.

Read workers never run the reaper by design (it fires once, on the primary),
so their `/health` answers healthy with `"reaper": "not-run (read worker)"`.
Only a failed DB probe 503s a read worker out; a primary whose reaper died
503s with `reaper task is not running` / `reaper stalled` and leaves both
claims and health-gated reads to the survivors.
```

**Order matters.** Workers first, front second. If you enable the front while
only the primary is up, `backend hive_reads` has all servers DOWN and
read traffic 503s until the workers come up seconds later — recoverable, but
avoidable.

## Proving it

`scripts/multiprocess_smoke.py` proves the three things the operator asked for:

1. **N workers all answer** — each `/health` returns 200 with its role.
2. **Exactly-once claim under 50 concurrent claimers** — 50 threads race
   `POST /v1/jobs/next` (or the claim SQL directly) against a fresh test DB; it
   asserts the number of distinct claims equals the number of jobs and no job
   is claimed twice.
3. **Cross-process SSE** — an SSE subscriber connected to a read worker sees an
   event emitted through another process.

Run it against real ports (`--live`) after step 4, or in-process (`--self`, the
default) to check the logic without a deployment.

## Rollback (one step, back to the deployed single process)

```bash
# Option A — the flag alone. Read workers keep running but nothing routes to
# them once the front's read backend is drained:
sudo sed -i 's/^HIVE_BUS_WORKERS=.*/HIVE_BUS_WORKERS=1/' /etc/graeae/multiprocess.env
sudo systemctl restart graeae-hive@5005

# Option B — full return to one process:
sudo systemctl disable --now graeae-hive@5006 graeae-hive@5007 graeae-hive@5008 graeae-hive@5009
sudo sed -i '/use_backend hive_reads/d' /etc/haproxy/graeae-hive.cfg
sudo haproxy -c -f /etc/haproxy/graeae-hive.cfg && sudo systemctl reload haproxy
#    then re-enable the original single unit (graeae-hive.service) if that is
#    how it ran before, and stop graeae-hive@5005 to avoid two primaries.
```

With `HIVE_BUS_WORKERS=1` the code path is byte-identical to today
(`tests/test_multiproc_20261108.py::*single_process*`).

## What to watch in the first hour

- `curl /health` on each port → `role` and `healthy`.
- haproxy stats: no read server flapping; `backend hive_reads` has 4 UP.
- SSE: dashboard open, kill a read worker, confirm the client reconnects and
  still receives events (the relay on the surviving process keeps fanning out).
- Claim throughput: `POST /v1/jobs/next` latency should drop as the primary is
  no longer the only process doing scans; watch for `X-Hive-Claim-Result`.
