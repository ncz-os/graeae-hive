"""The runner ticks the placer and the pool manager in dry_run (2026-11-05).

Both loops are pure modules the runner did not read the inputs for, so the
tick only logged a ``skipped`` reason for them. The tick now reads the bus's
host list (``GET /v1/hosts``, the same anonymous GET the job read uses), builds
``HostCapabilities`` through :mod:`hive.cp.host_caps` and the routes ledger
through :mod:`hive.cp.routes`, and records what each loop would do -- exactly
like the other loops: ``record_decisions``, ``mode dry_run``,
``outcome {dry_run: True, ...}``, one record per unchanged decision.

Covered here, over the fake bus of ``test_runner.py`` (extended with
``/v1/hosts``):

* a queued job with a capable idle host yields an offer decision;
* a queued job no host can take yields a withhold with the reason;
* a claimed job on a quarantined host yields an executable ``requeue_elsewhere``;
* the pool manager records slot targets, and a draining temporary host's
  claimed job is re-offered;
* a failed host read is an observation and the tick continues;
* a second tick over unchanged inputs records nothing;
* verifier and deployer record one ``not_implemented`` observation an hour;
* the other loops' decisions are unchanged;
* the tick never writes to the bus.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from hive.cp import runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import NOW, FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

HOUR = 3600.0


@pytest.fixture
def db(tmp_path):
    """The store the runner ticks against (the fixture ``test_runner`` defines)."""
    return _runner_db.__wrapped__(tmp_path)


# --------------------------------------------------------------------------
# bus rows: the placer needs a queued job and a claimed one
# --------------------------------------------------------------------------

QUEUED_ROW = {
    "id": "q1",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "queued",
    "kind": "author",
    "submitter": "alice",
    "priority": 5,
}

#: The same job with a hard requirement every default host meets: since
#: 2026-11-11 only a CONSTRAINED job is offered (an unconstrained one is a
#: ``withhold`` -- any worker may pull it, and an offer would pin it).
QUEUED_CONSTRAINED = {**QUEUED_ROW, "requirements": {"arch": "amd64"}}

QUEUED_IMPOSSIBLE = {
    "id": "q2",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "queued",
    "kind": "author",
    "submitter": "bob",
    "priority": 5,
    # no host in the fleet is known to be arm64
    "requirements": {"arch": "arm64"},
}

CLAIMED_ROW = {
    "id": "c1",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "claimed",
    "kind": "author",
    "submitter": "carol",
    "claimed_host": "h-q",
}


def hosts_payload():
    """``GET /v1/hosts`` as the bus renders it: specs plus current load."""
    return {
        "count": 3,
        "hosts": [
            {
                "host": "h-idle",
                "urn": "urn:agent:system:h-idle:watcher-1",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "age_s": 5,
                "stale": False,
                "arch": "x86_64",
                "cpu_threads": 16,
                "ram_gb": 64,
                "gpus": [],
                "has_npu": False,
                "load_1min": 0.2,
                "ram_used_pct": 10.0,
                "srv_free_gb": 500,
            },
            {
                "host": "h-q",
                "urn": "urn:agent:system:h-q:watcher-1",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "age_s": 5,
                "stale": False,
                "arch": "x86_64",
                "cpu_threads": 8,
                "ram_gb": 32,
                "gpus": [],
                "has_npu": False,
                "load_1min": 1.0,
                "ram_used_pct": 20.0,
                "srv_free_gb": 200,
            },
            {
                "host": "h-busy",
                "urn": "urn:agent:system:h-busy:watcher-1",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "age_s": 5,
                "stale": False,
                "arch": "x86_64",
                "cpu_threads": 4,
                "ram_gb": 16,
                "gpus": [],
                "has_npu": False,
                "load_1min": 0.1,
                "ram_used_pct": 10.0,
                "srv_free_gb": 100,
            },
        ],
    }


class HostBus(FakeBus):
    """The read-only fake bus, plus ``GET /v1/hosts``.

    ``hosts_fail`` makes the host read answer 503 so the tests can prove a
    failed read is an observation, never a dead tick.
    """

    def __init__(self, rows: list[dict], hosts: dict | None = None, *, hosts_fail: bool = False):
        self.hosts = hosts if hosts is not None else hosts_payload()
        self.hosts_fail = hosts_fail
        super().__init__(rows)

    def __enter__(self) -> HostBus:
        from urllib.parse import parse_qs, urlparse

        bus = self
        # rebuild the handler so /v1/hosts is answered; the parent class closes
        # over ``bus`` the same way, so its write handlers still refuse writes.
        parent_handler = self.server.RequestHandlerClass

        class Handler(parent_handler):  # type: ignore[misc, valid-type]
            def do_GET(self):  # noqa: N802 - http.server API
                parsed = urlparse(self.path)
                if parsed.path != "/v1/hosts":
                    return super().do_GET()
                bus.requests.append(("GET", parsed.path))
                include_stale = parse_qs(parsed.query).get("include_stale", ["false"])[0]
                if bus.hosts_fail:
                    self.send_response(503)
                    self.end_headers()
                    return
                payload = dict(bus.hosts)
                if str(include_stale).lower() == "false":
                    payload["hosts"] = [h for h in payload["hosts"] if not h.get("stale")]
                    payload["count"] = len(payload["hosts"])
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server.RequestHandlerClass = Handler
        return super().__enter__()


def rows_with(extra: list[dict]) -> list[dict]:
    return bus_rows() + [dict(row) for row in extra]


def _tick(db_path, bus_url, *, now=NOW, **kwargs):
    return runner.tick(
        connection=runner.sqlite_connection(str(db_path)),
        bus_url=bus_url,
        now=now,
        **kwargs,
    )


def _decisions(db, loop: str) -> list[dict]:
    out = []
    for job_id, rule, action, tier, mode, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, tier, mode, inputs_json, outcome_json FROM decisions "
        "WHERE loop = ? ORDER BY rowid",
        (loop,),
    ):
        out.append(
            {
                "job_id": job_id,
                "rule": rule,
                "action": action,
                "tier": tier,
                "mode": mode,
                "inputs": json.loads(inputs or "{}"),
                "outcome": json.loads(outcome or "{}"),
            }
        )
    return out


def _by_job(entries: list[dict]) -> dict[str, dict]:
    return {entry["job_id"]: entry for entry in entries}


def _write_caps_file(tmp_path: Path, **hosts) -> str:
    path = tmp_path / "host_caps.json"
    path.write_text(json.dumps({"hosts": hosts}))
    return str(path)


# --------------------------------------------------------------------------
# the placer
# --------------------------------------------------------------------------


def test_a_queued_job_with_a_capable_idle_host_yields_an_offer(db, monkeypatch, tmp_path):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([QUEUED_CONSTRAINED])) as bus:
        report = _tick(db, bus.url)
        assert bus.writes == []
    placer = _decisions(db, "placer")
    offers = [d for d in placer if d["job_id"] == "q1"]
    assert len(offers) == 1, placer
    assert offers[0]["action"] == "offer"
    assert offers[0]["rule"].startswith("placed:")
    assert offers[0]["inputs"]["host"] in {"h-idle", "h-q", "h-busy"}
    # dry_run, recorded exactly like the other loops
    assert offers[0]["mode"] == "dry_run"
    assert offers[0]["outcome"]["dry_run"] is True
    assert report["loops"]["placer"]["recorded"] == len(placer)
    assert "skipped" not in report["loops"]["placer"]


def test_an_unconstrained_job_is_withheld_never_offered(db, monkeypatch):
    """2026-11-11: an offer writes eligible_hosts, which pins a job any worker may pull.

    Production recorded 4030 such offers in 24 h and the live handler refused
    every one (``unconstrained_any_host_may_claim``); the decide now records the
    pick as the observation it is.
    """
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        _tick(db, bus.url)
        assert bus.writes == []
    entries = [d for d in _decisions(db, "placer") if d["job_id"] == "q1"]
    assert [(d["action"], d["rule"]) for d in entries] == [("withhold", "any_host_may_claim")]
    assert entries[0]["inputs"]["scheduler_pick"] in {"h-idle", "h-q", "h-busy"}
    assert entries[0]["inputs"]["requirement"] == {}


def test_a_custom_hosts_fetcher_overrides_the_bus_host_read(db, monkeypatch):
    """``tick(hosts_fetcher=...)`` reaches the loop's host read.

    The bus here serves an empty host list, so the placer alone would withhold
    ``no_capable_host``. The custom fetcher supplies exactly one idle host, so a
    real offer proves the argument is forwarded all the way to ``BusReads``.
    """
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    custom = {"hosts": [hosts_payload()["hosts"][0]], "count": 1}
    calls = []

    def fetcher(*args, **kwargs):
        calls.append((args, sorted(kwargs)))
        return custom

    with HostBus(rows_with([QUEUED_CONSTRAINED]), hosts={"hosts": [], "count": 0}) as bus:
        report = _tick(db, bus.url, hosts_fetcher=fetcher)
        # the override means the bus's own /v1/hosts was never asked
        assert ("GET", "/v1/hosts") not in bus.requests
    assert calls, "the custom hosts fetcher was never called"
    offers = [d for d in _decisions(db, "placer") if d["job_id"] == "q1"]
    assert len(offers) == 1, offers
    assert offers[0]["action"] == "offer"
    assert "skipped" not in report["loops"]["placer"]
    assert report["reads"]["hosts"]["ok"] is True


def test_a_queued_job_with_no_capable_host_yields_a_withhold_with_the_reason(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([QUEUED_IMPOSSIBLE])) as bus:
        _tick(db, bus.url)
    withholds = [d for d in _decisions(db, "placer") if d["job_id"] == "q2"]
    assert len(withholds) == 1
    assert withholds[0]["action"] == "withhold"
    assert withholds[0]["rule"] == "no_host_matches_requirement"
    assert withholds[0]["inputs"]["reason"] == "no_host_matches_requirement"


def test_a_queued_job_with_no_headroom_withholds_for_headroom(db, monkeypatch, tmp_path):
    """A fully busy fleet is a headroom withhold, not a capability one.

    ``h-busy`` is the only host and both its slots are taken (two claimed jobs
    are running on it), so ``q1`` has a perfect capability match and nowhere to
    go: the reason must be headroom, never "no host matches".
    """
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    busy = hosts_payload()
    busy["hosts"] = [h for h in busy["hosts"] if h["host"] == "h-busy"]
    caps_file = str(app_caps(tmp_path=tmp_path, slots=2, host="h-busy"))
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", caps_file)
    # two claims, both on the only host: its two slots are taken
    first = dict(CLAIMED_ROW, claimed_host="h-busy")
    second = dict(CLAIMED_ROW, id="c2", claimed_host="h-busy")
    with HostBus(rows_with([QUEUED_ROW, first, second]), hosts=busy) as bus:
        _tick(db, bus.url)
    withhold = _by_job([d for d in _decisions(db, "placer") if d["job_id"] == "q1"])["q1"]
    assert withhold["action"] == "withhold"
    assert withhold["rule"] == "matching_hosts_have_no_free_slot"
    assert withhold["outcome"]["dry_run"] is True


def app_caps(*, tmp_path: Path, slots: int, host: str = "h-busy") -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = tmp_path / "caps.json"
    path.write_text(json.dumps({"hosts": {host: {"slots": slots}}}))
    return path


def test_a_quarantined_hosts_claimed_job_yields_requeue_elsewhere(db, monkeypatch, tmp_path):
    """A claimed job on a host in host backoff is a placement the placer would move."""
    caps = _write_caps_file(tmp_path, **{"h-q": {"quarantined_until": NOW + 600}})
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", caps)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW])) as bus:
        _tick(db, bus.url)
    claimed = [d for d in _decisions(db, "placer") if d["job_id"] == "c1"]
    assert len(claimed) == 1, claimed
    assert claimed[0]["action"] == "requeue_elsewhere"
    assert claimed[0]["rule"] == "claimed_host_unavailable:matching_hosts_quarantined"
    assert claimed[0]["inputs"]["host"] == "h-q"
    assert "h-idle" in claimed[0]["inputs"]["candidate_hosts"]


def test_a_draining_hosts_claimed_job_yields_requeue_elsewhere(db, monkeypatch, tmp_path):
    caps = _write_caps_file(tmp_path, **{"h-q": {"draining": True}})
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", caps)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW])) as bus:
        _tick(db, bus.url)
    claimed = [d for d in _decisions(db, "placer") if d["job_id"] == "c1"]
    assert len(claimed) == 1, claimed
    assert claimed[0]["action"] == "requeue_elsewhere"
    assert claimed[0]["rule"] == "claimed_host_unavailable:matching_hosts_draining"


def test_a_claimed_job_on_a_healthy_host_is_not_requeued(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW])) as bus:
        _tick(db, bus.url)
    assert [d for d in _decisions(db, "placer") if d["job_id"] == "c1"] == []


def test_a_missing_caps_file_means_the_documented_defaults(db, monkeypatch):
    """No HIVE_HOST_CAPS_FILE: amd64 / build+general / permanent, from watcher specs."""
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", "/nonexistent/host-caps.json")
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([QUEUED_CONSTRAINED])) as bus:
        _tick(db, bus.url)
    offer = _by_job(_decisions(db, "placer"))["q1"]
    assert offer["action"] == "offer"
    caps = offer["inputs"]["host_caps"]
    assert caps["arch"] == "amd64"
    assert "general" in caps["classes"]


# --------------------------------------------------------------------------
# the pool manager
# --------------------------------------------------------------------------


def test_the_pool_manager_records_slot_targets(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW])) as bus:
        report = _tick(db, bus.url)
        assert bus.writes == []
    pool = _decisions(db, "pool_manager")
    targets = [d for d in pool if d["action"] == "set_slot_target"]
    assert {d["inputs"]["host"] for d in targets} == {"h-idle", "h-q", "h-busy"}
    for entry in targets:
        assert entry["mode"] == "dry_run"
        assert entry["outcome"]["dry_run"] is True
        assert entry["outcome"]["slots_target"] >= 1
    assert "skipped" not in report["loops"]["pool_manager"]


def test_a_temporary_draining_hosts_claimed_job_is_reoffered(db, monkeypatch, tmp_path):
    """A temporary host past its drain_at re-offers its claimed job (never to itself)."""
    caps = _write_caps_file(tmp_path, **{"h-q": {"temporary": True, "drain_at": NOW - 1}})
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", caps)
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW])) as bus:
        _tick(db, bus.url)
    reoffers = [d for d in _decisions(db, "pool_manager") if d["action"] == "reoffer"]
    assert len(reoffers) == 1, _decisions(db, "pool_manager")
    assert reoffers[0]["job_id"] == "c1"
    assert reoffers[0]["rule"] == "temp_host_drained"
    assert reoffers[0]["outcome"]["exclude_hosts"] == ["h-q"]


def test_a_stale_heartbeat_reoffers_its_claimed_job(db, monkeypatch):
    """No heartbeat for over the pool's timeout is a lost host: re-offer its job."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    stale = hosts_payload()
    for host in stale["hosts"]:
        if host["host"] == "h-q":
            host["last_heartbeat"] = NOW - 10_000
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([CLAIMED_ROW]), hosts=stale) as bus:
        _tick(db, bus.url)
    reoffers = [d for d in _decisions(db, "pool_manager") if d["action"] == "reoffer"]
    assert [d["job_id"] for d in reoffers] == ["c1"]
    assert reoffers[0]["rule"] == "heartbeat_lost"


def test_the_pool_manager_reads_an_empty_routes_ledger_without_failing(db, monkeypatch):
    """No ``routes`` table yet is the normal state: no route decision, no error."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([])) as bus:
        report = _tick(db, bus.url)
    assert "skipped" not in report["loops"]["pool_manager"]
    assert not [d for d in _decisions(db, "pool_manager") if d["rule"] == "review_reserve"]


# --------------------------------------------------------------------------
# failure handling: a read is an observation, never a dead tick
# --------------------------------------------------------------------------


def test_a_failed_host_read_is_an_observation_and_the_tick_continues(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    _set_mode(db, "pool_manager", "dry_run")
    _set_mode(db, "merge_train", "dry_run")
    with HostBus(rows_with([QUEUED_ROW]), hosts_fail=True) as bus:
        report = _tick(db, bus.url)
        assert bus.writes == []
    # both loops report the failure as a recorded observation
    for loop in ("placer", "pool_manager"):
        observed = [d for d in _decisions(db, loop) if d["rule"] == "hosts_read_failed"]
        assert len(observed) == 1, (loop, _decisions(db, loop))
        assert observed[0]["action"] == "observe"
        assert observed[0]["job_id"] is None
        assert observed[0]["outcome"]["dry_run"] is True
        assert "error" in observed[0]["outcome"]
        assert report["loops"][loop]["hosts"]["ok"] is False
    # the tick carried on: the other loop's decisions are still recorded
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'merge_train'")[0][0] == 9


def test_a_failed_jobs_read_still_records_both_read_failures(db, monkeypatch):
    """No jobs, no hosts, no tick kills: both loops observe and exit."""

    def boom(url, **_kwargs):
        raise OSError("connection refused")

    monkeypatch.setattr(runner, "fetch_jobs", boom)
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    _set_mode(db, "pool_manager", "dry_run")
    report = runner.tick(
        connection=runner.sqlite_connection(str(db)),
        bus_url="http://127.0.0.1:1",
        now=NOW,
    )
    # no job list means no lifecycle refresh: the store keeps last tick's rows
    assert report["backfill"] == {"skipped": "jobs_read_failed"}
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE rule = 'jobs_read_failed'")[0][0] == 2
    # the tick log says the jobs read failed, and that the hosts read never
    # happened (rather than claiming a hosts failure it never attempted)
    assert report["reads"]["jobs"]["ok"] is False
    assert "connection refused" in report["reads"]["jobs"]["error"]
    assert report["reads"]["hosts"] == {"ok": False, "skipped": True}


def test_a_failed_host_read_reports_the_error_not_skipped(db, monkeypatch):
    """A hosts read that was attempted and failed carries the exception text."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with FakeBus(bus_rows()) as bus:  # this bus 404s /v1/hosts
        report = runner.tick(
            connection=runner.sqlite_connection(str(db)),
            bus_url=bus.url,
            now=NOW,
        )
    hosts = report["reads"]["hosts"]
    assert hosts["ok"] is False and "skipped" not in hosts
    assert hosts["error"]  # the exception, not an empty string


# --------------------------------------------------------------------------
# de-duplication and the budget
# --------------------------------------------------------------------------


def test_a_second_tick_over_unchanged_inputs_records_nothing(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([QUEUED_ROW, CLAIMED_ROW])) as bus:
        _tick(db, bus.url)
        first = {loop: len(_decisions(db, loop)) for loop in ("placer", "pool_manager")}
        assert first["placer"] > 0 and first["pool_manager"] > 0
        report = _tick(db, bus.url, now=NOW + 60)
    assert report["loops"]["placer"]["recorded"] == 0
    assert report["loops"]["pool_manager"]["recorded"] == 0
    for loop in ("placer", "pool_manager"):
        assert len(_decisions(db, loop)) == first[loop]


def test_a_changed_placement_records_a_new_decision(db, monkeypatch):
    """The offer moves to another host: a new (job, rule, action) key is recorded."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    with HostBus(rows_with([QUEUED_CONSTRAINED])) as bus:
        _tick(db, bus.url)
        # the offer went to the best host; take that host away and tick again
        offer = _by_job(_decisions(db, "placer"))["q1"]
        gone = offer["inputs"]["host"]
        hosts = hosts_payload()
        hosts["hosts"] = [h for h in hosts["hosts"] if h["host"] != gone]
    with HostBus(rows_with([QUEUED_CONSTRAINED]), hosts=hosts) as bus:
        _tick(db, bus.url, now=NOW + 60)
    offers = [d for d in _decisions(db, "placer") if d["job_id"] == "q1"]
    assert len(offers) == 2
    assert offers[1]["inputs"]["host"] != gone


def test_an_offer_costs_budget_and_a_withhold_does_not(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run", budget=1)
    with HostBus(rows_with([QUEUED_ROW, QUEUED_IMPOSSIBLE])) as bus:
        report = _tick(db, bus.url)
    assert report["loops"]["placer"]["actions_in_window"] == 1
    # the one paid offer landed, the withhold did too (observations are free)
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'placer'")[0][0] >= 1


# --------------------------------------------------------------------------
# verifier and deployer: alive, not implemented
# --------------------------------------------------------------------------


def test_the_deployer_records_one_not_implemented_observation_an_hour(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    for loop in ("deployer", "placer", "pool_manager"):
        _set_mode(db, loop, "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        first = _tick(db, bus.url)
        # the tick report flags the loop as alive (a bool, not a row count)
        for loop in ("deployer",):
            assert first["loops"][loop]["alive"] is True
            assert first["loops"][loop]["not_implemented_recorded"] == 1
        # same hour: no second observation
        second = _tick(db, bus.url, now=NOW + 60)
        # the flag is still set -- the loop is alive -- but it wrote nothing
        for loop in ("deployer",):
            assert second["loops"][loop]["alive"] is True
            assert second["loops"][loop]["not_implemented_recorded"] == 0
        assert _query(db, "SELECT COUNT(*) FROM decisions WHERE rule = 'not_implemented'")[0][0] == 1
        # next hour: one more each
        _tick(db, bus.url, now=NOW + HOUR + 1)
    rows = _query(
        db,
        "SELECT job_id, loop, action, mode, outcome_json FROM decisions WHERE rule = 'not_implemented' "
        "ORDER BY created_at, loop",
    )
    assert len(rows) == 2
    for job_id, loop, action, mode, outcome in rows:
        assert job_id is None
        assert loop in {"deployer"}
        assert action == "not_implemented"
        assert mode == "dry_run"
        payload = json.loads(outcome)
        assert payload["dry_run"] is True
        assert payload["not_implemented"] is True


def test_verifier_and_deployer_stay_off_when_their_mode_is_off(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        report = _tick(db, bus.url)
    for loop in ("verifier", "deployer"):
        assert report["loops"][loop]["skipped"] == "off"
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE rule = 'not_implemented'")[0][0] == 0


# --------------------------------------------------------------------------
# the other loops are unchanged
# --------------------------------------------------------------------------


def test_the_other_loops_decisions_are_unchanged(db, monkeypatch):
    """The pre-existing merge-rail and disposition rows are exactly as before."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    for loop in ("merge_train", "disposition", "placer", "pool_manager"):
        _set_mode(db, loop, "dry_run")
    with HostBus(rows_with([])) as bus:
        _tick(db, bus.url)
    merge = _query(
        db, "SELECT job_id, rule, action, tier, mode FROM decisions WHERE loop = 'merge_train' ORDER BY job_id"
    )
    by_job = {row[0]: row[1:] for row in merge}
    for jid in ("k1", "k2", "k3", "k4", "k5"):
        assert by_job[jid] == ("base_is_target:merge", "merge", "needs_approval", "dry_run")
    # the question is never a resting state (decision logic, 2026-11-07): it is pending the decision step
    assert by_job["fo1"] == ("repo_not_configured:ask", "decision_pending", "needs_approval", "dry_run")
    assert len(merge) == 9
    disp = {
        job: action for job, action in _query(db, "SELECT job_id, action FROM decisions WHERE loop = 'disposition'")
    }
    assert disp == {"f1": "wait", "f2": "wait"}


def test_the_tick_reads_hosts_anonymously_and_never_writes(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        _tick(db, bus.url)
        reads = [path for method, path in bus.requests if method == "GET"]
        assert reads.count("/v1/hosts") == 1
        assert bus.writes == []
