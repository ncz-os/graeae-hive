from dataclasses import replace

from hive import review_queue
from hive.core import route_select
from hive.cp import reviewer
from hive.cp.routes import route_from_roster

FLAG = "HIVE_PAID_REVIEW_ADMISSION"


def _roster():
    # Same model and family, different physical providers and marginal prices.
    return [
        dict(
            id=ident,
            provider_id=provider,
            family="google",
            model_id="gemma4-31b",
            concurrency=2,
            location="provider",
            flags={"priority": priority},
        )
        for ident, provider, priority in (
            ("aa-unknown", "new-api", 100),
            ("bb-paid", "amd-tokenlab", 50),
            ("cc-plan", "minimax", 10),
            ("dd-local", "local", 0),
        )
    ]


def test_review_selectors_order_physical_providers_and_explain_automatic_parking(monkeypatch):
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")
    monkeypatch.delenv("HIVE_PROVIDER_MANIFEST", raising=False)
    roster = _roster()
    routes = [route_from_roster(r, price_for=lambda _: None) for r in roster]
    expected = ["dd-local", "cc-plan", "bb-paid", "aa-unknown"]
    kwargs = dict(authors=["qwen38"], now=10, use_band_selector=False)
    monkeypatch.delenv(FLAG, raising=False)
    assert [r["id"] for r in review_queue.pick_reviewers("qwen38", roster, automatic=True)] == sorted(expected)
    assert [r.id for r in reviewer.candidate_routes(routes, automatic=True, **kwargs)] == sorted(expected)
    monkeypatch.setenv(FLAG, "1")
    assert [r["id"] for r in review_queue.pick_reviewers("qwen38", roster)] == expected
    assert [r.id for r in reviewer.candidate_routes(routes, **kwargs)] == expected
    assert [r["id"] for r in review_queue.pick_reviewers("qwen38", roster, automatic=True)] == expected[:2]
    reasons = {}
    assert [r.id for r in reviewer.candidate_routes(routes, automatic=True, reasons=reasons, **kwargs)] == expected[:2]
    assert reasons == {"bb-paid": "weekly_spend_reservation_required", "aa-unknown": "billing_unknown"}
    busy = [replace(r, in_flight=2) if r.id == "dd-local" else r for r in routes]
    assert reviewer.pick_route(busy, automatic=True, **kwargs).id == "cc-plan"
    assert reviewer.pick_route(busy, automatic=True, **{**kwargs, "authors": ["gemma4-31b"]}) is None


class Bands:
    def canonical(self, name):
        return name

    def band(self, name):
        return {"strong": "S1", "ordinary": "S2", "weak": "S4"}[name]


def test_band_review_keeps_locality_after_applying_the_strength_floor(monkeypatch):
    monkeypatch.setenv(FLAG, "1")
    roster = [
        route_select.Candidate("local", "strong", "local", "google", 2, in_flight=1),
        route_select.Candidate("paid", "ordinary", "amd-tokenlab", "google", 2),
        route_select.Candidate("seat", "ordinary", "freebuff", "google", 2),
        route_select.Candidate("below", "weak", "tydeus-coder", "google", 2),
    ]
    s = route_select.Selector(roster, bands=Bands())
    assert [r["id"] for r in s.select("S2", "review", "alibaba")] == ["local"]
    assert {r["id"]: r["reason"] for r in s.skipped} == {
        "paid": "cheaper_review_route_available",
        "seat": "cheaper_review_route_available",
        "below": "below_requested_band",
    }
    assert [r["id"] for r in s.select("S2", "review", "alibaba", exclude=["local"])] == ["seat"]
    assert [r["id"] for r in s.select("S2", "review", "alibaba", exclude=["local", "seat"])] == ["paid"]
    assert not s.select("S2", "review", "google")


def test_missing_manifest_cannot_authorize_a_review(monkeypatch, tmp_path):
    monkeypatch.setenv(FLAG, "1")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(tmp_path / "absent"))
    reasons = {}
    routes = [route_from_roster(r, price_for=lambda _: None) for r in _roster()]
    assert reviewer.candidate_routes(routes, authors=["qwen38"], now=10, automatic=True, reasons=reasons) == []
    assert set(reasons.values()) == {"billing_unknown"}


def test_cp_client_marks_requests_automatic_and_bus_resolves_the_provider(monkeypatch):
    import asyncio

    import pytest
    from fastapi import HTTPException

    from hive.bus.routers import admin
    from hive.bus.schemas import ReviewRequest, ReviewRerouteRequest
    from hive.cp.bus_client import HttpBusClient

    monkeypatch.setattr(admin.review_queue, "load_roster", _roster)
    monkeypatch.setattr(admin, "hive_repo", lambda: pytest.fail("unfunded automatic write reached the database"))
    client = HttpBusClient("http://offline", "fixture-actor")
    monkeypatch.setattr(client, "_post", lambda path, body: body)
    for method, request, endpoint in (
        (client.submit_review, ReviewRequest, admin.admin_submit_review),
        (client.reroute_review, ReviewRerouteRequest, admin.admin_reroute_review),
    ):
        monkeypatch.delenv(FLAG, raising=False)
        monkeypatch.delenv("HIVE_REQUIRE_UNMETERED_REVIEW", raising=False)
        assert "automatic" not in method("job", "bb-paid", "fixture")
        monkeypatch.setenv(FLAG, "1")
        for route, wanted in (("bb-paid", "weekly_spend_reservation_required"), ("aa-unknown", "billing_unknown")):
            req = request(**method("job", route, "fixture"))
            assert req.automatic
            with pytest.raises(HTTPException) as refused:
                asyncio.run(endpoint(req, actor="fixture-actor"))
            assert (refused.value.status_code, refused.value.detail) == (409, wanted)
            assert admin._roster_route(route)["id"] == route
    assert admin._roster_route("cc-plan", automatic=True)["id"] == "cc-plan"


def test_disabled_manifest_alias_stays_disabled_with_enabled_parent_telemetry():
    from hive.core.provider_manifest import load_manifest, manifest_selector

    manifest = load_manifest()
    selector = manifest_selector(
        manifest,
        lane="coding",
        now=10,
        host="cerberus",
        routes=None,
        jobs=[],
        ledger=[],
        state={
            "expires_at": 30,
            "providers": {"alibaba-plan": {"enabled": True}},
            "plan_lease": {"holder": "cerberus", "expires_at": 30, "capacity": 3},
        },
    )
    enabled = {r.id: r.enabled for r in selector.routes}
    assert enabled["qwen4-max"]
    assert not enabled["qwen3.8-max"]
    assert not enabled["qwen3.8-flash"]


def test_paid_writes_require_receiver_support_before_submit_or_reroute(monkeypatch):
    import asyncio
    import io
    import json
    from urllib.error import HTTPError

    import pytest
    from fastapi import HTTPException

    from hive.bus.routers import admin
    from hive.bus.schemas import BoundedReviewRequest
    from hive.cp import bus_client

    paths = []
    monkeypatch.setenv(FLAG, "1")
    client = bus_client.HttpBusClient("http://offline", "fixture")

    def older_bus(request, timeout):
        assert request.unredirected_hdrs["X-hive-token"] == "fixture-token"
        paths.append((request.full_url.removeprefix("http://offline"), json.loads(request.data)))
        raise HTTPError(request.full_url, 404, "missing", {}, io.BytesIO(b'{"detail":"Not Found"}'))

    monkeypatch.setenv("HIVE_BUS_TOKEN", "fixture-token")
    monkeypatch.setattr(client, "_opener", lambda *args: pytest.fail("used redirectable transport"))
    monkeypatch.setattr(client, "_review_opener", older_bus)
    for method in (client.submit_review, client.reroute_review):
        with pytest.raises(bus_client.BusCallError) as refused:
            method("job", "deepseek-flash", "fixture")
        assert refused.value.detail == "weekly_spend_reservation_required"
    assert [p for p, _ in paths] == [bus_client.REVIEW_BOUNDED_PATH] * 2
    assert paths[1][1]["reroute"] is True
    monkeypatch.delenv(FLAG)
    monkeypatch.setattr(admin, "hive_repo", lambda: pytest.fail("disabled receiver attempted a mutation"))
    for _, body in paths:
        with pytest.raises(HTTPException) as refused:
            asyncio.run(admin.admin_bounded_review(BoundedReviewRequest(**body), "fixture"))
        assert (refused.value.status_code, refused.value.detail) == (409, "weekly_spend_reservation_required")


def test_operator_stop_and_operator_only_seat_cannot_open_automatic_dispatch(monkeypatch):
    from hive.core import model_registry

    monkeypatch.setenv(FLAG, "1")
    monkeypatch.setattr(model_registry, "off_until_active", lambda *names: "hold" if "cc-plan" in names else None)
    rows = _roster()
    rows[-1]["flags"]["operator_only"] = True
    reasons = {}
    routes = [route_from_roster(r, price_for=lambda _: None) for r in rows]
    assert not reviewer.candidate_routes(routes, automatic=True, authors=["qwen38"], now=10, reasons=reasons)
    assert reasons["dd-local"] == "operator_only_route"
    assert reasons["cc-plan"] == "operator_stop"


def test_inline_doctor_probes_and_dispatch_respect_physical_endpoint_billing(monkeypatch):
    import pytest

    from hive.workers import doctor_review as dr

    def network(*args, **kwargs):
        pytest.fail("unfunded route attempted a transport call")

    doctor = dr.DoctorReviewer(
        routes=lambda _: [],
        state=None,
        breakers=None,
        mirror=lambda *_: None,
        urlopen=network,
        executor=dr._Inline(),
        clock=lambda: 10,
    )
    source = {"id": "cerberus-reviewer", "model": "gemma4-31b", "family": "google"}
    for endpoint, reason in (
        ("https://api.deepseek.com/v1", "weekly_spend_reservation_required"),
        ("https://fixture.invalid/v1", "billing_unknown"),
    ):
        route = {**source, "base_url": endpoint}
        monkeypatch.delenv(FLAG, raising=False)
        assert doctor._route_budget_reason(route) == ""
        monkeypatch.setenv(FLAG, "1")
        assert doctor.start_probes(dr.Plan(probe_due=[route]), dry_run=False) == []
        assert doctor.run_probe(route)["detail"] == reason
        diff = dr.DiffPlan(files=["x.py"], groups=[[("x.py", "fixture")]])
        result = doctor._review_groups({}, route, "abcd", "main", diff, {"deepseek"})
        assert result["detail"] == reason
    local = {**source, "base_url": "http://192.168.207.96:8080/v1"}
    assert doctor._route_budget_reason(local) == ""


def test_paid_handoff_requires_live_bounded_worker_and_exact_roster_route(monkeypatch):
    from hive import review_policy
    from hive.cp import routes as route_mod

    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")
    from hive.core import budget_gate

    monkeypatch.setattr(budget_gate, "blocks", lambda *a: False)
    entry = {"id": "deepseek-flash", "provider_id": "deepseek", "model_id": "deepseek-flash",
             "family": "deepseek", "location": "provider", "base_url": "https://api.deepseek.com/v1",
             "concurrency": 2}
    route = route_from_roster(entry, price_for=lambda _: None)
    def eligible(beat):
        agents = [{"kind": "zeroclaw", "status": "online", "last_heartbeat": beat,
                   "capabilities": ["budgeted-review-deepseek"]}]
        caps = route_mod.live_seat_capabilities(agents, 1000)
        routes = route_mod.gate_seat_routes([route], caps)
        return reviewer.candidate_routes(routes, authors=["qwen38"], automatic=True, now=1000)
    monkeypatch.delenv(FLAG, raising=False)
    assert eligible(100) == [route]
    monkeypatch.setattr(budget_gate, "blocks", lambda *a: True)
    assert not eligible(990)
    monkeypatch.setenv(FLAG, "1")
    assert not eligible(100)
    assert [r.id for r in eligible(990)] == ["deepseek-flash"]
    assert review_policy.bounded_review_route(entry)
    assert not review_policy.bounded_review_route({**entry, "base_url": "https://other.invalid/v1"})


def test_fresh_unpinned_legacy_child_gets_eligible_included_pin(monkeypatch):
    from hive.cp import runner

    monkeypatch.setenv(FLAG, "1")
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")
    now = 1800000000.0
    ms = f"{int(now * 1000):012x}"
    child = {"id": f"{ms[:8]}-{ms[8:]}-7000-8000-000000000001", "kind": "review:build:zeroclaw",
             "status": "queued", "parent_job_id": "p", "description": "READ-ONLY review. Legacy auto brief.",
             "preferred_models": [], "last_update_at": now}
    from types import SimpleNamespace
    bus = SimpleNamespace(jobs=[child], jobs_ok=True)
    r = route_from_roster({"id": "minimax-m3", "model_id": "MiniMax-M3", "provider_id": "minimax",
                           "location": "provider", "family": "minimax", "concurrency": 3}, price_for=lambda _: None)
    decisions = runner.reroute_stuck_reviews(bus, [{"job_id": "p", "claimed_model": "qwen38"}], [r],
                                             now=now, automatic=True)
    assert [d["inputs"]["route"] for d in decisions] == ["minimax-m3"]
    child.update(preferred_models=["minimax-m3"], result={"parked_review_route": "", "worker_error": "infra_release:old"})
    assert not runner.reroute_stuck_reviews(bus, [{"job_id": "p", "claimed_model": "qwen38"}], [r], now=now, automatic=True)
