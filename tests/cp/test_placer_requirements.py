"""Kind-to-requirement derivation, JSON round trip, single-host decisions and
the legacy ``eligible_hosts`` pin converter (WORK-BREAKDOWN ranks 12 and 14)."""

from __future__ import annotations

import pytest

from hive.cp.placer import (
    PLACER_MODES,
    HostCapabilities,
    HostClass,
    HostState,
    Job,
    Reason,
    Requirement,
    derive_requirement,
    host_decision,
    pin_conversion_report,
    pin_to_requirement,
    placer_mode,
    requirement_from_json,
    requirement_to_json,
)


def caps(host, arch="amd64", **kw):
    base = {"cores": 16, "ram_gb": 64, "classes": frozenset({HostClass.BUILD, HostClass.GENERAL})}
    base.update(kw)
    return HostCapabilities(host=host, arch=arch, **base)


# ---------------------------------------------------------------- derivation
@pytest.mark.parametrize(
    ("kind", "expect"),
    [
        ("build:image:arm64", {"arch": "arm64", "host_class": HostClass.BUILD}),
        ("ncz-os-image-aarch64", {"arch": "arm64", "host_class": HostClass.BUILD}),
        ("build:image:amd64", {"arch": "amd64", "host_class": HostClass.BUILD}),
        ("build:x86_64-installer", {"arch": "amd64", "host_class": HostClass.BUILD}),
        ("gpu:finetune", {"needs_gpu": True}),
        ("npu:bench", {"needs_npu": True}),
        ("build:kernel", {"min_ram_gb": 32.0, "host_class": HostClass.BUILD}),
        ("test:machine:rpi5", {"host_class": HostClass.TEST}),
        ("fleet-infra:probe", {"host_class": HostClass.TEST}),
        ("model:serve", {"host_class": HostClass.MODEL_SERVING}),
    ],
)
def test_kind_table_derives_the_expected_fields(kind, expect):
    req = derive_requirement(kind)
    for field_name, value in expect.items():
        assert getattr(req, field_name) == value, (kind, field_name)


def test_unknown_kind_derives_an_unconstrained_requirement():
    assert derive_requirement("code-edit") == Requirement()
    assert derive_requirement(None) == Requirement()


def test_explicit_requirements_json_overrides_the_derived_table():
    req = derive_requirement("build:image:arm64", {"arch": "amd64", "min_ram_gb": 8})
    assert req.arch == "amd64"
    assert req.min_ram_gb == 8
    assert req.host_class == HostClass.BUILD  # derived field kept where not overridden


def test_requirement_json_round_trip_and_bad_input():
    req = Requirement(arch="arm64", needs_gpu=True, host_class=HostClass.TEST, expected_runtime_s=120)
    assert requirement_from_json(requirement_to_json(req)) == req
    assert requirement_from_json(None) == Requirement()
    assert requirement_from_json("not json") == Requirement()
    assert requirement_from_json('{"arch": "arm64"}').arch == "arm64"
    assert requirement_from_json({"host_class": "no-such-class"}).host_class is None
    assert requirement_from_json({"unknown_key": 1}) == Requirement()


def test_placer_mode_defaults_off_and_rejects_garbage():
    assert PLACER_MODES == ("off", "dry_run", "live")
    assert placer_mode({}) == "off"
    assert placer_mode({"HIVE_LOOP_PLACER_MODE": "LIVE"}) == "live"
    assert placer_mode({"HIVE_LOOP_PLACER_MODE": "dry_run"}) == "dry_run"
    assert placer_mode({"HIVE_LOOP_PLACER_MODE": "banana"}) == "off"


# ------------------------------------------------------------- host_decision
def test_host_decision_places_when_host_matches():
    d = host_decision(Job("j", "r"), HostState(caps("x1")), now=0)
    assert d.reason == Reason.PLACED and d.host == "x1"


def test_host_decision_refuses_failed_host_and_explains():
    d = host_decision(Job("j", "r", failed_hosts={"x1"}), HostState(caps("x1")), now=0)
    assert d.host is None and d.reason == Reason.ALL_MATCHING_HOSTS_FAILED


def test_host_decision_honours_legacy_pin():
    d = host_decision(Job("j", "r", eligible_hosts={"other"}), HostState(caps("x1")), now=0)
    assert d.reason == Reason.LEGACY_PIN_UNSATISFIABLE


def test_host_decision_respects_quarantine_and_requirement():
    quarantined = HostState(caps("x1"), quarantined_until=100)
    assert host_decision(Job("j", "r"), quarantined, now=50).reason == Reason.HOSTS_QUARANTINED
    assert host_decision(Job("j", "r"), quarantined, now=150).reason == Reason.PLACED
    d = host_decision(Job("j", "r", requirement=Requirement(arch="arm64")), HostState(caps("x1")), now=0)
    assert d.reason == Reason.NO_HOST_MATCHES and "arch" in d.detail


# -------------------------------------------------------------- pin converter
FLEET = {
    "pi1": caps("pi1", arch="arm64", cores=4, ram_gb=8),
    "pi2": caps("pi2", arch="arm64", cores=4, ram_gb=8),
    "x1": caps("x1"),
    "g1": caps("g1", gpu="nvidia", classes=frozenset({HostClass.MODEL_SERVING, HostClass.GENERAL})),
    "t1": caps("t1", arch="arm64", hardware_id="rpi5-a", classes=frozenset({HostClass.TEST})),
}


def test_pin_to_all_arm_hosts_becomes_an_arch_requirement():
    req, status = pin_to_requirement({"pi1", "pi2"}, FLEET)
    assert status == "converted"
    assert req.arch == "arm64" and req.hardware_id is None


def test_pin_to_the_only_gpu_host_becomes_a_gpu_requirement():
    req, status = pin_to_requirement({"g1"}, FLEET)
    assert status == "converted"
    assert req.needs_gpu is True and req.gpu_vendor == "nvidia"


def test_pin_to_a_test_machine_keeps_its_hardware_id():
    req, status = pin_to_requirement({"t1"}, FLEET)
    assert status == "converted"
    assert req.hardware_id == "rpi5-a" and req.host_class == HostClass.TEST


def test_pin_to_an_interchangeable_host_converts_to_nothing_specific():
    uniform = {"x1": caps("x1"), "x2": caps("x2"), "x3": caps("x3")}
    req, status = pin_to_requirement({"x1"}, uniform)
    assert status == "converted"
    assert req == Requirement()


def test_pin_to_the_only_amd64_build_host_keeps_what_made_it_special():
    req, status = pin_to_requirement({"x1"}, FLEET)
    assert status == "converted"
    assert req.arch == "amd64" and req.host_class == HostClass.BUILD and req.hardware_id is None


def test_pin_naming_no_live_host_is_unsatisfiable():
    req, status = pin_to_requirement({"gone-host"}, FLEET)
    assert req is None and status == "pin_unsatisfiable"
    req, status = pin_to_requirement({"*"}, FLEET)
    assert status == "wildcard"


def test_conversion_report_is_dry_run_and_counts_every_pinned_row():
    rows = [
        {"id": "a", "kind": "build:image:arm64", "status": "queued", "eligible_hosts": '["pi1","pi2"]'},
        {"id": "b", "kind": "code-edit", "status": "queued", "eligible_hosts": '["gone-host"]'},
        {"id": "c", "kind": "code-edit", "status": "queued", "eligible_hosts": None},
        {
            "id": "d",
            "kind": "code-edit",
            "status": "queued",
            "eligible_hosts": '["g1"]',
            "requirements": '{"min_ram_gb": 100}',
        },
    ]
    report = pin_conversion_report(rows, FLEET)
    assert report["dry_run"] is True
    assert report["pinned"] == 3 and report["total"] == 4
    by_id = {r["job_id"]: r for r in report["rows"]}
    assert by_id["a"]["status"] == "converted" and by_id["a"]["requirements"]["arch"] == "arm64"
    assert by_id["b"]["status"] == "pin_unsatisfiable"
    # an explicit requirement already on the row is merged, never dropped
    assert by_id["d"]["requirements"]["min_ram_gb"] == 100 and by_id["d"]["requirements"]["needs_gpu"] is True
    assert report["counts"] == {"converted": 2, "pin_unsatisfiable": 1}
    assert all("eligible_hosts" in r for r in rows)  # input rows untouched
