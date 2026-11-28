"""Characterisation: the bus client protocol (FB982).

Reconciled with deploy/integrate-20261017 (tip cd5eedc4, 2026-11-09): the
protocol grew two members after this branch was cut -- ``purge_dead_letter``
(bf0def95, 2026-11-07) and the ``bus_job_rows`` property (1d227c85,
2026-11-08) -- and ``requeue`` gained the keyword-only ``avoid_models=()``
(f3053ad0, landed 2026-11-07), and again for the stuck-claim release with the
keyword-only ``override_max_retries=False, override_reason=None`` (2026-11-10).
``reclassify`` now carries the write guards the
closure port needs (keyword-only ``fields``/``expected``/``expected_status``,
cycle 192), and ``list_jobs`` joins as the read seam a guarded children
listing needs. The characterisation intent is unchanged; the pinned shape is
now the current one.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from typing import Any, get_type_hints

import pytest

from hive.cp.bus_client import BusClient

#: The protocol's callable members, in declaration order.
MEMBERS = (
    "list_jobs",
    "requeue",
    "reclassify",
    "submit_job",
    "submit_review",
    "reroute_review",
    "offer",
    "purge_dead_letter",
    # the restart notice seam (DOCTOR-RETIREMENT row 32, 2026-11-11): lane B hears before and after
    "publish_message",
    # the doctor's disk pass (row 24) and unclaimable-queued sweep (row 10), 2026-11-11
    "request_host_maintenance",
    "convert_pin",
)
#: The one non-callable member: a read-only property, not a method.
PROPERTY_MEMBERS = ("bus_job_rows",)
ALL_MEMBERS = MEMBERS + PROPERTY_MEMBERS
PARAMS = {
    "list_jobs": ("self", "path"),
    "requeue": ("self", "job_id", "reason", "failed_hosts", "avoid_models", "override_max_retries", "override_reason"),
    "reclassify": ("self", "job_ids", "status", "reason", "fields", "expected", "expected_status"),
    "submit_job": ("self", "spec"),
    "submit_review": ("self", "job_id", "reviewer_route", "reason"),
    "reroute_review": ("self", "job_id", "reviewer_route", "reason"),
    "offer": ("self", "job_id", "hosts", "reason"),
    "purge_dead_letter": ("self", "job_id", "reason"),
    "publish_message": ("self", "topic", "payload", "to_urn"),
    "request_host_maintenance": ("self", "host", "reap", "drain", "reason"),
    "convert_pin": ("self", "job_id", "reason"),
}


class CompleteFake:
    def list_jobs(self, path):
        return {"jobs": [], "total": 0}

    def requeue(
        self, job_id, reason, *, failed_hosts=(), avoid_models=(), override_max_retries=False, override_reason=None
    ):
        return {"ok": True}

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        return {"ok": True}

    def submit_job(self, spec):
        return {"ok": True}

    def submit_review(self, job_id, reviewer_route, reason):
        return {"ok": True}

    def reroute_review(self, job_id, reviewer_route, reason):
        return {"ok": True}

    def offer(self, job_id, hosts, reason):
        return {"ok": True}

    def purge_dead_letter(self, job_id, reason):
        return {"ok": True}

    def publish_message(self, topic, payload, *, to_urn=None):
        return {"id": "m1"}

    def request_host_maintenance(self, host, *, reap=False, drain=False, reason=""):
        return {"host": host}

    def convert_pin(self, job_id, reason):
        return {"applied": 1}

    @property
    def bus_job_rows(self):
        return None


def test_the_protocol_declares_the_documented_members():
    # ``dir`` + ``callable`` sees methods only: a class-level ``property``
    # object is not callable, so ``bus_job_rows`` is excluded here and pinned
    # separately by test_the_protocol_declares_exactly_one_property_member.
    declared = {name for name in dir(BusClient) if not name.startswith("_") and callable(getattr(BusClient, name))}
    assert declared == set(MEMBERS)


def test_each_member_is_a_function():
    for name in MEMBERS:
        assert inspect.isfunction(getattr(BusClient, name))


def test_parameter_names_match_the_documented_signatures():
    for name in MEMBERS:
        assert tuple(inspect.signature(getattr(BusClient, name)).parameters) == PARAMS[name]


def test_failed_hosts_is_keyword_only_and_defaults_empty():
    param = inspect.signature(BusClient.requeue).parameters["failed_hosts"]
    assert param.kind is inspect.Parameter.KEYWORD_ONLY
    assert param.default == ()


def test_avoid_models_is_keyword_only_and_defaults_empty():
    param = inspect.signature(BusClient.requeue).parameters["avoid_models"]
    assert param.kind is inspect.Parameter.KEYWORD_ONLY
    assert param.default == ()


def test_reclassify_write_guards_are_keyword_only_and_default_none():
    # ``fields`` merges result fields, ``expected`` compare-and-sets them and
    # ``expected_status`` the row's own status: a moved row is reported, never
    # overwritten (the closure port's guarded write).
    for name in ("fields", "expected", "expected_status"):
        param = inspect.signature(BusClient.reclassify).parameters[name]
        assert param.kind is inspect.Parameter.KEYWORD_ONLY
        assert param.default is None


def test_the_notice_recipient_is_keyword_only_and_defaults_to_the_topic():
    param = inspect.signature(BusClient.publish_message).parameters["to_urn"]
    assert param.kind is inspect.Parameter.KEYWORD_ONLY
    assert param.default is None


def test_the_override_pair_is_keyword_only_and_defaults_off():
    max_retries = inspect.signature(BusClient.requeue).parameters["override_max_retries"]
    reason = inspect.signature(BusClient.requeue).parameters["override_reason"]
    assert max_retries.kind is inspect.Parameter.KEYWORD_ONLY
    assert max_retries.default is False
    assert reason.kind is inspect.Parameter.KEYWORD_ONLY
    assert reason.default is None


def test_every_method_returns_a_mapping():
    for name in MEMBERS:
        assert get_type_hints(getattr(BusClient, name))["return"] == Mapping[str, Any]


def test_the_protocol_declares_exactly_one_property_member():
    properties = {
        name for name in dir(BusClient) if not name.startswith("_") and isinstance(getattr(BusClient, name), property)
    }
    assert properties == set(PROPERTY_MEMBERS)


def test_the_property_is_optional_and_returns_a_row_list():
    member = BusClient.__dict__["bus_job_rows"]
    assert isinstance(member, property)
    assert get_type_hints(member.fget)["return"] == list[Mapping[str, Any]] | None
    # The class-level ``#:`` comment carries the doc; ``property.__doc__`` is
    # ``None`` for this declaration form.
    assert member.__doc__ is None


def test_it_is_a_protocol():
    assert getattr(BusClient, "_is_protocol", False) is True


def test_it_is_not_runtime_checkable():
    assert getattr(BusClient, "_is_runtime_protocol", False) is False
    with pytest.raises(TypeError):
        isinstance(CompleteFake(), BusClient)


def test_the_protocol_cannot_be_instantiated():
    with pytest.raises(TypeError):
        BusClient()


def test_a_minimal_fake_satisfies_the_documented_shape():
    fake = CompleteFake()
    assert all(hasattr(fake, name) for name in ALL_MEMBERS)
    assert fake.requeue("job", "why") == {"ok": True}
    assert fake.requeue("job", "why", failed_hosts=("host-a",)) == {"ok": True}
    assert fake.requeue("job", "why", avoid_models=("bad-model",)) == {"ok": True}
    assert fake.requeue("job", "why", override_max_retries=True, override_reason="stuck claim") == {"ok": True}
    assert fake.purge_dead_letter("job", "why") == {"ok": True}
    assert fake.list_jobs("/v1/jobs") == {"jobs": [], "total": 0}
    assert fake.bus_job_rows is None


def test_an_object_missing_every_member_does_not_satisfy_the_shape():
    # ``isinstance(x, BusClient)`` is unavailable (not runtime-checkable), so
    # absence of the members is the only structural negative check.
    for value in (object(), 0, "bus"):
        assert not any(hasattr(value, name) for name in ALL_MEMBERS)


def test_the_protocol_members_are_exactly_the_documented_set():
    members = getattr(__import__("typing"), "get_protocol_members", None)
    if members is None:
        pytest.skip("typing.get_protocol_members requires Python 3.13+")
    # The protocol's own registry includes the property: ten members total.
    assert set(members(BusClient)) == set(ALL_MEMBERS)


def test_a_subclass_that_overrides_nothing_returns_none_and_misses_reroute():
    class Bare(BusClient):
        pass

    instance = Bare()
    assert instance.requeue("job", "why") is None
    assert instance.submit_job({}) is None
    assert instance.purge_dead_letter("job", "why") is None
    with pytest.raises(NotImplementedError):
        instance.reroute_review("job", "route", "why")


def test_a_complete_subclass_works():
    class Echo(BusClient):
        def list_jobs(self, path):
            return {"echo": path}

        def requeue(
            self, job_id, reason, *, failed_hosts=(), avoid_models=(), override_max_retries=False, override_reason=None
        ):
            return {"echo": job_id}

        def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
            return {"echo": status}

        def submit_job(self, spec):
            return {"echo": spec}

        def submit_review(self, job_id, reviewer_route, reason):
            return {"echo": reviewer_route}

        def reroute_review(self, job_id, reviewer_route, reason):
            return {"echo": reviewer_route}

        def offer(self, job_id, hosts, reason):
            return {"echo": list(hosts)}

        def purge_dead_letter(self, job_id, reason):
            return {"echo": job_id}

        @property
        def bus_job_rows(self):
            return [{"job_id": "job"}]

    instance = Echo()
    assert instance.requeue("job", "why") == {"echo": "job"}
    assert instance.reroute_review("job", "route", "why") == {"echo": "route"}
    assert instance.offer("job", ["h1"], "why") == {"echo": ["h1"]}
    assert instance.purge_dead_letter("job", "why") == {"echo": "job"}
    assert instance.bus_job_rows == [{"job_id": "job"}]
