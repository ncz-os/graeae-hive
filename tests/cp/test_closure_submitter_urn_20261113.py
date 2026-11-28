"""The closure sweep's strong-review submit must go out as the loop's own actor.

``doctor_core.submit_job_spec`` stamps ``submitter_urn="urn:agent:doctor:pythia:unknown"``
when it is given no urn.  No doctor agent is registered any more, so the bus answered
403 "agent is not registered" to every strong review the closure sweep tried to submit
(``closure: strong review submit failed ... code=403`` every tick, 2026-11-13).  Every
other cp submitter overrides the field with ``client.actor_urn``; the closure's
``_bus_http`` adapter did not.
"""

from __future__ import annotations

from hive.cp import closure_sweep

ACTOR = "urn:agent:system:pythia:cp-loop"


class _Client:
    actor_urn = ACTOR

    def __init__(self):
        self.submitted = []

    def submit_job(self, spec):
        self.submitted.append(dict(spec))
        return {"id": "job-1"}

    def list_jobs(self, path):
        return {"jobs": []}


def test_submit_goes_out_as_the_loop_actor():
    client = _Client()
    code, resp = closure_sweep._bus_http(client)(
        "POST", "/v1/jobs", {"kind": "review:build:zeroclaw", "submitter_urn": "urn:agent:doctor:pythia:unknown"}
    )
    assert (code, resp) == (201, {"id": "job-1"})
    assert client.submitted[0]["submitter_urn"] == ACTOR


def test_submit_without_a_submitter_gets_the_loop_actor():
    client = _Client()
    closure_sweep._bus_http(client)("POST", "/v1/jobs", {"kind": "review:build:zeroclaw"})
    assert client.submitted[0]["submitter_urn"] == ACTOR
