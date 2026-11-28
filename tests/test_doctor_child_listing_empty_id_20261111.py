"""The child listings refuse a row with no id before any bus read (2026-11-11).

``GET /v1/jobs?parent_job_id=<id>`` with an EMPTY id is not "no children": the
bus ignores an empty filter and answers the whole table. On the bus host the
author-gap tick handed ``_needs_review_child_jobs`` a row keyed ``job_id`` (no
``id``), the request went out as ``/v1/jobs?parent_job_id=&limit=1000`` and the
answer was ``child listing truncated job= (1000 of 12853)`` twice per tick --
a 1000-row read of the whole queue, then a refusal that named no job.

Pinned here: the three readers that filter by ``parent_job_id`` never send a
request for an empty parent. The two strict ones raise a clear error that says
the row has no id; the best-effort purge helper skips the id.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor


class _Http:
    def __init__(self, answer=(200, {"jobs": [], "total": 0})):
        self.calls: list[tuple[str, str]] = []
        self.answer = answer

    def __call__(self, method, path, *args, **kwargs):
        self.calls.append((method, path))
        return self.answer


@pytest.fixture
def http(monkeypatch):
    fake = _Http()
    monkeypatch.setattr(doctor, "_http", fake)
    return fake


@pytest.mark.parametrize("row", [{}, {"id": ""}, {"id": "   "}, {"job_id": "01lifecycle-0000"}])
def test_child_jobs_refuse_a_row_without_an_id_before_any_read(http, row):
    with pytest.raises(RuntimeError, match="no id"):
        doctor._needs_review_child_jobs(row)
    assert http.calls == []


@pytest.mark.parametrize("row", [{}, {"id": ""}, {"job_id": "01lifecycle-0000"}])
def test_review_child_jobs_refuse_a_row_without_an_id_before_any_read(http, row):
    with pytest.raises(RuntimeError, match="no id"):
        doctor._needs_review_child_review_jobs(row)
    assert http.calls == []


def test_child_jobs_still_list_by_a_real_id(http):
    http.answer = (200, {"jobs": [{"id": "kid1", "kind": "review:x"}], "total": 1})
    kids = doctor._needs_review_child_jobs({"id": "01parent-0000"})
    assert [k["id"] for k in kids] == ["kid1"]
    assert http.calls == [("GET", "/v1/jobs?parent_job_id=01parent-0000&limit=1000")]
    assert doctor._needs_review_child_review_jobs({"id": "01parent-0000"}) == [{"id": "kid1", "kind": "review:x"}]


def test_children_of_skips_empty_parent_ids(http):
    http.answer = (200, {"jobs": [{"id": "kid1"}]})
    found = doctor._children_of(["", "  ", "01parent-0000"])
    assert found == ["kid1"]
    assert http.calls == [("GET", "/v1/jobs?parent_job_id=01parent-0000&limit=200")]
