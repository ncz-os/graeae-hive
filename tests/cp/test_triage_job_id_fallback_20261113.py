"""triage._job_id accepts the lifecycle/window shape (job_id) as well as the bus listing shape (id)."""
from hive.cp import triage


def test_job_id_reads_id_then_job_id():
    assert triage._job_id({"id": "a1"}) == "a1"
    assert triage._job_id({"job_id": "b2"}) == "b2"
    assert triage._job_id({"id": "a1", "job_id": "b2"}) == "a1"
    assert triage._job_id({}) == ""


def test_window_rows_with_job_id_are_not_malformed():
    rows = [{"job_id": "01a1d000-0000-7000-8000-000000000001", "status": "done", "kind": "build:zeroclaw"}]
    queue = triage._candidates(rows, [])
    assert all(triage._job_id(r) for r in queue)
