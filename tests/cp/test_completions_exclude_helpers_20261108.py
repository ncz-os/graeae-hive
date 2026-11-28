"""Completions contain deliverables only; helper children are lifecycle activity."""
from hive.cp import work_items as wi

def _item(kind, completed=True):
    return {"root_kind": kind, "completed": completed, "id": kind}

def test_helper_items_are_not_completions():
    deliverable, helpers = wi.split_deliverable([
        _item("build:zeroclaw"),
        _item("review:build:zeroclaw"),
        _item("verify:build:zeroclaw"),
        _item("triage:verify:build:zeroclaw"),
        _item("doctor:loop"),
    ])
    assert [i["root_kind"] for i in deliverable] == ["build:zeroclaw"]
    assert len(helpers) == 4

def test_done_helper_never_changes_the_completions_total():
    items = [_item("build:zeroclaw"), _item("review:build:zeroclaw")]
    deliverable, _ = wi.split_deliverable(items)
    assert sum(1 for i in deliverable if i["completed"]) == 1

def test_is_deliverable_for_author_kinds():
    assert wi.is_deliverable_item(_item("build:zeroclaw"))
    assert not wi.is_deliverable_item(_item("review:freebuff"))
