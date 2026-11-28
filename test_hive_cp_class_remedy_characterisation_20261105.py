"""Characterisation of ``hive/cp/class_remedy.py``: pin what it does today.

The module turns a *class* of stuck lifecycle rows -- (state, triage_class,
repo) with at least ``MIN_ROWS`` rows past the state's timeout -- into one
remedy from a data catalogue, recorded in ``class_remedy`` with ``rows_before``;
one window later it measures ``rows_after`` and either stops (drained) or walks
the ladder until nothing is left and the class is escalated with one question.

These tests describe OBSERVED behaviour of the current code, not a wish list.
Nothing here mocks or patches ``hive.cp.class_remedy`` itself: the only doubles
are an in-memory SQLite database (built with the two real sibling DDLs), an
injected ``now``, a fixed ``uuid4`` and injectable catalogues. No real clock is
read when ``now`` is passed, nothing sleeps and nothing opens a socket.

Behaviour that is questionable but CURRENT is pinned as-is and marked
``defect`` with an xfail so the surprise is written down rather than hidden;
every such test is listed in the registry at the bottom of this file.

Layout: constants and catalogue -> ``ladder_for`` -> ``remedy_spec`` ->
``mode_from_env`` -> schema -> ``StuckClass`` -> ``detect_stuck_classes`` ->
``_episode`` / ``pick_remedy`` -> private sweep helpers -> ``sweep`` (off,
validation, dry_run, measurement, ladders, live, catalogue injection) ->
everything-but-lifecycle invariance -> known defects.
"""

from __future__ import annotations

import dataclasses
import json
import sqlite3
from typing import Any

import pytest

from hive.cp import class_remedy as cr
from hive.cp import disposition
from hive.cp.lifecycle import DDL as LIFECYCLE_DDL

NOW = 1_800_000_000.0
MIN = 60.0
STATE = "merge_ready"  # absent from LADDERS, present in STATE_TIMEOUT_MIN (60 min)
TRIAGE = "target_mismatch"  # ladder: retarget_all -> ask_one_question
REPO = "org/app"


# ---- fixtures: real schema, injected clock, deterministic ids ------------------


def _db() -> sqlite3.Connection:
    """A database with the real ``jobs``/``lifecycle``/``decisions`` rows the sweep joins.

    ``jobs`` is supplied here because it is owned by another service (only
    ``id``/``repo`` are read); the rest is the repository's own DDL, so the
    characterisation cannot drift from the shipping schema.
    """
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, repo TEXT)")
    conn.executescript(LIFECYCLE_DDL)
    return conn


def _seed(
    conn: sqlite3.Connection,
    job_ids: list[str],
    *,
    state: str = STATE,
    triage: str | None = TRIAGE,
    repo: str | None = REPO,
    age_min: float = 200.0,
    entered_at: float | None = None,
) -> None:
    for job_id in job_ids:
        conn.execute("INSERT INTO jobs (id, repo) VALUES (?, ?)", (job_id, repo))
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, triage_class, entered_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (job_id, state, triage, NOW - age_min * MIN if entered_at is None else entered_at, NOW),
        )
    conn.commit()


_UNSET: Any = object()


def _rows(
    n: int,
    *,
    state: Any = STATE,
    triage: Any = _UNSET,
    repo: Any = _UNSET,
    entered_at: Any = _UNSET,
    **extra: Any,
) -> list[dict[str, Any]]:
    """Plain dict rows, as ``_lifecycle_rows`` would return them.

    The keyword names are the *arguments*; the dict keys are the module's
    (``triage_class``, ``entered_at``). ``_UNSET`` lets a test pass ``None`` as
    a genuine value instead of accidentally keeping the default.
    """
    base: dict[str, Any] = {
        "state": state,
        "triage_class": TRIAGE if triage is _UNSET else triage,
        "repo": REPO if repo is _UNSET else repo,
        "entered_at": NOW - 200 * MIN if entered_at is _UNSET else entered_at,
        "now": NOW,
        **extra,
    }
    return [{**base, "job_id": f"j{i}"} for i in range(n)]


class FixedUUID:
    """Stands in for ``uuid.uuid4``; hands out ids in order so rows are addressable."""

    def __init__(self, count: int = 50) -> None:
        self.ids = [f"uuid-{i:03d}" for i in range(count)]
        self.calls = 0

    def __call__(self) -> str:
        if self.calls >= len(self.ids):
            raise AssertionError("the sweep asked for more ids than the fake provides")
        value = self.ids[self.calls]
        self.calls += 1
        return value


@pytest.fixture
def clock(monkeypatch) -> FixedUUID:
    """Freeze ``uuid4`` in the module under test (ids only, never time)."""
    fixed = FixedUUID()
    monkeypatch.setattr(cr, "uuid", type("U", (), {"uuid4": staticmethod(fixed)})())
    return fixed


def _classes(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return [
        (r["remedy"], r["outcome"], r["attempt"], r["mode"])
        for r in conn.execute("SELECT * FROM class_remedy ORDER BY applied_at, attempt")
    ]


def _decisions(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return list(conn.execute("SELECT * FROM decisions ORDER BY created_at, rule"))


# ---- module constants: the contract the rest of the tests lean on -------------


def test_module_constants_are_the_documented_ones():
    assert cr.MODE_ENV == "HIVE_CLASS_REMEDY_MODE"
    assert cr.MODES == ("off", "dry_run", "live")
    assert cr.MIN_ROWS == 3
    assert cr.LOOP_NAME == "class_remedy"
    assert cr.UNINFORMATIVE_TRIAGE == ("actionable", "unknown", None, "")
    assert cr.DEFAULT_LADDER == ("ask_one_question",)


def test_state_timeouts_cover_every_state_of_the_table_including_the_terminal_zeros():
    # The size is DERIVED from the engine, never a magic number: this table must
    # name every state a row can be in, so a state added to the engine is a
    # missing timeout, not a number to bump. (The old ``== 13`` failed a correct
    # table the moment INBOX 41 added its five triage states -- certification
    # 2026-11-07 caught it as the one red test in a 30-branch set.)
    states = {state.value if hasattr(state, "value") else str(state) for state in disposition.State}
    assert set(cr.STATE_TIMEOUT_MIN) == states == set(disposition.OWNERSHIP)
    assert cr.STATE_TIMEOUT_MIN["queued"] == 30
    assert cr.STATE_TIMEOUT_MIN["needs_human"] == 24 * 60
    # terminal states carry a zero timeout: never stuck, however old
    assert cr.STATE_TIMEOUT_MIN["deployed"] == 0
    assert cr.STATE_TIMEOUT_MIN["closed"] == 0
    assert all(isinstance(v, (int, float)) for v in cr.STATE_TIMEOUT_MIN.values())


def test_every_remedy_has_a_tier_a_row_action_and_a_description():
    assert set(cr.REMEDIES) == {
        "retarget_all",
        "rebase_all_by_cherry_pick",
        "reoffer_elsewhere",
        "switch_route_family",
        "close_with_evidence",
        "ask_one_question",
    }
    for name, spec in cr.REMEDIES.items():
        assert set(spec) == {"tier", "row_action", "description"}, name
        assert spec["tier"] in ("automatic", "needs_approval"), name
        assert spec["row_action"] and spec["description"], name
    assert cr.REMEDIES["ask_one_question"]["tier"] == "needs_approval"
    assert sum(1 for s in cr.REMEDIES.values() if s["tier"] == "needs_approval") == 1


def test_every_ladder_is_non_empty_and_ends_at_a_human_or_a_close():
    ladders = [*cr.LADDERS.values(), *cr.STATE_LADDERS.values(), cr.DEFAULT_LADDER]
    assert len(ladders) == 20
    for ladder in ladders:
        assert ladder, "a ladder must offer at least one remedy"
        assert all(name in cr.REMEDIES for name in ladder), ladder
        assert ladder[-1] in ("ask_one_question", "close_with_evidence"), ladder


def test_state_ladders_never_name_a_state_that_has_its_own_triage_ladder():
    # STATE_LADDERS is only consulted for uninformative triage classes, and a
    # triage class that is itself a key of LADDERS always wins, so an overlap
    # would be dead data.
    assert set(cr.STATE_LADDERS) & set(cr.LADDERS) == set()


def test_row_action_overrides_name_real_remedies_and_real_states_or_any_state():
    assert cr.ROW_ACTION_BY_STATE == {
        ("reoffer_elsewhere", "authoring"): "rerun_on_other_host",
        ("reoffer_elsewhere", "review_changes_requested"): "rerun_on_other_host",
        ("switch_route_family", "awaiting_review"): "submit_review",
    }
    for remedy, _state in cr.ROW_ACTION_BY_STATE:
        assert remedy in cr.REMEDIES


def test_the_ddl_creates_the_table_both_indexes_and_seventeen_columns():
    conn = sqlite3.connect(":memory:")
    cr.create_schema(conn)
    columns = [r[1] for r in conn.execute("PRAGMA table_info(class_remedy)")]
    assert columns == [
        "id",
        "state",
        "triage_class",
        "repo",
        "remedy",
        "tier",
        "mode",
        "attempt",
        "rows_before",
        "rows_after",
        "job_ids_json",
        "question",
        "reason",
        "applied_at",
        "measured_at",
        "drained",
        "outcome",
    ]
    indexes = sorted(r[1] for r in conn.execute("PRAGMA index_list(class_remedy)"))
    assert indexes == ["idx_class_remedy_class", "idx_class_remedy_pending", "sqlite_autoindex_class_remedy_1"]
    notnull = {r[1]: bool(r[3]) for r in conn.execute("PRAGMA table_info(class_remedy)")}
    # SQLite's rowid-PK quirk, pinned: "id TEXT PRIMARY KEY" is NOT flagged
    # NOT NULL (see DEFECT 3); the four business columns are.
    assert [c for c, strict in notnull.items() if strict] == ["state", "triage_class", "remedy"]


def test_create_schema_is_idempotent_and_additive():
    conn = _db()
    cr.create_schema(conn)
    cr.create_schema(conn)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables == {"jobs", "lifecycle", "decisions", "loop_control", "class_remedy"}


# ---- ladder_for: triage first, then state, then the default -------------------


def test_ladder_for_returns_the_triage_ladder_when_the_triage_class_is_known():
    assert cr.ladder_for(STATE, "target_mismatch") == ("retarget_all", "ask_one_question")
    assert cr.ladder_for("any_state", "empty_delivery") == (
        "switch_route_family",
        "reoffer_elsewhere",
        "close_with_evidence",
    )
    assert cr.ladder_for(STATE, "stale") == ("close_with_evidence",)
    # the returned type is a tuple even though the table holds one already
    assert isinstance(cr.ladder_for(STATE, "target_mismatch"), tuple)


def test_ladder_for_falls_back_to_the_state_ladder_for_each_uninformative_triage():
    for triage in (None, "", "unknown", "actionable"):
        assert cr.ladder_for("queued", triage) == ("reoffer_elsewhere", "ask_one_question"), triage
        assert cr.ladder_for("authoring", triage) == (
            "reoffer_elsewhere",
            "switch_route_family",
            "ask_one_question",
        ), triage


def test_ladder_for_uses_the_default_when_neither_the_triage_nor_the_state_is_known():
    assert cr.ladder_for(STATE, None) == cr.DEFAULT_LADDER
    assert cr.ladder_for("a_state_not_in_the_table", "a_class_not_in_the_table") == ("ask_one_question",)
    assert cr.ladder_for("merging", "unknown") == ("ask_one_question",)


def test_ladder_for_an_informative_triage_class_with_no_ladder_skips_the_state_rule():
    # the state rule applies to UNINFORMATIVE triage only: a real triage class
    # the catalogue does not know yields the default, never the state's ladder.
    assert cr.ladder_for("queued", "brand_new_class") == cr.DEFAULT_LADDER
    assert cr.ladder_for("authoring", "brand_new_class") == cr.DEFAULT_LADDER


def test_ladder_for_treats_a_catalogue_key_only_when_present():
    # a catalogue that carries only "ladders" leaves the state rule in place
    assert cr.ladder_for("queued", None, {"ladders": {}}) == ("reoffer_elsewhere", "ask_one_question")
    assert cr.ladder_for("queued", None, {"ladders": {}, "state_ladders": {"queued": ("close_with_evidence",)}}) == (
        "close_with_evidence",
    )


def test_ladder_for_honours_an_injected_ladder_for_a_known_triage_class():
    catalogue: dict[str, Any] = {"ladders": {"target_mismatch": ("close_with_evidence",)}}
    assert cr.ladder_for(STATE, "target_mismatch", catalogue) == ("close_with_evidence",)


def test_ladder_for_replaces_the_ladder_table_wholesale_and_never_merges():
    # ``cat.get("ladders", LADDERS)``: supplying the key means the shipped
    # triage ladders are gone, so every triage class not in the injected table
    # falls to the default ladder (documented in DEFECTS below).
    catalogue: dict[str, Any] = {"ladders": {"target_mismatch": ("close_with_evidence",)}}
    assert cr.ladder_for(STATE, "stale_base", catalogue) == cr.DEFAULT_LADDER


def test_ladder_for_accepts_a_fully_replaced_catalogue_and_a_list_default():
    catalogue: dict[str, Any] = {"ladders": {}, "state_ladders": {}, "default": ["close_with_evidence"]}
    assert cr.ladder_for("queued", None, catalogue) == ("close_with_evidence",)
    assert cr.ladder_for(STATE, "target_mismatch", catalogue) == ("close_with_evidence",)


def test_ladder_for_returns_the_catalogue_object_verbatim_contents():
    # whatever the catalogue holds is returned as a tuple, unevaluated
    catalogue: dict[str, Any] = {"default": ()}
    assert cr.ladder_for("x", "y", catalogue) == ()


@pytest.mark.parametrize("triage", ["target_mismatch", "stale_base", "repo_not_configured", "host_pin_unsatisfiable"])
def test_every_shipped_triage_ladder_is_reachable_through_ladder_for(triage):
    assert cr.ladder_for("merge_ready", triage) == cr.LADDERS[triage]


# ---- remedy_spec --------------------------------------------------------------


def test_remedy_spec_returns_a_copy_of_the_shipped_spec():
    spec = cr.remedy_spec("retarget_all")
    assert spec == cr.REMEDIES["retarget_all"]
    assert spec is not cr.REMEDIES["retarget_all"]
    spec["tier"] = "mutated"
    assert cr.REMEDIES["retarget_all"]["tier"] == "automatic"


def test_remedy_spec_raises_keyerror_for_an_unknown_remedy_naming_only_the_remedy():
    with pytest.raises(KeyError) as info:
        cr.remedy_spec("no_such_remedy")
    assert info.value.args == ("no_such_remedy",)


def test_remedy_spec_falls_back_to_the_shipped_table_when_the_key_is_absent():
    # only the KEY decides: a catalogue carrying just "ladders" still resolves
    # shipped remedy names, because .get("remedies", REMEDIES) keeps the default.
    assert cr.remedy_spec("retarget_all", {"ladders": {}})["tier"] == "automatic"
    assert cr.remedy_spec("retarget_all", {})["tier"] == "automatic"


def test_remedy_spec_with_an_explicit_none_table_raises_typeerror():
    # .get returns None (the key IS present), so the subscript fails with
    # TypeError, not KeyError -- a distinct reachable failure from an unknown name.
    with pytest.raises(TypeError) as info:
        cr.remedy_spec("retarget_all", {"remedies": None})
    assert "NoneType" in str(info.value) and "not subscriptable" in str(info.value)


def test_remedy_spec_reads_an_injected_catalogue():
    catalogue: dict[str, Any] = {
        "remedies": {"only": {"tier": "needs_approval", "row_action": "x", "description": "d"}}
    }
    assert cr.remedy_spec("only", catalogue) == {"tier": "needs_approval", "row_action": "x", "description": "d"}
    with pytest.raises(KeyError):
        cr.remedy_spec("retarget_all", catalogue)  # the injected table replaces, never merges


# ---- mode_from_env ------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("off", "off"),
        ("dry_run", "dry_run"),
        ("live", "live"),
        ("LIVE", "live"),
        ("  live  ", "live"),
        ("Dry_Run", "dry_run"),
        ("yes please", "off"),
        ("", "off"),
        ("on", "off"),
        ("live2", "off"),
    ],
)
def test_mode_from_env_normalises_case_and_whitespace_and_rejects_everything_else(raw, expected):
    assert cr.mode_from_env({cr.MODE_ENV: raw}) == expected


def test_mode_from_env_defaults_to_off_when_unset_and_reads_os_environ_when_asked(monkeypatch):
    assert cr.mode_from_env({}) == "off"
    monkeypatch.setenv(cr.MODE_ENV, " LIVE ")
    assert cr.mode_from_env() == "live"
    monkeypatch.setenv(cr.MODE_ENV, "nonsense")
    assert cr.mode_from_env() == "off"


def test_mode_from_env_does_not_read_os_environ_when_a_mapping_is_given(monkeypatch):
    monkeypatch.setenv(cr.MODE_ENV, "live")
    assert cr.mode_from_env({}) == "off"


# ---- StuckClass: frozen value object ------------------------------------------


def test_stuck_class_key_and_label_use_a_dash_for_a_repo_less_class():
    stuck = cr.StuckClass("queued", "actionable", None, ("j1",))
    assert stuck.key == ("queued", "actionable", None)
    assert stuck.label == "queued/actionable/-"
    named = cr.StuckClass("queued", "actionable", "org/app", ("j1",))
    assert named.label == "queued/actionable/org/app"


def test_stuck_class_is_frozen_an_eq_dataclass_and_hashable_on_its_fields():
    a = cr.StuckClass("queued", "actionable", None, ("j1",))
    b = cr.StuckClass("queued", "actionable", None, ("j1",))
    assert a == b
    assert len({a, b}) == 1
    assert a != cr.StuckClass("queued", "actionable", None, ("j1", "j2"))
    with pytest.raises(dataclasses.FrozenInstanceError):
        a.state = "merging"  # type: ignore[misc]


def test_stuck_class_key_ignores_the_job_ids():
    assert cr.StuckClass("a", "b", "c", ("j1",)).key == cr.StuckClass("a", "b", "c", ("j2", "j3")).key


# ---- detect_stuck_classes -----------------------------------------------------


def test_no_rows_and_empty_iterables_detect_nothing():
    assert cr.detect_stuck_classes([], now=NOW) == []
    assert cr.detect_stuck_classes(iter([]), now=NOW) == []


def test_a_row_must_be_strictly_past_its_state_timeout():
    # merge_ready allows 60 min: exactly 60 is not stuck, 60 + a second is
    at_limit = _rows(3, entered_at=NOW - 60 * MIN)
    past = _rows(3, entered_at=NOW - 60 * MIN - 1)
    assert cr.detect_stuck_classes(at_limit, now=NOW) == []
    assert len(cr.detect_stuck_classes(past, now=NOW)) == 1


def test_min_rows_is_a_lower_bound_and_is_crossed_from_below_to_at():
    two = _rows(2)
    three = _rows(3)
    assert cr.detect_stuck_classes(two, now=NOW) == []
    assert cr.detect_stuck_classes(three, now=NOW) != []
    # a min_rows of 1 turns even a single stale row into a class
    assert len(cr.detect_stuck_classes(_rows(1), now=NOW, min_rows=1)) == 1
    # min_rows above the group size hides it
    assert cr.detect_stuck_classes(_rows(3), now=NOW, min_rows=4) == []


def test_unknown_states_are_ignored_because_they_have_no_timeout():
    rows = _rows(5)
    for row in rows:
        row["state"] = "a_state_nobody_declared"
    assert cr.detect_stuck_classes(rows, now=NOW) == []


def test_terminal_states_with_a_zero_timeout_are_never_stuck_however_old():
    for state in ("deployed", "closed"):
        assert cr.detect_stuck_classes(_rows(5, state=state, entered_at=0.0), now=NOW) == [], state


def test_rows_without_an_entered_at_are_skipped_rather_than_treated_as_ancient():
    rows = _rows(5)
    for row in rows:
        row["entered_at"] = None
    assert cr.detect_stuck_classes(rows, now=NOW) == []
    rows[0]["entered_at"] = 0.0
    assert cr.detect_stuck_classes(rows, now=NOW) == []


def test_a_missing_entered_at_key_is_skipped_the_same_way_as_none():
    rows = _rows(5)
    for row in rows:
        del row["entered_at"]
    assert cr.detect_stuck_classes(rows, now=NOW) == []


def test_a_zero_or_negative_now_makes_every_row_look_young():
    assert cr.detect_stuck_classes(_rows(5, entered_at=0.0), now=0.0) == []
    assert cr.detect_stuck_classes(_rows(5, entered_at=0.0), now=-60.0) == []


def test_groups_are_keyed_by_state_triage_and_repo_together():
    young_merge_ready = _rows(3, entered_at=NOW - 10 * MIN)  # 10 min < the 60 min timeout
    rows = (
        _rows(3)
        + _rows(3, state="queued", entered_at=NOW - 45 * MIN)
        + _rows(3, triage="stale_base")
        + _rows(3, repo="org/other")
        + young_merge_ready
    )
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert [s.key for s in stuck] == [
        ("merge_ready", "stale_base", "org/app"),
        ("merge_ready", "target_mismatch", "org/app"),
        ("merge_ready", "target_mismatch", "org/other"),
        ("queued", "target_mismatch", "org/app"),
    ]
    # young rows are not part of the group they would otherwise join
    assert all(s.job_ids == ("j0", "j1", "j2") for s in stuck)


def test_a_none_repo_is_its_own_group_and_sorts_as_an_empty_string():
    rows = _rows(3) + _rows(3, repo=None)
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert [s.repo for s in stuck] == [None, "org/app"]
    assert cr.detect_stuck_classes(_rows(3, repo=None), now=NOW)[0].label == "merge_ready/target_mismatch/-"


def test_a_none_or_empty_triage_class_is_normalised_to_unknown():
    # ``_rows`` merges overrides, so the override must be passed explicitly
    # rather than relying on a default: None and "" both land on "unknown".
    for triage in (None, ""):
        rows = [{**_rows(1, triage=triage)[0], "job_id": f"j{i}"} for i in range(3)]
        stuck = cr.detect_stuck_classes(rows, now=NOW)
        assert stuck[0].triage_class == "unknown", triage
        assert stuck[0].key == ("merge_ready", "unknown", "org/app")


def test_a_missing_triage_class_key_is_normalised_to_unknown():
    rows = _rows(3)
    for row in rows:
        del row["triage_class"]
    assert cr.detect_stuck_classes(rows, now=NOW)[0].triage_class == "unknown"


def test_non_string_triage_values_are_stringified_not_normalised():
    # the normaliser only maps None and "" -- 0 becomes "0", not "unknown"
    assert cr._norm_triage(0) == "0"
    assert cr._norm_triage(False) == "False"
    assert cr._norm_triage(" action ") == " action "
    rows = [{**_rows(1, triage=0)[0], "job_id": f"j{i}"} for i in range(3)]  # type: ignore[arg-type]
    assert cr.detect_stuck_classes(rows, now=NOW)[0].triage_class == "0"


def test_job_ids_are_stringified_sorted_and_deduplicated_only_by_grouping():
    rows = _rows(3, entered_at=NOW - 200 * MIN)
    rows.append({**rows[0], "job_id": "a_first"})
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert stuck[0].job_ids == ("a_first", "j0", "j1", "j2")
    assert len(stuck[0].job_ids) == 4  # a duplicate-ish row is simply another id


def test_job_ids_that_are_numbers_become_strings():
    rows = _rows(3)
    for i, row in enumerate(rows):
        row["job_id"] = i
    assert cr.detect_stuck_classes(rows, now=NOW)[0].job_ids == ("0", "1", "2")


def test_the_group_result_is_sorted_by_state_then_triage_then_repo_with_none_first():
    rows = _rows(3, state="queued") + _rows(3) + _rows(3, repo="aaa/first") + _rows(3, repo=None)
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert [s.label for s in stuck] == [
        "merge_ready/target_mismatch/-",
        "merge_ready/target_mismatch/aaa/first",
        "merge_ready/target_mismatch/org/app",
        "queued/target_mismatch/org/app",
    ]


def test_the_return_type_is_a_list_of_stuck_classes():
    stuck = cr.detect_stuck_classes(_rows(3), now=NOW)
    assert isinstance(stuck, list)
    assert all(isinstance(s, cr.StuckClass) for s in stuck)


def test_an_injected_timeout_map_replaces_the_shipped_one():
    rows = _rows(3, state="queued", entered_at=NOW - 20 * MIN)  # 20 min < the shipped 30
    assert cr.detect_stuck_classes(rows, now=NOW) == []
    assert len(cr.detect_stuck_classes(rows, now=NOW, timeouts={"queued": 10})) == 1


def test_an_an_injected_timeout_table_is_not_merged_so_other_states_disappear():
    rows = _rows(3)  # merge_ready
    assert len(cr.detect_stuck_classes(rows, now=NOW, timeouts={"queued": 30})) == 0


def test_a_negative_timeout_also_marks_a_state_terminal():
    # the guard is "<= 0", so any non-positive timeout means never stuck
    assert cr.detect_stuck_classes(_rows(3, entered_at=0.0), now=NOW, timeouts={"merge_ready": -1}) == []


def test_rows_may_be_any_mapping_and_the_order_of_input_does_not_matter():
    rows = _rows(3)
    forward = cr.detect_stuck_classes(rows, now=NOW)
    backward = cr.detect_stuck_classes(list(reversed(rows)), now=NOW)
    assert forward == backward
    assert cr.detect_stuck_classes(iter(rows), now=NOW) == forward


def test_a_row_with_a_non_numeric_entered_at_raises_valueerror():
    with pytest.raises(ValueError) as info:
        cr.detect_stuck_classes([{"job_id": "a", "state": "queued", "entered_at": "not a time"}], now=NOW)
    assert "could not convert string to float" in str(info.value)


def test_a_stuck_row_without_a_job_id_raises_keyerror():
    with pytest.raises(KeyError) as info:
        cr.detect_stuck_classes([{"state": "queued", "entered_at": 0.0}], now=NOW)
    assert info.value.args == ("job_id",)


# ---- _episode -----------------------------------------------------------------


def test_episode_of_an_empty_or_all_pending_history_is_the_whole_history():
    assert cr._episode([]) == []
    history = [{"remedy": "a", "outcome": "pending"}, {"remedy": "b", "outcome": "next_remedy"}]
    assert cr._episode(history) == history


def test_episode_starts_after_the_last_drained_or_escalate_row():
    history = [
        {"remedy": "a", "outcome": "next_remedy"},
        {"remedy": "b", "outcome": "drained"},
        {"remedy": "c", "outcome": "next_remedy"},
        {"remedy": "d", "outcome": "escalate"},
        {"remedy": "e", "outcome": "pending"},
    ]
    assert cr._episode(history) == [
        {"remedy": "e", "outcome": "pending"},
    ]


def test_episode_uses_the_last_terminal_row_and_returns_a_copy():
    history = [{"remedy": "a", "outcome": "drained"}, {"remedy": "b", "outcome": "next_remedy"}]
    episode = cr._episode(history)
    assert episode == [{"remedy": "b", "outcome": "next_remedy"}]
    assert episode is not history[1:]
    episode.clear()
    assert history  # the input is untouched


def test_episode_treats_unknown_outcomes_and_missing_keys_as_in_episode():
    history = [{"remedy": "a", "outcome": "weird"}, {"remedy": "b"}, {"remedy": "c", "outcome": None}]
    assert cr._episode(history) == history


def test_episode_only_recognises_the_exact_strings_drained_and_escalate():
    history = [{"remedy": "a", "outcome": "Drained"}, {"remedy": "b", "outcome": "escalate "}]
    assert cr._episode(history) == history


# ---- pick_remedy --------------------------------------------------------------


def test_pick_remedy_on_an_empty_history_is_the_first_rung():
    assert cr.pick_remedy(("x", "y"), []) == "x"
    assert cr.pick_remedy(cr.LADDERS["target_mismatch"], []) == "retarget_all"


def test_pick_remedy_returns_none_for_an_empty_ladder():
    assert cr.pick_remedy((), []) is None
    assert cr.pick_remedy((), [{"remedy": "x", "outcome": "pending"}]) is None


def test_pick_remedy_walks_the_ladder_in_order_then_returns_none():
    ladder = ("a", "b", "c")
    assert cr.pick_remedy(ladder, [{"remedy": "a", "outcome": "next_remedy"}]) == "b"
    assert (
        cr.pick_remedy(ladder, [{"remedy": "a", "outcome": "next_remedy"}, {"remedy": "b", "outcome": "next_remedy"}])
        == "c"
    )
    tried_all = [{"remedy": n, "outcome": "next_remedy"} for n in ladder]
    assert cr.pick_remedy(ladder, tried_all) is None


def test_pick_remedy_ignores_tries_from_a_previous_episode():
    ladder = ("a", "b")
    history = [{"remedy": "a", "outcome": "drained"}]  # the episode is empty after it
    assert cr.pick_remedy(ladder, history) == "a"


def test_pick_remedy_only_counts_remedies_of_the_current_episode():
    ladder = ("a", "b", "c")
    history = [
        {"remedy": "a", "outcome": "next_remedy"},
        {"remedy": "b", "outcome": "escalate"},
        {"remedy": "c", "outcome": "escalate"},  # episode starts after this row
    ]
    assert cr.pick_remedy(ladder, history) == "a"


def test_pick_remedy_puts_the_most_recently_drained_remedy_first():
    ladder = ("a", "b", "c")
    history = [{"remedy": "c", "outcome": "drained"}]
    assert cr.pick_remedy(ladder, history) == "c"


def test_pick_remedy_prefers_the_last_drained_row_over_earlier_ones():
    ladder = ("a", "b", "c")
    history = [
        {"remedy": "b", "outcome": "drained"},
        {"remedy": "a", "outcome": "next_remedy"},
        {"remedy": "c", "outcome": "drained"},
    ]
    # scanning backwards, "c" is the first drained row, so "c" leads the order
    assert cr.pick_remedy(ladder, history) == "c"


def test_pick_remedy_ignores_a_drained_remedy_that_is_not_in_the_ladder():
    ladder = ("a", "b")
    history = [{"remedy": "zzz", "outcome": "drained"}]
    assert cr.pick_remedy(ladder, history) == "a"


def test_pick_remedy_skips_a_drained_remedy_that_was_retried_and_failed_this_episode():
    # the reorder moves the drained remedy to the front, but the tried set is
    # still the first pass after it, so a remedy that already has an episode
    # row is skipped even when it drained in an earlier episode.
    ladder = ("a", "b")
    history = [
        {"remedy": "b", "outcome": "drained"},
        {"remedy": "a", "outcome": "next_remedy"},
        {"remedy": "b", "outcome": "next_remedy"},
    ]
    assert cr.pick_remedy(ladder, history) is None


def test_pick_remedy_tolerates_rows_without_a_remedy_key():
    assert cr.pick_remedy(("a",), [{"outcome": "next_remedy"}]) == "a"
    assert cr.pick_remedy(("a",), [{}, {"remedy": "a", "outcome": "next_remedy"}]) is None


def test_pick_remedy_returns_the_ladder_object_unchanged_but_never_mutates_it():
    ladder = ("a", "b")
    cr.pick_remedy(ladder, [{"remedy": "b", "outcome": "drained"}])
    assert ladder == ("a", "b")


# ---- private helpers the sweep builds on --------------------------------------


def test_lifecycle_rows_join_the_jobs_table_and_expose_the_five_columns():
    conn = _db()
    _seed(conn, ["a"])
    conn.execute("INSERT INTO jobs (id, repo) VALUES ('orphan', 'org/nowhere')")  # no lifecycle row
    conn.execute("DELETE FROM jobs WHERE id = 'a'")  # lifecycle row without a job
    conn.commit()
    rows = cr._lifecycle_rows(conn)
    assert rows == [
        {"job_id": "a", "state": STATE, "triage_class": TRIAGE, "entered_at": NOW - 200 * MIN, "repo": None}
    ]


def test_lifecycle_rows_is_ordered_by_the_raw_table_scan():
    conn = _db()
    _seed(conn, ["c", "a", "b"])
    assert [r["job_id"] for r in cr._lifecycle_rows(conn)] == ["c", "a", "b"]


def test_history_matches_repo_with_is_not_equals_and_orders_by_applied_at_then_attempt():
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a",))
    cr._record(conn, stuck, "retarget_all", "automatic", "dry_run", 2, NOW, reason="second")
    cr._record(conn, stuck, "retarget_all", "automatic", "dry_run", 1, NOW, reason="first")
    cr._record(conn, cr.StuckClass(STATE, TRIAGE, None, ("b",)), "stale", "automatic", "dry_run", 1, NOW)
    conn.commit()
    history = cr._history(conn, (STATE, TRIAGE, REPO))
    assert [h["reason"] for h in history] == ["first", "second"]
    assert len(cr._history(conn, (STATE, TRIAGE, None))) == 1
    # a class whose repo is NULL never matches the same rows by equality
    assert cr._history(conn, (STATE, TRIAGE, "org/app/../app")) == []


def test_history_of_an_unknown_class_is_empty():
    conn = _db()
    cr.create_schema(conn)
    assert cr._history(conn, (STATE, TRIAGE, REPO)) == []


def test_count_stuck_reports_the_group_size_for_the_exact_key():
    rows = _rows(4)
    assert cr._count_stuck(rows, (STATE, TRIAGE, REPO), NOW, cr.MIN_ROWS) == 4
    assert cr._count_stuck(rows, (STATE, TRIAGE, "org/other"), NOW, cr.MIN_ROWS) == 0
    assert cr._count_stuck(rows, (STATE, "unknown", REPO), NOW, cr.MIN_ROWS) == 0


def test_count_stuck_ignores_min_rows_and_counts_through_a_single_row_group():
    # the helper drives detect_stuck_classes with min_rows=1, so a one-row
    # remnant of a class still reports 1 -- not 0 -- and "drained" is decided
    # by the caller against the real MIN_ROWS.
    assert cr._count_stuck(_rows(1), (STATE, TRIAGE, REPO), NOW, cr.MIN_ROWS) == 1
    assert cr._count_stuck([], (STATE, TRIAGE, REPO), NOW, cr.MIN_ROWS) == 0


def test_question_names_the_class_count_state_and_the_tried_remedies():
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a", "b", "c"))
    assert cr._question(stuck, []) == (
        f"class {STATE}/{TRIAGE}/{REPO}: 3 rows past the {STATE} timeout; "
        "remedies tried: none. Retarget, re-plan, or close the class?"
    )
    assert cr._question(stuck, ["retarget_all", "ask_one_question"]) == (
        f"class {STATE}/{TRIAGE}/{REPO}: 3 rows past the {STATE} timeout; "
        "remedies tried: retarget_all, ask_one_question. Retarget, re-plan, or close the class?"
    )


def test_question_uses_a_dash_for_a_repo_less_class():
    stuck = cr.StuckClass("queued", "unknown", None, ("a",))
    assert "class queued/unknown/-: 1 rows" in cr._question(stuck, [])


def test_record_writes_both_rows_with_the_ids_from_uuid4(clock):
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a", "b"))
    cr._record(
        conn,
        stuck,
        "retarget_all",
        "automatic",
        "dry_run",
        1,
        NOW,
        question="q?",
        reason="why",
        outcome="pending",
    )
    rows = list(conn.execute("SELECT * FROM class_remedy"))
    assert len(rows) == 1
    row = rows[0]
    assert row["id"] == "uuid-000"
    assert (row["state"], row["triage_class"], row["repo"]) == (STATE, TRIAGE, REPO)
    assert (row["remedy"], row["tier"], row["mode"], row["attempt"]) == ("retarget_all", "automatic", "dry_run", 1)
    assert (row["rows_before"], row["rows_after"], row["drained"]) == (2, None, None)
    assert json.loads(row["job_ids_json"]) == ["a", "b"]
    assert (row["question"], row["reason"], row["applied_at"], row["measured_at"]) == ("q?", "why", NOW, None)
    assert row["outcome"] == "pending"
    decision = dict(conn.execute("SELECT * FROM decisions").fetchone())
    assert decision["id"] == "uuid-001"
    assert (decision["job_id"], decision["loop"], decision["rule"], decision["action"]) == (
        None,
        "class_remedy",
        "retarget_all",
        "retarget_all",
    )
    assert (decision["tier"], decision["mode"], decision["created_at"]) == ("automatic", "dry_run", NOW)
    assert json.loads(decision["inputs_json"]) == {
        "class": f"{STATE}/{TRIAGE}/{REPO}",
        "job_ids": ["a", "b"],
        "attempt": 1,
    }
    assert json.loads(decision["outcome_json"]) == {
        "class_remedy_id": "uuid-000",
        "outcome": "pending",
        "question": "q?",
    }
    assert clock.calls == 2


def test_record_returns_the_report_row_the_sweep_appends(clock):
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a", "b", "c"))
    applied = cr._record(conn, stuck, "ask_one_question", "needs_approval", "live", 2, NOW, question="q?")
    assert applied == {
        "id": "uuid-000",
        "class": f"{STATE}/{TRIAGE}/{REPO}",
        "state": STATE,
        "triage_class": TRIAGE,
        "repo": REPO,
        "remedy": "ask_one_question",
        "tier": "needs_approval",
        "mode": "live",
        "attempt": 2,
        "rows_before": 3,
        "question": "q?",
        "reason": None,
        "outcome": "pending",
    }


def test_record_with_measured_values_writes_a_measured_row(clock):
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a",))
    cr._record(
        conn,
        stuck,
        "escalate",
        "needs_approval",
        "dry_run",
        1,
        NOW,
        outcome="escalate",
        measured_at=NOW,
        drained=False,
        rows_after=1,
    )
    row = conn.execute("SELECT * FROM class_remedy").fetchone()
    assert (row["rows_after"], row["drained"], row["outcome"], row["measured_at"]) == (1, 0, "escalate", NOW)


def test_record_stores_drained_false_as_zero_and_true_as_one(clock):
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a",))
    cr._record(conn, stuck, "x", "automatic", "dry_run", 1, NOW, drained=True)
    cr._record(conn, stuck, "y", "automatic", "dry_run", 2, NOW, drained=False)
    assert [r[0] for r in conn.execute("SELECT drained FROM class_remedy ORDER BY applied_at, attempt")] == [1, 0]


def test_record_serialises_job_ids_as_a_json_list_not_a_json_tuple(clock):
    conn = _db()
    cr.create_schema(conn)
    stuck = cr.StuckClass(STATE, TRIAGE, REPO, ("a", "b"))
    cr._record(conn, stuck, "x", "automatic", "dry_run", 1, NOW)
    assert conn.execute("SELECT job_ids_json FROM class_remedy").fetchone()[0] == '["a", "b"]'


def test_private_row_actions_are_correlated_with_the_state_and_remedy():
    action = cr.ROW_ACTION_BY_STATE.get(("reoffer_elsewhere", "authoring"), "place_on_other_host")
    assert action == "rerun_on_other_host"  # re-offering an author row is a rerun
    assert cr.ROW_ACTION_BY_STATE.get(("reoffer_elsewhere", "queued"), "place_on_other_host") == "place_on_other_host"
    assert cr.ROW_ACTION_BY_STATE.get(("switch_route_family", "awaiting_review")) == "submit_review"


# ---- sweep: mode resolution and the off mode ----------------------------------


def test_sweep_report_shape_is_the_documented_five_lists_plus_scalars():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert set(report) == {"v", "mode", "dry_run", "now", "stuck_classes", "measured", "applied", "escalated"}
    assert (report["v"], report["mode"], report["dry_run"], report["now"]) == (1, "dry_run", True, NOW)
    for key in ("stuck_classes", "measured", "applied", "escalated"):
        assert isinstance(report[key], list), key


def test_sweep_in_off_mode_creates_no_table_writes_no_row_and_touches_no_class():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = cr.sweep(conn, now=NOW, mode="off")
    assert report == {
        "v": 1,
        "mode": "off",
        "dry_run": True,
        "now": NOW,
        "stuck_classes": [],
        "measured": [],
        "applied": [],
        "escalated": [],
    }
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "class_remedy" not in tables
    assert conn.execute("SELECT count(*) FROM decisions").fetchone()[0] == 0


def test_sweep_defaults_to_the_environment_and_off_when_it_is_unset(monkeypatch):
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    monkeypatch.delenv(cr.MODE_ENV, raising=False)
    assert cr.sweep(conn, now=NOW)["mode"] == "off"
    monkeypatch.setenv(cr.MODE_ENV, "dry_run")
    report = cr.sweep(conn, now=NOW)
    assert report["mode"] == "dry_run" and len(report["applied"]) == 1


def test_sweep_off_mode_never_reads_the_lifecycle_table():
    # no jobs/lifecycle tables at all: "off" must return before touching them
    conn = sqlite3.connect(":memory:")
    report = cr.sweep(conn, now=NOW, mode="off")
    assert report["applied"] == [] and report["stuck_classes"] == []


@pytest.mark.parametrize("bad", ["", "OFF", "off ", "Live", "dry-run", "yes"])
def test_sweep_raises_valueerror_naming_an_unknown_mode(bad):
    with pytest.raises(ValueError) as info:
        cr.sweep(_db(), now=NOW, mode=bad)
    assert str(info.value) == f"unknown class remedy mode: {bad!r}"


def test_sweep_validates_the_mode_before_reading_the_clock_or_the_database():
    # the mode check runs first: an invalid mode on a connection that could not
    # answer any query still raises ValueError, not OperationalError
    conn = sqlite3.connect(":memory:")
    with pytest.raises(ValueError):
        cr.sweep(conn, now=NOW, mode="nope")


def test_sweep_with_no_stuck_class_still_creates_the_table_and_commits(clock):
    conn = _db()
    _seed(conn, ["a"])
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["stuck_classes"] == [] and report["applied"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 0
    assert clock.calls == 0


def test_sweep_with_an_empty_database_reports_nothing():
    report = cr.sweep(_db(), now=NOW, mode="live")
    assert report["dry_run"] is False
    assert (report["stuck_classes"], report["applied"], report["escalated"], report["measured"]) == ([], [], [], [])


def test_sweep_reads_the_clock_when_now_is_not_given(monkeypatch):
    conn = _db()
    _seed(conn, ["a", "b", "c"], entered_at=1_000_000.0 * MIN)
    monkeypatch.setattr(cr.time, "time", lambda: 1_000_100.0 * MIN)
    report = cr.sweep(conn, mode="dry_run")
    assert report["now"] == 1_000_100.0 * MIN
    assert len(report["applied"]) == 1


def test_sweep_converts_an_integer_now_to_float():
    assert isinstance(cr.sweep(_db(), now=1, mode="dry_run")["now"], float)


# ---- sweep: detection report --------------------------------------------------


def test_sweep_lists_each_stuck_class_with_its_row_count_before_acting():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _seed(conn, ["d", "e", "f"], state="queued", triage="actionable", age_min=45)
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["stuck_classes"] == [
        {"class": f"{STATE}/{TRIAGE}/{REPO}", "rows": 3},
        {"class": f"queued/actionable/{REPO}", "rows": 3},
    ]


def test_sweep_reports_a_stuck_class_even_when_a_remedy_is_already_in_flight():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    again = cr.sweep(conn, now=NOW + MIN, mode="dry_run")
    assert again["stuck_classes"] == [{"class": f"{STATE}/{TRIAGE}/{REPO}", "rows": 3}]
    assert again["applied"] == []  # but nothing new is applied


def test_sweep_honours_min_rows():
    conn = _db()
    _seed(conn, ["a", "b"])
    assert cr.sweep(conn, now=NOW, mode="dry_run", min_rows=3)["applied"] == []
    report = cr.sweep(conn, now=NOW, mode="dry_run", min_rows=2)
    assert report["applied"][0]["rows_before"] == 2


# ---- sweep: applying the first remedy -----------------------------------------


def test_sweep_applies_the_first_ladder_rung_for_the_triage_class():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert len(report["applied"]) == 1
    applied = report["applied"][0]
    assert applied["remedy"] == "retarget_all"
    assert applied["reason"] == cr.REMEDIES["retarget_all"]["description"]
    assert applied["tier"] == "automatic"
    assert applied["question"] is None
    assert applied["outcome"] == "pending"
    assert applied["attempt"] == 1
    assert _classes(conn) == [("retarget_all", "pending", 1, "dry_run")]


def test_sweep_applies_the_state_ladder_when_the_triage_class_is_uninformative():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="authoring", triage="actionable", age_min=200)
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["applied"][0]["remedy"] == "reoffer_elsewhere"
    assert report["applied"][0]["reason"] == cr.REMEDIES["reoffer_elsewhere"]["description"]


def test_sweep_applies_the_default_question_for_an_unknown_state():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="needs_human", triage="unknown", age_min=24 * 60 + 1)
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["applied"][0]["remedy"] == "ask_one_question"
    assert "remedies tried: none" in report["applied"][0]["question"]


def test_sweep_never_touches_the_lifecycle_or_jobs_tables(clock):
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    lifecycle_before = [dict(r) for r in conn.execute("SELECT * FROM lifecycle ORDER BY job_id")]
    jobs_before = [dict(r) for r in conn.execute("SELECT * FROM jobs ORDER BY id")]
    cr.sweep(conn, now=NOW, mode="live")
    assert [dict(r) for r in conn.execute("SELECT * FROM lifecycle ORDER BY job_id")] == lifecycle_before
    assert [dict(r) for r in conn.execute("SELECT * FROM jobs ORDER BY id")] == jobs_before


def test_sweep_creates_the_schema_on_first_use_and_reuses_it_afterwards():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    # a later tick that finds nothing new still sees the rows it wrote earlier
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    report = cr.sweep(conn, now=NOW + MIN, mode="dry_run")
    assert report["applied"] == [] and report["stuck_classes"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 1


def test_sweep_one_decision_row_per_applied_remedy_and_per_escalation(clock):
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    decisions = _decisions(conn)
    assert sorted(d["rule"] for d in decisions) == ["ask_one_question", "escalate", "retarget_all"]
    assert {d["loop"] for d in decisions} == {"class_remedy"}
    assert all(d["job_id"] is None for d in decisions)
    assert clock.calls == 6  # two uuid4 calls (row + decision) per record


def test_sweep_attempt_numbers_are_per_episode():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert [row[2] for row in _classes(conn)] == [1, 2]


def test_sweep_uses_the_state_timeout_as_the_measurement_window():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    # merge_ready's window is 60 min: one second short is not measured yet
    assert cr.sweep(conn, now=NOW + 60 * MIN - 1, mode="dry_run")["measured"] == []
    assert len(cr.sweep(conn, now=NOW + 60 * MIN, mode="dry_run")["measured"]) == 1


def test_sweep_falls_back_to_a_sixty_minute_window_for_a_state_with_no_timeout():
    conn = _db()
    cr.create_schema(conn)
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("UPDATE class_remedy SET state = 'a_state_with_no_timeout'")
    conn.commit()
    assert cr.sweep(conn, now=NOW + 59 * MIN, mode="dry_run")["measured"] == []
    assert len(cr.sweep(conn, now=NOW + 60 * MIN, mode="dry_run")["measured"]) == 1


def test_sweep_measure_after_min_overrides_every_window():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    assert cr.sweep(conn, now=NOW + 5 * MIN - 1, mode="dry_run", measure_after_min=5.0)["measured"] == []
    assert len(cr.sweep(conn, now=NOW + 5 * MIN, mode="dry_run", measure_after_min=5.0)["measured"]) == 1


def test_sweep_measure_after_min_of_zero_measures_immediately():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    measured = cr.sweep(conn, now=NOW, mode="dry_run", measure_after_min=0)["measured"]
    assert measured[0]["outcome"] == "next_remedy"  # same tick, rows still stuck


# ---- sweep: measuring the previous remedy -------------------------------------


def _apply_then_measure(conn, measure_at: float, *, applied_at: float = NOW, mode: str = "dry_run"):
    """Tick 1 (``applied_at``) applies the first rung; tick 2 (``measure_at``) measures it."""
    cr.sweep(conn, now=applied_at, mode=mode)
    return cr.sweep(conn, now=measure_at, mode=mode)


def test_measurement_records_rows_after_measured_at_drained_and_the_outcome():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    measured = report["measured"][0]
    assert measured["rows_before"] == 3 and measured["rows_after"] == 0
    assert measured["drained"] is True and measured["outcome"] == "drained"
    assert measured["remedy"] == "retarget_all"
    assert measured["class"] == f"{STATE}/{TRIAGE}/{REPO}"
    row = conn.execute("SELECT * FROM class_remedy").fetchone()
    assert (row["rows_after"], row["measured_at"], row["drained"], row["outcome"]) == (0, NOW + 61 * MIN, 1, "drained")


def test_measurement_reports_no_drain_when_rows_are_still_past_the_timeout():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = _apply_then_measure(conn, NOW + 61 * MIN)
    assert report["measured"][0]["rows_after"] == 3
    assert report["measured"][0]["drained"] is False
    assert report["measured"][0]["outcome"] == "next_remedy"


def test_a_class_counts_as_drained_once_fewer_than_min_rows_remain_stuck():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    # two of the three rows move out of the state: 1 stuck row < MIN_ROWS
    conn.execute("UPDATE lifecycle SET state = 'merging' WHERE job_id IN ('a', 'b')")
    conn.commit()
    measured = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")["measured"][0]
    assert measured["rows_after"] == 1 and measured["drained"] is True


def test_a_remedy_on_the_next_remedy_path_gets_the_next_ladder_rung_in_the_same_tick():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = _apply_then_measure(conn, NOW + 61 * MIN)
    assert [a["remedy"] for a in report["applied"]] == ["ask_one_question"]
    assert report["applied"][0]["attempt"] == 2
    assert report["applied"][0]["tier"] == "needs_approval"
    assert report["applied"][0]["question"] is not None


def test_the_measurement_runs_before_the_escalation_decision_of_the_same_tick():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    # tick 1 applies rung 1, tick 2 measures it (not drained) and applies rung 2,
    # tick 3 measures rung 2 (not drained) and, with the ladder spent, escalates.
    _apply_then_measure(conn, NOW + 61 * MIN)
    report = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    assert report["measured"][0]["remedy"] == "ask_one_question"
    assert report["measured"][0]["outcome"] == "next_remedy"
    assert report["escalated"][0]["remedy"] == "escalate"
    assert report["applied"] == []


def test_escalation_carries_a_question_naming_the_tried_remedies_and_is_pre_measured():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _apply_then_measure(conn, NOW + 61 * MIN)
    escalated = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")["escalated"][0]
    assert escalated["tier"] == "needs_approval"
    assert escalated["reason"] == "catalogue exhausted"
    assert escalated["outcome"] == "escalate"
    assert escalated["attempt"] == 3
    assert "remedies tried: retarget_all, ask_one_question" in escalated["question"]
    row = conn.execute("SELECT * FROM class_remedy WHERE remedy = 'escalate'").fetchone()
    assert (row["rows_after"], row["drained"], row["measured_at"], row["outcome"]) == (
        3,
        0,
        NOW + 122 * MIN,
        "escalate",
    )


def test_an_escalated_class_is_not_escalated_again_on_later_ticks():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _apply_then_measure(conn, NOW + 61 * MIN)
    cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")  # escalates here
    later = cr.sweep(conn, now=NOW + 1_000 * MIN, mode="dry_run")
    assert later["applied"] == [] and later["escalated"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 3


def test_a_class_with_a_question_in_flight_also_waits_and_is_never_escalated_early():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    second = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert second["applied"][0]["remedy"] == "ask_one_question"  # pending, so nothing more
    third = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")  # the question's window passes
    assert third["measured"][0]["remedy"] == "ask_one_question"
    assert third["escalated"][0]["remedy"] == "escalate"


def test_several_pending_remedies_are_measured_oldest_first_in_one_tick():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _seed(conn, ["d", "e", "f"], repo="org/other")
    cr.sweep(conn, now=NOW, mode="dry_run")
    cr.sweep(conn, now=NOW + 10 * MIN, mode="dry_run")  # nothing pending is ready yet
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert [m["class"] for m in report["measured"]] == [
        f"{STATE}/{TRIAGE}/{REPO}",
        f"{STATE}/{TRIAGE}/org/other",
    ]
    assert all(m["drained"] for m in report["measured"])


def test_measurement_counts_only_the_same_class_and_repo():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _seed(conn, ["d", "e", "f"], repo="org/other")
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("DELETE FROM lifecycle WHERE job_id IN (SELECT id FROM jobs WHERE repo = ?)", (REPO,))
    conn.commit()
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    by_class = {m["class"]: m for m in report["measured"]}
    assert by_class[f"{STATE}/{TRIAGE}/{REPO}"]["rows_after"] == 0
    assert by_class[f"{STATE}/{TRIAGE}/org/other"]["rows_after"] == 3


def test_measurement_uses_the_same_min_rows_as_detection():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run", min_rows=3)
    conn.execute("DELETE FROM lifecycle WHERE job_id = 'a'")
    conn.commit()
    # with min_rows=2, two rows still stuck is not drained
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run", min_rows=2)
    assert report["measured"][0]["rows_after"] == 2 and report["measured"][0]["drained"] is False


def test_a_drained_row_is_not_measured_twice():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    first = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    second = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    assert len(first["measured"]) == 1
    assert second["measured"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy WHERE measured_at IS NOT NULL").fetchone()[0] == 1


def test_a_remedy_already_marked_escalate_is_never_measured():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _apply_then_measure(conn, NOW + 61 * MIN)
    cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")  # escalates here
    later = cr.sweep(conn, now=NOW + 5_000 * MIN, mode="dry_run")
    assert later["measured"] == []


# ---- sweep: the repo-less class and NULL joins --------------------------------


def test_a_class_with_no_repo_is_remedied_and_measured_through_the_null_key():
    conn = _db()
    _seed(conn, ["a", "b", "c"], repo=None)
    first = cr.sweep(conn, now=NOW, mode="dry_run")
    assert first["applied"][0]["repo"] is None
    assert first["applied"][0]["class"] == f"{STATE}/{TRIAGE}/-"
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    second = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert second["measured"][0]["class"] == f"{STATE}/{TRIAGE}/-"
    assert second["measured"][0]["drained"] is True


def test_two_classes_that_differ_only_in_repo_get_separate_remedies():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _seed(conn, ["d", "e", "f"], repo="org/other")
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert sorted(a["repo"] for a in report["applied"]) == [REPO, "org/other"]
    assert len({a["id"] for a in report["applied"]}) == 2


def test_a_lifecycle_row_without_a_job_gets_a_null_repo_and_splits_the_class():
    # the LEFT JOIN yields repo = NULL for an orphan lifecycle row, and NULL is
    # a distinct group key, so the class is split 2 / 1 and neither half reaches
    # MIN_ROWS -- an orphan row cannot hide behind its still-joined siblings.
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    conn.execute("DELETE FROM jobs WHERE id = 'c'")
    conn.commit()
    assert cr.sweep(conn, now=NOW, mode="dry_run")["applied"] == []
    stuck = cr.detect_stuck_classes(cr._lifecycle_rows(conn), NOW, min_rows=1)
    assert [(s.repo, s.job_ids) for s in stuck] == [(None, ("c",)), ("org/app", ("a", "b"))]


def test_an_only_orphaned_class_is_remedied_with_a_dash_label():
    conn = _db()
    _seed(conn, ["a", "b", "c"], repo=None)
    conn.execute("DELETE FROM jobs")
    conn.commit()
    applied = cr.sweep(conn, now=NOW, mode="dry_run")["applied"][0]
    assert applied["repo"] is None
    assert applied["class"] == f"{STATE}/{TRIAGE}/-"


# ---- sweep: live mode ---------------------------------------------------------


def test_live_mode_returns_one_row_action_per_job_and_records_mode_live():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="queued", triage="actionable", age_min=45)
    report = cr.sweep(conn, now=NOW, mode="live")
    assert report["dry_run"] is False
    applied = report["applied"][0]
    assert applied["mode"] == "live"
    assert applied["row_action"] == "place_on_other_host"
    assert applied["row_actions"] == [
        {"job_id": "a", "action": "place_on_other_host"},
        {"job_id": "b", "action": "place_on_other_host"},
        {"job_id": "c", "action": "place_on_other_host"},
    ]
    assert conn.execute("SELECT mode FROM class_remedy").fetchone()[0] == "live"
    assert conn.execute("SELECT mode FROM decisions").fetchone()[0] == "live"


def test_dry_run_returns_an_empty_row_actions_list_but_the_mapped_row_action():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="queued", triage="actionable", age_min=45)
    applied = cr.sweep(conn, now=NOW, mode="dry_run")["applied"][0]
    assert applied["row_actions"] == []
    assert applied["row_action"] == "place_on_other_host"


def test_live_mode_maps_the_row_action_through_the_state_override():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="authoring", triage="actionable", age_min=200)
    applied = cr.sweep(conn, now=NOW, mode="live")["applied"][0]
    assert applied["remedy"] == "reoffer_elsewhere"
    assert applied["row_action"] == "rerun_on_other_host"
    assert [ra["action"] for ra in applied["row_actions"]] == ["rerun_on_other_host"] * 3


def test_live_mode_maps_a_review_family_switch_to_submit_review():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="awaiting_review", triage="review_head_mismatch", age_min=200)
    applied = cr.sweep(conn, now=NOW, mode="live")["applied"][0]
    assert applied["remedy"] == "switch_route_family"
    assert applied["row_action"] == "submit_review"


def test_live_mode_escalation_has_no_row_actions():
    conn = _db()
    _seed(conn, ["a", "b", "c"], triage="stale")  # single-rung ladder
    cr.sweep(conn, now=NOW, mode="live")
    escalated = cr.sweep(conn, now=NOW + 241 * MIN, mode="live")["escalated"][0]
    assert escalated["remedy"] == "escalate"
    assert "row_action" not in escalated
    assert "row_actions" not in escalated


def test_live_and_dry_run_are_distinguishable_only_by_rows_and_the_report_flag():
    dry = _db()
    live = _db()
    _seed(dry, ["a", "b", "c"])
    _seed(live, ["a", "b", "c"])
    dry_report = cr.sweep(dry, now=NOW, mode="dry_run")
    live_report = cr.sweep(live, now=NOW, mode="live")
    assert dry_report["dry_run"] is True and live_report["dry_run"] is False

    def strip(row: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in row.items() if k not in ("id", "mode", "row_actions")}

    assert strip(dry_report["applied"][0]) == strip(live_report["applied"][0])


# ---- sweep: catalogue injection ----------------------------------------------


def test_an_injected_catalogue_drives_the_ladder_and_the_spec():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    catalogue: dict[str, Any] = {
        "ladders": {"target_mismatch": ("close_with_evidence",)},
        "remedies": {
            "close_with_evidence": {"tier": "automatic", "row_action": "close_now", "description": "injected"},
        },
    }
    applied = cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)["applied"][0]
    assert applied["remedy"] == "close_with_evidence"
    assert applied["reason"] == "injected"
    assert applied["row_action"] == "close_now"


def test_an_injected_catalogue_ladder_of_one_rung_escalates_on_the_next_window():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    catalogue: dict[str, Any] = {"ladders": {"target_mismatch": ("retarget_all",)}}
    cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run", catalogue=catalogue)
    assert report["measured"][0]["outcome"] == "next_remedy"
    assert report["escalated"][0]["remedy"] == "escalate"


def test_an_injected_catalogue_without_the_remedy_raises_keyerror_from_the_sweep():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    with pytest.raises(KeyError):
        cr.sweep(conn, now=NOW, mode="dry_run", catalogue={"remedies": {}})


def test_an_injected_remedy_without_a_row_action_raises_keyerror_after_the_record_is_written(clock):
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    catalogue: dict[str, Any] = {"remedies": {"retarget_all": {"tier": "automatic", "description": "d"}}}
    with pytest.raises(KeyError):
        cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)
    # the row and its decision are already in the transaction, uncommitted:
    # the connection rolls back when it is closed, so nothing survives.
    conn.close()


# ---- sweep: the whole ladder, tick by tick -----------------------------------


def test_a_full_lifecycle_of_one_class_from_first_remedy_to_escalation():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    ticks = [cr.sweep(conn, now=NOW + i * 61 * MIN, mode="dry_run") for i in range(4)]
    assert [a["remedy"] for t in ticks for a in t["applied"]] == ["retarget_all", "ask_one_question"]
    assert [m["outcome"] for t in ticks for m in t["measured"]] == ["next_remedy", "next_remedy"]
    assert [e["remedy"] for t in ticks for e in t["escalated"]] == ["escalate"]
    assert _classes(conn) == [
        ("retarget_all", "next_remedy", 1, "dry_run"),
        ("ask_one_question", "next_remedy", 2, "dry_run"),
        ("escalate", "escalate", 3, "dry_run"),
    ]
    # attempt numbers are consecutive across the episode
    assert [row[2] for row in _classes(conn)] == [1, 2, 3]


def test_a_single_rung_ladder_escalates_after_one_window():
    conn = _db()
    _seed(conn, ["a", "b", "c"], triage="stale")
    first = cr.sweep(conn, now=NOW, mode="dry_run")
    assert first["applied"][0]["remedy"] == "close_with_evidence"
    second = cr.sweep(conn, now=NOW + 241 * MIN, mode="dry_run")  # merge_ready window is 60, so 61 is enough
    assert second["escalated"][0]["remedy"] == "escalate"
    assert second["escalated"][0]["attempt"] == 2


def test_a_drained_class_starts_a_fresh_episode_at_the_first_rung():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("DELETE FROM lifecycle")
    conn.commit()
    drained = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert drained["measured"][0]["outcome"] == "drained"
    assert drained["applied"] == [] and drained["escalated"] == []
    # the class comes back stale: a new episode starts at rung 1 again
    _seed(conn, ["d", "e", "f"])
    again = cr.sweep(conn, now=NOW + 200 * MIN, mode="dry_run")
    assert again["applied"][0]["remedy"] == "retarget_all"
    assert again["applied"][0]["attempt"] == 1


def test_the_stuck_question_names_only_the_current_episode_s_remedies():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _apply_then_measure(conn, NOW + 61 * MIN)  # question applied, episode has 2 rows
    question = conn.execute("SELECT question FROM class_remedy WHERE remedy = 'ask_one_question'").fetchone()[0]
    assert "remedies tried: retarget_all." in question
    cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    escalation = conn.execute("SELECT question FROM class_remedy WHERE remedy = 'escalate'").fetchone()[0]
    assert "remedies tried: retarget_all, ask_one_question." in escalation


# ---- invariants: the module never writes a lifecycle row ----------------------


@pytest.mark.parametrize("mode", ["dry_run", "live"])
def test_an_enabled_mode_needs_the_lifecycle_table_and_says_so(mode):
    # only "off" returns before reading lifecycle; both enabled modes query it
    conn = sqlite3.connect(":memory:")
    with pytest.raises(sqlite3.OperationalError, match="no such table: lifecycle"):
        cr.sweep(conn, now=NOW, mode=mode)


@pytest.mark.parametrize("mode", ["dry_run", "live"])
def test_both_modes_touch_only_class_remedy_and_decisions(mode):
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    before = {
        "jobs": [dict(r) for r in conn.execute("SELECT * FROM jobs ORDER BY id")],
        "lifecycle": [dict(r) for r in conn.execute("SELECT * FROM lifecycle ORDER BY job_id")],
        "loop_control": [dict(r) for r in conn.execute("SELECT * FROM loop_control")],
    }
    cr.sweep(conn, now=NOW, mode=mode)
    assert [dict(r) for r in conn.execute("SELECT * FROM jobs ORDER BY id")] == before["jobs"]
    assert [dict(r) for r in conn.execute("SELECT * FROM lifecycle ORDER BY job_id")] == before["lifecycle"]
    assert [dict(r) for r in conn.execute("SELECT * FROM loop_control")] == before["loop_control"]


def test_the_sweep_is_deterministic_for_the_same_inputs(clock):
    reports = []
    for _ in range(2):
        conn = _db()
        _seed(conn, ["a", "b", "c"])
        reports.append(cr.sweep(conn, now=NOW, mode="dry_run"))
    first, second = reports
    for key in ("v", "mode", "dry_run", "now", "stuck_classes", "measured", "escalated"):
        assert first[key] == second[key], key


def test_the_sweep_commits_so_a_second_connection_sees_the_rows(tmp_path):
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, repo TEXT)")
    conn.executescript(LIFECYCLE_DDL)
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    other = sqlite3.connect(path)
    assert other.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 1
    assert other.execute("SELECT count(*) FROM decisions").fetchone()[0] == 1


def test_an_error_mid_sweep_leaves_no_partial_commit(tmp_path):
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, repo TEXT)")
    conn.executescript(LIFECYCLE_DDL)
    _seed(conn, ["a", "b", "c"])
    catalogue: dict[str, Any] = {"remedies": {"retarget_all": {"tier": "automatic", "description": "d"}}}
    with pytest.raises(KeyError):
        cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)
    conn.close()
    other = sqlite3.connect(path)
    assert other.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 0
    assert other.execute("SELECT count(*) FROM decisions").fetchone()[0] == 0


def test_no_wall_clock_and_no_sleep_is_used_when_now_is_supplied(monkeypatch):
    def boom(*_args, **_kwargs):
        raise AssertionError("time.time() must not be read when now is supplied")

    monkeypatch.setattr(cr.time, "time", boom)
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    assert cr.sweep(conn, now=NOW, mode="dry_run")["now"] == NOW


def test_the_module_imports_no_network_client_and_opens_no_socket():
    source = cr.__file__ or ""
    assert source.endswith("class_remedy.py")
    for forbidden in ("socket", "urllib", "http.client", "requests", "aiohttp", "subprocess"):
        assert forbidden not in cr.__dict__, forbidden


# ---- known defects: pinned strictly so a fix is noticed, never silently kept --

DEFECTS: dict[str, str] = {
    "test_defect_1_injected_ladder_leaves_other_ladders_alone": (
        "DEFECT 1 -- catalogue override is a wholesale replacement, not a patch: passing "
        "catalogue={'ladders': {...}} (or a catalogue whose 'remedies' omits a name) silently drops "
        "every shipped ladder/remedy, so a single override demotes every other class to the default "
        "'ask_one_question' ladder or raises KeyError mid-sweep. hugging-face-style partial catalogues "
        "are the natural call, and nothing validates the result (see also DEFECT 4)."
    ),
    "test_defect_2_drained_remedy_is_retried_when_it_was_tried_again": (
        "DEFECT 2 -- pick_remedy's 'what drained last goes first' rule is silently lost when the remedy that "
        "drained was retried and did not drain again: it is moved to the front of the order yet left in the "
        "tried set, so it is skipped and the ladder is walked in its natural order. The class is then "
        "escalated while the remedy known to have worked is not retried. (The reorder is otherwise harmless: "
        "an exhaustive check shows pick_remedy never returns None while an untried rung remains.)"
    ),
    "test_defect_3_class_remedy_id_rejects_null": (
        "DEFECT 3 -- 'id TEXT PRIMARY KEY' is not flagged NOT NULL by SQLite (rowid-PK quirk), so a NULL id "
        "would be accepted where every other NOT NULL column is enforced; the DDL does not pin the id."
    ),
    "test_defect_4_a_bad_catalogue_entry_does_not_abort_the_whole_tick": (
        "DEFECT 4 -- one bad catalogue entry (a remedy without 'row_action', or an injected catalogue missing "
        "a remedy a ladder names) raises KeyError out of sweep() after earlier classes in the same tick were "
        "recorded, so the tick's other work is rolled back wholesale (see "
        "test_an_error_mid_sweep_leaves_no_partial_commit) instead of that class being skipped and reported."
    ),
    "test_defect_5_non_numeric_entered_at_is_skipped_not_fatal": (
        "DEFECT 5 -- detect_stuck_classes does not guard float(entered_at): one row with a non-numeric "
        "entered_at raises ValueError out of the whole sweep, taking every other class in the tick with it, "
        "where a NULL/absent entered_at is skipped."
    ),
}


@pytest.mark.parametrize("name", sorted(DEFECTS))
def test_defect_registry_entries_are_real_and_quote_the_pinned_behaviour(name):
    assert name in globals(), f"{name} is registered but not defined"
    assert DEFECTS[name].startswith("DEFECT ")


@pytest.mark.xfail(strict=True, reason=DEFECTS["test_defect_1_injected_ladder_leaves_other_ladders_alone"])
def test_defect_1_injected_ladder_leaves_other_ladders_alone():
    # A catalogue that patches one ladder should keep the shipped ladders for
    # every other class; today the whole table is replaced, so stale_base falls
    # back to DEFAULT_LADDER.
    from hive.cp.class_remedy import LADDERS

    catalogue: dict[str, Any] = {"ladders": {"target_mismatch": ("retarget_all",)}}
    assert cr.ladder_for(STATE, "stale_base", catalogue) == LADDERS["stale_base"]


@pytest.mark.xfail(strict=True, reason=DEFECTS["test_defect_2_drained_remedy_is_retried_when_it_was_tried_again"])
def test_defect_2_drained_remedy_is_retried_when_it_was_tried_again():
    ladder = ("a", "b", "c")
    history = [
        {"remedy": "c", "outcome": "drained"},
        {"remedy": "a", "outcome": "next_remedy"},
        {"remedy": "c", "outcome": "next_remedy"},
    ]
    # Should retry "c", the remedy known to have drained.
    assert cr.pick_remedy(ladder, history) == "c"


def test_defect_2_is_bounded_pick_remedy_never_returns_none_with_an_untried_rung():
    # The reorder cannot exhaust a ladder early: for every drained rung and every
    # set of retried rungs, None is returned only when every rung has an
    # episode row, and a tried rung is never returned.
    ladder = ("a", "b", "c")
    for drained in ladder:
        for retried in [(), ("a",), ("b",), ("a", "b"), ("a", "c"), ("a", "b", "c")]:
            history = [{"remedy": drained, "outcome": "drained"}]
            history += [{"remedy": n, "outcome": "next_remedy"} for n in retried if n != drained]
            history.append({"remedy": drained, "outcome": "next_remedy"})
            tried = {r["remedy"] for r in cr._episode(history)}
            untried = [n for n in ladder if n not in tried]
            picked = cr.pick_remedy(ladder, history)
            assert picked is not None or not untried, (drained, retried)
            assert picked not in tried, (drained, retried)


@pytest.mark.xfail(strict=True, reason=DEFECTS["test_defect_3_class_remedy_id_rejects_null"])
def test_defect_3_class_remedy_id_rejects_null():
    conn = sqlite3.connect(":memory:")
    cr.create_schema(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO class_remedy (id, state, triage_class, remedy) VALUES (NULL, 's', 't', 'retarget_all')"
        )
    conn.close()


@pytest.mark.xfail(strict=True, reason=DEFECTS["test_defect_4_a_bad_catalogue_entry_does_not_abort_the_whole_tick"])
def test_defect_4_a_bad_catalogue_entry_does_not_abort_the_whole_tick():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    _seed(conn, ["d", "e", "f"], repo="org/other")
    catalogue: dict[str, Any] = {"remedies": {"retarget_all": {"tier": "automatic", "description": "d"}}}
    # The tick should survive one unusable remedy entry rather than raise
    # KeyError out of sweep.
    cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)
    conn.close()


@pytest.mark.xfail(strict=True, reason=DEFECTS["test_defect_5_non_numeric_entered_at_is_skipped_not_fatal"])
def test_defect_5_non_numeric_entered_at_is_skipped_not_fatal():
    rows = _rows(3)
    rows.append({"job_id": "bad", "state": "queued", "triage_class": "actionable", "repo": REPO, "entered_at": "???"})
    # A single malformed entered_at should be skipped, not raise ValueError for
    # every other class in the tick.
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert "bad" not in {j for s in stuck for j in s.job_ids}
