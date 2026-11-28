"""Characterisation tests for ``hive/bus/routers/cp_decisions.py`` (2026-11-05).

Pins the module's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a dashboard test three layers
away. No production code is touched by this task; where a pinned behaviour
looks like a defect it is marked ``@pytest.mark.xfail(strict=True)`` and named
in the report, not fixed.

Pinned surface:

* module constants: ``SCHEMA_VERSION``, ``MAX_LIMIT``, ``DEFAULT_LIMIT``,
  ``_DECISION_COLUMNS``, the two select strings, and the router's paths —
  the decisions and loops listings must stay mounted; the module may serve
  further listings (``/v1/cp/questions`` arrived with the 2026-11-05 target)
  without that register being a regression.
* ``_fetchall`` — aiosqlite coroutines, synchronous drivers, ``None`` and
  empty row results.
* ``_unconfigured`` — the runtime default shape for a loop with no
  ``loop_control`` row.
* ``_last_tick`` — every degenerate aggregate shape a back end may answer.
* ``_store_unavailable`` — the full backend/store matrix, read live from
  ``os.environ`` (no caching).
* ``_decode`` — valid, invalid, missing and non-string ``inputs_json`` /
  ``outcome_json``.
* ``list_cp_decisions`` — the empty and populated bus store (real SQLite),
  the loop/job_id filters, the ``limit`` bounds and ordering, the
  ``store_present: false`` shape for a translated back end with an explicit
  ``HIVE_CP_STORE=bus``, and the two error shapes for an unreadable store.
* ``list_cp_loops`` — every known loop listed with its defaults, the
  configured-row shape, the clamped ``heartbeat_age_s``, ``last_tick``, and
  the store-unavailable and absent-table shapes.

Defect pinned as ``xfail(strict=True)``:

* ``HIVE_CP_STORE=file`` is IGNORED by this router on the reference
  (sqlite) backend. The ``store_mode()`` contract in ``hive/cp/store.py`` is
  that an explicit store choice is honoured ("An explicit ``bus`` there is
  honoured", and by symmetry ``file``), but ``_store_unavailable`` routes on
  ``cp_backend()`` — and on a sqlite bus backend ``cp_backend()`` answers
  ``sqlite`` unconditionally, so the explicit ``file`` choice is dropped.
  ``cp_connection()`` then yields the BUS connection (which has no
  control-plane tables on a fresh bus database), while the file store sits
  unopened next to it with the full DDL and any rows written to it. The
  endpoint answers ``store_present: true`` with zero rows, and the
  file store is never read. Pinned, not fixed.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import pytest  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import cp_decisions  # noqa: E402
from hive.cp import loops as cp_loops  # noqa: E402
from hive.cp import store as cp_store  # noqa: E402

# The two env vars that steer the control-plane store choice. Every test that
# asserts a routing outcome clears both first, so the ambient environment can
# never flip a branch; the routing tests set exactly what they name.
_STORE_ENVS = ("HIVE_BACKEND", "HIVE_CP_STORE")


def _clear_store_envs() -> None:
    for name in _STORE_ENVS:
        os.environ.pop(name, None)


def _scratch_dir() -> tempfile.TemporaryDirectory:
    """A temp dir on a NON-tmpfs mount, under the job workspace when one is
    configured (the job rules forbid /tmp and any tmpfs for scratch state);
    the system default otherwise (matches ``tests/cp/test_cp_read_endpoints.py``).
    """
    root = (os.environ.get("HIVE_WORKSPACE_TMP") or "").strip()
    if root:
        os.makedirs(root, exist_ok=True)
    return tempfile.TemporaryDirectory(dir=root or None)


def _asgi_get(path: str, params: dict | None = None) -> tuple[int, dict]:
    """One ASGI GET against the real bus app; returns ``(status, body)``."""
    import httpx

    async def _do():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as client:
            resp = await client.get(path, params=params)
            return resp.status_code, resp.json()

    return asyncio.run(_do())


class _RowsCursor:
    """A cursor whose ``fetchall()`` answers ``rows`` — a coroutine or not."""

    def __init__(self, rows, *, awaitable: bool = True):
        self._rows = rows
        self._awaitable = awaitable

    def fetchall(self):
        if not self._awaitable:
            return self._rows

        async def _fetch():
            return self._rows

        return _fetch()


class _RecordingDb:
    """A bus-style connection: records SQL, answers from a prefix table.

    ``raises_on_prefix`` makes the first matching statement raise (the
    absent-table shape); ``error_after`` instead lets that many calls pass
    and then raises mid-listing (the partial-failure shape).
    """

    def __init__(
        self,
        rows_by_prefix: dict[str, list],
        *,
        raises_on_prefix: str | None = None,
        error_after: int | None = None,
        awaitable_rows: bool = True,
    ):
        self._rows = rows_by_prefix
        self._raises_on = raises_on_prefix
        self._error_after = error_after
        self._awaitable = awaitable_rows
        self.sql: list[str] = []

    async def execute(self, sql: str, params=None):
        self.sql.append(sql)
        if self._raises_on is not None and sql.startswith(self._raises_on):
            raise sqlite3.OperationalError("no such table: decisions")
        if self._error_after is not None and len(self.sql) > self._error_after:
            raise sqlite3.OperationalError("boom mid-listing")
        for prefix, rows in self._rows.items():
            if sql.startswith(prefix):
                return _RowsCursor(rows, awaitable=self._awaitable)
        return _RowsCursor([], awaitable=self._awaitable)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    @staticmethod
    def _factory(db: _RecordingDb):
        @contextlib.asynccontextmanager
        async def _cm(*_args, **_kwargs):
            # The production cp_connection carries keyword seams (read_only=
            # since the cp read split); the recording fake takes them all and
            # ignores them -- it models the connection, not the routing.
            yield db

        return _cm


def _patch_connection(db: _RecordingDb) -> mock.patch:
    return mock.patch.object(cp_decisions, "cp_connection", _RecordingDb._factory(db))


def _decision_row(
    id_: str = "d1",
    job_id: str | None = "j1",
    loop: str = "placer",
    rule: str = "r",
    action: str = "act",
    tier: str = "automatic",
    mode: str = "dry_run",
    inputs_json: str | None = None,
    outcome_json: str | None = None,
    created_at: float = 1000.0,
) -> tuple:
    return (id_, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)


class CpDecisionsModuleConstantsTests(unittest.TestCase):
    """The pinned surface the rest of the file (and the bus) relies on."""

    def test_schema_version_and_limit_constants(self):
        self.assertEqual(cp_decisions.SCHEMA_VERSION, 1)
        self.assertEqual(cp_decisions.MAX_LIMIT, 500)
        self.assertEqual(cp_decisions.DEFAULT_LIMIT, 100)

    def test_decision_columns_match_the_bus_schema(self):
        # The router zips every row against these names with strict=True, so
        # a drift from the decisions table DDL is a crash, not a misread.
        self.assertEqual(
            cp_decisions._DECISION_COLUMNS,
            (
                "id",
                "job_id",
                "loop",
                "rule",
                "action",
                "tier",
                "mode",
                "inputs_json",
                "outcome_json",
                "created_at",
            ),
        )

    def test_select_statements(self):
        self.assertEqual(
            cp_decisions._SELECT_DECISIONS,
            "SELECT id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at FROM decisions",
        )
        self.assertEqual(
            cp_decisions._SELECT_LOOPS,
            "SELECT loop, mode, actions_per_hour, actions_in_window, window_started_at, heartbeat_at, "
            "updated_at, changed_by, changed_at FROM loop_control ORDER BY loop",
        )

    def test_router_paths(self):
        # A subset, not an equality: this module may serve more listings than
        # the two characterised here (2026-11-05 added /v1/cp/questions), and
        # creating one is not a regression of the pinned paths.
        paths = {rule.path for rule in cp_decisions.router.routes}
        self.assertLessEqual({"/v1/cp/decisions", "/v1/cp/loops"}, paths)

    def test_router_paths_are_in_the_bus_app(self):
        bus_paths = {getattr(r, "path", None) for r in agent_bus.app.routes}
        self.assertLessEqual({"/v1/cp/decisions", "/v1/cp/loops"}, bus_paths)


class CpDecisionsHelpersTests(unittest.TestCase):
    """The private helpers, pinned directly."""

    def test_fetchall_awaits_a_coroutine_fetchall(self):
        cursor = _RowsCursor([(1, 2)], awaitable=True)
        rows = asyncio.run(cp_decisions._fetchall(cursor))
        self.assertEqual(rows, [(1, 2)])

    def test_fetchall_accepts_a_synchronous_fetchall(self):
        cursor = _RowsCursor([("a",)], awaitable=False)
        rows = asyncio.run(cp_decisions._fetchall(cursor))
        self.assertEqual(rows, [("a",)])

    def test_fetchall_normalises_none_to_an_empty_list(self):
        cursor = _RowsCursor(None, awaitable=True)
        self.assertEqual(asyncio.run(cp_decisions._fetchall(cursor)), [])
        cursor = _RowsCursor(None, awaitable=False)
        self.assertEqual(asyncio.run(cp_decisions._fetchall(cursor)), [])

    def test_unconfigured_shape(self):
        unconfigured = cp_decisions._unconfigured("placer")
        self.assertEqual(
            unconfigured,
            {
                "loop": "placer",
                "mode": "off",
                "actions_per_hour": 0,
                "actions_in_window": 0,
                "window_started_at": None,
                "heartbeat_at": None,
                "updated_at": None,
                "changed_by": None,
                "changed_at": None,
                "configured": False,
                "heartbeat_age_s": None,
            },
        )

    def test_last_tick_degenerate_shapes_all_mean_no_tick(self):
        # An aggregate answers one row [(None,)] on an empty table, but a
        # back end may answer no rows at all, a None row, or an empty tuple.
        for rows in (
            [],
            [(None,)],
            [None],
            [()],
            [
                (
                    (
                        None,
                        None,
                    )
                )
            ],
        ):
            with self.subTest(rows=rows):
                self.assertIsNone(cp_decisions._last_tick(rows))

    def test_last_tick_reads_the_first_column_as_a_float(self):
        self.assertEqual(cp_decisions._last_tick([(1005.0,)]), 1005.0)
        # A numeric STRING is coerced: float("99") — pin the coercion.
        self.assertEqual(cp_decisions._last_tick([("99",)]), 99.0)
        # Only the FIRST column is read: the rest of the row is ignored.
        self.assertEqual(cp_decisions._last_tick([(1.5, "ignored", 3)]), 1.5)

    def test_decode_parses_valid_json(self):
        decision = {
            "inputs_json": '{"k": 1}',
            "outcome_json": "[1, 2]",
            "id": "d1",
        }
        self.assertEqual(
            cp_decisions._decode(decision),
            {"inputs": {"k": 1}, "outcome": [1, 2], "id": "d1"},
        )

    def test_decode_invalid_json_becomes_none(self):
        decision = {"inputs_json": "not-json", "outcome_json": "{broken"}
        self.assertEqual(cp_decisions._decode(decision), {"inputs": None, "outcome": None})

    def test_decode_missing_or_null_json_becomes_none(self):
        self.assertEqual(
            cp_decisions._decode({"inputs_json": None, "outcome_json": None}),
            {"inputs": None, "outcome": None},
        )
        # The keys are popped, so they never survive into the answer.
        self.assertEqual(cp_decisions._decode({}), {"inputs": None, "outcome": None})

    def test_decode_non_string_raw_is_a_typeerror_not_a_crash(self):
        # json.loads(12345) raises TypeError; the router catches (TypeError,
        # ValueError) and answers None for that field only — the other field is
        # still decoded (to None when absent), and the raw keys never survive.
        self.assertEqual(
            cp_decisions._decode({"inputs_json": 12345}),
            {"inputs": None, "outcome": None},
        )
        self.assertEqual(
            cp_decisions._decode({"outcome_json": ["a"], "inputs_json": "{}"}),
            {"inputs": {}, "outcome": None},
        )

    def test_decode_preserves_other_keys(self):
        decision = {
            "id": "d9",
            "job_id": "j9",
            "loop": "reviewer",
            "rule": "r",
            "action": "a",
            "tier": "t",
            "mode": "m",
            "created_at": 5.0,
            "inputs_json": None,
            "outcome_json": None,
        }
        out = cp_decisions._decode(decision)
        self.assertEqual(out["id"], "d9")
        self.assertEqual(out["loop"], "reviewer")
        self.assertEqual(out["created_at"], 5.0)
        self.assertEqual(out["inputs"], None)
        self.assertEqual(out["outcome"], None)
        self.assertNotIn("inputs_json", out)
        self.assertNotIn("outcome_json", out)


class CpDecisionsStoreRoutingTests(unittest.TestCase):
    """``_store_unavailable`` and its live ``cp_backend``/``store_mode`` seam.

    Every test clears HIVE_BACKEND/HIVE_CP_STORE first (they are read from
    ``os.environ`` on every call — nothing is cached in the router module).
    """

    def setUp(self):
        _clear_store_envs()

    def test_sqlite_backend_never_unavailable_even_with_an_explicit_bus_store(self):
        os.environ["HIVE_BACKEND"] = "sqlite"
        os.environ["HIVE_CP_STORE"] = "bus"
        self.assertFalse(cp_decisions._store_unavailable())

    def test_unset_backend_defaults_to_sqlite(self):
        self.assertFalse(cp_decisions._store_unavailable())

    def test_backend_value_is_stripped_and_lowered(self):
        os.environ["HIVE_BACKEND"] = "  SQLITE  "
        self.assertFalse(cp_decisions._store_unavailable())
        os.environ["HIVE_BACKEND"] = ""
        self.assertFalse(cp_decisions._store_unavailable())

    def test_translated_backend_with_the_file_store_is_available(self):
        os.environ["HIVE_BACKEND"] = "oracle"
        os.environ["HIVE_CP_STORE"] = "file"
        self.assertFalse(cp_decisions._store_unavailable())

    def test_translated_backend_unset_store_defaults_to_the_file_store(self):
        # store_mode() answers "file" for a translated backend when HIVE_CP_STORE
        # is unset: the file store is the only working choice there.
        os.environ["HIVE_BACKEND"] = "oracle"
        self.assertFalse(cp_decisions._store_unavailable())

    def test_translated_backend_with_an_explicit_bus_store_is_unavailable(self):
        os.environ["HIVE_BACKEND"] = "oracle"
        os.environ["HIVE_CP_STORE"] = "bus"
        self.assertTrue(cp_decisions._store_unavailable())

    def test_an_unknown_store_choice_falls_back_to_the_backend_default(self):
        os.environ["HIVE_BACKEND"] = "oracle"
        os.environ["HIVE_CP_STORE"] = "typo"
        self.assertFalse(cp_decisions._store_unavailable())
        os.environ["HIVE_BACKEND"] = "sqlite"
        os.environ["HIVE_CP_STORE"] = "typo"
        self.assertFalse(cp_decisions._store_unavailable())

    def test_cp_backend_matrix(self):
        cases = (
            ({"HIVE_BACKEND": "sqlite"}, "sqlite"),
            ({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "file"}, "sqlite"),
            ({"HIVE_BACKEND": "oracle"}, "file"),
            ({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file"}, "file"),
            ({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}, "sqlite"),
            ({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "typo"}, "file"),
            ({}, "sqlite"),
        )
        for env, expected in cases:
            with self.subTest(env=env):
                with mock.patch.dict(os.environ, env, clear=False):
                    _clear_store_envs()
                    os.environ.update(env)
                    self.assertEqual(cp_store.cp_backend(), expected)

    def test_store_mode_matrix(self):
        cases = (
            ({"HIVE_BACKEND": "sqlite"}, "bus"),
            ({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "file"}, "file"),
            ({"HIVE_BACKEND": "oracle"}, "file"),
            ({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}, "bus"),
            ({}, "bus"),
        )
        for env, expected in cases:
            with self.subTest(env=env):
                with mock.patch.dict(os.environ, env, clear=False):
                    _clear_store_envs()
                    os.environ.update(env)
                    self.assertEqual(cp_store.store_mode(), expected)

    def test_cp_connection_yields_the_file_store_on_a_translated_backend(self):
        """The routed connection, not just the flag, goes to the dedicated file.

        Pins ``cp_connection()`` on a translated backend: it opens
        ``HIVE_CP_DB``, applies the full control-plane DDL there, and the
        yielded connection can read it — the seam the file-store endpoint
        path is built on.
        """
        _td = _scratch_dir()
        self.addCleanup(_td.cleanup)
        cp_db = os.path.join(_td.name, "cp-file.db")

        async def _check():
            async with cp_store.cp_connection({"HIVE_BACKEND": "oracle", "HIVE_CP_DB": cp_db}) as conn:
                cursor = await conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
                tables = [str(row[0]) for row in await cursor.fetchall()]
                self.assertIn("decisions", tables)
                self.assertIn("loop_control", tables)

        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": cp_db}):
            asyncio.run(_check())


class CpDecisionsEndpointsBusStoreTests(unittest.TestCase):
    """Real-SQLite bus-store behaviour through the actual ASGI app.

    The bus backend (``HIVE_BACKEND=sqlite``) answers from the BUS database,
    which is also where the control-plane DDL lives in this layout.
    """

    def setUp(self):
        self._td = _scratch_dir()
        self.addCleanup(self._td.cleanup)
        self.db_path = os.path.join(self._td.name, "bus.db")
        env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": self.db_path, "HIVE_BACKEND": "sqlite"},
        )
        env.start()
        self.addCleanup(env.stop)
        _clear_store_envs()
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        asyncio.run(hive_repo().init())

    def _seed(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript(cp_store.schema_ddl())
        for i in range(6):
            conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, "
                "outcome_json, created_at) VALUES (?, ?, ?, 'r', 'wait', 'automatic', 'dry_run', "
                "'{}', '{}', ?)",
                (f"d{i}", f"j{i % 3}", "placer" if i < 4 else "reviewer", float(1000 + i)),
            )
        # A row with a NULL created_at: it must not poison MAX() or the decode.
        conn.execute(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, "
            "outcome_json, created_at) VALUES ('dn', 'j9', 'verifier', 'r', 'act', 'manual', "
            "'live', NULL, NULL, NULL)"
        )
        conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, "
            "window_started_at, heartbeat_at, updated_at, changed_by, changed_at) "
            "VALUES ('placer', 'dry_run', 25, 3, 990.0, 995.0, 995.0, 'ops', 996.0)"
        )
        conn.commit()
        conn.close()

    def test_decisions_normal_listing_is_newest_first_with_decoded_payloads(self):
        self._seed()
        code, body = _asgi_get("/v1/cp/decisions")
        self.assertEqual(code, 200)
        self.assertEqual(body["v"], cp_decisions.SCHEMA_VERSION)
        self.assertTrue(body["store_present"])
        # The NULL-created_at row is listed too: 6 + 1.
        self.assertEqual(body["count"], 7)
        self.assertEqual(body["loops"], ["placer", "reviewer", "verifier"])
        # MAX ignores NULL: the last tick is still the newest timestamp.
        self.assertEqual(body["last_tick"], 1005.0)
        # created_at DESC, id DESC: the NULL-created_at row sorts last.
        ids = [d["id"] for d in body["decisions"]]
        self.assertEqual(ids, ["d5", "d4", "d3", "d2", "d1", "d0", "dn"])
        first = body["decisions"][0]
        self.assertEqual(
            sorted(first),
            ["action", "created_at", "id", "inputs", "job_id", "loop", "mode", "outcome", "rule", "tier"],
        )
        self.assertEqual(first["inputs"], {})
        self.assertEqual(first["outcome"], {})
        # The raw *_json columns never leak into the answer.
        self.assertNotIn("inputs_json", first)
        self.assertNotIn("outcome_json", first)

    def test_decisions_filters_by_loop_and_job_id(self):
        self._seed()
        code, body = _asgi_get("/v1/cp/decisions", {"loop": "placer"})
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 4)
        self.assertTrue(all(d["loop"] == "placer" for d in body["decisions"]))
        code, body = _asgi_get("/v1/cp/decisions", {"job_id": "j1"})
        self.assertEqual(body["count"], 2)
        self.assertTrue(all(d["job_id"] == "j1" for d in body["decisions"]))
        code, body = _asgi_get("/v1/cp/decisions", {"loop": "reviewer", "job_id": "j1"})
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["decisions"][0]["id"], "d4")
        # Two distinct WHERE parts, AND-joined: pin the clause the router builds.
        code, body = _asgi_get("/v1/cp/decisions", {"loop": "nope", "job_id": "nope"})
        self.assertEqual(body["count"], 0)
        # The distinct-loop list is NOT filtered by the loop param — it is
        # the store's loops, not the page's.
        code, body = _asgi_get("/v1/cp/decisions", {"loop": "placer"})
        self.assertEqual(body["loops"], ["placer", "reviewer", "verifier"])

    def test_decisions_limit_bounds_and_ordering(self):
        self._seed()
        code, body = _asgi_get("/v1/cp/decisions")
        self.assertEqual(body["count"], 7)  # default 100: everything
        code, body = _asgi_get("/v1/cp/decisions", {"limit": 2})
        self.assertEqual(code, 200)
        self.assertEqual([d["id"] for d in body["decisions"]], ["d5", "d4"])
        code, body = _asgi_get("/v1/cp/decisions", {"limit": 500})
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 7)
        # The Query(ge=1, le=500) validator: out of bounds is a 422, not a clamp.
        for bad in ("0", "-1", "501"):
            code, body = _asgi_get("/v1/cp/decisions", {"limit": bad})
            with self.subTest(limit=bad):
                self.assertEqual(code, 422)
        code, body = _asgi_get("/v1/cp/decisions", {"limit": "not-a-number"})
        self.assertEqual(code, 422)

    def test_decisions_empty_store_is_an_empty_listing_never_a_500(self):
        code, body = _asgi_get("/v1/cp/decisions")
        self.assertEqual(code, 200)
        self.assertTrue(body["store_present"])
        self.assertEqual(body["count"], 0)
        self.assertEqual(body["decisions"], [])
        self.assertEqual(body["loops"], [])
        self.assertIsNone(body["last_tick"])

    def test_loops_normal_listing_has_every_known_loop(self):
        self._seed()
        code, body = _asgi_get("/v1/cp/loops")
        self.assertEqual(code, 200)
        self.assertEqual(body["v"], cp_decisions.SCHEMA_VERSION)
        self.assertTrue(body["store_present"])
        self.assertEqual(body["known_loops"], list(cp_loops.KNOWN_LOOPS))
        self.assertEqual(body["modes"], sorted(cp_loops.MODES))
        self.assertEqual(len(body["loops"]), len(cp_loops.KNOWN_LOOPS))
        rows = {row["loop"]: row for row in body["loops"]}
        self.assertEqual(rows["placer"]["mode"], "dry_run")
        self.assertEqual(rows["placer"]["actions_per_hour"], 25)
        self.assertEqual(rows["placer"]["actions_in_window"], 3)
        self.assertEqual(rows["placer"]["window_started_at"], 990.0)
        self.assertEqual(rows["placer"]["heartbeat_at"], 995.0)
        self.assertEqual(rows["placer"]["updated_at"], 995.0)
        self.assertEqual(rows["placer"]["changed_by"], "ops")
        self.assertEqual(rows["placer"]["changed_at"], 996.0)
        self.assertTrue(rows["placer"]["configured"])
        # The heartbeat age is clamped at zero: a future heartbeat cannot go negative.
        now = time.time()
        self.assertTrue(0.0 <= rows["placer"]["heartbeat_age_s"] <= now - 995.0)
        self.assertEqual(rows["reviewer"]["mode"], "off")
        self.assertFalse(rows["reviewer"]["configured"])
        self.assertIsNone(rows["reviewer"]["heartbeat_at"])
        self.assertIsNone(rows["reviewer"]["heartbeat_age_s"])
        self.assertIsNone(rows["reviewer"]["changed_by"])
        self.assertEqual(body["last_tick"], 1005.0)

    def test_loops_empty_store_lists_every_loop_as_off_and_unconfigured(self):
        code, body = _asgi_get("/v1/cp/loops")
        self.assertEqual(code, 200)
        self.assertTrue(body["store_present"])
        self.assertEqual(len(body["loops"]), len(cp_loops.KNOWN_LOOPS))
        self.assertTrue(all(row["mode"] == "off" for row in body["loops"]))
        self.assertTrue(all(not row["configured"] for row in body["loops"]))
        self.assertTrue(all(row["heartbeat_age_s"] is None for row in body["loops"]))
        self.assertIsNone(body["last_tick"])


class CpDecisionsEndpointFakesTests(unittest.TestCase):
    """The two endpoint functions against fakes — the branches a real SQLite
    bus store never reaches (a raising store, a mid-listing failure)."""

    def setUp(self):
        self._clear = contextlib.ExitStack()
        self.addCleanup(self._clear.close)
        _clear_store_envs()
        os.environ["HIVE_BACKEND"] = "sqlite"

    def test_decisions_absent_table_answers_store_present_false(self):
        """The first SELECT raises: the whole listing degrades to no-store.

        The error shape has NO ``reason`` key (the store-unavailable branch
        does) — pin both shapes and their asymmetry.
        """
        db = _RecordingDb({}, raises_on_prefix="SELECT id")
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_decisions())
        self.assertFalse(body["store_present"])
        self.assertEqual(body["count"], 0)
        self.assertEqual(body["loops"], [])
        self.assertIsNone(body["last_tick"])
        self.assertEqual(body["decisions"], [])
        self.assertNotIn("reason", body)
        self.assertEqual(body["v"], cp_decisions.SCHEMA_VERSION)

    def test_decisions_mid_listing_failure_drops_the_decoded_rows(self):
        """The main SELECT succeeds, the distinct-loop SELECT raises.

        The exception path rebuilds an EMPTY answer: the rows already fetched
        (and would have been decoded) are thrown away and the page answers
        ``store_present: false``. Pin the current behaviour.
        """
        db = _RecordingDb(
            {"SELECT id": [_decision_row()], "SELECT MAX": [(1000.0,)]},
            error_after=1,
        )
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_decisions())
        self.assertFalse(body["store_present"])
        self.assertEqual(body["decisions"], [])
        self.assertIsNone(body["last_tick"])
        self.assertNotIn("reason", body)

    def test_loops_absent_table_lists_every_loop_unconfigured(self):
        db = _RecordingDb({}, raises_on_prefix="SELECT loop")
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_loops())
        self.assertFalse(body["store_present"])
        self.assertEqual(body["known_loops"], list(cp_loops.KNOWN_LOOPS))
        self.assertEqual(body["modes"], sorted(cp_loops.MODES))
        self.assertIsNone(body["last_tick"])
        self.assertEqual(len(body["loops"]), len(cp_loops.KNOWN_LOOPS))
        self.assertTrue(all(not row["configured"] for row in body["loops"]))
        self.assertNotIn("reason", body)

    def test_loops_mid_listing_failure_lists_every_loop_unconfigured(self):
        """The loop_control SELECT succeeds, the MAX(created_at) SELECT raises.

        Pin the current behaviour: the loop rows fetched so far are dropped
        and every known loop is answered unconfigured (off).
        """
        stored = (
            "placer",
            "dry_run",
            25,
            3,
            990.0,
            995.0,
            995.0,
            "ops",
            996.0,
        )
        db = _RecordingDb(
            {"SELECT loop": [stored], "SELECT MAX": [(1000.0,)]},
            error_after=1,
        )
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_loops())
        self.assertFalse(body["store_present"])
        self.assertIsNone(body["last_tick"])
        rows = {row["loop"]: row for row in body["loops"]}
        self.assertTrue(all(not row["configured"] for row in body["loops"]))
        self.assertEqual(rows["placer"]["mode"], "off")

    def test_decisions_a_back_end_without_the_store_reports_store_present_false(self):
        """Explicit HIVE_CP_STORE=bus on a translated back end: the store is
        unreadable, and the reason key IS present (unlike the error shape).
        """
        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}):
            body = asyncio.run(cp_decisions.list_cp_decisions())
        self.assertFalse(body["store_present"])
        self.assertEqual(body["count"], 0)
        self.assertEqual(body["loops"], [])
        self.assertIsNone(body["last_tick"])
        self.assertEqual(body["decisions"], [])
        self.assertEqual(
            body["reason"],
            "the control-plane store is not readable on this bus back end",
        )
        self.assertEqual(body["v"], cp_decisions.SCHEMA_VERSION)

    def test_loops_a_back_end_without_the_store_reports_store_present_false(self):
        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}):
            body = asyncio.run(cp_decisions.list_cp_loops())
        self.assertFalse(body["store_present"])
        self.assertEqual(body["known_loops"], list(cp_loops.KNOWN_LOOPS))
        self.assertEqual(body["modes"], sorted(cp_loops.MODES))
        self.assertIsNone(body["last_tick"])
        self.assertEqual(len(body["loops"]), len(cp_loops.KNOWN_LOOPS))
        self.assertTrue(all(not row["configured"] for row in body["loops"]))
        self.assertEqual(
            body["reason"],
            "the control-plane store is not readable on this bus back end",
        )

    def test_decisions_populated_fake_rows_round_trip_through_decode(self):
        """A fully populated page through the real decode path, with a
        synchronous (non-awaitable) fetchall to pin ``_fetchall``'s second
        branch end-to-end."""
        db = _RecordingDb(
            {
                "SELECT id": [
                    _decision_row("d2", "j2", "reviewer", inputs_json='{"a": [1, 2]}'),
                    _decision_row("d1", "j1", "placer", outcome_json='{"ok": true}', created_at=1.0),
                ],
                "SELECT DISTINCT loop": [("placer",), ("reviewer",)],
                "SELECT MAX": [(1000.0,)],
            },
            awaitable_rows=False,
        )
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_decisions())
        self.assertTrue(body["store_present"])
        self.assertEqual(body["count"], 2)
        self.assertEqual(body["loops"], ["placer", "reviewer"])
        self.assertEqual(body["last_tick"], 1000.0)
        self.assertEqual([d["id"] for d in body["decisions"]], ["d2", "d1"])
        self.assertEqual(body["decisions"][0]["inputs"], {"a": [1, 2]})
        self.assertEqual(body["decisions"][0]["outcome"], None)
        self.assertEqual(body["decisions"][1]["inputs"], None)
        self.assertEqual(body["decisions"][1]["outcome"], {"ok": True})

    def test_loops_future_heartbeat_age_is_clamped_at_zero(self):
        """A heartbeat timestamp in the future must not produce a negative age."""
        stored = (
            "placer",
            "live",
            10,
            0,
            time.time() + 3600.0,
            time.time() + 3600.0,
            time.time() + 3600.0,
            None,
            None,
        )
        db = _RecordingDb({"SELECT loop": [stored], "SELECT MAX": []})
        self._clear.enter_context(_patch_connection(db))
        body = asyncio.run(cp_decisions.list_cp_loops())
        rows = {row["loop"]: row for row in body["loops"]}
        self.assertTrue(rows["placer"]["configured"])
        self.assertGreaterEqual(rows["placer"]["heartbeat_age_s"], 0.0)
        self.assertLess(rows["placer"]["heartbeat_age_s"], 1.0)
        self.assertIsNone(body["last_tick"])  # an aggregate that answers no rows


@pytest.mark.xfail(strict=True, reason="DEFECT: HIVE_CP_STORE=file is ignored on the sqlite bus backend")
def test_explicit_file_store_choice_is_honoured_on_the_sqlite_bus_backend():
    """``HIVE_CP_STORE=file`` should move the control plane to its own file
    even on the reference backend — that is the ``store_mode()`` contract in
    ``hive/cp/store.py`` (an explicit choice is honoured; the file store is
    what a translated backend resolves to when unset).

    DEFECT: ``_store_unavailable`` routes on ``cp_backend()`` instead of
    ``store_mode()``, and ``cp_backend()`` answers ``sqlite`` unconditionally
    on a sqlite bus backend, so the explicit ``file`` choice is dropped. The
    endpoint then reads the BUS database (no control-plane tables there)
    and answers ``store_present: true`` with zero rows, while the dedicated
    file — which the file-store path DOES open and DDL, with one decision
    row written to it — is never read.

    This test writes the row to the file and expects the endpoint to answer
    it. On current production code it does not, so the test fails — and the
    ``strict=True`` xfail pins that failure: a fix that honours the explicit
    choice flips it XPASS -> FAILED, which is the signal to update this file.
    """
    _td = _scratch_dir()
    _clear_store_envs()
    env = {
        "AGENT_BUS_DB": os.path.join(_td.name, "bus.db"),
        "HIVE_BACKEND": "sqlite",
        "HIVE_CP_STORE": "file",
        "HIVE_CP_DB": os.path.join(_td.name, "cp.db"),
    }
    with contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.dict(os.environ, env))
        stack.enter_context(mock.patch.object(_deps, "_HIVE_REPO", None))
        asyncio.run(hive_repo().init())
        # Write one decision directly into the dedicated file (the way the
        # file-store writer would): the endpoint is expected to read it back.
        conn = sqlite3.connect(env["HIVE_CP_DB"])
        try:
            conn.executescript(cp_store.schema_ddl())
            conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, "
                "outcome_json, created_at) VALUES ('dx', 'jx', 'placer', 'r', 'act', 'automatic', "
                "'live', '{}', '{}', 42.0)"
            )
            conn.commit()
        finally:
            conn.close()
        code, body = _asgi_get("/v1/cp/decisions")
    _td.cleanup()
    assert code == 200
    assert body["store_present"] is True
    # The explicit file store is read: the row written to it is answered.
    assert body["count"] == 1
    assert body["decisions"][0]["id"] == "dx"
    assert body["last_tick"] == 42.0


class CpDecisionsSourcePinningTests(unittest.TestCase):
    """A few source-level invariants: they document (and would catch a
    silent rewrite of) the branch shapes the fakes above exercise.

    Kept intentionally narrow — these are the load-bearing lines, not the
    whole file.
    """

    @classmethod
    def setUpClass(cls):
        cls.source = inspect.getsource(cp_decisions)

    def test_error_handler_is_bare_except_with_a_comment(self):
        # Both endpoints swallow EVERY exception from the store read: an
        # absent table on any back end is "no store", not a 500.
        self.assertIn("except Exception:", self.source)
        self.assertIn("no store", self.source)

    def test_limit_is_a_query_validator_not_a_clamp(self):
        self.assertIn("Query(default=DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)", self.source)

    def test_ordering_is_created_at_desc_then_id_desc(self):
        self.assertIn("ORDER BY created_at DESC, id DESC LIMIT ?", self.source)

    def test_decode_catches_type_and_value_error(self):
        self.assertIn("except (TypeError, ValueError):", self.source)

    def test_rows_are_zipped_strictly_against_the_column_names(self):
        self.assertIn("strict=True", self.source)


if __name__ == "__main__":
    unittest.main()
