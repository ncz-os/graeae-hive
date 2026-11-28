"""What a decide READ, logged beside the decision log, so a sweep tick replays offline (plan question 14).

The decision log (:mod:`hive.cp.decision_log`) keeps every entry with the lifecycle row it answered. That is
enough for the loops that decide on those rows alone. The sweeps (``dlq_sweep``, ``bus_retention``, ``triage``,
``author_gap``, ``closure_sweep``, ``continuation_sweep``) decide on bus listings they read themselves, the
doctor core's own bus reads, and closure's git proofs; the ``v2_rules`` stage of the disposition walk reads
every failed row's recorded signature and the doctor's durable resubmit counter. None of that was logged, so
``scripts/cp_replay_log.py`` reported those ticks ``not_replayable``.

The method is record/replay at the input boundary (the way deterministic-replay systems journal their
nondeterministic inputs): every read a decide makes through one of the seams below is captured in order,
canonicalised (compact JSON, key order as read), hashed and stored with the tick (the decide itself gets the
answer untouched); the replay installs the same seams in PLAYBACK mode, so the
decide sees exactly the answers it saw, with no network. The seams:

* ``bus.get`` -- the tick's backlog reader (``get(path)``) the sweeps take as a keyword;
* ``doctor.get`` -- the doctor core's ``_http("GET", ...)`` while a decide runs (the continuation, closure,
  triage and author-gap cores read children and parents through it);
* ``git.proof`` -- closure's ``git_proof(repo, head, base)``;
* ``v2.prior_actions`` / ``v2.resubmits`` -- the two non-row inputs of a ``v2_rules`` decision;
* ``tick.rows`` -- the lifecycle rows the tick handed the decide, for the loops in :data:`ROW_INPUT_LOOPS`
  (a sweep reads rows that are not its own entries: closure's children and branch owners, the dead-letter
  copies). The log keeps a row only beside the entry that answered it, which is not that set;
* ``tick.bus_rows`` -- the tick's bus job rows (``BusReads.rows``, or the failed read), for the loops in
  :data:`BUS_ROW_INPUT_LOOPS`: the deployer reads restart requests off them and the disposition walk reads
  ``result`` (the orphan classifier, the report and review timers) where the lifecycle rows carry none;
* ``deploy.facts`` / ``git.ancestor`` -- the deployer's deploy facts (integrate tip, deployed head, the
  timer's ancestry flag) and every ancestry check a decide makes (2026-11-12, S3b);
* ``bus.agents`` / ``store.merge_lanes`` / ``port.superseded`` / ``port.branch_proof`` -- the disposition
  walk's other reads: the agent listing (live worker kinds), the lane table, the merge port's merged and
  content-landed facts (with its per-process TTL cache, which a replay process does not have) and the
  relabel proofs;
* ``tick.remedy_entries`` -- the class-remedy and operator-answer entries the tick joins to the disposition
  loop's own (they come from the store, before the decide);
* ``env`` -- the configuration a decide reads (:data:`ENV_INPUT_LOOPS`): every ``HIVE_*`` / ``DLQ_*`` name it
  reads through ``os.environ`` while it runs, with its value (``None`` when unset), one record per tick. A
  name that looks like a credential (:data:`SECRET_NAME`) is never recorded; the replay runs with the tick's
  values and with every other such name unset.

Storage is content addressed and bounded, so the log does not repeat what did not change:

* each read is one ``decision_log_inputs`` row: ``(tick_id, loop, seq, source, key, sha256, bytes, ref)``, where
  ``sha256`` is the hash of the canonical answer and ``bytes`` its size;
* the answer itself is a zlib-compressed blob in ``decision_log_blobs`` keyed by its own sha256; a listing
  (``{"jobs": [...]}``, the doctor's ``(status, {"jobs": [...]})`` too) is stored as a MANIFEST of per-row blob
  hashes, so a row that did not change between ticks -- most rows of a 1000-row backlog -- is stored once; a
  listing of more than :data:`CHUNK_MIN_ROWS` rows (the production lifecycle listing is ~17 600 rows) keeps
  its row hashes in content-defined CHUNKS under a small top manifest, so a tick whose listing changed in a
  few rows stores those rows and a few chunks, not 17 600 hashes again;
* the per-tick tiny reads (:data:`GROUPED_SOURCES`) are one record per source per tick;
* :data:`MAX_READ_BYTES_ENV` caps each stored blob (one answer, one ROW of a listing): a read with a blob over
  it keeps its hash only (``ref`` NULL); a tick stops storing new blobs once it has added
  :data:`MAX_TICK_BYTES_ENV` compressed bytes (the blobs that fit stay, so a cold store converges over a few
  ticks); such a tick is reported ``not_replayable`` with the reason, never compared on a partial snapshot;
* retention is the decision log's own: :func:`hive.cp.decision_log.prune` drops a tick's input rows with the
  tick (same cutoff, whole ticks, never ahead of a tick the log still keeps); a blob's ``at`` is refreshed
  when a tick references it and it is older than :data:`BLOB_REFRESH_S`, and blobs go
  :data:`BLOB_REFRESH_S` after the cutoff, so a referenced blob is never pruned and an unchanged row is not
  rewritten every tick.

``HIVE_CP_DECISION_LOG_INPUTS=0`` turns the recording off (the log is then what it was before 2026-11-12).
Recording is fail-safe like the log: a failure to store inputs never changes what the tick decided.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import importlib
import json
import math
import os
import re
import sys
import weakref
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping, MutableMapping, Sequence
from typing import Any

SOURCE_BUS_GET = "bus.get"
SOURCE_DOCTOR_GET = "doctor.get"
SOURCE_GIT_PROOF = "git.proof"
SOURCE_V2_PRIOR = "v2.prior_actions"
SOURCE_V2_RESUBMITS = "v2.resubmits"
SOURCE_ROWS = "tick.rows"
SOURCE_BUS_ROWS = "tick.bus_rows"
SOURCE_REMEDIES = "tick.remedy_entries"
SOURCE_DEPLOY_FACTS = "deploy.facts"
SOURCE_ANCESTOR = "git.ancestor"
SOURCE_AGENTS = "bus.agents"
SOURCE_LANES = "store.merge_lanes"
SOURCE_PORT_FACTS = "port.superseded"
SOURCE_BRANCH_PROOF = "port.branch_proof"
SOURCE_ENV = "env"
#: which callables the tick wired into the decide (a replay wires the same ones, in playback)
SOURCE_WIRED = "meta.wired"

#: the loops whose candidate rows are logged whole (``tick.rows``): the six sweeps and the disposition walk
#: (its ``v2_rules`` stage reads every failed row's signature). The other loops replay from their entries' rows.
ROW_INPUT_LOOPS = frozenset(
    {
        "dlq_sweep",
        "bus_retention",
        "triage",
        "author_gap",
        "closure_sweep",
        "continuation_sweep",
        "disposition",
        "escalation",
    }
)
#: the loops that read the tick's bus JOB rows (``tick.bus_rows``): the deployer's restart requests and the
#: disposition walk's ``result`` reads
BUS_ROW_INPUT_LOOPS = frozenset({"disposition", "deployer", "escalation"})
#: the loops whose configuration reads are logged (``env``): every loop the replay replays from its inputs
ENV_INPUT_LOOPS = ROW_INPUT_LOOPS | {"deployer"}
#: the reads a decide makes once per ROW with a tiny answer (the ``v2_rules`` stage's priors and the durable
#: resubmit count, about 950 each a production tick): one record per source per tick, ``{key: [answers]}``
#: under the key :data:`GROUP_KEY`, instead of one index row per call (S3b, 2026-11-12: those calls were 1 890
#: of the 2 160 index rows a production tick wrote)
GROUPED_SOURCES = frozenset({SOURCE_V2_PRIOR, SOURCE_V2_RESUBMITS})
GROUP_KEY = "*"
#: the environment names whose value a decide's configuration is (recorded); anything else is not read back
ENV_PREFIXES = ("HIVE_", "DLQ_")
#: a name that may hold a credential is never recorded, whatever its prefix
SECRET_NAME = re.compile(r"TOKEN|SECRET|PASS|KEY|CRED|AUTH|COOKIE|DSN|URL", re.IGNORECASE)

ENABLED_ENV = "HIVE_CP_DECISION_LOG_INPUTS"
MAX_READ_BYTES_ENV = "HIVE_CP_DECISION_LOG_INPUT_MAX_BYTES"
DEFAULT_MAX_READ_BYTES = 16 * 1024 * 1024
MAX_TICK_BYTES_ENV = "HIVE_CP_DECISION_LOG_INPUT_TICK_BYTES"
DEFAULT_MAX_TICK_BYTES = 4 * 1024 * 1024

#: the modules whose ``_http`` the doctor core's reads go through (a GET there is a recorded read)
DOCTOR_HTTP_MODULES = ("hive.workers.doctor",)

#: the keyword arguments of a decide that are read seams: name -> source
_KWARG_SOURCES = {"get": SOURCE_BUS_GET, "git_proof": SOURCE_GIT_PROOF, "ancestor_check": SOURCE_ANCESTOR}
#: the seams called with several positional arguments (keyed by their JSON); the others take one path
_CALL_SOURCES = frozenset({SOURCE_GIT_PROOF, SOURCE_ANCESTOR})

_ERROR_KEY = "__read_error__"
#: the one key of a recorded failed read (``{ERROR_KEY: "<type>: <message>"}``)
ERROR_KEY = _ERROR_KEY
_LISTING_KEY = "__listing__"
_ROWS_TEMPLATE = {"__rows__": True}

_DDL = (
    "CREATE TABLE IF NOT EXISTS decision_log_inputs ("
    " tick_id TEXT NOT NULL,"
    " at REAL NOT NULL,"
    " loop TEXT NOT NULL,"
    " seq INTEGER NOT NULL,"
    " source TEXT NOT NULL,"
    " key TEXT NOT NULL,"
    " sha256 TEXT NOT NULL,"
    " bytes INTEGER NOT NULL,"
    " ref TEXT"
    ")",
    "CREATE INDEX IF NOT EXISTS idx_decision_log_inputs_tick ON decision_log_inputs(tick_id)",
    "CREATE INDEX IF NOT EXISTS idx_decision_log_inputs_at ON decision_log_inputs(at)",
    "CREATE TABLE IF NOT EXISTS decision_log_blobs ("
    " sha256 TEXT PRIMARY KEY,"
    " at REAL NOT NULL,"
    " bytes INTEGER NOT NULL,"
    " body BLOB NOT NULL"
    ")",
    "CREATE INDEX IF NOT EXISTS idx_decision_log_blobs_at ON decision_log_blobs(at)",
    # a row stored as a PATCH against an earlier full version of itself names that base here, so a tick that
    # references the patch keeps the base too (S3b)
    "CREATE TABLE IF NOT EXISTS decision_log_blob_bases (sha256 TEXT PRIMARY KEY, base TEXT NOT NULL)",
)

_ACTIVE: contextvars.ContextVar[Reads | None] = contextvars.ContextVar("hive_cp_decision_inputs", default=None)


class MissingInput(LookupError):
    """A replayed decide read something the logged tick did not read."""


class RecordedReadError(RuntimeError):
    """The read failed when the tick ran; the replay fails it the same way."""


def _env_number(name: str, default: float, env: Mapping[str, str] | None = None) -> float:
    raw = str((os.environ if env is None else env).get(name) or "").strip()
    try:
        value = float(raw)
    except ValueError:
        return float(default)
    return value if value > 0 and math.isfinite(value) else float(default)


def enabled(env: Mapping[str, str] | None = None) -> bool:
    raw = str((os.environ if env is None else env).get(ENABLED_ENV) or "on").strip().lower()
    return raw not in {"0", "off", "false", "no"}


def max_read_bytes(env: Mapping[str, str] | None = None) -> int:
    return int(_env_number(MAX_READ_BYTES_ENV, DEFAULT_MAX_READ_BYTES, env))


def max_tick_bytes(env: Mapping[str, str] | None = None) -> int:
    return int(_env_number(MAX_TICK_BYTES_ENV, DEFAULT_MAX_TICK_BYTES, env))


def canonical(value: Any) -> bytes:
    """The canonical bytes of an answer: compact JSON, UTF-8, a non-JSON value as ``str``.

    Keys keep the order they were read in (not sorted): the replay hands the decide its dicts in the order the
    tick saw them, and the same answer from the bus always serialises the same way, so the hash is stable.
    """
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str).encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Reads:
    """One loop tick's reads, in order: recorded live, or played back from the log.

    The same ``(source, key)`` read twice is two reads: each answer is recorded in turn and the playback
    hands them back in the same order (a decide that re-reads a path, or retries a failed read, replays
    exactly as it ran); a read past the recorded ones is :class:`MissingInput`.
    """

    def __init__(self, *, playback: Sequence[Mapping[str, Any]] | None = None, env: bool = False) -> None:
        self.playback = playback is not None
        self.reads: list[dict[str, Any]] = []
        self._values: dict[tuple[str, str], list[Any]] = {}
        self._cursor: dict[tuple[str, str], int] = {}
        self.missing: list[tuple[str, str]] = []
        #: the configuration names read while recording (first value wins), or the tick's when played back
        self.env: dict[str, str | None] | None = {} if env else None
        #: grouped sources (:data:`GROUPED_SOURCES`): ``{key: [answers]}``, one record per source per tick
        self._groups: dict[str, dict[str, list[Any]]] = {}
        for item in playback or ():
            if str(item["source"]) == SOURCE_ENV:
                recorded = item.get("value")
                self.env = {str(k): (None if v is None else str(v)) for k, v in dict(recorded or {}).items()}
                continue
            if (
                str(item["source"]) in GROUPED_SOURCES
                and str(item["key"]) == GROUP_KEY
                and isinstance(item.get("value"), Mapping)
            ):
                for key, answers in item["value"].items():
                    self._values.setdefault((str(item["source"]), str(key)), []).extend(list(answers or ()))
                self.reads.append(dict(item))
                continue
            key = (str(item["source"]), str(item["key"]))
            self._values.setdefault(key, []).append(item.get("value"))
            self.reads.append(dict(item))

    def __len__(self) -> int:
        return len(self.reads) + (1 if self.env is not None and not self.playback else 0)

    def _put(self, source: str, key: str, value: Any) -> None:
        self._values.setdefault((source, key), []).append(value)
        if source in GROUPED_SOURCES:
            group = self._groups.get(source)
            if group is None:
                group = self._groups[source] = {}
                self.reads.append({"source": source, "key": GROUP_KEY, "value": group})
            group.setdefault(key, []).append(value)
            return
        self.reads.append({"source": source, "key": key, "value": value})

    def _answer(self, k: tuple[str, str]) -> Any:
        answers = self._values.get(k) or []
        at = self._cursor.get(k, 0)
        if at >= len(answers):
            self.missing.append(k)
            raise MissingInput(f"{k[0]} {k[1]!r} was not read (that often) by the logged tick")
        self._cursor[k] = at + 1
        value = answers[at]
        if isinstance(value, Mapping) and _ERROR_KEY in value and len(value) == 1:
            raise RecordedReadError(str(value[_ERROR_KEY]))
        return value

    def _failed(self, k: tuple[str, str], exc: BaseException) -> None:
        self._put(k[0], k[1], {_ERROR_KEY: f"{type(exc).__name__}: {exc}"[:300]})

    def read(self, source: str, key: Any, fetch: Callable[[], Any]) -> Any:
        k = (str(source), str(key))
        if self.playback:
            return self._answer(k)
        try:
            value = fetch()
        except Exception as exc:
            self._failed(k, exc)
            raise
        # the recording is transparent: the decide gets the answer itself, the log a JSON copy taken NOW
        # (a decide that edits the answer afterwards does not edit the record)
        self._put(k[0], k[1], json.loads(canonical(value)))
        return value

    async def aread(self, source: str, key: Any, fetch: Callable[[], Any]) -> Any:
        """:meth:`read` for an awaitable ``fetch()`` (a store read on the tick's connection, a port thread)."""
        k = (str(source), str(key))
        if self.playback:
            return self._answer(k)
        try:
            value = await fetch()
        except Exception as exc:
            self._failed(k, exc)
            raise
        self._put(k[0], k[1], json.loads(canonical(value)))
        return value

    def env_value(self, name: str, real: Mapping[str, str]) -> str | None:
        """One configuration read: recorded (first value wins) or answered from the tick's configuration."""
        if self.playback:
            # the tick's value; a name the tick never read is unset (the default), never the replay host's
            return (self.env or {}).get(name)
        value = real.get(name)
        if self.env is not None and name not in self.env:
            self.env[name] = value
        return value

    def note(self, source: str, key: Any, value: Any) -> None:
        """Record ``value`` as read WITHOUT handing a copy back: the decide keeps the caller's own object.

        For the tick's rows: a decide may annotate them (the disposition walk does) and the tick reads them
        after it, so the decide must see the original list; the log keeps its canonical copy.
        """
        if self.playback or (str(source), str(key)) in self._values:
            return
        if isinstance(value, list) and value and all(isinstance(row, Mapping) for row in value):
            # a listing (the tick's rows): each row serialised once, now (S3b); materialised only if read back
            self._put(str(source), str(key), _Snap(value))
            return
        self._put(str(source), str(key), json.loads(canonical(value)))

    def value(self, source: str, key: Any, default: Any = None) -> Any:
        """The first answer recorded for ``(source, key)`` (``default`` when it was never read)."""
        answers = self._values.get((str(source), str(key)))
        if not answers:
            return default
        return answers[0].value() if isinstance(answers[0], _Snap) else answers[0]

    def mark_wired(self, names: Sequence[str]) -> None:
        """Record which read seams the tick wired (a union: the tick and a decide may both add names)."""
        if self.playback or not names:
            return
        found = self._values.get((SOURCE_WIRED, "kwargs"))
        if not found:
            self._put(SOURCE_WIRED, "kwargs", sorted(set(names)))
            return
        merged = sorted(set(found[0]) | set(names))
        found[0] = merged
        for item in self.reads:
            if item["source"] == SOURCE_WIRED and item["key"] == "kwargs":
                item["value"] = merged
                break

    def wired(self) -> list[str]:
        return list(self.value(SOURCE_WIRED, "kwargs") or [])

    def env_item(self) -> dict[str, Any] | None:
        """The ``env`` record stored with the tick (``None`` when no configuration was read)."""
        if self.playback or self.env is None:
            return None
        # stored even when empty: the replay then knows the tick read no configuration (every name unset)
        return {"source": SOURCE_ENV, "key": "names", "value": dict(sorted(self.env.items()))}


def read(source: str, key: Any, fetch: Callable[[], Any]) -> Any:
    """``fetch()`` through the active recorder (``fetch()`` itself when nothing is recording)."""
    reads = _ACTIVE.get()
    if reads is None:
        return fetch()
    return reads.read(source, key, fetch)


async def aread(source: str, key: Any, fetch: Callable[[], Any]) -> Any:
    """``await fetch()`` through the active recorder (``await fetch()`` itself when nothing is recording)."""
    reads = _ACTIVE.get()
    if reads is None:
        return await fetch()
    return await reads.aread(source, key, fetch)


def note(source: str, key: Any, value: Any) -> None:
    """:meth:`Reads.note` on the active recorder (nothing when none is recording)."""
    reads = _ACTIVE.get()
    if reads is not None:
        reads.note(source, key, value)


def mark_wired(names: Sequence[str]) -> None:
    """:meth:`Reads.mark_wired` on the active recorder (nothing when none is recording)."""
    reads = _ACTIVE.get()
    if reads is not None:
        reads.mark_wired(names)


def recorded_call(source: str, fn: Callable[..., Any] | None) -> Callable[..., Any] | None:
    """``fn`` with every call recorded (or played back) as one read keyed by its arguments' JSON."""
    if fn is None:
        return None
    if getattr(fn, "_decision_inputs_source", None) == source:
        return fn  # already recording into this source

    def call(*args: Any) -> Any:
        return read(source, json.dumps(list(args), default=str), lambda: fn(*args))

    call._decision_inputs_source = source  # type: ignore[attr-defined]
    # keep what a caller may need to find behind the wrapper: the closure sweep's supersession pass reads the git
    # port off the ``git_proof`` seam, and the recording wrapper hid it (the pass was skipped in production)
    call.__wrapped__ = fn  # type: ignore[attr-defined]
    port = getattr(fn, "port", None)
    if port is not None:
        call.port = port  # type: ignore[attr-defined]
    return call


# ---------------------------------------------------------------------------
# The seams
# ---------------------------------------------------------------------------


def _recorded(source: str, fn: Callable[..., Any]) -> Callable[..., Any]:
    if source in _CALL_SOURCES:
        return recorded_call(source, fn)  # type: ignore[return-value]

    def get(path: Any) -> Any:
        return read(source, path, lambda: fn(path))

    return get


def _missing(*_args: Any, **_kwargs: Any) -> Any:
    """A seam's fetch in playback: never called (the read answers from the log or raises)."""
    raise MissingInput("no live read in a replay")


def _played(source: str) -> Callable[..., Any]:
    if source in _CALL_SOURCES:
        return recorded_call(source, _missing)  # type: ignore[return-value]
    return lambda path: read(source, path, _missing)


def recording_kwargs(kwargs: Mapping[str, Any], reads: Reads | None) -> dict[str, Any]:
    """The tick's decide keywords with every read seam recording into ``reads``."""
    out = dict(kwargs)
    if reads is None:
        return out
    wired = [name for name in _KWARG_SOURCES if out.get(name) is not None]
    if wired:  # a loop with no read seam logs nothing for it
        reads.mark_wired(wired)
    for name in wired:
        out[name] = _recorded(_KWARG_SOURCES[name], out[name])
    return out


def playback_kwargs(kwargs: Mapping[str, Any], reads: Reads) -> dict[str, Any]:
    """The replay's decide keywords: the seams the tick wired, answering from the log; the others unset."""
    out = dict(kwargs)
    wired = set(reads.wired())
    for name, source in _KWARG_SOURCES.items():
        if name in out or name in wired:
            out[name] = _played(source) if name in wired else None
    return out


def _hook(real: Callable[..., Any]) -> Callable[..., Any]:
    def hooked(method: str, path: str, body: Any = None, timeout: float = 15.0) -> Any:
        reads = _ACTIVE.get()
        if reads is None or str(method).upper() != "GET":
            return real(method, path, body, timeout)
        try:
            value = reads.read(SOURCE_DOCTOR_GET, path, lambda: list(real(method, path, body, timeout)))
        except MissingInput:
            return 0, None  # the doctor's "no answer": its unreachable-bus path, as an offline read
        return tuple(value) if isinstance(value, list) else value

    hooked.__wrapped__ = real  # type: ignore[attr-defined]
    hooked._decision_inputs_hook = True  # type: ignore[attr-defined]
    return hooked


@contextlib.contextmanager
def _doctor_reads() -> Iterator[None]:
    """The doctor core's GETs recorded (or played back) for the duration; the real ``_http`` restored after."""
    swapped: list[tuple[Any, Any, Any]] = []
    for name in DOCTOR_HTTP_MODULES:
        module = sys.modules.get(name)
        if module is None:
            try:
                module = importlib.import_module(name)
            except Exception:  # noqa: BLE001 - no doctor core, nothing of it to record
                continue
        real = getattr(module, "_http", None)
        if not callable(real) or getattr(real, "_decision_inputs_hook", False):
            continue
        hooked = _hook(real)
        module._http = hooked
        swapped.append((module, real, hooked))
    try:
        yield
    finally:
        for module, real, hooked in reversed(swapped):
            if getattr(module, "_http", None) is hooked:  # something else replaced it meanwhile: leave theirs
                module._http = real


def env_recordable(name: Any) -> bool:
    """Whether ``name`` is configuration the log keeps: a ``HIVE_*`` / ``DLQ_*`` name that is not a credential."""
    text = str(name)
    return text.startswith(ENV_PREFIXES) and not SECRET_NAME.search(text)


class _Environ(MutableMapping):
    """``os.environ`` while a decide runs: its configuration reads go through the recorder.

    A recordable name (:func:`env_recordable`) is recorded with the value read, or answered from the tick's
    configuration in playback; any other name, and every write, go to the real environment untouched. A copy
    of the whole environment (``dict(os.environ)``) reads every name: the recordable ones are recorded like
    any read, a credential never is. In playback the names are the tick's configuration plus the real
    non-configuration names, so a copy sees what the tick saw.
    """

    def __init__(self, real: MutableMapping[str, str], reads: Reads) -> None:
        self._real = real
        self._reads = reads

    def __getitem__(self, name: str) -> str:
        if env_recordable(name):
            value = self._reads.env_value(name, self._real)
            if value is None:
                raise KeyError(name)
            return value
        return self._real[name]

    def __setitem__(self, name: str, value: str) -> None:
        self._real[name] = value

    def __delitem__(self, name: str) -> None:
        del self._real[name]

    def _names(self) -> list[str]:
        if not self._reads.playback:
            return list(self._real)
        # playback: the real names that are not configuration, then the tick's configuration that was set
        names = [name for name in self._real if not env_recordable(name)]
        return names + [name for name, value in (self._reads.env or {}).items() if value is not None]

    def __iter__(self) -> Iterator[str]:
        return iter(self._names())

    def __len__(self) -> int:
        return len(self._names())

    def copy(self) -> dict[str, str]:
        return {name: self[name] for name in self._names()}


@contextlib.contextmanager
def _environ(reads: Reads) -> Iterator[None]:
    """``os.environ`` (and so ``os.getenv``) answered through ``reads`` for the duration; restored after."""
    if reads.env is None:  # not a configuration-logging loop, or a tick logged before its configuration was
        yield
        return
    real = os.environ
    if isinstance(real, _Environ):  # nested: the outer recorder keeps the environment
        yield
        return
    proxy = _Environ(real, reads)
    os.environ = proxy  # type: ignore[assignment]  # noqa: B003 - a read proxy; the process environment is untouched
    try:
        yield
    finally:
        if os.environ is proxy:
            os.environ = real  # noqa: B003 - the real mapping back


@contextlib.contextmanager
def active(reads: Reads | None) -> Iterator[Reads | None]:
    """Every seam records into (or plays back from) ``reads`` inside the block; ``None`` changes nothing."""
    if reads is None:
        yield None
        return
    token = _ACTIVE.set(reads)
    try:
        with _doctor_reads(), _environ(reads):
            yield reads
    finally:
        _ACTIVE.reset(token)


# ---------------------------------------------------------------------------
# Storage: content addressed, listings split per row, bounded per read and per tick
# ---------------------------------------------------------------------------


async def ensure_schema(conn: Any) -> None:
    for statement in _DDL:
        await conn.execute(statement)


def _split(value: Any) -> tuple[Any, list[Any]] | None:
    """``(manifest_template, rows)`` when ``value`` is a listing: ``{"jobs": [...]}``, ``[status, {...}]`` or a
    list of row objects (the tick's rows); anything else is stored as one blob."""
    if isinstance(value, dict) and isinstance(value.get("jobs"), list):
        return {**value, "jobs": None}, value["jobs"]
    if isinstance(value, list) and value and all(isinstance(item, dict) for item in value):
        return dict(_ROWS_TEMPLATE), value
    if isinstance(value, list) and len(value) == 2 and isinstance(value[1], dict):
        inner = _split(value[1])
        if inner is not None:
            return [value[0], inner[0]], inner[1]
    return None


def _join(template: Any, rows: list[Any]) -> Any:
    if template == _ROWS_TEMPLATE:
        return rows
    if isinstance(template, dict):
        return {**template, "jobs": rows}
    return [template[0], _join(template[1], rows)]


#: a blob's ``at`` (its newest reference) is refreshed at most this often, so an unchanged row referenced by
#: every tick is not rewritten every tick; the prune keeps a blob this much longer than the ticks, so a blob a
#: kept tick references is never pruned (its ``at`` is at most this old when that tick stored it). Measured on
#: the bus host 2026-11-12: the log's 250 000-row cap, not its 48 h age, bounds it there (about 45 minutes,
#: ten ticks), so the margin is short: an unchanged row is rewritten about once in seven ticks, and a blob
#: outlives its last tick by at most half an hour
BLOB_REFRESH_S = 1800.0
#: a listing of more rows than this is stored as CHUNKS of row hashes (content-defined boundaries) under a small
#: top manifest, so a tick whose listing changed in a few rows stores a few chunks, not every row's hash again
CHUNK_MIN_ROWS = 64
#: a chunk ends after an entry whose hash is 0 modulo this (about this many entries a chunk) or at
#: CHUNK_MAX_ROWS; chunk hashes are chunked again until a level fits CHUNK_MIN_ROWS (a tree), so a tick whose
#: changes are spread over the listing rewrites small chunks (measured 2026-11-12: ~870 of 17 600 lifecycle
#: rows changed in one production tick, spread over the whole listing)
CHUNK_BOUNDARY = 8
CHUNK_MAX_ROWS = 64
_CHUNKS_KEY = "__chunks__"
#: SQLite's bound-parameter budget per statement, with room for the two scalars of the refresh
_SQL_BATCH = 400


class _Snap:
    """A listing :meth:`Reads.note` recorded: each row's canonical bytes, taken once when it was noted.

    The tick's lifecycle rows are ~70 MB of canonical JSON in production: a deep JSON copy per loop (and a
    second serialisation in :func:`store`) cost seconds a tick. The snapshot serialises each row once; the
    whole read's canonical bytes are the rows joined (``[r1,r2,...]``, exactly what :func:`canonical` gives
    for a list), hashed incrementally.
    """

    __slots__ = ("rows", "_value")

    def __init__(self, rows: Sequence[Mapping[str, Any]]) -> None:
        self.rows = [canonical(row) for row in rows]
        self._value: Any = None

    def size(self) -> int:
        return sum(len(r) for r in self.rows) + max(0, len(self.rows) - 1) + 2

    def digest(self) -> str:
        h = hashlib.sha256(b"[")
        for n, row in enumerate(self.rows):
            if n:
                h.update(b",")
            h.update(row)
        h.update(b"]")
        return h.hexdigest()

    def value(self) -> Any:
        if self._value is None:
            self._value = [json.loads(row) for row in self.rows]
        return self._value


def _chunked(hashes: Sequence[str]) -> list[list[str]]:
    """Content-defined chunks: an insertion or a changed row moves one boundary at most, not every chunk."""
    out: list[list[str]] = []
    current: list[str] = []
    for sha in hashes:
        current.append(sha)
        if int(sha[:8], 16) % CHUNK_BOUNDARY == 0 or len(current) >= CHUNK_MAX_ROWS:
            out.append(current)
            current = []
    if current:
        out.append(current)
    return out


#: the blobs this process confirmed stored (and refreshed) in the current tick, per connection: the six
#: loops that note the same rows in one tick do not each re-check every row (a weak reference, so a new
#: connection -- another tick, another store -- never inherits it)
_TICK_MEMO: dict[str, Any] = {"conn": None, "now": None, "shas": set()}


def _memo(conn: Any, now: float) -> set[str]:
    ref = _TICK_MEMO["conn"]
    if ref is None or ref() is not conn or _TICK_MEMO["now"] != float(now):
        try:
            _TICK_MEMO["conn"] = weakref.ref(conn)
        except TypeError:  # an object that cannot be weakly referenced: no memo
            _TICK_MEMO["conn"] = None
            return set()
        _TICK_MEMO["now"] = float(now)
        _TICK_MEMO["shas"] = set()
    return _TICK_MEMO["shas"]


def remember(conn: Any, now: float, shas: Iterable[str]) -> None:
    """Mark ``shas`` stored for this tick, once their transaction committed (the decision log calls it)."""
    _memo(conn, now).update(shas)


_PATCH_KEY = "__patch__"
#: per listing (source, key): row id -> the hash of the last FULL version of that row this process stored or
#: read, the base a changed row's patch is written against (in memory: after a restart a changed row is stored
#: whole once and becomes the base again)
_KEYFRAMES: dict[tuple[str, str], dict[str, str]] = {}
#: a patch larger than this share of the full row is not worth it: the row is stored whole (a new base)
PATCH_MAX_SHARE = 0.5


def _row_id(row: Mapping[str, Any]) -> str:
    return str(row.get("job_id") or row.get("id") or "")


def _patch(base: Mapping[str, Any], row: Mapping[str, Any], base_sha: str) -> dict[str, Any] | None:
    """``row`` as the keys that differ from ``base`` (None when the result would not rebuild it exactly)."""
    changed = {k: v for k, v in row.items() if k not in base or base[k] != v}
    gone = [k for k in base if k not in row]
    out: dict[str, Any] = {_PATCH_KEY: base_sha, "set": changed}
    if gone:
        out["del"] = gone
    return out


def _apply(base: Mapping[str, Any], patch: Mapping[str, Any]) -> dict[str, Any]:
    row = dict(base)
    for key in patch.get("del") or ():
        row.pop(key, None)
    row.update(patch.get("set") or {})
    return row


class _Writer:
    """New blobs for one tick's reads, batched: one SELECT and one refresh per ~400 hashes, not two per row."""

    def __init__(self, conn: Any, now: float, tick_cap: int, read_cap: int) -> None:
        self.conn, self.now, self.cap, self.read_cap = conn, float(now), tick_cap, read_cap
        self.added = 0  # compressed bytes of NEW blobs this tick
        self.raw = 0
        self.new = 0
        self.patches = 0
        self.over = False
        self.known = set(_memo(conn, now))
        self.confirmed: set[str] = set()

    async def _present(self, shas: Sequence[str]) -> set[str]:
        """Which of ``shas`` are stored; each found blob (and a patch's base) refreshed if it is old."""
        present: set[str] = set()
        for at in range(0, len(shas), _SQL_BATCH):
            batch = list(shas[at : at + _SQL_BATCH])
            marks = ",".join("?" for _ in batch)
            cursor = await self.conn.execute(f"SELECT sha256 FROM decision_log_blobs WHERE sha256 IN ({marks})", batch)
            present.update(str(row[0]) for row in await cursor.fetchall())
            stale = (self.now, self.now - BLOB_REFRESH_S)
            await self.conn.execute(
                f"UPDATE decision_log_blobs SET at = ? WHERE at < ? AND sha256 IN ({marks})", (*stale, *batch)
            )
            await self.conn.execute(
                "UPDATE decision_log_blobs SET at = ? WHERE at < ? AND sha256 IN"
                f" (SELECT base FROM decision_log_blob_bases WHERE sha256 IN ({marks}))",
                (*stale, *batch),
            )
        self.known.update(present)
        self.confirmed.update(present)
        return present

    async def _insert(self, sha: str, raw: int, body: bytes, base: str | None = None) -> bool:
        if self.over or self.added + len(body) > self.cap:
            self.over = True
            return False
        await self.conn.execute(
            "INSERT INTO decision_log_blobs (sha256, at, bytes, body) VALUES (?, ?, ?, ?)", (sha, self.now, raw, body)
        )
        if base is not None:
            await self.conn.execute(
                "INSERT OR REPLACE INTO decision_log_blob_bases (sha256, base) VALUES (?, ?)", (sha, base)
            )
            self.patches += 1
        self.known.add(sha)
        self.confirmed.add(sha)
        self.added += len(body)
        self.raw += raw
        self.new += 1
        return True

    async def put(self, blobs: Sequence[tuple[str, bytes]]) -> bool:
        """Store each ``(sha, data)`` not stored yet; False when the budget ran out.

        Partial progress is kept: the blobs that fit are stored, so the next tick reuses them and a cold store
        converges; the read whose blobs did not all fit keeps its hash only this tick.
        """
        todo: dict[str, bytes] = {}
        for sha, data in blobs:
            if sha not in self.known and sha not in todo:
                todo[sha] = data
        if not todo:
            return True
        present = await self._present(list(todo))
        complete = True
        for sha, data in todo.items():
            if sha not in present and not await self._insert(sha, len(data), zlib.compress(data, 6)):
                complete = False
        return complete

    async def _bases(self, shas: Sequence[str]) -> dict[str, Any]:
        """The stored FULL rows among ``shas`` (a patch is never a base)."""
        out: dict[str, Any] = {}
        for at in range(0, len(shas), _SQL_BATCH):
            batch = list(shas[at : at + _SQL_BATCH])
            marks = ",".join("?" for _ in batch)
            cursor = await self.conn.execute(
                f"SELECT sha256, body FROM decision_log_blobs WHERE sha256 IN ({marks})", batch
            )
            for sha, body in await cursor.fetchall():
                try:
                    value = json.loads(zlib.decompress(body))
                except (ValueError, zlib.error):
                    continue
                if isinstance(value, dict) and _PATCH_KEY not in value:
                    out[str(sha)] = value
        return out

    async def rows(self, ident: tuple[str, str], rows: Sequence[bytes]) -> list[str] | None:
        """A listing's rows as blobs: a changed row as a PATCH against its last full version when that is
        smaller (production: ~900 of 17 600 lifecycle rows change a tick, most in one field)."""
        hashed = [(digest(row), row) for row in rows]
        todo: dict[str, bytes] = {}
        for sha, row in hashed:
            if sha not in self.known and sha not in todo:
                todo[sha] = row
        if todo:
            present = await self._present(list(todo))
            missing = [(sha, row) for sha, row in todo.items() if sha not in present]
            frames = _KEYFRAMES.setdefault(ident, {})
            parsed = [(sha, raw, json.loads(raw)) for sha, raw in missing]
            wanted = {frames.get(_row_id(value)) for _sha, _raw, value in parsed if isinstance(value, dict)}
            bases = await self._bases(sorted(b for b in wanted if b))
            for sha, raw, value in parsed:
                rid = _row_id(value) if isinstance(value, dict) else ""
                base_sha = frames.get(rid) if rid else None
                full = zlib.compress(raw, 6)
                body, base = full, None
                if base_sha in bases and isinstance(value, dict):
                    patch = _patch(bases[base_sha], value, base_sha)
                    if patch is not None and canonical(_apply(bases[base_sha], patch)) == raw:
                        packed = zlib.compress(canonical(patch), 6)
                        if len(packed) <= PATCH_MAX_SHARE * len(full):
                            body, base = packed, base_sha
                if not await self._insert(sha, len(raw), body, base):
                    return None
                if base is None and rid:
                    frames[rid] = sha  # stored whole: the base for this row's next change
        return [sha for sha, _row in hashed]

    async def value(self, data: bytes) -> str | None:
        """One whole answer as one blob (``None``: over the per-read cap or the budget)."""
        if len(data) > self.read_cap:
            return None
        sha = digest(data)
        return sha if await self.put([(sha, data)]) else None

    async def listing(self, template: Any, rows: Sequence[bytes], ident: tuple[str, str] = ("", "")) -> str | None:
        """A listing: its rows as blobs, then a manifest (a tree of chunks past :data:`CHUNK_MIN_ROWS` rows)."""
        if any(len(row) > self.read_cap for row in rows):
            return None  # one row over the cap: the read keeps its hash only
        hashes = await self.rows(ident, rows)
        if hashes is None:
            return None
        if len(hashes) <= CHUNK_MIN_ROWS:
            return await self.value(canonical({_LISTING_KEY: hashes, "template": template}))
        depth = 0
        while len(hashes) > CHUNK_MIN_ROWS:
            chunk_blobs = [(digest(c), c) for c in (canonical(chunk) for chunk in _chunked(hashes))]
            if not await self.put(chunk_blobs):
                return None
            hashes = [sha for sha, _c in chunk_blobs]
            depth += 1
        return await self.value(canonical({_CHUNKS_KEY: hashes, "depth": depth, "template": template}))


async def store(conn: Any, tick_id: str, loop: str, reads: Reads, *, now: float) -> dict[str, Any]:
    """Write one tick's reads; the caller owns the transaction (the decision log's savepoint).

    The per-read cap (:data:`MAX_READ_BYTES_ENV`) bounds each stored blob -- a whole answer, or one ROW of a
    listing -- not a listing's total: a listing is stored row by row and its unchanged rows cost nothing
    (S3b, 2026-11-12: the production lifecycle listing is ~70 MB and was always over a whole-read cap, so no
    sweep or disposition tick was replayable). The per-tick budget bounds what one tick adds.
    """
    await ensure_schema(conn)
    writer = _Writer(conn, now, max_tick_bytes(), max_read_bytes())
    out: dict[str, Any] = {"reads": 0, "bytes": 0, "hash_only": 0}
    items = list(reads.reads)
    env_item = reads.env_item()
    if env_item is not None:
        items.append(env_item)
    for seq, item in enumerate(items):
        snap = item.get("value")
        if isinstance(snap, _Snap):
            sha, size = snap.digest(), snap.size()
            ref = await writer.listing(dict(_ROWS_TEMPLATE), snap.rows, (str(item["source"]), str(item["key"])))
        else:
            data = canonical(snap)
            sha, size = digest(data), len(data)
            parts = _split(snap)
            if parts is None:
                ref = await writer.value(data)
            else:
                template, rows = parts
                ref = await writer.listing(
                    template, [canonical(row) for row in rows], (str(item["source"]), str(item["key"]))
                )
        if ref is None:
            out["hash_only"] += 1
        await conn.execute(
            "INSERT INTO decision_log_inputs (tick_id, at, loop, seq, source, key, sha256, bytes, ref)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (tick_id, float(now), str(loop), seq, item["source"], item["key"], sha, size, ref),
        )
        out["reads"] += 1
        out["bytes"] += size
    out["new_blob_bytes"] = writer.added
    out["new_blob_raw_bytes"] = writer.raw
    out["new_blobs"] = writer.new
    out["patches"] = writer.patches
    out["confirmed"] = writer.confirmed
    return out


def _blob(conn: Any, sha: str) -> Any:
    row = conn.execute("SELECT body FROM decision_log_blobs WHERE sha256 = ?", (sha,)).fetchone()
    if row is None:
        raise LookupError(f"blob {sha[:12]} is gone")
    value = json.loads(zlib.decompress(row[0]))
    if isinstance(value, dict) and isinstance(value.get(_PATCH_KEY), str):
        base = _blob(conn, value[_PATCH_KEY])
        if not isinstance(base, dict):
            raise LookupError(f"blob {sha[:12]}: its base is not a row")
        return _apply(base, value)
    return value


def load(conn: Any, tick_id: str, loop: str) -> tuple[Reads | None, str]:
    """A logged tick's reads for playback, from a sync ``sqlite3`` connection.

    Answers ``(reads, "complete")``, ``(None, "none")`` (the tick logged no inputs: before 2026-11-12, or a
    loop that read nothing through a seam), or ``(None, <why>)`` when the snapshot cannot be trusted (a read
    kept as a hash only, a blob gone, a reconstruction whose hash differs).
    """
    try:
        found = conn.execute(
            "SELECT source, key, sha256, ref FROM decision_log_inputs WHERE tick_id = ? AND loop = ? ORDER BY seq",
            (tick_id, loop),
        ).fetchall()
    except Exception as exc:  # noqa: BLE001 - an old store has no inputs table
        if "no such table" in str(exc):
            return None, "none"
        raise
    if not found:
        return None, "none"
    items = []
    for source, key, sha, ref in found:
        if ref is None:
            return None, f"{source} {key!r} was over the snapshot cap: its hash is logged, not its answer"
        try:
            stored = _blob(conn, ref)
            if isinstance(stored, dict) and _CHUNKS_KEY in stored:
                hashes = list(stored[_CHUNKS_KEY])
                for _level in range(int(stored.get("depth") or 1)):
                    hashes = [h for chunk in hashes for h in _blob(conn, chunk)]
                value = _join(stored["template"], [_blob(conn, h) for h in hashes])
            elif isinstance(stored, dict) and _LISTING_KEY in stored:
                value = _join(stored["template"], [_blob(conn, h) for h in stored[_LISTING_KEY]])
            else:
                value = stored
        except LookupError as exc:
            return None, f"{source} {key!r}: {exc}"
        if digest(canonical(value)) != sha:
            return None, f"{source} {key!r}: the stored answer does not match its logged hash"
        items.append({"source": source, "key": key, "value": value})
    return Reads(playback=items), "complete"


async def prune(conn: Any, cutoff: float, *, batch: int = 10_000, max_batches: int = 50) -> dict[str, Any]:
    """Drop the inputs of every tick older than ``cutoff`` and every blob no kept tick references.

    Batched like the log's own prune (each DELETE commits on its own); ``done`` is False when the batch
    limit stopped it, and the next tick carries on. A blob's ``at`` is refreshed when a tick references it
    and it is older than :data:`BLOB_REFRESH_S`, so a blob a kept tick references is at most that much older
    than the tick: blobs go at ``cutoff - BLOB_REFRESH_S``, never one a kept tick still needs.
    """
    await ensure_schema(conn)
    await conn.commit()
    out: dict[str, Any] = {"inputs": 0, "blobs": 0, "done": False}
    bounds = {"decision_log_inputs": float(cutoff), "decision_log_blobs": float(cutoff) - BLOB_REFRESH_S}
    for table, name in (("decision_log_inputs", "inputs"), ("decision_log_blobs", "blobs")):
        for _ in range(max(1, int(max_batches))):
            cursor = await conn.execute(
                f"DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE at < ? LIMIT ?)",
                (bounds[table], max(1, int(batch))),
            )
            await conn.commit()
            gone = max(0, int(cursor.rowcount or 0))
            out[name] += gone
            if gone < batch:
                break
        else:
            return out
    if out["blobs"]:
        # a patch's base link goes with the patch
        await conn.execute(
            "DELETE FROM decision_log_blob_bases WHERE sha256 NOT IN (SELECT sha256 FROM decision_log_blobs)"
        )
        await conn.commit()
    out["done"] = True
    return out
