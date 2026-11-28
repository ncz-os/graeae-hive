"""A test that runs the runner entrypoint owns the logger state it writes (flake-4 class).

``runner.main()`` runs ``configure_logging()``: the runner logger's handlers are
REPLACED with a StreamHandler bound to ``sys.stdout`` AT CALL TIME, the level
is forced to INFO and ``propagate`` is turned OFF. Under pytest that stdout is
a capture buffer, closed at the end of the calling test -- so from the first
``main()`` call on, every later ``caplog`` read of ``hive.cp.runner`` is blind
(``propagate=False`` never reaches the root capture handler) and every later
log call dies in ``--- Logging error --- ValueError: I/O operation on closed
file``. That is exactly the flake-4 family (``host_caps_ledger_log``,
``live_warn_once``, ``route_breakers_durable``, ``suite_ledger_refresh`` --
red in full-suite order, green standalone; the polluters are the
``runner.main()`` tests in ``test_doctor_state_path_20261111`` and
``test_runner``).

Process state is test-owned (the 2026-11-14 item-27 env-hygiene rule): the
tests/cp autouse fixture restores handlers/level/propagate after every test.
The pair below pins the ACROSS-TESTS contract; run with ``-p no:randomly``
(definition order) -- test_b only sees test_a's residue that way.
"""

from __future__ import annotations

import logging

LOGGER = logging.getLogger("hive.cp.runner")


def test_a_the_runner_entrypoint_still_configures_the_logger_and_the_fixture_owns_it(monkeypatch, capsys):
    from hive.cp import runner

    monkeypatch.setattr(runner, "tick", lambda **kwargs: {"tick_at": 0.0, "decisions": 0, "backfill": {}, "loops": {}})
    code = runner.main(["--bus-url", "http://127.0.0.1:9", "--once"])
    assert code == 0
    # the entrypoint's own job is unchanged: it configures the runner logger
    assert LOGGER.propagate is False
    assert LOGGER.handlers and isinstance(LOGGER.handlers[0], logging.StreamHandler)


def test_b_the_runner_logger_carries_no_residue_from_the_previous_test():
    assert LOGGER.propagate is True, "main() turned propagation off and nothing turned it back"
    assert LOGGER.level == logging.NOTSET
    assert LOGGER.handlers == [], list(LOGGER.handlers)
