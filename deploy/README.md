# Deployed Hive worker

`hive_worker.py` is the tracked copy of the executable deployed as
`/opt/graeae/hive_worker.py`. The repository does not contain an installation
procedure or all of its deployed Python sidecars (`hive_budget`, `provenance`,
and several `hive` modules). Before installation, identify the host's existing
service and install the worker together with its matching dependencies using the
fleet's established deployment procedure; this checkout alone is not a complete
runtime. No installation or service restart was performed here.

Keep its behavior aligned with `hive/workers/run.py`; document any intentional
divergence and its reason when changing either worker.

# NCZ-OS Hive job monitor (`ncz_hive_monitor.py`)

An ANSI terminal screen that shows what a host's Hive jobs are doing, in a
1970s data-processing look, using almost no CPU. One program per host: it
runs full screen on a Linux text console (servers, `--tty`) and inside a
full-screen terminal window on a Wayland desktop (`--wayland` execs `foot`
running this same program).

- Python 3, standard library only, executable, no curses.
- Library core (state model, page composition, grid diff) plus a thin CLI;
  the two front-ends share the core with nothing duplicated.
- Data: `--bus URL` or `NCZ_HIVE_BUS` or `HIVE_BUS` in `/etc/hive-worker-env`;
  without a bus it falls back to the local process list. `--demo` uses
  built-in sample data; `--once` renders one page to stdout (used by tests).
- Dismiss on input: any key/mouse exits with code 10 (grace period 2 s);
  `--no-dismiss` disables it (kiosk/console use).

Do NOT wire this in here: a separate fleet-ops change starts it (a
fullscreen `foot` window on desktops, a text console on servers, started by
the pool saver-yield service). The rollout worker line that hosts actually
install is maintained on a separate branch: when ported, add this file to
the worker line's module list.

Desktop compositor rule (labwc snippet for the operator's config):

```
[windowRules]
identifier = "app-id=ncz-hive-monitor"
fullscreen = true
decorations = false
alwaysOnTop = true
```
