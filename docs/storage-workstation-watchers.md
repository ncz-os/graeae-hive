# Passive storage and workstation watchers

The fleet cards read `/v1/hosts`. Plugin envelopes are exposed under
`metadata.plugins`; successful storage probes derive the `storage` capability.
No new routes or authorization tiers are introduced. Probes require no sudo,
root account, job claims, or third-party Python packages.

## TrueNAS: ARGONAS and ARGONAS2

Install both files as jasonperlow under `~/hive-watcher/`:
`system_watcher.py` and `storage_probe.py` (source: `hive/watchers/storage_probe.py`).
ARGONAS uses Python 3.11; ARGONAS2 uses Python 3.13. Check the installed Python
path when setting up cron. Supply the site's actual bus URL and, if required,
`HIVE_BUS_TOKEN` through a private environment file. No bus URL is baked in.

Create `~/hive-watcher/env` (mode 600), replacing the URL placeholder:

```sh
export HIVE_URL='http://BUS_HOST:PORT'
export CLAIM_JOBS=0
export HIVE_WATCHER_PLUGINS="$HOME/hive-watcher/storage_probe.py"
export HIVE_WATCHER_PLUGIN_TIMEOUT_S=10
export HEARTBEAT_INTERVAL=15
export PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin
```

Create `~/hive-watcher/run.sh` (mode 700):

```sh
#!/bin/sh
. "$HOME/hive-watcher/env"
exec /usr/bin/flock -n "$HOME/hive-watcher/watcher.lock" \
  /usr/bin/python3 "$HOME/hive-watcher/system_watcher.py"
```

Add to jasonperlow's own crontab (the watcher stays running; flock prevents duplicates):

```cron
* * * * * /home/jasonperlow/hive-watcher/run.sh >> /home/jasonperlow/hive-watcher/watcher.log 2>&1
```

Use the account's actual home path if TrueNAS stores it under `/mnt/datapool`.
Test once with `. ~/hive-watcher/env; python3 ~/hive-watcher/storage_probe.py`.
Missing tools or permissions return `ok:false` with a reason. Grant only the
read access needed for those tools if local policy requires it. Never run the
watcher as root to work around a probe failure.

To roll an update from a network-enabled checkout:

```sh
for host in 192.168.207.101 192.168.207.41; do
  ssh jasonperlow@"$host" 'mkdir -p ~/hive-watcher'
  scp system_watcher.py jasonperlow@"$host":hive-watcher/system_watcher.py.new
  scp hive/watchers/storage_probe.py jasonperlow@"$host":hive-watcher/storage_probe.py.new
  ssh jasonperlow@"$host" 'cd ~/hive-watcher && python3 -m py_compile system_watcher.py.new storage_probe.py.new && cp system_watcher.py system_watcher.py.previous && cp storage_probe.py storage_probe.py.previous && mv storage_probe.py.new storage_probe.py && mv system_watcher.py.new system_watcher.py'
done
```

The backup commands assume an existing installation. For first installation,
move the staged files into place without the backup step. Stop the existing
watcher by its recorded PID with `kill -TERM PID` as jasonperlow; cron restarts
it within a minute. Check that the next `/v1/hosts` response contains a fresh
`plugins.storage` timestamp. Restore the `.previous` files and restart the
watcher to roll back. Log rotation is handled by the host's normal user log policy.

## STUDIO (macOS)

Copy `system_watcher.py`, `hive/watchers/process_probe.py`, and
`config/studio-processes.json` into `/Users/jasonperlow/hive-watcher/`.
The example config groups FREEBUFF, AGY, SEATREVIEW, feeders, Claude, Codex,
OpenCode, heartbeats, and browser-free tools. Adjust regexes and `expected`
flags to the workstation's desired seats. The probe matches argv but emits no
argv, prompts, environment variables or file contents. Claude working directories
are reduced to basenames; lsof and tmux are optional. Process fixtures in the
test suite are representative sanitized ps/tmux records, not a live Studio census.

Copy `docs/launchd/com.ncz.hive-system-watcher.plist` into
`~/Library/LaunchAgents/`. Replace `BUS_HOST:PORT`, the user home and Python
path as needed (launchd does not expand `~` or `$HOME` in plist strings).

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ncz.hive-system-watcher.plist
launchctl kickstart -k gui/$(id -u)/com.ncz.hive-system-watcher
```

For updates, stage, compile and rename the two Python files as above, then
`launchctl kickstart -k` that label. The user launch agent uses KeepAlive.
Darwin metrics use vm_stat/sysctl, df and os.getloadavg.

## Failure and display behavior

`HIVE_WATCHER_PLUGINS` is a comma-separated list of Python file paths. Each file
exports `collect() -> dict`. `storage_probe.py` maps to `plugins.storage` and
`process_probe.py` to `plugins.processes`; other files use their filename stem.
Every heartbeat runs each plugin in a subprocess with a hard timeout (default
10 seconds). A failure keeps the last good data for at most 300 seconds and
sets `ok:false`; the card displays its error and last-good timestamp. Plugin
output is capped at 64 KiB. Without the environment variable the watcher sends
its existing metadata unchanged.

Offline hosts and agents are hidden by default. The Fleet “show offline” toggle
reveals them without deleting records. The summary prunes offline records after
`HIVE_DASH_HIDE_OFFLINE_AFTER_S` seconds (set on the bus; default 21600). Lease-watch
activity markers display IN USE; build orchestrators retain BUILDING and pipeline
processes retain the existing PIPELINE label.

No remote deployment was performed from the offline scratch workspace.
