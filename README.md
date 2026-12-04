# dsm-agent
Monitor for Synology DSM systems. Publishes MQTT messages with Home Assistant discovery and takes commands from the shared `upd_control/<host>/command` plane, the same contract as the Pi agents (`pixie-agent`).

## Layout

| Path | Job |
|---|---|
| `dsm-agent.py` | Main agent: MQTT connection, 60 s collection loop, command plane |
| `collectors/dsm_disk_metrics.py` | Volume and USB storage usage |
| `collectors/dsm_service_metrics.py` | `systemctl is-active` for each entry in `services:` |
| `collectors/dsm_sensors.py` | DSM Web API: scrubbing, indexing, Hyper Backup |
| `collectors/dsm_ups.py` | UPS watcher: reads the local NUT server, publishes UPS sensors and events, sends timed shutdown messages, hands power-return to `dsm_power` |
| `controllers/dsm_commands.py` | `check_raspbian` |
| `controllers/dsm_power.py` | PoE port control on D-Link DGS-1210 switches over SNMPv3: `poe_status`, `poe_restore_plan` (dry run), `poe_cycle` (needs `commands.allow_poe_cycle`) |
| `dsm-docker.py` | Per-container network rates (separate service) |
| `chk_raspbian.py` | One-shot Raspberry Pi OS release check, run through the command plane |
| `archive/` | Retired code, kept for reference (see `archive/README.md`) |
| `dsm-units/` | systemd units |

## Install (homestone)

- Install root: `/volume1/IoTdata/dsm-agent`. The units run Package Center's Python 3.14 as root.
- `cp config.example.yaml config.yaml` and fill in every `<set-me>`. `config.yaml` is git-ignored; never commit it.
- Every third-party package goes in the agent's own `pylib/` folder, so a DSM or Python package update can't remove it. Each script puts `pylib/` first on `sys.path` at startup:
  `/volume1/@appstore/python314/bin/python3.14 -m pip install --target /volume1/IoTdata/dsm-agent/pylib -r requirements.txt`
- Copy the units from `dsm-units/` to `/etc/systemd/system/`, then `sudo systemctl daemon-reload && sudo systemctl enable --now dsm-agent dsm-docker`.

## UPS shutdown and power return

With `ups.enabled: true`, the agent polls NUT on 127.0.0.1:3493 every 5 s. During an outage it:

- publishes events on `ups/ups1/event`;
- fires each `ups.shed` step once the UPS has been on battery with `battery.runtime` at or below the step's `runtime_below_seconds` for `ups.shed_hold_seconds` (2 min) straight: it sends `shutdown` to the step's topics and turns off PoE for `power.ports` marked `off_on_shed` (the cameras). Low battery or a forced shutdown fires every step at once;
- saves its state to `ups_state.json` so a restart mid-outage carries on.

The Pis do not take commands from the agent. Each runs its own `ups-runtime-watch` service with the same thresholds (brush, frigate and scrypted at 30 min left, pixie at 8 min), and NUT's low-battery shutdown stays as their backstop.

When mains has held for 2 minutes after an outage in which a step fired, it power-cycles the PoE ports of that step's hosts and switches shed ports back on. It only cuts a host port whose link is down, or one whose step fired at least `power.link_grace_seconds` before mains returned.
