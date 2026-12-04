# Archive

Retired code, kept for reference. Nothing here is installed or run.

## dsm-updates.py, dsm-updates.service (retired 2026-12-04)

A one-shot package update check: it ran `synopkg checkupdateall` and published
"Software Updates", "Package Updates", "Last Updated" and "Last Checked" sensors
over MQTT. The agent ran it for the `check` command, sent once a day by Node-RED.

Home Assistant's Synology DSM integration now has an update entity for DSM and for
each installed package, and picks up new updates on its own poll, so the checker
was removed along with the `check` command.
