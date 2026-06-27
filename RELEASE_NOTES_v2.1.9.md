# SkyGrid Energy v2.1.9 - First Public Release

`v2.1.9` is the first public release of the Victron + EcoFlow Grafana stack.

## Included

- Encrypted Victron Bluetooth Instant Readout collection for a SmartShunt and SmartSolar MPPT.
- Read-only EcoFlow cloud collection using the EcoFlow developer API and MQTT certification flow.
- InfluxDB 2.7 and Grafana containers with automatic dashboard provisioning.
- 16 packaged Grafana dashboards for Victron battery, solar, system health, diagnostics, EcoFlow DELTA 3 Max, WAVE 2, daily story, and solar forecast views.
- A dependency-free local dashboard suite on port `8676` and a forecast API on port `8677`.
- Open-Meteo based solar estimates, performance scoring, daily energy story, and automatic event annotations.
- Installer, updater, verifier, backup script, and dashboard preference wizard.

## Public-release cleanup

- Removed personal Bluetooth addresses, Instant Readout keys, location defaults, and device serial defaults.
- Added a configurable DELTA 3 Max selector to the Grafana dashboards.
- Added installation, configuration, architecture, security, and troubleshooting documentation.
- Added GitHub Pages project site and repository validation workflow.

## Known limits

- The packaged workflow is optimized for one DELTA 3 Max. Set `ECOFLOW_DELTA_SERIAL` if more than one compatible unit is present.
- EcoFlow cloud telemetry availability is product- and account-dependent.
- Some SmartSolar BLE packets do not expose panel-voltage telemetry. A VE.Direct connection can provide deeper controller data.
- This project is monitoring-only; it does not control Victron or EcoFlow devices.
