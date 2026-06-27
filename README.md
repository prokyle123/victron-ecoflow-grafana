# Victron + EcoFlow Grafana

> Self-hosted Raspberry Pi energy monitoring for Victron Bluetooth devices and supported EcoFlow cloud devices, with InfluxDB, Grafana, local dashboards, and solar forecasting.

[Open the project site](https://prokyle123.github.io/victron-ecoflow-grafana/) | [Install guide](docs/INSTALL.md) | [Configuration](docs/CONFIGURATION.md) | [Dashboards](docs/DASHBOARDS.md) | [Release notes](RELEASE_NOTES_v2.1.9.md)

![License](https://img.shields.io/badge/license-MIT-green.svg) ![Platform](https://img.shields.io/badge/platform-Raspberry%20Pi%20%2F%20Debian-red.svg) ![Monitoring](https://img.shields.io/badge/mode-read--only-blue.svg)

## What it does

This project turns a Raspberry Pi into an always-on energy observability node. It reads encrypted **Victron Instant Readout** data from a SmartShunt and SmartSolar MPPT over Bluetooth, optionally adds **read-only EcoFlow cloud telemetry**, writes normalized measurements to InfluxDB, and provisions Grafana dashboards automatically.

It is designed for portable solar boxes, backup-power setups, small off-grid systems, and home energy experiments. It is **monitoring only**: it does not send power-control commands to Victron or EcoFlow equipment.

## Highlights

- Victron SmartShunt + SmartSolar MPPT Bluetooth collection using `victron-ble`.
- Optional EcoFlow developer-API and MQTT telemetry collector for supported devices such as DELTA 3 Max and WAVE 2.
- InfluxDB 2.7 + Grafana containers, provisioned automatically.
- 16 Grafana dashboards covering live power flow, battery behavior, MPPT status, system health, diagnostics, daily energy story, and solar forecasts.
- Standalone browser dashboards on port `8676`: energy flow, auto mode, mobile, battery-only, solar live, night watch, forecast, events, and wallboard.
- Open-Meteo forecast engine with irradiance estimates, expected production, solar-performance scoring, and projected battery context.
- systemd services, update script, verification checks, backup helper, and EcoFlow dashboard tuning wizard.

## Architecture

```text
Victron SmartShunt / SmartSolar -- Bluetooth Instant Readout --> Python collector
EcoFlow devices -- Official API + MQTT (read only) ----------> Python collector
Python collectors -------------------------------------------> InfluxDB 2.7
InfluxDB 2.7 -----------------------------------------------> Grafana dashboards
Victron collector -------------------------------------------> Local dashboard suite :8676
Forecast engine + Open-Meteo -------------------------------> Forecast API :8677
```

## Quick start

Use a 64-bit Raspberry Pi OS or Debian-based host with Bluetooth enabled. Start with a clean clone:

```bash
git clone https://github.com/prokyle123/victron-ecoflow-grafana.git
cd victron-ecoflow-grafana
chmod +x install.sh
sudo ./install.sh
```

The installer creates the Docker services, Python environment, local configuration files, and systemd units. Then add your own device credentials outside the repository:

```bash
sudo nano /etc/victron-solar-collector.env
sudo nano /etc/ecoflow/delta3max.env   # optional EcoFlow integration
sudo systemctl restart victron-solar-collector victron-solar-forecast
sudo systemctl restart ecoflow-cloud-collector  # only after EcoFlow setup
```

See the full [installation guide](docs/INSTALL.md) before connecting a production system.

## Access after installation

| Service | Default address |
|---|---|
| Grafana | `http://PI-IP:9000` |
| Live energy flow | `http://PI-IP:8676/` |
| Dashboard launcher | `http://PI-IP:8676/dashboards` |
| Forecast API | `http://PI-IP:8677/api/forecast` |

## Hardware and service requirements

- 64-bit Raspberry Pi OS / Debian host; Raspberry Pi 4 or 5 is a practical target.
- Bluetooth adapter and access to your own Victron Instant Readout credentials for the Victron path.
- Docker and Docker Compose; the installer installs and enables them.
- Internet access for package installation, the optional EcoFlow cloud collector, and Open-Meteo forecasts.
- EcoFlow developer API credentials only when using the optional EcoFlow path.

## Privacy and security

Your populated configuration and stored energy data stay on your own host. Do not commit `.env` files, Instant Readout keys, API keys, device serials, exact coordinates, or Grafana/InfluxDB volumes. See [SECURITY.md](SECURITY.md).

## Project status

This is the **first public release** of a project developed around a real portable-energy monitoring setup. The public package has been sanitized and made configurable; expect continuing improvements to broader device compatibility, install testing, and documentation.

## Disclaimer

This project is independent and is not affiliated with or endorsed by Victron Energy, EcoFlow, Grafana Labs, InfluxData, or Open-Meteo. It is not a BMS or a safety system. Validate every measurement before using it to make operational or safety decisions.

## License

MIT. See [LICENSE](LICENSE).
