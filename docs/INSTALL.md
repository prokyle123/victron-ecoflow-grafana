# Installation

## Before you start

This installer targets a **64-bit Raspberry Pi OS or Debian-based Linux host**. Raspberry Pi 4 or Pi 5 hardware is a practical baseline. The stack runs Grafana and InfluxDB in Docker, plus Python collectors as systemd services.

Have these ready:

- A Victron SmartShunt and/or SmartSolar MPPT using Bluetooth Instant Readout, if you want Victron data.
- Your own Victron Bluetooth MAC addresses and Instant Readout keys.
- An EcoFlow developer access key and secret only if you want optional EcoFlow cloud telemetry.
- Your approximate latitude/longitude and panel orientation only if you want forecast estimates.

Do not place any populated credentials inside the repository folder.

## 1. Get the project onto the Pi

```bash
sudo apt update
sudo apt install -y git

git clone https://github.com/prokyle123/victron-ecoflow-grafana.git
cd victron-ecoflow-grafana
chmod +x install.sh update.sh scripts/*.sh
sudo ./install.sh
```

The installer:

1. Installs Docker, Bluetooth/BlueZ, Python tooling, and dependencies.
2. Copies the app to `/opt/victron-ecoflow-grafana`.
3. Creates `/opt/victron-ecoflow-grafana/.env` with random Grafana and InfluxDB credentials.
4. Creates `/etc/victron-solar-collector.env` from the safe example file.
5. Starts InfluxDB, Grafana, the Victron collector, and the forecast service.
6. Installs the EcoFlow service but starts it only after credentials exist.

## 2. Configure Victron collection

```bash
sudo nano /etc/victron-solar-collector.env
```

Set these values for equipment you own:

```ini
MPPT_MAC=AA:BB:CC:DD:EE:FF
MPPT_KEY=YOUR_MPPT_INSTANT_READOUT_KEY
SHUNT_MAC=11:22:33:44:55:66
SHUNT_KEY=YOUR_SHUNT_INSTANT_READOUT_KEY
BATTERY_CAPACITY_AH=YOUR_BATTERY_AH
BATTERY_NOMINAL_V=12.8
```

Leave `PANEL_RATED_WATTS=0` and `PANEL_INSTALLED=false` until a Victron-connected panel is physically present. This is expected to show zero solar generation; it is not treated as a fault.

Restart and watch the collector:

```bash
sudo systemctl restart victron-solar-collector victron-solar-forecast
sudo journalctl -u victron-solar-collector -f
```

## 3. Optional: configure EcoFlow cloud telemetry

```bash
sudo install -d -m 700 /etc/ecoflow
sudo nano /etc/ecoflow/delta3max.env
```

```ini
ECOFLOW_ACCESS_KEY=YOUR_ACCESS_KEY
ECOFLOW_SECRET_KEY=YOUR_SECRET_KEY
ECOFLOW_API_BASE=https://api.ecoflow.com
```

Then start the optional, read-only service:

```bash
sudo systemctl enable --now ecoflow-cloud-collector
sudo journalctl -u ecoflow-cloud-collector -f
```

The collector discovers devices through the API, obtains MQTT certification, subscribes to telemetry, and writes normalized fields to InfluxDB. It does not publish control commands.

## 4. Optional: configure forecasts

In `/etc/victron-solar-collector.env`, set approximate coordinates and panel orientation:

```ini
LATITUDE=00.0000
LONGITUDE=00.0000
PANEL_RATED_WATTS=200
PANEL_INSTALLED=true
PANEL_TILT_DEG=30
PANEL_AZIMUTH_DEG=0
FORECAST_SYSTEM_EFFICIENCY=0.82
```

`PANEL_AZIMUTH_DEG` uses the Open-Meteo convention: `0=south`, `-90=east`, `90=west`, and `+/-180=north`.

For multiple DELTA 3 Max units, set the exact device serial locally:

```ini
ECOFLOW_DELTA_SERIAL=YOUR_DELTA_SERIAL
```

## 5. Open the dashboards

```bash
hostname -I
```

- Grafana: `http://PI-IP:9000`
- Local flow page: `http://PI-IP:8676/`
- Dashboard suite: `http://PI-IP:8676/dashboards`
- Forecast API: `http://PI-IP:8677/api/forecast`

The Grafana password is printed once at install time and stored in `/opt/victron-ecoflow-grafana/.env`. Keep that file private.

## Verify

```bash
sudo /opt/victron-ecoflow-grafana/scripts/verify.sh
```

## Update later

```bash
cd /opt/victron-ecoflow-grafana
sudo ./update.sh
```

The updater preserves runtime credentials, dashboard settings, and historical InfluxDB data.
