# Configuration reference

The public repository contains examples only. The installer places live settings outside the checkout so normal `git pull` or updates cannot overwrite them.

| File | Purpose | Keep private? |
|---|---|---|
| `/opt/victron-ecoflow-grafana/.env` | Docker, Grafana, and InfluxDB credentials | Yes |
| `/etc/victron-solar-collector.env` | Victron BLE, site, battery, and forecast settings | Yes |
| `/etc/ecoflow/delta3max.env` | EcoFlow API credentials | Yes |
| `/etc/ecoflow/delta3max-dashboard.env` | Local dashboard labels and preferences | Usually |

## Victron settings

`MPPT_MAC`, `MPPT_KEY`, `SHUNT_MAC`, and `SHUNT_KEY` are required for Victron collection. `SAMPLE_INTERVAL` controls the BLE poll cadence; `STALE_SECONDS` controls when the dashboard marks data stale.

Set battery capacity and thresholds to your system. Values are used for estimates and dashboard context; they do not reconfigure a Victron device.

## No-panel mode

```ini
PANEL_RATED_WATTS=0
PANEL_INSTALLED=false
```

The collector treats zero solar and an MPPT `off` state as expected behavior.

## Forecast settings

Forecasts use Open-Meteo irradiance and weather values. Estimates are only as accurate as your location, panel rating, angle, orientation, and real system losses.

## EcoFlow preferences

```bash
sudo /opt/victron-ecoflow-grafana/scripts/ecoflow-dashboard-wizard.sh
```

The wizard saves labels, thresholds, solar ratings, refresh cadence, and visibility preferences in `/etc/ecoflow/delta3max-dashboard.env`.

## Timezone and daily totals

The public example uses `Etc/UTC` for dashboard day-boundary calculations so it does not assume a personal location. Set `TZ` in `.env` for containers, then update any Grafana Flux queries that use `timezone.location` to your own IANA timezone when you want daily charts and reports to reset on local time.

