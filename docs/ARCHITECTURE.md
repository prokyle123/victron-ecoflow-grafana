# Architecture

## Data path

```text
Victron BLE devices
  -> victron-ble
  -> collector/collector.py
  -> InfluxDB measurement: solar_system
  -> Grafana + local Flask dashboard pages

EcoFlow developer API + MQTT
  -> collector/ecoflow_collector.py
  -> normalized EcoFlow measurements + health/event data
  -> InfluxDB
  -> Grafana EcoFlow dashboards

Open-Meteo
  -> collector/forecast.py
  -> Victron + DELTA forecast measurements and event annotations
  -> InfluxDB + forecast API
```

## Services

| Unit | Role |
|---|---|
| `victron-solar-collector.service` | BLE collector and port `8676` dashboard server |
| `victron-solar-forecast.service` | Forecast engine and port `8677` API |
| `ecoflow-cloud-collector.service` | Optional read-only EcoFlow cloud collector |
| Docker `influxdb` | Time-series store, localhost-only port `8086` |
| Docker `grafana` | Dashboard UI, default port `9000` |

## Data ownership

InfluxDB and Grafana data are stored in local Docker volumes. The EcoFlow component communicates with EcoFlow to obtain and receive telemetry only; the project does not expose a control endpoint or send device SET commands.
