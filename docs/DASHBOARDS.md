# Dashboards and local pages

## Grafana dashboards

The release provisions 16 dashboards automatically.

### Victron

1. Solar Command Center - live power flow, battery, load, solar, routing, and daily energy.
2. Battery Lab - capacity, remaining energy, C-rate, voltage response, and charge/discharge trends.
3. Solar and MPPT - controller state, charging current, routing, voltage comparison, and daily production.
4. Energy Analytics - daily energy, cycling, coverage, lifetime totals, and trends.
5. System Health - Bluetooth freshness, Pi temperature/load/storage, undervoltage, and throttling.
6. Diagnostics - power-balance checks, device age, configuration, and event history.
7. Solar Forecast - expected production, forecast comparison, weather context, and solar score.
8. Solar Collection - solar routing, self-consumption/storage share, cloud cover, and collection history.

### EcoFlow

1. DELTA 3 Max Plus Command Center.
2. DELTA 3 Max Plus Energy Analytics.
3. DELTA 3 Max Plus Mission Control.
4. DELTA System Now.
5. DELTA Daily Story.
6. DELTA Solar Forecast.
7. WAVE 2 Climate Command Center.
8. WAVE 2 Climate Analytics.

The DELTA dashboards include a **DELTA 3 Max** selector. It lists discovered compatible devices. Set `ECOFLOW_DELTA_SERIAL` locally for the forecast service when your account has more than one same-model unit.

## Standalone local pages

| Path | Use |
|---|---|
| `/` | Animated live energy flow |
| `/dashboards` | Local dashboard launcher |
| `/auto` | Adaptive operating-mode summary |
| `/mobile` | Compact phone layout |
| `/battery-only` | Battery reserve and runtime view |
| `/solar-live` | Live solar routing |
| `/night-watch` | Low-glare overnight reserve view |
| `/forecast-view` | Weather-based forecast |
| `/events-view` | Automatic event timeline |
| `/wallboard` | Full-screen operations display |

Read-only endpoints include `/api/live`, `/api/diagnostics`, `/api/history`, `/api/events`, `/health`, and `/metrics`.
