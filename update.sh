#!/usr/bin/env bash
set -euo pipefail

if [[ $EUID -ne 0 ]]; then
  echo "Run with sudo: sudo ./update.sh"
  exit 1
fi

SOURCE_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR=/opt/victron-ecoflow-grafana
COLLECTOR_ENV=/etc/victron-solar-collector.env
ECOFLOW_ENV=/etc/ecoflow/delta3max.env
DASHBOARD_ENV=/etc/ecoflow/delta3max-dashboard.env
RUN_USER="${SUDO_USER:-pi}"
RUN_GROUP="$(id -gn "$RUN_USER")"

if [[ ! -f "$APP_DIR/.env" ]]; then
  echo "Existing installation not found at $APP_DIR"
  exit 1
fi

rsync -a --delete --exclude '.env' --exclude 'venv' "$SOURCE_DIR/" "$APP_DIR/"

ensure_env() {
  local key="$1" value="$2"
  if ! grep -q "^${key}=" "$COLLECTOR_ENV"; then
    echo "${key}=${value}" >> "$COLLECTOR_ENV"
  fi
}
ensure_env FORECAST_ENABLED true
ensure_env LATITUDE 0
ensure_env LONGITUDE 0
ensure_env PANEL_INSTALLED false
ensure_env PANEL_TILT_DEG 30
ensure_env PANEL_AZIMUTH_DEG 0
ensure_env FORECAST_SYSTEM_EFFICIENCY 0.82
ensure_env FORECAST_REFRESH_MINUTES 30
ensure_env FORECAST_PORT 8677
ensure_env FORECAST_STATE_FILE /var/lib/victron-solar/forecast-state.json

if [[ -t 0 ]]; then
  CURRENT_LAT="$(grep '^LATITUDE=' "$COLLECTOR_ENV" | cut -d= -f2-)"
  CURRENT_LON="$(grep '^LONGITUDE=' "$COLLECTOR_ENV" | cut -d= -f2-)"
  CURRENT_WATTS="$(grep '^PANEL_RATED_WATTS=' "$COLLECTOR_ENV" | cut -d= -f2-)"
  echo
  echo "Solar forecast setup (press Enter to keep the value shown):"
  read -rp "Latitude [$CURRENT_LAT]: " ANSWER
  [[ -n "$ANSWER" ]] && sed -i "s/^LATITUDE=.*/LATITUDE=$ANSWER/" "$COLLECTOR_ENV"
  read -rp "Longitude [$CURRENT_LON]: " ANSWER
  [[ -n "$ANSWER" ]] && sed -i "s/^LONGITUDE=.*/LONGITUDE=$ANSWER/" "$COLLECTOR_ENV"
  read -rp "Total panel rating in watts [$CURRENT_WATTS]: " ANSWER
  [[ -n "$ANSWER" ]] && sed -i "s/^PANEL_RATED_WATTS=.*/PANEL_RATED_WATTS=$ANSWER/" "$COLLECTOR_ENV"
  read -rp "Is the panel physically connected now? [y/N]: " ANSWER
  if [[ "$ANSWER" =~ ^[Yy]$ ]]; then
    sed -i "s/^PANEL_INSTALLED=.*/PANEL_INSTALLED=true/" "$COLLECTOR_ENV"
  fi
fi

# Apply user-tailored dashboard preferences before Grafana is recreated.
if [[ -t 0 ]]; then
  echo
  read -rp "Run DELTA dashboard tuning wizard now? [Y/n]: " TUNE_ANSWER
  if [[ ! "$TUNE_ANSWER" =~ ^[Nn]$ ]]; then
    "$APP_DIR/scripts/ecoflow-dashboard-wizard.sh"
  elif [[ -f "$DASHBOARD_ENV" ]]; then
    set -a
    # shellcheck disable=SC1090
    source "$DASHBOARD_ENV"
    set +a
    python3 "$APP_DIR/scripts/apply_ecoflow_dashboard_preferences.py"
  else
    "$APP_DIR/scripts/ecoflow-dashboard-wizard.sh" --defaults
  fi
else
  if [[ -f "$DASHBOARD_ENV" ]]; then
    set -a
    # shellcheck disable=SC1090
    source "$DASHBOARD_ENV"
    set +a
    python3 "$APP_DIR/scripts/apply_ecoflow_dashboard_preferences.py"
  else
    "$APP_DIR/scripts/ecoflow-dashboard-wizard.sh" --defaults
  fi
fi

"$APP_DIR/venv/bin/pip" install -r "$APP_DIR/collector/requirements.txt"

cd "$APP_DIR"
if docker compose version >/dev/null 2>&1; then
  docker compose pull
  docker compose up -d --force-recreate grafana
else
  docker-compose pull
  docker-compose up -d --force-recreate grafana
fi

cat > /etc/systemd/system/victron-solar-forecast.service <<EOF
[Unit]
Description=Victron Solar Forecast and Performance Engine
After=docker.service network-online.target victron-solar-collector.service
Wants=docker.service network-online.target

[Service]
Type=simple
User=$RUN_USER
Group=$RUN_GROUP
WorkingDirectory=$APP_DIR
EnvironmentFile=$COLLECTOR_ENV
EnvironmentFile=-$DASHBOARD_ENV
ExecStart=$APP_DIR/venv/bin/python $APP_DIR/collector/forecast.py
Restart=always
RestartSec=15
Nice=8
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF

cat > /etc/systemd/system/ecoflow-cloud-collector.service <<EOF
[Unit]
Description=EcoFlow Cloud MQTT Collector for Grafana
After=docker.service network-online.target
Wants=docker.service network-online.target
ConditionPathExists=$ECOFLOW_ENV

[Service]
Type=simple
User=$RUN_USER
Group=$RUN_GROUP
WorkingDirectory=$APP_DIR
EnvironmentFile=$COLLECTOR_ENV
EnvironmentFile=$ECOFLOW_ENV
EnvironmentFile=-$DASHBOARD_ENV
ExecStart=$APP_DIR/venv/bin/python $APP_DIR/collector/ecoflow_collector.py
Restart=always
RestartSec=10
Nice=7
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now victron-solar-forecast.service
systemctl restart victron-solar-collector.service victron-solar-forecast.service

if [[ -f "$ECOFLOW_ENV" ]]; then
  systemctl enable ecoflow-cloud-collector.service
  systemctl restart ecoflow-cloud-collector.service
else
  echo "EcoFlow credential file not found at $ECOFLOW_ENV; skipping EcoFlow startup."
fi

echo "Waiting for Grafana to finish starting..."
GRAFANA_READY=false
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${GRAFANA_PORT:-9000}/api/health" >/dev/null 2>&1; then
    GRAFANA_READY=true
    break
  fi
  sleep 2
done

if [[ "$GRAFANA_READY" == true ]]; then
  "$APP_DIR/scripts/cleanup_retired_dashboards.sh" || true
else
  echo "WARN: Grafana did not become ready within 60 seconds; dashboard cleanup was skipped for this run."
fi

"$APP_DIR/scripts/verify.sh" || true

echo
echo "Updated to version $(cat "$APP_DIR/VERSION")."
IP="$(hostname -I | awk '{print $1}')"
echo "Grafana:          http://${IP:-PI-IP}:9000"
echo "DELTA System Now: http://${IP:-PI-IP}:9000/d/delta3-system-now/delta-3-max-plus-system-now"
echo "DELTA 3 Max:     http://${IP:-PI-IP}:9000/d/delta3-mission-control/delta-3-max-plus-mission-control"
echo "WAVE 2:          http://${IP:-PI-IP}:9000/d/ecoflow-wave2/wave-2-climate-command-center"
echo "Standalone suite: http://${IP:-PI-IP}:8676/dashboards"
echo "Open Grafana and hard-refresh the browser (Ctrl+F5)."
