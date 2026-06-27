#!/usr/bin/env bash
set -euo pipefail

APP_DIR=/opt/victron-ecoflow-grafana
COLLECTOR_ENV=/etc/victron-solar-collector.env
ECOFLOW_ENV=/etc/ecoflow/delta3max.env
DASHBOARD_ENV=/etc/ecoflow/delta3max-dashboard.env
SERVICE=/etc/systemd/system/victron-solar-collector.service
SOURCE_DIR="$(cd "$(dirname "$0")" && pwd)"
RUN_USER="${SUDO_USER:-pi}"
RUN_GROUP="$(id -gn "$RUN_USER")"

if [[ $EUID -ne 0 ]]; then
  echo "Run with sudo: sudo ./install.sh"
  exit 1
fi

if [[ "$(getconf LONG_BIT)" != "64" ]]; then
  echo "WARNING: A 64-bit Raspberry Pi OS is strongly recommended for Grafana and InfluxDB."
fi

echo "[1/9] Installing host packages..."
apt-get update
apt-get install -y docker.io python3-venv python3-pip bluetooth bluez curl openssl rsync ca-certificates
if ! docker compose version >/dev/null 2>&1; then
  apt-get install -y docker-compose-plugin 2>/dev/null || apt-get install -y docker-compose
fi
systemctl enable --now docker bluetooth
rfkill unblock bluetooth 2>/dev/null || true
usermod -aG docker,bluetooth "$RUN_USER" 2>/dev/null || true

echo "[2/9] Copying application files..."
mkdir -p "$APP_DIR" /var/lib/victron-solar
rsync -a --delete --exclude '.env' --exclude 'venv' "$SOURCE_DIR/" "$APP_DIR/"
chown -R root:root "$APP_DIR"
chown -R "$RUN_USER:$RUN_GROUP" /var/lib/victron-solar

echo "[3/9] Creating Python environment..."
python3 -m venv "$APP_DIR/venv"
"$APP_DIR/venv/bin/pip" install --upgrade pip wheel
"$APP_DIR/venv/bin/pip" install -r "$APP_DIR/collector/requirements.txt"

echo "[4/9] Creating dashboard credentials..."
if [[ ! -f "$APP_DIR/.env" ]]; then
  GRAFANA_PASSWORD="$(openssl rand -hex 12)"
  INFLUX_PASSWORD="$(openssl rand -hex 16)"
  INFLUX_TOKEN="$(openssl rand -hex 32)"
  sed \
    -e "s/^GRAFANA_PASSWORD=.*/GRAFANA_PASSWORD=$GRAFANA_PASSWORD/" \
    -e "s/^INFLUXDB_PASSWORD=.*/INFLUXDB_PASSWORD=$INFLUX_PASSWORD/" \
    -e "s/^INFLUXDB_TOKEN=.*/INFLUXDB_TOKEN=$INFLUX_TOKEN/" \
    "$APP_DIR/.env.example" > "$APP_DIR/.env"
  chmod 600 "$APP_DIR/.env"
else
  echo "Keeping existing Docker credentials."
fi

# shellcheck disable=SC1091
source "$APP_DIR/.env"

echo "[5/9] Creating collector configuration..."
if [[ ! -f "$COLLECTOR_ENV" ]]; then
  sed \
    -e "s/^INFLUX_TOKEN=.*/INFLUX_TOKEN=$INFLUXDB_TOKEN/" \
    "$APP_DIR/collector.env.example" > "$COLLECTOR_ENV"
  chmod 600 "$COLLECTOR_ENV"
else
  sed -i "s/^INFLUX_TOKEN=.*/INFLUX_TOKEN=$INFLUXDB_TOKEN/" "$COLLECTOR_ENV"
fi


echo "[5b/9] Tuning EcoFlow dashboard experience..."
if [[ -t 0 ]]; then
  "$APP_DIR/scripts/ecoflow-dashboard-wizard.sh"
else
  "$APP_DIR/scripts/ecoflow-dashboard-wizard.sh" --defaults
fi

echo "[6/9] Starting InfluxDB and Grafana..."
cd "$APP_DIR"
if docker compose version >/dev/null 2>&1; then
  docker compose up -d
else
  docker-compose up -d
fi

echo "[7/9] Installing Victron, forecast, and EcoFlow services..."
cat > "$SERVICE" <<EOF
[Unit]
Description=Victron BLE Solar Collector and Power Flow Server
After=bluetooth.service docker.service network-online.target
Wants=bluetooth.service docker.service network-online.target

[Service]
Type=simple
User=$RUN_USER
Group=$RUN_GROUP
WorkingDirectory=$APP_DIR
EnvironmentFile=$COLLECTOR_ENV
ExecStart=$APP_DIR/venv/bin/python $APP_DIR/collector/collector.py
Restart=always
RestartSec=5
Nice=5
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF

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
systemctl enable --now victron-solar-collector.service victron-solar-forecast.service
if [[ -f "$ECOFLOW_ENV" ]]; then
  systemctl enable --now ecoflow-cloud-collector.service
else
  echo "EcoFlow credentials were not found at $ECOFLOW_ENV."
  echo "The EcoFlow service is installed and will start after that file is created."
fi

echo "[8/9] Waiting for services..."
for i in {1..60}; do
  if curl -fsS http://127.0.0.1:8086/health >/dev/null 2>&1 && curl -fsS "http://127.0.0.1:${GRAFANA_PORT}/api/health" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "[9/9] Installation complete."
IP="$(hostname -I | awk '{print $1}')"
echo
echo "Grafana:           http://${IP:-PI-IP}:${GRAFANA_PORT}"
echo "Solar Collection:  http://${IP:-PI-IP}:${GRAFANA_PORT}/d/victron-solar-collection/solar-energy-collection"
echo "DELTA Animated Flow: http://${IP:-PI-IP}:${GRAFANA_PORT}/d/delta3-animated-flow/delta-3-max-plus-animated-energy-flow"
echo "DELTA System Now: http://${IP:-PI-IP}:${GRAFANA_PORT}/d/delta3-system-now/delta-3-max-plus-system-now"
echo "EcoFlow Fleet:     http://${IP:-PI-IP}:${GRAFANA_PORT}/d/ecoflow-fleet/ecoflow-fleet-command-center"
echo "DELTA 3 Max Plus:  http://${IP:-PI-IP}:${GRAFANA_PORT}/d/ecoflow-delta3max/delta-3-max-plus-command-center"
echo "WAVE 2:            http://${IP:-PI-IP}:${GRAFANA_PORT}/d/ecoflow-wave2/wave-2-climate-command-center"
echo "Whole Ecosystem:   http://${IP:-PI-IP}:${GRAFANA_PORT}/d/energy-ecosystem/victron-ecoflow-energy-ecosystem"
echo "Live flow page:    http://${IP:-PI-IP}:8676"
echo "Dashboard suite:   http://${IP:-PI-IP}:8676/dashboards"
echo "Forecast API:      http://${IP:-PI-IP}:8677/api/forecast"
echo "Grafana username:  $GRAFANA_USER"
echo "Grafana password:  $GRAFANA_PASSWORD"
echo
echo "Victron logs:      sudo journalctl -u victron-solar-collector -f"
echo "Forecast logs:     sudo journalctl -u victron-solar-forecast -f"
echo "EcoFlow logs:      sudo journalctl -u ecoflow-cloud-collector -f"
echo "Docker status:     cd $APP_DIR && docker compose ps"
echo
echo "IMPORTANT: Log out and back in once before using Docker without sudo."
echo "Verification: sudo $APP_DIR/scripts/verify.sh"
