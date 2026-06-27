#!/usr/bin/env bash
set -euo pipefail
APP_DIR=/opt/victron-ecoflow-grafana
if [[ $EUID -ne 0 ]]; then echo "Run with sudo: sudo ./uninstall.sh"; exit 1; fi
systemctl disable --now victron-solar-collector.service victron-solar-forecast.service ecoflow-cloud-collector.service 2>/dev/null || true
rm -f /etc/systemd/system/victron-solar-collector.service /etc/systemd/system/victron-solar-forecast.service /etc/systemd/system/ecoflow-cloud-collector.service
systemctl daemon-reload
if [[ -d "$APP_DIR" ]]; then
  cd "$APP_DIR"
  if docker compose version >/dev/null 2>&1; then docker compose down; else docker-compose down; fi
fi
echo "Services stopped and disabled."
echo "Data volumes were kept. To erase them too, run from $APP_DIR: docker compose down -v"
echo "Collector configuration remains at /etc/victron-solar-collector.env"
echo "EcoFlow credentials remain at /etc/ecoflow/delta3max.env"
