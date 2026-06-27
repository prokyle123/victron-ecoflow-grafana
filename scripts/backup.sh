#!/usr/bin/env bash
set -euo pipefail
APP_DIR=/opt/victron-ecoflow-grafana
DEST="${1:-$HOME/victron-backup-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$DEST"
cd "$APP_DIR"
if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
else
  COMPOSE=(docker-compose)
fi
"${COMPOSE[@]}" exec -T influxdb influx backup /tmp/influx-backup >/dev/null
docker cp victron-influxdb:/tmp/influx-backup "$DEST/influx-backup"
"${COMPOSE[@]}" exec -T influxdb rm -rf /tmp/influx-backup
cp -a /etc/victron-solar-collector.env "$DEST/" 2>/dev/null || true
cp -a /etc/ecoflow/delta3max.env "$DEST/ecoflow.env" 2>/dev/null || true
cp -a "$APP_DIR/.env" "$DEST/docker.env" 2>/dev/null || true
cp -a /var/lib/victron-solar "$DEST/" 2>/dev/null || true
echo "Backup saved to $DEST"
