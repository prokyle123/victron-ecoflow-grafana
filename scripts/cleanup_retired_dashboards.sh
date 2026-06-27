#!/usr/bin/env bash
set -u

APP_DIR="${APP_DIR:-/opt/victron-ecoflow-grafana}"
ENV_FILE="$APP_DIR/.env"

if [[ $EUID -ne 0 ]]; then
  echo "Run with sudo."
  exit 1
fi

if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

GRAFANA_PORT="${GRAFANA_PORT:-9000}"
GRAFANA_USER="${GRAFANA_USER:-admin}"
GRAFANA_PASSWORD="${GRAFANA_PASSWORD:-}"

retired_uids=(
  "delta3-animated-flow"
  "ecoflow-fleet"
  "ecoflow-river3"
  "energy-ecosystem"
  "ecoflow-health"
  "victron-event-timeline"
)

echo "Removing retired Grafana dashboards only..."
if [[ -z "$GRAFANA_PASSWORD" ]]; then
  echo "WARN: Grafana password is unavailable; the old saved dashboard instances will not be deleted by this run."
  echo "No telemetry, devices, plugins, services, or historical data were changed."
  exit 0
fi

for uid in "${retired_uids[@]}"; do
  status="$(curl -sS -o /dev/null -w '%{http_code}' \
    --user "$GRAFANA_USER:$GRAFANA_PASSWORD" \
    -X DELETE "http://127.0.0.1:${GRAFANA_PORT}/api/dashboards/uid/${uid}" || true)"
  case "$status" in
    200|404) echo "  Retired dashboard cleaned: $uid" ;;
    *) echo "  WARN: unable to clean $uid (HTTP ${status:-no-response})" ;;
  esac
done

echo "No telemetry, device polling, raw data, plugins, services, or history were removed."
