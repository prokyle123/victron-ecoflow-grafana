#!/usr/bin/env bash
set -u

APP_DIR=/opt/victron-ecoflow-grafana
ENV_FILE=$APP_DIR/.env
ECOFLOW_ENV=/etc/ecoflow/delta3max.env
fail=0

ok(){ printf '\033[32m[OK]\033[0m %s\n' "$*"; }
warn(){ printf '\033[33m[WARN]\033[0m %s\n' "$*"; }
bad(){ printf '\033[31m[FAIL]\033[0m %s\n' "$*"; fail=1; }

echo "Victron + EcoFlow Stack Verification"
echo "====================================="

[[ -d "$APP_DIR" ]] || { bad "Missing $APP_DIR"; exit 1; }
[[ -f "$ENV_FILE" ]] || { bad "Missing $ENV_FILE"; exit 1; }

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

if systemctl is-active --quiet victron-solar-collector.service; then ok "Victron collector service is running"; else bad "Victron collector service is not running"; fi
if systemctl is-active --quiet victron-solar-forecast.service; then ok "Forecast service is running"; else warn "Forecast service is not active"; fi
if [[ -f "$ECOFLOW_ENV" ]]; then
  if systemctl is-active --quiet ecoflow-cloud-collector.service; then ok "EcoFlow cloud collector is running"; else bad "EcoFlow cloud collector is not running"; fi
else
  warn "EcoFlow credential file is missing: $ECOFLOW_ENV"
fi

cd "$APP_DIR" || exit 1
COMPOSE="docker compose"
$COMPOSE version >/dev/null 2>&1 || COMPOSE="docker-compose"
$COMPOSE ps || bad "Unable to read Docker status"

if curl -fsS http://127.0.0.1:8086/health >/dev/null; then
  ok "InfluxDB health endpoint responds"
else
  bad "InfluxDB is not healthy"
fi

GRAFANA_READY=false
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${GRAFANA_PORT:-9000}/api/health" >/dev/null 2>&1; then
    GRAFANA_READY=true
    break
  fi
  sleep 2
done
if [[ "$GRAFANA_READY" == true ]]; then
  ok "Grafana health endpoint responds"
else
  bad "Grafana did not become healthy within 60 seconds"
fi

if curl -fsS http://127.0.0.1:8677/api/health >/dev/null 2>&1; then
  ok "Forecast API responds"
else
  warn "Forecast API is unavailable or still recovering"
fi

active_dashboards=(
  victron-main.json
  victron-health.json
  victron-battery.json
  victron-mppt.json
  victron-analytics.json
  victron-diagnostics.json
  victron-forecast.json
  victron-solar-collection.json
  ecoflow-delta3max.json
  ecoflow-delta-analytics.json
  ecoflow-wave2.json
  ecoflow-wave2-analytics.json
  ecoflow-delta-mission-control.json
  ecoflow-delta-system-now.json
  ecoflow-delta-daily-story.json
  ecoflow-delta-solar-forecast.json
)
for dashboard in "${active_dashboards[@]}"; do
  if [[ -f "$APP_DIR/grafana/dashboards/$dashboard" ]]; then
    ok "$dashboard installed"
  else
    bad "$dashboard is missing"
  fi
done

DASH_COUNT=$(find "$APP_DIR/grafana/dashboards" -maxdepth 1 -name '*.json' | wc -l)
if [[ "$DASH_COUNT" -eq "${#active_dashboards[@]}" ]]; then
  ok "$DASH_COUNT active Grafana dashboards provisioned"
else
  bad "Found $DASH_COUNT dashboard files; expected ${#active_dashboards[@]}"
fi

retired_dashboards=(
  ecoflow-delta-animated-flow.json
  ecoflow-fleet.json
  ecoflow-river3.json
  energy-ecosystem.json
  ecoflow-health.json
  victron-events.json
)
for dashboard in "${retired_dashboards[@]}"; do
  if [[ ! -e "$APP_DIR/grafana/dashboards/$dashboard" ]]; then
    ok "$dashboard retired"
  else
    bad "$dashboard is still provisioned"
  fi
done

if grep -q '"refresh": "5s"' "$APP_DIR/grafana/dashboards/ecoflow-delta-system-now.json" && \
   grep -q '"refresh": "5s"' "$APP_DIR/grafana/dashboards/ecoflow-delta-daily-story.json" && \
   grep -q '"refresh": "5s"' "$APP_DIR/grafana/dashboards/ecoflow-delta-solar-forecast.json"; then
  ok "5-second refresh is configured on retained live dashboards"
else
  bad "One or more retained live dashboards are not set to 5-second refresh"
fi



echo
echo "Combined AC output coverage:"
if python3 - "$APP_DIR/grafana/dashboards" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
problems = []
combined_found = 0
for path in root.glob("*.json"):
    data = json.loads(path.read_text())
    for panel in data.get("panels", []):
        queries = "\n".join(t.get("query", "") for t in panel.get("targets", []))
        if "ac_output_1_power_w" in queries or "ac_output_2_power_w" in queries:
            problems.append(f"{path.name}: panel {panel.get('id')}")
        if "ac_output_power_w" in queries:
            combined_found += 1
if problems or combined_found == 0:
    print("; ".join(problems) if problems else "No combined AC Output queries found")
    raise SystemExit(1)
PY
then
  ok "Active dashboards use combined AC Output; no fake per-outlet AC watts"
else
  bad "One or more dashboards still use fake AC 1 / AC 2 watt fields"
fi

if [[ $fail -eq 0 ]]; then
  echo
  ok "Core stack checks passed"
else
  echo
  bad "One or more checks failed"
fi
exit $fail
