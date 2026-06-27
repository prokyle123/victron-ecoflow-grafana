#!/usr/bin/env bash
set -euo pipefail

# Use only with your own EcoFlow data. Pass a serial as $1 or export it locally.
SERIAL="${1:-${ECOFLOW_DELTA_SERIAL:-}}"
if [[ -z "$SERIAL" ]]; then
  echo "Usage: $0 <ECOFLOW_DELTA_SERIAL>" >&2
  echo "or export ECOFLOW_DELTA_SERIAL locally before running this script." >&2
  exit 2
fi

TOKEN="$(grep '^INFLUX_TOKEN=' /etc/victron-solar-collector.env | cut -d= -f2-)"
if [[ -z "$TOKEN" ]]; then
  echo "Could not read INFLUX_TOKEN from /etc/victron-solar-collector.env" >&2
  exit 1
fi

echo "DELTA AC output check"
echo "Combined AC Output is the dashboard value. Raw AC list items are diagnostic only."

sudo docker exec victron-influxdb influx query "
from(bucket: \"solar\")
  |> range(start: -5m)
  |> filter(fn: (r) =>
    r._measurement == \"ecoflow_device\" and
    r.serial == \"${SERIAL}\" and
    contains(
      value: r._field,
      set: [
        \"output_power_w\",
        \"ac_output_power_w\",
        \"ac_output_enabled\",
        \"ac2_output_enabled\",
        \"ac_output_raw_1_power_w\",
        \"ac_output_raw_2_power_w\",
        \"ac_output_raw_3_power_w\",
        \"ac_output_raw_4_power_w\",
        \"ac_output_raw_5_power_w\"
      ]
    )
  )
  |> group(columns: [\"_field\"])
  |> last()
  |> sort(columns: [\"_field\"])
" \
  --org victron \
  --token "${TOKEN}"
