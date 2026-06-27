# Contributing

Thanks for helping improve the project.

## Before opening a pull request

- Do not include populated `.env` files, Bluetooth MAC addresses, Instant Readout keys, EcoFlow credentials, device serials, screenshots with locations, or InfluxDB/Grafana data.
- Keep configuration in the example files and explain any new setting in `docs/CONFIGURATION.md`.
- Run the validation commands below:

```bash
python3 -m py_compile collector/collector.py collector/ecoflow_collector.py collector/forecast.py
python3 - <<'PY'
import json
from pathlib import Path
for file in Path('grafana/dashboards').glob('*.json'):
    json.loads(file.read_text())
print('Dashboard JSON is valid.')
PY
```

## Scope

This project is read-only monitoring. Do not add device-control features without a clear security review and explicit maintainer agreement.
