#!/usr/bin/env python3
# Apply user dashboard preferences saved in /etc/ecoflow/delta3max-dashboard.env.
# Dependency-free by design so install/update can use it before Grafana starts.

from __future__ import annotations
import json
import os
from pathlib import Path
from typing import Any

DASH_DIR = Path(os.environ.get(
    "DELTA_DASHBOARD_DIR",
    "/opt/victron-ecoflow-grafana/grafana/dashboards",
))

def text(name: str, default: str) -> str:
    value = os.environ.get(name, default)
    return value.strip() if value and value.strip() else default

def num(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default

def flag(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}

PROFILE = text("DELTA_MAIN_PROFILE_LABEL", "Mixed use")
AC_LOAD = text("DELTA_AC_LOAD_LABEL", "AC loads (varies)")
USB_C = text("DELTA_USB_C_LABEL", "USB-C devices")
USB_QC = text("DELTA_USB_QC_LABEL", "USB accessories")
DC_12V = text("DELTA_12V_LABEL", "12V DC devices")
AC_INPUT = text("DELTA_AC_INPUT_LABEL", "Wall outlet")
LOW_SOC = num("DELTA_LOW_BATTERY_PERCENT", 20)
CRIT_SOC = num("DELTA_CRITICAL_BATTERY_PERCENT", 10)
RESERVE_SOC = num("DELTA_BACKUP_RESERVE_PERCENT", 20)
HIGH_LOAD = num("DELTA_HIGH_LOAD_W", 1200)
CRIT_LOAD = num("DELTA_CRITICAL_LOAD_W", 1800)
IDLE_BASELINE = num("DELTA_IDLE_BASELINE_W", 0)
IDLE_VARIANCE = num("DELTA_IDLE_VARIANCE_W", 25)
SOLAR1 = flag("DELTA_SOLAR1_CONNECTED", False)
SOLAR2 = flag("DELTA_SOLAR2_CONNECTED", False)
SOLAR1_RATED = num("DELTA_SOLAR1_RATED_W", 0)
SOLAR2_RATED = num("DELTA_SOLAR2_RATED_W", 0)
REFRESH = text("DELTA_DASH_REFRESH", "5s")
HISTORY = text("DELTA_DEFAULT_HISTORY", "now-30m")
SHOW_INTERNAL = flag("DELTA_SHOW_INTERNAL_LOAD", True)
SHOW_INACTIVE = flag("DELTA_SHOW_INACTIVE_PORTS", True)

BATTERY_STEPS = [
    {"color": "red", "value": None},
    {"color": "orange", "value": CRIT_SOC},
    {"color": "yellow", "value": LOW_SOC},
    {"color": "green", "value": max(LOW_SOC, RESERVE_SOC)},
]
LOAD_STEPS = [
    {"color": "green", "value": None},
    {"color": "yellow", "value": HIGH_LOAD},
    {"color": "red", "value": CRIT_LOAD},
]
INTERNAL_STEPS = [
    {"color": "green", "value": None},
    {"color": "yellow", "value": IDLE_BASELINE + IDLE_VARIANCE},
    {"color": "red", "value": IDLE_BASELINE + (IDLE_VARIANCE * 2)},
]

def all_panels(panels):
    for panel in panels:
        yield panel
        nested = panel.get("panels")
        if isinstance(nested, list):
            yield from all_panels(nested)

def query_text(panel: dict[str, Any]) -> str:
    return "\n".join(
        str(target.get("query", ""))
        for target in panel.get("targets", [])
    )

def set_steps(panel: dict[str, Any], steps) -> None:
    defaults = panel.setdefault("fieldConfig", {}).setdefault("defaults", {})
    defaults["thresholds"] = {"mode": "absolute", "steps": steps}

def update_primary_load_map(panel: dict[str, Any]) -> None:
    mappings = (
        panel.setdefault("fieldConfig", {})
        .setdefault("defaults", {})
        .setdefault("mappings", [])
    )
    for mapping in mappings:
        if mapping.get("type") != "value":
            continue
        options = mapping.get("options", {})
        values = {
            "ac_loads": AC_LOAD.upper(),
            "usb_c": USB_C.upper(),
            "usb_qc": USB_QC.upper(),
            "12v_dc": DC_12V.upper(),
            "other_loads": "OTHER / INTERNAL",
            "none": "NO ACTIVE LOAD",
        }
        for key, label in values.items():
            if key in options and isinstance(options[key], dict):
                options[key]["text"] = label

def update_dashboard(path: Path) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    name = path.name
    is_ecoflow = name.startswith("ecoflow-") or name == "energy-ecosystem.json"
    is_delta = name.startswith("ecoflow-delta")

    # Apply the user's selected refresh to every remaining EcoFlow dashboard.
    # Retired dashboards are physically removed from provisioning; dashboard pages
    # only query InfluxDB while that specific page is open in Grafana.
    if is_ecoflow:
        data["refresh"] = REFRESH
        data.setdefault("time", {})["from"] = HISTORY

    if is_delta:
        for panel in all_panels(data.get("panels", [])):
            title = str(panel.get("title", ""))

            # Human-facing labels.
            changes = {
                "→ AC Loads": f"→ {AC_LOAD}",
                "→ USB-C": f"→ {USB_C}",
                "→ USB-QC": f"→ {USB_QC}",
                "→ 12V / Other": f"→ {DC_12V}",
                "→ 12V DC": f"→ {DC_12V}",
                "⚡ AC Grid →": f"⚡ {AC_INPUT} →",
                "Live AC Input": f"Live {AC_INPUT}",
                "AC Input": AC_INPUT,
            }
            if title in changes:
                panel["title"] = changes[title]

            if title == "☀ Solar 1 →":
                if SOLAR1:
                    suffix = f" · {SOLAR1_RATED:.0f} W rated" if SOLAR1_RATED > 0 else ""
                    panel["title"] = f"☀ Solar 1 →{suffix}"
                else:
                    panel["title"] = "☀ Solar 1 · not connected"

            if title == "☀ Solar 2 →":
                if SOLAR2:
                    suffix = f" · {SOLAR2_RATED:.0f} W rated" if SOLAR2_RATED > 0 else ""
                    panel["title"] = f"☀ Solar 2 →{suffix}"
                else:
                    panel["title"] = "☀ Solar 2 · not connected"

            if title == "Current System Story":
                panel["description"] = (
                    f"Plain-English live explanation tuned for your {PROFILE.lower()} setup."
                )

            if title == "Primary Load":
                update_primary_load_map(panel)

            for target in panel.get("targets", []):
                legend = target.get("legendFormat")
                if legend == "AC Loads":
                    target["legendFormat"] = AC_LOAD
                elif legend == "USB-C":
                    target["legendFormat"] = USB_C
                elif legend == "USB-QC":
                    target["legendFormat"] = USB_QC
                elif legend in {"12V DC", "12V / Other"}:
                    target["legendFormat"] = DC_12V
                elif legend in {"AC Input", "Grid"}:
                    target["legendFormat"] = AC_INPUT

            if panel.get("type") == "bargauge":
                panel.setdefault("options", {})["showUnfilled"] = SHOW_INACTIVE

            if not SHOW_INTERNAL and isinstance(panel.get("targets"), list):
                panel["targets"] = [
                    target for target in panel["targets"]
                    if "unaccounted_output_power_w" not in str(target.get("query", ""))
                    and "Other / Internal" not in str(target.get("legendFormat", ""))
                ]

            query = query_text(panel)
            if '"soc"' in query:
                set_steps(panel, BATTERY_STEPS)
            if '"output_power_w"' in query and panel.get("type") in {"stat", "gauge"}:
                set_steps(panel, LOAD_STEPS)
            if "unaccounted_output_power_w" in query:
                set_steps(panel, INTERNAL_STEPS)

        solar_total = SOLAR1_RATED + SOLAR2_RATED
        if solar_total > 0:
            for panel in all_panels(data.get("panels", [])):
                if panel.get("title") in {"Solar Input", "EcoFlow Solar"}:
                    defaults = panel.setdefault("fieldConfig", {}).setdefault("defaults", {})
                    defaults["max"] = solar_total

        data.setdefault("tags", [])
        profile_tag = f"profile:{PROFILE.lower().replace(' ', '-')}"
        if profile_tag not in data["tags"]:
            data["tags"].append(profile_tag)

    data["version"] = max(int(data.get("version", 0)) + 1, 10900)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")

def main() -> None:
    if not DASH_DIR.is_dir():
        raise SystemExit(f"Dashboard directory not found: {DASH_DIR}")
    files = sorted(DASH_DIR.glob("*.json"))
    for file in files:
        update_dashboard(file)
    print(f"Applied dashboard preferences to {len(files)} dashboards.")
    print(f"Profile: {PROFILE}")
    print(f"AC outlets: {AC_LOAD}")
    print(f"AC input: {AC_INPUT}")

if __name__ == "__main__":
    main()
