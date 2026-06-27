#!/usr/bin/env python3
"""Read-only EcoFlow cloud collector for the existing InfluxDB/Grafana stack.

Data path:
    Official EcoFlow developer API + MQTT -> this collector -> existing InfluxDB

The collector subscribes only to quota/status topics. It never publishes controls.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import queue
import random
import re
import signal
import ssl
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import requests
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

VERSION = "2.1.9"

ACCESS_KEY = os.environ["ECOFLOW_ACCESS_KEY"]
SECRET_KEY = os.environ["ECOFLOW_SECRET_KEY"]
API_BASE = os.environ.get("ECOFLOW_API_BASE", "https://api.ecoflow.com").rstrip("/")

INFLUX_URL = os.environ.get("INFLUX_URL", "http://127.0.0.1:8086")
INFLUX_TOKEN = os.environ["INFLUX_TOKEN"]
INFLUX_ORG = os.environ.get("INFLUX_ORG", "victron")
INFLUX_BUCKET = os.environ.get("INFLUX_BUCKET", "solar")

DEVICE_REFRESH_SECONDS = int(os.environ.get("ECOFLOW_DEVICE_REFRESH_SECONDS", "60"))
DELTA_REST_REFRESH_SECONDS = int(os.environ.get("ECOFLOW_DELTA_REST_REFRESH_SECONDS", "60"))
UNSUPPORTED_REST_REFRESH_SECONDS = int(os.environ.get("ECOFLOW_UNSUPPORTED_REST_REFRESH_SECONDS", "300"))
HEALTH_SECONDS = int(os.environ.get("ECOFLOW_HEALTH_SECONDS", "10"))
STALE_SECONDS = int(os.environ.get("ECOFLOW_STALE_SECONDS", "45"))
STATE_FILE = Path(
    os.environ.get(
        "ECOFLOW_STATE_FILE",
        "/var/lib/victron-solar/ecoflow-energy-state.json",
    )
)
MISSION_STATE_FILE = Path(
    os.environ.get(
        "ECOFLOW_MISSION_STATE_FILE",
        "/var/lib/victron-solar/ecoflow-delta-mission-state.json",
    )
)
DAILY_STORY_STATE_FILE = Path(
    os.environ.get(
        "ECOFLOW_DAILY_STORY_STATE_FILE",
        "/var/lib/victron-solar/ecoflow-delta-daily-story-state.json",
    )
)
DELTA_MAX_OUTPUT_W = float(os.environ.get("ECOFLOW_DELTA_MAX_OUTPUT_W", "3000"))
DELTA_MAX_INPUT_W = float(os.environ.get("ECOFLOW_DELTA_MAX_INPUT_W", "3000"))

# Optional dashboard tuning values. They only tailor labels/read-only analytics.
DELTA_AC_LOAD_LABEL = os.environ.get("DELTA_AC_LOAD_LABEL", "AC loads (varies)")
DELTA_USB_C_LABEL = os.environ.get("DELTA_USB_C_LABEL", "USB-C devices")
DELTA_USB_QC_LABEL = os.environ.get("DELTA_USB_QC_LABEL", "USB accessories")
DELTA_12V_LABEL = os.environ.get("DELTA_12V_LABEL", "12V DC devices")
DELTA_AC_INPUT_LABEL = os.environ.get("DELTA_AC_INPUT_LABEL", "Wall outlet")


def _pref_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


DELTA_LOW_BATTERY_PERCENT = _pref_float("DELTA_LOW_BATTERY_PERCENT", 20.0)
DELTA_CRITICAL_BATTERY_PERCENT = _pref_float(
    "DELTA_CRITICAL_BATTERY_PERCENT", 10.0
)
DELTA_BACKUP_RESERVE_PERCENT = _pref_float(
    "DELTA_BACKUP_RESERVE_PERCENT", 20.0
)
DELTA_HIGH_LOAD_W = _pref_float("DELTA_HIGH_LOAD_W", 1200.0)
DELTA_CRITICAL_LOAD_W = _pref_float("DELTA_CRITICAL_LOAD_W", 1800.0)
DELTA_IDLE_BASELINE_W = _pref_float("DELTA_IDLE_BASELINE_W", 0.0)
DELTA_IDLE_VARIANCE_W = _pref_float("DELTA_IDLE_VARIANCE_W", 25.0)
LOG_LEVEL = os.environ.get("ECOFLOW_LOG_LEVEL", os.environ.get("LOG_LEVEL", "INFO")).upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s ecoflow: %(message)s",
)
LOG = logging.getLogger("ecoflow")
STOP = threading.Event()


def safe_float(value: Any, default: float | None = None) -> float | None:
    try:
        if value is None or isinstance(value, bool):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int | None = None) -> int | None:
    try:
        if value is None or isinstance(value, bool):
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def positive(value: Any) -> float:
    return max(0.0, safe_float(value, 0.0) or 0.0)


def output_power(value: Any) -> float:
    """EcoFlow port output fields can be negative; display them as positive watts."""
    return abs(safe_float(value, 0.0) or 0.0)


def clean_field(name: str) -> str:
    value = re.sub(r"[^A-Za-z0-9_]+", "_", name).strip("_") or "value"
    if value[0].isdigit():
        value = "f_" + value
    return value[:180]


def flatten_scalars(value: Any, prefix: str = "", output: dict[str, Any] | None = None) -> dict[str, Any]:
    """Flatten JSON for the raw telemetry explorer while keeping only scalar fields."""
    if output is None:
        output = {}
    if isinstance(value, dict):
        for key, item in value.items():
            child = f"{prefix}_{key}" if prefix else str(key)
            flatten_scalars(item, child, output)
    elif isinstance(value, list):
        for index, item in enumerate(value[:32]):
            flatten_scalars(item, f"{prefix}_{index}", output)
    elif isinstance(value, (bool, int, float, str)) and value is not None:
        # Raw telemetry is diagnostic data. Store every raw scalar as text so
        # EcoFlow changing 1 to 1.0 (or 0 to false) cannot create an InfluxDB
        # field-type conflict that would interrupt normalized telemetry.
        if isinstance(value, bool):
            output[clean_field(prefix)] = "true" if value else "false"
        else:
            output[clean_field(prefix)] = str(value)
    return output


def deep_merge(base: dict[str, Any], update: dict[str, Any]) -> dict[str, Any]:
    for key, value in update.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            deep_merge(base[key], value)
        else:
            base[key] = value
    return base


def signed_headers(params: dict[str, Any] | None = None) -> dict[str, str]:
    params = params or {}
    nonce = str(random.randint(100000, 999999))
    timestamp = str(int(time.time() * 1000))
    parts = [f"{key}={params[key]}" for key in sorted(params)]
    parts.extend(
        [
            f"accessKey={ACCESS_KEY}",
            f"nonce={nonce}",
            f"timestamp={timestamp}",
        ]
    )
    signature = hmac.new(
        SECRET_KEY.encode("utf-8"),
        "&".join(parts).encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return {
        "accessKey": ACCESS_KEY,
        "nonce": nonce,
        "timestamp": timestamp,
        "sign": signature,
    }


def api_get(endpoint: str, params: dict[str, Any] | None = None) -> tuple[str, str, Any]:
    params = params or {}
    response = requests.get(
        API_BASE + endpoint,
        params=params,
        headers=signed_headers(params),
        timeout=30,
    )
    response.raise_for_status()
    body = response.json()
    return str(body.get("code", "")), str(body.get("message", "")), body.get("data")


def classify_device(serial: str, product_name: str, device_name: str) -> str:
    text = f"{serial} {product_name} {device_name}".lower()
    if serial.startswith("D3M1") or "delta 3 max" in text:
        return "delta3maxplus"
    if serial.startswith("KT21") or "wave 2" in text or "wave2" in text:
        return "wave2"
    if serial.startswith("R65") or "river 3" in text:
        return "river3"
    return "ecoflow"


class EnergyIntegrator:
    """Integrate live watts into approximate local-day watt-hours."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.state: dict[str, Any] = {}
        self.last_save = 0.0
        try:
            self.state = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            self.state = {}

    def save(self, force: bool = False) -> None:
        if not force and time.time() - self.last_save < 60:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        temporary.replace(self.path)
        self.last_save = time.time()

    def update(self, serial: str, powers: dict[str, float], timestamp: float) -> dict[str, float]:
        local_date = datetime.now().astimezone().date().isoformat()
        entry = self.state.setdefault(serial, {})
        if entry.get("date") != local_date:
            entry.clear()
            entry.update({"date": local_date, "last_ts": timestamp, "last_powers": {}})
            for key in powers:
                entry[f"{key}_energy_today_wh"] = 0.0

        last_ts = safe_float(entry.get("last_ts"), timestamp) or timestamp
        elapsed = max(0.0, min(300.0, timestamp - last_ts))
        previous = entry.get("last_powers", {})
        for key, current in powers.items():
            prior = safe_float(previous.get(key), current) or current
            field = f"{key}_energy_today_wh"
            accumulated = safe_float(entry.get(field), 0.0) or 0.0
            entry[field] = accumulated + max(0.0, (prior + current) / 2.0) * elapsed / 3600.0
        entry["last_ts"] = timestamp
        entry["last_powers"] = powers
        self.save()
        return {
            key: float(value)
            for key, value in entry.items()
            if key.endswith("_energy_today_wh")
        }


class DeltaMissionTracker:
    """Persist DELTA Mission Control state, daily records, rates, and events."""

    SOC_THRESHOLDS = (80, 50, 20, 10)
    LOAD_THRESHOLDS = (1500, 2500)

    def __init__(self, path: Path) -> None:
        self.path = path
        self.state: dict[str, Any] = {}
        self.last_save = 0.0
        try:
            self.state = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            self.state = {}

    def save(self, force: bool = False) -> None:
        if not force and time.time() - self.last_save < 30:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        temporary.replace(self.path)
        self.last_save = time.time()

    @staticmethod
    def _event(
        code: str,
        level: str,
        category: str,
        message: str,
        value: float | None = None,
        previous_value: float | None = None,
    ) -> dict[str, Any]:
        return {
            "code": code,
            "level": level,
            "category": category,
            "message": message,
            "value": value,
            "previous_value": previous_value,
        }

    def update(
        self,
        serial: str,
        timestamp: float,
        *,
        soc: float | None,
        input_w: float,
        output_w: float,
        solar_w: float,
        ac_input_w: float,
        battery_power_w: float,
        operating_mode: str,
        charge_state: str,
        runtime_min: float | None,
        charge_time_min: float | None,
        flags: dict[str, bool],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        date = datetime.fromtimestamp(timestamp).astimezone().date().isoformat()
        prior = self.state.get(serial)
        events: list[dict[str, Any]] = []

        if not isinstance(prior, dict) or prior.get("date") != date:
            prior = {
                "date": date,
                "start_soc": soc,
                "lowest_soc": soc,
                "highest_soc": soc,
                "peak_input_w": input_w,
                "peak_output_w": output_w,
                "peak_solar_w": solar_w,
                "last_soc": soc,
                "soc_change_soc": soc,
                "soc_change_ts": timestamp,
                "soc_rate_ema": 0.0,
                "last_mode": operating_mode,
                "mode_started_ts": timestamp,
                "last_charge_state": charge_state,
                "state_started_ts": timestamp,
                "last_output_w": output_w,
                "last_input_w": input_w,
                "last_solar_active": solar_w > 10,
                "last_ac_active": ac_input_w > 10,
                "last_flags": flags,
                "session_type": charge_state,
                "session_started_ts": timestamp,
                "session_energy_wh": 0.0,
                "last_ts": timestamp,
            }
            self.state[serial] = prior
        else:
            last_mode = str(prior.get("last_mode", operating_mode))
            if last_mode != operating_mode:
                events.append(self._event(
                    "mode_changed", "info", "mode",
                    f"Operating mode changed from {last_mode.replace('_', ' ')} to {operating_mode.replace('_', ' ')}.",
                ))
                prior["last_mode"] = operating_mode
                prior["mode_started_ts"] = timestamp

            last_state = str(prior.get("last_charge_state", charge_state))
            if last_state != charge_state:
                events.append(self._event(
                    "charge_state_changed", "info", "battery",
                    f"Battery state changed from {last_state} to {charge_state}.",
                ))
                prior["last_charge_state"] = charge_state
                prior["state_started_ts"] = timestamp
                prior["session_type"] = charge_state
                prior["session_started_ts"] = timestamp
                prior["session_energy_wh"] = 0.0

            last_soc = safe_float(prior.get("last_soc"))
            if soc is not None and last_soc is not None and soc != last_soc:
                for threshold in self.SOC_THRESHOLDS:
                    if last_soc > threshold >= soc:
                        level = "critical" if threshold <= 10 else "warning" if threshold <= 20 else "info"
                        events.append(self._event(
                            f"soc_below_{threshold}", level, "battery",
                            f"Battery crossed below {threshold}%.", soc, last_soc,
                        ))
                    elif last_soc < threshold <= soc:
                        events.append(self._event(
                            f"soc_above_{threshold}", "info", "battery",
                            f"Battery crossed above {threshold}%.", soc, last_soc,
                        ))

                change_soc = safe_float(prior.get("soc_change_soc"), last_soc)
                change_ts = safe_float(prior.get("soc_change_ts"), timestamp) or timestamp
                elapsed = timestamp - change_ts
                if change_soc is not None and elapsed >= 60:
                    raw_rate = (soc - change_soc) / (elapsed / 3600.0)
                    previous_rate = safe_float(prior.get("soc_rate_ema"), raw_rate) or raw_rate
                    prior["soc_rate_ema"] = previous_rate * 0.65 + raw_rate * 0.35
                    prior["soc_change_soc"] = soc
                    prior["soc_change_ts"] = timestamp
                prior["last_soc"] = soc

            last_output = safe_float(prior.get("last_output_w"), output_w) or output_w
            for threshold in self.LOAD_THRESHOLDS:
                if last_output < threshold <= output_w:
                    level = "critical" if threshold >= 2500 else "warning"
                    events.append(self._event(
                        f"load_above_{threshold}", level, "load",
                        f"Output load crossed above {threshold:,} W.", output_w, last_output,
                    ))
                elif last_output >= threshold > output_w:
                    events.append(self._event(
                        f"load_below_{threshold}", "info", "load",
                        f"Output load dropped below {threshold:,} W.", output_w, last_output,
                    ))
            if abs(output_w - last_output) >= 500:
                direction = "increased" if output_w > last_output else "decreased"
                events.append(self._event(
                    "large_load_change", "info", "load",
                    f"Output {direction} by {abs(output_w-last_output):.0f} W to {output_w:.0f} W.",
                    output_w, last_output,
                ))

            solar_active = solar_w > 10
            if bool(prior.get("last_solar_active")) != solar_active:
                events.append(self._event(
                    "solar_started" if solar_active else "solar_stopped",
                    "info", "source",
                    f"Solar input {'started' if solar_active else 'stopped'} at {solar_w:.0f} W.",
                    solar_w,
                ))
            prior["last_solar_active"] = solar_active

            ac_active = ac_input_w > 10
            if bool(prior.get("last_ac_active")) != ac_active:
                events.append(self._event(
                    "ac_input_started" if ac_active else "ac_input_stopped",
                    "info", "source",
                    f"AC input {'started' if ac_active else 'stopped'} at {ac_input_w:.0f} W.",
                    ac_input_w,
                ))
            prior["last_ac_active"] = ac_active

            previous_flags = prior.get("last_flags", {})
            for key, enabled in flags.items():
                if key in previous_flags and bool(previous_flags[key]) != bool(enabled):
                    label = key.replace("_", " ").title()
                    events.append(self._event(
                        f"{key}_{'on' if enabled else 'off'}", "info", "output",
                        f"{label} turned {'on' if enabled else 'off'}.",
                        1.0 if enabled else 0.0,
                        0.0 if enabled else 1.0,
                    ))
            prior["last_flags"] = flags

            previous_ts = safe_float(prior.get("last_ts"), timestamp) or timestamp
            dt = max(0.0, min(300.0, timestamp - previous_ts))
            if prior.get("session_type") == charge_state and charge_state in ("charging", "discharging"):
                prior["session_energy_wh"] = (
                    safe_float(prior.get("session_energy_wh"), 0.0) or 0.0
                ) + abs(battery_power_w) * dt / 3600.0
            prior["last_ts"] = timestamp
            prior["last_output_w"] = output_w
            prior["last_input_w"] = input_w

        if soc is not None:
            low = safe_float(prior.get("lowest_soc"), soc)
            high = safe_float(prior.get("highest_soc"), soc)
            prior["lowest_soc"] = min(soc, low if low is not None else soc)
            prior["highest_soc"] = max(soc, high if high is not None else soc)
        prior["peak_input_w"] = max(input_w, safe_float(prior.get("peak_input_w"), 0.0) or 0.0)
        prior["peak_output_w"] = max(output_w, safe_float(prior.get("peak_output_w"), 0.0) or 0.0)
        prior["peak_solar_w"] = max(solar_w, safe_float(prior.get("peak_solar_w"), 0.0) or 0.0)

        mode_duration = max(0.0, timestamp - (safe_float(prior.get("mode_started_ts"), timestamp) or timestamp))
        state_duration = max(0.0, timestamp - (safe_float(prior.get("state_started_ts"), timestamp) or timestamp))
        session_duration = max(0.0, timestamp - (safe_float(prior.get("session_started_ts"), timestamp) or timestamp))
        soc_rate = safe_float(prior.get("soc_rate_ema"), 0.0) or 0.0

        projected_empty = "—"
        if runtime_min is not None and charge_state == "discharging" and runtime_min > 0:
            projected_empty = datetime.fromtimestamp(timestamp + runtime_min * 60).astimezone().strftime("%I:%M %p").lstrip("0")
        projected_full = "—"
        if charge_time_min is not None and charge_state == "charging" and charge_time_min > 0:
            projected_full = datetime.fromtimestamp(timestamp + charge_time_min * 60).astimezone().strftime("%I:%M %p").lstrip("0")

        if charge_state == "charging":
            summary = f"Charging at {input_w:.0f} W with {soc:.0f}% battery." if soc is not None else f"Charging at {input_w:.0f} W."
            if projected_full != "—":
                summary += f" Estimated full around {projected_full}."
        elif charge_state == "discharging":
            summary = f"Discharging at {output_w:.0f} W with {soc:.0f}% battery." if soc is not None else f"Discharging at {output_w:.0f} W."
            if runtime_min is not None:
                summary += f" About {runtime_min/60.0:.1f} hours remaining."
        else:
            summary = f"Standing by with {soc:.0f}% battery." if soc is not None else "Standing by."
        if solar_w > 10:
            summary += f" Solar is providing {solar_w:.0f} W."
        elif ac_input_w > 10:
            summary += f" AC input is providing {ac_input_w:.0f} W."

        derived = {
            "soc_rate_percent_per_hour": soc_rate,
            "daily_start_soc": safe_float(prior.get("start_soc")),
            "daily_lowest_soc": safe_float(prior.get("lowest_soc")),
            "daily_highest_soc": safe_float(prior.get("highest_soc")),
            "peak_input_today_w": safe_float(prior.get("peak_input_w"), 0.0),
            "peak_output_today_w": safe_float(prior.get("peak_output_w"), 0.0),
            "peak_solar_today_w": safe_float(prior.get("peak_solar_w"), 0.0),
            "mode_duration_min": mode_duration / 60.0,
            "state_duration_min": state_duration / 60.0,
            "session_duration_min": session_duration / 60.0,
            "session_energy_wh": safe_float(prior.get("session_energy_wh"), 0.0),
            "projected_empty_time": projected_empty,
            "projected_full_time": projected_full,
            "status_summary": summary,
        }
        self.save()
        return derived, events


class DailyStoryTracker:
    """Create one light-weight, local-day narrative record for the DELTA.

    The dashboard reads these already-processed fields instead of recalculating
    every daily statistic with expensive Grafana Flux queries.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.state: dict[str, Any] = {}
        self.last_save = 0.0
        try:
            self.state = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            self.state = {}

    def save(self, force: bool = False) -> None:
        if not force and time.time() - self.last_save < 30:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        temporary.replace(self.path)
        self.last_save = time.time()

    @staticmethod
    def _phase(input_w: float, output_w: float) -> str:
        if output_w > 10 and input_w <= 10:
            return "battery_only"
        if input_w > 10 and output_w <= 10:
            return "charging"
        if input_w > 10 and output_w > 10:
            return "mixed"
        return "idle"

    @staticmethod
    def _duration_text(minutes: float) -> str:
        minutes = max(0, int(round(minutes)))
        hours, mins = divmod(minutes, 60)
        if hours and mins:
            return f"{hours}h {mins}m"
        if hours:
            return f"{hours}h"
        return f"{mins}m"

    def update(
        self,
        serial: str,
        timestamp: float,
        *,
        soc: float | None,
        input_w: float,
        output_w: float,
        solar_w: float,
        ac_input_w: float,
        ac_output_w: float,
        usb_c_w: float,
        usb_qc_w: float,
        dc_output_w: float,
        unaccounted_w: float,
        energy: dict[str, float],
        events: list[dict[str, Any]],
    ) -> tuple[str, dict[str, Any]]:
        local_date = datetime.fromtimestamp(timestamp).astimezone().date().isoformat()
        entry = self.state.get(serial)

        if not isinstance(entry, dict) or entry.get("date") != local_date:
            entry = {
                "date": local_date,
                "started_ts": timestamp,
                "last_ts": timestamp,
                "start_soc": soc,
                "last_soc": soc,
                "lowest_soc": soc,
                "highest_soc": soc,
                "sample_seconds": 0.0,
                "output_w_seconds": 0.0,
                "input_w_seconds": 0.0,
                "solar_w_seconds": 0.0,
                "battery_only_seconds": 0.0,
                "charging_seconds": 0.0,
                "mixed_seconds": 0.0,
                "idle_seconds": 0.0,
                "solar_active_seconds": 0.0,
                "ac_input_seconds": 0.0,
                "high_load_seconds": 0.0,
                "critical_load_seconds": 0.0,
                "low_soc_seconds": 0.0,
                "critical_soc_seconds": 0.0,
                "unexpected_internal_seconds": 0.0,
                "peak_output_w": output_w,
                "peak_input_w": input_w,
                "peak_solar_w": solar_w,
                "ac_output_wh": 0.0,
                "usb_c_wh": 0.0,
                "usb_qc_wh": 0.0,
                "dc_output_wh": 0.0,
                "internal_output_wh": 0.0,
                "event_count": 0,
                "warning_event_count": 0,
                "critical_event_count": 0,
                "latest_event_message": "No notable changes have been logged yet.",
                "latest_event_level": "info",
            }
            self.state[serial] = entry

        previous_ts = safe_float(entry.get("last_ts"), timestamp) or timestamp
        elapsed = max(0.0, min(300.0, timestamp - previous_ts))
        phase = self._phase(input_w, output_w)

        if elapsed > 0:
            entry["sample_seconds"] = (safe_float(entry.get("sample_seconds"), 0.0) or 0.0) + elapsed
            entry["output_w_seconds"] = (safe_float(entry.get("output_w_seconds"), 0.0) or 0.0) + output_w * elapsed
            entry["input_w_seconds"] = (safe_float(entry.get("input_w_seconds"), 0.0) or 0.0) + input_w * elapsed
            entry["solar_w_seconds"] = (safe_float(entry.get("solar_w_seconds"), 0.0) or 0.0) + solar_w * elapsed
            entry[f"{phase}_seconds"] = (safe_float(entry.get(f"{phase}_seconds"), 0.0) or 0.0) + elapsed

            if solar_w > 10:
                entry["solar_active_seconds"] = (safe_float(entry.get("solar_active_seconds"), 0.0) or 0.0) + elapsed
            if ac_input_w > 10:
                entry["ac_input_seconds"] = (safe_float(entry.get("ac_input_seconds"), 0.0) or 0.0) + elapsed
            if output_w >= DELTA_HIGH_LOAD_W:
                entry["high_load_seconds"] = (safe_float(entry.get("high_load_seconds"), 0.0) or 0.0) + elapsed
            if output_w >= DELTA_CRITICAL_LOAD_W:
                entry["critical_load_seconds"] = (safe_float(entry.get("critical_load_seconds"), 0.0) or 0.0) + elapsed
            if soc is not None and soc <= DELTA_LOW_BATTERY_PERCENT:
                entry["low_soc_seconds"] = (safe_float(entry.get("low_soc_seconds"), 0.0) or 0.0) + elapsed
            if soc is not None and soc <= DELTA_CRITICAL_BATTERY_PERCENT:
                entry["critical_soc_seconds"] = (safe_float(entry.get("critical_soc_seconds"), 0.0) or 0.0) + elapsed
            if unaccounted_w > DELTA_IDLE_BASELINE_W + DELTA_IDLE_VARIANCE_W:
                entry["unexpected_internal_seconds"] = (
                    safe_float(entry.get("unexpected_internal_seconds"), 0.0) or 0.0
                ) + elapsed

            for key, watts in {
                "ac_output_wh": ac_output_w,
                "usb_c_wh": usb_c_w,
                "usb_qc_wh": usb_qc_w,
                "dc_output_wh": dc_output_w,
                "internal_output_wh": unaccounted_w,
            }.items():
                entry[key] = (safe_float(entry.get(key), 0.0) or 0.0) + max(0.0, watts) * elapsed / 3600.0

        entry["last_ts"] = timestamp
        entry["last_soc"] = soc
        if soc is not None:
            low = safe_float(entry.get("lowest_soc"), soc)
            high = safe_float(entry.get("highest_soc"), soc)
            entry["lowest_soc"] = min(soc, low if low is not None else soc)
            entry["highest_soc"] = max(soc, high if high is not None else soc)

        entry["peak_output_w"] = max(output_w, safe_float(entry.get("peak_output_w"), 0.0) or 0.0)
        entry["peak_input_w"] = max(input_w, safe_float(entry.get("peak_input_w"), 0.0) or 0.0)
        entry["peak_solar_w"] = max(solar_w, safe_float(entry.get("peak_solar_w"), 0.0) or 0.0)

        if events:
            entry["event_count"] = (safe_float(entry.get("event_count"), 0.0) or 0.0) + len(events)
            for event in events:
                level = str(event.get("level", "info"))
                if level == "warning":
                    entry["warning_event_count"] = (
                        safe_float(entry.get("warning_event_count"), 0.0) or 0.0
                    ) + 1
                elif level == "critical":
                    entry["critical_event_count"] = (
                        safe_float(entry.get("critical_event_count"), 0.0) or 0.0
                    ) + 1
                entry["latest_event_message"] = str(event.get("message") or "")
                entry["latest_event_level"] = level

        observed_seconds = safe_float(entry.get("sample_seconds"), 0.0) or 0.0
        average_output_w = (
            (safe_float(entry.get("output_w_seconds"), 0.0) or 0.0) / observed_seconds
            if observed_seconds > 0
            else output_w
        )
        average_input_w = (
            (safe_float(entry.get("input_w_seconds"), 0.0) or 0.0) / observed_seconds
            if observed_seconds > 0
            else input_w
        )

        output_energy_wh = safe_float(energy.get("output_energy_today_wh"), 0.0) or 0.0
        input_energy_wh = safe_float(energy.get("input_energy_today_wh"), 0.0) or 0.0
        solar_energy_wh = safe_float(energy.get("solar_energy_today_wh"), 0.0) or 0.0
        ac_input_energy_wh = safe_float(energy.get("ac_input_energy_today_wh"), 0.0) or 0.0

        output_groups = {
            DELTA_AC_LOAD_LABEL: safe_float(entry.get("ac_output_wh"), 0.0) or 0.0,
            DELTA_USB_C_LABEL: safe_float(entry.get("usb_c_wh"), 0.0) or 0.0,
            DELTA_USB_QC_LABEL: safe_float(entry.get("usb_qc_wh"), 0.0) or 0.0,
            DELTA_12V_LABEL: safe_float(entry.get("dc_output_wh"), 0.0) or 0.0,
            "Other / internal": safe_float(entry.get("internal_output_wh"), 0.0) or 0.0,
        }
        dominant_output_label = max(output_groups, key=output_groups.get)
        if output_groups[dominant_output_label] <= 1:
            dominant_output_label = "No meaningful load category yet"

        battery_only_min = (safe_float(entry.get("battery_only_seconds"), 0.0) or 0.0) / 60.0
        charging_min = (safe_float(entry.get("charging_seconds"), 0.0) or 0.0) / 60.0
        mixed_min = (safe_float(entry.get("mixed_seconds"), 0.0) or 0.0) / 60.0
        idle_min = (safe_float(entry.get("idle_seconds"), 0.0) or 0.0) / 60.0

        critical = (
            (safe_float(entry.get("critical_soc_seconds"), 0.0) or 0.0) > 0
            or (safe_float(entry.get("critical_load_seconds"), 0.0) or 0.0) > 0
            or (safe_float(entry.get("critical_event_count"), 0.0) or 0.0) > 0
        )
        attention = (
            (safe_float(entry.get("low_soc_seconds"), 0.0) or 0.0) > 0
            or (safe_float(entry.get("high_load_seconds"), 0.0) or 0.0) > 300
            or (safe_float(entry.get("unexpected_internal_seconds"), 0.0) or 0.0) > 300
            or (safe_float(entry.get("warning_event_count"), 0.0) or 0.0) > 0
        )

        if critical:
            day_rating = "critical"
            day_rating_code = 2
        elif attention:
            day_rating = "attention"
            day_rating_code = 1
        else:
            day_rating = "normal"
            day_rating_code = 0

        start_soc = safe_float(entry.get("start_soc"))
        soc_text = "Battery state is still being established."
        if start_soc is not None and soc is not None:
            soc_text = f"Battery moved from {start_soc:.0f}% to {soc:.0f}%."

        source_parts: list[str] = []
        if solar_energy_wh >= 1:
            source_parts.append(f"solar supplied {solar_energy_wh / 1000.0:.2f} kWh")
        if ac_input_energy_wh >= 1:
            source_parts.append(
                f"{DELTA_AC_INPUT_LABEL.lower()} supplied {ac_input_energy_wh / 1000.0:.2f} kWh"
            )
        source_text = (
            "No solar or AC charging was active."
            if not source_parts
            else " and ".join(source_parts).capitalize() + "."
        )

        daily_story = (
            f"Today so far, the DELTA delivered {output_energy_wh / 1000.0:.2f} kWh. "
            f"It spent {self._duration_text(battery_only_min)} on battery-only power, "
            f"{self._duration_text(charging_min)} charging, and "
            f"{self._duration_text(idle_min)} idle. "
            f"Average load is {average_output_w:.0f} W with a {safe_float(entry.get('peak_output_w'), 0.0) or 0.0:.0f} W peak. "
            f"{soc_text} {source_text} "
            f"Most measured output energy went through {dominant_output_label}."
        )

        if critical:
            attention_story = (
                "Critical attention: the day included a critical battery or load condition. "
                f"Latest event: {entry.get('latest_event_message', 'review event timeline')}."
            )
        elif attention:
            attention_story = (
                "Attention: the day included a reserve, high-load, or unusual-draw condition. "
                f"Latest event: {entry.get('latest_event_message', 'review event timeline')}."
            )
        else:
            attention_story = (
                "Normal day so far: no low-battery, critical-load, or unusual-draw condition is currently recorded."
            )

        self.save()
        return local_date, {
            "day_rating": day_rating,
            "day_rating_code": day_rating_code,
            "daily_story": daily_story,
            "attention_story": attention_story,
            "latest_event_message": str(entry.get("latest_event_message") or "No notable changes have been logged yet."),
            "latest_event_level": str(entry.get("latest_event_level") or "info"),
            "dominant_output_label": dominant_output_label,
            "start_soc": start_soc,
            "current_soc": soc,
            "lowest_soc": safe_float(entry.get("lowest_soc")),
            "highest_soc": safe_float(entry.get("highest_soc")),
            "soc_change_percent": (
                (soc - start_soc) if soc is not None and start_soc is not None else None
            ),
            "energy_delivered_today_wh": output_energy_wh,
            "energy_received_today_wh": input_energy_wh,
            "solar_energy_today_wh": solar_energy_wh,
            "ac_input_energy_today_wh": ac_input_energy_wh,
            "net_energy_today_wh": input_energy_wh - output_energy_wh,
            "average_output_w": average_output_w,
            "average_input_w": average_input_w,
            "peak_output_w": safe_float(entry.get("peak_output_w"), 0.0),
            "peak_input_w": safe_float(entry.get("peak_input_w"), 0.0),
            "peak_solar_w": safe_float(entry.get("peak_solar_w"), 0.0),
            "battery_only_minutes": battery_only_min,
            "charging_minutes": charging_min,
            "mixed_minutes": mixed_min,
            "idle_minutes": idle_min,
            "solar_active_minutes": (safe_float(entry.get("solar_active_seconds"), 0.0) or 0.0) / 60.0,
            "ac_input_minutes": (safe_float(entry.get("ac_input_seconds"), 0.0) or 0.0) / 60.0,
            "high_load_minutes": (safe_float(entry.get("high_load_seconds"), 0.0) or 0.0) / 60.0,
            "critical_load_minutes": (safe_float(entry.get("critical_load_seconds"), 0.0) or 0.0) / 60.0,
            "low_battery_minutes": (safe_float(entry.get("low_soc_seconds"), 0.0) or 0.0) / 60.0,
            "critical_battery_minutes": (safe_float(entry.get("critical_soc_seconds"), 0.0) or 0.0) / 60.0,
            "unusual_internal_draw_minutes": (safe_float(entry.get("unexpected_internal_seconds"), 0.0) or 0.0) / 60.0,
            "ac_output_energy_today_wh": output_groups[DELTA_AC_LOAD_LABEL],
            "usb_c_energy_today_wh": output_groups[DELTA_USB_C_LABEL],
            "usb_qc_energy_today_wh": output_groups[DELTA_USB_QC_LABEL],
            "dc_output_energy_today_wh": output_groups[DELTA_12V_LABEL],
            "internal_output_energy_today_wh": output_groups["Other / internal"],
            "event_count": int(safe_float(entry.get("event_count"), 0.0) or 0.0),
            "warning_event_count": int(safe_float(entry.get("warning_event_count"), 0.0) or 0.0),
            "critical_event_count": int(safe_float(entry.get("critical_event_count"), 0.0) or 0.0),
        }


class EcoFlowCollector:
    def __init__(self) -> None:
        self.influx = InfluxDBClient(
            url=INFLUX_URL,
            token=INFLUX_TOKEN,
            org=INFLUX_ORG,
            timeout=20_000,
        )
        self.writer = self.influx.write_api(write_options=SYNCHRONOUS)
        self.energy = EnergyIntegrator(STATE_FILE)
        self.delta_mission = DeltaMissionTracker(MISSION_STATE_FILE)
        self.delta_daily_story = DailyStoryTracker(DAILY_STORY_STATE_FILE)
        self.devices: dict[str, dict[str, Any]] = {}
        self.latest: dict[str, dict[str, Any]] = {}
        self.last_message: dict[str, float] = {}
        self.message_count: dict[str, int] = {}
        self.api_ok = False
        self.last_api_success = 0.0
        self.mqtt_connected = False
        self.mqtt_client: mqtt.Client | None = None
        self.event_queue: queue.Queue[tuple[str, str, dict[str, Any], float]] = queue.Queue(maxsize=5000)
        self.last_error = ""
        self.last_device_refresh = 0.0
        self.last_delta_rest = 0.0
        self.last_unsupported_rest = 0.0
        self.last_health = 0.0
        self.last_mqtt_attempt = 0.0

    def metadata(self, serial: str) -> dict[str, Any]:
        item = self.devices.get(serial, {})
        return {
            "serial": serial,
            "device_name": item.get("deviceName", serial),
            "product_name": item.get("productName", item.get("deviceName", "EcoFlow")),
            "device_type": item.get("device_type", "ecoflow"),
        }

    def write(
        self,
        measurement: str,
        tags: dict[str, Any],
        fields: dict[str, Any],
        timestamp: float | None = None,
    ) -> None:
        usable: dict[str, Any] = {}
        for key, value in fields.items():
            if value is not None and isinstance(value, (bool, int, float, str)):
                usable[clean_field(key)] = value
        if not usable:
            return
        point = Point(measurement)
        for key, value in tags.items():
            if value is not None:
                point = point.tag(str(key), str(value))
        for key, value in usable.items():
            point = point.field(key, value)
        nanoseconds = int((timestamp or time.time()) * 1_000_000_000)
        point = point.time(nanoseconds, WritePrecision.NS)
        self.writer.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

    def refresh_devices(self) -> None:
        code, message, data = api_get("/iot-open/sign/device/list")
        if code != "0" or not isinstance(data, list):
            raise RuntimeError(f"device list failed: {code} {message}")
        for item in data:
            serial = str(item.get("sn", "")).strip()
            if not serial:
                continue
            name = str(item.get("deviceName") or item.get("productName") or serial)
            product = str(item.get("productName") or name)
            saved = {
                "sn": serial,
                "deviceName": name,
                "productName": product,
                "online": safe_int(item.get("online"), 0) or 0,
                "device_type": classify_device(serial, product, name),
            }
            self.devices[serial] = saved
            self.write(
                "ecoflow_device_status",
                self.metadata(serial),
                {
                    "online": saved["online"] == 1,
                    "online_code": saved["online"],
                    "telemetry_available": serial in self.last_message,
                    "message_count": self.message_count.get(serial, 0),
                },
            )
        self.api_ok = True
        self.last_api_success = time.time()
        LOG.info("Discovered %d EcoFlow devices", len(self.devices))

    def connect_mqtt(self) -> None:
        self.last_mqtt_attempt = time.time()
        code, message, cert = api_get("/iot-open/sign/certification")
        if code != "0" or not isinstance(cert, dict):
            raise RuntimeError(f"MQTT certification failed: {code} {message}")

        account = str(cert["certificateAccount"])
        password = str(cert["certificatePassword"])
        broker = str(cert.get("url") or "mqtt.ecoflow.com")
        port = int(cert.get("port") or 8883)

        if self.mqtt_client is not None:
            try:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
            except Exception:
                pass

        client = mqtt.Client(
            client_id=f"ecoflow-grafana-{os.getpid()}-{int(time.time())}",
            protocol=mqtt.MQTTv311,
            clean_session=True,
        )
        client.username_pw_set(account, password)
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
        client.reconnect_delay_set(min_delay=2, max_delay=60)

        def on_connect(client_obj, userdata, flags, rc):
            if rc != 0:
                self.mqtt_connected = False
                self.last_error = f"MQTT connect code {rc}"
                LOG.error(self.last_error)
                return
            self.mqtt_connected = True
            self.last_error = ""
            LOG.info("Connected to EcoFlow MQTT %s:%s", broker, port)
            for serial in self.devices:
                client_obj.subscribe(f"/open/{account}/{serial}/quota", qos=1)
                client_obj.subscribe(f"/open/{account}/{serial}/status", qos=1)

        def on_disconnect(client_obj, userdata, rc):
            self.mqtt_connected = False
            if rc:
                self.last_error = f"MQTT disconnected code {rc}"
                LOG.warning(self.last_error)

        def on_message(client_obj, userdata, message_obj):
            try:
                parts = message_obj.topic.split("/")
                serial = parts[3] if len(parts) >= 5 else "unknown"
                message_type = parts[4] if len(parts) >= 5 else "unknown"
                payload = json.loads(message_obj.payload.decode("utf-8"))
                if not isinstance(payload, dict):
                    payload = {"value": payload}
                self.event_queue.put_nowait((message_type, serial, payload, time.time()))
            except queue.Full:
                self.last_error = "EcoFlow MQTT queue full"
                LOG.error(self.last_error)
            except Exception as exc:
                self.last_error = f"MQTT parse error: {exc}"
                LOG.exception(self.last_error)

        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        client.on_message = on_message
        client.connect(broker, port, keepalive=60)
        client.loop_start()
        self.mqtt_client = client

    def record_raw(self, serial: str, message_type: str, payload: dict[str, Any], timestamp: float) -> None:
        meta = self.metadata(serial)
        fields = flatten_scalars(payload)
        fields["message_type"] = message_type
        self.write(f"ecoflow_raw_{meta['device_type']}", meta, fields, timestamp)


    def write_delta_event(self, serial: str, event: dict[str, Any], timestamp: float) -> None:
        tags = self.metadata(serial)
        tags.update(
            {
                "code": event["code"],
                "level": event["level"],
                "category": event["category"],
            }
        )
        self.write(
            "ecoflow_delta_event",
            tags,
            {
                "message": event["message"],
                "value": event.get("value"),
                "previous_value": event.get("previous_value"),
            },
            timestamp,
        )

    def normalize_delta(self, serial: str, data: dict[str, Any], timestamp: float) -> None:
        input_w = positive(data.get("powInSumW"))
        output_w = positive(data.get("powOutSumW"))
        solar_1_w = positive(data.get("powGetPv"))
        solar_2_w = positive(data.get("powGetPv2"))
        solar_w = solar_1_w + solar_2_w
        ac_input_w = positive(data.get("powGetAcIn"))
        battery_power_w = input_w - output_w
        soc = safe_float(data.get("cmsBattSoc"))
        runtime_min = safe_float(data.get("cmsDsgRemTime"))
        charge_time_min = safe_float(data.get("cmsChgRemTime"))

        # EcoFlow uses 12927 as an unavailable/not-applicable remaining-time value.
        if runtime_min is not None and int(runtime_min) == 12927:
            runtime_min = None
        if charge_time_min is not None and int(charge_time_min) == 12927:
            charge_time_min = None

        state_code = safe_int(data.get("cmsChgDsgState"), 0) or 0
        state = {0: "idle", 1: "discharging", 2: "charging"}.get(state_code, "unknown")

        if ac_input_w > 1 and output_w > 1:
            operating_mode = "ac_passthrough"
        elif solar_w > 1 and battery_power_w > 1:
            operating_mode = "solar_charging"
        elif input_w > 1 and output_w > 1:
            operating_mode = "charging_and_output"
        elif input_w > 1:
            operating_mode = "charging"
        elif output_w > 1:
            operating_mode = "battery_output"
        else:
            operating_mode = "standby"

        ac_ports: list[Any] = []
        if isinstance(data.get("powGetAcOutList"), dict):
            ac_ports = data["powGetAcOutList"].get("powGetAcOutItem", []) or []
        dc_ports: list[Any] = []
        if isinstance(data.get("powGet12vList"), dict):
            dc_ports = data["powGet12vList"].get("powGet12vItem", []) or []

        ac_output_w = sum(output_power(value) for value in ac_ports[:5])
        usb_c_w = sum(output_power(data.get(key)) for key in ("powGetTypec1", "powGetTypec2", "powGetTypec3"))
        usb_qc_w = sum(output_power(data.get(key)) for key in ("powGetQcusb1", "powGetQcusb2"))
        dc_direct_w = output_power(data.get("powGet12v"))
        dc_list_w = sum(output_power(value) for value in dc_ports[:4])
        dc_output_w = max(dc_direct_w, dc_list_w)
        accounted_output_w = ac_output_w + usb_c_w + usb_qc_w + dc_output_w
        unaccounted_output_w = max(0.0, output_w - accounted_output_w)

        output_utilization = output_w / DELTA_MAX_OUTPUT_W * 100.0 if DELTA_MAX_OUTPUT_W > 0 else 0.0
        input_utilization = input_w / DELTA_MAX_INPUT_W * 100.0 if DELTA_MAX_INPUT_W > 0 else 0.0
        solar_share = solar_w / input_w * 100.0 if input_w > 1 else 0.0
        ac_share = ac_input_w / input_w * 100.0 if input_w > 1 else 0.0

        # Build a plain-English, present-tense model of how power is moving.
        # These values intentionally describe "right now" rather than long-term totals.
        other_input_w = max(0.0, input_w - solar_w - ac_input_w)
        direct_to_load_w = min(input_w, output_w)
        battery_to_load_w = max(0.0, output_w - input_w)
        charge_surplus_w = max(0.0, input_w - output_w)

        external_source_total_w = solar_w + ac_input_w + other_input_w
        if external_source_total_w > 1:
            solar_fraction = solar_w / external_source_total_w
            ac_fraction = ac_input_w / external_source_total_w
            other_fraction = other_input_w / external_source_total_w
        else:
            solar_fraction = 0.0
            ac_fraction = 0.0
            other_fraction = 0.0

        solar_to_load_w = direct_to_load_w * solar_fraction
        ac_to_load_w = direct_to_load_w * ac_fraction
        other_input_to_load_w = direct_to_load_w * other_fraction

        solar_to_battery_w = charge_surplus_w * solar_fraction
        ac_to_battery_w = charge_surplus_w * ac_fraction
        other_input_to_battery_w = charge_surplus_w * other_fraction

        external_sources = {
            "solar": solar_w,
            "ac_grid": ac_input_w,
            "other_input": other_input_w,
        }
        primary_external_source = max(external_sources, key=external_sources.get)
        if external_sources[primary_external_source] <= 1:
            primary_external_source = "none"

        source_contributions = {
            "solar": solar_to_load_w,
            "ac_grid": ac_to_load_w,
            "other_input": other_input_to_load_w,
            "battery": battery_to_load_w,
        }
        primary_source = max(source_contributions, key=source_contributions.get)
        if source_contributions[primary_source] <= 1:
            primary_source = primary_external_source if input_w > 1 else "none"

        load_groups = {
            "ac_loads": ac_output_w,
            "usb_c": usb_c_w,
            "usb_qc": usb_qc_w,
            "12v_dc": dc_output_w,
            "other_loads": unaccounted_output_w,
        }
        primary_load = max(load_groups, key=load_groups.get)
        if load_groups[primary_load] <= 1:
            primary_load = "none"

        if battery_to_load_w > 10:
            battery_role = "supplying_load"
        elif charge_surplus_w > 10:
            battery_role = "charging"
        elif input_w > 1 or output_w > 1:
            battery_role = "balanced"
        else:
            battery_role = "idle"

        source_labels = {
            "solar": "Solar",
            "ac_grid": DELTA_AC_INPUT_LABEL,
            "other_input": "Other input",
            "battery": "Battery",
            "none": "No source",
        }
        load_labels = {
            "ac_loads": DELTA_AC_LOAD_LABEL,
            "usb_c": DELTA_USB_C_LABEL,
            "usb_qc": DELTA_USB_QC_LABEL,
            "12v_dc": DELTA_12V_LABEL,
            "other_loads": "other / internal loads",
            "none": "no active load",
        }
        source_label = source_labels.get(primary_source, primary_source.replace("_", " ").title())
        external_label = source_labels.get(
            primary_external_source,
            primary_external_source.replace("_", " ").title(),
        )
        load_label = load_labels.get(primary_load, primary_load.replace("_", " "))

        if input_w <= 1 and output_w <= 1:
            source_mode = "idle"
            system_story = f"DELTA is standing by at {soc:.0f}% battery." if soc is not None else "DELTA is standing by."
            system_detail = "No meaningful charging source or load is active."
        elif input_w <= 1 and output_w > 1:
            source_mode = "battery_only"
            system_story = f"Battery is supplying {output_w:.0f} W to {load_label}."
            system_detail = "No external charging source is active."
        elif output_w <= 1 and input_w > 1:
            source_mode = f"{primary_external_source}_charging"
            system_story = f"{external_label} is charging the battery at about {input_w:.0f} W."
            system_detail = f"Nearly all incoming power is going into storage; current surplus is {charge_surplus_w:.0f} W."
        elif charge_surplus_w > 10:
            source_mode = f"{primary_external_source}_loads_and_charging"
            system_story = (
                f"{external_label} is running {load_label} at {output_w:.0f} W "
                f"and charging the battery with about {charge_surplus_w:.0f} W left over."
            )
            system_detail = f"{direct_to_load_w:.0f} W goes directly to loads before the remaining input charges the battery."
        elif battery_to_load_w > 10:
            source_mode = f"{primary_external_source}_plus_battery"
            system_story = (
                f"{external_label} is helping power {load_label}, while the battery adds "
                f"about {battery_to_load_w:.0f} W to meet the {output_w:.0f} W load."
            )
            system_detail = f"External input covers {direct_to_load_w:.0f} W and the battery supplies the rest."
        else:
            source_mode = f"{primary_external_source}_covering_load"
            system_story = f"{external_label} is directly covering the {output_w:.0f} W load with little battery movement."
            system_detail = f"Input and output are nearly balanced; net battery power is {battery_power_w:.0f} W."

        direct_load_coverage_percent = direct_to_load_w / output_w * 100.0 if output_w > 1 else 0.0
        battery_load_share_percent = battery_to_load_w / output_w * 100.0 if output_w > 1 else 0.0
        solar_load_share_percent = solar_to_load_w / output_w * 100.0 if output_w > 1 else 0.0
        ac_load_share_percent = ac_to_load_w / output_w * 100.0 if output_w > 1 else 0.0
        output_accounted_percent = min(100.0, accounted_output_w / output_w * 100.0) if output_w > 1 else 100.0

        flags = {
            "ac_output": safe_int(data.get("flowInfoAcOut"), 4) != 4,
            "ac2_output": safe_int(data.get("flowInfoAc2Out"), 4) != 4,
            "dc_output": safe_int(data.get("flowInfo12v"), 4) != 4,
            "xboost": bool(data.get("xboostEn", False)),
            "backup": bool(data.get("energyBackupEn", False)),
        }
        mission, events = self.delta_mission.update(
            serial,
            timestamp,
            soc=soc,
            input_w=input_w,
            output_w=output_w,
            solar_w=solar_w,
            ac_input_w=ac_input_w,
            battery_power_w=battery_power_w,
            operating_mode=operating_mode,
            charge_state=state,
            runtime_min=runtime_min,
            charge_time_min=charge_time_min,
            flags=flags,
        )

        fields: dict[str, Any] = {
            "online": True,
            "telemetry_available": True,
            "soc": soc,
            "input_power_w": input_w,
            "output_power_w": output_w,
            "battery_power_w": battery_power_w,
            "power_balance_w": battery_power_w,
            "solar_power_w": solar_w,
            "solar_1_power_w": solar_1_w,
            "solar_2_power_w": solar_2_w,
            "ac_input_power_w": ac_input_w,
            "ac_output_power_w": int(round(ac_output_w)),
            "usb_c_total_power_w": usb_c_w,
            "usb_qc_total_power_w": usb_qc_w,
            "dc_output_power_w": dc_output_w,
            "accounted_output_power_w": accounted_output_w,
            "unaccounted_output_power_w": unaccounted_output_w,
            "output_utilization_percent": output_utilization,
            "input_utilization_percent": input_utilization,
            "solar_input_share_percent": solar_share,
            "ac_input_share_percent": ac_share,
            "other_input_power_w": other_input_w,
            "direct_to_load_power_w": direct_to_load_w,
            "battery_to_load_power_w": battery_to_load_w,
            "charge_surplus_power_w": charge_surplus_w,
            "solar_to_load_power_w": solar_to_load_w,
            "ac_to_load_power_w": ac_to_load_w,
            "other_input_to_load_power_w": other_input_to_load_w,
            "solar_to_battery_power_w": solar_to_battery_w,
            "ac_to_battery_power_w": ac_to_battery_w,
            "other_input_to_battery_power_w": other_input_to_battery_w,
            "direct_load_coverage_percent": direct_load_coverage_percent,
            "battery_load_share_percent": battery_load_share_percent,
            "solar_load_share_percent": solar_load_share_percent,
            "ac_load_share_percent": ac_load_share_percent,
            "output_accounted_percent": output_accounted_percent,
            "primary_source": primary_source,
            "primary_load": primary_load,
            "battery_role": battery_role,
            "source_mode": source_mode,
            "system_story": system_story,
            "system_detail": system_detail,
            "dc_12v_power_w": dc_direct_w,
            "typec_1_power_w": output_power(data.get("powGetTypec1")),
            "typec_2_power_w": output_power(data.get("powGetTypec2")),
            "typec_3_power_w": output_power(data.get("powGetTypec3")),
            "usb_qc_1_power_w": output_power(data.get("powGetQcusb1")),
            "usb_qc_2_power_w": output_power(data.get("powGetQcusb2")),
            "charge_state_code": state_code,
            "charge_state": state,
            "operating_mode": operating_mode,
            "charge_remaining_min": charge_time_min,
            "discharge_remaining_min": runtime_min,
            "max_charge_soc": safe_float(data.get("cmsMaxChgSoc")),
            "min_discharge_soc": safe_float(data.get("cmsMinDsgSoc")),
            "backup_reserve_soc": safe_float(data.get("backupReverseSoc")),
            "ac_output_enabled": flags["ac_output"],
            "ac2_output_enabled": flags["ac2_output"],
            "dc_output_enabled": flags["dc_output"],
            "xboost_enabled": flags["xboost"],
            "beep_enabled": bool(data.get("enBeep", False)),
            "backup_enabled": flags["backup"],
            "bypass_output_disabled": bool(data.get("bypassOutDisable", False)),
            "user_backup_reserve_percent": DELTA_BACKUP_RESERVE_PERCENT,
            "user_low_battery_percent": DELTA_LOW_BATTERY_PERCENT,
            "user_critical_battery_percent": DELTA_CRITICAL_BATTERY_PERCENT,
            "user_high_load_threshold_w": DELTA_HIGH_LOAD_W,
            "user_critical_load_threshold_w": DELTA_CRITICAL_LOAD_W,
            "user_idle_baseline_w": DELTA_IDLE_BASELINE_W,
            "user_idle_variance_w": DELTA_IDLE_VARIANCE_W,
            "battery_low_warning": (
                soc is not None and soc <= DELTA_LOW_BATTERY_PERCENT
            ),
            "battery_critical_warning": (
                soc is not None and soc <= DELTA_CRITICAL_BATTERY_PERCENT
            ),
            "high_load_warning": output_w >= DELTA_HIGH_LOAD_W,
            "critical_load_warning": output_w >= DELTA_CRITICAL_LOAD_W,
            "unexpected_idle_draw_w": max(
                0.0,
                unaccounted_output_w - DELTA_IDLE_BASELINE_W,
            ),
            "unexpected_idle_alert": (
                unaccounted_output_w >
                DELTA_IDLE_BASELINE_W + DELTA_IDLE_VARIANCE_W
            ),
        }
        # EcoFlow's powGetAcOutList positions are not stable physical outlet
        # identifiers. Live tests placed a physical outlet load in different
        # raw list positions, so dashboards must use the known-good combined
        # ac_output_power_w field instead of trying to split wall sockets.
        #
        # Preserve the raw values only for diagnostics; they are deliberately
        # not presented as physical AC 1 / AC 2 outlets.
        raw_ac_outputs = [output_power(value) for value in ac_ports[:5]]
        for index, watts in enumerate(raw_ac_outputs, start=1):
            fields[f"ac_output_raw_{index}_power_w"] = watts

        for index, value in enumerate(dc_ports[:4], start=1):
            fields[f"dc_output_{index}_power_w"] = output_power(value)

        energy = self.energy.update(
            serial,
            {
                "input": input_w,
                "output": output_w,
                "solar": solar_w,
                "solar_1": solar_1_w,
                "solar_2": solar_2_w,
                "ac_input": ac_input_w,
            },
            timestamp,
        )
        input_energy = safe_float(energy.get("input_energy_today_wh"), 0.0) or 0.0
        output_energy = safe_float(energy.get("output_energy_today_wh"), 0.0) or 0.0
        fields.update(energy)
        fields["net_energy_today_wh"] = input_energy - output_energy
        fields["energy_delivery_ratio_percent"] = output_energy / input_energy * 100.0 if input_energy > 10 else 0.0
        fields.update(mission)

        daily_date, daily_story = self.delta_daily_story.update(
            serial,
            timestamp,
            soc=soc,
            input_w=input_w,
            output_w=output_w,
            solar_w=solar_w,
            ac_input_w=ac_input_w,
            ac_output_w=ac_output_w,
            usb_c_w=usb_c_w,
            usb_qc_w=usb_qc_w,
            dc_output_w=dc_output_w,
            unaccounted_w=unaccounted_output_w,
            energy=energy,
            events=events,
        )

        self.write("ecoflow_device", self.metadata(serial), fields, timestamp)
        daily_tags = self.metadata(serial)
        daily_tags["local_date"] = daily_date
        self.write("ecoflow_delta_daily_story", daily_tags, daily_story, timestamp)
        for event in events:
            self.write_delta_event(serial, event, timestamp)

    def normalize_wave2(self, serial: str, data: dict[str, Any], timestamp: float) -> None:
        params = data.get("params", data)
        if not isinstance(params, dict):
            return

        main_code = safe_int(params.get("mainMode"), -1)
        fan_code = safe_int(params.get("fanValue"), -1)
        power_code = safe_int(params.get("powerMode"), -1)
        sub_code = safe_int(params.get("subMode"), -1)
        main_mode = {0: "cool", 1: "heat", 2: "fan"}.get(main_code, "unknown")
        fan_mode = {0: "low", 1: "medium", 2: "high"}.get(fan_code, "unknown")
        power_mode = {1: "startup", 2: "standby", 3: "shutdown"}.get(power_code, "unknown")
        sub_mode = {0: "max", 1: "sleep", 2: "eco", 3: "manual"}.get(sub_code, "unknown")

        ambient = safe_float(params.get("envTemp"))
        outlet = safe_float(params.get("coolTemp"))
        target = safe_float(params.get("setTemp"))
        delta = None
        if ambient is not None and outlet is not None:
            delta = ambient - outlet if main_mode == "cool" else outlet - ambient
        target_error = ambient - target if ambient is not None and target is not None else None

        supply_w = output_power(params.get("psdrPower"))
        battery_w = safe_float(params.get("batPower"), 0.0) or 0.0
        solar_w = positive(params.get("pvPower"))

        fields = {
            "online": True,
            "telemetry_available": True,
            "soc": safe_float(params.get("batSoc")),
            "battery_power_w": battery_w,
            "solar_power_w": solar_w,
            "power_supply_power_w": supply_w,
            "ambient_temp_c": ambient,
            "outlet_temp_c": outlet,
            "set_temp_c": target,
            "temperature_delta_c": delta,
            "target_error_c": target_error,
            "main_mode_code": main_code,
            "main_mode": main_mode,
            "fan_mode_code": fan_code,
            "fan_mode": fan_mode,
            "power_mode_code": power_code,
            "power_mode": power_mode,
            "sub_mode_code": sub_code,
            "sub_mode": sub_mode,
            "charge_remaining_min": safe_float(params.get("batChgRemain")),
            "discharge_remaining_min": safe_float(params.get("batDsgRemain")),
            "charge_status_code": safe_int(params.get("batChgStatus")),
            "power_source_code": safe_int(params.get("powerSrc")),
            "mppt_working": bool(params.get("mpptWork", False)),
            "water_level": safe_float(params.get("waterValue")),
            "error_code": safe_int(params.get("errCode"), 0) or 0,
            "bms_error": safe_int(params.get("bmsErr"), 0) or 0,
            "beep_enabled": bool(params.get("beepEn", False)),
            "refrigerant_enabled": bool(params.get("refEn", False)),
            "timer_enabled": bool(params.get("timeEn", False)),
            "timer_remaining_min": safe_float(params.get("timeRemain")),
            "idle_mode_code": safe_int(params.get("idleMode")),
            "idle_time_min": safe_float(params.get("idleTime")),
        }
        fields.update(
            self.energy.update(
                serial,
                {
                    "power_supply": supply_w,
                    "solar": solar_w,
                    "battery_throughput": abs(battery_w),
                },
                timestamp,
            )
        )
        self.write("ecoflow_wave2", self.metadata(serial), fields, timestamp)

    def normalize_generic(self, serial: str, data: dict[str, Any], timestamp: float) -> None:
        input_w = safe_float(data.get("powInSumW"))
        output_w = safe_float(data.get("powOutSumW"))
        soc = safe_float(data.get("cmsBattSoc", data.get("soc")))
        if input_w is None and output_w is None and soc is None:
            return
        fields = {
            "online": True,
            "telemetry_available": True,
            "soc": soc,
            "input_power_w": positive(input_w),
            "output_power_w": positive(output_w),
            "solar_power_w": positive(data.get("powGetPv")) + positive(data.get("powGetPv2")),
            "ac_input_power_w": positive(data.get("powGetAcIn")),
        }
        fields["battery_power_w"] = fields["input_power_w"] - fields["output_power_w"]
        fields.update(
            self.energy.update(
                serial,
                {
                    "input": fields["input_power_w"],
                    "output": fields["output_power_w"],
                    "solar": fields["solar_power_w"],
                },
                timestamp,
            )
        )
        self.write("ecoflow_device", self.metadata(serial), fields, timestamp)

    def process_event(self, message_type: str, serial: str, payload: dict[str, Any], timestamp: float) -> None:
        if serial not in self.devices:
            self.devices[serial] = {
                "sn": serial,
                "deviceName": serial,
                "productName": "EcoFlow",
                "online": 1,
                "device_type": classify_device(serial, "", ""),
            }
        self.last_message[serial] = timestamp
        self.message_count[serial] = self.message_count.get(serial, 0) + 1
        self.record_raw(serial, message_type, payload, timestamp)

        if message_type == "status":
            raw_online = payload.get("online", payload.get("status", 1))
            online = (safe_int(raw_online, 1) or 0) != 0
            self.devices[serial]["online"] = int(online)
            self.write(
                "ecoflow_device_status",
                self.metadata(serial),
                {
                    "online": online,
                    "online_code": int(online),
                    "telemetry_available": True,
                    "message_count": self.message_count[serial],
                },
                timestamp,
            )
            return

        latest = self.latest.setdefault(serial, {})
        deep_merge(latest, payload)
        device_type = self.devices[serial].get("device_type")
        if device_type == "delta3maxplus":
            self.normalize_delta(serial, latest, timestamp)
        elif device_type == "wave2":
            self.normalize_wave2(serial, latest, timestamp)
        else:
            self.normalize_generic(serial, latest, timestamp)

        self.write(
            "ecoflow_device_status",
            self.metadata(serial),
            {
                "online": True,
                "online_code": 1,
                "telemetry_available": True,
                "message_count": self.message_count[serial],
            },
            timestamp,
        )

    def poll_delta_rest(self) -> None:
        for serial, item in list(self.devices.items()):
            if item.get("device_type") != "delta3maxplus":
                continue
            code, message, data = api_get("/iot-open/sign/device/quota/all", {"sn": serial})
            self.write(
                "ecoflow_device_status",
                self.metadata(serial),
                {
                    "api_code": safe_int(code, -1),
                    "api_message": message,
                    "rest_telemetry_allowed": code == "0",
                },
            )
            if code == "0" and isinstance(data, dict):
                self.event_queue.put(("quota", serial, data, time.time()))

    def poll_unsupported_rest(self) -> None:
        for serial, item in list(self.devices.items()):
            if item.get("device_type") in ("delta3maxplus", "wave2"):
                continue
            code, message, data = api_get("/iot-open/sign/device/quota/all", {"sn": serial})
            self.write(
                "ecoflow_device_status",
                self.metadata(serial),
                {
                    "api_code": safe_int(code, -1),
                    "api_message": message,
                    "rest_telemetry_allowed": code == "0",
                    "telemetry_available": serial in self.last_message,
                },
            )
            if code == "0" and isinstance(data, dict):
                self.event_queue.put(("quota", serial, data, time.time()))

    def write_health(self) -> None:
        current = time.time()
        ages = [max(0.0, current - ts) for ts in self.last_message.values()]
        online_count = sum(1 for item in self.devices.values() if item.get("online") == 1)
        self.write(
            "ecoflow_health",
            {"collector": "ecoflow-cloud"},
            {
                "mqtt_connected": self.mqtt_connected,
                "api_ok": self.api_ok,
                "device_count": len(self.devices),
                "online_count": online_count,
                "total_message_count": sum(self.message_count.values()),
                "last_message_age_seconds": min(ages) if ages else 999999.0,
                "last_api_age_seconds": (
                    max(0.0, current - self.last_api_success)
                    if self.last_api_success
                    else 999999.0
                ),
                "queue_depth": self.event_queue.qsize(),
                "collector_version": VERSION,
                "last_error": self.last_error or "none",
            },
        )
        for serial, item in self.devices.items():
            age = (
                max(0.0, current - self.last_message[serial])
                if serial in self.last_message
                else 999999.0
            )
            self.write(
                "ecoflow_device_health",
                self.metadata(serial),
                {
                    "online": item.get("online") == 1,
                    "telemetry_available": serial in self.last_message,
                    "message_age_seconds": age,
                    "message_count": self.message_count.get(serial, 0),
                    "stale": age > STALE_SECONDS,
                },
            )

    def run(self) -> None:
        LOG.info("Starting EcoFlow cloud collector v%s", VERSION)
        while not STOP.is_set():
            current = time.time()
            try:
                if current - self.last_device_refresh >= DEVICE_REFRESH_SECONDS:
                    self.refresh_devices()
                    self.last_device_refresh = current

                if self.mqtt_client is None or (
                    not self.mqtt_connected and current - self.last_mqtt_attempt >= 30
                ):
                    self.connect_mqtt()

                if current - self.last_delta_rest >= DELTA_REST_REFRESH_SECONDS:
                    self.poll_delta_rest()
                    self.last_delta_rest = current

                if current - self.last_unsupported_rest >= UNSUPPORTED_REST_REFRESH_SECONDS:
                    self.poll_unsupported_rest()
                    self.last_unsupported_rest = current

                for _ in range(100):
                    try:
                        event = self.event_queue.get_nowait()
                    except queue.Empty:
                        break
                    self.process_event(*event)

                if current - self.last_health >= HEALTH_SECONDS:
                    self.write_health()
                    self.last_health = current

                time.sleep(0.25)
            except requests.RequestException as exc:
                self.api_ok = False
                self.last_error = f"API request error: {exc}"
                LOG.warning(self.last_error)
                time.sleep(5)
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                LOG.exception("Collector loop error")
                time.sleep(5)

        self.energy.save(force=True)
        self.delta_mission.save(force=True)
        if self.mqtt_client is not None:
            try:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
            except Exception:
                pass
        self.influx.close()
        LOG.info("EcoFlow cloud collector stopped")


def handle_signal(signum, frame) -> None:
    STOP.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    EcoFlowCollector().run()
