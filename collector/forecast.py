#!/usr/bin/env python3
"""Open-Meteo solar forecast, performance scoring, and event engine."""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

from flask import Flask, jsonify
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from werkzeug.serving import make_server

VERSION = "2.1.9"

INFLUX_URL = os.getenv("INFLUX_URL", "http://127.0.0.1:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "victron")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "solar")
SITE_NAME = os.getenv("SITE_NAME", "solar-pi")

LATITUDE = float(os.getenv("LATITUDE", "0") or 0)
LONGITUDE = float(os.getenv("LONGITUDE", "0") or 0)
PANEL_RATED_WATTS = float(os.getenv("PANEL_RATED_WATTS", "0") or 0)
PANEL_TILT_DEG = float(os.getenv("PANEL_TILT_DEG", "30") or 30)
PANEL_AZIMUTH_DEG = float(os.getenv("PANEL_AZIMUTH_DEG", "0") or 0)
FORECAST_SYSTEM_EFFICIENCY = min(1.2, max(0.1, float(os.getenv("FORECAST_SYSTEM_EFFICIENCY", "0.82") or 0.82)))
FORECAST_REFRESH_MINUTES = max(10, int(os.getenv("FORECAST_REFRESH_MINUTES", "30") or 30))
FORECAST_ENABLED = os.getenv("FORECAST_ENABLED", "true").lower() in ("1", "true", "yes", "on")
PANEL_INSTALLED = os.getenv("PANEL_INSTALLED", "false").lower() in ("1", "true", "yes", "on")


def env_flag(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def env_float(name: str, default: float) -> float:
    try:
        value = os.getenv(name)
        return default if value is None or not value.strip() else float(value)
    except (TypeError, ValueError):
        return default


# DELTA Solar Forecast uses the same Open-Meteo irradiance/weather model as the
# Victron forecast, but applies the DELTA's two PV-input ratings and its own
# actual power/energy telemetry.
DELTA_SERIAL = os.getenv("ECOFLOW_DELTA_SERIAL", "").strip()
DELTA_SOLAR1_CONNECTED = env_flag("DELTA_SOLAR1_CONNECTED", False)
DELTA_SOLAR2_CONNECTED = env_flag("DELTA_SOLAR2_CONNECTED", False)
DELTA_SOLAR1_RATED_W = env_float("DELTA_SOLAR1_RATED_W", 0.0) if DELTA_SOLAR1_CONNECTED else 0.0
DELTA_SOLAR2_RATED_W = env_float("DELTA_SOLAR2_RATED_W", 0.0) if DELTA_SOLAR2_CONNECTED else 0.0
DELTA_PANEL_RATED_WATTS = max(0.0, DELTA_SOLAR1_RATED_W + DELTA_SOLAR2_RATED_W)
DELTA_PANEL_INSTALLED = DELTA_PANEL_RATED_WATTS > 0.0
DELTA_FORECAST_SYSTEM_EFFICIENCY = min(
    1.2,
    max(0.1, env_float("DELTA_FORECAST_SYSTEM_EFFICIENCY", FORECAST_SYSTEM_EFFICIENCY)),
)
BATTERY_CAPACITY_AH = float(os.getenv("BATTERY_CAPACITY_AH", "60") or 60)
BATTERY_NOMINAL_V = float(os.getenv("BATTERY_NOMINAL_V", "12.8") or 12.8)
FORECAST_PORT = int(os.getenv("FORECAST_PORT", "8677") or 8677)
INFLUX_QUERY_TIMEOUT_MS = max(10_000, int(os.getenv("FORECAST_INFLUX_TIMEOUT_MS", "45000") or 45000))
FORECAST_RETRY_SECONDS = max(30, int(os.getenv("FORECAST_RETRY_SECONDS", "120") or 120))
STATE_FILE = Path(os.getenv("FORECAST_STATE_FILE", "/var/lib/victron-solar/forecast-state.json"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("victron-forecast")
app = Flask(__name__)
stop_event = threading.Event()
state_lock = threading.RLock()
live_state: Dict[str, Any] = {
    "version": VERSION,
    "ready": False,
    "status": "starting",
    "last_success": 0.0,
    "last_error": "",
    "points": [],
    "daily": [],
}


def safe_float(value: Any) -> Optional[float]:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def load_state() -> Dict[str, Any]:
    try:
        data = json.loads(STATE_FILE.read_text())
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_state(data: Dict[str, Any]) -> None:
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        temp = STATE_FILE.with_suffix(".tmp")
        temp.write_text(json.dumps(data, indent=2))
        temp.replace(STATE_FILE)
    except Exception:
        log.exception("Unable to save forecast state")


persisted = load_state()


def write_event(write_api, code: str, level: str, message: str, value: Any = None) -> None:
    point = (
        Point("system_event")
        .tag("site", SITE_NAME)
        .tag("code", code)
        .tag("level", level)
        .field("message", message)
        .field("event_value", 1.0)
        .time(int(time.time()), WritePrecision.S)
    )
    if value is not None:
        if isinstance(value, (int, float)):
            point.field("value_num", float(value))
        point.field("value_text", str(value))
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)


def query_with_retries(
    client: InfluxDBClient,
    query: str,
    label: str,
    attempts: int = 3,
) -> list[Any]:
    """Run a small Influx query with a short backoff.

    Grafana can occasionally cancel or saturate host-side Influx requests while
    a dashboard is loading. The forecast service should retry those queries and
    should not take down the independent DELTA forecast when the legacy Victron
    query is slow.
    """
    error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return client.query_api().query(query=query, org=INFLUX_ORG)
        except Exception as exc:
            error = exc
            if attempt < attempts:
                delay = min(8.0, float(attempt * 2))
                log.warning(
                    "Influx query %s failed on attempt %d/%d; retrying in %.0fs: %s",
                    label,
                    attempt,
                    attempts,
                    delay,
                    exc,
                )
                time.sleep(delay)
    raise RuntimeError(f"Influx query {label} failed after {attempts} attempts: {error}")


def query_last_values(client: InfluxDBClient) -> Dict[str, Any]:
    query = f"""
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -15m)
  |> filter(fn: (r) => r._measurement == "solar_system")
  |> filter(fn: (r) => contains(value: r._field, set: ["battery_soc","system_load","solar_today_wh","solar_power"]))
  |> group(columns: ["_field"])
  |> last()
"""
    result: Dict[str, Any] = {}
    for table in query_with_retries(client, query, "victron current values"):
        for record in table.records:
            result[record.get_field()] = record.get_value()
    return result


def query_delta_last_values(client: InfluxDBClient) -> Dict[str, Any]:
    """Get normalized DELTA 3 Max readings.

    Set ECOFLOW_DELTA_SERIAL when more than one DELTA 3 Max is present. With one
    compatible DELTA, leaving it blank automatically selects the device-type tag.
    """
    selector = (
        f'r.serial == "{DELTA_SERIAL}"'
        if DELTA_SERIAL
        else 'r.device_type == "delta3max"'
    )
    query = f"""
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -15m)
  |> filter(fn: (r) =>
    r._measurement == "ecoflow_device" and
    {selector} and
    contains(
      value: r._field,
      set: [
        "soc",
        "solar_power_w",
        "solar_1_power_w",
        "solar_2_power_w",
        "solar_energy_today_wh",
        "output_power_w",
        "input_power_w"
      ]
    )
  )
  |> group(columns: ["serial", "_field"])
  |> last()
"""
    result: Dict[str, Any] = {}
    selected_serial = DELTA_SERIAL
    for table in query_with_retries(client, query, "delta current values"):
        for record in table.records:
            if not selected_serial:
                selected_serial = str(record.values.get("serial") or "").strip()
            if selected_serial and str(record.values.get("serial") or "") != selected_serial:
                continue
            result[record.get_field()] = record.get_value()
    if selected_serial:
        result["_serial"] = selected_serial
    return result


def open_meteo_data() -> Dict[str, Any]:
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "hourly": ",".join([
            "global_tilted_irradiance",
            "cloud_cover",
            "temperature_2m",
            "precipitation_probability",
            "is_day",
        ]),
        "daily": ",".join(["sunrise", "sunset", "shortwave_radiation_sum"]),
        "tilt": PANEL_TILT_DEG,
        "azimuth": PANEL_AZIMUTH_DEG,
        "timezone": "auto",
        "forecast_days": 7,
        "temperature_unit": "fahrenheit",
    }
    url = "https://api.open-meteo.com/v1/forecast?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "VictronSolarDashboard/1.2"})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.loads(response.read().decode("utf-8"))


def local_timestamp(value: str, tz: ZoneInfo) -> float:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    return dt.timestamp()


def build_forecast(data: Dict[str, Any], actual: Dict[str, Any]) -> Dict[str, Any]:
    tz_name = data.get("timezone") or "UTC"
    try:
        tz = ZoneInfo(tz_name)
    except Exception:
        tz = ZoneInfo("UTC")

    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    gti = hourly.get("global_tilted_irradiance") or []
    clouds = hourly.get("cloud_cover") or []
    temps = hourly.get("temperature_2m") or []
    precip = hourly.get("precipitation_probability") or []
    is_day = hourly.get("is_day") or []

    points = []
    for i, time_text in enumerate(times):
        irradiance = safe_float(gti[i] if i < len(gti) else None) or 0.0
        expected = PANEL_RATED_WATTS * max(0.0, irradiance) / 1000.0 * FORECAST_SYSTEM_EFFICIENCY
        if PANEL_RATED_WATTS > 0:
            expected = min(expected, PANEL_RATED_WATTS * 1.15)
        points.append({
            "time": time_text,
            "ts": local_timestamp(time_text, tz),
            "expected_power_w": max(0.0, expected),
            "gti_wm2": irradiance,
            "cloud_cover": safe_float(clouds[i] if i < len(clouds) else None),
            "temperature_f": safe_float(temps[i] if i < len(temps) else None),
            "precip_probability": safe_float(precip[i] if i < len(precip) else None),
            "is_day": bool(is_day[i]) if i < len(is_day) else irradiance > 0,
        })

    daily_raw = data.get("daily") or {}
    day_dates = daily_raw.get("time") or []
    sunrises = daily_raw.get("sunrise") or []
    sunsets = daily_raw.get("sunset") or []
    daily = []
    by_date: Dict[str, float] = {}
    for p in points:
        date = datetime.fromtimestamp(p["ts"], tz).date().isoformat()
        by_date[date] = by_date.get(date, 0.0) + p["expected_power_w"]

    for i, date in enumerate(day_dates):
        sunrise = sunrises[i] if i < len(sunrises) else None
        sunset = sunsets[i] if i < len(sunsets) else None
        daily.append({
            "date": date,
            "expected_energy_wh": by_date.get(date, 0.0),
            "sunrise": sunrise,
            "sunset": sunset,
            "sunrise_ts": local_timestamp(sunrise, tz) if sunrise else None,
            "sunset_ts": local_timestamp(sunset, tz) if sunset else None,
        })

    now = time.time()
    local_now = datetime.fromtimestamp(now, tz)
    today = local_now.date().isoformat()
    tomorrow = (local_now.date() + timedelta(days=1)).isoformat()
    today_points = [p for p in points if datetime.fromtimestamp(p["ts"], tz).date().isoformat() == today]
    current = min(points, key=lambda p: abs(p["ts"] - now)) if points else {}
    expected_today = sum(p["expected_power_w"] for p in today_points)
    expected_elapsed = sum(p["expected_power_w"] for p in today_points if p["ts"] <= now)
    expected_remaining = sum(p["expected_power_w"] for p in today_points if p["ts"] > now)
    expected_tomorrow = by_date.get(tomorrow, 0.0)

    actual_today = safe_float(actual.get("solar_today_wh")) or 0.0
    performance_score = None
    if PANEL_INSTALLED and PANEL_RATED_WATTS > 0 and expected_elapsed >= max(5.0, PANEL_RATED_WATTS * 0.05):
        performance_score = min(250.0, max(0.0, actual_today / expected_elapsed * 100.0))

    if performance_score is None:
        performance_band = "waiting_for_panel" if not PANEL_INSTALLED else "insufficient_daylight"
    elif performance_score >= 110:
        performance_band = "excellent"
    elif performance_score >= 80:
        performance_band = "on_target"
    elif performance_score >= 55:
        performance_band = "below_target"
    else:
        performance_band = "poor"

    today_daily = next((d for d in daily if d["date"] == today), {})
    sunset_ts = safe_float(today_daily.get("sunset_ts"))
    hours_to_sunset = max(0.0, (sunset_ts - now) / 3600.0) if sunset_ts else 0.0
    soc = safe_float(actual.get("battery_soc"))
    load = max(0.0, safe_float(actual.get("system_load")) or 0.0)
    predicted_soc_sunset = None
    if soc is not None and BATTERY_CAPACITY_AH > 0 and BATTERY_NOMINAL_V > 0:
        current_wh = BATTERY_CAPACITY_AH * BATTERY_NOMINAL_V * soc / 100.0
        projected_wh = current_wh + expected_remaining - load * hours_to_sunset
        predicted_soc_sunset = min(100.0, max(0.0, projected_wh / (BATTERY_CAPACITY_AH * BATTERY_NOMINAL_V) * 100.0))

    return {
        "ready": True,
        "status": "ok",
        "timezone": tz_name,
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "panel_rated_watts": PANEL_RATED_WATTS,
        "panel_installed": PANEL_INSTALLED,
        "panel_tilt_deg": PANEL_TILT_DEG,
        "panel_azimuth_deg": PANEL_AZIMUTH_DEG,
        "system_efficiency": FORECAST_SYSTEM_EFFICIENCY,
        "last_success": now,
        "points": points,
        "daily": daily,
        "current_expected_power_w": safe_float(current.get("expected_power_w")),
        "current_gti_wm2": safe_float(current.get("gti_wm2")),
        "current_cloud_cover": safe_float(current.get("cloud_cover")),
        "current_temperature_f": safe_float(current.get("temperature_f")),
        "current_precip_probability": safe_float(current.get("precip_probability")),
        "current_is_day": bool(current.get("is_day")) if current else False,
        "forecast_today_wh": expected_today,
        "forecast_elapsed_today_wh": expected_elapsed,
        "forecast_remaining_today_wh": expected_remaining,
        "forecast_tomorrow_wh": expected_tomorrow,
        "actual_today_wh": actual_today,
        "performance_score": performance_score,
        "performance_band": performance_band,
        "predicted_soc_sunset": predicted_soc_sunset,
        "sunrise_ts": safe_float(today_daily.get("sunrise_ts")),
        "sunset_ts": sunset_ts,
        "hours_to_sunset": hours_to_sunset,
        "current_load_w": load,
        "battery_soc": soc,
    }


def build_delta_forecast(data: Dict[str, Any], actual: Dict[str, Any]) -> Dict[str, Any]:
    """Build a separate solar forecast/performance model for the DELTA PV inputs."""

    tz_name = data.get("timezone") or "UTC"
    try:
        tz = ZoneInfo(tz_name)
    except Exception:
        tz = ZoneInfo("UTC")

    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    gti = hourly.get("global_tilted_irradiance") or []
    clouds = hourly.get("cloud_cover") or []
    temps = hourly.get("temperature_2m") or []
    precip = hourly.get("precipitation_probability") or []
    is_day = hourly.get("is_day") or []

    total_rating = DELTA_PANEL_RATED_WATTS
    solar_1_share = DELTA_SOLAR1_RATED_W / total_rating if total_rating > 0 else 0.0
    solar_2_share = DELTA_SOLAR2_RATED_W / total_rating if total_rating > 0 else 0.0

    points = []
    for index, time_text in enumerate(times):
        irradiance = safe_float(gti[index] if index < len(gti) else None) or 0.0
        expected_total = total_rating * max(0.0, irradiance) / 1000.0 * DELTA_FORECAST_SYSTEM_EFFICIENCY
        if total_rating > 0:
            expected_total = min(expected_total, total_rating * 1.15)

        points.append({
            "time": time_text,
            "ts": local_timestamp(time_text, tz),
            "expected_power_w": max(0.0, expected_total),
            "expected_solar_1_power_w": max(0.0, expected_total * solar_1_share),
            "expected_solar_2_power_w": max(0.0, expected_total * solar_2_share),
            "gti_wm2": irradiance,
            "cloud_cover": safe_float(clouds[index] if index < len(clouds) else None),
            "temperature_f": safe_float(temps[index] if index < len(temps) else None),
            "precip_probability": safe_float(precip[index] if index < len(precip) else None),
            "is_day": bool(is_day[index]) if index < len(is_day) else irradiance > 0,
        })

    daily_raw = data.get("daily") or {}
    day_dates = daily_raw.get("time") or []
    sunrises = daily_raw.get("sunrise") or []
    sunsets = daily_raw.get("sunset") or []
    by_date: Dict[str, float] = {}
    by_date_solar1: Dict[str, float] = {}
    by_date_solar2: Dict[str, float] = {}
    for point in points:
        date = datetime.fromtimestamp(point["ts"], tz).date().isoformat()
        by_date[date] = by_date.get(date, 0.0) + point["expected_power_w"]
        by_date_solar1[date] = by_date_solar1.get(date, 0.0) + point["expected_solar_1_power_w"]
        by_date_solar2[date] = by_date_solar2.get(date, 0.0) + point["expected_solar_2_power_w"]

    daily = []
    for index, date in enumerate(day_dates):
        sunrise = sunrises[index] if index < len(sunrises) else None
        sunset = sunsets[index] if index < len(sunsets) else None
        daily.append({
            "date": date,
            "expected_energy_wh": by_date.get(date, 0.0),
            "expected_solar_1_energy_wh": by_date_solar1.get(date, 0.0),
            "expected_solar_2_energy_wh": by_date_solar2.get(date, 0.0),
            "sunrise_ts": local_timestamp(sunrise, tz) if sunrise else None,
            "sunset_ts": local_timestamp(sunset, tz) if sunset else None,
        })

    now = time.time()
    local_now = datetime.fromtimestamp(now, tz)
    today = local_now.date().isoformat()
    tomorrow = (local_now.date() + timedelta(days=1)).isoformat()
    today_points = [
        point for point in points
        if datetime.fromtimestamp(point["ts"], tz).date().isoformat() == today
    ]
    current = min(points, key=lambda point: abs(point["ts"] - now)) if points else {}

    expected_today = sum(point["expected_power_w"] for point in today_points)
    expected_elapsed = sum(point["expected_power_w"] for point in today_points if point["ts"] <= now)
    expected_remaining = sum(point["expected_power_w"] for point in today_points if point["ts"] > now)
    expected_tomorrow = by_date.get(tomorrow, 0.0)

    actual_today = safe_float(actual.get("solar_energy_today_wh")) or 0.0
    performance_score = None
    if (
        DELTA_PANEL_INSTALLED
        and expected_elapsed >= max(5.0, total_rating * 0.05)
    ):
        performance_score = min(
            250.0,
            max(0.0, actual_today / expected_elapsed * 100.0),
        )

    if not DELTA_PANEL_INSTALLED:
        performance_band = "configuration_required"
        forecast_status_code = 0
    elif performance_score is None:
        performance_band = "insufficient_daylight"
        forecast_status_code = 1
    elif performance_score >= 110:
        performance_band = "excellent"
        forecast_status_code = 2
    elif performance_score >= 80:
        performance_band = "on_target"
        forecast_status_code = 2
    elif performance_score >= 55:
        performance_band = "below_target"
        forecast_status_code = 3
    else:
        performance_band = "poor"
        forecast_status_code = 4

    today_daily = next((item for item in daily if item["date"] == today), {})
    sunset_ts = safe_float(today_daily.get("sunset_ts"))
    hours_to_sunset = max(0.0, (sunset_ts - now) / 3600.0) if sunset_ts else 0.0

    actual_solar_1_w = safe_float(actual.get("solar_1_power_w")) or 0.0
    actual_solar_2_w = safe_float(actual.get("solar_2_power_w")) or 0.0
    actual_solar_total_w = safe_float(actual.get("solar_power_w")) or 0.0
    if actual_solar_total_w <= 0:
        actual_solar_total_w = actual_solar_1_w + actual_solar_2_w

    return {
        "ready": True,
        "status": "ok",
        "forecast_status_code": forecast_status_code,
        "performance_band": performance_band,
        "timezone": tz_name,
        "serial": str(actual.get("_serial") or DELTA_SERIAL or "auto"),
        "solar_1_connected": DELTA_SOLAR1_CONNECTED,
        "solar_2_connected": DELTA_SOLAR2_CONNECTED,
        "solar_1_rated_w": DELTA_SOLAR1_RATED_W,
        "solar_2_rated_w": DELTA_SOLAR2_RATED_W,
        "panel_rated_watts": total_rating,
        "panel_installed": DELTA_PANEL_INSTALLED,
        "system_efficiency": DELTA_FORECAST_SYSTEM_EFFICIENCY,
        "points": points,
        "daily": daily,
        "current_expected_power_w": safe_float(current.get("expected_power_w")),
        "current_expected_solar_1_power_w": safe_float(current.get("expected_solar_1_power_w")),
        "current_expected_solar_2_power_w": safe_float(current.get("expected_solar_2_power_w")),
        "current_gti_wm2": safe_float(current.get("gti_wm2")),
        "current_cloud_cover": safe_float(current.get("cloud_cover")),
        "current_temperature_f": safe_float(current.get("temperature_f")),
        "current_precip_probability": safe_float(current.get("precip_probability")),
        "forecast_today_wh": expected_today,
        "forecast_elapsed_today_wh": expected_elapsed,
        "forecast_remaining_today_wh": expected_remaining,
        "forecast_tomorrow_wh": expected_tomorrow,
        "actual_today_wh": actual_today,
        "actual_solar_1_w": actual_solar_1_w,
        "actual_solar_2_w": actual_solar_2_w,
        "actual_solar_total_w": actual_solar_total_w,
        "performance_score": performance_score,
        "hours_to_sunset": hours_to_sunset,
        "sunrise_ts": safe_float(today_daily.get("sunrise_ts")),
        "sunset_ts": sunset_ts,
    }


def point_field(point: Point, name: str, value: Any) -> None:
    if value is None:
        return
    if isinstance(value, bool):
        point.field(name, value)
    elif isinstance(value, (int, float)):
        point.field(name, float(value))
    else:
        point.field(name, str(value))


def write_forecast(write_api, forecast: Dict[str, Any]) -> None:
    records = []
    for p in forecast["points"]:
        point = (
            Point("solar_forecast")
            .tag("site", SITE_NAME)
            .tag("provider", "open_meteo")
            .time(int(p["ts"]), WritePrecision.S)
        )
        for key in ("expected_power_w", "gti_wm2", "cloud_cover", "temperature_f", "precip_probability", "is_day"):
            point_field(point, key, p.get(key))
        records.append(point)

    tz = ZoneInfo(forecast["timezone"])
    for d in forecast["daily"]:
        ts = int(local_timestamp(d["date"] + "T12:00", tz))
        point = (
            Point("solar_forecast_daily")
            .tag("site", SITE_NAME)
            .tag("provider", "open_meteo")
            .tag("forecast_date", d["date"])
            .time(ts, WritePrecision.S)
        )
        for key in ("expected_energy_wh", "sunrise_ts", "sunset_ts"):
            point_field(point, key, d.get(key))
        records.append(point)

    summary = (
        Point("forecast_summary")
        .tag("site", SITE_NAME)
        .tag("provider", "open_meteo")
        .time(int(time.time()), WritePrecision.S)
    )
    for key in [
        "current_expected_power_w", "current_gti_wm2", "current_cloud_cover",
        "current_temperature_f", "current_precip_probability", "current_is_day",
        "forecast_today_wh", "forecast_elapsed_today_wh", "forecast_remaining_today_wh",
        "forecast_tomorrow_wh", "actual_today_wh", "performance_score", "performance_band",
        "predicted_soc_sunset", "sunrise_ts", "sunset_ts", "hours_to_sunset",
        "panel_rated_watts", "panel_installed", "panel_tilt_deg", "panel_azimuth_deg",
        "system_efficiency", "current_load_w", "battery_soc", "ready", "status",
    ]:
        point_field(summary, key, forecast.get(key))
    records.append(summary)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=records)


def write_delta_forecast(write_api, forecast: Dict[str, Any]) -> None:
    """Write DELTA-specific weather forecast, forecast summary, and daily records."""
    records = []
    serial = str(forecast.get("serial") or DELTA_SERIAL or "auto")
    for point_data in forecast["points"]:
        point = (
            Point("ecoflow_delta_solar_forecast")
            .tag("serial", serial)
            .tag("device_type", "delta3max")
            .tag("provider", "open_meteo")
            .time(int(point_data["ts"]), WritePrecision.S)
        )
        for key in (
            "expected_power_w",
            "expected_solar_1_power_w",
            "expected_solar_2_power_w",
            "gti_wm2",
            "cloud_cover",
            "temperature_f",
            "precip_probability",
            "is_day",
        ):
            point_field(point, key, point_data.get(key))
        records.append(point)

    tz = ZoneInfo(forecast["timezone"])
    for day in forecast["daily"]:
        timestamp = int(local_timestamp(day["date"] + "T12:00", tz))
        point = (
            Point("ecoflow_delta_solar_forecast_daily")
            .tag("serial", serial)
            .tag("device_type", "delta3max")
            .tag("provider", "open_meteo")
            .tag("forecast_date", day["date"])
            .time(timestamp, WritePrecision.S)
        )
        for key in (
            "expected_energy_wh",
            "expected_solar_1_energy_wh",
            "expected_solar_2_energy_wh",
            "sunrise_ts",
            "sunset_ts",
        ):
            point_field(point, key, day.get(key))
        records.append(point)

    summary = (
        Point("ecoflow_delta_forecast_summary")
        .tag("serial", serial)
        .tag("device_type", "delta3max")
        .tag("provider", "open_meteo")
        .time(int(time.time()), WritePrecision.S)
    )
    for key in (
        "forecast_status_code",
        "performance_band",
        "current_expected_power_w",
        "current_expected_solar_1_power_w",
        "current_expected_solar_2_power_w",
        "current_gti_wm2",
        "current_cloud_cover",
        "current_temperature_f",
        "current_precip_probability",
        "forecast_today_wh",
        "forecast_elapsed_today_wh",
        "forecast_remaining_today_wh",
        "forecast_tomorrow_wh",
        "actual_today_wh",
        "actual_solar_1_w",
        "actual_solar_2_w",
        "actual_solar_total_w",
        "performance_score",
        "hours_to_sunset",
        "sunrise_ts",
        "sunset_ts",
        "solar_1_rated_w",
        "solar_2_rated_w",
        "panel_rated_watts",
        "panel_installed",
        "solar_1_connected",
        "solar_2_connected",
        "system_efficiency",
        "ready",
        "status",
    ):
        point_field(summary, key, forecast.get(key))
    records.append(summary)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=records)


def event_engine(write_api, forecast: Dict[str, Any]) -> None:
    global persisted
    today = datetime.now().astimezone().date().isoformat()
    if persisted.get("date") != today:
        write_event(write_api, "solar_forecast_day", "info",
                    f"New forecast day: {forecast['forecast_today_wh']:.0f} Wh expected",
                    forecast["forecast_today_wh"])
        persisted["date"] = today

    if not persisted.get("forecast_ever_ok"):
        write_event(write_api, "forecast_online", "info", "Solar forecast service is online")
        persisted["forecast_ever_ok"] = True

    old_band = persisted.get("performance_band")
    new_band = forecast.get("performance_band")
    if old_band and new_band != old_band and new_band not in ("waiting_for_panel", "insufficient_daylight"):
        level = "warning" if new_band in ("below_target", "poor") else "info"
        score = forecast.get("performance_score")
        message = f"Solar performance changed to {new_band.replace('_', ' ')}"
        if score is not None:
            message += f" ({score:.0f}%)"
        write_event(write_api, "performance_band", level, message, score)
    persisted["performance_band"] = new_band

    predicted = safe_float(forecast.get("predicted_soc_sunset"))
    predicted_band = "unknown" if predicted is None else "critical" if predicted < 10 else "low" if predicted < 25 else "ok"
    old_predicted_band = persisted.get("predicted_soc_band")
    if old_predicted_band and predicted_band != old_predicted_band:
        level = "critical" if predicted_band == "critical" else "warning" if predicted_band == "low" else "info"
        message = f"Predicted sunset battery level changed to {predicted_band}"
        if predicted is not None:
            message += f" ({predicted:.0f}%)"
        write_event(write_api, "predicted_soc_sunset", level, message, predicted)
    persisted["predicted_soc_band"] = predicted_band

    previous_total = safe_float(persisted.get("forecast_today_wh"))
    current_total = safe_float(forecast.get("forecast_today_wh"))
    if previous_total and current_total and abs(current_total - previous_total) / previous_total >= 0.25:
        direction = "increased" if current_total > previous_total else "decreased"
        write_event(write_api, "forecast_change", "info",
                    f"Today's solar forecast {direction} from {previous_total:.0f} Wh to {current_total:.0f} Wh",
                    current_total)
    persisted["forecast_today_wh"] = current_total
    persisted["last_ok"] = time.time()
    persisted["error_active"] = False
    save_state(persisted)


def run_once(client: InfluxDBClient, write_api) -> Dict[str, Any]:
    if not FORECAST_ENABLED:
        raise RuntimeError("Forecast is disabled")
    if abs(LATITUDE) < 0.0001 and abs(LONGITUDE) < 0.0001:
        raise RuntimeError("LATITUDE and LONGITUDE are not configured")

    weather = open_meteo_data()
    victron_forecast: Dict[str, Any] | None = None
    delta_forecast: Dict[str, Any] | None = None
    errors: list[str] = []
    now = time.time()

    # DELTA forecast is intentionally first and independent. A slow legacy
    # Victron query must not prevent DELTA Solar Forecast from being written.
    try:
        delta_forecast = build_delta_forecast(
            weather,
            query_delta_last_values(client),
        )
        write_delta_forecast(write_api, delta_forecast)
        log.info(
            "DELTA forecast updated: actual=%.1f W, expected=%.1f W, today=%.0f Wh",
            float(delta_forecast.get("actual_solar_total_w") or 0.0),
            float(delta_forecast.get("current_expected_power_w") or 0.0),
            float(delta_forecast.get("forecast_today_wh") or 0.0),
        )
    except Exception as exc:
        errors.append(f"DELTA: {exc}")
        log.error("DELTA forecast update failed: %s", exc)

    # Keep the existing Victron forecast path, but do not make it a hard
    # dependency for DELTA forecast data.
    try:
        victron_forecast = build_forecast(weather, query_last_values(client))
        write_forecast(write_api, victron_forecast)
        event_engine(write_api, victron_forecast)
        log.info(
            "Victron forecast updated: %.0f Wh today, %.0f Wh remaining, score=%s",
            float(victron_forecast.get("forecast_today_wh") or 0.0),
            float(victron_forecast.get("forecast_remaining_today_wh") or 0.0),
            victron_forecast.get("performance_score"),
        )
    except Exception as exc:
        errors.append(f"Victron: {exc}")
        log.error("Victron forecast update failed: %s", exc)

    if victron_forecast is None and delta_forecast is None:
        raise RuntimeError("; ".join(errors) or "Both forecast updates failed")

    with state_lock:
        previous_delta = live_state.get("delta_forecast")
        live_state.clear()
        if victron_forecast is not None:
            live_state.update(victron_forecast)
        else:
            live_state.update({
                "ready": True,
                "status": "partial",
                "last_success": now,
                "points": [],
                "daily": [],
            })
        live_state["delta_forecast"] = delta_forecast or previous_delta
        live_state["last_error"] = "; ".join(errors)
        live_state["version"] = VERSION
        live_state["ready"] = True
        live_state["status"] = "partial" if errors else "ok"
        live_state["last_success"] = now

    return {
        "victron": victron_forecast,
        "delta": delta_forecast,
        "partial": bool(errors),
        "errors": errors,
    }


def forecast_loop() -> None:
    global persisted
    client = InfluxDBClient(
        url=INFLUX_URL,
        token=INFLUX_TOKEN,
        org=INFLUX_ORG,
        timeout=INFLUX_QUERY_TIMEOUT_MS,
    )
    write_api = client.write_api(write_options=SYNCHRONOUS)
    retry_delay = FORECAST_REFRESH_MINUTES * 60
    while not stop_event.is_set():
        try:
            result = run_once(client, write_api)
            if result.get("partial"):
                log.warning("Forecast update partially completed: %s", "; ".join(result.get("errors", [])))
            persisted["error_active"] = False
            persisted["last_ok"] = time.time()
            save_state(persisted)
            retry_delay = FORECAST_REFRESH_MINUTES * 60
        except Exception as exc:
            log.error("Forecast update failed: %s", exc)
            with state_lock:
                live_state["ready"] = False
                live_state["status"] = "error"
                live_state["last_error"] = str(exc)
            if not persisted.get("error_active"):
                try:
                    write_event(write_api, "forecast_error", "warning", f"Solar forecast unavailable: {exc}")
                except Exception:
                    pass
            persisted["error_active"] = True
            save_state(persisted)
            # Retry soon after a temporary Influx timeout instead of waiting
            # the full forecast interval.
            retry_delay = min(FORECAST_RETRY_SECONDS, FORECAST_REFRESH_MINUTES * 60)
        stop_event.wait(retry_delay)
    client.close()


@app.route("/api/forecast")
def api_forecast():
    with state_lock:
        return jsonify(dict(live_state))


@app.route("/api/health")
def api_health():
    with state_lock:
        age = time.time() - float(live_state.get("last_success") or 0)
        ok = bool(live_state.get("ready")) and age < FORECAST_REFRESH_MINUTES * 60 * 3
        return jsonify({
            "status": "ok" if ok else "degraded",
            "ready": bool(live_state.get("ready")),
            "age_seconds": age if live_state.get("last_success") else None,
            "last_error": live_state.get("last_error", ""),
            "version": VERSION,
        })


class ServerThread(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.server = make_server("0.0.0.0", FORECAST_PORT, app, threaded=True)
    def run(self):
        self.server.serve_forever()
    def shutdown(self):
        self.server.shutdown()


def main() -> None:
    if not INFLUX_TOKEN:
        raise SystemExit("INFLUX_TOKEN is required")
    server = ServerThread()
    server.start()
    threading.Thread(target=forecast_loop, daemon=True).start()

    def stop_handler(*_args):
        stop_event.set()
        server.shutdown()

    import signal
    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)
    log.info("Forecast service listening on port %s", FORECAST_PORT)
    while not stop_event.is_set():
        stop_event.wait(1)


if __name__ == "__main__":
    main()
