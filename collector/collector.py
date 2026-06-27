#!/usr/bin/env python3
"""Victron BLE -> InfluxDB collector and live power-flow server."""
from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

import psutil
from flask import Flask, Response, jsonify, request, send_from_directory
from werkzeug.serving import make_server
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

VERSION = "2.1.9"

MPPT_MAC = os.getenv("MPPT_MAC", "").strip().upper()
MPPT_KEY = os.getenv("MPPT_KEY", "")
SHUNT_MAC = os.getenv("SHUNT_MAC", "").strip().upper()
SHUNT_KEY = os.getenv("SHUNT_KEY", "")
VICTRON_BLE_BIN = os.getenv("VICTRON_BLE_BIN", "victron-ble")

INFLUX_URL = os.getenv("INFLUX_URL", "http://127.0.0.1:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "victron")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "solar")

SITE_NAME = os.getenv("SITE_NAME", "solar-pi")
BATTERY_CAPACITY_AH = float(os.getenv("BATTERY_CAPACITY_AH", "60"))
BATTERY_NOMINAL_V = float(os.getenv("BATTERY_NOMINAL_V", "12.8"))
PANEL_RATED_WATTS = float(os.getenv("PANEL_RATED_WATTS", "0"))
SAMPLE_INTERVAL = max(2, int(os.getenv("SAMPLE_INTERVAL", "5")))
STALE_SECONDS = max(15, int(os.getenv("STALE_SECONDS", "35")))
FLOW_PORT = int(os.getenv("FLOW_PORT", "8676"))
LOW_SOC = float(os.getenv("LOW_SOC", "20"))
CRITICAL_SOC = float(os.getenv("CRITICAL_SOC", "10"))
LOW_VOLTAGE = float(os.getenv("LOW_VOLTAGE", "12.0"))
HIGH_PI_TEMP_C = float(os.getenv("HIGH_PI_TEMP_C", "75"))
STATE_FILE = Path(os.getenv("STATE_FILE", "/var/lib/victron-solar/energy-state.json"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("victron-collector")
app = Flask(__name__)
DASHBOARD_DIR = Path(__file__).resolve().parent / "standalone"


def safe_float(value: Any) -> Optional[float]:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def first(payload: Dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if payload.get(key) is not None:
            return payload[key]
    return None


def normalize_soc(value: Any) -> Optional[float]:
    value = safe_float(value)
    if value is None:
        return None
    if value > 1000:
        value /= 100.0
    elif value > 100:
        value /= 10.0
    return max(0.0, min(100.0, value))


def read_pi_temp() -> Optional[float]:
    for path in (Path('/sys/class/thermal/thermal_zone0/temp'), Path('/sys/devices/virtual/thermal/thermal_zone0/temp')):
        try:
            return float(path.read_text().strip()) / 1000.0
        except Exception:
            pass
    return None


def throttled_status() -> str:
    try:
        output = subprocess.check_output(['vcgencmd', 'get_throttled'], text=True, timeout=2).strip()
        return output.split('=', 1)[-1]
    except Exception:
        return 'unknown'


def decode_throttled(raw: str) -> Dict[str, Any]:
    """Decode Raspberry Pi get_throttled bit flags into dashboard-friendly fields."""
    try:
        value = int(str(raw), 16)
    except (TypeError, ValueError):
        return {
            'throttled_code': str(raw),
            'under_voltage_now': False,
            'frequency_capped_now': False,
            'throttled_now': False,
            'soft_temp_limit_now': False,
            'under_voltage_seen': False,
            'frequency_capped_seen': False,
            'throttled_seen': False,
            'soft_temp_limit_seen': False,
            'power_health_ok': False,
            'power_health_text': 'Unknown',
        }
    decoded = {
        'throttled_code': f'0x{value:x}',
        'under_voltage_now': bool(value & (1 << 0)),
        'frequency_capped_now': bool(value & (1 << 1)),
        'throttled_now': bool(value & (1 << 2)),
        'soft_temp_limit_now': bool(value & (1 << 3)),
        'under_voltage_seen': bool(value & (1 << 16)),
        'frequency_capped_seen': bool(value & (1 << 17)),
        'throttled_seen': bool(value & (1 << 18)),
        'soft_temp_limit_seen': bool(value & (1 << 19)),
    }
    current = []
    if decoded['under_voltage_now']:
        current.append('Undervoltage')
    if decoded['frequency_capped_now']:
        current.append('Frequency capped')
    if decoded['throttled_now']:
        current.append('Throttled')
    if decoded['soft_temp_limit_now']:
        current.append('Temperature limited')
    decoded['power_health_ok'] = not current
    decoded['power_health_text'] = 'Healthy' if not current else ', '.join(current)
    return decoded


@dataclass
class SharedState:
    lock: threading.RLock = field(default_factory=threading.RLock)
    mppt: Dict[str, Any] = field(default_factory=dict)
    shunt: Dict[str, Any] = field(default_factory=dict)
    system: Dict[str, Any] = field(default_factory=dict)
    derived: Dict[str, Any] = field(default_factory=dict)
    collector_running: bool = False
    collector_restarts: int = 0
    last_influx_write: float = 0.0
    last_influx_error: str = ''
    started_at: float = field(default_factory=time.time)
    last_event_state: Dict[str, Any] = field(default_factory=dict)

state = SharedState()
stop_event = threading.Event()


class EnergyIntegrator:
    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.RLock()
        self.data = {
            'date': datetime.now().astimezone().date().isoformat(),
            'solar_today_wh': 0.0,
            'load_today_wh': 0.0,
            'battery_charge_today_wh': 0.0,
            'battery_discharge_today_wh': 0.0,
            'solar_lifetime_wh': 0.0,
            'load_lifetime_wh': 0.0,
            'battery_charge_lifetime_wh': 0.0,
            'battery_discharge_lifetime_wh': 0.0,
        }
        self.last_sample_time = time.time()
        self.last_save_time = 0.0
        self.load()

    def load(self) -> None:
        try:
            saved = json.loads(self.path.read_text())
            for key in self.data:
                if key in saved:
                    self.data[key] = saved[key]
        except FileNotFoundError:
            pass
        except Exception:
            log.exception('Unable to load energy state')
        self._roll_date_if_needed()

    def _roll_date_if_needed(self) -> None:
        today = datetime.now().astimezone().date().isoformat()
        if self.data.get('date') != today:
            self.data['date'] = today
            for key in ('solar_today_wh', 'load_today_wh', 'battery_charge_today_wh', 'battery_discharge_today_wh'):
                self.data[key] = 0.0

    def update(self, solar_w: float, load_w: float, battery_w: float) -> Dict[str, Any]:
        now = time.time()
        with self.lock:
            self._roll_date_if_needed()
            dt = min(max(0.0, now - self.last_sample_time), SAMPLE_INTERVAL * 4) / 3600.0
            self.last_sample_time = now
            increments = {
                'solar': max(0.0, solar_w) * dt,
                'load': max(0.0, load_w) * dt,
                'battery_charge': max(0.0, battery_w) * dt,
                'battery_discharge': max(0.0, -battery_w) * dt,
            }
            for name, amount in increments.items():
                self.data[f'{name}_today_wh'] += amount
                self.data[f'{name}_lifetime_wh'] += amount
            if now - self.last_save_time >= 60:
                self.save()
            return dict(self.data)

    def save(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temp = self.path.with_suffix('.tmp')
            temp.write_text(json.dumps(self.data, indent=2))
            temp.replace(self.path)
            self.last_save_time = time.time()
        except Exception:
            log.exception('Unable to save energy state')


energy = EnergyIntegrator(STATE_FILE)


def device_fresh(device: Dict[str, Any]) -> bool:
    last_seen = safe_float(device.get('last_seen'))
    return bool(last_seen and time.time() - last_seen <= STALE_SECONDS)


def normalize_packet(packet: Dict[str, Any]) -> None:
    address = str(packet.get('address', '')).upper()
    payload = packet.get('payload') or {}
    now = time.time()
    base = {
        'name': packet.get('name'),
        'address': address,
        'rssi': safe_float(packet.get('rssi')),
        'last_seen': now,
        'model_name': payload.get('model_name'),
        'raw': payload,
    }
    with state.lock:
        if address == SHUNT_MAC:
            voltage = safe_float(first(payload, 'voltage', 'battery_voltage'))
            current = safe_float(first(payload, 'current', 'battery_current'))
            power = voltage * current if voltage is not None and current is not None else None
            state.shunt = {
                **base,
                'voltage': voltage,
                'current': current,
                'power': power,
                'soc': normalize_soc(first(payload, 'state_of_charge', 'soc', 'battery_soc')),
                'consumed_ah': safe_float(first(payload, 'consumed_amp_hours', 'consumed_ah')),
                'remaining_minutes': safe_float(first(payload, 'remaining_mins', 'remaining_minutes', 'time_to_go')),
                'alarm': str(payload.get('alarm', 'unknown')),
                'aux_mode': str(payload.get('aux_mode', 'unknown')),
            }
        elif address == MPPT_MAC:
            state.mppt = {
                **base,
                'battery_voltage': safe_float(payload.get('battery_voltage')),
                'charge_current': safe_float(first(payload, 'battery_charging_current', 'charge_current')),
                'solar_power': safe_float(first(payload, 'solar_power', 'pv_power')),
                'panel_voltage': safe_float(first(payload, 'panel_voltage', 'solar_voltage', 'pv_voltage')),
                'yield_today': safe_float(payload.get('yield_today')),
                'external_device_load': safe_float(payload.get('external_device_load')),
                'charge_state': str(payload.get('charge_state', 'unknown')),
                'charger_error': str(payload.get('charger_error', 'unknown')),
            }
        else:
            return


def calculate_derived() -> Dict[str, Any]:
    with state.lock:
        shunt = dict(state.shunt)
        mppt = dict(state.mppt)
    battery_w = safe_float(shunt.get('power')) or 0.0
    solar_w = safe_float(mppt.get('solar_power')) or 0.0
    load_w = max(0.0, solar_w - battery_w)
    charge_w = max(0.0, battery_w)
    discharge_w = max(0.0, -battery_w)
    solar_to_battery_w = min(solar_w, charge_w)
    solar_to_load_w = min(solar_w, load_w)
    battery_to_load_w = max(0.0, load_w - solar_to_load_w)
    soc = safe_float(shunt.get('soc'))
    remaining_wh = None if soc is None else BATTERY_CAPACITY_AH * BATTERY_NOMINAL_V * soc / 100.0
    runtime_minutes = safe_float(shunt.get('remaining_minutes'))
    if runtime_minutes is None and remaining_wh is not None and load_w > 0.2 and battery_w < -0.2:
        runtime_minutes = remaining_wh / load_w * 60.0
    remaining_ah = None if soc is None else BATTERY_CAPACITY_AH * soc / 100.0
    used_ah = None if remaining_ah is None else max(0.0, BATTERY_CAPACITY_AH - remaining_ah)
    current = safe_float(shunt.get('current')) or 0.0
    c_rate = current / BATTERY_CAPACITY_AH if BATTERY_CAPACITY_AH > 0 else None
    charge_rate_pct_hr = current / BATTERY_CAPACITY_AH * 100.0 if BATTERY_CAPACITY_AH > 0 else None
    time_to_empty_minutes = runtime_minutes if battery_w < -0.2 else None
    time_to_full_minutes = None
    if soc is not None and current > 0.05 and BATTERY_CAPACITY_AH > 0:
        time_to_full_minutes = max(0.0, BATTERY_CAPACITY_AH * (100.0 - soc) / 100.0 / current * 60.0)
    mppt_voltage = safe_float(mppt.get('battery_voltage'))
    shunt_voltage = safe_float(shunt.get('voltage'))
    voltage_delta = None if mppt_voltage is None or shunt_voltage is None else shunt_voltage - mppt_voltage
    solar_coverage = None if load_w <= 0.05 else min(100.0, max(0.0, solar_to_load_w / load_w * 100.0))
    battery_coverage = None if load_w <= 0.05 else min(100.0, max(0.0, battery_to_load_w / load_w * 100.0))
    solar_surplus = max(0.0, solar_w - load_w)
    power_balance_error = load_w - (solar_w - battery_w)
    solar_self_consumption = None if solar_w <= 0.05 else min(100.0, max(0.0, solar_to_load_w / solar_w * 100.0))
    solar_storage_share = None if solar_w <= 0.05 else min(100.0, max(0.0, solar_to_battery_w / solar_w * 100.0))
    load_to_panel_ratio = None if PANEL_RATED_WATTS <= 0 else min(999.0, max(0.0, load_w / PANEL_RATED_WATTS * 100.0))
    if solar_w > 1.0 and battery_w > 1.0:
        operating_mode = 'solar_surplus'
        operating_mode_code = 4.0
    elif solar_w > 1.0 and battery_w < -1.0:
        operating_mode = 'solar_assist'
        operating_mode_code = 3.0
    elif solar_w > 1.0:
        operating_mode = 'solar_balanced'
        operating_mode_code = 2.0
    elif load_w <= 1.0:
        operating_mode = 'standby'
        operating_mode_code = 0.0
    elif battery_w < -0.2:
        operating_mode = 'battery_only'
        operating_mode_code = 1.0
    else:
        operating_mode = 'idle'
        operating_mode_code = 0.5
    result = {
        'battery_power': battery_w,
        'solar_power': solar_w,
        'system_load': load_w,
        'battery_charge_power': charge_w,
        'battery_discharge_power': discharge_w,
        'solar_to_battery': solar_to_battery_w,
        'solar_to_load': solar_to_load_w,
        'battery_to_load': battery_to_load_w,
        'remaining_energy_wh': remaining_wh,
        'runtime_minutes': runtime_minutes,
        'battery_direction': 'charging' if battery_w > 0.2 else 'discharging' if battery_w < -0.2 else 'idle',
        'panel_utilization': None if PANEL_RATED_WATTS <= 0 else min(200.0, max(0.0, solar_w / PANEL_RATED_WATTS * 100.0)),
        'panel_configured': PANEL_RATED_WATTS > 0,
        'solar_available': solar_w > 0.2,
        'remaining_ah': remaining_ah,
        'used_ah': used_ah,
        'battery_c_rate': c_rate,
        'battery_rate_percent_per_hour': charge_rate_pct_hr,
        'time_to_empty_minutes': time_to_empty_minutes,
        'time_to_full_minutes': time_to_full_minutes,
        'battery_mppt_voltage_delta': voltage_delta,
        'solar_coverage_percent': solar_coverage,
        'battery_coverage_percent': battery_coverage,
        'solar_surplus_power': solar_surplus,
        'power_balance_error': power_balance_error,
        'solar_self_consumption_percent': solar_self_consumption,
        'solar_storage_share_percent': solar_storage_share,
        'load_to_panel_ratio_percent': load_to_panel_ratio,
        'operating_mode': operating_mode,
        'operating_mode_code': operating_mode_code,
    }
    with state.lock:
        state.derived = result
    return result


def system_metrics_loop() -> None:
    psutil.cpu_percent(None)
    while not stop_event.is_set():
        try:
            temp_c = read_pi_temp()
            disk = psutil.disk_usage('/')
            vm = psutil.virtual_memory()
            swap = psutil.swap_memory()
            raw_throttled = throttled_status()
            throttle = decode_throttled(raw_throttled)
            proc = psutil.Process()
            with state.lock:
                state.system = {
                    'pi_temp_c': temp_c,
                    'pi_temp_f': None if temp_c is None else temp_c * 9 / 5 + 32,
                    'cpu_percent': psutil.cpu_percent(None),
                    'cpu_count': psutil.cpu_count() or 0,
                    'memory_percent': vm.percent,
                    'memory_used_mb': vm.used / 1024**2,
                    'memory_available_mb': vm.available / 1024**2,
                    'swap_percent': swap.percent,
                    'disk_percent': disk.percent,
                    'disk_free_gb': disk.free / 1024**3,
                    'load_1m': os.getloadavg()[0],
                    'load_5m': os.getloadavg()[1],
                    'load_15m': os.getloadavg()[2],
                    'uptime_seconds': time.time() - psutil.boot_time(),
                    'collector_uptime_seconds': time.time() - state.started_at,
                    'collector_memory_mb': proc.memory_info().rss / 1024**2,
                    'collector_threads': proc.num_threads(),
                    'throttled': raw_throttled,
                    **throttle,
                    'updated_at': time.time(),
                }
        except Exception:
            log.exception('System metrics failed')
        stop_event.wait(5)


def resolve_ble_binary() -> str:
    if Path(VICTRON_BLE_BIN).is_file():
        return VICTRON_BLE_BIN
    found = shutil.which(VICTRON_BLE_BIN)
    if found:
        return found
    raise FileNotFoundError(f'victron-ble executable not found: {VICTRON_BLE_BIN}')


def ble_collector_loop() -> None:
    backoff = 2
    while not stop_event.is_set():
        process = None
        try:
            binary = resolve_ble_binary()
            if not MPPT_MAC or not MPPT_KEY or not SHUNT_MAC or not SHUNT_KEY:
                raise RuntimeError('MPPT_MAC, MPPT_KEY, SHUNT_MAC, and SHUNT_KEY are required')
            command = [binary, 'read', f'{MPPT_MAC}@{MPPT_KEY}', f'{SHUNT_MAC}@{SHUNT_KEY}']
            log.info('Starting BLE reader for %s and %s', MPPT_MAC, SHUNT_MAC)
            process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
            with state.lock:
                state.collector_running = True
            def stderr_loop() -> None:
                if process and process.stderr:
                    for line in process.stderr:
                        if line.strip():
                            log.info('victron-ble: %s', line.strip())
            threading.Thread(target=stderr_loop, daemon=True).start()
            assert process.stdout
            for line in process.stdout:
                if stop_event.is_set():
                    break
                line = line.strip()
                if not line.startswith('{'):
                    continue
                try:
                    normalize_packet(json.loads(line))
                    backoff = 2
                except json.JSONDecodeError:
                    log.warning('Invalid JSON from victron-ble: %s', line[:250])
                except Exception:
                    log.exception('Unable to process BLE packet')
            if stop_event.is_set():
                break
            rc = process.wait()
            raise RuntimeError(f'victron-ble exited with status {rc}')
        except Exception as exc:
            with state.lock:
                state.collector_running = False
                state.collector_restarts += 1
            log.error('BLE collector stopped: %s; retrying in %ss', exc, backoff)
            stop_event.wait(backoff)
            backoff = min(30, backoff * 2)
        finally:
            if process and process.poll() is None:
                process.terminate()


def add_field(point: Point, name: str, value: Any) -> Point:
    if value is None:
        return point
    if isinstance(value, bool):
        return point.field(name, value)
    if isinstance(value, (int, float)):
        return point.field(name, float(value))
    return point.field(name, str(value))


def write_event(write_api, code: str, level: str, message: str, value: Any = None) -> None:
    point = Point('system_event').tag('site', SITE_NAME).tag('code', code).tag('level', level).field('message', message).field('event_value', 1.0).time(int(time.time()), WritePrecision.S)
    if value is not None:
        if isinstance(value, (int, float)):
            point.field('value_num', float(value))
        point.field('value_text', str(value))
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)


def emit_state_events(write_api, snapshot: Dict[str, Any]) -> None:
    soc = safe_float(snapshot.get('battery_soc'))
    voltage = safe_float(snapshot.get('battery_voltage'))
    pi_temp = safe_float(snapshot.get('pi_temp_c'))
    soc_level = 'unknown' if soc is None else 'critical' if soc <= CRITICAL_SOC else 'low' if soc <= LOW_SOC else 'ok'
    checks = {
        'shunt_online': snapshot['shunt_online'],
        'mppt_online': snapshot['mppt_online'],
        'charge_state': snapshot.get('charge_state'),
        'mppt_error': snapshot.get('charger_error'),
        'shunt_alarm': snapshot.get('shunt_alarm'),
        'soc_level': soc_level,
        'battery_voltage_low': bool(voltage is not None and voltage <= LOW_VOLTAGE),
        'pi_temperature_high': bool(pi_temp is not None and pi_temp >= HIGH_PI_TEMP_C),
        'pi_under_voltage': bool(snapshot.get('under_voltage_now')),
        'pi_throttled': bool(snapshot.get('throttled_now')),
        'solar_status': 'producing' if (safe_float(snapshot.get('solar_power')) or 0.0) > 1.0 else 'idle',
        'battery_direction': snapshot.get('battery_direction', 'unknown'),
        'operating_mode': snapshot.get('operating_mode', 'unknown'),
        'battery_full': bool(soc is not None and soc >= 99.5),
    }
    with state.lock:
        previous = dict(state.last_event_state)
        state.last_event_state = dict(checks)
    for key, value in checks.items():
        if key in previous and previous[key] != value:
            warning = (
                (key.endswith('online') and not value)
                or (key == 'mppt_error' and value not in ('no_error', 'unknown'))
                or (key == 'shunt_alarm' and value not in ('no_alarm', 'unknown'))
                or (key == 'soc_level' and value in ('low', 'critical'))
                or (key in ('battery_voltage_low', 'pi_temperature_high', 'pi_under_voltage', 'pi_throttled') and value)
            )
            level = 'critical' if key == 'soc_level' and value == 'critical' else 'warning' if warning else 'info'
            write_event(write_api, key, level, f'{key.replace("_", " ")} changed to {value}', value)


def influx_writer_loop() -> None:
    client = None
    write_api = None
    while not stop_event.is_set():
        try:
            if not INFLUX_TOKEN:
                raise RuntimeError('INFLUX_TOKEN is not configured')
            if client is None:
                client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)
                write_api = client.write_api(write_options=SYNCHRONOUS)
                if not client.ping():
                    raise RuntimeError('InfluxDB is not ready')
                log.info('Connected to InfluxDB at %s', INFLUX_URL)
                if not state.last_event_state:
                    write_event(write_api, 'collector_started', 'info', f'Victron collector {VERSION} started')

            derived = calculate_derived()
            with state.lock:
                shunt = dict(state.shunt)
                mppt = dict(state.mppt)
                system = dict(state.system)
                running = state.collector_running
                restarts = state.collector_restarts
            now = time.time()
            shunt_online = device_fresh(shunt)
            mppt_online = device_fresh(mppt)
            if shunt_online and mppt_online:
                counters = energy.update(derived['solar_power'], derived['system_load'], derived['battery_power'])
            else:
                with energy.lock:
                    counters = dict(energy.data)

            fields = {
                'battery_voltage': shunt.get('voltage'),
                'battery_current': shunt.get('current'),
                'battery_power': derived.get('battery_power'),
                'battery_soc': shunt.get('soc'),
                'battery_consumed_ah': shunt.get('consumed_ah'),
                'battery_remaining_minutes': shunt.get('remaining_minutes'),
                'battery_remaining_wh': derived.get('remaining_energy_wh'),
                'runtime_minutes': derived.get('runtime_minutes'),
                'solar_power': derived.get('solar_power'),
                'system_load': derived.get('system_load'),
                'battery_charge_power': derived.get('battery_charge_power'),
                'battery_discharge_power': derived.get('battery_discharge_power'),
                'solar_to_load': derived.get('solar_to_load'),
                'solar_to_battery': derived.get('solar_to_battery'),
                'battery_to_load': derived.get('battery_to_load'),
                'mppt_battery_voltage': mppt.get('battery_voltage'),
                'mppt_charge_current': mppt.get('charge_current'),
                'mppt_panel_voltage': mppt.get('panel_voltage'),
                'mppt_yield_today': mppt.get('yield_today'),
                'mppt_external_load': mppt.get('external_device_load'),
                'charge_state': mppt.get('charge_state', 'unknown'),
                'charger_error': mppt.get('charger_error', 'unknown'),
                'shunt_alarm': shunt.get('alarm', 'unknown'),
                'battery_direction': derived.get('battery_direction'),
                'panel_utilization': derived.get('panel_utilization'),
                'panel_configured': derived.get('panel_configured'),
                'solar_available': derived.get('solar_available'),
                'battery_remaining_ah': derived.get('remaining_ah'),
                'battery_used_ah': derived.get('used_ah'),
                'battery_c_rate': derived.get('battery_c_rate'),
                'battery_rate_percent_per_hour': derived.get('battery_rate_percent_per_hour'),
                'time_to_empty_minutes': derived.get('time_to_empty_minutes'),
                'time_to_full_minutes': derived.get('time_to_full_minutes'),
                'battery_mppt_voltage_delta': derived.get('battery_mppt_voltage_delta'),
                'solar_coverage_percent': derived.get('solar_coverage_percent'),
                'battery_coverage_percent': derived.get('battery_coverage_percent'),
                'solar_surplus_power': derived.get('solar_surplus_power'),
                'power_balance_error': derived.get('power_balance_error'),
                'solar_self_consumption_percent': derived.get('solar_self_consumption_percent'),
                'solar_storage_share_percent': derived.get('solar_storage_share_percent'),
                'load_to_panel_ratio_percent': derived.get('load_to_panel_ratio_percent'),
                'operating_mode': derived.get('operating_mode'),
                'operating_mode_code': derived.get('operating_mode_code'),
                'shunt_age_seconds': None if not shunt.get('last_seen') else max(0.0, now - shunt['last_seen']),
                'mppt_age_seconds': None if not mppt.get('last_seen') else max(0.0, now - mppt['last_seen']),
                'collector_uptime_seconds': now - state.started_at,
                'influx_write_age_seconds': 0.0 if not state.last_influx_write else max(0.0, now - state.last_influx_write),
                'shunt_model': shunt.get('model_name'),
                'mppt_model': mppt.get('model_name'),
                'shunt_rssi': shunt.get('rssi'),
                'mppt_rssi': mppt.get('rssi'),
                'shunt_online': shunt_online,
                'mppt_online': mppt_online,
                'collector_running': running,
                'collector_restarts': restarts,
                'battery_capacity_ah': BATTERY_CAPACITY_AH,
                'battery_nominal_v': BATTERY_NOMINAL_V,
                'panel_rated_watts': PANEL_RATED_WATTS,
                **counters,
                'net_energy_today_wh': counters.get('solar_today_wh', 0.0) - counters.get('load_today_wh', 0.0),
                'battery_net_today_wh': counters.get('battery_charge_today_wh', 0.0) - counters.get('battery_discharge_today_wh', 0.0),
                'battery_throughput_lifetime_wh': counters.get('battery_charge_lifetime_wh', 0.0) + counters.get('battery_discharge_lifetime_wh', 0.0),
                'equivalent_full_cycles': counters.get('battery_discharge_lifetime_wh', 0.0) / (BATTERY_CAPACITY_AH * BATTERY_NOMINAL_V) if BATTERY_CAPACITY_AH > 0 and BATTERY_NOMINAL_V > 0 else None,
                'solar_load_ratio_today_percent': min(999.0, counters.get('solar_today_wh', 0.0) / counters.get('load_today_wh', 0.0) * 100.0) if counters.get('load_today_wh', 0.0) > 0.01 else None,
            }
            point = Point('solar_system').tag('site', SITE_NAME).tag('source', 'victron_ble').time(int(now), WritePrecision.S)
            for name, value in fields.items():
                add_field(point, name, value)

            health = Point('pi_health').tag('site', SITE_NAME).time(int(now), WritePrecision.S)
            for name, value in system.items():
                add_field(health, name, value)

            assert write_api is not None
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=[point, health])
            snapshot = {
                **fields,
                'battery_soc': shunt.get('soc'),
                'battery_voltage': shunt.get('voltage'),
                'pi_temp_c': system.get('pi_temp_c'),
                'under_voltage_now': system.get('under_voltage_now'),
                'throttled_now': system.get('throttled_now'),
                'shunt_online': shunt_online,
                'mppt_online': mppt_online,
                'solar_power': derived.get('solar_power'),
                'battery_direction': derived.get('battery_direction'),
            }
            emit_state_events(write_api, snapshot)
            with state.lock:
                state.last_influx_write = now
                state.last_influx_error = ''
        except Exception as exc:
            log.error('InfluxDB write failed: %s', exc)
            with state.lock:
                state.last_influx_error = str(exc)
            if client:
                try:
                    client.close()
                except Exception:
                    pass
            client = None
            write_api = None
        stop_event.wait(SAMPLE_INTERVAL)
    energy.save()
    if client:
        client.close()


def live_snapshot() -> Dict[str, Any]:
    derived = calculate_derived()
    with state.lock:
        shunt = dict(state.shunt)
        mppt = dict(state.mppt)
        system = dict(state.system)
        running = state.collector_running
        restarts = state.collector_restarts
        last_write = state.last_influx_write
        last_error = state.last_influx_error
    with energy.lock:
        counters = dict(energy.data)
    shunt_age = None if not shunt.get('last_seen') else time.time() - shunt['last_seen']
    mppt_age = None if not mppt.get('last_seen') else time.time() - mppt['last_seen']
    return {
        'version': VERSION,
        'timestamp': time.time(),
        'site': SITE_NAME,
        'battery_capacity_ah': BATTERY_CAPACITY_AH,
        'battery_nominal_v': BATTERY_NOMINAL_V,
        'panel_rated_watts': PANEL_RATED_WATTS,
        'battery_voltage': shunt.get('voltage'),
        'battery_current': shunt.get('current'),
        'battery_soc': shunt.get('soc'),
        'battery_power': derived.get('battery_power'),
        'battery_direction': derived.get('battery_direction'),
        'remaining_energy_wh': derived.get('remaining_energy_wh'),
        'remaining_ah': derived.get('remaining_ah'),
        'used_ah': derived.get('used_ah'),
        'battery_c_rate': derived.get('battery_c_rate'),
        'battery_rate_percent_per_hour': derived.get('battery_rate_percent_per_hour'),
        'runtime_minutes': derived.get('runtime_minutes'),
        'time_to_empty_minutes': derived.get('time_to_empty_minutes'),
        'time_to_full_minutes': derived.get('time_to_full_minutes'),
        'solar_power': derived.get('solar_power'),
        'system_load': derived.get('system_load'),
        'solar_to_load': derived.get('solar_to_load'),
        'solar_to_battery': derived.get('solar_to_battery'),
        'battery_to_load': derived.get('battery_to_load'),
        'solar_coverage_percent': derived.get('solar_coverage_percent'),
        'battery_coverage_percent': derived.get('battery_coverage_percent'),
        'solar_surplus_power': derived.get('solar_surplus_power'),
        'power_balance_error': derived.get('power_balance_error'),
        'solar_self_consumption_percent': derived.get('solar_self_consumption_percent'),
        'solar_storage_share_percent': derived.get('solar_storage_share_percent'),
        'load_to_panel_ratio_percent': derived.get('load_to_panel_ratio_percent'),
        'operating_mode': derived.get('operating_mode'),
        'operating_mode_code': derived.get('operating_mode_code'),
        'battery_mppt_voltage_delta': derived.get('battery_mppt_voltage_delta'),
        'panel_configured': derived.get('panel_configured'),
        'solar_available': derived.get('solar_available'),
        'charge_state': mppt.get('charge_state', 'unknown'),
        'charger_error': mppt.get('charger_error', 'unknown'),
        'shunt_alarm': shunt.get('alarm', 'unknown'),
        'mppt_charge_current': mppt.get('charge_current'),
        'mppt_panel_voltage': mppt.get('panel_voltage'),
        'mppt_yield_today': mppt.get('yield_today'),
        'shunt_rssi': shunt.get('rssi'),
        'mppt_rssi': mppt.get('rssi'),
        'shunt_online': device_fresh(shunt),
        'mppt_online': device_fresh(mppt),
        'shunt_age_seconds': shunt_age,
        'mppt_age_seconds': mppt_age,
        'collector_running': running,
        'collector_restarts': restarts,
        'last_influx_write': last_write,
        'last_influx_error': last_error,
        'last_influx_write_age_seconds': None if not last_write else max(0.0, time.time() - last_write),
        'system': system,
        'energy': {
            **counters,
            'net_energy_today_wh': counters.get('solar_today_wh', 0.0) - counters.get('load_today_wh', 0.0),
            'battery_net_today_wh': counters.get('battery_charge_today_wh', 0.0) - counters.get('battery_discharge_today_wh', 0.0),
            'battery_throughput_lifetime_wh': counters.get('battery_charge_lifetime_wh', 0.0) + counters.get('battery_discharge_lifetime_wh', 0.0),
            'equivalent_full_cycles': counters.get('battery_discharge_lifetime_wh', 0.0) / (BATTERY_CAPACITY_AH * BATTERY_NOMINAL_V) if BATTERY_CAPACITY_AH > 0 and BATTERY_NOMINAL_V > 0 else None,
        },
    }


FLOW_HTML = r"""<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<style>
:root{--bg:#0b1420;--panel:#142334;--panel2:#102030;--text:#f1f7ff;--muted:#91a9bf;--solar:#f6c744;--load:#4aa8ff;--battery:#52dc91;--off:#40536a;--bad:#ff6478;--warn:#ffb84d}
*{box-sizing:border-box}html,body{margin:0;width:100%;height:100%;overflow:hidden;background:transparent;color:var(--text);font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif}
.wrap{height:100%;min-height:330px;padding:7px;display:grid;place-items:center}.board{position:relative;width:100%;height:100%;min-height:325px;border:1px solid rgba(145,169,191,.16);border-radius:22px;background:radial-gradient(circle at 50% 48%,rgba(74,168,255,.08),transparent 32%),linear-gradient(150deg,#0d1825,#132537);overflow:hidden;box-shadow:inset 0 0 45px rgba(0,0,0,.25)}
svg{position:absolute;inset:0;width:100%;height:100%}.base{fill:none;stroke:rgba(145,169,191,.18);stroke-width:7;stroke-linecap:round}.energy{fill:none;stroke-width:5;stroke-linecap:round;stroke-dasharray:9 13;opacity:.12}.energy.active{opacity:1;animation:flow 1.15s linear infinite}.energy.reverse{animation-direction:reverse}@keyframes flow{to{stroke-dashoffset:-44}}.solar-line{stroke:var(--solar)}.load-line{stroke:var(--load)}.battery-line{stroke:var(--battery)}
.node{position:absolute;width:29%;max-width:170px;min-width:108px;height:112px;padding:10px 8px;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;border-radius:22px;border:1px solid rgba(145,169,191,.18);background:linear-gradient(160deg,rgba(25,46,65,.97),rgba(13,27,42,.98));box-shadow:0 15px 28px rgba(0,0,0,.24)}.node .icon{font-size:25px}.node .name{text-transform:uppercase;letter-spacing:1.2px;color:#9fc7e8;font-size:9px;margin-top:3px}.node .value{font-size:24px;font-weight:800;margin-top:4px;white-space:nowrap}.node .sub{font-size:10px;color:var(--muted);margin-top:2px;line-height:1.35}.solar{left:2.5%;top:50%;transform:translateY(-50%)}.mppt{left:50%;top:50%;transform:translate(-50%,-50%)}.load{right:2.5%;top:5%}.battery{right:2.5%;bottom:5%}
.status{position:absolute;left:50%;top:4%;transform:translateX(-50%);max-width:44%;font-size:10px;color:var(--muted);padding:7px 11px;background:rgba(0,0,0,.3);border:1px solid rgba(145,169,191,.12);border-radius:999px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:var(--off);margin-right:6px}.dot.ok{background:var(--battery);box-shadow:0 0 10px var(--battery)}.dot.bad{background:var(--bad)}.dot.warn{background:var(--warn)}
.bottom{position:absolute;left:50%;bottom:3%;transform:translateX(-50%);display:flex;gap:7px;font-size:9px;color:var(--muted)}.chip{padding:5px 8px;border-radius:999px;background:rgba(0,0,0,.26);border:1px solid rgba(145,169,191,.12);white-space:nowrap}
@media(max-width:650px){.node{height:96px;padding:6px 3px}.node .icon{font-size:20px}.node .name{font-size:8px}.node .value{font-size:19px}.node .sub{font-size:9px}.status{top:1.5%;max-width:58%}.load{top:3%}.battery{bottom:3%}.bottom{display:none}}
</style></head><body><div class="wrap"><div class="board">
<div class="status"><i id="connectionDot" class="dot"></i><span id="connectionStatus">Waiting for Victron Bluetooth…</span></div>
<svg viewBox="0 0 820 430" preserveAspectRatio="none">
<path class="base" d="M150 215 L335 215"/><path id="solarLine" class="energy solar-line" d="M150 215 L335 215"/>
<path class="base" d="M485 215 L575 215 L575 105 L670 105"/><path id="loadLine" class="energy load-line" d="M485 215 L575 215 L575 105 L670 105"/>
<path class="base" d="M485 215 L575 215 L575 325 L670 325"/><path id="batteryLine" class="energy battery-line" d="M485 215 L575 215 L575 325 L670 325"/>
</svg>
<div class="node solar"><div class="icon">☀️</div><div class="name">Solar Array</div><div class="value" id="solarValue">-- W</div><div class="sub" id="pvValue">No panel configured</div></div>
<div class="node mppt"><div class="icon">⚡</div><div class="name">SmartSolar MPPT</div><div class="value" id="mpptState">--</div><div class="sub" id="chargeValue">-- A charging</div></div>
<div class="node load"><div class="icon">🏠</div><div class="name">System Load</div><div class="value" id="loadValue">-- W</div><div class="sub" id="loadSub">Total connected load</div></div>
<div class="node battery"><div class="icon">🔋</div><div class="name">60Ah Battery</div><div class="value" id="socValue">--%</div><div class="sub" id="batteryValue">-- V · -- W</div></div>
<div class="bottom"><span class="chip" id="runtimeChip">Runtime --</span><span class="chip" id="signalChip">BLE --</span></div>
</div></div>
<script>
const el=id=>document.getElementById(id);const n=(v,d=0)=>v===null||v===undefined||isNaN(Number(v))?'--':Number(v).toFixed(d);const t=s=>String(s||'unknown').replaceAll('_',' ').replace(/\b\w/g,c=>c.toUpperCase());
const duration=m=>{if(m===null||m===undefined||isNaN(Number(m)))return '--';m=Math.max(0,Number(m));const d=Math.floor(m/1440),h=Math.floor((m%1440)/60),mm=Math.round(m%60);return d?`${d}d ${h}h`:h?`${h}h ${mm}m`:`${mm}m`};
async function update(){try{const d=await fetch('/api/live',{cache:'no-store'}).then(r=>r.json());
 el('solarValue').textContent=n(d.solar_power,0)+' W';el('loadValue').textContent=n(d.system_load,1)+' W';el('socValue').textContent=(d.battery_soc==null?'--':n(d.battery_soc,0))+'%';
 el('batteryValue').textContent=n(d.battery_voltage,2)+' V · '+n(d.battery_power,1)+' W';el('mpptState').textContent=t(d.charge_state);el('chargeValue').textContent=n(d.mppt_charge_current,2)+' A charging';
 el('pvValue').textContent=!d.panel_configured?'No panel configured':d.mppt_panel_voltage==null?'PV voltage unavailable':n(d.mppt_panel_voltage,2)+' V panel';
 el('solarLine').classList.toggle('active',Number(d.solar_power)>0.2);el('loadLine').classList.toggle('active',Number(d.system_load)>0.2);el('batteryLine').classList.toggle('active',Math.abs(Number(d.battery_power))>0.2);el('batteryLine').classList.toggle('reverse',Number(d.battery_power)<-0.2);
 el('runtimeChip').textContent='Runtime '+duration(d.runtime_minutes);el('signalChip').textContent='BLE '+n(Math.min(d.shunt_rssi||0,d.mppt_rssi||0),0)+' dBm';
 const ok=d.shunt_online&&d.mppt_online&&d.collector_running;const influxOk=!d.last_influx_error&&d.last_influx_write_age_seconds<30;const dot=el('connectionDot');dot.className='dot '+(ok&&influxOk?'ok':ok?'warn':'bad');
 el('connectionStatus').textContent=!ok?'Degraded · check Bluetooth devices':!influxOk?'Bluetooth live · database write delayed':!d.panel_configured?'Live · no solar panel configured':'Live · SmartShunt and MPPT connected';
 }catch(e){el('connectionDot').className='dot bad';el('connectionStatus').textContent='Collector unavailable'}}update();setInterval(update,2000);
</script></body></html>"""


def query_influx_history(hours: float, fields: list[str]) -> list[dict[str, Any]]:
    hours = min(max(hours, 0.1), 720.0)
    allowed = {
        'solar_power', 'system_load', 'battery_power', 'battery_soc',
        'battery_voltage', 'battery_current', 'battery_remaining_wh',
        'mppt_charge_current', 'solar_to_load', 'solar_to_battery',
        'battery_to_load', 'panel_utilization'
    }
    fields = [f for f in fields if f in allowed] or ['solar_power', 'system_load', 'battery_power']
    every = '30s' if hours <= 6 else '2m' if hours <= 24 else '5m' if hours <= 72 else '15m'
    field_list = ','.join(f'"{f}"' for f in fields)
    query = f"""
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -{hours}h)
  |> filter(fn: (r) => r._measurement == "solar_system")
  |> filter(fn: (r) => contains(value: r._field, set: [{field_list}]))
  |> aggregateWindow(every: {every}, fn: mean, createEmpty: false)
  |> keep(columns: ["_time", "_field", "_value"])
"""
    client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)
    try:
        rows: Dict[float, Dict[str, Any]] = {}
        for table in client.query_api().query(query=query, org=INFLUX_ORG):
            for record in table.records:
                ts = record.get_time().timestamp()
                rows.setdefault(ts, {'ts': ts})[record.get_field()] = record.get_value()
        return [rows[k] for k in sorted(rows)]
    finally:
        client.close()


def query_influx_events(hours: float, limit: int) -> list[dict[str, Any]]:
    hours = min(max(hours, 0.1), 720.0)
    limit = min(max(limit, 1), 500)
    query = f"""
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -{hours}h)
  |> filter(fn: (r) => r._measurement == "system_event")
  |> pivot(rowKey: ["_time", "code", "level"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: {limit})
"""
    client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)
    try:
        events = []
        for table in client.query_api().query(query=query, org=INFLUX_ORG):
            for record in table.records:
                values = dict(record.values)
                dt = record.get_time()
                events.append({
                    'time': dt.isoformat() if dt else None,
                    'ts': dt.timestamp() if dt else None,
                    'code': values.get('code'),
                    'level': values.get('level'),
                    'message': values.get('message'),
                    'value_text': values.get('value_text'),
                    'value_num': values.get('value_num'),
                })
        return events
    finally:
        client.close()


@app.get('/')
def flow_page() -> Response:
    return Response(FLOW_HTML, mimetype='text/html')


@app.get('/dashboards')
def dashboard_suite():
    return send_from_directory(DASHBOARD_DIR, 'index.html')


@app.get('/dashboards/<path:filename>')
def dashboard_asset(filename: str):
    return send_from_directory(DASHBOARD_DIR, filename)


def dashboard_page(filename: str):
    return send_from_directory(DASHBOARD_DIR, filename)


@app.get('/auto')
def auto_page():
    return dashboard_page('auto.html')


@app.get('/mobile')
def mobile_page():
    return dashboard_page('mobile.html')


@app.get('/battery-only')
def battery_page():
    return dashboard_page('battery.html')


@app.get('/solar-live')
def solar_page():
    return dashboard_page('solar.html')


@app.get('/night-watch')
def night_page():
    return dashboard_page('night.html')


@app.get('/forecast-view')
def forecast_page():
    return dashboard_page('forecast.html')


@app.get('/events-view')
def events_page():
    return dashboard_page('events.html')


@app.get('/wallboard')
def wallboard_page():
    return dashboard_page('wallboard.html')


@app.get('/api/history')
def api_history():
    try:
        hours = float(request.args.get('hours', '6'))
        fields = [x.strip() for x in request.args.get('fields', '').split(',') if x.strip()]
        return jsonify({'hours': hours, 'samples': query_influx_history(hours, fields)})
    except Exception as exc:
        log.exception('History query failed')
        return jsonify({'error': str(exc), 'samples': []}), 503


@app.get('/api/events')
def api_events():
    try:
        hours = float(request.args.get('hours', '48'))
        limit = int(request.args.get('limit', '100'))
        return jsonify({'events': query_influx_events(hours, limit)})
    except Exception as exc:
        log.exception('Event query failed')
        return jsonify({'error': str(exc), 'events': []}), 503


@app.get('/api/forecast')
def api_forecast_proxy():
    try:
        with urllib.request.urlopen('http://127.0.0.1:8677/api/forecast', timeout=5) as response:
            return Response(response.read(), mimetype='application/json')
    except Exception as exc:
        return jsonify({'ready': False, 'status': 'unavailable', 'last_error': str(exc)}), 503


@app.get('/api/live')
def api_live():
    return jsonify(live_snapshot())


@app.get('/api/diagnostics')
def diagnostics():
    d = live_snapshot()
    checks = {
        'collector': bool(d.get('collector_running')),
        'smartshunt': bool(d.get('shunt_online')),
        'mppt': bool(d.get('mppt_online')),
        'influx_recent': bool(not d.get('last_influx_error') and d.get('last_influx_write_age_seconds') is not None and d.get('last_influx_write_age_seconds') < SAMPLE_INTERVAL * 4),
        'pi_power': bool(d.get('system', {}).get('power_health_ok')),
        'battery_data': d.get('battery_voltage') is not None and d.get('battery_current') is not None,
    }
    checks['solar_input'] = True if not d.get('panel_configured') else bool(d.get('solar_available') or d.get('charge_state') in ('bulk', 'absorption', 'float', 'storage'))
    return jsonify({'ok': all(checks.values()), 'checks': checks, 'snapshot': d})


@app.get('/health')
def health():
    snapshot = live_snapshot()
    healthy = snapshot['collector_running'] and snapshot['shunt_online'] and snapshot['mppt_online']
    return jsonify({'status': 'ok' if healthy else 'degraded', **snapshot}), 200 if healthy else 503


@app.get('/metrics')
def metrics() -> Response:
    d = live_snapshot()
    lines = [
        f'victron_solar_power_watts {d.get("solar_power") or 0}',
        f'victron_system_load_watts {d.get("system_load") or 0}',
        f'victron_battery_power_watts {d.get("battery_power") or 0}',
        f'victron_battery_voltage_volts {d.get("battery_voltage") or 0}',
        f'victron_battery_current_amps {d.get("battery_current") or 0}',
        f'victron_battery_soc_percent {d.get("battery_soc") or 0}',
        f'victron_shunt_online {1 if d.get("shunt_online") else 0}',
        f'victron_mppt_online {1 if d.get("mppt_online") else 0}',
        f'victron_battery_remaining_ah {d.get("remaining_ah") or 0}',
        f'victron_battery_remaining_wh {d.get("remaining_energy_wh") or 0}',
        f'victron_battery_c_rate {d.get("battery_c_rate") or 0}',
        f'victron_runtime_minutes {d.get("runtime_minutes") or 0}',
        f'victron_solar_coverage_percent {d.get("solar_coverage_percent") or 0}',
        f'victron_influx_write_age_seconds {d.get("last_influx_write_age_seconds") or 0}',
        f'victron_pi_under_voltage {1 if d.get("system", {}).get("under_voltage_now") else 0}',
        f'victron_pi_throttled {1 if d.get("system", {}).get("throttled_now") else 0}',
    ]
    return Response('\n'.join(lines) + '\n', mimetype='text/plain')


def main() -> None:
    server = make_server('0.0.0.0', FLOW_PORT, app, threaded=True)

    def shutdown_handler(signum, frame):
        log.info('Stopping collector')
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown_handler)
    signal.signal(signal.SIGINT, shutdown_handler)
    threads = [
        threading.Thread(target=ble_collector_loop, name='ble', daemon=True),
        threading.Thread(target=influx_writer_loop, name='influx', daemon=True),
        threading.Thread(target=system_metrics_loop, name='system', daemon=True),
    ]
    for thread in threads:
        thread.start()
    log.info('Flow server listening on 0.0.0.0:%s', FLOW_PORT)
    server.serve_forever()
    energy.save()


if __name__ == '__main__':
    main()
