"""Decoding of the MQTT messages pushed by Beem batteries and EnergySwitches.

These helpers are pure functions: they take the topic and the decoded JSON
payload of a message and return normalized values, so that an application
(for example the Home Assistant integration) never has to know the wire
format of the Beem cloud.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .const import EM1DATA_KEYS

# --- Topics ---------------------------------------------------------------


def battery_topic(serial: str) -> str:
    """Topic of the live stream of a battery.

    MQTT topics are case sensitive: the serial is used exactly as the API
    returns it (for example ``RX7000PLUSab12cd34``), never upper-cased.
    ``POST data-stream`` also returns this topic as ``notificationTopic``.
    """
    return f"battery/{str(serial).strip()}/sys/streaming"


def battery_status_topics(serial: str) -> list[str]:
    """Topics of the battery status pushed by the Beem backend.

    ``sys-status`` carries ``isPoweredOn`` and the MPPT voltage, current and
    power (see :func:`parse_battery_status`); ``warnings`` and ``faults``
    carry the active alerts.
    """
    serial = str(serial).strip()
    return [f"backend/battery/{serial}/{name}" for name in ("sys-status", "warnings", "faults")]


def energy_switch_topics(serial: str) -> list[str]:
    """Topics an EnergySwitch publishes on, as subscribed by the Beem app.

    ``brain/<serial>/events/rpc`` carries the measures (and the replies to
    our RPC requests), ``brain/<serial>/online`` the connection state.
    """
    serial = str(serial).strip().lower()
    return [f"brain/{serial}/events/rpc", f"brain/{serial}/online"]


def serial_from_topic(topic: str) -> str | None:
    """Return the serial carried by a Beem topic, as it appears in the topic.

    Handles ``battery/<serial>/...``, ``brain/<serial>/...`` and
    ``backend/battery/<serial>/...``.
    """
    parts = str(topic).split("/")
    if len(parts) >= 3 and parts[0] == "backend" and parts[1] == "battery":
        return parts[2].strip() or None
    if len(parts) >= 2 and parts[0] in ("battery", "brain") and parts[1]:
        return parts[1].strip()
    return None


# --- Shared helpers -------------------------------------------------------


def _to_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def parse_datetime(value: Any) -> datetime | None:
    """Parse the timestamps found in Beem payloads into an aware UTC datetime.

    Accepts ISO 8601 strings (with ``Z`` or an offset), ``YYYY-MM-DD HH:MM:SS``
    strings (assumed UTC), Unix timestamps and datetimes.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), UTC)
        except (OverflowError, OSError, ValueError):
            return None
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            number = _to_float(text)
            if number is None:
                return None
            return parse_datetime(number)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


# --- Batteries ------------------------------------------------------------

# MQTT key -> key used by the REST API / snapshot.
_BATTERY_KEYS = {
    "solar_power": "solarPower",
    "inverter_power": "inverterPower",
    "battery_power": "batteryPower",
    "grid_power": "meterPower",
    "meter_power": "meterPower",
    "soc": "soc",
    "mppt1_power": "mppt1Power",
    "mppt2_power": "mppt2Power",
    "mppt3_power": "mppt3Power",
}
_BATTERY_DATE_KEYS = ("date", "timestamp", "ts")


def parse_battery_message(payload: Any) -> dict[str, Any]:
    """Normalize a ``battery/<SERIAL>/sys/streaming`` payload.

    Returns a dict using the same camelCase keys as the REST API
    (``solarPower``, ``batteryPower``, ``meterPower``, ``inverterPower``,
    ``soc``, ``mppt1Power``...), plus ``date``: the measure time as an aware
    UTC datetime, or ``None`` when the payload carries no usable timestamp.
    Signs follow the Beem app: ``batteryPower`` > 0 when charging,
    ``meterPower`` > 0 when injecting to the grid.
    """
    result: dict[str, Any] = {"date": None}
    if not isinstance(payload, dict):
        return result
    for raw_key, key in _BATTERY_KEYS.items():
        for candidate in (raw_key, key):
            if candidate in payload:
                number = _to_float(payload[candidate])
                if number is not None:
                    result[key] = number
                    break
    for date_key in _BATTERY_DATE_KEYS:
        if payload.get(date_key) is not None:
            result["date"] = parse_datetime(payload[date_key])
            break
    return result


def parse_battery_status(payload: Any) -> dict[str, Any]:
    """Normalize a ``backend/battery/<serial>/sys-status`` payload.

    Returns ``{"isPoweredOn": bool | None, "mppts": {1: {"power": W,
    "voltage": V, "current": A}, ...}}``.
    """
    result: dict[str, Any] = {"isPoweredOn": None, "mppts": {}}
    if not isinstance(payload, dict):
        return result
    if isinstance(payload.get("isPoweredOn"), bool):
        result["isPoweredOn"] = payload["isPoweredOn"]
    for mppt in payload.get("mppts") or []:
        if not isinstance(mppt, dict) or mppt.get("id") is None:
            continue
        values = {
            key: number
            for key in ("power", "voltage", "current")
            if (number := _to_float(mppt.get(key))) is not None
        }
        result["mppts"][mppt["id"]] = values
    return result


def parse_battery_firmwares(payload: Any) -> dict[str, str | None]:
    """Firmware versions from ``GET /batteries/<id>/firmwares/all``.

    Returns ``{"global": currentFirmwareVersion, "<component>": version}``,
    for example ``{"global": "4.4.2", "data-logger": "4.1.2.5", "bms": "1.12"}``.
    A component's version is its ``targetFirmwareVersion``, which is the
    installed version while no upgrade is pending. Missing values are None.
    """
    result: dict[str, str | None] = {"global": None}
    if not isinstance(payload, dict):
        return result
    current = payload.get("currentFirmwareVersion")
    result["global"] = str(current) if current not in (None, "") else None
    for item in payload.get("components") or []:
        if not isinstance(item, dict) or not item.get("component"):
            continue
        version = item.get("targetFirmwareVersion")
        result[str(item["component"])] = str(version) if version not in (None, "") else None
    return result


# --- EnergySwitch ---------------------------------------------------------

# Shelly EM1 / EM1Data key -> canonical key.
ENERGY_SWITCH_KEYS = {
    "act_power": "power",
    "power": "power",
    "aprt_power": "apparent_power",
    "apparent_power": "apparent_power",
    "voltage": "voltage",
    "avg_voltage": "voltage",
    "current": "current",
    "avg_current": "current",
    "freq": "freq",
    "frequency": "freq",
    "pf": "pf",
    "powerfactor": "pf",
    "total_act_energy": "energy_active_total",
    "total_act_ret_energy": "energy_active_returned_total",
    "lag_react_energy": "energy_reactive_lag",
    "lead_react_energy": "energy_reactive_lead",
    "max_act_power": "act_power_max",
    "min_act_power": "act_power_min",
    "max_aprt_power": "apparent_power_max",
    "min_aprt_power": "apparent_power_min",
    "max_voltage": "voltage_max",
    "min_voltage": "voltage_min",
    "max_current": "current_max",
    "min_current": "current_min",
}
# EM1Data "values" rows describe one period (usually 60 s): energies are
# the energy of that period, not the meter totals sent by NotifyStatus.
ENERGY_SWITCH_PERIOD_KEYS = {
    "total_act_energy": "energy_active_period",
    "total_act_ret_energy": "energy_active_returned_period",
    "lag_react_energy": "energy_reactive_lag_period",
    "lead_react_energy": "energy_reactive_lead_period",
    "max_act_power": "act_power_max",
    "min_act_power": "act_power_min",
    "max_aprt_power": "apparent_power_max",
    "min_aprt_power": "apparent_power_min",
    "max_voltage": "voltage_max",
    "min_voltage": "voltage_min",
    "avg_voltage": "voltage_avg",
    "max_current": "current_max",
    "min_current": "current_min",
    "avg_current": "current_avg",
}
_INSTANT_KEYS = {
    "act_power",
    "aprt_power",
    "voltage",
    "avg_voltage",
    "current",
    "avg_current",
    "pf",
    "powerfactor",
    "frequency",
    "freq",
}


@dataclass
class EnergySwitchUpdate:
    """Values decoded from one EnergySwitch message.

    ``channels`` maps the EM1 channel (0, 1) to canonical metrics such as
    ``power`` (W), ``voltage`` (V), ``current`` (A), ``freq`` (Hz), ``pf``,
    ``apparent_power`` (VA), ``energy_active_total`` and
    ``energy_active_returned_total`` (meter totals, Wh). The one-minute
    EM1Data records add ``energy_active_period``,
    ``energy_active_returned_period`` (Wh over ``period`` seconds) and the
    ``*_min`` / ``*_max`` / ``*_avg`` values of that period.
    """

    serial: str
    channels: dict[int, dict[str, float]] = field(default_factory=dict)
    online: Any = None
    timestamp: datetime | None = None

    def _put(
        self, channel: int, values: dict[str, Any], keys: dict[str, str] = ENERGY_SWITCH_KEYS
    ) -> None:
        for raw_key, raw_value in values.items():
            key = keys.get(str(raw_key).lower())
            number = _to_float(raw_value)
            if key is None or number is None:
                continue
            self.channels.setdefault(channel, {})[key] = number

    @property
    def is_empty(self) -> bool:
        return not self.channels and self.online is None


def _channel(component: str) -> int | None:
    if ":" not in component:
        return None
    tail = component.rsplit(":", 1)[1]
    return int(tail) if tail.isdigit() else None


def _last_values_row(container: dict[str, Any]) -> dict[str, Any] | None:
    values = container.get("values")
    if not isinstance(values, list) or not values or not isinstance(values[-1], list):
        return None
    keys = container.get("keys") or container.get("labels") or EM1DATA_KEYS
    row = values[-1]
    return {keys[i] if i < len(keys) else f"k{i}": row[i] for i in range(len(row))}


def _component(update: EnergySwitchUpdate, component: str, value: Any) -> bool:
    """Handle one ``em1:N`` / ``em1data:N`` component, return True if used."""
    if not isinstance(value, dict):
        return False
    channel = _channel(component)
    if channel is None:
        channel = 0
    row = _last_values_row(value)
    if row is None and isinstance(value.get("data"), dict):
        row = _last_values_row(value["data"])
    if row is not None:
        update._put(channel, row, ENERGY_SWITCH_PERIOD_KEYS)
        return True
    data: dict[str, Any] = value["data"] if isinstance(value.get("data"), dict) else value
    if component.startswith(("em1:", "em1data:")) or set(data) & _INSTANT_KEYS:
        update._put(channel, data)
        return True
    return False


def _rpc_result(update: EnergySwitchUpdate, result: Any) -> None:
    items = result if isinstance(result, list) else [result]
    for item in items:
        if not isinstance(item, dict):
            continue
        component = str(item.get("component") or item.get("comp") or "")
        if component:
            _component(update, component, item)
            continue
        # Shelly.GetStatus / EM1.GetStatus: {"em1:0": {...}, "em1data:0": {...}}
        for key, value in item.items():
            if isinstance(key, str) and (
                key.startswith(("em1:", "em1data:"))
                or (isinstance(value, dict) and set(value) & _INSTANT_KEYS)
            ):
                _component(update, key, value)


def parse_energy_switch_message(topic: str, payload: Any) -> EnergySwitchUpdate | None:
    """Decode a message received on ``brain/<serial>/...``.

    Handles ``NotifyStatus`` and ``NotifyEvent`` notifications, the replies
    to ``Shelly.GetStatus`` / ``EM1.GetStatus`` / ``EM1Data.GetData`` and the
    ``online`` topic. Returns ``None`` for messages that carry no value, such
    as the echo of our own RPC requests.
    """
    serial = serial_from_topic(topic)
    if serial is None or not str(topic).startswith("brain/"):
        return None
    update = EnergySwitchUpdate(serial=serial)

    if not isinstance(payload, dict):
        if str(topic).endswith("/online"):
            if isinstance(payload, str) and payload.lower() in ("true", "false"):
                payload = payload.lower() == "true"
            update.online = payload
            return update
        return None

    params: dict[str, Any] = payload["params"] if isinstance(payload.get("params"), dict) else {}
    if "result" in payload:
        _rpc_result(update, payload["result"])
    else:
        method = payload.get("method")
        if method == "NotifyStatus":
            for key, value in params.items():
                if isinstance(key, str) and key.startswith(("em1:", "em1data:")):
                    _component(update, key, value)
        elif method == "NotifyEvent":
            for event in params.get("events") or []:
                if isinstance(event, dict):
                    component = str(event.get("component") or "")
                    if component.startswith("em1data:"):
                        _component(update, component, event.get("data"))
        else:
            return None  # echo of a request or unknown method

    result = payload.get("result")
    update.timestamp = parse_datetime(
        payload.get("ts")
        or payload.get("unixtime")
        or params.get("ts")
        or (result.get("ts") if isinstance(result, dict) else None)
    )
    return None if update.is_empty else update
