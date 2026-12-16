from .client import BeemClient, flatten_live, merge_live_data
from .exceptions import (
    BeemAPIError,
    BeemAuthError,
    BeemConnectionError,
    BeemDeviceTimeoutError,
    BeemError,
    BeemRateLimitError,
)
from .mqtt import BeemMqttSession, build_rpc, decode_payload, energy_switch_rpc_topic
from .parsing import (
    EnergySwitchUpdate,
    battery_status_topics,
    battery_topic,
    energy_switch_topics,
    parse_battery_firmwares,
    parse_battery_message,
    parse_battery_status,
    parse_datetime,
    parse_energy_switch_message,
    serial_from_topic,
)

__all__ = [
    "BeemAPIError",
    "BeemAuthError",
    "BeemClient",
    "BeemConnectionError",
    "BeemDeviceTimeoutError",
    "BeemError",
    "BeemMqttSession",
    "BeemRateLimitError",
    "EnergySwitchUpdate",
    "battery_status_topics",
    "battery_topic",
    "build_rpc",
    "decode_payload",
    "energy_switch_rpc_topic",
    "energy_switch_topics",
    "flatten_live",
    "merge_live_data",
    "parse_battery_firmwares",
    "parse_battery_message",
    "parse_battery_status",
    "parse_datetime",
    "parse_energy_switch_message",
    "serial_from_topic",
]

__version__ = "1.0.0"
