"""Constants shared by the Beem Energy client."""

from __future__ import annotations

DEFAULT_BASE_URL = "https://api-x.beem.energy/beemapp"
DEFAULT_MQTT_SERVER = "mqtt.beem.energy"
DEFAULT_MQTT_PORT = 8084

DEFAULT_REQUEST_TIMEOUT = 30.0
DEFAULT_TOKEN_LIFETIME = 3500  # seconds, slightly below the real 1h lifetime
DEFAULT_RATE_LIMIT_COOLDOWN = 20 * 60  # same safety delay as the HA integration
DEFAULT_HISTORY_CHUNK_DELAY = 1.0  # pause between history chunks, like the HA integration
MAX_ERROR_TEXT = 200
# Longueur maximale du message d'erreur de Beem (title + details) gardé.
MAX_API_MESSAGE = 1000

HISTORY_ENDPOINTS = {
    "production": "/production/energy/intraday",
    "house_active": "/consumption/houses/active-energy/intraday",
    "house_returned": "/consumption/houses/active-returned-energy/intraday",
}
# Endpoints used by the Beem app, per house; period = intraday, daily or monthly.
HOUSE_HISTORY_ENDPOINTS = {
    "production": "/production/houses/{house_id}/active-returned-energy/{period}",
    "house_active": "/consumption/houses/{house_id}/active-energy/{period}",
    "house_returned": "/consumption/houses/{house_id}/active-returned-energy/{period}",
}
HISTORY_PERIODS = ("intraday", "daily", "monthly")
BATTERY_HISTORY_KINDS = ("battery_charged", "battery_discharged")

# EnergySwitch (Shelly EM1 based) RPC requests used to poll fresh values.
ENERGY_SWITCH_POLL_METHODS = ("Shelly.GetStatus", "EM1.GetStatus")
ENERGY_SWITCH_DATA_METHOD = "EM1Data.GetData"
ENERGY_SWITCH_CHANNELS = (0, 1)

# Column order of the "values" rows sent by EM1Data.
EM1DATA_KEYS = (
    "total_act_energy",
    "total_act_ret_energy",
    "lag_react_energy",
    "lead_react_energy",
    "max_act_power",
    "min_act_power",
    "max_aprt_power",
    "min_aprt_power",
    "max_voltage",
    "min_voltage",
    "avg_voltage",
    "max_current",
    "min_current",
    "avg_current",
)
