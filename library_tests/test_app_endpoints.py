"""Tests built from the request and message shapes the Beem web app uses.

All identifiers and values are synthetic.
"""

import asyncio
import json
from datetime import UTC, date, datetime
from unittest.mock import AsyncMock

from beem_energy import (
    BeemClient,
    battery_status_topics,
    battery_topic,
    parse_battery_firmwares,
    parse_battery_message,
    parse_battery_status,
    parse_energy_switch_message,
    serial_from_topic,
)


def run(coro):
    return asyncio.run(coro)


def recorder(responses):
    calls = []

    async def fake(method, path, **kwargs):
        calls.append((method, path, kwargs))
        answer = responses[path] if isinstance(responses, dict) else responses.pop(0)
        return answer

    return calls, fake


def test_topics_keep_the_serial_case():
    assert battery_topic("RX7000PLUS1a2b") == "battery/RX7000PLUS1a2b/sys/streaming"
    assert battery_status_topics("RX7000PLUS1a2b")[0] == "backend/battery/RX7000PLUS1a2b/sys-status"
    assert serial_from_topic("backend/battery/RX7000PLUS1a2b/faults") == "RX7000PLUS1a2b"
    assert serial_from_topic("battery/RX7000PLUS1a2b/sys/streaming") == "RX7000PLUS1a2b"


def test_battery_stream_payload_from_the_app():
    payload = json.loads(
        '{\n\t"date":\t"2026-12-14 18:36:06",\n\t"solar_power":\t0,\n\t"inverter_power":\t379,'
        '\n\t"battery_power":\t-312.15,\n\t"grid_power":\t-4,\n\t"soc":\t27,'
        '\n\t"mppt1_power":\t0,\n\t"mppt2_power":\t0,\n\t"mppt3_power":\t0\n}'
    )
    values = parse_battery_message(payload)
    assert values["batteryPower"] == -312.15
    assert values["meterPower"] == -4
    assert values["date"] == datetime(2026, 12, 14, 18, 36, 6, tzinfo=UTC)


def test_battery_sys_status():
    status = parse_battery_status(
        {"isPoweredOn": True, "mppts": [{"id": 1, "current": 1.5, "voltage": 200, "power": 300}]}
    )
    assert status == {
        "isPoweredOn": True,
        "mppts": {1: {"power": 300.0, "voltage": 200.0, "current": 1.5}},
    }


def test_energy_switch_totals_and_minute_records_stay_separate():
    status = {
        "src": "shellyproem50-abc",
        "dst": "brain/abc/events",
        "method": "NotifyStatus",
        "params": {
            "ts": 1797273420.73,
            "em1data:0": {"total_act_energy": 1234567.89, "total_act_ret_energy": 765432.1},
        },
    }
    event = {
        "src": "shellyproem50-abc",
        "dst": "brain/abc/events",
        "method": "NotifyEvent",
        "params": {
            "ts": 1797273420.73,
            "events": [
                {
                    "component": "em1data:0",
                    "id": 0,
                    "event": "data",
                    "ts": 1797273360.0,
                    "data": {
                        "ts": 1797273360,
                        "period": 60,
                        "values": [
                            [
                                0.0692,
                                0.9692,
                                0.0,
                                10.96,
                                53.1,
                                -239.1,
                                650.0,
                                601.3,
                                238.275,
                                236.911,
                                237.565,
                                2.728,
                                2.519,
                                2.588,
                            ]
                        ],
                    },
                }
            ],
        },
    }
    totals = parse_energy_switch_message("brain/abc/events/rpc", status)
    minute = parse_energy_switch_message("brain/abc/events/rpc", event)
    assert totals.channels == {
        0: {"energy_active_total": 1234567.89, "energy_active_returned_total": 765432.1}
    }
    assert minute.channels[0]["energy_active_period"] == 0.0692
    assert minute.channels[0]["act_power_min"] == -239.1
    assert minute.channels[0]["voltage_avg"] == 237.565
    assert "energy_active_total" not in minute.channels[0]


def test_mqtt_token_request_is_json_like_the_app():
    client = BeemClient(access_token="tok", user_id=7)
    calls, fake = recorder([{"jwt": "J"}])
    client._request = fake
    run(client.get_mqtt_token("beemapp-7-1"))
    assert calls[0][1] == "/devices/mqtt/token"
    assert calls[0][2]["json_body"] == {"clientId": "beemapp-7-1", "clientType": "user"}


def test_house_history_daily_and_intraday():
    client = BeemClient(access_token="tok")
    daily = {
        "houseId": 5,
        "measures": [
            {
                "value": 9550.0,
                "unit": "Wh",
                "startDate": "2026-12-07T00:00:00.000Z",
                "endDate": "2026-12-07T00:00:00.000Z",
                "scale": "P1D",
            }
        ],
    }
    production = {
        "devices": [
            {
                "deviceType": "battery",
                "deviceId": 3,
                "deviceSubId": 1,
                "measures": [{"value": 10, "unit": "Wh", "startDate": "s", "endDate": "e"}],
            }
        ]
    }
    calls, fake = recorder([daily, production])
    client._request = fake
    rows = run(
        client.get_history(
            "house_active",
            date(2026, 12, 7),
            date(2026, 12, 13),
            house_id=5,
            period="daily",
            data_source="battery",
        )
    )
    assert rows == [
        {
            "start": "2026-12-07T00:00:00.000Z",
            "end": "2026-12-07T00:00:00.000Z",
            "value": 9550.0,
            "unit": "Wh",
            "device_id": 5,
        }
    ]
    assert calls[0][1] == "/consumption/houses/5/active-energy/daily"
    assert calls[0][2]["params"] == {
        "from": "2026-12-07",
        "to": "2026-12-13",
        "data-source": "battery",
    }

    rows = run(
        client.get_history(
            "production",
            datetime(2026, 12, 13, 23, tzinfo=UTC),
            datetime(2026, 12, 14, 23, tzinfo=UTC),
            house_id=5,
            scale="PT1H",
        )
    )
    assert rows[0]["device_id"] == 3
    assert calls[1][1] == "/production/houses/5/active-returned-energy/intraday"
    assert calls[1][2]["params"] == {
        "from": "2026-12-13T23:00:00.000Z",
        "to": "2026-12-14T23:00:00.000Z",
        "scale": "PT1H",
    }


def test_daily_history_needs_a_house():
    client = BeemClient(access_token="tok")
    try:
        run(client.get_history("production", date(2026, 1, 1), date(2026, 1, 2), period="daily"))
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError")


def test_houses_are_paginated():
    client = BeemClient(access_token="tok")
    calls, fake = recorder(
        [
            {"hasNext": True, "data": [{"id": 1}]},
            {"hasNext": False, "data": [{"id": 2}]},
        ]
    )
    client._request = fake
    assert [h["id"] for h in run(client.get_houses(page_size=1))] == [1, 2]
    assert calls[1][2]["json_body"]["pageOffset"] == 2
    assert calls[0][:2] == ("POST", "/house/paginated")


def test_house_devices_and_energy_switch_status():
    client = BeemClient(access_token="tok")
    calls, fake = recorder(
        {
            "/houses/5/devices": {
                "devices": [
                    {
                        "id": 9,
                        "deviceType": "energySwitch",
                        "energyMeters": [{"energyMeterId": 0, "clampedElement": "grid"}],
                    }
                ]
            },
            "/energy-switches/9/status": {"energyMeters": [{"id": 0, "activePower": -49.2}]},
        }
    )
    client._request = fake
    devices = run(client.get_house_devices(5))
    assert devices[0]["energyMeters"][0]["clampedElement"] == "grid"
    assert run(client.get_energy_switch_status(9))["energyMeters"][0]["activePower"] == -49.2


def test_update_control_parameters_sends_the_whole_object():
    client = BeemClient(access_token="tok")
    client.get_battery_control_parameters = AsyncMock(
        return_value={
            "canChangeMode": True,
            "isOverridden": False,
            "overriddenBy": None,
            "mode": "auto",
            "minSoc": 10,
            "maxSoc": 100,
        }
    )
    client.set_battery_control_parameters = AsyncMock(return_value={})
    body = run(client.update_battery_control_parameters(1, mode="advanced"))
    assert body == {"canChangeMode": True, "mode": "advanced", "minSoc": 10, "maxSoc": 100}
    client.set_battery_control_parameters.assert_awaited_once_with(1, body)


def test_soc_curve():
    client = BeemClient(access_token="tok")
    calls, fake = recorder(
        [
            {
                "batteryId": 1,
                "curves": [
                    {
                        "measureType": "soc",
                        "measures": [
                            {"value": 9, "unit": "Percent", "startDate": "a", "endDate": "b"}
                        ],
                    }
                ],
            }
        ]
    )
    client._request = fake
    rows = run(
        client.get_battery_soc_curve(
            1, datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
        )
    )
    assert rows == [{"start": "a", "end": "b", "value": 9.0, "unit": "Percent", "device_id": 1}]
    assert calls[0][1] == "/batteries/1/load-curves/soc"


def test_house_uses_the_singular_path():
    client = BeemClient(access_token="tok")
    calls, fake = recorder({"/house/5": {"id": 5}})
    client._request = fake
    assert run(client.get_house(5)) == {"id": 5}


def test_devices_can_be_filtered_by_house():
    client = BeemClient(access_token="tok")
    calls, fake = recorder([{"batteries": []}, {"batteries": []}])
    client._request = fake
    run(client.get_devices())
    run(client.get_devices(house_id=5))
    assert calls[0][2]["params"] is None
    assert calls[1][2]["params"] == {"houseId": 5}


def test_streams_can_be_stopped():
    client = BeemClient(access_token="tok", stream_client_id="ha-stream-x-1")
    calls, fake = recorder([{}, {}])
    client._request = fake
    run(client.stop_battery_streaming(1))
    run(client.stop_energy_switch_streaming(2))
    assert calls[0][:2] == ("DELETE", "/batteries/1/data-stream")
    assert calls[1][:2] == ("DELETE", "/energy-switches/2/data-stream")
    assert calls[1][2]["params"] == {"clientId": "ha-stream-x-1"}


FIRMWARES = {
    "escalationLevel": None,
    "targetFirmwareVersion": None,
    "components": [
        {"component": "data-logger", "upgradeAvailable": False, "targetFirmwareVersion": "4.1.2.5"},
        {"component": "monitor", "upgradeAvailable": False, "targetFirmwareVersion": "233.05"},
        {"component": "dc-ac", "upgradeAvailable": False, "targetFirmwareVersion": "412.37"},
        {"component": "dc-dc", "upgradeAvailable": False, "targetFirmwareVersion": "406.08"},
        {"component": "bms", "upgradeAvailable": False, "targetFirmwareVersion": "1.12"},
    ],
    "upgradeStatus": None,
    "currentFirmwareVersion": "4.4.2",
}


def test_battery_firmwares():
    client = BeemClient(access_token="tok")
    calls, fake = recorder({"/batteries/7/firmwares/all": FIRMWARES})
    client._request = fake
    data = run(client.get_battery_firmwares(7))
    assert calls[0][:2] == ("GET", "/batteries/7/firmwares/all")
    assert parse_battery_firmwares(data) == {
        "global": "4.4.2",
        "data-logger": "4.1.2.5",
        "monitor": "233.05",
        "dc-ac": "412.37",
        "dc-dc": "406.08",
        "bms": "1.12",
    }


def test_battery_firmwares_tolerates_odd_payloads():
    assert parse_battery_firmwares(None) == {"global": None}
    assert parse_battery_firmwares(
        {"components": [{"component": "bms"}, {"targetFirmwareVersion": "1"}, "x"]}
    ) == {"global": None, "bms": None}
