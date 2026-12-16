import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from beem_energy import BeemAuthError, BeemClient


def test_login():
    client = BeemClient("test@example.com", "password")
    client._request = AsyncMock(return_value={"accessToken": "rest-token", "userId": 123})
    result = asyncio.run(client.login())
    assert result == {"access_token": "rest-token", "user_id": "123"}


def test_login_requires_credentials():
    client = BeemClient()
    with pytest.raises(BeemAuthError):
        asyncio.run(client.login())


def test_get_snapshot_normalizes_devices():
    client = BeemClient(access_token="token")

    async def mock_request(method, path, **kwargs):
        if path == "/devices":
            return {
                "batteries": [
                    {
                        "id": 42,
                        "serialNumber": "B123",
                        "solarEquipments": [{"mpptId": 1, "peakPower": 1000}],
                    }
                ],
                "beemboxes": [{"id": 7, "serialNumber": "BOX7"}],
                "energySwitches": [{"id": 9, "serialNumber": "ES123"}],
            }
        if path == "/box/summary":
            return [{"boxId": 7, "month": "2026-12"}]
        if path == "/batteries/42/last-known-data":
            return {"data": {"soc": 88, "batteryPower": -500}}
        if path == "/batteries/42/control-parameters":
            return {"mode": "advanced", "minSoc": 15}
        raise AssertionError(path)

    client._request = AsyncMock(side_effect=mock_request)
    snapshot = asyncio.run(client.get_snapshot())

    assert snapshot["main_battery_serial"] == "B123"
    assert snapshot["batteries_by_serial"]["B123"]["soc"] == 88
    assert snapshot["batteries_by_serial"]["B123"]["control_parameters"]["mode"] == "advanced"
    assert snapshot["beemboxes_by_id"]["7"]["serialNumber"] == "BOX7"
    assert snapshot["energyswitch_serial"] == "ES123"


def test_get_history_builds_intraday_rows():
    client = BeemClient(access_token="token")
    client._request = AsyncMock(
        return_value={
            "devices": [
                {
                    "deviceId": 11,
                    "measures": [
                        {"startDate": "2026-12-14T10:00:00Z", "value": 125},
                        {"startDate": "2026-12-14T11:00:00Z", "value": 130},
                    ],
                }
            ]
        }
    )
    start = datetime(2026, 12, 14, tzinfo=UTC)
    end = datetime(2026, 12, 15, tzinfo=UTC)

    rows = asyncio.run(client.get_history("production", start, end))

    assert len(rows) == 2
    assert rows[0]["device_id"] == 11
    assert rows[1]["value"] == 130


def test_request_decodes_json_body():
    class FakeResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def text(self):
            return '{"accessToken":"rest-token","userId":123}'

    class FakeSession:
        closed = False

        def request(self, *args, **kwargs):
            assert kwargs["json"] == {"email": "test@example.com", "password": "password"}
            return FakeResponse()

    client = BeemClient(
        "test@example.com",
        "password",
        access_token="rest-token",
        session=FakeSession(),
    )
    result = asyncio.run(
        client._request(
            "POST",
            "/test",
            json_body={"email": "test@example.com", "password": "password"},
        )
    )
    assert result["accessToken"] == "rest-token"


def test_concurrent_token_refresh_is_locked():
    client = BeemClient("test@example.com", "password")

    async def login_once():
        await asyncio.sleep(0.01)
        client.access_token = "rest-token"
        client._rest_expires_at = 10**10

    client.login = AsyncMock(side_effect=login_once)

    async def run_concurrently():
        return await asyncio.gather(
            client.ensure_access_token(),
            client.ensure_access_token(),
        )

    results = asyncio.run(run_concurrently())
    assert results == ["rest-token", "rest-token"]
    assert client.login.await_count == 1
