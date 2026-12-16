import asyncio
import json
from unittest.mock import AsyncMock, patch

import aiohttp
import pytest

from beem_energy import (
    BeemAuthError,
    BeemClient,
    BeemConnectionError,
    BeemRateLimitError,
)


class FakeResponse:
    def __init__(self, status, text="{}"):
        self.status = status
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def text(self):
        return self._text


class FakeSession:
    closed = False

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def run(coro):
    return asyncio.run(coro)


def test_timeout_is_passed_to_requests():
    session = FakeSession([FakeResponse(200)])
    client = BeemClient(access_token="t", session=session, request_timeout=7)
    run(client._request("GET", "/devices"))
    assert session.calls[0][2]["timeout"].total == 7


def test_no_content_type_on_get_and_single_auth_header():
    session = FakeSession([FakeResponse(200)])
    client = BeemClient(access_token="t", session=session)
    run(client._request("GET", "/devices"))
    headers = session.calls[0][2]["headers"]
    assert "Content-Type" not in headers
    assert headers["Authorization"] == "Bearer t"


def test_timeout_error_becomes_connection_error():
    session = FakeSession([TimeoutError()])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemConnectionError):
        run(client._request("GET", "/devices"))


def test_client_error_becomes_connection_error():
    session = FakeSession([aiohttp.ClientConnectionError()])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemConnectionError):
        run(client._request("GET", "/devices"))


def test_concurrent_401_triggers_a_single_relogin():
    client = BeemClient("a@b.c", "pw", access_token="old")
    client._rest_expires_at = 10**10
    logins = 0

    async def fake_login():
        nonlocal logins
        logins += 1
        await asyncio.sleep(0.01)
        client.access_token = "new"
        client._rest_expires_at = 10**10

    client.login = fake_login

    class Session(FakeSession):
        def request(self, method, url, **kwargs):
            token = kwargs["headers"]["Authorization"]
            return FakeResponse(401 if token == "Bearer old" else 200)

    client._session = Session([])

    async def go():
        return await asyncio.gather(client._request("GET", "/a"), client._request("GET", "/b"))

    assert run(go()) == [{}, {}]
    assert logins == 1


def test_401_without_credentials_raises_auth_error():
    session = FakeSession([FakeResponse(401)])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemAuthError):
        run(client._request("GET", "/devices"))


def test_login_is_paused_after_429():
    session = FakeSession([FakeResponse(429)])
    client = BeemClient("a@b.c", "pw", session=session)
    with pytest.raises(BeemRateLimitError):
        run(client.login())
    # second attempt must not reach the network
    with pytest.raises(BeemRateLimitError):
        run(client.login())
    assert len(session.calls) == 1


def test_mqtt_tokens_are_cached_per_client_id():
    client = BeemClient(access_token="t")
    client._rest_expires_at = 10**10
    client._request = AsyncMock(side_effect=[{"jwt": "A"}, {"jwt": "B"}])
    assert run(client.get_mqtt_token("one")) == "A"
    assert run(client.get_mqtt_token("one")) == "A"
    assert run(client.get_mqtt_token("two")) == "B"
    assert client._request.await_count == 2


def test_publisher_never_reuses_the_listener_client_id():
    client = BeemClient(access_token="t")
    used = []

    class FakeMqtt:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def publish(self, *args, **kwargs):
            pass

    async def fake_create(client_id=None):
        used.append(client_id)
        return FakeMqtt()

    client.create_mqtt_client = fake_create
    run(client.publish_energy_switch_rpc("abc", "Shelly.GetStatus"))
    assert len(used) == 1  # one connection for both topics
    listener_id = run(client.get_mqtt_client_id())
    assert used[0] != listener_id
    assert used[0] == f"{listener_id}-pub"  # stable: its JWT stays cached


def test_listen_mqtt_stops_on_auth_error():
    client = BeemClient(access_token="t")
    client.create_mqtt_client = AsyncMock(side_effect=BeemAuthError("nope"))
    with pytest.raises(BeemAuthError):
        run(client.listen_mqtt(["t"], lambda *_: None))
    assert client.create_mqtt_client.await_count == 1


def test_listen_mqtt_backs_off_on_connection_errors():
    client = BeemClient(access_token="t")
    client.create_mqtt_client = AsyncMock(side_effect=BeemConnectionError("down"))
    delays = []

    async def fake_sleep(delay):
        delays.append(delay)
        if len(delays) == 4:
            raise asyncio.CancelledError

    async def go():
        with patch("beem_energy.client.asyncio.sleep", fake_sleep):
            await client.listen_mqtt(
                ["t"], lambda *_: None, reconnect_seconds=1, max_reconnect_seconds=4
            )

    with pytest.raises(asyncio.CancelledError):
        run(go())
    assert delays == [1, 2, 4, 4]


def test_snapshot_survives_one_failing_battery():
    client = BeemClient(access_token="t")

    async def mock_request(method, path, **kwargs):
        if path == "/devices":
            return {
                "batteries": [
                    {"id": 1, "serialNumber": "A"},
                    {"id": 2, "serialNumber": "B"},
                ]
            }
        if path == "/box/summary":
            return []
        if path == "/batteries/1/last-known-data":
            raise BeemConnectionError("boom")
        if path.endswith("/last-known-data"):
            return {"soc": 50}
        return {}

    client._request = AsyncMock(side_effect=mock_request)
    snap = run(client.get_snapshot())
    assert snap["batteries_by_serial"]["A"]["_live_error"] == "boom"
    assert snap["batteries_by_serial"]["B"]["soc"] == 50


def test_snapshot_propagates_auth_errors():
    client = BeemClient(access_token="t")

    async def mock_request(method, path, **kwargs):
        if path == "/devices":
            return {"batteries": [{"id": 1, "serialNumber": "A"}]}
        if path == "/box/summary":
            return []
        raise BeemAuthError("expired")

    client._request = AsyncMock(side_effect=mock_request)
    with pytest.raises(BeemAuthError):
        run(client.get_snapshot())


def test_history_rejects_non_positive_chunk_and_skips_bad_values():
    from datetime import UTC, datetime, timedelta

    client = BeemClient(access_token="t")
    start = datetime(2026, 12, 1, tzinfo=UTC)
    end = datetime(2026, 12, 2, tzinfo=UTC)
    with pytest.raises(ValueError):
        run(client.get_history("production", start, end, chunk=timedelta(0)))

    client._request = AsyncMock(
        return_value={
            "devices": [
                {
                    "deviceId": 1,
                    "measures": [
                        {"startDate": "a", "value": "n/a"},
                        {"startDate": "b", "value": "2.5"},
                    ],
                }
            ]
        }
    )
    rows = run(client.get_history("production", start, end))
    assert rows == [{"start": "b", "end": None, "value": 2.5, "unit": None, "device_id": 1}]


def test_api_error_text_is_truncated():
    from beem_energy import BeemAPIError

    session = FakeSession([FakeResponse(400, "x" * 5000)])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemAPIError) as err:
        run(client._request("GET", "/devices"))
    assert len(str(err.value)) < 300
    assert err.value.status == 400


def test_api_error_keeps_beem_explanation():
    """Les refus de Beem (title, details) restent lisibles en entier."""
    from beem_energy import BeemAPIError

    details = "La période de charge depuis le réseau qui commence à 00:20 " + "x" * 300
    body = json.dumps(
        {"title": "Certaines périodes se chevauchent", "details": details, "status": 400}
    )
    session = FakeSession([FakeResponse(400, body)])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemAPIError) as err:
        run(client._request("PATCH", "/batteries/1/control-parameters"))
    assert err.value.api_message == f"Certaines périodes se chevauchent : {details}"
    assert err.value.api_message in str(err.value)
    assert err.value.status == 400


def test_api_error_without_explanation():
    from beem_energy import BeemAPIError

    session = FakeSession([FakeResponse(404, '{"message": "nope"}')])
    client = BeemClient(access_token="t", session=session)
    with pytest.raises(BeemAPIError) as err:
        run(client._request("GET", "/x"))
    assert err.value.api_message is None
