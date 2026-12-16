import asyncio
import time
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from aiomqtt import MqttCodeError

from beem_energy import (
    BeemAPIError,
    BeemAuthError,
    BeemClient,
    BeemConnectionError,
    BeemDeviceTimeoutError,
    BeemMqttSession,
    BeemRateLimitError,
    battery_topic,
    energy_switch_topics,
    merge_live_data,
    parse_battery_message,
    parse_energy_switch_message,
)


def run(coro):
    return asyncio.run(coro)


class FakeResponse:
    def __init__(self, status, text="{}", headers=None):
        self.status = status
        self._text = text
        self.headers = headers or {}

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
        return self.responses.pop(0)


class FakeMqtt:
    def __init__(self, messages=()):
        self.published = []
        self.subscribed = []
        self._messages = list(messages)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def subscribe(self, topic):
        self.subscribed.append(topic)

    async def publish(self, topic, payload, **kwargs):
        self.published.append((topic, payload))

    @property
    def messages(self):
        async def gen():
            for message in self._messages:
                yield message
            await asyncio.Event().wait()  # stay connected

        return gen()


# --- Tokens ---------------------------------------------------------------


def test_login_uses_configured_lifetime_and_reports_tokens():
    saved = []
    session = FakeSession([FakeResponse(200, '{"accessToken": "tok", "userId": 7}')])
    client = BeemClient(
        "a@b.c", "pw", session=session, rest_token_lifetime=100, on_tokens_updated=saved.append
    )
    before = time.time()
    run(client.login())
    assert before + 99 <= client.tokens["rest_expires_at"] <= time.time() + 100
    assert saved and saved[0]["access_token"] == "tok" and saved[0]["user_id"] == "7"


def test_persisted_tokens_avoid_login_and_mqtt_token_requests():
    expires = time.time() + 1000
    client = BeemClient(
        "a@b.c",
        "pw",
        access_token="tok",
        user_id=7,
        rest_expires_at=expires,
        mqtt_client_id="beemapp-7-1",
        mqtt_token="jwt",
        mqtt_token_expires_at=expires,
    )
    client._request = AsyncMock()
    assert run(client.get_mqtt_token()) == "jwt"
    client._request.assert_not_awaited()
    assert client.tokens["mqtt_client_id"] == "beemapp-7-1"


def test_expired_persisted_token_triggers_login():
    client = BeemClient("a@b.c", "pw", access_token="old", rest_expires_at=time.time() - 1)
    client.login = AsyncMock()
    run(client.ensure_access_token())
    client.login.assert_awaited_once()


def test_default_mqtt_client_id_uses_app_format_and_is_stable():
    client = BeemClient(access_token="tok", user_id=42)
    first = run(client.get_mqtt_client_id())
    assert first.startswith("beemapp-42-")
    assert run(client.get_mqtt_client_id()) == first


def test_publishing_twice_requests_a_single_mqtt_token():
    client = BeemClient(access_token="tok", user_id=1)
    client._request = AsyncMock(return_value={"jwt": "J"})
    with patch("aiomqtt.Client", side_effect=lambda **kw: FakeMqtt()):
        client._ssl_context = object()
        run(client.publish_mqtt("t", "a"))
        run(client.publish_mqtt("t", "b"))
    assert client._request.await_count == 1


def test_expired_mqtt_tokens_are_pruned():
    client = BeemClient(access_token="tok", user_id=1)
    client._mqtt_tokens = {"old": ("x", time.time() - 1)}
    client._request = AsyncMock(return_value={"jwt": "J"})
    run(client.get_mqtt_token("new"))
    assert set(client._mqtt_tokens) == {"new"}


def test_rate_limit_exposes_retry_time():
    session = FakeSession([FakeResponse(429, "", {"Retry-After": "30"})])
    client = BeemClient("a@b.c", "pw", session=session, rate_limit_cooldown=600)
    with pytest.raises(BeemRateLimitError) as err:
        run(client.login())
    assert err.value.retry_after == 600
    assert client.login_blocked_until > time.time() + 590
    with pytest.raises(BeemRateLimitError) as err:
        run(client.login())
    assert 0 < err.value.retry_after <= 600


def test_424_raises_device_timeout():
    session = FakeSession([FakeResponse(424, "")])
    client = BeemClient(access_token="tok", session=session)
    with pytest.raises(BeemDeviceTimeoutError):
        run(client.set_battery_led_brightness(1, "low"))


# --- Snapshot ---------------------------------------------------------------


def test_snapshot_survives_box_summary_failure_and_normalizes():
    client = BeemClient(access_token="tok")
    client.get_devices = AsyncMock(
        return_value={
            "batteries": [
                {
                    "id": 1,
                    "serialNumber": " RX1abc ",
                    "solarEquipments": [{"mpptId": "mppt1"}],
                    "beemboxes": [{"id": 5}],
                }
            ],
            "energySwitches": [{"id": 9, "serialNumber": "es1"}],
        }
    )
    client.get_box_summary = AsyncMock(side_effect=BeemConnectionError("down"))
    client.get_battery_last_known_data = AsyncMock(
        side_effect=BeemAPIError("not found", status=404)
    )
    client.get_battery_live_data = AsyncMock(return_value={"data": {"soc": 50, "ts": "T"}})
    client.get_battery_control_parameters = AsyncMock(return_value={"mode": "auto"})
    snapshot = run(client.get_snapshot())
    battery = snapshot["batteries_by_serial"]["RX1ABC"]
    assert battery["soc"] == 50  # live-data fallback after a 404
    assert battery["lastKnownMeasureDate"] == "T"
    # MQTT topics are case sensitive: serials keep their case.
    assert battery["serialNumber"] == "RX1abc"
    assert snapshot["batteries"][0]["serialNumber"] == "RX1abc"
    assert snapshot["energyswitch_serial"] == "es1"
    assert snapshot["solar_equipments"] == [{"mpptId": "mppt1"}]
    assert snapshot["beemboxes"] == [{"id": 5}]
    assert snapshot["beemboxes_summary_by_id"] == {}


def test_snapshot_propagates_auth_error_from_box_summary():
    client = BeemClient(access_token="tok")
    client.get_devices = AsyncMock(return_value={"beemboxes": [{"id": 5}]})
    client.get_box_summary = AsyncMock(side_effect=BeemAuthError("no"))
    with pytest.raises(BeemAuthError):
        run(client.get_snapshot())


def test_merge_live_data_protects_identifiers():
    merged = merge_live_data({"id": 1, "serialNumber": "A"}, {"id": 2, "soc": None, "x": 1})
    assert merged["id"] == 1 and merged["x"] == 1 and "soc" not in merged


# --- Keep-alive and history ----------------------------------------------------


def test_keep_alive_tries_every_device():
    client = BeemClient(access_token="tok")
    client.get_battery_last_known_data = AsyncMock(return_value={})
    client.ensure_battery_streaming = AsyncMock(side_effect=[BeemConnectionError("x"), {}])
    client.ensure_energy_switch_streaming = AsyncMock(return_value={})
    result = run(client.keep_alive([1, 2], [9]))
    assert result == {"battery:1": False, "battery:2": True, "energy_switch:9": True}
    assert client.get_battery_last_known_data.await_count == 2


def test_keep_alive_raises_auth_errors():
    client = BeemClient(access_token="tok")
    client.ensure_battery_streaming = AsyncMock(side_effect=BeemAuthError("no"))
    with pytest.raises(BeemAuthError):
        run(client.keep_alive([1], fetch_live_data=False))


def test_keep_alive_raises_rate_limits_and_stops():
    """A 429 must reach the caller, which then pauses keep-alives."""
    client = BeemClient(access_token="tok")
    client.ensure_battery_streaming = AsyncMock(
        side_effect=BeemRateLimitError("slow down", retry_after=60)
    )
    with pytest.raises(BeemRateLimitError):
        run(client.keep_alive([1, 2], fetch_live_data=False))
    assert client.ensure_battery_streaming.await_count == 1


def test_streaming_uses_a_pybeem_client_id_and_returns_the_topic():
    """Beem asked third-party clients not to reuse the app's beemapp-… id."""
    answer = (
        '{"notificationTopic":"battery/RX1abc/sys/streaming","willExpireAt":"2026-12-14T19:06:02Z"}'
    )
    session = FakeSession([FakeResponse(201, answer), FakeResponse(201, answer)])
    client = BeemClient(
        access_token="tok", user_id=7, mqtt_client_id="beemapp-7-1", session=session
    )
    result = run(client.ensure_battery_streaming(1))
    assert result["notificationTopic"] == "battery/RX1abc/sys/streaming"
    stream_id = session.calls[0][2]["params"]["clientId"]
    assert stream_id.startswith("pybeem-stream-7-")
    # Stable for the life of the client, and the MQTT id is unchanged.
    run(client.ensure_battery_streaming(1))
    assert session.calls[1][2]["params"]["clientId"] == stream_id
    assert run(client.get_mqtt_client_id()) == "beemapp-7-1"


def test_streaming_uses_the_given_stream_client_id():
    session = FakeSession([FakeResponse(201, "{}")])
    client = BeemClient(
        access_token="tok", user_id=7, stream_client_id="ha-stream-abc-1", session=session
    )
    run(client.ensure_energy_switch_streaming(3))
    assert session.calls[0][2]["params"] == {"clientId": "ha-stream-abc-1"}


def test_requests_send_a_pybeem_user_agent():
    from beem_energy import __version__

    session = FakeSession([FakeResponse(200, "{}"), FakeResponse(200, "{}")])
    client = BeemClient(access_token="tok", session=session)
    run(client.get_devices())
    assert session.calls[0][2]["headers"]["User-Agent"] == f"pybeem/{__version__}"

    client = BeemClient(access_token="tok", user_agent="HomeAssistant/2026.12.0", session=session)
    run(client.get_devices())
    assert session.calls[1][2]["headers"]["User-Agent"] == (
        f"pybeem/{__version__} HomeAssistant/2026.12.0"
    )


def test_history_waits_between_chunks_and_can_skip_failures():
    client = BeemClient(access_token="tok")
    ok = {"devices": [{"deviceId": 1, "measures": [{"startDate": "s", "value": 2}]}]}
    client._request = AsyncMock(side_effect=[BeemConnectionError("x"), ok])
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    start = datetime(2026, 1, 1, tzinfo=UTC)
    with patch("beem_energy.client.asyncio.sleep", fake_sleep):
        rows = run(
            client.get_history(
                "production", start, start + timedelta(days=14), skip_failed_chunks=True
            )
        )
    assert rows == [{"start": "s", "end": None, "value": 2.0, "unit": None, "device_id": 1}]
    assert sleeps == [1.0]


def test_history_stops_on_rate_limit_even_when_skipping_failures():
    client = BeemClient(access_token="tok")
    client._request = AsyncMock(side_effect=BeemRateLimitError("429", retry_after=60))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    with patch("beem_energy.client.asyncio.sleep", AsyncMock()):
        with pytest.raises(BeemRateLimitError):
            run(
                client.get_history(
                    "production", start, start + timedelta(days=28), skip_failed_chunks=True
                )
            )
    # The first refused chunk ends the export: no call for the other 3 chunks.
    assert client._request.await_count == 1


def test_snapshot_skips_box_summary_without_beembox():
    client = BeemClient(access_token="tok")
    client.get_devices = AsyncMock(return_value={"batteries": [{"serialNumber": "B1"}]})
    client.get_box_summary = AsyncMock(return_value=[])
    snapshot = run(client.get_snapshot())
    client.get_box_summary.assert_not_awaited()
    assert snapshot["beemboxes_summary_by_id"] == {}


def test_snapshot_reads_box_summary_for_a_beembox_under_a_battery():
    client = BeemClient(access_token="tok")
    client.get_devices = AsyncMock(
        return_value={"batteries": [{"serialNumber": "B1", "beemboxes": [{"id": 5}]}]}
    )
    client.get_box_summary = AsyncMock(return_value=[{"boxId": 5, "totalDay": 10}])
    snapshot = run(client.get_snapshot())
    assert snapshot["beemboxes_summary_by_id"] == {"5": {"boxId": 5, "totalDay": 10}}


# --- MQTT session -------------------------------------------------------------


class Message:
    def __init__(self, topic, payload):
        self.topic = topic
        self.payload = payload


def test_session_listens_publishes_and_reports_state():
    client = BeemClient(access_token="tok", user_id=1)
    fake = FakeMqtt([Message("battery/ABC/sys/streaming", b'{"soc": 40}')])
    client.create_mqtt_client = AsyncMock(return_value=fake)
    received, states = [], []

    async def go():
        session = BeemMqttSession(
            client,
            [battery_topic("Abc"), *energy_switch_topics("ES1")],
            lambda topic, payload: received.append((topic, payload)),
            on_connect=lambda: states.append("up"),
            on_disconnect=lambda: states.append("down"),
        )
        with pytest.raises(BeemConnectionError):
            await session.publish("t", "x")
        async with session:
            for _ in range(20):
                await asyncio.sleep(0)
            assert session.connected
            await session.poll_energy_switch("es1")
        assert not session.connected

    run(go())
    assert fake.subscribed == [
        "battery/Abc/sys/streaming",
        "brain/es1/events/rpc",
        "brain/es1/online",
    ]
    assert received == [("battery/ABC/sys/streaming", {"soc": 40})]
    assert states == ["up", "down"]
    assert [topic for topic, _ in fake.published] == ["brain/es1/rpc"] * 4
    assert all('"src":"brain/es1/events"' in payload for _, payload in fake.published)
    assert '"method":"EM1Data.GetData","params":{"id":1}' in fake.published[-1][1]


def test_session_drops_a_refused_mqtt_token():
    client = BeemClient(access_token="tok", user_id=1)
    client._mqtt_tokens["cid"] = ("bad", time.time() + 1000)
    client.create_mqtt_client = AsyncMock(side_effect=MqttCodeError(5, "refused"))

    async def stop(_delay):
        raise asyncio.CancelledError

    with patch("beem_energy.mqtt.asyncio.sleep", stop), pytest.raises(asyncio.CancelledError):
        run(BeemMqttSession(client, ["t"], lambda *_: None, client_id="cid").run())
    assert "cid" not in client._mqtt_tokens


# --- Parsing ------------------------------------------------------------------


def test_parse_battery_message():
    values = parse_battery_message(
        {
            "solar_power": "1200",
            "grid_power": -50,
            "battery_power": 300,
            "soc": 80,
            "mppt1_power": 600,
            "date": "2026-12-14T10:00:00Z",
        }
    )
    assert values["solarPower"] == 1200.0
    assert values["meterPower"] == -50.0
    assert values["batteryPower"] == 300.0
    assert values["soc"] == 80.0
    assert values["mppt1Power"] == 600.0
    assert values["date"] == datetime(2026, 12, 14, 10, tzinfo=UTC)


def test_parse_energy_switch_notify_status_keeps_zero_values():
    update = parse_energy_switch_message(
        "brain/es1/events/rpc",
        {
            "method": "NotifyStatus",
            "params": {"ts": 1765706400, "em1:1": {"act_power": 0, "voltage": 231.2, "pf": 0.9}},
        },
    )
    assert update.serial == "es1"
    assert update.channels == {1: {"power": 0.0, "voltage": 231.2, "pf": 0.9}}
    assert update.timestamp is not None


def test_parse_energy_switch_em1data_event():
    values = list(range(14))
    update = parse_energy_switch_message(
        "brain/es1/events/rpc",
        {
            "method": "NotifyEvent",
            "params": {"events": [{"component": "em1data:0", "data": {"values": [values]}}]},
        },
    )
    # EM1Data rows are per period, never meter totals.
    assert "energy_active_total" not in update.channels[0]
    assert update.channels[0]["energy_active_period"] == 0.0
    assert update.channels[0]["energy_active_returned_period"] == 1.0
    assert update.channels[0]["voltage_avg"] == 10.0


def test_parse_energy_switch_rpc_results():
    update = parse_energy_switch_message(
        "brain/es1/pybeem_x/rpc",
        {
            "id": "1",
            "result": {"em1:0": {"act_power": 120.5}, "em1data:0": {"total_act_energy": 9}},
        },
    )
    assert update.channels == {0: {"power": 120.5, "energy_active_total": 9.0}}


def test_parse_energy_switch_ignores_echo_and_reads_online():
    assert (
        parse_energy_switch_message("brain/es1/rpc", {"method": "EM1.GetStatus", "params": {}})
        is None
    )
    assert parse_energy_switch_message("brain/es1/online", "true").online is True
    assert parse_energy_switch_message("battery/x/sys/streaming", {}) is None
