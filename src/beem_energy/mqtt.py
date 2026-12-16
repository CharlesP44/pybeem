"""Long-lived MQTT connection to the Beem cloud."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Iterable
from typing import TYPE_CHECKING, Any, Self

from .const import (
    ENERGY_SWITCH_CHANNELS,
    ENERGY_SWITCH_DATA_METHOD,
    ENERGY_SWITCH_POLL_METHODS,
)
from .exceptions import BeemAuthError, BeemConnectionError, BeemError

if TYPE_CHECKING:
    from .client import BeemClient

_LOGGER = logging.getLogger(__name__)

# MQTT v3 (4, 5) and v5 (134, 135) "bad credentials" / "not authorized" codes.
_AUTH_REASON_CODES = {4, 5, 134, 135}

MessageCallback = Callable[[str, Any], Awaitable[None] | None]
StateCallback = Callable[[], Awaitable[None] | None]


async def _maybe_await(result: Any) -> None:
    if asyncio.iscoroutine(result):
        await result


def _is_auth_refusal(err: BaseException) -> bool:
    rc = getattr(err, "rc", None)
    value = getattr(rc, "value", rc)
    if value is None:
        return False
    try:
        return int(value) in _AUTH_REASON_CODES
    except (TypeError, ValueError):
        return False


def encode_payload(payload: dict[str, Any] | str) -> str:
    if isinstance(payload, str):
        return payload
    return json.dumps(payload, separators=(",", ":"))


def decode_payload(payload: Any) -> Any:
    """Decode an MQTT payload: JSON when possible, else text, else raw bytes."""
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = bytes(payload).decode("utf-8")
        except UnicodeDecodeError:
            return payload
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except json.JSONDecodeError:
            return payload
    return payload


def energy_switch_rpc_topic(serial: str) -> str:
    """Topic an EnergySwitch (Shelly) listens to for RPC requests (lower case)."""
    return f"brain/{serial.strip().lower()}/rpc"


def build_rpc(serial: str, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    """Build an EnergySwitch RPC request.

    The device publishes its reply on ``<src>/rpc``. ``src`` is
    ``brain/<serial>/events`` so that the reply arrives on
    ``brain/<serial>/events/rpc``, the topic that carries the measures and
    that :func:`energy_switch_topics` subscribes to.
    """
    return {
        "id": str(uuid.uuid4()),
        "method": method,
        "params": dict(params or {}),
        "src": f"brain/{serial.strip().lower()}/events",
    }


def energy_switch_poll_requests(
    serial: str, channels: Iterable[int] = ENERGY_SWITCH_CHANNELS
) -> list[tuple[str, dict[str, Any]]]:
    """Messages that ask an EnergySwitch for fresh values (status + EM1 data).

    Usually not needed: while its data-stream is active, the EnergySwitch
    pushes ``NotifyStatus`` every few seconds and EM1 data every minute.
    """
    topic = energy_switch_rpc_topic(serial)
    calls: list[tuple[str, dict[str, Any]]] = [
        (method, {}) for method in ENERGY_SWITCH_POLL_METHODS
    ]
    calls.extend((ENERGY_SWITCH_DATA_METHOD, {"id": channel}) for channel in channels)
    return [(topic, build_rpc(serial, method, params)) for method, params in calls]


class BeemMqttSession:
    """One MQTT connection used both to listen and to publish.

    ``run()`` connects, subscribes, calls ``callback(topic, payload)`` for each
    message and reconnects with an exponential backoff after network errors.
    A JWT refused by the broker is dropped and a new one is requested on the
    next attempt. REST authentication errors stop the session.

    Use ``start()`` / ``stop()`` (or ``async with``) to run it as a background
    task, and ``publish()`` / ``poll_energy_switch()`` to send on the same
    connection while it is connected.
    """

    def __init__(
        self,
        client: BeemClient,
        topics: Iterable[str],
        callback: MessageCallback,
        *,
        client_id: str | None = None,
        on_connect: StateCallback | None = None,
        on_disconnect: StateCallback | None = None,
        reconnect_seconds: float = 15.0,
        max_reconnect_seconds: float = 300.0,
    ) -> None:
        self._client = client
        self.topics = list(dict.fromkeys(topics))
        self._callback = callback
        self._client_id = client_id
        self._on_connect = on_connect
        self._on_disconnect = on_disconnect
        self._reconnect_seconds = reconnect_seconds
        self._max_reconnect_seconds = max_reconnect_seconds
        self._mqtt: Any = None
        self._task: asyncio.Task[None] | None = None

    @property
    def connected(self) -> bool:
        return self._mqtt is not None

    async def __aenter__(self) -> Self:
        self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    def start(self) -> asyncio.Task[None]:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self.run(), name="beem-mqtt")
        return self._task

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _notify(self, callback: StateCallback | None) -> None:
        if callback is None:
            return
        try:
            await _maybe_await(callback())
        except Exception:
            _LOGGER.exception("Error in MQTT state callback")

    async def run(self) -> None:
        from aiomqtt import MqttError

        delay = self._reconnect_seconds
        while True:
            client_id = self._client_id or await self._client.get_mqtt_client_id()
            try:
                mqtt_client = await self._client.create_mqtt_client(client_id)
                async with mqtt_client:
                    for topic in self.topics:
                        await mqtt_client.subscribe(topic)
                    self._mqtt = mqtt_client
                    delay = self._reconnect_seconds  # connected: reset the backoff
                    await self._notify(self._on_connect)
                    async for message in mqtt_client.messages:
                        topic = str(message.topic)
                        payload = decode_payload(message.payload)
                        try:
                            await _maybe_await(self._callback(topic, payload))
                        except Exception:
                            _LOGGER.exception("Error in MQTT callback for topic %s", topic)
            except asyncio.CancelledError:
                raise
            except BeemAuthError:
                _LOGGER.error("MQTT session stopped: authentication failed")
                raise
            except (BeemError, MqttError, OSError, TimeoutError) as err:
                if _is_auth_refusal(err):
                    # The JWT was refused: drop it so the next attempt asks a new one.
                    self._client.invalidate_mqtt_token(client_id)
                _LOGGER.warning("MQTT connection lost (%s), reconnecting in %.0fs", err, delay)
            finally:
                if self._mqtt is not None:
                    self._mqtt = None
                    await self._notify(self._on_disconnect)
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._max_reconnect_seconds)

    async def publish(
        self,
        topic: str,
        payload: dict[str, Any] | str,
        *,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        mqtt_client = self._mqtt
        if mqtt_client is None:
            raise BeemConnectionError("MQTT session is not connected")
        await mqtt_client.publish(topic, encode_payload(payload), qos=qos, retain=retain)

    async def poll_energy_switch(
        self, serial: str, channels: Iterable[int] = ENERGY_SWITCH_CHANNELS
    ) -> None:
        """Ask an EnergySwitch to send its status and EM1 data now.

        The replies arrive through the session callback, on
        ``brain/<serial>/...``: decode them with
        :func:`beem_energy.parse_energy_switch_message`.
        """
        for topic, body in energy_switch_poll_requests(serial, channels):
            await self.publish(topic, body)
