from __future__ import annotations

import asyncio
import json
import logging
import ssl
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Sequence
from datetime import UTC, date, datetime, timedelta, tzinfo
from functools import partial
from types import TracebackType
from typing import Any, Self

import aiohttp

from .const import (
    BATTERY_HISTORY_KINDS,
    DEFAULT_BASE_URL,
    DEFAULT_HISTORY_CHUNK_DELAY,
    DEFAULT_MQTT_PORT,
    DEFAULT_MQTT_SERVER,
    DEFAULT_RATE_LIMIT_COOLDOWN,
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_TOKEN_LIFETIME,
    ENERGY_SWITCH_CHANNELS,
    HISTORY_ENDPOINTS,
    HISTORY_PERIODS,
    HOUSE_HISTORY_ENDPOINTS,
    MAX_API_MESSAGE,
    MAX_ERROR_TEXT,
)
from .exceptions import (
    BeemAPIError,
    BeemAuthError,
    BeemConnectionError,
    BeemDeviceTimeoutError,
    BeemError,
    BeemRateLimitError,
)
from .mqtt import (
    BeemMqttSession,
    MessageCallback,
    build_rpc,
    decode_payload,
    encode_payload,
    energy_switch_poll_requests,
    energy_switch_rpc_topic,
)

_LOGGER = logging.getLogger(__name__)

TokensCallback = Callable[[dict[str, Any]], Awaitable[None] | None]

_READ_ONLY_CONTROL_PARAMETERS = {"isOverridden", "overriddenBy"}

_LIVE_DATE_ALIASES = ("lastKnownMeasureDate", "ts", "timestamp", "date")


class BeemClient:
    """Async client for the Beem Energy REST API and MQTT cloud."""

    def __init__(
        self,
        email: str | None = None,
        password: str | None = None,
        *,
        access_token: str | None = None,
        user_id: str | int | None = None,
        rest_expires_at: float | None = None,
        mqtt_client_id: str | None = None,
        mqtt_token: str | None = None,
        mqtt_token_expires_at: float | None = None,
        stream_client_id: str | None = None,
        user_agent: str | None = None,
        on_tokens_updated: TokensCallback | None = None,
        session: aiohttp.ClientSession | None = None,
        ssl_context: ssl.SSLContext | None = None,
        base_url: str = DEFAULT_BASE_URL,
        mqtt_server: str = DEFAULT_MQTT_SERVER,
        mqtt_port: int = DEFAULT_MQTT_PORT,
        rest_token_lifetime: int = DEFAULT_TOKEN_LIFETIME,
        mqtt_token_lifetime: int = DEFAULT_TOKEN_LIFETIME,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        rate_limit_cooldown: float = DEFAULT_RATE_LIMIT_COOLDOWN,
    ) -> None:
        """Create a client.

        Tokens saved from a previous run (see :attr:`tokens` and
        ``on_tokens_updated``) can be passed back so that a restart does not
        log in again. ``rest_expires_at`` and ``mqtt_token_expires_at`` are
        Unix timestamps. When ``access_token`` is given without
        ``rest_expires_at`` it is assumed fresh.

        Beem tells its own app apart from other clients: every request sends
        ``User-Agent: pybeem/<version>``, followed by ``user_agent`` when
        given (for example ``"HomeAssistant/2026.12.0 beem_energy/2026.12.0"``),
        and the data-stream calls use ``stream_client_id``, or a
        ``pybeem-stream-…`` id by default.
        """
        self.email = email
        self.password = password
        self.access_token = access_token
        self.user_id = str(user_id) if user_id is not None else None
        self._session = session
        self._owns_session = session is None
        self._ssl_context = ssl_context
        self.base_url = base_url.rstrip("/")
        self.mqtt_server = mqtt_server
        self.mqtt_port = mqtt_port
        self._rest_token_lifetime = rest_token_lifetime
        self._rest_expires_at = 0.0
        if access_token:
            self._rest_expires_at = (
                rest_expires_at
                if rest_expires_at is not None
                else time.time() + rest_token_lifetime
            )
        self._mqtt_client_id = mqtt_client_id
        # MQTT JWTs are requested per client id: {client_id: (jwt, expires_at)}
        self._mqtt_tokens: dict[str, tuple[str, float]] = {}
        if mqtt_client_id and mqtt_token and mqtt_token_expires_at:
            self._mqtt_tokens[mqtt_client_id] = (mqtt_token, mqtt_token_expires_at)
        self._mqtt_token_lifetime = mqtt_token_lifetime
        self._on_tokens_updated = on_tokens_updated
        self._timeout = aiohttp.ClientTimeout(total=request_timeout)
        self._rate_limit_cooldown = rate_limit_cooldown
        self._login_blocked_until = 0.0
        self._token_lock = asyncio.Lock()
        self._stream_client_id = stream_client_id
        self.user_agent = _build_user_agent(user_agent)

    async def __aenter__(self) -> Self:
        await self._ensure_session()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)
            self._owns_session = True
        return self._session

    # --- Tokens -----------------------------------------------------------

    async def get_stream_client_id(self) -> str:
        """Client id sent to the data-stream endpoints (and so to keep-alives).

        ``stream_client_id`` when given, otherwise
        ``pybeem-stream-<userId>-<ms>``, created once per client. Beem asked
        for an id that is not the app's ``beemapp-…`` one, to tell its app
        apart from third-party clients. The MQTT connection keeps the app
        format (see :meth:`get_mqtt_client_id`).
        """
        if self._stream_client_id is None:
            if self.user_id is None and self.email and self.password:
                await self.ensure_access_token()
            owner = self.user_id or uuid.uuid4().hex[:12]
            self._stream_client_id = f"pybeem-stream-{owner}-{round(time.time() * 1000)}"
        return self._stream_client_id

    @property
    def login_blocked_until(self) -> float:
        """Unix time before which login is refused after an HTTP 429 (0 if not)."""
        return self._login_blocked_until if self._login_blocked_until > time.time() else 0.0

    @property
    def tokens(self) -> dict[str, Any]:
        """Current credentials, to persist and pass back to the constructor."""
        mqtt_token, mqtt_expires_at = self._mqtt_tokens.get(
            self._mqtt_client_id or "", (None, None)
        )
        return {
            "access_token": self.access_token,
            "user_id": self.user_id,
            "rest_expires_at": self._rest_expires_at or None,
            "mqtt_client_id": self._mqtt_client_id,
            "mqtt_token": mqtt_token,
            "mqtt_token_expires_at": mqtt_expires_at,
        }

    async def _tokens_changed(self) -> None:
        if self._on_tokens_updated is None:
            return
        try:
            result = self._on_tokens_updated(self.tokens)
            if asyncio.iscoroutine(result):
                await result
        except Exception:
            _LOGGER.exception("Error in on_tokens_updated callback")

    async def login(self) -> dict[str, Any]:
        if not self.email or not self.password:
            raise BeemAuthError("Email and password are required")
        # After an HTTP 429, stop hammering the login endpoint for a while.
        remaining = self._login_blocked_until - time.time()
        if remaining > 0:
            raise BeemRateLimitError(
                f"Beem login is paused after HTTP 429, retry in {int(remaining)}s",
                retry_after=remaining,
            )
        try:
            data = await self._request(
                "POST",
                "/user/login",
                json_body={"email": self.email, "password": self.password},
                authenticate=False,
            )
        except BeemRateLimitError as err:
            self._login_blocked_until = time.time() + self._rate_limit_cooldown
            raise BeemRateLimitError(str(err), retry_after=self._rate_limit_cooldown) from err
        if not isinstance(data, dict):
            raise BeemAPIError("Beem login returned an unexpected response")
        access_token = data.get("accessToken")
        user_id = str(data["userId"]) if data.get("userId") is not None else None
        if not access_token or not user_id:
            raise BeemAuthError("Beem login did not return an access token and user ID")
        if self.user_id and user_id != self.user_id:
            self._mqtt_client_id = None  # another account: its client id is stale
        self.access_token = access_token
        self.user_id = user_id
        self._login_blocked_until = 0.0
        self._rest_expires_at = time.time() + self._rest_token_lifetime
        self._mqtt_tokens.clear()
        await self._tokens_changed()
        return {"access_token": self.access_token, "user_id": self.user_id}

    async def ensure_access_token(self) -> str:
        if self.access_token and time.time() < self._rest_expires_at:
            return self.access_token
        async with self._token_lock:
            if self.access_token and time.time() < self._rest_expires_at:
                return self.access_token
            await self.login()
            if not self.access_token:
                raise BeemAuthError("Beem access token is unavailable")
            return self.access_token

    async def get_mqtt_client_id(self) -> str:
        """Default MQTT client id, in the Beem app format ``beemapp-<userId>-<ms>``.

        It is created once and kept (see :attr:`tokens`), so that the broker
        always sees the same client.
        """
        if self._mqtt_client_id is None:
            if self.user_id is None and self.email and self.password:
                await self.ensure_access_token()
            owner = self.user_id or uuid.uuid4().hex[:12]
            self._mqtt_client_id = f"beemapp-{owner}-{round(time.time() * 1000)}"
        return self._mqtt_client_id

    async def get_mqtt_token(self, client_id: str | None = None) -> str:
        await self.ensure_access_token()
        client_id = client_id or await self.get_mqtt_client_id()
        now = time.time()
        cached = self._mqtt_tokens.get(client_id)
        if cached and now < cached[1]:
            return cached[0]
        data = await self._request(
            "POST",
            "/devices/mqtt/token",
            json_body={"clientId": client_id, "clientType": "user"},
        )
        token = data.get("jwt") if isinstance(data, dict) else None
        if not token:
            raise BeemAPIError("Beem MQTT token response did not contain a JWT")
        # Drop expired tokens so the cache cannot grow forever.
        self._mqtt_tokens = {
            key: value for key, value in self._mqtt_tokens.items() if now < value[1]
        }
        self._mqtt_tokens[client_id] = (token, now + self._mqtt_token_lifetime)
        if client_id == self._mqtt_client_id:
            await self._tokens_changed()
        return token

    def invalidate_mqtt_token(self, client_id: str | None = None) -> None:
        """Forget the cached JWT of a client id (all of them if None)."""
        if client_id is None:
            self._mqtt_tokens.clear()
        else:
            self._mqtt_tokens.pop(client_id, None)

    # --- REST -------------------------------------------------------------

    async def get_devices(self, house_id: int | None = None) -> dict[str, Any]:
        """Devices of the account (``batteries``, ``energySwitches``...).

        Without ``house_id``, every house of the account is returned; with it,
        only that house, like the Beem app (``GET /devices?houseId=...``).
        """
        params = {"houseId": house_id} if house_id is not None else None
        data = await self._request("GET", "/devices", params=params)
        return data if isinstance(data, dict) else {}

    async def get_box_summary(
        self,
        month: int | None = None,
        year: int | None = None,
        *,
        tz: tzinfo | None = None,
    ) -> list[Any]:
        """BeemBox production summary of a month.

        Without ``month``/``year``, the current month is taken in ``tz``
        (default: the local time zone of the machine).
        """
        now = datetime.now(tz) if tz is not None else datetime.now().astimezone()
        data = await self._request(
            "POST",
            "/box/summary",
            json_body={"month": month or now.month, "year": year or now.year},
        )
        return data if isinstance(data, list) else []

    async def get_batteries(self) -> list[dict[str, Any]]:
        data = await self._request("GET", "/batteries")
        return data if isinstance(data, list) else []

    async def get_battery(self, battery_serial: str) -> dict[str, Any] | None:
        batteries = await self.get_batteries()
        return next(
            (battery for battery in batteries if battery.get("serialNumber") == battery_serial),
            None,
        )

    async def get_battery_live(self, battery_serial: str) -> dict[str, Any]:
        data = await self._request("GET", f"/batteries/{battery_serial}/live")
        return data if isinstance(data, dict) else {}

    async def get_battery_live_data(self, battery_id: int) -> dict[str, Any]:
        data = await self._request("GET", f"/batteries/{battery_id}/live-data")
        return data if isinstance(data, dict) else {}

    async def get_battery_last_known_data(self, battery_id: int) -> dict[str, Any]:
        """Latest measures of a battery, as shown by the Beem app.

        Includes ``batteryPower``, ``solarPower``, ``meterPower``,
        ``activePower``, ``soc``, the lifetime totals
        (``totalEnergyImported``/``Exported``, ``totalChargedEnergy``,
        ``totalDischargedEnergy``, kWh), ``workingModeLabel``,
        ``globalSoh``, ``numberOfCycles``, ``lastKnownMeasureDate``...
        """
        data = await self._request("GET", f"/batteries/{battery_id}/last-known-data")
        return data if isinstance(data, dict) else {}

    async def get_houses(self, page_size: int = 50) -> list[dict[str, Any]]:
        """Houses of the account (id, name, ``timeZoneId``, ``maxPower``...)."""
        houses: list[dict[str, Any]] = []
        page = 1
        while True:
            data = await self._request(
                "POST",
                "/house/paginated",
                json_body={"pageOffset": page, "pageSize": page_size, "searchText": ""},
            )
            if not isinstance(data, dict):
                break
            houses.extend(item for item in data.get("data") or [] if isinstance(item, dict))
            if not data.get("hasNext"):
                break
            page += 1
        return houses

    async def get_house(self, house_id: int) -> dict[str, Any]:
        data = await self._request("GET", f"/house/{house_id}")
        return data if isinstance(data, dict) else {}

    async def get_house_devices(self, house_id: int) -> list[dict[str, Any]]:
        """Devices of a house, as listed by the Beem app.

        Each device has a ``deviceType`` (``battery``, ``energySwitch``...).
        EnergySwitches describe their channels in ``energyMeters``
        (``energyMeterId``, ``name``, ``clampedElement`` such as ``grid`` or
        ``controlled_equipment``, ``reversed``) and their ``relays``.
        """
        data = await self._request("GET", f"/houses/{house_id}/devices")
        devices = data.get("devices") if isinstance(data, dict) else None
        return [item for item in devices or [] if isinstance(item, dict)]

    async def get_energy_switch_status(self, energy_switch_id: int) -> dict[str, Any]:
        """Current EnergySwitch values: ``energyMeters`` (per channel
        ``activePower``, ``voltage``, ``current``...), ``relays`` and ``wifi``."""
        data = await self._request("GET", f"/energy-switches/{energy_switch_id}/status")
        return data if isinstance(data, dict) else {}

    async def get_battery_soc_curve(
        self, battery_id: int, start: datetime, end: datetime, *, scale: str = "PT1H"
    ) -> list[dict[str, Any]]:
        """State of charge history: rows ``{"start", "end", "value"}`` (%)."""
        data = await self._request(
            "GET",
            f"/batteries/{battery_id}/load-curves/soc",
            params={
                "from": _iso_z(self._as_utc(start)),
                "to": _iso_z(self._as_utc(end)),
                "scale": scale,
            },
        )
        rows: list[dict[str, Any]] = []
        for curve in data.get("curves") or [] if isinstance(data, dict) else []:
            if isinstance(curve, dict):
                rows.extend(self._measure_rows(curve.get("measures"), battery_id))
        return rows

    async def get_battery_firmwares(self, battery_id: int) -> dict[str, Any]:
        """Firmware state of a battery, as shown by the Beem app.

        Includes ``currentFirmwareVersion``, ``targetFirmwareVersion``,
        ``upgradeStatus`` and ``components`` (``data-logger``, ``monitor``,
        ``dc-ac``, ``dc-dc``, ``bms``...) with their ``targetFirmwareVersion``
        and upgrade flags. See :func:`beem_energy.parse_battery_firmwares`.
        """
        data = await self._request("GET", f"/batteries/{battery_id}/firmwares/all")
        return data if isinstance(data, dict) else {}

    async def get_battery_control_parameters(self, battery_id: int) -> dict[str, Any]:
        data = await self._request("GET", f"/batteries/{battery_id}/control-parameters")
        return data if isinstance(data, dict) else {}

    async def set_battery_control_parameters(
        self, battery_id: int, parameters: dict[str, Any]
    ) -> dict[str, Any]:
        data = await self._request(
            "PATCH",
            f"/batteries/{battery_id}/control-parameters",
            json_body=parameters,
        )
        return data if isinstance(data, dict) else {}

    async def update_battery_control_parameters(
        self, battery_id: int, **changes: Any
    ) -> dict[str, Any]:
        """Change some control parameters the way the Beem app does.

        The app reads the current parameters and sends them back whole with
        the changes, e.g. ``update_battery_control_parameters(1, mode="advanced",
        minSoc=20)``. Returns the parameters that were sent.
        """
        current = await self.get_battery_control_parameters(battery_id)
        body = {
            key: value for key, value in current.items() if key not in _READ_ONLY_CONTROL_PARAMETERS
        }
        body.update(changes)
        await self.set_battery_control_parameters(battery_id, body)
        return body

    async def set_battery_led_brightness(self, battery_id: int, brightness: str) -> dict[str, Any]:
        if brightness not in ("default", "low"):
            raise ValueError("brightness must be 'default' or 'low'")
        data = await self._request(
            "PATCH",
            f"/batteries/{battery_id}",
            json_body={"ledBrightness": brightness},
        )
        return data if isinstance(data, dict) else {}

    async def get_snapshot(self, *, tz: tzinfo | None = None) -> dict[str, Any]:
        """Fetch and normalize batteries, BeemBoxes, summaries and EnergySwitches.

        ``batteries_by_serial`` is keyed by the upper-case serial, but every
        ``serialNumber`` value is kept as the API returns it: MQTT topics are
        case sensitive. Battery measures come from ``last-known-data`` (the
        endpoint used by the Beem app), or ``live-data`` if it is missing.
        A failing battery or BeemBox summary call is logged and does not break
        the snapshot; authentication errors are raised.
        """
        devices = await self.get_devices()
        box_summary: list[Any] = []
        # Accounts without a BeemBox skip /box/summary: one call less per snapshot.
        if _has_beembox(devices):
            try:
                box_summary = await self.get_box_summary(tz=tz)
            except BeemAuthError:
                raise
            except BeemError as err:
                _LOGGER.warning("BeemBox summary unavailable: %s", err)

        batteries_raw = [
            {**battery, "serialNumber": _serial(battery.get("serialNumber"))}
            for battery in devices.get("batteries", []) or []
            if isinstance(battery, dict)
        ]
        batteries: dict[str, dict[str, Any]] = {}
        solar_list: list[dict[str, Any]] = []
        solar_by_serial: dict[str, list[dict[str, Any]]] = {}
        solar_by_mppt: dict[str, dict[str, Any]] = {}
        boxes: dict[str, dict[str, Any]] = {}

        async def enrich_battery(battery: dict[str, Any]) -> dict[str, Any]:
            battery_copy = dict(battery)
            battery_id = battery.get("id")
            if not battery_id:
                return battery_copy
            try:
                live, parameters = await asyncio.gather(
                    self._battery_measures(int(battery_id)),
                    self.get_battery_control_parameters(int(battery_id)),
                )
            except BeemAuthError:
                raise
            except BeemError as err:
                # One failing battery must not break the whole snapshot.
                _LOGGER.warning(
                    "Live data unavailable for %s: %s", battery.get("serialNumber"), err
                )
                battery_copy["_live_error"] = str(err)
                return battery_copy
            return merge_live_data(battery_copy, live, parameters)

        enriched = await asyncio.gather(*(enrich_battery(b) for b in batteries_raw))
        for battery in enriched:
            serial = (battery.get("serialNumber") or "").upper()
            if not serial:
                continue
            batteries[serial] = battery
            equipment = [
                dict(item)
                for item in battery.get("solarEquipments", []) or []
                if isinstance(item, dict)
            ]
            solar_by_serial[serial] = equipment
            solar_list.extend(equipment)
            for item in equipment:
                if item.get("mpptId"):
                    solar_by_mppt[f"{serial}_{item['mpptId']}"] = item
            for box in battery.get("beemboxes", []) or []:
                if isinstance(box, dict) and box.get("id"):
                    boxes.setdefault(str(box["id"]), dict(box))

        for box in devices.get("beemboxes", []) or []:
            if isinstance(box, dict) and box.get("id"):
                boxes.setdefault(str(box["id"]), dict(box))

        summaries = {
            str(item.get("boxId")): dict(item)
            for item in box_summary
            if isinstance(item, dict) and item.get("boxId")
        }
        switches = [
            {**switch, "serialNumber": _serial(switch.get("serialNumber"))}
            for switch in devices.get("energySwitches", []) or []
            if isinstance(switch, dict)
        ]
        main_serial = next(iter(batteries), None)
        return {
            "battery": batteries.get(main_serial, {}) if main_serial else {},
            "main_battery_serial": main_serial,
            "batteries": batteries_raw,
            "batteries_by_serial": batteries,
            "energyswitches": switches,
            "energyswitch_serial": switches[0]["serialNumber"] if switches else None,
            "energyswitch_id": switches[0].get("id") if switches else None,
            "solar_equipments": solar_list,
            "solar_equipments_by_serial": solar_by_serial,
            "solar_equipments_by_mppt": solar_by_mppt,
            "beemboxes": list(boxes.values()),
            "beemboxes_by_id": boxes,
            "beemboxes_summary_by_id": summaries,
        }

    async def _battery_measures(self, battery_id: int) -> dict[str, Any]:
        try:
            return await self.get_battery_last_known_data(battery_id)
        except BeemAPIError as err:
            if err.status != 404:
                raise
            return await self.get_battery_live_data(battery_id)

    async def get_history(
        self,
        kind: str,
        start: datetime | date,
        end: datetime | date,
        *,
        battery_id: int | None = None,
        house_id: int | None = None,
        period: str = "intraday",
        scale: str = "PT60M",
        data_source: str | None = None,
        chunk: timedelta = timedelta(days=7),
        chunk_delay: float = DEFAULT_HISTORY_CHUNK_DELAY,
        skip_failed_chunks: bool = False,
    ) -> list[dict[str, Any]]:
        """Energy history in Wh.

        ``kind``: ``production``, ``house_active`` (consumption from the
        grid), ``house_returned`` (injection), ``battery_charged`` or
        ``battery_discharged`` (``battery_id`` required).

        ``period``: ``intraday`` (``start``/``end`` datetimes, ``scale`` such
        as ``PT60M``, fetched in ``chunk`` slices with ``chunk_delay``
        seconds between them), ``daily`` or ``monthly`` (``start``/``end``
        dates, both included). ``daily`` and ``monthly`` need ``house_id``
        for the house kinds, like the Beem app (see :meth:`get_houses`);
        without it the older account-wide intraday endpoints are used.
        ``data_source`` is sent as ``data-source`` (the app uses
        ``battery`` for consumption).

        Rows: ``{"start", "end", "value", "unit", "device_id"}``. With
        ``skip_failed_chunks``, a failing chunk is logged and skipped;
        an HTTP 429 (:class:`BeemRateLimitError`) is always raised.
        """
        if kind not in HISTORY_ENDPOINTS and kind not in BATTERY_HISTORY_KINDS:
            raise ValueError(
                f"Unknown history kind: {kind}. "
                "Use production, house_active, house_returned, "
                "battery_charged or battery_discharged."
            )
        if period not in HISTORY_PERIODS:
            raise ValueError("period must be intraday, daily or monthly")
        if kind in BATTERY_HISTORY_KINDS:
            if battery_id is None:
                raise ValueError("battery_id is required for battery history")
            direction = "charged" if kind == "battery_charged" else "discharged"
            path = f"/batteries/{battery_id}/energy-{direction}/{period}"
            device_id: Any = battery_id
        elif house_id is not None:
            path = HOUSE_HISTORY_ENDPOINTS[kind].format(house_id=house_id, period=period)
            device_id = house_id
        elif period == "intraday":
            path = HISTORY_ENDPOINTS[kind]
            device_id = None
        else:
            raise ValueError("house_id is required for daily and monthly house history")

        extra: dict[str, Any] = {}
        if data_source:
            extra["data-source"] = data_source

        if period != "intraday":
            params = {
                "from": _as_date(start).isoformat(),
                "to": _as_date(end).isoformat(),
                **extra,
            }
            if kind == "production":
                params["scale"] = period
            data = await self._request("GET", path, params=params)
            return self._history_rows(data, device_id)

        if chunk <= timedelta(0):
            raise ValueError("chunk must be a positive timedelta")
        cursor = self._as_utc(_as_datetime(start))
        end_dt = self._as_utc(_as_datetime(end))
        rows: list[dict[str, Any]] = []
        while cursor < end_dt:
            chunk_end = min(end_dt, cursor + chunk)
            try:
                data = await self._request(
                    "GET",
                    path,
                    params={
                        "from": _iso_z(cursor),
                        "to": _iso_z(chunk_end),
                        "scale": scale,
                        **extra,
                    },
                )
            except (BeemAuthError, BeemRateLimitError):
                # A rate limit ends the loop: the next chunks would be refused too
                # and would only extend the block.
                raise
            except BeemError as err:
                if not skip_failed_chunks:
                    raise
                _LOGGER.warning("History chunk %s-%s skipped: %s", cursor, chunk_end, err)
            else:
                rows.extend(self._history_rows(data, device_id))
            cursor = chunk_end
            if cursor < end_dt and chunk_delay > 0:
                await asyncio.sleep(chunk_delay)
        return rows

    # --- Data streams -----------------------------------------------------

    async def ensure_battery_streaming(self, battery_id: int) -> dict[str, Any]:
        """Start or extend (30 min) the live stream of a battery.

        Returns the API answer: ``notificationTopic`` (the MQTT topic to
        listen to) and ``willExpireAt``. Errors are raised.
        """
        data = await self._request(
            "POST",
            f"/batteries/{battery_id}/data-stream",
            params={"clientId": await self.get_stream_client_id()},
            json_body={},
        )
        return data if isinstance(data, dict) else {}

    async def ensure_energy_switch_streaming(self, energy_switch_id: int) -> dict[str, Any]:
        """Start or extend (30 min) the live stream of an EnergySwitch.

        Returns ``notificationTopic`` and ``willExpireAt`` like
        :meth:`ensure_battery_streaming`.
        """
        data = await self._request(
            "POST",
            f"/energy-switches/{energy_switch_id}/data-stream",
            params={"clientId": await self.get_stream_client_id()},
            json_body={},
        )
        return data if isinstance(data, dict) else {}

    async def stop_battery_streaming(self, battery_id: int) -> None:
        """Close the live stream of a battery, as the Beem app does when leaving.

        Errors are raised.
        """
        await self._request(
            "DELETE",
            f"/batteries/{battery_id}/data-stream",
            params={"clientId": await self.get_stream_client_id()},
            json_body={},
        )

    async def stop_energy_switch_streaming(self, energy_switch_id: int) -> None:
        """Close the live stream of an EnergySwitch. Errors are raised."""
        await self._request(
            "DELETE",
            f"/energy-switches/{energy_switch_id}/data-stream",
            params={"clientId": await self.get_stream_client_id()},
            json_body={},
        )

    async def keep_alive(
        self,
        battery_ids: Iterable[int] | None = None,
        energy_switch_ids: Iterable[int] | None = None,
        *,
        fetch_live_data: bool = True,
    ) -> dict[str, bool]:
        """Keep the live streams open, like the Beem app does.

        For each battery, ``GET last-known-data`` (if ``fetch_live_data``) then
        ``POST data-stream``. Every device is tried: the result maps
        ``battery:<id>`` / ``energy_switch:<id>`` to True or False.
        Authentication errors and rate limits (HTTP 429) are raised, so the
        caller can back off instead of hammering the API.
        """
        results: dict[str, bool] = {}

        async def attempt(key: str, *calls: Callable[[], Awaitable[Any]]) -> None:
            try:
                for call in calls:
                    await call()
            except (BeemAuthError, BeemRateLimitError):
                raise
            except BeemError as err:
                _LOGGER.warning("Keep-alive failed for %s: %s", key, err)
                results[key] = False
            else:
                results[key] = True

        for battery_id in battery_ids or []:
            calls: list[Callable[[], Awaitable[Any]]] = []
            if fetch_live_data:
                calls.append(partial(self._battery_measures, battery_id))
            calls.append(partial(self.ensure_battery_streaming, battery_id))
            await attempt(f"battery:{battery_id}", *calls)
        for switch_id in energy_switch_ids or []:
            await attempt(
                f"energy_switch:{switch_id}",
                partial(self.ensure_energy_switch_streaming, switch_id),
            )
        return results

    # --- MQTT -------------------------------------------------------------

    async def create_mqtt_client(self, client_id: str | None = None) -> Any:
        """Create an aiomqtt cloud client for battery and EnergySwitch topics."""
        from aiomqtt import Client, ProtocolVersion

        resolved_client_id = client_id or await self.get_mqtt_client_id()
        mqtt_token = await self.get_mqtt_token(resolved_client_id)
        context = self._ssl_context
        if context is None:
            # Loading the CA bundle blocks: keep it out of the event loop.
            context = await asyncio.get_running_loop().run_in_executor(
                None, ssl.create_default_context
            )
            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED
            self._ssl_context = context
        return Client(
            hostname=self.mqtt_server,
            port=self.mqtt_port,
            username="unused",
            password=mqtt_token,
            tls_context=context,
            transport="websockets",
            protocol=ProtocolVersion.V5,
            identifier=resolved_client_id,
            keepalive=45,
        )

    def mqtt_session(
        self,
        topics: Iterable[str],
        callback: MessageCallback,
        **kwargs: Any,
    ) -> BeemMqttSession:
        """Create a :class:`BeemMqttSession` (listen and publish on one connection)."""
        return BeemMqttSession(self, topics, callback, **kwargs)

    async def listen_mqtt(
        self,
        topics: list[str],
        callback: MessageCallback,
        *,
        client_id: str | None = None,
        reconnect_seconds: float = 15.0,
        max_reconnect_seconds: float = 300.0,
    ) -> None:
        """Listen indefinitely, call callback(topic, payload) for each MQTT message.

        Network errors are retried with an exponential backoff
        (``reconnect_seconds`` doubling up to ``max_reconnect_seconds``).
        Authentication errors are not retried and are raised to the caller.
        To publish on the same connection, use :meth:`mqtt_session`.
        """
        await BeemMqttSession(
            self,
            topics,
            callback,
            client_id=client_id,
            reconnect_seconds=reconnect_seconds,
            max_reconnect_seconds=max_reconnect_seconds,
        ).run()

    async def publish_mqtt(
        self,
        topic: str,
        payload: dict[str, Any] | str,
        *,
        client_id: str | None = None,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        """Publish on a short-lived connection.

        Prefer :meth:`BeemMqttSession.publish` for frequent messages.
        """
        await self._publish_many([(topic, payload)], client_id=client_id, qos=qos, retain=retain)

    async def _publish_many(
        self,
        messages: Sequence[tuple[str, dict[str, Any] | str]],
        *,
        client_id: str | None = None,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        # A broker drops the existing session when a second connection reuses
        # its client id, so publishers never share the listener's identifier.
        # The publisher id is stable so its JWT stays cached between calls.
        publisher_id = client_id or f"{await self.get_mqtt_client_id()}-pub"
        mqtt_client = await self.create_mqtt_client(publisher_id)
        async with mqtt_client:
            for topic, payload in messages:
                await mqtt_client.publish(topic, encode_payload(payload), qos=qos, retain=retain)

    async def publish_energy_switch_rpc(
        self,
        serial: str,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        channel: int | None = None,
    ) -> dict[str, Any]:
        rpc_params = dict(params or {})
        if channel is not None:
            rpc_params["id"] = channel
        body = build_rpc(serial, method, rpc_params)
        await self._publish_many([(energy_switch_rpc_topic(serial), body)])
        return body

    async def poll_energy_switch(
        self, serial: str, channels: Iterable[int] = ENERGY_SWITCH_CHANNELS
    ) -> None:
        """Ask an EnergySwitch for fresh values on a short-lived connection.

        Prefer :meth:`BeemMqttSession.poll_energy_switch`, which publishes on
        the listening connection.
        """
        await self._publish_many(energy_switch_poll_requests(serial, channels))

    # --- Helpers ----------------------------------------------------------

    @staticmethod
    def _flatten_live(payload: dict[str, Any]) -> dict[str, Any]:
        return flatten_live(payload)

    @staticmethod
    def _as_utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @staticmethod
    def _decode_mqtt_payload(payload: Any) -> Any:
        return decode_payload(payload)

    @staticmethod
    def _measure_rows(measures: Any, device_id: Any) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for measure in measures or []:
            if not isinstance(measure, dict):
                continue
            start = measure.get("startDate") or measure.get("start")
            value = measure.get("value")
            if start is None or value is None:
                continue
            try:
                number = float(value)
            except (TypeError, ValueError):
                continue
            rows.append(
                {
                    "start": start,
                    "end": measure.get("endDate"),
                    "value": number,
                    "unit": measure.get("unit"),
                    "device_id": device_id,
                }
            )
        return rows

    @classmethod
    def _history_rows(cls, payload: Any, default_id: Any = None) -> list[dict[str, Any]]:
        """Rows from the three answer shapes: ``{"devices": [...]}``,
        ``{"houses": [...]}`` or a single ``{"batteryId"|"houseId"|"boxId", "measures"}``."""
        if not isinstance(payload, dict):
            return []
        devices = payload.get("devices") or payload.get("houses")
        if not devices and "measures" in payload:
            devices = [payload]
        rows: list[dict[str, Any]] = []
        for device in devices or []:
            if not isinstance(device, dict):
                continue
            device_id = next(
                (
                    device[key]
                    for key in ("deviceId", "houseId", "batteryId", "boxId")
                    if device.get(key) is not None
                ),
                default_id,
            )
            rows.extend(cls._measure_rows(device.get("measures"), device_id))
        return rows

    async def _relogin(self, stale_token: str | None) -> None:
        """Re-login after a 401, once, even if several requests fail together."""
        async with self._token_lock:
            if self.access_token != stale_token and self.access_token:
                return  # another request already refreshed the token
            await self.login()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        authenticate: bool = True,
        auth_content_type: str = "application/json; charset=UTF-8",
    ) -> Any:
        if authenticate:
            await self.ensure_access_token()
        session = await self._ensure_session()
        for attempt in range(2):
            headers = {"Accept": "application/json", "User-Agent": self.user_agent}
            if json_body is not None or data is not None:
                headers["Content-Type"] = auth_content_type
            sent_token = self.access_token
            if authenticate:
                headers["Authorization"] = f"Bearer {sent_token}"
            try:
                async with session.request(
                    method,
                    f"{self.base_url}{path}",
                    json=json_body,
                    data=data,
                    params=params,
                    headers=headers,
                    timeout=self._timeout,
                ) as response:
                    text = await response.text()
                    status = response.status
                    retry_after = _retry_after(response)
            except (aiohttp.ClientError, TimeoutError) as err:
                raise BeemConnectionError("Unable to connect to the Beem API") from err

            if status == 401 and authenticate:
                if attempt == 0 and self.email and self.password:
                    await self._relogin(sent_token)
                    continue
                raise BeemAuthError("Beem access token is invalid or expired")
            if status == 401:
                raise BeemAuthError("Beem rejected the credentials (HTTP 401)")
            if status == 429:
                raise BeemRateLimitError(
                    "Beem API rate limit reached (HTTP 429)", retry_after=retry_after
                )
            if status == 424:
                raise BeemDeviceTimeoutError("Beem device did not respond in time (HTTP 424)")
            if status >= 500:
                raise BeemConnectionError(f"Beem API server unavailable (HTTP {status})")
            if status not in (200, 201, 204):
                api_message = _api_message(text)
                raise BeemAPIError(
                    f"Beem API request failed (HTTP {status}): "
                    f"{api_message or text[:MAX_ERROR_TEXT]}",
                    status=status,
                    api_message=api_message,
                )
            if not text:
                return {}
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return text
        raise BeemAPIError("Beem API request failed")


def _api_message(text: str) -> str | None:
    """Beem's explanation in an error body (``title`` and ``details``), if any."""
    try:
        body = json.loads(text)
    except (TypeError, ValueError):
        return None
    if not isinstance(body, dict):
        return None
    parts = [
        str(body[key]).strip()
        for key in ("title", "details")
        if isinstance(body.get(key), str) and body[key].strip()
    ]
    if not parts:
        return None
    return " : ".join(dict.fromkeys(parts))[:MAX_API_MESSAGE]


def _has_beembox(devices: dict[str, Any]) -> bool:
    """True if ``/devices`` lists a BeemBox, at the top level or under a battery."""
    if any(isinstance(box, dict) for box in devices.get("beemboxes") or []):
        return True
    return any(
        isinstance(battery, dict)
        and any(isinstance(box, dict) for box in battery.get("beemboxes") or [])
        for battery in devices.get("batteries") or []
    )


def _iso_z(value: datetime) -> str:
    """UTC timestamp in the format the Beem app sends (``...T23:00:00.000Z``)."""
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _as_date(value: datetime | date) -> date:
    return value.date() if isinstance(value, datetime) else value


def _as_datetime(value: datetime | date) -> datetime:
    if isinstance(value, datetime):
        return value
    return datetime(value.year, value.month, value.day)


def _serial(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


def _retry_after(response: Any) -> float | None:
    headers = getattr(response, "headers", None)
    if not headers:
        return None
    try:
        return float(headers.get("Retry-After"))
    except (TypeError, ValueError):
        return None


def flatten_live(payload: Any) -> dict[str, Any]:
    """Unwrap a live-data payload nested under data/result/payload/live."""
    if not isinstance(payload, dict):
        return {}
    for key in ("data", "result", "payload", "live", "live_data"):
        nested = payload.get(key)
        if isinstance(nested, dict) and nested:
            return nested
    return payload


def merge_live_data(
    battery: dict[str, Any],
    live: Any,
    control_parameters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Merge live-data into a battery dict, as the snapshot does.

    Live values overwrite the battery values except ``id``, ``serialNumber``
    and ``batteryId``; ``None`` values are ignored; ``lastKnownMeasureDate``
    is filled from its aliases (``ts``, ``timestamp``, ``date``); the raw
    payload is kept under ``_live_raw``.
    """
    merged = dict(battery)
    flat = flatten_live(live)
    for key, value in flat.items():
        if value is not None and key not in {"id", "serialNumber", "batteryId"}:
            merged[key] = value
    for alias in _LIVE_DATE_ALIASES:
        if merged.get(alias) is not None:
            merged["lastKnownMeasureDate"] = merged[alias]
            break
    merged["_live_raw"] = live
    if control_parameters is not None:
        merged["control_parameters"] = control_parameters
    return merged


def _build_user_agent(extra: str | None) -> str:
    """``pybeem/<version>``, then the caller's own product tokens."""
    from . import __version__

    base = f"pybeem/{__version__}"
    extra = (extra or "").strip()
    return f"{base} {extra}" if extra else base
