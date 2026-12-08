"""Cloud-relayed control for Midea-protocol air conditioners.

The client is shared by all appliance config entries belonging to the same
cloud account. Requests are serialized because the cloud session and the
Midea read/modify/write protocol are not safe to use concurrently.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

import aiohttp
from midealocal.cloud import SUPPORTED_CLOUDS, get_midea_cloud
from msmart.device.AC.command import GetStateCommand, Response, SetStateCommand, StateResponse

from .protocol import transparent_send

_LOGGER = logging.getLogger(__name__)

SUPPORTED = ("Ariston Clima", "NetHome Plus", "Midea Air")
_CARRIED_STATE = (
    "power_on", "target_temperature", "operational_mode", "fan_speed",
    "eco", "swing_mode", "turbo", "fahrenheit", "sleep",
    "freeze_protection", "follow_me", "purifier", "target_humidity",
    "aux_heat", "independent_aux_heat",
)
_REQUEST_TIMEOUT = 25
_LOGIN_TIMEOUT = 30
_RECONNECT_COOLDOWN = 120


class CloudError(Exception):
    """Raised when the cloud rejects a request."""


class MideaCloudClient:
    """One authenticated cloud client shared by an account's appliances."""

    def __init__(
        self,
        account: str,
        password: str,
        cloud_name: str = "Ariston Clima",
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        if cloud_name not in SUPPORTED:
            raise ValueError(
                f"{cloud_name!r} does not serve the transparent-send endpoint; "
                f"expected one of {SUPPORTED}"
            )
        self._account = account
        self._password = password
        self._cloud_name = cloud_name
        self._app_key = str(SUPPORTED_CLOUDS[cloud_name]["app_key"])
        self._session = session
        self._owns_session = session is None
        self._cloud: Any = None
        self._request_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._last_reconnect = float("-inf")

    def credentials_match(self, account: str, password: str, cloud_name: str) -> bool:
        """Return whether these credentials identify this exact cloud account."""
        return (
            self._account.strip().casefold() == account.strip().casefold()
            and self._password == password
            and self._cloud_name == cloud_name
        )

    async def __aenter__(self) -> MideaCloudClient:
        await self.connect()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def connect(self) -> None:
        """Create a fresh cloud client and authenticate it once."""
        async with self._connect_lock:
            if self._session is None:
                self._session = aiohttp.ClientSession()
            try:
                cloud = get_midea_cloud(
                    self._cloud_name, self._session, self._account, self._password
                )
                logged_in = await asyncio.wait_for(cloud.login(), timeout=_LOGIN_TIMEOUT)
                if not logged_in:
                    raise CloudError("Cloud login rejected")
            except CloudError:
                if self._owns_session and self._session is not None:
                    await self._session.close()
                    self._session = None
                raise
            except Exception as err:
                if self._owns_session and self._session is not None:
                    await self._session.close()
                    self._session = None
                raise CloudError(f"Cloud login failed ({type(err).__name__})") from None
            self._cloud = cloud
            _LOGGER.debug("Authenticated shared client for %s", self._cloud_name)

    async def close(self) -> None:
        """Close only sessions owned by this client."""
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def list_appliances(self) -> dict[int, dict[str, Any]]:
        if self._cloud is None:
            raise CloudError("Cloud client is not connected")
        try:
            return await asyncio.wait_for(
                self._cloud.list_appliances(None), timeout=_REQUEST_TIMEOUT
            ) or {}
        except Exception as err:
            raise CloudError(f"Appliance listing failed ({type(err).__name__})") from None

    async def _send(self, appliance_id: int, command: Any) -> Response:
        """Send exactly one command. Writes are deliberately never auto-retried."""
        if self._cloud is None:
            raise CloudError("Cloud client is not connected")
        try:
            reply = await asyncio.wait_for(
                transparent_send(
                    self._cloud, appliance_id, command.tobytes(), self._app_key
                ),
                timeout=_REQUEST_TIMEOUT,
            )
            if reply is None:
                raise CloudError(f"No reply from appliance {appliance_id}")
            return Response.construct(reply)
        except CloudError:
            raise
        except Exception as err:
            raise CloudError(f"Cloud request failed ({type(err).__name__})") from None

    async def _query_once(self, appliance_id: int) -> StateResponse:
        response = await self._send(appliance_id, GetStateCommand())
        if not isinstance(response, StateResponse):
            raise CloudError(f"Unexpected response type {type(response).__name__}")
        return response

    async def _query_unlocked(self, appliance_id: int) -> StateResponse:
        """Read state; reconnect and retry this read once after a cloud failure."""
        try:
            return await self._query_once(appliance_id)
        except CloudError:
            now = time.monotonic()
            if now - self._last_reconnect < _RECONNECT_COOLDOWN:
                raise
            # Start the cooldown only after authentication succeeds. If login
            # itself fails (for example during a transient cloud outage), the
            # next poll must be allowed to try again instead of being blocked
            # for the full cooldown window.
            await self.connect()
            self._last_reconnect = time.monotonic()
            return await self._query_once(appliance_id)

    async def query(self, appliance_id: int) -> StateResponse:
        """Read an appliance while holding the shared account request lock."""
        async with self._request_lock:
            return await self._query_unlocked(appliance_id)

    async def set_state(
        self, appliance_id: int, *, beep: bool = False, **changes: Any
    ) -> StateResponse:
        """Atomically read, merge and write a complete Midea state command."""
        unknown = set(changes) - set(_CARRIED_STATE)
        if unknown:
            raise ValueError(f"Unsupported field(s): {sorted(unknown)}")
        if not changes:
            raise ValueError("At least one state change is required")

        async with self._request_lock:
            # Keep the read/modify/write sequence atomic across every appliance
            # sharing this account-level client.
            current = await self._query_unlocked(appliance_id)
            command = SetStateCommand()
            command.beep_on = beep
            for field in _CARRIED_STATE:
                setattr(command, field, getattr(current, field))
            for field, value in changes.items():
                setattr(command, field, value)

            # Do not retry a write: a timeout can happen after the appliance
            # has already applied the command.
            response = await self._send(appliance_id, command)
            if isinstance(response, StateResponse):
                return response
            # Some cloud/device combinations acknowledge a set command with
            # a generic response. Read back state instead of reporting failure.
            return await self._query_unlocked(appliance_id)
