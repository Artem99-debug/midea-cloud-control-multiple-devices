"""Midea Cloud Control integration."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_PASSWORD, CONF_USERNAME
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .client import CloudError, MideaCloudClient
from .const import CONF_APPLIANCE_ID, CONF_APPLIANCE_NAME, CONF_CLOUD, DOMAIN, PLATFORMS
from .coordinator import MideaCloudCoordinator

_LOGGER = logging.getLogger(__name__)

# Kept separate from hass.data[DOMAIN], whose entries are coordinators used
# by the climate platform.
_CLIENTS_KEY = f"{DOMAIN}_shared_clients"
_CLIENTS_LOCK_KEY = f"{DOMAIN}_shared_clients_lock"


def _account_key(entry: ConfigEntry) -> tuple[str, str]:
    return (
        entry.data[CONF_CLOUD],
        entry.data[CONF_USERNAME].strip().casefold(),
    )


async def _release_client(
    hass: HomeAssistant, key: tuple[str, str], entry_id: str
) -> None:
    """Release one config entry's reference to its shared cloud client."""
    registry: dict[tuple[str, str], dict[str, Any]] = hass.data.get(_CLIENTS_KEY, {})
    lock: asyncio.Lock = hass.data.setdefault(_CLIENTS_LOCK_KEY, asyncio.Lock())
    async with lock:
        record = registry.get(key)
        if record is None:
            return
        record["entries"].discard(entry_id)
        if not record["entries"]:
            registry.pop(key, None)
            await record["client"].close()


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up an appliance using the account's shared authenticated client."""
    key = _account_key(entry)
    registry: dict[tuple[str, str], dict[str, Any]] = hass.data.setdefault(
        _CLIENTS_KEY, {}
    )
    lock: asyncio.Lock = hass.data.setdefault(_CLIENTS_LOCK_KEY, asyncio.Lock())

    async with lock:
        record = registry.get(key)
        if record is None:
            client = MideaCloudClient(
                entry.data[CONF_USERNAME],
                entry.data[CONF_PASSWORD],
                entry.data[CONF_CLOUD],
                session=async_get_clientsession(hass),
            )
            try:
                await client.connect()
            except CloudError as err:
                raise ConfigEntryNotReady(
                    f"Could not log in to {entry.data[CONF_CLOUD]}: {err}"
                ) from err
            record = {"client": client, "entries": set()}
            registry[key] = record
        else:
            # Do not silently reuse a logged-in client if a config entry has
            # different credentials for the same cloud username.
            if not record["client"].credentials_match(
                entry.data[CONF_USERNAME],
                entry.data[CONF_PASSWORD],
                entry.data[CONF_CLOUD],
            ):
                raise ConfigEntryNotReady(
                    "Multiple passwords are configured for the same cloud account. "
                    "Update the appliance entries to use the same credentials."
                )

        record["entries"].add(entry.entry_id)
        client = record["client"]

    platforms_forwarding_started = False
    try:
        # Include coordinator construction in the guarded setup block so even
        # an initialization error releases this entry's shared-client reference.
        coordinator = MideaCloudCoordinator(
            hass,
            client,
            int(entry.data[CONF_APPLIANCE_ID]),
            entry.data[CONF_APPLIANCE_NAME],
        )
        await coordinator.async_config_entry_first_refresh()
        hass.data.setdefault(DOMAIN, {})[entry.entry_id] = coordinator
        platforms_forwarding_started = True
        await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    except BaseException:
        # Forwarding may have loaded some platforms before another platform
        # failed. Release the client only after those partial platforms unload;
        # otherwise they may still hold a coordinator using this client.
        rollback_complete = True
        if platforms_forwarding_started:
            try:
                rollback_complete = await hass.config_entries.async_unload_platforms(
                    entry, PLATFORMS
                )
            except Exception:
                rollback_complete = False
                _LOGGER.exception("Failed to roll back partially loaded platforms")
        if rollback_complete:
            hass.data.get(DOMAIN, {}).pop(entry.entry_id, None)
            await _release_client(hass, key, entry.entry_id)
        else:
            _LOGGER.error(
                "Could not unload partially loaded platforms for %s; "
                "keeping its shared cloud client alive",
                entry.entry_id,
            )
        raise
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload an appliance and release its shared cloud client reference."""
    if unloaded := await hass.config_entries.async_unload_platforms(entry, PLATFORMS):
        hass.data[DOMAIN].pop(entry.entry_id, None)
        await _release_client(hass, _account_key(entry), entry.entry_id)
    return unloaded
