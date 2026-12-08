"""Home Assistant config-entry lifecycle tests using lightweight HA stubs."""

import asyncio
import importlib
import sys
import types
import unittest
from unittest.mock import AsyncMock

# The project CI intentionally tests without installing the full Home Assistant
# runtime. Stub only the HA interfaces imported by the integration entrypoint.
def _module(name):
    module = types.ModuleType(name)
    sys.modules[name] = module
    return module


ha = _module("homeassistant")
ha.__path__ = []
config_entries = _module("homeassistant.config_entries")
config_entries.ConfigEntry = object
const = _module("homeassistant.const")
const.CONF_PASSWORD = "password"
const.CONF_USERNAME = "username"
core = _module("homeassistant.core")
core.HomeAssistant = object
exceptions = _module("homeassistant.exceptions")


class ConfigEntryNotReady(Exception):
    pass


exceptions.ConfigEntryNotReady = ConfigEntryNotReady
helpers = _module("homeassistant.helpers")
helpers.__path__ = []
aiohttp_client = _module("homeassistant.helpers.aiohttp_client")
aiohttp_client.async_get_clientsession = lambda hass: hass.session

package = types.ModuleType("_mcc_setup_test")
package.__path__ = [
    str(__import__("pathlib").Path(__file__).resolve().parents[1]
        / "custom_components" / "midea_cloud_control")
]
sys.modules[package.__name__] = package

const_module = types.ModuleType("_mcc_setup_test.const")
const_module.CONF_APPLIANCE_ID = "appliance_id"
const_module.CONF_APPLIANCE_NAME = "appliance_name"
const_module.CONF_CLOUD = "cloud"
const_module.DOMAIN = "midea_cloud_control"
const_module.PLATFORMS = ["climate"]
sys.modules[const_module.__name__] = const_module

coordinator_module = types.ModuleType("_mcc_setup_test.coordinator")


class FakeCoordinator:
    def __init__(self, hass, client, appliance_id, name):
        self.client = client
        self.appliance_id = appliance_id
        self.name = name

    async def async_config_entry_first_refresh(self):
        return None


coordinator_module.MideaCloudCoordinator = FakeCoordinator
sys.modules[coordinator_module.__name__] = coordinator_module

integration = importlib.import_module("_mcc_setup_test.__init__")


class FakeClient:
    instances = []

    def __init__(self, username, password, cloud, session=None):
        self.username = username
        self.password = password
        self.cloud = cloud
        self.session = session
        self.connect = AsyncMock()
        self.close = AsyncMock()
        type(self).instances.append(self)

    def credentials_match(self, username, password, cloud):
        return (
            self.username.strip().casefold() == username.strip().casefold()
            and self.password == password
            and self.cloud == cloud
        )


class FakeConfigEntries:
    def __init__(self):
        self.forwarded = []
        self.unloaded = []
        self.forward_error = None
        self.unload_result = True

    async def async_forward_entry_setups(self, entry, platforms):
        self.forwarded.append(entry.entry_id)
        if self.forward_error:
            raise self.forward_error

    async def async_unload_platforms(self, entry, platforms):
        self.unloaded.append(entry.entry_id)
        return self.unload_result


class FakeHass:
    def __init__(self):
        self.data = {}
        self.session = object()
        self.config_entries = FakeConfigEntries()


def make_entry(entry_id, appliance_id, password="pw", username="user@example.com"):
    return types.SimpleNamespace(
        entry_id=entry_id,
        data={
            "username": username,
            "password": password,
            "cloud": "Ariston Clima",
            "appliance_id": appliance_id,
            "appliance_name": f"AC {appliance_id}",
        },
    )


class ConfigEntryLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        FakeClient.instances.clear()
        integration.MideaCloudClient = FakeClient

    async def test_five_entries_share_one_client_and_close_after_last_unload(self):
        hass = FakeHass()
        entries = [make_entry(f"entry-{i}", 100 + i) for i in range(5)]

        results = await asyncio.gather(
            *(integration.async_setup_entry(hass, entry) for entry in entries)
        )

        self.assertEqual(results, [True] * 5)
        self.assertEqual(len(FakeClient.instances), 1)
        client = FakeClient.instances[0]
        client.connect.assert_awaited_once()
        registry = hass.data[integration._CLIENTS_KEY]
        record = registry[("Ariston Clima", "user@example.com")]
        self.assertEqual(record["entries"], {entry.entry_id for entry in entries})

        unload_results = await asyncio.gather(
            *(integration.async_unload_entry(hass, entry) for entry in entries)
        )

        self.assertEqual(unload_results, [True] * 5)
        client.close.assert_awaited_once()
        self.assertEqual(hass.data[integration._CLIENTS_KEY], {})
        self.assertEqual(hass.data["midea_cloud_control"], {})

    async def test_different_password_is_rejected_without_damaging_shared_client(self):
        hass = FakeHass()
        first = make_entry("entry-1", 101)
        second = make_entry("entry-2", 102, password="wrong")

        await integration.async_setup_entry(hass, first)
        with self.assertRaises(ConfigEntryNotReady):
            await integration.async_setup_entry(hass, second)

        client = FakeClient.instances[0]
        self.assertEqual(
            hass.data[integration._CLIENTS_KEY][("Ariston Clima", "user@example.com")]["entries"],
            {"entry-1"},
        )
        client.close.assert_not_awaited()

    async def test_failed_platform_forward_rolls_back_entry_reference(self):
        hass = FakeHass()
        entry = make_entry("entry-1", 101)
        hass.config_entries.forward_error = RuntimeError("platform load failed")

        with self.assertRaisesRegex(RuntimeError, "platform load failed"):
            await integration.async_setup_entry(hass, entry)

        client = FakeClient.instances[0]
        client.close.assert_awaited_once()
        self.assertEqual(hass.config_entries.unloaded, ["entry-1"])
        self.assertNotIn("entry-1", hass.data.get("midea_cloud_control", {}))
        self.assertEqual(hass.data[integration._CLIENTS_KEY], {})

    async def test_failed_rollback_keeps_client_for_partially_loaded_platform(self):
        hass = FakeHass()
        entry = make_entry("entry-1", 101)
        hass.config_entries.forward_error = RuntimeError("platform load failed")
        hass.config_entries.unload_result = False

        with self.assertRaisesRegex(RuntimeError, "platform load failed"):
            await integration.async_setup_entry(hass, entry)

        client = FakeClient.instances[0]
        client.close.assert_not_awaited()
        self.assertIn("entry-1", hass.data["midea_cloud_control"])
        self.assertEqual(
            hass.data[integration._CLIENTS_KEY][("Ariston Clima", "user@example.com")]["entries"],
            {"entry-1"},
        )

    async def test_coordinator_initial_refresh_failure_releases_reference(self):
        hass = FakeHass()
        entry = make_entry("entry-1", 101)

        async def fail_refresh(self):
            raise RuntimeError("initial refresh failed")

        original = integration.MideaCloudCoordinator

        class FailingCoordinator(FakeCoordinator):
            async_config_entry_first_refresh = fail_refresh

        integration.MideaCloudCoordinator = FailingCoordinator
        try:
            with self.assertRaisesRegex(RuntimeError, "initial refresh failed"):
                await integration.async_setup_entry(hass, entry)
        finally:
            integration.MideaCloudCoordinator = original

        FakeClient.instances[0].close.assert_awaited_once()
        self.assertEqual(hass.data[integration._CLIENTS_KEY], {})
        self.assertNotIn("entry-1", hass.data.get("midea_cloud_control", {}))

    async def test_failed_unload_keeps_shared_client_reference(self):
        hass = FakeHass()
        entry = make_entry("entry-1", 101)
        await integration.async_setup_entry(hass, entry)

        async def fail_unload(entry, platforms):
            return False

        hass.config_entries.async_unload_platforms = fail_unload
        self.assertFalse(await integration.async_unload_entry(hass, entry))
        FakeClient.instances[0].close.assert_not_awaited()
        self.assertEqual(
            hass.data[integration._CLIENTS_KEY][("Ariston Clima", "user@example.com")]["entries"],
            {"entry-1"},
        )


if __name__ == "__main__":
    unittest.main()
