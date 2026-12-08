"""Regression tests for the shared Midea cloud client."""

import asyncio
import pathlib
import sys
import types
import unittest
from unittest.mock import AsyncMock

package = types.ModuleType("_mcc_test")
package.__path__ = [
    str(pathlib.Path(__file__).resolve().parents[1]
        / "custom_components" / "midea_cloud_control")
]
sys.modules[package.__name__] = package

from _mcc_test.client import CloudError, MideaCloudClient, StateResponse


def make_state(**overrides):
    result = StateResponse.__new__(StateResponse)
    values = {
        "power_on": True,
        "target_temperature": 23.5,
        "operational_mode": 4,
        "fan_speed": 102,
        "eco": False,
        "swing_mode": 0,
        "turbo": False,
        "fahrenheit": False,
        "sleep": False,
        "freeze_protection": False,
        "follow_me": False,
        "purifier": False,
        "target_humidity": 40,
        "aux_heat": False,
        "independent_aux_heat": False,
        **overrides,
    }
    for field, value in values.items():
        setattr(result, field, value)
    return result


class SharedClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = MideaCloudClient(
            "test@example.invalid", "not-a-password", "NetHome Plus"
        )

    async def test_read_modify_write_is_serialized(self):
        current = make_state()
        events = []

        async def query(_):
            events.append("read")
            await asyncio.sleep(0)
            return current

        async def send(_, command):
            events.append("write")
            await asyncio.sleep(0)
            command.tobytes()
            current.target_temperature = command.target_temperature
            current.fan_speed = command.fan_speed
            return current

        self.client._query_unlocked = AsyncMock(side_effect=query)
        self.client._send = AsyncMock(side_effect=send)

        await asyncio.gather(
            self.client.set_state(1, target_temperature=24),
            self.client.set_state(2, fan_speed=60),
        )

        self.assertEqual(events, ["read", "write", "read", "write"])
        self.assertEqual(current.target_temperature, 24)
        self.assertEqual(current.fan_speed, 60)

    async def test_five_appliances_share_one_serialized_client(self):
        active_requests = 0
        max_active_requests = 0
        appliance_ids = []

        async def query(appliance_id):
            nonlocal active_requests, max_active_requests
            active_requests += 1
            max_active_requests = max(max_active_requests, active_requests)
            appliance_ids.append(appliance_id)
            await asyncio.sleep(0)
            active_requests -= 1
            return make_state()

        self.client._query_unlocked = AsyncMock(side_effect=query)

        results = await asyncio.gather(
            *(self.client.query(appliance_id) for appliance_id in range(100, 105))
        )

        self.assertEqual(len(results), 5)
        self.assertEqual(sorted(appliance_ids), [100, 101, 102, 103, 104])
        self.assertEqual(max_active_requests, 1)
        self.assertEqual(self.client._query_unlocked.await_count, 5)

    async def test_query_reconnects_and_retries_read_once(self):
        self.client._query_once = AsyncMock(
            side_effect=[CloudError("expired session"), make_state()]
        )
        self.client.connect = AsyncMock()

        result = await self.client.query(123)

        self.assertIsInstance(result, StateResponse)
        self.client.connect.assert_awaited_once()
        self.assertEqual(self.client._query_once.await_count, 2)

    async def test_failed_reconnect_does_not_start_cooldown(self):
        self.client._query_once = AsyncMock(side_effect=[
            CloudError("expired session"),
            CloudError("expired session"),
            make_state(),
        ])
        self.client.connect = AsyncMock(side_effect=[
            CloudError("temporary login failure"),
            None,
        ])

        with self.assertRaises(CloudError):
            await self.client.query(123)

        result = await self.client.query(123)

        self.assertIsInstance(result, StateResponse)
        self.assertEqual(self.client.connect.await_count, 2)
        self.assertEqual(self.client._query_once.await_count, 3)

    async def test_set_state_passes_beep_flag_to_command(self):
        self.client._query_unlocked = AsyncMock(return_value=make_state())
        sent_commands = []

        async def send(_, command):
            sent_commands.append(command)
            return make_state()

        self.client._send = AsyncMock(side_effect=send)

        await self.client.set_state(123, beep=True, power_on=True)
        await self.client.set_state(123, power_on=False)

        self.assertTrue(sent_commands[0].beep_on)
        self.assertFalse(sent_commands[1].beep_on)

    async def test_write_is_never_retried(self):
        self.client._query_unlocked = AsyncMock(return_value=make_state())
        self.client._send = AsyncMock(
            side_effect=CloudError("write acknowledgement timed out")
        )

        with self.assertRaises(CloudError):
            await self.client.set_state(123, target_temperature=24)

        self.client._send.assert_awaited_once()

    async def test_shared_client_matches_exact_cloud_credentials(self):
        self.assertTrue(
            self.client.credentials_match(
                "TEST@example.invalid", "not-a-password", "NetHome Plus"
            )
        )
        self.assertFalse(
            self.client.credentials_match(
                "test@example.invalid", "different-password", "NetHome Plus"
            )
        )
        self.assertFalse(
            self.client.credentials_match(
                "test@example.invalid", "not-a-password", "Ariston Clima"
            )
        )

    async def test_failed_login_closes_owned_http_session(self):
        import _mcc_test.client as client_module

        session = AsyncMock()
        cloud = types.SimpleNamespace(login=AsyncMock(return_value=False))
        original_factory = client_module.get_midea_cloud
        client_module.get_midea_cloud = lambda *args: cloud
        self.client._session = session
        self.client._owns_session = True
        try:
            with self.assertRaises(CloudError):
                await self.client.connect()
        finally:
            client_module.get_midea_cloud = original_factory

        session.close.assert_awaited_once()
        self.assertIsNone(self.client._session)

    async def test_close_does_not_close_home_assistant_session(self):
        session = AsyncMock()
        self.client._session = session
        self.client._owns_session = False

        await self.client.close()

        session.close.assert_not_awaited()
        self.assertIs(self.client._session, session)

    async def test_close_closes_client_owned_session(self):
        session = AsyncMock()
        self.client._session = session
        self.client._owns_session = True

        await self.client.close()

        session.close.assert_awaited_once()
        self.assertIsNone(self.client._session)

    async def test_unknown_state_field_is_rejected(self):
        with self.assertRaises(ValueError):
            await self.client.set_state(123, made_up_field=True)

    async def test_empty_change_is_rejected(self):
        with self.assertRaises(ValueError):
            await self.client.set_state(123)


if __name__ == "__main__":
    unittest.main()
