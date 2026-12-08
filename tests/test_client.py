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

    async def test_write_is_never_retried(self):
        self.client._query_unlocked = AsyncMock(return_value=make_state())
        self.client._send = AsyncMock(
            side_effect=CloudError("write acknowledgement timed out")
        )

        with self.assertRaises(CloudError):
            await self.client.set_state(123, target_temperature=24)

        self.client._send.assert_awaited_once()

    async def test_unknown_state_field_is_rejected(self):
        with self.assertRaises(ValueError):
            await self.client.set_state(123, made_up_field=True)

    async def test_empty_change_is_rejected(self):
        with self.assertRaises(ValueError):
            await self.client.set_state(123)


if __name__ == "__main__":
    unittest.main()
