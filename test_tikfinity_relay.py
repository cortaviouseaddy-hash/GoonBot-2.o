"""Offline webhook authorization, relay handling and persistent room deduplication."""
import asyncio
import ast
from pathlib import Path
import json
import tempfile
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock

import tikfinity_relay as relay

ENV = {
    "TIKFINITY_RELAY_ENABLED": "1",
    "TIKFINITY_RELAY_GUILD_ID": "777",
    "TIKFINITY_RELAY_CHANNEL_ID": "999",
    "TIKFINITY_RELAY_WEBHOOK_ID": "123",
}


def event(room="123456789", **changes):
    payload = {"version": 1, "event": "tiktok_live_start", "creator": "gferrygoon",
               "room_id": room, "observed_at": int(time.time())}
    payload.update(changes)
    return payload


def message(payload=None, *, webhook=123, channel=999, guild=777):
    return NS(webhook_id=webhook, channel=NS(id=channel), guild=NS(id=guild),
              created_at=datetime.now(timezone.utc), content=json.dumps(payload if payload is not None else event()))


class MemoryLedger:
    def __init__(self):
        self.rooms = set()

    def reserve(self, room):
        if room in self.rooms:
            return False
        self.rooms.add(room)
        return True


class TestRelay(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cfg = relay.RelayConfig(ENV, 666)
        self.channel = NS(id=666, guild=NS(id=777), send=AsyncMock(return_value=NS(mention_everyone=True)))
        self.bot = NS(get_channel=Mock(return_value=self.channel), fetch_channel=AsyncMock())
        self.ledger = MemoryLedger()
        self.worker = relay.TikFinityRelay(self.bot, self.cfg, self.ledger, log=lambda _: None)

    def test_fail_closed_configuration(self):
        self.assertIsNone(relay.load_live_relay(self.bot, general_channel_id=666, data_dir="unused", env={}))
        self.assertIsNone(relay.load_live_relay(self.bot, general_channel_id=999, data_dir="unused", env=ENV))
        self.assertIsNone(relay.load_live_relay(self.bot, general_channel_id=666, data_dir="unused",
                                                env={**ENV, "TIKFINITY_RELAY_WEBHOOK_ID": ""}))

    async def test_spoofing_wrong_id_channel_guild_and_ordinary_user(self):
        for msg in (message(webhook=None), message(webhook=124), message(channel=666), message(guild=778)):
            self.assertFalse(await self.worker.handle(msg))
        self.channel.send.assert_not_awaited()
        self.assertEqual(self.ledger.rooms, set())

    async def test_invalid_payloads_stale_creator_and_injection(self):
        for payload in (event(creator="someone-else"), event(event="connected"), event(room=123456789),
                        event(observed_at=int(time.time())-301), event(observed_at=int(time.time())+31),
                        event(version=True), event(content="@everyone arbitrary text"),
                        event(room="@everyone"), event(room="1234")):
            self.assertFalse(await self.worker.handle(message(payload)))
        stale = message()
        stale.created_at = datetime.fromtimestamp(time.time()-301, timezone.utc)
        self.assertFalse(await self.worker.handle(stale))
        self.channel.send.assert_not_awaited()

    async def test_exact_public_content_actual_bot_once_per_room(self):
        self.assertTrue(await self.worker.handle(message()))
        self.assertFalse(await self.worker.handle(message()))
        self.assertEqual(self.channel.send.await_count, 1)
        kwargs = self.channel.send.await_args.kwargs
        self.assertEqual(kwargs["content"], "@everyone Hey y'all, I'm live! Come join the stream!\n\n"
                         "TikTok: https://www.tiktok.com/@GFerryGoon\nTwitch: https://www.twitch.tv/gferrygoon")
        self.assertEqual(kwargs["allowed_mentions"].to_dict(), {"parse": ["everyone"]})
        self.assertTrue(kwargs["suppress_embeds"])
        self.assertTrue(await self.worker.handle(message(event("123456790"))))
        self.assertEqual(self.channel.send.await_count, 2)

    async def test_concurrent_duplicate(self):
        results = await asyncio.gather(self.worker.handle(message()), self.worker.handle(message()))
        self.assertCountEqual(results, [True, False])
        self.channel.send.assert_awaited_once()

    async def test_wrong_general_guild_and_failed_state_no_send(self):
        self.channel.guild.id = 778
        self.assertFalse(await self.worker.handle(message()))
        self.channel.guild.id = 777
        self.worker.ledger = Mock()
        self.worker.ledger.reserve.side_effect = OSError("disk")
        self.assertFalse(await self.worker.handle(message()))
        self.channel.send.assert_not_awaited()

    async def test_ambiguous_post_no_duplicate_retry(self):
        self.channel.send.side_effect = TimeoutError()
        self.assertFalse(await self.worker.handle(message()))
        self.assertFalse(await self.worker.handle(message()))
        self.channel.send.assert_awaited_once()

    async def test_main_on_message_dispatches_before_bot_filter(self):
        # Compile only the real entry-point function; do not import main (which
        # initializes the production bot, data paths and schedulers).
        source = globals().get("MAIN_SOURCE")
        if source is None:
            source = Path(__file__).with_name("main.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        fn = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "on_message")
        fn.decorator_list = []
        scope = {"discord": relay.discord, "bot": NS(_tikfinity_relay=self.worker),
                 "relay_enabled": lambda: True}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "main-on-message", "exec"), scope)
        await scope["on_message"](message())
        self.channel.send.assert_awaited_once()
        await scope["on_message"](message(webhook=124))
        self.channel.send.assert_awaited_once()

    async def test_disk_state_survives_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            l1 = relay.RelayLedger(folder)
            self.assertTrue(l1.reserve("123456789"))
            l2 = relay.RelayLedger(folder)
            self.assertFalse(l2.reserve("123456789"))
            self.assertTrue(l2.reserve("123456790"))
            l2.path.write_text("corrupt", encoding="utf-8")
            with self.assertRaises(ValueError):
                l2.reserve("123456791")


if __name__ == "__main__":
    unittest.main()
