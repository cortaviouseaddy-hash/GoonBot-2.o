"""Offline tests; no sockets/Discord requests or production data."""
import asyncio
import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import tikfinity_local_companion as m

# Deliberately fictitious event name, not a claim about TikFinity's API.
START = "verifiedFixtureStart"
FIXTURE_ENV = {
    "TIKFINITY_VERIFIED_LIVE_START_EVENTS": START,
    "TIKFINITY_ROOM_ID_PATH": "data.roomId",
    "TIKFINITY_CREATOR_PATH": "data.owner.uniqueId",
    "DISCORD_LIVE_WEBHOOK_URL": "https://discord.com/api/webhooks/123/test-token",
    "DISCORD_GENERAL_CHANNEL_ID": "999",
}


def record(name=START, room="123456789", creator="GFerryGoon"):
    return {"event": name, "data": {"roomId": room, "owner": {"uniqueId": creator},
                                    "comment": "private viewer message"}}


class MemoryLedger:
    # Implies a durable state shared across simulated reconnects/restarts.
    def __init__(self, data=None):
        self.data = {} if data is None else data
    def reserve(self, room):
        if room in self.data:
            return False
        self.data[room] = "reserved"
        return True
    def record(self, room, status):
        self.data[room] = status


class Response:
    def __init__(self, status, data):
        self.status, self.data = status, data
    async def __aenter__(self):
        return self
    async def __aexit__(self, *args):
        pass
    async def json(self):
        return self.data


class OfflineTests(unittest.IsolatedAsyncioTestCase):
    def test_default_observation_and_no_fake_names(self):
        cfg = m.Config({})
        self.assertFalse(cfg.sending)
        self.assertIsNone(cfg.room_for_start(record()))
        with self.assertRaises(ValueError):
            m.Config({}, sending=True)
        for name in ("connected", "websocket_connected", "chat", "gift", "roomUser", "streamEnd"):
            with self.assertRaises(ValueError):
                m.Config({**FIXTURE_ENV, "TIKFINITY_VERIFIED_LIVE_START_EVENTS": name}, sending=True)

    def test_identity_room_and_shape(self):
        cfg = m.Config(FIXTURE_ENV, sending=True)
        self.assertEqual(cfg.room_for_start(record(creator="@GFERRyGoon")), "123456789")
        self.assertIsNone(cfg.room_for_start(record(creator="someone-else")))
        self.assertIsNone(cfg.room_for_start(record(room=None)))
        self.assertIsNone(cfg.room_for_start(record(name="connected")))
        self.assertEqual(m.frames('{"event":"chat","data":{}}'), [{"event": "chat", "data": {}}])
        self.assertEqual(m.frames("connected"), [])
        self.assertNotIn("private viewer message", m.diagnostic(record()))

    async def test_one_send_per_room_across_reconnect_and_end_and_restart(self):
        cfg = m.Config(FIXTURE_ENV, sending=True)
        ledger = MemoryLedger()
        sender = AsyncMock(return_value="sent")
        c = m.Companion(cfg, ledger, sender, log=lambda _: None)
        await c.handle(record())
        await c.handle(record())
        await c.handle(record(name="streamEnd"))
        await c.handle(record())
        c = m.Companion(cfg, MemoryLedger(ledger.data), sender, log=lambda _: None)
        await c.handle(record())
        self.assertEqual(sender.await_count, 1)
        await c.handle(record(room="123456790"))
        self.assertEqual(sender.await_count, 2)

    async def test_dry_run_never_touches_discord_or_ledger(self):
        sender, ledger = AsyncMock(), Mock()
        c = m.Companion(m.Config(FIXTURE_ENV), ledger, sender, log=lambda _: None)
        await c.handle(record())
        await c.handle(record())
        sender.assert_not_awaited()
        ledger.reserve.assert_not_called()

    async def test_ambiguous_delivery_no_duplicate(self):
        cfg = m.Config(FIXTURE_ENV, sending=True)
        ledger = MemoryLedger()
        sender = AsyncMock(return_value="delivery_uncertain")
        c = m.Companion(cfg, ledger, sender, log=lambda _: None)
        await c.handle(record())
        await c.handle(record())
        self.assertEqual(sender.await_count, 1)
        self.assertEqual(ledger.data["123456789"], "delivery_uncertain")

    async def test_failed_reservation_stops_before_post(self):
        ledger = Mock()
        ledger.reserve.side_effect = OSError("disk write failed")
        sender = AsyncMock()
        with self.assertRaises(OSError):
            await m.Companion(m.Config(FIXTURE_ENV, sending=True), ledger, sender, log=lambda _: None).handle(record())
        sender.assert_not_awaited()

    async def test_webhook_scope_and_exact_message(self):
        cfg = m.Config(FIXTURE_ENV, sending=True)
        http = Mock()
        http.get.return_value = Response(200, {"channel_id": "666"})
        self.assertFalse(await m.verify_channel(http, cfg))
        http.get.return_value = Response(200, {"channel_id": "999"})
        self.assertTrue(await m.verify_channel(http, cfg))
        http.post.return_value = Response(200, {"id": "88", "mention_everyone": True})
        self.assertEqual(await m.send_announcement(http, cfg), "sent")
        payload = http.post.call_args.kwargs
        self.assertEqual(payload["params"], {"wait": "true"})
        self.assertFalse(payload["allow_redirects"])
        self.assertEqual(payload["json"]["allowed_mentions"]["parse"], ["everyone"])
        self.assertEqual(payload["json"]["content"], "@everyone Hey y'all, I'm live! Come join the stream!\n\n"
                         "TikTok: https://www.tiktok.com/@GFerryGoon\nTwitch: https://www.twitch.tv/gferrygoon")

    async def test_rate_limit_and_network_failures(self):
        cfg = m.Config(FIXTURE_ENV, sending=True)
        http = Mock()
        http.post.side_effect = [Response(429, {"retry_after": 0}),
                                Response(200, {"id": "88", "mention_everyone": True})]
        self.assertEqual(await m.send_announcement(http, cfg), "sent")
        self.assertEqual(http.post.call_count, 2)
        http.reset_mock()
        http.post.side_effect = asyncio.TimeoutError()
        self.assertEqual(await m.send_announcement(http, cfg), "delivery_uncertain")
        self.assertEqual(http.post.call_count, 1)

    def test_invalid_urls_and_state_failure(self):
        for url in ("http://discord.com/api/webhooks/1/token",
                    "https://discord.com.evil.example/api/webhooks/1/token",
                    "https://discord.com/api/webhooks/1/token?redirect=true"):
            self.assertFalse(m.valid_webhook(url))
        with patch.object(Path, "read_text", return_value="corrupt"):
            with self.assertRaises(ValueError):
                m.Ledger(Path("/unused"))
        with patch.object(Path, "read_text", return_value=json.dumps({"123456789": {"status": "sent"}})):
            ledger = m.Ledger(Path("/unused"))
            self.assertFalse(ledger.reserve("123456789"))

if __name__ == "__main__":
    unittest.main()
