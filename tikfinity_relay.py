"""Authenticated Discord webhook-to-GoonBot relay for verified TikTok LIVE starts.

Only a message created by the configured private-channel incoming webhook is
eligible; neither an ordinary Discord user nor a bot can spoof webhook_id.
The outgoing announcement always uses hard-coded content and allowed mentions.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import time
from pathlib import Path

import discord

CONTENT = "@everyone Hey y'all, I'm live! Come join the stream!\n\nTikTok: https://www.tiktok.com/@GFerryGoon\nTwitch: https://www.twitch.tv/gferrygoon"
STATE_FILE = "tikfinity_relay_rooms.json"
ROOM = re.compile(r"[0-9]{5,25}")
FIELDS = frozenset(("version", "event", "creator", "room_id", "observed_at"))
MAX_AGE_SECONDS = 300


def relay_enabled(env=None):
    env = os.environ if env is None else env
    return env.get("TIKFINITY_RELAY_ENABLED", "").strip() == "1"


def _id(value):
    if isinstance(value, bool):
        return None
    raw = str(value or "")
    return int(raw) if raw.isdigit() and int(raw) > 0 else None


class RelayConfig:
    def __init__(self, env, general_channel_id):
        self.guild_id = _id(env.get("TIKFINITY_RELAY_GUILD_ID"))
        self.channel_id = _id(env.get("TIKFINITY_RELAY_CHANNEL_ID"))
        self.webhook_id = _id(env.get("TIKFINITY_RELAY_WEBHOOK_ID"))
        self.general_id = _id(general_channel_id)
        if not all((self.guild_id, self.channel_id, self.webhook_id, self.general_id)):
            raise ValueError("All relay IDs and GENERAL_CHANNEL_ID required")
        if self.channel_id == self.general_id:
            raise ValueError("Relay must be separate from General")

    def authorized(self, message):
        return (
            _id(getattr(message, "webhook_id", None)) == self.webhook_id
            and _id(getattr(getattr(message, "channel", None), "id", None)) == self.channel_id
            and _id(getattr(getattr(message, "guild", None), "id", None)) == self.guild_id
        )


def _no_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate field")
        result[key] = value
    return result


def relay_room(message, cfg, now=None):
    """Validate Discord's webhook metadata and strict fixed-schema event."""
    if not cfg.authorized(message):
        return None
    now = time.time() if now is None else now
    try:
        created = message.created_at.timestamp()
        if not now - MAX_AGE_SECONDS <= created <= now + 30:
            return None
        content = message.content
        if not isinstance(content, str) or len(content) > 400:
            return None
        payload = json.loads(content, object_pairs_hook=_no_duplicate_keys)
        if not isinstance(payload, dict) or frozenset(payload) != FIELDS:
            return None
        if type(payload["version"]) is not int or payload["version"] != 1:
            return None
        if payload["event"] != "tiktok_live_start" or payload["creator"] != "gferrygoon":
            return None
        timestamp = payload["observed_at"]
        if type(timestamp) is not int or not now - MAX_AGE_SECONDS <= timestamp <= now + 30:
            return None
        # Room ID must be a string so JS/JSON never silently rounds large IDs.
        room = payload["room_id"]
        return room if isinstance(room, str) and ROOM.fullmatch(room) else None
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return None


class RelayLedger:
    """Multiple processes sharing one data directory cannot reserve the same room.

    A room is write-ahead reserved before Discord send; retrying ambiguous
    deliveries risks a duplicate @everyone. The short lock fails closed if a
    prior process crashes while holding it, until the operator verifies it.
    """
    def __init__(self, data_dir):
        self.path = Path(data_dir) / STATE_FILE

    def reserve(self, room):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.path.with_suffix(".lock")
        try:
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            raise RuntimeError("Room ledger is locked")
        try:
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                data = {}
            if not isinstance(data, dict) or any(not ROOM.fullmatch(key) or type(val) is not int for key, val in data.items()):
                raise ValueError("Invalid room ledger")
            if room in data:
                return False
            data[room] = int(time.time())
            tmp = self.path.with_suffix(".tmp")
            with tmp.open("w", encoding="utf-8") as handle:
                json.dump(data, handle, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.path)
            return True
        finally:
            os.close(lock_fd)
            lock_path.unlink()


class TikFinityRelay:
    def __init__(self, bot, cfg, ledger, log=print):
        self.bot = bot
        self.cfg = cfg
        self.ledger = ledger
        self.log = log
        self.lock = asyncio.Lock()

    async def handle(self, message):
        room = relay_room(message, self.cfg)
        if room is None:
            return False
        async with self.lock:
            # Only the configured General channel in the same guild is allowed.
            # Do not use caller-supplied destinations or message/mention text.
            try:
                channel = self.bot.get_channel(self.cfg.general_id) or await self.bot.fetch_channel(self.cfg.general_id)
                if (_id(getattr(channel, "id", None)) != self.cfg.general_id or
                        _id(getattr(getattr(channel, "guild", None), "id", None)) != self.cfg.guild_id or
                        not callable(getattr(channel, "send", None))):
                    self.log("[tikfinity relay] General channel verification failed; no announcement")
                    return False
                # Reservation failure/corrupt state aborts the send.
                if not self.ledger.reserve(room):
                    return False
            except Exception:
                self.log("[tikfinity relay] channel or durable room state unavailable; no announcement")
                return False
            try:
                sent = await channel.send(
                    content=CONTENT,
                    allowed_mentions=discord.AllowedMentions(
                        everyone=True, users=False, roles=False, replied_user=False,
                    ),
                    suppress_embeds=True,
                )
            except Exception:
                self.log("[tikfinity relay] Discord send uncertain; reserved room will NOT auto-retry")
                return False
            self.log("[tikfinity relay] GoonBot posted LIVE announcement" if getattr(sent, "mention_everyone", False)
                     else "[tikfinity relay] GoonBot posted; everyone mention not verified")
            return True


def load_live_relay(bot, *, general_channel_id, data_dir, env=None):
    env = os.environ if env is None else env
    if not relay_enabled(env):
        return None
    try:
        config = RelayConfig(env, general_channel_id)
        relay = TikFinityRelay(bot, config, RelayLedger(data_dir))
        print("[tikfinity relay] enabled; only authenticated scoped webhook events accepted")
        return relay
    except ValueError:
        print("[tikfinity relay] invalid/missing config; disabled, no announcements")
        return None
