"""Local TikFinity companion. Default: one local socket, diagnostics only, NO pings.

Run on the Windows PC running TikFinity, not on Render. An actual verified
TikFinity LIVE-start event name and room/owner paths are required to send.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

WS_URL = "ws://127.0.0.1:21213/"
TIKTOK_HANDLE = "gferrygoon"
TIKTOK_URL = "https://www.tiktok.com/@GFerryGoon"
TWITCH_URL = "https://www.twitch.tv/gferrygoon"
MESSAGE = "@everyone Hey y'all, I'm live! Come join the stream!\n\nTikTok: " + TIKTOK_URL + "\nTwitch: " + TWITCH_URL
BLOCKED = {
    "connected", "disconnected", "websocketconnected", "websocketdisconnected",
    "ready", "welcome", "handshake", "hello", "ping", "pong", "error",
    "chat", "comment", "comments", "gift", "like", "likes", "follow", "share",
    "subscribe", "subscription", "roomuser", "member", "join", "social",
    "emote", "envelope", "questionnew", "liveintro",
    "streamend", "streamended", "liveend", "roomend",
}
END = {"streamend", "streamended", "liveend", "roomend"}
ROOM_PATTERN = re.compile(r"[0-9]{5,25}")
PATH_PATTERN = re.compile(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*")
WEBHOOK_PATTERN = re.compile(r"/api/(?:v10/)?webhooks/[0-9]+/[A-Za-z0-9_-]+")


def norm(value):
    return "".join(ch for ch in str(value or "").lower() if ch.isalnum())


def field(record, path):
    if not path or not PATH_PATTERN.fullmatch(path):
        return None
    for key in path.split("."):
        if not isinstance(record, dict):
            return None
        record = record.get(key)
    return record


def room_key(value):
    value = str(value or "")
    return value if ROOM_PATTERN.fullmatch(value) else None


def event_name(record):
    # Official TikFinity envelope has event and data. No guess from arbitrary
    # nested fields or raw strings; never interpret a socket handshake as LIVE.
    value = record.get("event")
    return norm(value) if isinstance(value, str) else ""


def frames(raw):
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError, UnicodeError):
        return []
    return [x for x in (obj if isinstance(obj, list) else [obj]) if isinstance(x, dict)]


def diagnostic(record):
    """Log only event names and relevant key paths, never viewer payloads."""
    found = []
    def visit(node, prefix="", depth=0):
        if depth > 6 or not isinstance(node, dict):
            return
        for name, value in list(node.items())[:100]:
            if not isinstance(name, str) or not name.isidentifier():
                continue
            path = f"{prefix}.{name}" if prefix else name
            key = norm(name)
            if key in {"roomid", "liveroomid"} and room_key(value):
                found.append(f"{path}=<room id>")
            elif isinstance(value, str) and value.lstrip("@").casefold() == TIKTOK_HANDLE:
                found.append(f"{path}=GFerryGoon")
            if isinstance(value, dict):
                visit(value, path, depth + 1)
    visit(record)
    return f"event={event_name(record)[:80] or '<unknown>'}; " + (", ".join(found) or "no matching room/owner fields")


class Config:
    def __init__(self, env, sending=False):
        self.sending = sending
        self.start = {norm(x) for x in env.get("TIKFINITY_VERIFIED_LIVE_START_EVENTS", "").split(",")} - {""}
        if self.start & BLOCKED:
            raise ValueError("Connection, LIVE-end and viewer interaction events cannot be configured as LIVE starts.")
        self.room_path = env.get("TIKFINITY_ROOM_ID_PATH", "")
        self.owner_path = env.get("TIKFINITY_CREATOR_PATH", "")
        supplied_paths = [p for p in (self.room_path, self.owner_path) if p]
        if any(not PATH_PATTERN.fullmatch(p) for p in supplied_paths):
            raise ValueError("Room and creator paths must be dot-separated field names.")
        self.webhook = env.get("DISCORD_LIVE_WEBHOOK_URL", "").strip()
        self.channel = env.get("DISCORD_GENERAL_CHANNEL_ID", "").strip()
        state_root = Path(env.get("LOCALAPPDATA") or Path.home()) / "GoonBotLive"
        self.state_path = Path(env.get("TIKFINITY_LOCAL_STATE_PATH") or state_root / "announced_rooms.json")
        if sending:
            if not self.start or not self.room_path or not self.owner_path:
                raise ValueError("Verified LIVE-start event, room ID and creator paths are required before sending.")
            if not self.channel.isdigit() or not valid_webhook(self.webhook):
                raise ValueError("Provide the #general channel ID and a valid Discord HTTPS webhook URL.")

    def room_for_start(self, record):
        if event_name(record) not in self.start:
            return None
        owner = field(record, self.owner_path)
        if not isinstance(owner, str) or owner.lstrip("@").casefold() != TIKTOK_HANDLE:
            return None
        return room_key(field(record, self.room_path))


def valid_webhook(url):
    try:
        p = urlsplit(url)
        return (
            p.scheme == "https" and p.netloc == "discord.com"
            and WEBHOOK_PATTERN.fullmatch(p.path) is not None
            and not p.query and not p.fragment
        )
    except ValueError:
        return False


@contextlib.contextmanager
def single_instance(path):
    """OS lock is released even on crash; don't start two publishers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(path.name + ".lock")
    with open(lock_path, "a+b") as fp:
        if sys.platform == "win32":
            import msvcrt
            if fp.tell() == 0:
                fp.write(b"0")
                fp.flush()
            fp.seek(0)
            msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


class Ledger:
    """Room IDs survive disconnections, stream-end events and process restarts.

    Reserve BEFORE sending: if a request reaches Discord but its response is
    lost, never retry that room automatically and risk duplicate @everyone.
    Invalid or unwritable state fails closed; never silently erase it.
    """
    def __init__(self, path):
        self.path = path
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            data = {}
        if not isinstance(data, dict) or any(not room_key(x) or not isinstance(y, dict) for x, y in data.items()):
            raise ValueError("Invalid announcement ledger; inspect it before enabling sends.")
        self.data = data

    def _save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        with tmp.open("w", encoding="utf-8") as fp:
            json.dump(self.data, fp, separators=(",", ":"))
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp, self.path)

    def reserve(self, room):
        if not room_key(room) or room in self.data:
            return False
        self.data[room] = {"status": "reserved", "time": int(time.time())}
        self._save()
        return True

    def record(self, room, status):
        self.data[room]["status"] = status
        self._save()


async def verify_channel(http, cfg):
    # GET an authenticated webhook's own metadata. Never print its URL/token.
    async with http.get(cfg.webhook, allow_redirects=False) as result:
        if result.status != 200:
            return False
        try:
            data = await result.json()
        except Exception:
            return False
        return isinstance(data, dict) and str(data.get("channel_id")) == cfg.channel


async def send_announcement(http, cfg):
    payload = {
        "content": MESSAGE,
        "allowed_mentions": {"parse": ["everyone"], "users": [], "roles": []},
        "flags": 4,  # Suppress link embeds but keep both URLs clickable.
    }
    # Discord returns an actual sent message with wait=true. 429 means the
    # request was rejected, so retry a bounded number of times only then.
    for attempt in range(3):
        try:
            async with http.post(cfg.webhook, params={"wait": "true"}, json=payload,
                                 allow_redirects=False) as response:
                if response.status == 200:
                    try:
                        data = await response.json()
                    except Exception:
                        return "delivered_unverified"
                    if not isinstance(data, dict) or not data.get("id"):
                        return "delivered_unverified"
                    return "sent" if data.get("mention_everyone") is True else "sent_mention_unverified"
                if response.status == 429 and attempt < 2:
                    try:
                        data = await response.json()
                        delay = float(data["retry_after"])
                    except (ValueError, TypeError, KeyError, aiohttp.ClientError):
                        return "rate_limited"
                    if not 0 <= delay <= 30:
                        return "rate_limited"
                    await asyncio.sleep(delay)
                    continue
                if response.status >= 500:
                    return "delivery_uncertain"
                return f"rejected_http_{response.status}"
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return "delivery_uncertain"
    return "rate_limited"


class Companion:
    def __init__(self, cfg, ledger=None, sender=None, log=print):
        self.cfg = cfg
        self.ledger = ledger
        self.sender = sender
        self.log = log
        self.logged = set()
        self.observed = set()

    async def handle(self, record):
        result = diagnostic(record)
        if result not in self.logged:
            # Bound diagnostics memory without collecting chat/gift details.
            if len(self.logged) < 10000:
                self.logged.add(result)
                self.log(result)
        room = self.cfg.room_for_start(record)
        if not room:
            return
        if not self.cfg.sending:
            if room not in self.observed:
                self.observed.add(room)
                self.log("DRY RUN: verified-shape start for GFerryGoon; would send one announcement.")
            return
        if not self.ledger.reserve(room):
            return
        status = await self.sender()
        self.ledger.record(room, status)
        self.log(f"Discord announcement: {status}")
        if status != "sent":
            self.log("Check Discord manually before taking any further action; this room will not auto-retry.")


async def run(cfg):
    timeout = aiohttp.ClientTimeout(total=15, sock_connect=8)
    async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as http:
        ledger = Ledger(cfg.state_path) if cfg.sending else None
        if cfg.sending and not await verify_channel(http, cfg):
            raise ValueError("Webhook channel verification failed. No announcement has been sent.")

        async def announce():
            return await send_announcement(http, cfg)

        companion = Companion(cfg, ledger, announce, log=lambda msg: print(msg, flush=True))
        delay = 2
        print("Listening on this PC only. " + ("Sending enabled for verified GFerryGoon LIVE starts." if cfg.sending
                                             else "DRY RUN; Discord will not be contacted."), flush=True)
        while True:
            try:
                async with http.ws_connect(WS_URL, heartbeat=20, max_msg_size=1024*1024) as ws:
                    print("Local TikFinity socket connected; NOT evidence of a LIVE.", flush=True)
                    delay = 2
                    async for message in ws:
                        if message.type in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                            for event in frames(message.data):
                                await companion.handle(event)
                        elif message.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError):
                print("Local TikFinity unavailable; retrying.", flush=True)
            # No reset of rooms on socket disconnect, reconnect, or stream end:
            # a different stable room ID is the only eligible new announcement.
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--send", action="store_true", help="Enable announcements only after validation and channel setup.")
    args = parser.parse_args()
    try:
        cfg = Config(os.environ, sending=args.send)
        if cfg.sending:
            with single_instance(cfg.state_path):
                asyncio.run(run(cfg))
        else:
            asyncio.run(run(cfg))
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        # Never emit exception text from network requests: it may contain the
        # webhook's secret URL. Explicit validation ValueErrors are safe.
        if isinstance(exc, ValueError):
            print("Configuration/state validation failed; no automatic sends.")
        else:
            print(f"Stopped safely ({exc.__class__.__name__}); inspect configuration/state. No automatic retry.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
