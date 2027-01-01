"""Authenticated outbound bridge for website raid queue jobs.

No listener, Discord token, user-token or browser session is shared with the site.
The site verifies the browser OAuth identity; the bot independently verifies every
member in the configured Discord guild before it touches the authoritative queue.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

import aiohttp

ORIGIN = "https://www.realginc.com"
GUILD_ID = "781379162002030592"
POLL_PATH = "/api/raid/bot/poll"
ACK_PATH = "/api/raid/bot/ack"
MAX_AGE_MS = 15 * 60 * 1000
MAX_RESPONSE = 64 * 1024
HEX_KEY = re.compile(r"^[0-9a-f]{64}$")
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
SNOWFLAKE = re.compile(r"^[1-9][0-9]{9,19}$")
LEASE = re.compile(r"^[0-9a-f]{32,128}$")
CODES = {
    "joined", "already_queued", "updated", "not_member", "sherpa",
    "unknown_activity", "cooldown", "queue_limit", "storage_error", "uncertain",
}
logger = logging.getLogger(__name__)


def result(code: str, message: str, *, activity=None, position=None, total=None):
    if code not in CODES:
        raise ValueError("unknown result code")
    return {"code": code, "activity": activity, "position": position,
            "total": total, "message": message}


def bridge_key(env=None):
    env = os.environ if env is None else env
    if env.get("RAID_QUEUE_BRIDGE_ENABLED", "").strip() != "1":
        return None
    key = env.get("RAID_QUEUE_KEY", "")
    return key if HEX_KEY.fullmatch(key) else None


def signed_request(key: str, path: str, payload: dict, *, now=None, nonce=None):
    if not HEX_KEY.fullmatch(key) or path not in (POLL_PATH, ACK_PATH):
        raise ValueError("invalid bridge configuration")
    stamp = str(int(time.time() if now is None else now))
    nonce = secrets.token_hex(16) if nonce is None else nonce
    if not re.fullmatch(r"[0-9a-f]{32}", nonce):
        raise ValueError("invalid nonce")
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    envelope = f"{stamp}\n{nonce}\nPOST\n{path}\n".encode("utf-8") + body
    signature = hmac.new(key.encode("utf-8"), envelope, hashlib.sha256).hexdigest()
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               "X-Raid-Timestamp": stamp, "X-Raid-Nonce": nonce, "X-Raid-Signature": signature}
    return body, headers


@dataclass(frozen=True)
class Job:
    id: str
    user_id: str
    guild_id: str
    activity: str
    catty: bool
    created_at: int
    lease_token: str
    attempt: int
    lease_expires_at: int | None = None

    @classmethod
    def parse(cls, frame: Any):
        if not isinstance(frame, dict):
            return None
        ident, uid, gid = (frame.get(k) for k in ("id", "userId", "guildId"))
        act, catty, created, lease, attempt = (
            frame.get(k) for k in ("activity", "catty", "createdAt", "leaseToken", "attempt")
        )
        lease_expires_at = frame.get("leaseExpiresAt")
        if not (
            isinstance(ident, str) and UUID.fullmatch(ident)
            and isinstance(uid, str) and SNOWFLAKE.fullmatch(uid) and int(uid) < 2**64
            and gid == GUILD_ID
            and isinstance(act, str) and 1 <= len(act.strip()) <= 100
            and not any(ord(c) < 32 for c in act)
            and type(catty) is bool and type(created) is int
            and isinstance(lease, str) and LEASE.fullmatch(lease)
            and type(attempt) is int and 1 <= attempt <= 100
            and (lease_expires_at is None or type(lease_expires_at) is int)
        ):
            return None
        return cls(ident, uid, gid, act.strip(), catty, created, lease, attempt, lease_expires_at)

    def fingerprint(self):
        raw = json.dumps([self.guild_id, self.user_id, self.activity, self.catty, self.created_at],
                         ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class ReceiptStore:
    """Record processing before queue mutation; crash ambiguity never retries mutation."""
    def __init__(self, filename):
        self.filename = str(filename)
        Path(self.filename).parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.filename, timeout=5) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("""CREATE TABLE IF NOT EXISTS website_queue_receipts(
                id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, terminal TEXT, created_at INTEGER NOT NULL)""")

    def reserve(self, job: Job):
        fingerprint = job.fingerprint()
        with sqlite3.connect(self.filename, timeout=5) as db:
            row = db.execute(
                "SELECT fingerprint,terminal FROM website_queue_receipts WHERE id=?", (job.id,)
            ).fetchone()
            if row:
                if not hmac.compare_digest(row[0], fingerprint):
                    return result("uncertain", "This request did not match its original receipt. Check your Discord queue.")
                if row[1] is not None:
                    return json.loads(row[1])
                return result("uncertain", "The previous attempt may have changed your queue. Check Discord before trying again.")
            # Never replay an expired/claimed job if a local receipt went missing
            # (e.g. a Render restart with ephemeral data).
            if job.attempt > 1:
                terminal = result("uncertain", "The prior attempt could not be verified. Check Discord before trying again.")
                db.execute(
                    "INSERT INTO website_queue_receipts VALUES(?,?,?,?)",
                    (job.id, fingerprint, json.dumps(terminal), int(time.time()))
                )
                return terminal
            db.execute(
                "INSERT INTO website_queue_receipts VALUES(?,?,NULL,?)",
                (job.id, fingerprint, int(time.time()))
            )
        return None  # committed processing reservation

    def finish(self, job: Job, terminal: dict):
        with sqlite3.connect(self.filename, timeout=5) as db:
            changed = db.execute(
                "UPDATE website_queue_receipts SET terminal=? WHERE id=? AND fingerprint=? AND terminal IS NULL",
                (json.dumps(terminal), job.id, job.fingerprint())
            ).rowcount
            if changed != 1:
                raise RuntimeError("receipt reservation missing")

    def prune(self):
        # Incoming job age is at most 15 min, so old ledgers cannot be re-applied.
        with sqlite3.connect(self.filename, timeout=5) as db:
            db.execute("DELETE FROM website_queue_receipts WHERE created_at < ?", (int(time.time()) - 86400 * 7,))


class WebsiteQueueBridge:
    def __init__(self, key: str, receipts: ReceiptStore, apply: Callable[[Job], Awaitable[dict]]):
        if not HEX_KEY.fullmatch(key):
            raise ValueError("invalid bridge key")
        self.key = key
        self.receipts = receipts
        self.apply = apply
        self._last_prune = 0.0

    async def _post(self, session, path, payload):
        body, headers = signed_request(self.key, path, payload)
        # Never forward credentials to redirects or arbitrary origins.
        async with session.post(ORIGIN + path, data=body, headers=headers, allow_redirects=False) as response:
            if response.status != 200:
                return None
            if response.content_type != "application/json":
                return None
            if response.content_length is not None and response.content_length > MAX_RESPONSE:
                return None
            chunks = bytearray()
            async for chunk in response.content.iter_chunked(4096):
                chunks.extend(chunk)
                if len(chunks) > MAX_RESPONSE:
                    return None
            parsed = json.loads(chunks)
            return parsed if isinstance(parsed, dict) else None

    async def process(self, job: Job):
        try:
            prior = self.receipts.reserve(job)
            if prior is not None:
                return prior
        except Exception:
            return result("storage_error", "Could not record the signup. No new queue attempt was made.")
        now_ms = int(time.time() * 1000)
        if (not now_ms - MAX_AGE_MS <= job.created_at <= now_ms + 5000 or
                (job.lease_expires_at is not None and job.lease_expires_at < now_ms + 20000)):
            terminal = result("uncertain", "The signup request expired. Check Discord before trying again.")
        else:
            try:
                terminal = await asyncio.wait_for(self.apply(job), timeout=18)
                if (not isinstance(terminal, dict) or terminal.get("code") not in CODES
                        or set(terminal) != {"code", "activity", "position", "total", "message"}):
                    terminal = result("uncertain", "Could not confirm the queue result. Check Discord before trying again.")
            except Exception:
                # An exception after mutation is possible; never claim failure means no change.
                terminal = result("uncertain", "Could not confirm the queue result. Check Discord before trying again.")
        try:
            self.receipts.finish(job, terminal)
        except Exception:
            terminal = result("uncertain", "Could not confirm the queue result. Check Discord before trying again.")
        return terminal

    async def poll_once(self, session):
        frames = await self._post(session, POLL_PATH, {"version": 1, "guildId": GUILD_ID})
        if not isinstance(frames, dict) or not isinstance(frames.get("jobs"), list):
            return
        for frame in frames["jobs"][:5]:
            job = Job.parse(frame)
            if job is None:
                continue
            terminal = await self.process(job)
            ack = {"version": 1, "guildId": job.guild_id, "id": job.id,
                   "leaseToken": job.lease_token, "result": terminal}
            try:
                await self._post(session, ACK_PATH, ack)
            except Exception:
                # Terminal receipt remains available on a later lease.
                continue

    async def run(self, bot):
        timeout = aiohttp.ClientTimeout(total=8, connect=4)
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as session:
            await bot.wait_until_ready()
            while not bot.is_closed():
                try:
                    if bot.is_ready():
                        await self.poll_once(session)
                    if time.monotonic() - self._last_prune >= 3600:
                        self.receipts.prune()
                        self._last_prune = time.monotonic()
                except Exception:
                    # No request/response bodies, OAuth tokens, keys, or user IDs in logs.
                    logger.warning("Website queue relay unavailable; will retry.")
                await asyncio.sleep(8)
