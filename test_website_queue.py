"""Offline website-job authorization, idempotency and authoritative queue tests."""
import asyncio
import hashlib
import hmac
import json
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

import discord
import main as m
import website_queue as wq

UID = "123456789012345678"
UID2 = "123456789012345679"
KEY = "a" * 64


def frame(**updates):
    x = {"id": str(uuid.uuid4()), "userId": UID, "guildId": wq.GUILD_ID,
         "activity": "Vault of Glass", "catty": True, "createdAt": int(time.time()*1000),
         "leaseToken": "a"*32, "attempt": 1}
    x.update(updates)
    return x


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = wq.ReceiptStore(Path(self.tmp.name) / "receipts.sqlite3")
        self.apply = AsyncMock(return_value=wq.result("joined", "Joined", activity="Raid", position=1, total=1))
        self.bridge = wq.WebsiteQueueBridge(KEY, self.store, self.apply)

    def test_fail_closed_configuration(self):
        self.assertIsNone(wq.bridge_key({}))
        self.assertIsNone(wq.bridge_key({"RAID_QUEUE_BRIDGE_ENABLED":"1","RAID_QUEUE_KEY":"bad"}))
        self.assertIsNone(wq.bridge_key({"RAID_QUEUE_BRIDGE_ENABLED":"0","RAID_QUEUE_KEY":KEY}))
        self.assertEqual(wq.bridge_key({"RAID_QUEUE_BRIDGE_ENABLED":"1","RAID_QUEUE_KEY":KEY}),KEY)

    def test_signature_exact_body_method_path_nonce(self):
        body, headers = wq.signed_request(KEY,wq.POLL_PATH,{"version":1,"guildId":wq.GUILD_ID},
                                          now=1234,nonce="1"*32)
        expected = f"1234\n{'1'*32}\nPOST\n{wq.POLL_PATH}\n".encode() + body
        self.assertEqual(headers["X-Raid-Signature"], hmac.new(KEY.encode(),expected,hashlib.sha256).hexdigest())
        self.assertEqual(json.loads(body)["guildId"],wq.GUILD_ID)

    def test_job_validation(self):
        self.assertIsNotNone(wq.Job.parse(frame()))
        for changed in ({"guildId":"123"}, {"catty":1}, {"userId":123}, {"attempt":True},
                        {"leaseToken":"bad"}, {"id":"foo"}, {"activity":"Raid\nfoo"}, {"createdAt":False}):
            self.assertIsNone(wq.Job.parse(frame(**changed)))

    async def test_duplicate_ack_no_duplicate_mutation(self):
        job = wq.Job.parse(frame())
        first = await self.bridge.process(job)
        # same id, later lease, incremented attempt
        dup = wq.Job(job.id, job.user_id, job.guild_id, job.activity, job.catty, job.created_at, "b"*32, 2)
        second = await self.bridge.process(dup)
        self.assertEqual(first,second)
        self.apply.assert_awaited_once()

    async def test_retry_after_storage_loss_refuses_reapply(self):
        job = wq.Job.parse(frame(attempt=2))
        self.assertEqual((await self.bridge.process(job))["code"],"uncertain")
        self.apply.assert_not_awaited()

    async def test_interrupted_mutation_refuses_reapply(self):
        job = wq.Job.parse(frame())
        self.assertIsNone(self.store.reserve(job))
        self.assertEqual((await self.bridge.process(job))["code"],"uncertain")
        self.apply.assert_not_awaited()

    async def test_changed_identity_same_id_refuses_reapply(self):
        job = wq.Job.parse(frame())
        await self.bridge.process(job)
        forged = wq.Job(job.id, UID2, job.guild_id, job.activity, job.catty, job.created_at, "b"*32, 2)
        self.assertEqual((await self.bridge.process(forged))["code"],"uncertain")
        self.apply.assert_awaited_once()

    async def test_expired_request_no_mutation(self):
        job = wq.Job.parse(frame(createdAt=0))
        self.assertEqual((await self.bridge.process(job))["code"],"uncertain")
        self.apply.assert_not_awaited()

    async def test_poll_ack_only_after_result(self):
        valid = frame()
        calls=[]
        async def post(session,path,payload):
            calls.append((path,payload))
            if path == wq.POLL_PATH:
                return {"jobs":[valid,frame(guildId="999")]}
            return {"ok":True}
        with patch.object(self.bridge,"_post",side_effect=post):
            await self.bridge.poll_once(None)
        self.assertEqual([p for p,b in calls],[wq.POLL_PATH,wq.ACK_PATH])
        ack=calls[-1][1]
        self.assertEqual(ack["id"],valid["id"])
        self.assertEqual(ack["leaseToken"],valid["leaseToken"])
        self.assertEqual(ack["result"]["code"],"joined")
        self.apply.assert_awaited_once()


class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        for k,v in {
            "QUEUES_FILE": root/"queues.json", "QUEUE_EVENTS_FILE": root/"events.jsonl",
            "QUEUE_BACKUP_DIR": root/"backup", "QUEUE_EMPTY_MARKER_FILE": root/"queues.empty",
            "CHECKED_FILE": root/"checked.json", "CATTY_FILE": root/"catty.json",
            "QUEUES": {}, "CHECKED": {}, "CATTY_RUNS": {}, "COOLDOWNS": {},
            "QUEUES_LOCK":asyncio.Lock(),"QUEUE_BOARD_LOCK":asyncio.Lock(),
            "CHECKED_LOCK":asyncio.Lock(),"CATTY_LOCK":asyncio.Lock(),
            "SHERPA_ROLE_ID":None,"SHERPA_ASSISTANT_ROLE_ID":None,
        }.items():
            c=patch.object(m,k,v);c.start();self.addCleanup(c.stop)
        self.member = NS(id=int(UID),guild=NS(id=int(wq.GUILD_ID)),roles=[NS(id=1,name="@everyone")],bot=False,pending=False)
        self.act = m._website_activity("Vault of Glass")
        self.act2=m._website_activity("Crota’s End")
        self.act3=m._website_activity("Deep Stone Crypt")

    async def test_player_limit_and_catty_duplicate(self):
        first=await m._perform_player_join(self.member,int(UID),self.act,True)
        self.assertEqual(first["code"],"joined")
        self.assertEqual(first["position"],1)
        self.assertIn(int(UID),m.CATTY_RUNS[self.act])
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act,True))["code"],"already_queued")
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act,False))["code"],"updated")
        self.assertNotIn(int(UID),m.CATTY_RUNS[self.act])
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act2,False))["code"],"joined")
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act3,False))["code"],"queue_limit")
        self.assertEqual(m._read_queues_from_disk()[self.act],[int(UID)])

    async def test_sherpa_assistant_and_cooldown(self):
        self.member.roles=[NS(id=42,name="Sherpa Assistant")]
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act,False))["code"],"sherpa")
        self.member.roles=[NS(id=42,name="Sherpa")]
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act,False))["code"],"sherpa")
        self.member.roles=[NS(id=1,name="@everyone")]
        m.COOLDOWNS[self.act]={int(UID):int(time.time()+3600)}
        self.assertEqual((await m._perform_player_join(self.member,int(UID),self.act,False))["code"],"cooldown")
        self.assertEqual(m._queue_total(m.QUEUES),0)

    async def test_queue_storage_failure_not_success(self):
        with patch.object(m,"_write_queues_to_disk",return_value=False):
            out=await m._perform_player_join(self.member,int(UID),self.act,False)
        self.assertEqual(out["code"],"uncertain")
        self.assertNotIn(int(UID),m.QUEUES.get(self.act,[]))

    async def test_catty_failure_no_queue_join(self):
        with patch.object(m,"_write_catty_to_disk",return_value=False):
            out=await m._perform_player_join(self.member,int(UID),self.act,True)
        self.assertEqual(out["code"],"storage_error")
        self.assertNotIn(int(UID),m.QUEUES.get(self.act,[]))

    async def test_simultaneous_join_limits(self):
        outcomes=await asyncio.gather(*(m._perform_player_join(self.member,int(UID),a,False)
                                       for a in (self.act,self.act2,self.act3)))
        self.assertEqual(sum(x["code"]=="joined" for x in outcomes),2)
        self.assertEqual(sum(x["code"]=="queue_limit" for x in outcomes),1)

    async def test_website_membership_verification_and_queue_board(self):
        guild=NS(fetch_member=AsyncMock(return_value=self.member))
        with patch.object(m.bot,"get_guild",return_value=guild), patch.object(m,"_post_activity_board",new_callable=AsyncMock) as board:
            out=await m._apply_website_queue_job(wq.Job.parse(frame()))
            self.assertEqual(out["code"],"joined")
            guild.fetch_member.assert_awaited_once_with(int(UID))
            board.assert_awaited_once_with(self.act)
        self.member.pending=True
        with patch.object(m.bot,"get_guild",return_value=guild):
            self.assertEqual((await m._apply_website_queue_job(wq.Job.parse(frame())))["code"],"not_member")

    def test_aliases(self):
        self.assertIn("Sunder Doctrine",m._website_activity("Sundered Doctrine"))
        self.assertIn("Vesper Host",m._website_activity("Vesper’s Host"))
        self.assertIn("The Shattered Throne",m._website_activity("Shattered Throne"))
        self.assertIsNone(m._website_activity("Vault"))

if __name__=="__main__":
    unittest.main()
