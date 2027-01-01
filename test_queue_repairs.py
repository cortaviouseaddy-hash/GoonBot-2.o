"""Offline tests for scoped scheduling access, queue names and recovery.
Nothing here connects to Discord or reads production queue data.
"""
import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

import discord
import main as m


class QueueRepairTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        for key, value in {
            "QUEUES_FILE": root / "queues.json",
            "QUEUE_EVENTS_FILE": root / "events.jsonl",
            "QUEUE_BACKUP_DIR": root / "backups",
            "QUEUE_EMPTY_MARKER_FILE": root / "queues.empty",
            "CHECKED_FILE": root / "checked.json",
            "CATTY_FILE": root / "catty.json",
            "QUEUES": {},
            "CHECKED": {},
            "CATTY_RUNS": {},
            "QUEUES_LOCK": asyncio.Lock(),
            "QUEUE_BOARD_LOCK": asyncio.Lock(),
            "FOUNDER_USER_ID": "100",
            "SHERPA_ASSISTANT_ROLE_ID": 200,
            "RAID_QUEUE_CHANNEL_ID": 400,
            "_MEMBER_NAME_CACHE": {},
        }.items():
            patcher = patch.object(m, key, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def interaction(self, user_id, roles=(), guild=True):
        member = Mock(spec=discord.Member)
        member.id = user_id
        member.roles = [NS(id=id_, name=name) for id_, name in roles]
        return NS(user=member, guild=NS(id=1) if guild else None,
                  response=NS(defer=AsyncMock()), followup=NS(send=AsyncMock()))

    async def test_schedule_permission_and_no_founder_privilege_escalation(self):
        schedule_check, = m.schedule_cmd.checks
        founder_check, = m.clearqueue_cmd.checks
        owner = self.interaction(100)
        assistant = self.interaction(101, [(200, "Sherpa Assistant")])
        member = self.interaction(102)
        fake = self.interaction(103, [(201, "Sherpa Assistant")])
        sherpa = self.interaction(104, [(204, "Sherpa")])
        self.assertTrue(await schedule_check(owner))
        self.assertTrue(await schedule_check(assistant))
        self.assertTrue(await founder_check(owner))
        for inter in (member, fake, sherpa, self.interaction(100, guild=False)):
            with self.assertRaises(discord.app_commands.CheckFailure):
                await schedule_check(inter)
        with self.assertRaises(discord.app_commands.CheckFailure):
            await founder_check(assistant)
        with patch.object(m, "FOUNDER_USER_ID", None):
            with self.assertRaises(discord.app_commands.CheckFailure):
                await founder_check(member)
            self.assertTrue(await founder_check(self.interaction(105, [(5, "Founder")])))

    async def test_schedule_callback_places_assistant_in_sherpa_slot(self):
        interaction = self.interaction(101, [(200, "Sherpa Assistant")])
        interaction.user.mention = "<@101>"
        interaction.channel_id = 123
        render = AsyncMock(return_value=(discord.Embed(title="Scheduled"), None))
        with patch.object(m, "_render_event_embed", render), \
             patch.object(m, "_send_to_channel_id", AsyncMock(return_value=None)), \
             patch.object(m, "_resolve_activity", return_value=("Raid", [])), \
             patch.object(m, "_parse_date_time_to_epoch", return_value=4102444800):
            await m.schedule_cmd.callback(interaction, "Raid", "01-03 12:00")
        data = render.await_args.args[2]
        self.assertEqual(data["promoter_id"], 101)
        self.assertIn(101, data["sherpas"])
        self.assertNotIn(101, data["players"])
        self.assertEqual(data["reserved_sherpas"], 2)

    async def test_uncached_member_name_and_autocomplete_choice_value(self):
        member = NS(display_name="Guardian Nick", name="guardian")
        guild = NS(id=1, get_member=Mock(return_value=None), fetch_member=AsyncMock(return_value=member))
        uid = 123456789123456789
        m.QUEUES["Raid"] = [uid]
        with patch.object(m, "_resolve_activity", return_value=("Raid", [])):
            options = await m._queue_user_autocomplete(NS(guild=guild, namespace=NS(activity="Raid")), "nick")
        self.assertEqual(options[0].name, "Guardian Nick")
        self.assertEqual(options[0].value, str(uid))
        guild.fetch_member.assert_awaited_once_with(uid)
        self.assertIs(await m._get_guild_member(guild, uid), member)
        picker = m.CheckPeopleSelect("Raid", 100, None, guild)
        self.assertEqual(picker.options[0].label, "⬜ Guardian Nick")
        self.assertEqual(picker.options[0].value, str(uid))

    async def test_empty_state_and_new_join_do_not_resurrect(self):
        m.QUEUES["Raid"] = [1, 2]
        self.assertTrue(await m.persist_queues())
        m.QUEUES["Raid"].clear()
        self.assertTrue(await m.persist_queues(allow_removals=True))
        self.assertTrue(m._has_authoritative_queue_state())
        self.assertTrue(await m.persist_queues())
        self.assertTrue(m._queue_empty_marker_exists())
        self.assertEqual(m._queue_total(m._read_queues_from_disk()), 0)
        m.QUEUES["Raid"].append(3)
        self.assertTrue(await m.persist_queues())
        self.assertEqual(m._read_queues_from_disk()["Raid"], [3])
        Path(m.QUEUES_FILE).unlink()
        self.assertEqual(m._read_queues_from_disk()["Raid"], [3])
        await m.load_queues()
        self.assertEqual(m.QUEUES["Raid"], [3])

    def board(self, activity, *uids, author=99):
        embed = discord.Embed(title=f"Queue — {activity}")
        embed.add_field(name="Players (in order)", value="\n".join(f"<@{uid}>" for uid in uids))
        return NS(author=NS(id=author), embeds=[embed])

    def reset(self, scope):
        return NS(author=NS(id=99), embeds=[discord.Embed(title=m.QUEUE_RESET_TITLE, description=scope)])

    def history(self, messages):
        async def history(**kwargs):
            for msg in messages:
                yield msg
        return NS(history=history)

    async def test_discord_recovery_honors_global_reset_and_ignores_spoofed_boards(self):
        messages = [self.board("Raid", 4, author=123), self.board("Raid", 3),
                    self.reset("*"), self.board("Raid", 1, 2), self.board("Dungeon", 5)]
        fake_bot = NS(user=NS(id=99), get_channel=Mock(return_value=self.history(messages)))
        with patch.object(m, "bot", fake_bot):
            self.assertTrue(await m._recover_queues_from_queue_boards(include_older_nonempty=True,
                            include_all_names=True))
        self.assertEqual(m.QUEUES, {"Raid": [3]})

    async def test_discord_recovery_honors_activity_reset_even_fullest_strategy(self):
        messages = [self.board("Raid", 3), self.reset("Raid"),
                    self.board("Raid", 1, 2, 4), self.board("Dungeon", 5)]
        fake_bot = NS(user=NS(id=99), get_channel=Mock(return_value=self.history(messages)))
        with patch.object(m, "bot", fake_bot):
            self.assertTrue(await m._recover_queues_from_queue_boards(prefer_fullest=True))
        self.assertEqual(m.QUEUES, {"Raid": [3], "Dungeon": [5]})

    async def test_clear_command_preserves_checkpoint_and_backup(self):
        m.QUEUES.update({"Raid": [1, 2], "Dungeon": [3]})
        self.assertTrue(await m.persist_queues())
        inter = self.interaction(100)
        send = AsyncMock(return_value=NS(id=77))
        with patch.object(m, "_send_to_channel_id", send), patch.object(m, "_post_activity_board_unlocked", AsyncMock()):
            await m.clearqueue_cmd.callback(inter)
        sent_embed = send.await_args.kwargs["embed"]
        self.assertEqual(sent_embed.title, m.QUEUE_RESET_TITLE)
        self.assertEqual(sent_embed.description, "*")
        self.assertEqual(m._queue_total(m.QUEUES), 0)
        self.assertTrue(m._queue_empty_marker_exists())
        backups = [json.loads(p.read_text()) for p in Path(m.QUEUE_BACKUP_DIR).glob("*.json")]
        self.assertIn({"Raid": [1, 2], "Dungeon": [3]}, backups)
        self.assertEqual(len(list(Path(m.QUEUE_BACKUP_DIR).glob("preclear-*.json"))), 1)
        self.assertIn("Cleared all queues", inter.followup.send.await_args.args[0])

    async def test_clear_refuses_if_discord_checkpoint_fails(self):
        m.QUEUES["Raid"] = [1]
        self.assertTrue(await m.persist_queues())
        inter = self.interaction(100)
        with patch.object(m, "_send_to_channel_id", AsyncMock(return_value=None)):
            await m.clearqueue_cmd.callback(inter)
        self.assertEqual(m.QUEUES["Raid"], [1])
        self.assertIn("no queues cleared", inter.followup.send.await_args.args[0])


if __name__ == "__main__":
    unittest.main()
