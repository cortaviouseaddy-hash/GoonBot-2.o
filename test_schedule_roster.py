"""Offline schedule roster and command regressions. No live Discord posts."""
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

import discord
import main as m
import schedule_roster as sr


def event(**overrides):
    data = dict(activity="Raid", capacity=6, reserved_sherpas=2, sherpa_leader_id=100,
                promoter_id=100, guild_id=1, channel_id=11, start_ts=4102444800,
                when_text="Test event", sherpas={100}, sherpa_backup=[], candidates=[1,2,3,4,5],
                players=[], backups=[], locked_players=set(), signups_open=False,
                sherpa_alert_message_id=20, sherpa_alert_channel_id=21)
    data.update(overrides)
    return data


class RosterTests(unittest.TestCase):
    def test_earlier_queue_rank_bumps_later_queue_before_cutoff(self):
        data = event(players=[3,4,5,30], locked_players={30})
        where, moved, bumped = sr.add_player(data, 1, now=data["start_ts"] - 7201)
        self.assertEqual(where, "players")
        self.assertEqual(moved, [1])
        self.assertEqual(bumped, [5])
        self.assertEqual(data["players"], [1,3,4,30])
        self.assertEqual(data["backups"], [5])
        repeated = sr.add_player(data, 1, now=data["start_ts"] - 7201)
        self.assertEqual(repeated, ("players", [], []))

    def test_late_full_roster_retains_players_and_prioritizes_backup(self):
        data = event(players=[2,3,4,5], backups=[44,42])
        where, moved, bumped = sr.add_player(data, 1, now=data["start_ts"] - 7200)
        self.assertEqual((where, moved, bumped), ("backups", [], []))
        self.assertEqual(data["backups"], [1,44,42])
        self.assertEqual(sr.remove_player(data, 3), (True, [1]))
        self.assertEqual(data["players"], [1,2,4,5])
        self.assertEqual(sr.remove_player(data, 4), (True, [44]))
        self.assertEqual(data["backups"], [42])

    def test_locked_preslots_and_no_cross_roster_duplicates(self):
        data = event(players=[2,3,4,5], locked_players={2,3,4,5}, sherpa_backup=[99])
        self.assertEqual(sr.add_player(data, 1, now=data["start_ts"] - 9000), ("backups", [], []))
        self.assertEqual(sr.add_player(data, 100), ("sherpas", [], []))
        self.assertEqual(sr.claim_sherpa(data, 99), (False, "sherpa_backup"))
        self.assertEqual(len(data["players"]), 4)
        self.assertEqual(len(data["sherpas"]), 1)

    def test_sherpa_claim_duplicate_and_ordered_promotion(self):
        data = event()
        self.assertEqual(sr.claim_sherpa(data, 10), (True, "sherpas"))
        self.assertEqual(sr.claim_sherpa(data, 10), (False, "sherpas"))
        self.assertEqual(sr.claim_sherpa(data, 11), (True, "sherpa_backup"))
        self.assertEqual(sr.claim_sherpa(data, 12, wants_slot=False), (True, "sherpa_backup"))
        self.assertEqual(sr.remove_sherpa(data, 100), (False, []))
        self.assertEqual(sr.remove_sherpa(data, 10), (True, [11]))
        self.assertEqual(data["sherpas"], {100,11})
        self.assertEqual(data["sherpa_backup"], [12])

    def test_date_rollover_future_and_dst(self):
        now = datetime(2026,12,31,17,0,tzinfo=timezone.utc)
        self.assertEqual(sr.parse_schedule_time("01-05 19:00","America/New_York",now=now),
            int(datetime(2027,1,6,0,0,tzinfo=timezone.utc).timestamp()))
        self.assertIsNone(sr.parse_schedule_time("2026-12-30 19:00","America/New_York",now=now))
        self.assertIsNone(sr.parse_schedule_time("2027-03-14 02:30","America/New_York",now=now))
        self.assertIsNone(sr.parse_schedule_time("2027-11-07 01:30","America/New_York",now=now))
        self.assertIsNone(sr.parse_schedule_time("2027-01-05 19:00","Wrong/Zone",now=now))

    def test_reminders_send_only_due_phase(self):
        data = event()
        start = data["start_ts"]
        self.assertIsNone(sr.due_reminder(data, start-7201))
        self.assertEqual(sr.due_reminder(data,start-7200),"2h")
        self.assertIsNone(sr.due_reminder(data,start-7100))
        self.assertEqual(sr.due_reminder(data,start-1800),"30m")
        self.assertEqual(sr.due_reminder(data,start),"start")
        self.assertIsNone(sr.due_reminder(data,start+50))
        self.assertEqual(sr.due_reminder(event(),start-1000),"30m")
        self.assertIsNone(sr.due_reminder(event(),start+601))


class ScheduleCommandTests(unittest.IsolatedAsyncioTestCase):
    def interaction(self, uid, roles=()):
        member = Mock(spec=discord.Member)
        member.id = uid
        member.mention = f"<@{uid}>"
        member.roles = [NS(id=rid,name=name) for rid,name in roles]
        return NS(user=member, guild=NS(id=1), channel_id=10,
                  response=NS(defer=AsyncMock(), send_message=AsyncMock(), is_done=Mock(return_value=True)),
                  followup=NS(send=AsyncMock()))

    async def test_founder_without_sherpa_role_leads_and_occupies_slot(self):
        interaction = self.interaction(100)
        render = AsyncMock(return_value=(discord.Embed(),None))
        with patch.object(m, "_render_event_embed",render), patch.object(m,"_send_to_channel_id",AsyncMock(return_value=None)), patch.object(m, "_resolve_activity",return_value=("Raid",[])), patch.object(m.sr,"parse_schedule_time",return_value=4102444800), patch.object(m,"load_queues",AsyncMock()), patch.object(m,"load_checked",AsyncMock()), patch.object(m,"load_catty",AsyncMock()):
            await m.schedule_cmd.callback(interaction,"Raid","01-05 19:00",reserved_sherpas=0)
        data = render.await_args.args[2]
        self.assertEqual(data["sherpa_leader_id"],100)
        self.assertEqual(data["sherpas"],{100})
        self.assertEqual(data["reserved_sherpas"],1)
        self.assertNotIn(100,data["players"])
        embed, file = await m._render_event_embed(None,"Raid",data)
        try:
            fields = {field.name:field.value for field in embed.fields}
            self.assertEqual(fields["Sherpa Leader"],"<@100>")
            joined = next(v for k,v in fields.items() if k.startswith("Joined Sherpas"))
            self.assertNotIn("<@100>",joined)
        finally:
            if file: file.close()

    async def test_no_global_role_grant_for_assistant_or_regular_member(self):
        with patch.object(m,"FOUNDER_USER_ID","100"):
            check, = m.promote_cmd.checks
            for uid, roles in ((101,[(200,"Sherpa Assistant")]),(102,[])):
                interaction=self.interaction(uid,roles)
                with self.assertRaises(discord.app_commands.CheckFailure):
                    await check(interaction)
                await m.promote_cmd.callback(interaction,NS(id=uid))
                self.assertIn("Only the founder", interaction.response.send_message.await_args.args[0])

    async def test_actual_sherpa_reactions_are_idempotent_and_promote_fifo(self):
        data=event()
        dm=NS(send=AsyncMock())
        members={u:NS(id=u,roles=[NS(id=25,name="Sherpa")],create_dm=AsyncMock(return_value=dm)) for u in (10,11,12)}
        guild=NS(id=1,get_member=lambda uid:members.get(uid))
        fake_bot=NS(user=NS(id=999),get_guild=lambda gid:guild)
        def reaction(uid,emoji):
            return NS(message_id=20,channel_id=21,guild_id=1,user_id=uid,emoji=emoji)
        with patch.object(m,"bot",fake_bot), patch.object(m,"SCHEDULES",{15:data}), patch.object(m,"_update_schedule_message", AsyncMock()), patch.object(m,"LIST_RUNS_MSG_TO_SESSION",{}), patch.object(m,"LIST_SESSIONS",{}):
            await m.on_raw_reaction_add(reaction(10,"✅"))
            await m.on_raw_reaction_add(reaction(10,"✅"))
            await m.on_raw_reaction_add(reaction(11,"✅"))
            await m.on_raw_reaction_add(reaction(12,"🔁"))
            self.assertEqual(data["sherpa_backup"],[11,12])
            self.assertEqual(data["sherpas"],{100,10})
            self.assertEqual(dm.send.await_count,3)
            await m.on_raw_reaction_remove(reaction(10,"✅"))
            self.assertEqual(data["sherpas"],{100,11})
            self.assertEqual(data["sherpa_backup"],[12])
            self.assertEqual(dm.send.await_count,4)

    async def test_actual_dm_confirmation_applies_queue_priority_and_is_idempotent(self):
        data=event(players=[3,4,5,30],locked_players={30})
        guild=NS(id=1)
        interaction=self.interaction(1)
        interaction.client=NS(get_guild=lambda gid:guild)
        view=m.ConfirmView(mid=15,uid=1)
        with patch.object(m,"SCHEDULES",{15:data}), patch.object(m,"_schedule_roster_effects",AsyncMock()) as effects, patch.object(m,"_update_schedule_message",AsyncMock()), patch.object(m,"_log_confirmation"):
            await view.yes.callback(interaction)
            self.assertEqual(data["players"],[1,3,4,30])
            self.assertEqual(data["backups"],[5])
            self.assertEqual(effects.await_args.args[2:4],([1],[5]))
            await view.yes.callback(interaction)
            self.assertEqual(effects.await_count,1)
            self.assertEqual(len(data["players"]),4)

    async def test_actual_open_reaction_uses_priority_backups_and_capacity(self):
        # Set the real signups-open phase inside the two-hour no-bump cutoff.
        data=event(players=[1,2,3,4],backups=[44],signups_open=True)
        data["start_ts"]=sr.utc_now()+3600
        member=NS(id=5,roles=[])
        guild=NS(id=1,get_member=lambda uid: member if uid==5 else None)
        fake_bot=NS(user=NS(id=999),get_guild=lambda gid:guild)
        payload=NS(message_id=15,channel_id=11,guild_id=1,user_id=5,emoji="✅")
        with patch.object(m,"bot",fake_bot), patch.object(m,"SCHEDULES",{15:data}), patch.object(m,"_schedule_roster_effects",AsyncMock()), patch.object(m,"_update_schedule_message",AsyncMock()), patch.object(m,"LIST_RUNS_MSG_TO_SESSION",{}), patch.object(m,"LIST_SESSIONS",{}):
            await m.on_raw_reaction_add(payload)
            await m.on_raw_reaction_add(payload)
            self.assertEqual(data["players"],[1,2,3,4])
            self.assertEqual(data["backups"],[5,44])

    async def test_reminder_recipients_once_and_never_backup(self):
        data=event(players=[1,2,100],sherpas={100,10},backups=[3],sherpa_backup=[11])
        dms={uid:NS(send=AsyncMock()) for uid in (1,2,3,10,11,100)}
        guild=NS(get_member=lambda uid:NS(create_dm=AsyncMock(return_value=dms[uid])))
        with patch.object(m,"bot",NS(get_guild=lambda gid:guild)):
            await m._send_reminders(data,"30m")
        for uid,dm in dms.items():
            self.assertEqual(dm.send.await_count,0 if uid in (3,11) else 1)


if __name__ == "__main__":
    unittest.main()

