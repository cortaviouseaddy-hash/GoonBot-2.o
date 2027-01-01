"""Offline checks for Discord activity media: no API calls or real posts."""
import io
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import discord
from PIL import Image

import main as m
from activity_media import find_activity_image, find_bundled_activity_card, make_activity_card


class ActivityMapping(unittest.TestCase):
    def test_every_existing_raid_resolves_exactly_even_with_emoji_and_case(self):
        expected = {
            "Desert Perpetual": "Desert_Perpetual.jpeg",
            "Crota's End": "crotas_end.jpg",
            "Deep Stone Crypt": "deep_stone_crypt.jpg",
            "Garden of Salvation": "garden_of_salvation.jpg",
            "King's Fall": "kings_fall.jpg",
            "Last Wish": "last_wish.jpg",
            "Root of Nightmares": "root_of_nightmares.jpg",
            "Salvation's Edge": "salvations_edge.jpg",
            "Vault of Glass": "vault_of_glass.jpg",
            "Vow of the Disciple": "vow_of_the_disciple.jpg",
        }
        for title, filename in expected.items():
            with self.subTest(title=title):
                asset = find_activity_image(f"⭐ {title.upper()} ⭐")
                self.assertEqual(asset.name, filename)
                with Image.open(asset) as image:
                    image.verify()

    def test_missing_activities_never_get_unrelated_raid_images(self):
        missing = ["Pantheon:Calus", "Spire of the Watcher", "Ghosts of the Deep", "The Whisper", "The Shattered Throne"]
        for name in missing:
            with self.subTest(name=name):
                self.assertIsNone(find_activity_image(name))
        self.assertEqual(find_activity_image("Vault of Glass", "Root of Nightmares").name, "vault_of_glass.jpg")

    def test_bundled_fallbacks_work_without_runtime_drawing(self):
        # The Render host must not need FreeType, fonts, or Pillow image drawing
        # for any built-in activity. Every missing screenshot has a stock PNG.
        count = 0
        with patch.object(m, "make_activity_card", side_effect=RuntimeError("No runtime font renderer")):
            for category, activities in m.PRESETS.items():
                for activity in activities:
                    if find_activity_image(activity) is not None:
                        continue
                    count += 1
                    with self.subTest(activity=activity):
                        bundled = find_bundled_activity_card(activity, category)
                        self.assertIsNotNone(bundled)
                        embed, attachment = m._apply_activity_image(discord.Embed(title=activity), activity)
                        try:
                            self.assertEqual(attachment.filename, bundled.name)
                            self.assertEqual(embed.image.url, f"attachment://{bundled.name}")
                            with Image.open(io.BytesIO(attachment.fp.read())) as image:
                                self.assertEqual(image.size, (800, 450))
                                image.verify()
                        finally:
                            attachment.close()
        self.assertGreater(count, 0)

    def test_legacy_activity_names_resolve_bundled_cards(self):
        for name in ("Vesper's Host", "VESPER HOST", "Duality", "prophecy", "Ghosts of the Deep", "Sundered Doctrine"):
            with self.subTest(name=name):
                self.assertIsNotNone(find_bundled_activity_card(name, ""))
                with patch.object(m, "make_activity_card", side_effect=RuntimeError("No runtime drawing")):
                    embed, attachment = m._apply_activity_image(discord.Embed(title=name), name)
                    try:
                        self.assertEqual(embed.image.url, f"attachment://{attachment.filename}")
                    finally:
                        attachment.close()

    def test_all_presets_have_valid_art_or_labeled_fallback(self):
        for category, activities in m.PRESETS.items():
            for activity in activities:
                with self.subTest(activity=activity):
                    embed, attachment = m._apply_activity_image(discord.Embed(title=activity), activity)
                    try:
                        self.assertEqual(embed.image.url, f"attachment://{attachment.filename}")
                        with Image.open(io.BytesIO(attachment.fp.read())) as image:
                            image.verify()
                        if find_activity_image(activity) is None:
                            self.assertTrue(attachment.filename.startswith("goonbot-activity-"))
                    finally:
                        attachment.close()
        filename, image = make_activity_card("Ghost of the Deep", "dungeons")
        self.assertEqual((filename, image), make_activity_card("Ghost of the Deep", "dungeons"))


class ActivityEmbeds(unittest.IsolatedAsyncioTestCase):
    async def test_event_sherpa_list_render_fresh_matching_uploads_despite_stale_cdn(self):
        data = {"activity": "Vault of Glass", "capacity": 6, "image_url": "https://cdn.discordapp.com/attachments/deleted.jpg"}
        for render in (m._render_event_embed, m._render_sherpa_only_embed):
            with self.subTest(render=render.__name__):
                e, f = await render(None, "Vault of Glass", data)
                try:
                    self.assertEqual(e.image.url, "attachment://vault_of_glass.jpg")
                    self.assertEqual(f.filename, "vault_of_glass.jpg")
                finally:
                    f.close()
        e, f = await m._render_list_embed(None, data)
        try:
            self.assertEqual(e.image.url, "attachment://vault_of_glass.jpg")
            self.assertEqual(f.filename, "vault_of_glass.jpg")
        finally:
            f.close()

    async def test_edit_preserves_existing_upload_and_reuses_filename(self):
        e, f = m._apply_activity_image(discord.Embed(), "Vault of Glass")
        message = NS(attachments=[NS(filename=f.filename)], edit=AsyncMock())
        await m._edit_activity_embed(message, e, f, view=None)
        kwargs = message.edit.await_args.kwargs
        self.assertNotIn("attachments", kwargs)
        self.assertEqual(kwargs["embed"].image.url, "attachment://vault_of_glass.jpg")

    async def test_edit_repairs_missing_or_wrong_upload_without_removing_custom_files(self):
        e, f = m._apply_activity_image(discord.Embed(), "Vault of Glass")
        custom = NS(filename="custom.png")
        old = NS(filename="root_of_nightmares.jpg")
        message = NS(attachments=[old, custom], edit=AsyncMock())
        await m._edit_activity_embed(message, e, f)
        attachments = message.edit.await_args.kwargs["attachments"]
        self.assertEqual(attachments, [custom, f])
        self.assertEqual(attachments[-1].filename, "vault_of_glass.jpg")

    async def test_queue_and_sherpa_announcement_send_attachment(self):
        with patch.object(m, "RAID_QUEUE_CHANNEL_ID", 1), patch.object(m, "QUEUES", {}), patch.object(m, "CHECKED", {}), patch.object(m, "CATTY_RUNS", {}), patch.object(m, "_send_to_channel_id", AsyncMock()) as send:
            await m._post_activity_board("Vault of Glass")
            kwargs = send.await_args.kwargs
            try:
                self.assertEqual(kwargs["embed"].image.url, "attachment://vault_of_glass.jpg")
                self.assertEqual(kwargs["file"].filename, "vault_of_glass.jpg")
            finally:
                kwargs["file"].close()
            await m._send_activity_embed(1, "Void", discord.Embed(title="Activity announcement"))
            kwargs = send.await_args.kwargs
            try:
                self.assertTrue(kwargs["file"].filename.startswith("goonbot-activity-"))
                self.assertEqual(kwargs["embed"].image.url, f'attachment://{kwargs["file"].filename}')
            finally:
                kwargs["file"].close()

    async def test_list_repost_uploads_fresh_file_before_deleting_old(self):
        data = {"activity": "Vault of Glass", "channel_id": 1, "status": "active", "control_message_id": 5,
                "capacity": 6, "image_url": "https://cdn.discordapp.com/attachments/expired.jpg"}
        steps = []
        async def send(**kwargs):
            self.assertEqual(kwargs["file"].filename, "vault_of_glass.jpg")
            steps.append("send")
            return NS(id=6, add_reaction=AsyncMock())
        async def delete():
            steps.append("delete")
        channel = NS(send=send, fetch_message=AsyncMock(return_value=NS(delete=delete)))
        guild = NS(get_channel=lambda _id: channel)
        with patch.object(m, "_list_session_data", return_value=data), patch.object(m, "_register_list_views"), patch.object(m, "persist_list_sessions", AsyncMock()), patch.object(m, "LIST_RUNS_MSG_TO_SESSION", {}), patch.object(m, "LIST_REPOST_IN_PROGRESS", set()):
            self.assertEqual(await m._repost_list_to_bottom(guild, "test"), 6)
        self.assertEqual(steps, ["send", "delete"])


if __name__ == "__main__":
    unittest.main()
