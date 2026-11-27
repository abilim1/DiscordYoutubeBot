import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

import discord

from status_panel import StatusPanels


def message(message_id):
    msg = SimpleNamespace(id=message_id, edit=AsyncMock())
    msg.edit.return_value = msg
    return msg


def channel(channel_id):
    return SimpleNamespace(id=channel_id, send=AsyncMock(return_value=message(channel_id * 100)),
                           get_partial_message=Mock())


class StatusPanelTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.panels = StatusPanels(path=None)
        self.channel = channel(17)

    async def test_edit_in_place_and_only_send_changes(self):
        original = await self.panels.show(self.channel, lambda: ["Loading"])
        await self.panels.show(self.channel, lambda: ["Playing"])
        result = await self.panels.show(self.channel, lambda: ["Playing"])
        self.assertIs(result, original)
        self.channel.send.assert_awaited_once()
        original.edit.assert_awaited_once()
        self.assertEqual(original.edit.await_args.kwargs["content"], "Playing")
        self.assertEqual(original.edit.await_args.kwargs["allowed_mentions"].to_dict(), {"parse": []})

    async def test_page_buttons_use_current_queue_and_clamp_when_it_shrinks(self):
        pages = ["First", "Second", "Third"]
        msg = await self.panels.show(self.channel, pages.copy)
        view = self.channel.send.await_args.kwargs["view"]
        self.assertTrue(view.previous.disabled)
        pages[1] = "Second (updated)"
        interaction = SimpleNamespace(channel=self.channel, message=msg,
                                      response=SimpleNamespace(defer=AsyncMock()))
        await view.next_page.callback(interaction)
        self.assertEqual(msg.edit.await_args.kwargs["content"], "Second (updated)")
        await self.panels.show(self.channel, pages.copy, page=0)
        self.assertEqual(msg.edit.await_args.kwargs["content"], "First")
        await self.panels.show(self.channel, lambda: ["Only song"], page=2)
        self.assertIsNone(msg.edit.await_args.kwargs["view"])
        self.assertTrue(view.is_finished())
        self.channel.send.assert_awaited_once()

    async def test_restore_and_recreate_only_for_missing_message(self):
        with TemporaryDirectory() as folder:
            db = Path(folder) / "state.sqlite3"
            msg = await StatusPanels(db).show(self.channel, lambda: ["Before restart"])
            self.channel.get_partial_message.return_value = msg
            restored = StatusPanels(db)
            await restored.show(self.channel, lambda: ["After restart"])
            self.channel.get_partial_message.assert_called_once_with(msg.id)
            self.channel.send.assert_awaited_once()
            msg.edit.side_effect = discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "")
            with self.assertLogs("discord.music", level="WARNING"):
                self.assertIsNone(await restored.show(self.channel, lambda: ["Latest"]))
            self.channel.send.assert_awaited_once()
            msg.edit.side_effect = discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "")
            replacement = self.channel.send.return_value = message(1710)
            self.assertIs(await restored.show(self.channel, lambda: ["Latest"]), replacement)
            self.channel.get_partial_message.return_value = replacement
            await StatusPanels(db).show(self.channel, lambda: ["Restart again"])
            self.channel.get_partial_message.assert_called_with(replacement.id)
            self.assertEqual(self.channel.send.await_count, 2)

    async def test_raw_delete_recreates_unchanged_panel_and_channels_are_independent(self):
        first = await self.panels.show(self.channel, lambda: ["Playing"])
        second_channel = channel(18)
        await self.panels.show(second_channel, lambda: ["Playing"])
        self.panels.deleted(self.channel.id, first.id)
        await self.panels.show(self.channel, lambda: ["Playing"])
        await self.panels.show(second_channel, lambda: ["Playing"])
        self.assertEqual(self.channel.send.await_count, 2)
        second_channel.send.assert_awaited_once()

    async def test_concurrent_refresh_renders_under_channel_lock(self):
        pending_send, release = asyncio.Event(), asyncio.Event()
        msg = message(1720)

        async def delayed_send(**kwargs):
            pending_send.set()
            await release.wait()
            return msg

        self.channel.send.side_effect = delayed_send
        first = asyncio.create_task(self.panels.show(self.channel, lambda: ["First"]))
        await pending_send.wait()
        latest = ["Second"]
        second = asyncio.create_task(self.panels.show(self.channel, latest.copy))
        await asyncio.sleep(0)
        latest[0] = "Last"
        release.set()
        await asyncio.gather(first, second)
        self.channel.send.assert_awaited_once()
        self.assertEqual(msg.edit.await_args.kwargs["content"], "Last")
