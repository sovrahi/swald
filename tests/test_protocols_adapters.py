from __future__ import annotations

import datetime
import json
import queue
import types
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import discord.asset
import discord.http
import fluxer
import stoat
from stoat.errors import NoData as StoatNoData

from swald.models import Attachment, Message, MessageReference, User
from swald.patches import apply as apply_all_patches
from swald.patches.discord import patched_execute_webhook
from swald.patches.fluxer import Channel as FluxerChannel
from swald.patches.spacebar import (
    SpacebarEndpoints,
    _sanitize_guild_data,
    _sanitize_message_data,
)
from swald.protocols.discord import DiscordProtocol
from swald.protocols.fluxer import FluxerProtocol
from swald.protocols.spacebar import SpacebarProtocol
from swald.protocols.stoat import StoatProtocol

apply_all_patches()


def _drain(q: queue.Queue) -> list:
    items = []
    while True:
        try:
            items.append(q.get_nowait())
        except queue.Empty:
            return items


class DiscordProtocolAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.to_bridge: queue.Queue = queue.Queue()
        self.proto = DiscordProtocol("tok", "dc-main", self.to_bridge, command_prefix="!sw ")
        self.proto.bot._connection.user = SimpleNamespace(id=999, name="swald", bot=True)

    async def test_list_channels_parsing_admin_and_dm(self) -> None:
        cat = SimpleNamespace(name="GeneralCat")
        tc = SimpleNamespace(id=10, name="general", category=cat)
        vc = SimpleNamespace(id=20, name="Lounge", category=None)
        th = SimpleNamespace(id=30, name="topic-a", parent=SimpleNamespace(name="forum-a"))
        guild = SimpleNamespace(
            id=1,
            name="TestGuild",
            owner_id=101,
            text_channels=[tc],
            voice_channels=[vc],
            threads=[th],
            active_threads=AsyncMock(return_value=[th]),
        )
        with patch.object(
            type(self.proto.bot),
            "guilds",
            new_callable=unittest.mock.PropertyMock,
            return_value=[guild],
        ):
            chans = await self.proto.list_channels()

        self.assertEqual([(c.id, c.kind, c.category, c.guild) for c in chans], [
            ("10", "text", "GeneralCat", "TestGuild"),
            ("20", "voice", None, "TestGuild"),
            ("30", "text", "forum-a", "TestGuild"),
        ])

        # HTTPException on active_threads falls back to cached guild.threads
        guild.active_threads = AsyncMock(
            side_effect=discord.HTTPException(SimpleNamespace(status=500, reason="err"), "fail")
        )
        with patch.object(
            type(self.proto.bot),
            "guilds",
            new_callable=unittest.mock.PropertyMock,
            return_value=[guild],
        ):
            self.assertEqual(len(await self.proto.list_channels()), 3)

        self.assertEqual(
            self.proto.message_parsing("hi <:wave:123> <a:spin:456>"),
            "hi [wave](https://cdn.discordapp.com/emojis/123.webp?size=32) "
            "[spin](https://cdn.discordapp.com/emojis/456.webp?size=32)",
        )

        self.assertFalse(await self.proto._check_admin(SimpleNamespace(guild=None)))
        self.assertTrue(
            await self.proto._check_admin(
                SimpleNamespace(guild=guild, author=SimpleNamespace(id=101, guild_permissions=SimpleNamespace(administrator=False)))
            )
        )
        self.assertTrue(
            await self.proto._check_admin(
                SimpleNamespace(guild=guild, author=SimpleNamespace(id=102, guild_permissions=SimpleNamespace(administrator=True)))
            )
        )
        self.assertFalse(
            await self.proto._check_admin(
                SimpleNamespace(guild=guild, author=SimpleNamespace(id=103, guild_permissions=SimpleNamespace(administrator=False)))
            )
        )

        self.assertTrue(await self.proto._send_dm(SimpleNamespace(send=AsyncMock()), "ok"))
        self.assertFalse(
            await self.proto._send_dm(
                SimpleNamespace(send=AsyncMock(side_effect=discord.Forbidden(SimpleNamespace(status=403, reason="no"), "no"))),
                "ok",
            )
        )

    async def test_events_threads_and_send_message_with_reply_button(self) -> None:
        # Bot/webhook message -> WebhookMessageReceived
        bot_msg = SimpleNamespace(
            id=501,
            author=SimpleNamespace(id=888, name="swald", bot=True, display_avatar=SimpleNamespace(url="https://av")),
            content="relayed <:smile:77>",
            channel=SimpleNamespace(id=10),
            attachments=[],
            reference=None,
        )
        await self.proto.on_message(bot_msg)
        events = _drain(self.to_bridge)
        self.assertEqual(type(events[0]).__name__, "WebhookMessageReceived")
        self.assertIn(501, self.proto._sent_message_ids)

        # Normal human message with reference + attachment
        human_msg = SimpleNamespace(
            id=502,
            author=SimpleNamespace(id=202, name="Alice", bot=False, display_avatar=SimpleNamespace(url="https://a")),
            content="hello",
            channel=SimpleNamespace(id=10),
            reference=SimpleNamespace(message_id=400),
            attachments=[SimpleNamespace(id=1, filename="f.txt", url="https://cdn/f.txt", size=5)],
        )
        await self.proto.on_message(human_msg)
        rec_ev = _drain(self.to_bridge)[0]
        self.assertEqual(rec_ev.message.reference.message_id, "400")
        self.assertEqual(rec_ev.message.attachments[0].filename, "f.txt")

        # Edit ignores sent bot messages, forwards others
        await self.proto.on_raw_message_edit(SimpleNamespace(message_id=501, channel_id=10))
        self.assertEqual(_drain(self.to_bridge), [])

        fake_ch = SimpleNamespace(
            id=10,
            fetch_message=AsyncMock(return_value=SimpleNamespace(id=502, content="edited <:smile:77>")),
            trigger_typing=AsyncMock(),
        )
        self.proto.bot.get_channel = lambda _cid: fake_ch
        await self.proto.on_raw_message_edit(SimpleNamespace(message_id=502, channel_id=10))
        self.assertEqual(_drain(self.to_bridge)[0].content, "edited [smile](https://cdn.discordapp.com/emojis/77.webp?size=32)")

        await self.proto.on_raw_message_delete(SimpleNamespace(message_id=502))
        self.assertEqual(_drain(self.to_bridge)[0].message_id, "502")

        await self.proto.on_typing(SimpleNamespace(id=10), SimpleNamespace(id=999), None)
        self.assertEqual(_drain(self.to_bridge), [])
        await self.proto.on_typing(SimpleNamespace(id=10), SimpleNamespace(id=202), None)
        self.assertEqual(_drain(self.to_bridge)[0].room_id, "10")

        await self.proto.send_typing("10")
        fake_ch.trigger_typing.assert_awaited_once()

        # Forum thread create / delete
        forum_parent = MagicMock(spec=discord.ForumChannel)

        async def _hist(limit=1):
            yield SimpleNamespace(
                id=777,
                author=SimpleNamespace(id=202, name="Alice", display_avatar=SimpleNamespace(url="https://a")),
                content="first!",
                attachments=[],
            )

        thread = SimpleNamespace(
            id=700,
            name="Bug",
            parent_id=55,
            parent=forum_parent,
            created_at=datetime.datetime.now(datetime.UTC),
            history=_hist,
        )
        with patch("swald.protocols.helpers.asyncio.sleep", new=AsyncMock()):
            await self.proto.on_thread_create(thread)
        th_ev = _drain(self.to_bridge)[0]
        self.assertTrue(th_ev.newly_created)
        self.assertEqual(th_ev.first_message.content, "first!")

        await self.proto.on_thread_delete(SimpleNamespace(id=700))
        self.assertEqual(_drain(self.to_bridge)[0].thread_id, "700")

        forum_parent.create_thread = AsyncMock(return_value=SimpleNamespace(id=800, last_message_id=801))
        self.proto.bot.get_channel = lambda _cid: forum_parent
        self.assertEqual(
            await self.proto.create_thread(
                "55", "Post title", Message("1", User("u", "A"), None, "Body", [], "10", "st")
            ),
            ("800", "801"),
        )

        # send_message with reply button + oversized attachment
        webhook = SimpleNamespace(user=self.proto.bot.user, send=AsyncMock(return_value=SimpleNamespace(id=9001)))
        text_ch = MagicMock(spec=discord.TextChannel)
        text_ch.id = 10
        text_ch.guild = SimpleNamespace(id=1)
        text_ch.webhooks = AsyncMock(return_value=[webhook])
        text_ch.fetch_message = AsyncMock(
            side_effect=discord.NotFound(SimpleNamespace(status=404, reason="nf"), "missing")
        )
        self.proto.bot.get_channel = lambda _cid: text_ch

        out_id = await self.proto.send_message(
            "10",
            Message(
                id="src1",
                user=User(id="u1", name="Bob", avatar_url="https://av"),
                reference=MessageReference(connection_id="st", room_id="2", message_id="0"),
                content="Hey",
                attachments=[Attachment(id="a1", filename="huge.zip", url="https://cdn/huge.zip", size=999999999)],
                room_id="2",
                connection_id="st",
            ),
            reply_to="400",
        )
        self.assertEqual(out_id, "9001")
        kwargs = webhook.send.await_args.kwargs
        self.assertIn("File too big", kwargs["content"])
        self.assertIsNotNone(kwargs["view"])

    async def test_discord_webhook_patch_execute_webhook(self) -> None:
        fake_adapter = SimpleNamespace(request=AsyncMock(return_value='{"id": "123"}'))
        res = await patched_execute_webhook(
            fake_adapter,
            111,
            "tok",
            session=None,
            payload={"content": "hi", "attachments": [{"id": 0}]},
            thread_name="Post",
            message_reference={"message_id": "9"},
            with_components=False,
            wait=True,
        )
        self.assertEqual(res, {"id": "123"})
        sent_payload = fake_adapter.request.await_args.kwargs["payload"]
        self.assertNotIn("attachments", sent_payload)
        self.assertEqual(sent_payload["thread_name"], "Post")
        self.assertEqual(sent_payload["message_reference"], {"message_id": "9"})

    async def test_everyone_ping_permission_gating(self) -> None:
        allowed_ch = SimpleNamespace(
            id=10, permissions_for=lambda _u: SimpleNamespace(mention_everyone=True)
        )
        human = SimpleNamespace(
            id=503,
            author=SimpleNamespace(id=202, name="Alice", bot=False, display_avatar=SimpleNamespace(url="https://a")),
            content="hello @everyone",
            channel=allowed_ch,
            reference=None,
            attachments=[],
            mention_everyone=True,
        )
        await self.proto.on_message(human)
        self.assertTrue(_drain(self.to_bridge)[0].message.pings_everyone)

        human.channel = SimpleNamespace(
            id=10, permissions_for=lambda _u: SimpleNamespace(mention_everyone=False)
        )
        await self.proto.on_message(human)
        self.assertFalse(_drain(self.to_bridge)[0].message.pings_everyone)


class SpacebarProtocolAndPatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._orig_api = discord.http.Route.API_BASE_URL
        self._orig_cdn = discord.asset.Asset.BASE
        self._orig_gw = discord.http.HTTPClient.get_gateway
        self._orig_bot_gw = discord.http.HTTPClient.get_bot_gateway

        self.to_bridge: queue.Queue = queue.Queue()
        self.proto = SpacebarProtocol(
            "tok",
            "sb-main",
            self.to_bridge,
            command_prefix="!sw ",
            api="https://api.sb.test",
            gateway="wss://gw.sb.test",
            cdn="https://cdn.sb.test",
        )
        self.proto.bot._connection.user = SimpleNamespace(id=777, name="swald", bot=True)

    def tearDown(self) -> None:
        discord.http.Route.API_BASE_URL = self._orig_api
        discord.asset.Asset.BASE = self._orig_cdn
        discord.http.HTTPClient.get_gateway = self._orig_gw
        discord.http.HTTPClient.get_bot_gateway = self._orig_bot_gw

    async def test_channels_room_link_errors_parsing_and_send_fallback(self) -> None:
        tc = SimpleNamespace(id=10, name="general", category=SimpleNamespace(name="Chat"))
        vc = MagicMock(spec=discord.VoiceChannel)
        vc.id = 20
        vc.name = "Voice"
        th = MagicMock(spec=discord.Thread)
        th.id = 30
        guild = SimpleNamespace(id=1, name="SBGuild", text_channels=[tc], voice_channels=[vc])

        with patch.object(
            type(self.proto.bot),
            "guilds",
            new_callable=unittest.mock.PropertyMock,
            return_value=[guild],
        ):
            chans = await self.proto.list_channels()
        self.assertEqual(len(chans), 1)
        self.assertEqual(chans[0].kind, "text")

        self.proto.bot.get_channel = lambda cid: {10: tc, 20: vc, 30: th}.get(cid)
        self.assertEqual(self.proto._channel_kind("20"), "voice")
        self.assertEqual(self.proto._channel_kind("bad"), "text")
        self.assertTrue(self.proto._channel_exists("10"))
        self.assertFalse(self.proto._channel_exists("bad"))

        self.assertIn("Spacebar", await self.proto._room_link_error(SimpleNamespace(channel=tc), "20"))
        self.assertIsNone(await self.proto._room_link_error(SimpleNamespace(channel=th)))
        self.assertIsNone(await self.proto._room_link_error(SimpleNamespace(channel=tc)))

        self.assertEqual(
            self.proto.message_parsing("<:ok:55>"),
            "[ok](https://cdn.sb.test/emojis/55.webp?size=32)",
        )

        # Whitespace/empty text falls back to "." on send_message
        webhook = SimpleNamespace(user=self.proto.bot.user, send=AsyncMock(return_value=SimpleNamespace(id=444)))
        tc.webhooks = AsyncMock(return_value=[webhook])
        tc.guild = guild
        res_id = await self.proto.send_message(
            "10",
            Message(id="m1", user=User(id="u1", name="Bob"), reference=None, content="   ", attachments=[], room_id="1", connection_id="dc"),
            reply_to="12",
        )
        self.assertEqual(res_id, "444")
        self.assertEqual(webhook.send.await_args.kwargs["content"], ".")
        self.assertEqual(webhook.send.await_args.kwargs["message_reference"]["message_id"], "12")

        # 50013 during edit_message triggers _warn_webhook_perm (cooldown deduped)
        tc2 = SimpleNamespace(
            id=11,
            webhooks=AsyncMock(side_effect=discord.Forbidden(SimpleNamespace(status=403, reason="no"), {"code": 50013, "message": "Missing"})),
            send=AsyncMock(),
        )
        self.proto.bot.get_channel = lambda _cid: tc2
        with self.assertRaises(discord.Forbidden):
            await self.proto.edit_message("11", "99", "new")
        tc2.send.assert_awaited_once()
        with self.assertRaises(discord.Forbidden):
            await self.proto.edit_message("11", "99", "new")
        self.assertEqual(tc2.send.await_count, 1)

    async def test_spacebar_patches_sanitize_parse_response_and_endpoints(self) -> None:
        raw = {
            "member": {"roles": [{"id": "1"}, {"id": "2"}]},
            "mentions": [{"member": {"roles": [{"id": "3"}, "4"]}}],
            "referenced_message": {"member": {"roles": [{"id": "5"}]}},
            "message_snapshots": [{"message": {"member": {"roles": [{"id": "6"}]}}}],
        }
        sanitized = _sanitize_message_data(raw)
        self.assertEqual(sanitized["member"]["roles"], ["1", "2"])
        self.assertEqual(sanitized["mentions"][0]["member"]["roles"], ["3", "4"])
        self.assertEqual(sanitized["referenced_message"]["member"]["roles"], ["5"])
        self.assertEqual(sanitized["message_snapshots"][0]["message"]["member"]["roles"], ["6"])

        fake_resp = SimpleNamespace(
            headers={"content-type": "application/json; charset=utf-8"},
            text=AsyncMock(return_value=json.dumps({"ok": True})),
        )
        parsed = await discord.http.parse_response(fake_resp)
        self.assertEqual(parsed, {"ok": True})

        ep = SpacebarEndpoints(
            api="https://custom.api",
            cdn="https://custom.cdn",
            gateway="wss://custom.gw",
        )
        ep.apply()
        self.assertTrue(discord.http.Route.API_BASE_URL.startswith("https://custom.api"))
        self.assertEqual(discord.asset.Asset.BASE, "https://custom.cdn")
        gw = await discord.http.HTTPClient.get_gateway(SimpleNamespace(), zlib=False)
        self.assertTrue(gw.startswith("wss://custom.gw"))
        ep.restore()
        self.assertEqual(discord.asset.Asset.BASE, "https://cdn.sb.test")

    def test_spacebar_guild_voice_states_null_channel_id(self) -> None:
        guild_data = {
            "id": "1471633604298454354",
            "voice_states": [
                {"user_id": "1", "channel_id": None, "session_id": "abc"},
                {"user_id": "2", "session_id": "def"},
                {"user_id": "3", "channel_id": "999", "session_id": "ghi"},
            ],
        }
        sanitized = _sanitize_guild_data(guild_data)
        self.assertEqual(
            sanitized["voice_states"],
            [{"user_id": "3", "channel_id": "999", "session_id": "ghi"}],
        )

        # Ensure the patched Guild._from_data also sanitizes before delegating.
        # Build a minimal guild payload and verify no TypeError is raised.
        minimal_guild = {
            "id": "1471633604298454354",
            "name": "Test",
            "roles": [],
            "channels": [],
            "emojis": [],
            "voice_states": [
                {"user_id": "1", "channel_id": None, "session_id": "abc"},
            ],
        }
        state = SimpleNamespace(
            self_id=1,
            store_emoji=lambda g, d: None,
            _add_sticker=lambda s: None,
            _add_sound=lambda s: None,
            _get_guild=lambda gid: None,
            _get_user=lambda uid: None,
            http=None,
            user=SimpleNamespace(id=1),
            member_cache_flags=discord.MemberCacheFlags.none(),
        )
        guild = discord.Guild(data=minimal_guild, state=state)
        self.assertEqual(guild._voice_states, {})


class FluxerProtocolAndPatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.to_bridge: queue.Queue = queue.Queue()
        self.proto = FluxerProtocol("tok", "fx-main", self.to_bridge, command_prefix="!sw ")
        self.proto.bot._user = SimpleNamespace(id=555, username="swald", bot=True)

    async def test_channels_events_threads_and_messaging(self) -> None:
        cat = SimpleNamespace(id=1, name="Cat", type=fluxer.ChannelType.GUILD_CATEGORY, guild_id=10, parent_id=None, is_voice_channel=False, is_thread=False)
        tc = SimpleNamespace(id=2, name="gen", type=fluxer.ChannelType.GUILD_TEXT, guild_id=10, parent_id=1, is_voice_channel=False, is_thread=False)
        vc = SimpleNamespace(id=3, name="talk", type=fluxer.ChannelType.GUILD_VOICE, guild_id=10, parent_id=1, is_voice_channel=True, is_thread=False)
        forum = SimpleNamespace(id=4, name="ideas", type=15, guild_id=10, parent_id=None, is_voice_channel=False, is_thread=False, is_forum=True)
        guild = SimpleNamespace(id=10, name="FxGuild", owner_id=42)

        self.proto.bot._guilds = {10: guild}
        self.proto.bot._channels = {1: cat, 2: tc, 3: vc, 4: forum}
        chans = await self.proto.list_channels()
        self.assertEqual([(c.id, c.kind, c.category) for c in chans], [
            ("2", "text", "Cat"),
            ("3", "voice", "Cat"),
            ("4", "forum", None),
        ])

        # _check_admin owner + role permissions + NotFound
        self.assertTrue(await self.proto._check_admin(SimpleNamespace(guild=guild, author=SimpleNamespace(id=42))))
        guild.fetch_member = AsyncMock(return_value=SimpleNamespace(roles=[900]))
        guild.fetch_roles = AsyncMock(return_value=[SimpleNamespace(id=900, permissions=int(fluxer.Permissions.ADMINISTRATOR))])
        self.assertTrue(await self.proto._check_admin(SimpleNamespace(guild=guild, author=SimpleNamespace(id=77))))
        guild.fetch_member = AsyncMock(side_effect=fluxer.NotFound(404, "not found", "missing"))
        self.assertFalse(await self.proto._check_admin(SimpleNamespace(guild=guild, author=SimpleNamespace(id=77))))

        # Events: message, edit, delete, typing, thread create/delete
        await self.proto.on_message(
            SimpleNamespace(
                id=100,
                author=SimpleNamespace(id=200, username="Eve", avatar_url="https://av", bot=False),
                content="hi <:fx:88>",
                attachments=[],
                referenced_message=SimpleNamespace(id=99),
                channel_id=2,
            )
        )
        msg_ev = _drain(self.to_bridge)[0]
        self.assertEqual(msg_ev.message.reference.message_id, "99")
        self.assertIn("fluxerusercontent.com/emojis/88.webp", msg_ev.message.content)

        self.proto._sent_message_ids.add(101)
        await self.proto.on_message_edit(SimpleNamespace(id=101, author=SimpleNamespace(id=200, bot=False), content="skip"))
        self.assertEqual(_drain(self.to_bridge), [])
        await self.proto.on_message_edit(SimpleNamespace(id=102, author=SimpleNamespace(id=200, bot=False), content="updated"))
        self.assertEqual(_drain(self.to_bridge)[0].content, "updated")

        await self.proto.on_message_delete({"id": 102})
        self.assertEqual(_drain(self.to_bridge)[0].message_id, "102")

        await self.proto.on_typing_start({"user_id": 200, "channel_id": 2})
        self.assertEqual(_drain(self.to_bridge)[0].room_id, "2")

        # Thread create in forum fetches opening message
        th_chan = SimpleNamespace(
            id=50,
            name="Bug",
            parent_id=4,
            fetch_messages=AsyncMock(return_value=[SimpleNamespace(id=51, author=SimpleNamespace(id=200, username="Eve", avatar_url=None), content="first!", attachments=[])]),
        )
        with patch("swald.protocols.fluxer.asyncio.sleep", new=AsyncMock()):
            await self.proto.on_thread_create(th_chan, newly_created=True)
        self.assertEqual(_drain(self.to_bridge)[0].first_message.content, "first!")

        await self.proto.on_thread_delete({"id": 50})
        self.assertEqual(_drain(self.to_bridge)[0].thread_id, "50")

        # create_thread on forum + webhook send_message + edit_message
        self.proto.bot._http = SimpleNamespace(
            start_thread=AsyncMock(return_value={"id": "60", "name": "Post", "message": {"id": "61"}})
        )
        self.assertEqual(await self.proto.create_thread("4", "Post", None), ("60", "61"))

        wh = SimpleNamespace(
            id=700,
            user=SimpleNamespace(id=555),
            send=AsyncMock(return_value=SimpleNamespace(id=808)),
            edit_message=AsyncMock(),
        )
        self.proto._webhooks["2"] = wh
        out = await self.proto.send_message(
            "2",
            Message(id="1", user=User("u", "Bob"), reference=None, content="yo", attachments=[Attachment(id="a", filename="b.bin", url="https://u", size=999999999)], room_id="9", connection_id="dc"),
            reply_to="10",
        )
        self.assertEqual(out, "808")
        await self.proto.edit_message("2", "808", "yo2")
        wh.edit_message.assert_awaited_once_with(808, content="yo2", thread_id=None)

    async def test_fluxer_patches_channel_properties_and_dispatch(self) -> None:
        ch_thread = SimpleNamespace(type=11)
        ch_forum = SimpleNamespace(type=15)
        self.assertTrue(FluxerChannel.is_thread.fget(ch_thread))
        self.assertTrue(FluxerChannel.is_forum.fget(ch_forum))

        fired = []

        async def _fire(name, *args):
            fired.append((name, args))

        fake_client = SimpleNamespace(
            _http=None,
            _guilds={10: SimpleNamespace(id=10)},
            _channels={},
            _voice_states={},
            _fire=_fire,
        )
        await self.proto.bot._dispatch.__func__(
            fake_client,
            "THREAD_CREATE",
            {"id": "333", "type": 11, "guild_id": "10", "parent_id": "2", "name": "t", "newly_created": True},
        )
        self.assertIn(333, fake_client._channels)
        self.assertEqual(fired[0][0], "on_thread_create")
        await self.proto.bot._dispatch.__func__(fake_client, "THREAD_DELETE", {"id": "333"})
        self.assertNotIn(333, fake_client._channels)

    async def test_fluxer_everyone_ping_permission_gating(self) -> None:
        guild = SimpleNamespace(id=10, name="Fx", owner_id=42)
        guild.fetch_member = AsyncMock(return_value=SimpleNamespace(roles=[900]))
        guild.fetch_roles = AsyncMock(
            return_value=[
                SimpleNamespace(
                    id=900, permissions=int(fluxer.Permissions.MENTION_EVERYONE)
                )
            ]
        )
        msg = SimpleNamespace(
            id=201,
            author=SimpleNamespace(id=200, username="Eve", avatar_url="https://av", bot=False),
            content="hey @everyone",
            attachments=[],
            referenced_message=None,
            channel_id=2,
            guild=guild,
        )
        await self.proto.on_message(msg)
        self.assertTrue(_drain(self.to_bridge)[0].message.pings_everyone)

        guild.fetch_roles = AsyncMock(
            return_value=[SimpleNamespace(id=900, permissions=0)]
        )
        await self.proto.on_message(msg)
        self.assertFalse(_drain(self.to_bridge)[0].message.pings_everyone)

        # guild owner always allowed
        msg.author.id = 42
        await self.proto.on_message(msg)
        self.assertTrue(_drain(self.to_bridge)[0].message.pings_everyone)


class StoatProtocolAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.to_bridge: queue.Queue = queue.Queue()
        self.proto = StoatProtocol("tok", "st-main", self.to_bridge, command_prefix="!sw ")
        self.proto.bot.state.me = SimpleNamespace(id="bot-st", name="swald", bot=True)

    async def test_channels_admin_events_and_masquerade_fallback(self) -> None:
        cat = SimpleNamespace(name="Cat")
        srv = SimpleNamespace(name="StoatSrv", owner_id="owner-1")
        tc = MagicMock(spec=stoat.TextChannel)
        tc.id = "t1"
        tc.name = "general"
        tc.voice = None
        tc.category = cat
        tc.server = srv
        tvc = MagicMock(spec=stoat.TextChannel)
        tvc.id = "t2"
        tvc.name = "lobby"
        tvc.voice = SimpleNamespace(max_users=10)
        tvc.category = None
        tvc.server = srv
        vc = MagicMock(spec=stoat.VoiceChannel)
        vc.id = "v1"
        vc.name = "voice"
        vc.category = None
        vc.server = srv
        channels_map = {"t1": tc, "t2": tvc, "v1": vc}
        with patch.object(
            type(self.proto.bot),
            "channels",
            new_callable=unittest.mock.PropertyMock,
            return_value=channels_map,
        ):
            chans = await self.proto.list_channels()
        self.assertEqual([(c.id, c.kind, c.category, c.guild) for c in chans], [
            ("t1", "text", "Cat", "StoatSrv"),
            ("t2", "voice", None, "StoatSrv"),
            ("v1", "voice", None, "StoatSrv"),
        ])

        # _check_admin: owner True, manage_server True, NoData False
        self.assertTrue(
            await self.proto._check_admin(SimpleNamespace(server=srv, author=SimpleNamespace(id="owner-1")))
        )
        tc.permissions_for = lambda _m: stoat.Permissions(manage_server=True)
        srv.fetch_member = AsyncMock(return_value=SimpleNamespace(id="u2"))
        with patch.object(type(self.proto.bot), "fetch_channel", new=AsyncMock(return_value=tc)):
            self.assertTrue(
                await self.proto._check_admin(SimpleNamespace(server=srv, channel_id="t1", author=SimpleNamespace(id="u2")))
            )

        # NoData and server=None property access
        self.assertFalse(await self.proto._check_admin(types.SimpleNamespace(server=None)))

        def _raise_no_data(_self):
            raise StoatNoData("server", stoat.Server)

        bad_msg = type("BadMsg", (), {"server": property(_raise_no_data)})()
        self.assertFalse(await self.proto._check_admin(bad_msg))

        # Events: webhook skipped, bot -> WebhookMessageReceived, human with reply
        await self.proto._on_message_create(
            SimpleNamespace(message=SimpleNamespace(webhook=SimpleNamespace(name="w")))
        )
        self.assertEqual(_drain(self.to_bridge), [])

        await self.proto._on_message_create(
            SimpleNamespace(
                message=SimpleNamespace(
                    webhook=None,
                    id="m-bot",
                    channel_id="t1",
                    content="bot <:e:12>",
                    replies=[],
                    attachments=[],
                    author=SimpleNamespace(id="b1", name="wh", bot=True, avatar=None),
                )
            )
        )
        self.assertEqual(type(_drain(self.to_bridge)[0]).__name__, "WebhookMessageReceived")

        await self.proto._on_message_create(
            SimpleNamespace(
                message=SimpleNamespace(
                    webhook=None,
                    id="m-hum",
                    channel_id="t1",
                    content="hello",
                    replies=["m0"],
                    attachments=[SimpleNamespace(id="a1", filename="pic.png", url=lambda: "https://s/pic.png", size=12)],
                    author=SimpleNamespace(id="u1", name="Alice", bot=False, avatar=None),
                )
            )
        )
        hum_ev = _drain(self.to_bridge)[0]
        self.assertEqual(hum_ev.message.reference.message_id, "m0")
        self.assertEqual(hum_ev.message.attachments[0].url, "https://s/pic.png")

        # Update / Delete / Typing / Edit / Delete HTTP calls
        self.proto._sent_message_ids.add("skip-edit")
        await self.proto._on_message_update(
            SimpleNamespace(after=SimpleNamespace(id="skip-edit", webhook=None, content="x"))
        )
        self.assertEqual(_drain(self.to_bridge), [])
        await self.proto._on_message_update(
            SimpleNamespace(after=SimpleNamespace(id="m-hum", webhook=None, content="new"))
        )
        self.assertEqual(_drain(self.to_bridge)[0].content, "new")

        await self.proto._on_message_delete(SimpleNamespace(message_id="m-hum"))
        self.assertEqual(_drain(self.to_bridge)[0].message_id, "m-hum")

        await self.proto._on_typing_start(SimpleNamespace(user_id="u1", channel_id="t1"))
        self.assertEqual(_drain(self.to_bridge)[0].room_id, "t1")

        with (
            patch.object(type(self.proto.bot.http), "edit_message", new=AsyncMock()) as edit_mock,
            patch.object(type(self.proto.bot.http), "delete_message", new=AsyncMock()) as del_mock,
        ):
            await self.proto.edit_message("t1", "m-hum", "edited")
            await self.proto.delete_message("t1", "m-hum")
            edit_mock.assert_awaited_once()
            del_mock.assert_awaited_once()

        # send_message: masquerade HTTPException falls back to prefixed content without masquerade
        err = stoat.HTTPException(SimpleNamespace(status=403, reason="Forbidden"), {"type": "MissingPermission"})
        target_ch = SimpleNamespace(
            id="t1",
            send=AsyncMock(side_effect=[err, SimpleNamespace(id="st-sent-2")]),
        )
        with patch.object(type(self.proto.bot), "fetch_channel", new=AsyncMock(return_value=target_ch)):
            sent_id = await self.proto.send_message(
                "t1",
                Message(id="1", user=User(id="u1", name="Alice", avatar_url="https://av"), reference=None, content="hola", attachments=[], room_id="r", connection_id="dc"),
            )
            self.assertEqual(sent_id, "st-sent-2")
            second_call = target_ch.send.await_args_list[1].kwargs
            self.assertIn("lack the masquerade permission", second_call["content"])
            self.assertNotIn("masquerade", second_call)

            # If second send raises Forbidden -> _warn_perm falls back to another server TextChannel and returns None
            fallback_tc = stoat.TextChannel.__new__(stoat.TextChannel)
            fallback_tc.id = "t-fallback"
            fallback_tc.voice = None
            target_ch.server = SimpleNamespace(channels=[target_ch, fallback_tc])
            target_ch.send = AsyncMock(
                side_effect=[
                    err,
                    stoat.Forbidden(SimpleNamespace(status=403, reason="no"), {"type": "MissingPermission"}),
                    stoat.Forbidden(SimpleNamespace(status=403, reason="no"), {"type": "MissingPermission"}),
                ]
            )
            with patch.object(stoat.TextChannel, "send", new=AsyncMock()) as warn_send:
                res_none = await self.proto.send_message(
                    "t1",
                    Message(id="2", user=User(id="u1", name="Alice"), reference=None, content="hola", attachments=[], room_id="r", connection_id="dc"),
                )
                self.assertIsNone(res_none)
                warn_send.assert_awaited_once()
                self.assertIn("Send Messages", warn_send.await_args.args[0])
                self.assertIn("<#t1>", warn_send.await_args.args[0])
