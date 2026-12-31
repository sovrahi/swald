import queue
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import discord

from swald.bridge import Bridge
from swald.database import Database, SQLiteBackend
from swald.ipc import (
    MessageEdited,
    MessagePayload,
    MessageReceived,
    UserPayload,
)
from swald.mentions import (
    extract_discord_mentions,
    neutralize_everyone,
    replace_channel_mentions,
    resolve_discord_target_mentions,
    resolve_user_mentions,
)
from swald.protocol_process import _payload_to_message
from swald.protocols.discord import DiscordProtocol
from swald.protocols.stoat import StoatProtocol


class MentionsHelperTests(unittest.TestCase):
    def test_replace_channel_mentions_respects_code_blocks(self):
        content = "See <#111> and <#222>, but not `<#111>` or ```\n<#111>\n```"
        out = replace_channel_mentions(
            content,
            channel_map={"111": "999"},
            channel_names={"222": "random"},
        )
        self.assertEqual(
            out,
            "See <#999> and #random, but not `<#111>` or ```\n<#111>\n```",
        )

    def test_resolve_user_mentions_skips_reserved_email_and_code(self):
        lookup = {"alice": "U1", "bob": "U2"}.get
        content = "Hey @alice, @bob! @everyone @here @online mail@alice.com `@alice`"
        out, ids = resolve_user_mentions(content, lambda n: lookup(n.lower()))
        self.assertEqual(
            out,
            "Hey <@U1>, <@U2>! @everyone @here @online mail@alice.com `@alice`",
        )
        self.assertEqual(ids, ["U1", "U2"])

    def test_extract_discord_mentions(self):
        msg = SimpleNamespace(
            mentions=[SimpleNamespace(id=10, name="alice", display_name="Alice", global_name=None)],
            role_mentions=[SimpleNamespace(id=20, name="Mods")],
            channel_mentions=[SimpleNamespace(id=30, name="general")],
            guild=None,
        )
        out, ch_map = extract_discord_mentions("Hi <@!10> <@&20> in <#30> `<@10>`", msg)
        self.assertEqual(out, "Hi @Alice @Mods in <#30> `<@10>`")
        self.assertEqual(ch_map, {"30": "general"})

    def test_neutralize_everyone_respects_code(self):
        self.assertEqual(
            neutralize_everyone("hey @everyone `@everyone` @here"),
            "hey @ everyone `@everyone` @here",
        )

    def test_payload_neutralizes_everyone_unless_allowed(self):
        payload = MessagePayload(
            id="m1",
            user=UserPayload(id="u1", name="Bob", avatar_url=None),
            reference=None,
            content="hey @everyone",
            attachments=[],
            room_id="r1",
            connection_id="dc",
        )
        self.assertEqual(_payload_to_message(payload).content, "hey @ everyone")
        allowed = MessagePayload(
            id="m2",
            user=UserPayload(id="u1", name="Bob", avatar_url=None),
            reference=None,
            content="hey @everyone",
            attachments=[],
            room_id="r1",
            connection_id="dc",
            pings_everyone=True,
        )
        msg = _payload_to_message(allowed)
        self.assertEqual(msg.content, "hey @everyone")
        self.assertTrue(msg.pings_everyone)

    def test_resolve_discord_target_mentions(self):
        channel = SimpleNamespace(
            guild=SimpleNamespace(
                members=[
                    SimpleNamespace(id=42, name="alice_dc", global_name="Alice", display_name="Alice", nick=None),
                ]
            )
        )
        out, uids = resolve_discord_target_mentions("Ping @Alice!", channel)
        self.assertEqual(out, "Ping <@42>!")
        self.assertEqual(uids, ["42"])


class BridgeChannelMentionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.backend = SQLiteBackend(":memory:")
        self.db = Database(self.backend)
        await self.db.connect()
        self.bridge = Bridge(self.db)

        await self.db.create_bridge("b1", "dc", "100")
        await self.db.add_room_to_bridge("b1", "st", "ST_ROOM")

        self.dc_from = queue.Queue()
        self.st_from = queue.Queue()
        self.bridge.register_protocol_queue("dc", queue.Queue(), self.dc_from, "discord")
        self.bridge.register_protocol_queue("st", queue.Queue(), self.st_from, "stoat")

    async def asyncTearDown(self):
        await self.db.close()

    async def test_channel_mentions_translated_on_send_and_edit(self):
        send_future = self.bridge._pending_sends
        orig_put = self.st_from.put

        def _put_and_resolve(item):
            orig_put(item)
            if hasattr(item, "request_id") and item.request_id in send_future:
                send_future[item.request_id].set_result("st_msg_1")

        self.st_from.put = _put_and_resolve

        await self.bridge.handle_event(MessageReceived(
            connection_id="dc",
            message=MessagePayload(
                id="dc_msg_1",
                user=UserPayload(id="u1", name="Alice"),
                reference=None,
                content="Check <#100> and <#999>",
                attachments=[],
                room_id="100",
                connection_id="dc",
                channel_mentions={"999": "off-topic"},
            ),
        ))

        sent = self.st_from.get_nowait()
        self.assertEqual(sent.message.content, "Check <#ST_ROOM> and #off-topic")

        await self.bridge.handle_event(MessageEdited(
            connection_id="dc",
            message_id="dc_msg_1",
            content="Edited <#100> and <#999>",
            channel_mentions={"999": "off-topic"},
        ))
        edited = self.st_from.get_nowait()
        self.assertEqual(edited.content, "Edited <#ST_ROOM> and #off-topic")


class StoatEmojiAndMentionTests(unittest.IsolatedAsyncioTestCase):
    async def test_stoat_emoji_parsing_and_mentions(self):
        proto = StoatProtocol("tok", "st-main", to_bridge=queue.Queue())
        eid = "01G7ABCDEF1234567890123456"
        uid = "01G7USER001234567890123456"

        emoji_obj = SimpleNamespace(
            id=eid,
            name="wave",
            image=SimpleNamespace(url=lambda: f"https://cdn.stoatusercontent.com/emojis/{eid}"),
        )
        proto.bot = MagicMock()
        proto.bot.get_emoji = MagicMock(return_value=emoji_obj)
        proto.bot.get_user = MagicMock(return_value=SimpleNamespace(id=uid, name="alice", display_name="Alice"))
        proto.bot.get_channel = MagicMock(return_value=SimpleNamespace(id="CH1", name="general"))

        parsed_sync = proto.message_parsing(f"Hi :{eid}: `:{eid}:`")
        self.assertEqual(
            parsed_sync,
            f"Hi [wave](https://cdn.stoatusercontent.com/emojis/{eid}) `:{eid}:`",
        )

        out, ch_mentions = await proto._extract_outgoing(f"Yo <@{uid}> :{eid}: in <#CH1>")
        self.assertEqual(
            out,
            f"Yo @Alice [wave](https://cdn.stoatusercontent.com/emojis/{eid}) in <#CH1>",
        )
        self.assertEqual(ch_mentions, {"CH1": "general"})

    async def test_stoat_send_resolves_target_mentions(self):
        proto = StoatProtocol("tok", "st-main", to_bridge=queue.Queue())
        uid = "01G7USER001234567890123456"
        server = SimpleNamespace(
            members=[SimpleNamespace(id=uid, name="alice", display_name="Alice", nickname=None)]
        )
        channel = SimpleNamespace(
            server=server,
            send=AsyncMock(return_value=SimpleNamespace(id="m_out")),
        )
        proto.bot = MagicMock()
        proto.bot.fetch_channel = AsyncMock(return_value=channel)

        msg = MessagePayload(
            id="m1",
            user=UserPayload(id="u0", name="Bob"),
            reference=None,
            content="Hello @Alice",
            attachments=[],
            room_id="r1",
            connection_id="dc",
        )
        mid = await proto.send_message("r1", msg)
        self.assertEqual(mid, "m_out")
        kwargs = channel.send.call_args.kwargs
        self.assertEqual(kwargs["content"], f"Hello <@{uid}>")
        self.assertFalse(kwargs["mention_everyone"])
        self.assertFalse(kwargs["mention_online"])


class DiscordReplySpoilerPingTests(unittest.IsolatedAsyncioTestCase):
    async def test_discord_reply_adds_spoiler_ping(self):
        proto = DiscordProtocol("tok", "dc-main", to_bridge=queue.Queue())
        member = SimpleNamespace(
            id=777, name="Alice", global_name="Alice", display_name="Alice", nick=None
        )
        guild = SimpleNamespace(id=1, members=[member])
        ref_msg = SimpleNamespace(author=SimpleNamespace(name="Alice"), content="orig")
        channel = SimpleNamespace(
            id=10,
            guild=guild,
            fetch_message=AsyncMock(return_value=ref_msg),
        )
        webhook = SimpleNamespace(send=AsyncMock(return_value=SimpleNamespace(id=999)))
        proto._resolve_channel = AsyncMock(return_value=channel)
        proto._get_webhook = AsyncMock(return_value=webhook)

        msg = MessagePayload(
            id="m1",
            user=UserPayload(id="u2", name="Bob", avatar_url=None),
            reference=None,
            content="Hi @Alice",
            attachments=[],
            room_id="10",
            connection_id="st",
        )
        sent_id = await proto.send_message("10", msg, reply_to="500")
        self.assertEqual(sent_id, "999")
        kwargs = webhook.send.call_args.kwargs
        self.assertEqual(kwargs["content"], "||<@777>||/ Hi <@777>")
        allowed = kwargs["allowed_mentions"]
        self.assertIsInstance(allowed, discord.AllowedMentions)
        self.assertFalse(allowed.everyone)
        self.assertFalse(allowed.roles)
        self.assertEqual([u.id for u in allowed.users], [777])

    async def test_discord_reply_to_webhook_message_no_spoiler_ping(self):
        proto = DiscordProtocol("tok", "dc-main", to_bridge=queue.Queue())
        member = SimpleNamespace(
            id=777, name="Alice", global_name="Alice", display_name="Alice", nick=None
        )
        guild = SimpleNamespace(id=1, members=[member])
        # bridged message: sent by a webhook
        ref_msg = SimpleNamespace(
            author=SimpleNamespace(name="Alice"), content="orig", webhook_id=42
        )
        channel = SimpleNamespace(
            id=10,
            guild=guild,
            fetch_message=AsyncMock(return_value=ref_msg),
        )
        webhook = SimpleNamespace(send=AsyncMock(return_value=SimpleNamespace(id=999)))
        proto._resolve_channel = AsyncMock(return_value=channel)
        proto._get_webhook = AsyncMock(return_value=webhook)

        msg = MessagePayload(
            id="m1",
            user=UserPayload(id="u2", name="Bob", avatar_url=None),
            reference=None,
            content="Hi",
            attachments=[],
            room_id="10",
            connection_id="st",
        )
        await proto.send_message("10", msg, reply_to="500")
        kwargs = webhook.send.call_args.kwargs
        self.assertEqual(kwargs["content"], "Hi")
        self.assertEqual(kwargs["allowed_mentions"].users, [])

    async def test_discord_everyone_ping_sent_as_bot(self):
        proto = DiscordProtocol("tok", "dc-main", to_bridge=queue.Queue())
        channel = SimpleNamespace(
            id=10,
            guild=SimpleNamespace(id=1, members=[]),
            fetch_message=AsyncMock(),
            send=AsyncMock(),
        )
        webhook = SimpleNamespace(send=AsyncMock(return_value=SimpleNamespace(id=999)))
        proto._resolve_channel = AsyncMock(return_value=channel)
        proto._get_webhook = AsyncMock(return_value=webhook)

        msg = MessagePayload(
            id="m1",
            user=UserPayload(id="u2", name="Bob", avatar_url=None),
            reference=None,
            content="hello @everyone",
            attachments=[],
            room_id="10",
            connection_id="st",
            pings_everyone=True,
        )
        await proto.send_message("10", msg)
        webhook.send.assert_awaited_once()
        bot_kwargs = channel.send.call_args
        self.assertIn("@everyone", bot_kwargs.args[0])
        self.assertTrue(bot_kwargs.kwargs["allowed_mentions"].everyone)
        self.assertFalse(bot_kwargs.kwargs["allowed_mentions"].users)

        channel.send.reset_mock()
        await proto.send_message(
            "10",
            MessagePayload(
                id="m2",
                user=UserPayload(id="u2", name="Bob", avatar_url=None),
                reference=None,
                content="hello",
                attachments=[],
                room_id="10",
                connection_id="st",
            ),
        )
        channel.send.assert_not_awaited()
