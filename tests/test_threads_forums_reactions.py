from __future__ import annotations

import asyncio
import datetime
import queue
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiosqlite
import discord
import fluxer
from fluxer.models.reaction import PartialEmoji as FluxerPartialEmoji

from swald.bridge import Bridge
from swald.database import Database, SQLiteBackend
from swald.ipc import (
    AddReaction,
    ChannelInfo,
    ChannelsList,
    CommandRequest,
    CommandResponse,
    CreateThread,
    CreateThreadResult,
    DeleteMessage,
    EditMessage,
    EmojiPayload,
    ListChannels,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    ReactionAdded,
    ReactionRemoved,
    RemoveReaction,
    SendMessage,
    SendMessageResult,
    SendTyping,
    ThreadCreated,
    ThreadDeleted,
    ThreadUpdated,
    TypingReceived,
    UpdateThread,
    UserPayload,
)
from swald.models import Attachment, Message, User
from swald.patches import apply as apply_all_patches
from swald.protocol_process import _listen_bridge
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


class _AutoResponderQueue(queue.Queue):
    def __init__(self, loop: asyncio.AbstractEventLoop, responder):
        super().__init__()
        self._loop = loop
        self._responder = responder

    def put(self, item, block=True, timeout=None):  # type: ignore[override]
        super().put(item, block=block, timeout=timeout)
        reply = self._responder(item)
        if reply is not None:
            self._loop.call_soon_threadsafe(self._resolve_later, reply)

    def _resolve_later(self, reply) -> None:
        bridge, event = reply
        self._loop.create_task(bridge.handle_event(event))


class ThreadsForumsAndReactionsBridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.db = Database.from_config(":memory:")
        await self.db.connect()
        self.bridge = Bridge(self.db, prefix="!sw ")
        self.from_queues: dict[str, queue.Queue] = {}

    async def asyncTearDown(self) -> None:
        await self.bridge.close()
        await self.db.close()

    def _add_conn(
        self,
        conn_id: str,
        proto_type: str = "discord",
        channels: list[ChannelInfo] | None = None,
        *,
        send_id_prefix: str = "sent",
        create_thread_result: tuple[str | None, str | None] = ("th-target", "fm-target"),
        create_thread_started: asyncio.Event | None = None,
        create_thread_gate: asyncio.Event | None = None,
    ) -> queue.Queue:
        loop = asyncio.get_running_loop()
        channel_list = channels or []
        counter = 0

        def respond(item):
            nonlocal counter
            if isinstance(item, ListChannels):
                return (
                    self.bridge,
                    ChannelsList(
                        request_id=item.request_id,
                        connection_id=conn_id,
                        channels=list(channel_list),
                    ),
                )
            if isinstance(item, SendMessage):
                counter += 1
                return (
                    self.bridge,
                    SendMessageResult(
                        request_id=item.request_id,
                        connection_id=conn_id,
                        internal_id=item.internal_id,
                        message_id=f"{send_id_prefix}-{counter}",
                    ),
                )
            if isinstance(item, CreateThread):
                res = CreateThreadResult(
                    request_id=item.request_id,
                    connection_id=conn_id,
                    internal_id=item.internal_id,
                    thread_id=create_thread_result[0],
                    first_message_id=create_thread_result[1],
                )
                if create_thread_started is not None:
                    create_thread_started.set()
                if create_thread_gate is not None:
                    async def _deliver_after_gate():
                        await create_thread_gate.wait()
                        await self.bridge.handle_event(res)
                    loop.create_task(_deliver_after_gate())
                    return None
                return (self.bridge, res)
            return None

        to_q: queue.Queue = queue.Queue()
        from_q = _AutoResponderQueue(loop, respond)
        self.from_queues[conn_id] = from_q
        self.bridge.register_protocol_queue(conn_id, to_q, from_q, protocol_type=proto_type)
        return from_q

    async def _run_cmd(
        self, conn_id: str, room_id: str, cmd: str, args: list[str] | None = None, room_kind: str = "text"
    ) -> str:
        await self.bridge.handle_event(
            CommandRequest(
                request_id=1,
                command=cmd,
                connection_id=conn_id,
                room_id=room_id,
                args=args or [],
                room_kind=room_kind,  # type: ignore[arg-type]
            )
        )
        resps = [x for x in _drain(self.from_queues[conn_id]) if isinstance(x, CommandResponse)]
        return resps[-1].result if resps else ""

    async def test_three_way_forum_full_mesh_edit_delete_typing_and_thread_update(self) -> None:
        self._add_conn("dc1", "discord", create_thread_result=("th-dc1", "fm-dc1"), send_id_prefix="m-dc1")
        self._add_conn("dc2", "discord", create_thread_result=("th-dc2", "fm-dc2"), send_id_prefix="m-dc2")
        self._add_conn("fx1", "fluxer", create_thread_result=("th-fx1", "fm-fx1"), send_id_prefix="m-fx1")

        await self.db.create_bridge("parent-forum", "dc1", "forum-1")
        await self.db.add_room_to_bridge("parent-forum", "dc2", "forum-2")
        await self.db.add_room_to_bridge("parent-forum", "fx1", "forum-3")

        opener = MessagePayload(
            id="op-1",
            user=UserPayload(id="u1", name="Alice"),
            reference=None,
            content="Opening post body",
            attachments=[],
            room_id="th-src",
            connection_id="dc1",
        )
        await self.bridge.handle_event(
            ThreadCreated(
                connection_id="dc1",
                thread_id="th-src",
                name="Three way topic",
                parent_room_id="forum-1",
                newly_created=True,
                first_message=opener,
                applied_tags=["Bug"],
            )
        )

        # All 3 threads must belong to the same child thread bridge (full mesh)
        tb = await self.db.get_thread_bridge("dc1", "th-src")
        self.assertIsNotNone(tb)
        self.assertEqual(tb, await self.db.get_thread_bridge("dc2", "th-dc2"))
        self.assertEqual(tb, await self.db.get_thread_bridge("fx1", "th-fx1"))
        meta = await self.db.get_bridge_meta(tb)
        self.assertEqual(meta["kind"], "thread")
        self.assertEqual(meta["parent_bridge_id"], "parent-forum")

        # Drain CreateThreads
        dc2_creates = [x for x in _drain(self.from_queues["dc2"]) if isinstance(x, CreateThread)]
        self.assertEqual(dc2_creates[0].applied_tags, ["Bug"])
        _drain(self.from_queues["fx1"])

        # Message from dc2 reaches BOTH dc1 AND fx1 (previously broken by star topology & traversed bug)
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc2",
                message=MessagePayload(
                    id="m-from-dc2",
                    user=UserPayload(id="u2", name="Bob"),
                    reference=MessageReferencePayload(connection_id="dc2", room_id="th-dc2", message_id="fm-dc2"),
                    content="Reply from dc2",
                    attachments=[],
                    room_id="th-dc2",
                    connection_id="dc2",
                ),
            )
        )
        dc1_sent = [x for x in _drain(self.from_queues["dc1"]) if isinstance(x, SendMessage)]
        fx1_sent = [x for x in _drain(self.from_queues["fx1"]) if isinstance(x, SendMessage)]
        self.assertEqual(len(dc1_sent), 1)
        self.assertEqual(len(fx1_sent), 1)
        self.assertEqual((dc1_sent[0].room_id, dc1_sent[0].reply_to), ("th-src", "op-1"))
        self.assertEqual((fx1_sent[0].room_id, fx1_sent[0].reply_to), ("th-fx1", "fm-fx1"))

        # Edit and Delete target the exact thread_id (not parent forum channel)
        await self.bridge.handle_event(
            MessageEdited(connection_id="dc2", message_id="m-from-dc2", content="Edited reply", room_id="th-dc2")
        )
        dc1_edits = [x for x in _drain(self.from_queues["dc1"]) if isinstance(x, EditMessage)]
        fx1_edits = [x for x in _drain(self.from_queues["fx1"]) if isinstance(x, EditMessage)]
        self.assertEqual((dc1_edits[0].room_id, dc1_edits[0].message_id), ("th-src", "m-dc1-1"))
        self.assertEqual((fx1_edits[0].room_id, fx1_edits[0].message_id), ("th-fx1", "m-fx1-1"))

        await self.bridge.handle_event(
            MessageDeleted(connection_id="dc2", message_id="m-from-dc2", room_id="th-dc2")
        )
        dc1_dels = [x for x in _drain(self.from_queues["dc1"]) if isinstance(x, DeleteMessage)]
        fx1_dels = [x for x in _drain(self.from_queues["fx1"]) if isinstance(x, DeleteMessage)]
        self.assertEqual((dc1_dels[0].room_id, dc1_dels[0].message_id), ("th-src", "m-dc1-1"))
        self.assertEqual((fx1_dels[0].room_id, fx1_dels[0].message_id), ("th-fx1", "m-fx1-1"))

        # Typing inside a thread propagates to the mirror threads
        await self.bridge.handle_event(TypingReceived(connection_id="dc2", room_id="th-dc2"))
        self.assertTrue(any(isinstance(x, SendTyping) and x.room_id == "th-src" for x in _drain(self.from_queues["dc1"])))
        self.assertTrue(any(isinstance(x, SendTyping) and x.room_id == "th-fx1" for x in _drain(self.from_queues["fx1"])))

        # ThreadUpdated propagates rename/archive with echo suppression
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc1", thread_id="th-src", name="Renamed", archived=True)
        )
        dc2_upds = [x for x in _drain(self.from_queues["dc2"]) if isinstance(x, UpdateThread)]
        fx1_upds = [x for x in _drain(self.from_queues["fx1"]) if isinstance(x, UpdateThread)]
        self.assertEqual((dc2_upds[0].thread_id, dc2_upds[0].name, dc2_upds[0].archived), ("th-dc2", "Renamed", True))
        self.assertEqual((fx1_upds[0].thread_id, fx1_upds[0].name, fx1_upds[0].archived), ("th-fx1", "Renamed", True))

        # Echo from dc2 is suppressed
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc2", thread_id="th-dc2", name="Renamed", archived=True)
        )
        self.assertEqual([x for x in _drain(self.from_queues["dc1"]) if isinstance(x, UpdateThread)], [])

        # Two rapid distinct renames from dc1: both propagate, both echoes suppressed,
        # and a genuinely distinct rename from dc2 is NOT suppressed.
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc1", thread_id="th-src", name="Rename A")
        )
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc1", thread_id="th-src", name="Rename B")
        )
        dc2_renames = [x.name for x in _drain(self.from_queues["dc2"]) if isinstance(x, UpdateThread)]
        self.assertEqual(dc2_renames, ["Rename A", "Rename B"])
        _drain(self.from_queues["fx1"])

        # Both echoes from dc2 are suppressed
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc2", thread_id="th-dc2", name="Rename A")
        )
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc2", thread_id="th-dc2", name="Rename B")
        )
        self.assertEqual([x for x in _drain(self.from_queues["dc1"]) if isinstance(x, UpdateThread)], [])

        # Distinct rename from dc2 propagates back to dc1
        await self.bridge.handle_event(
            ThreadUpdated(connection_id="dc2", thread_id="th-dc2", name="Rename C")
        )
        dc1_renames = [x.name for x in _drain(self.from_queues["dc1"]) if isinstance(x, UpdateThread)]
        self.assertEqual(dc1_renames, ["Rename C"])

        # Deleting 1 of 3 threads keeps the remaining 2 linked
        await self.bridge.handle_event(ThreadDeleted(connection_id="dc1", thread_id="th-src"))
        self.assertIsNone(await self.db.get_thread_bridge("dc1", "th-src"))
        self.assertEqual(await self.db.get_thread_bridge("dc2", "th-dc2"), tb)
        self.assertEqual(await self.db.get_thread_bridge("fx1", "th-fx1"), tb)

    async def test_text_channel_thread_starter_message_and_in_flight_message_buffer(self) -> None:
        create_started = asyncio.Event()
        create_gate = asyncio.Event()
        self._add_conn("dc", "discord", send_id_prefix="dc-m")
        self._add_conn(
            "fx",
            "fluxer",
            create_thread_result=("fx-th-99", None),
            send_id_prefix="fx-m",
            create_thread_started=create_started,
            create_thread_gate=create_gate,
        )

        await self.db.create_bridge("b-text", "dc", "ch-dc")
        await self.db.add_room_to_bridge("b-text", "fx", "ch-fx")
        await self.db.record_bridged_message(
            "dc", "msg-starter-dc", "b-text", "fx", "msg-starter-fx",
            source_room_id="ch-dc", target_room_id="ch-fx",
        )

        self.bridge._in_flight_wait_timeout = 0.01
        t_create = asyncio.create_task(
            self.bridge.handle_event(
                ThreadCreated(
                    connection_id="dc",
                    thread_id="dc-th-99",
                    name="x" * 130,  # >100 chars tests normalized echo key
                    parent_room_id="ch-dc",
                    newly_created=True,
                    first_message=None,
                    starter_message_id="msg-starter-dc",
                    is_forum_post=False,
                )
            )
        )
        await create_started.wait()

        # This message times out waiting on in-flight creation and is queued FIFO
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="early-msg-1",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=None,
                    content="First early message",
                    attachments=[],
                    room_id="dc-th-99",
                    connection_id="dc",
                ),
            )
        )
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="early-msg-2",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=None,
                    content="Second early message",
                    attachments=[],
                    room_id="dc-th-99",
                    connection_id="dc",
                ),
            )
        )
        # Release the CreateThread response deterministically
        create_gate.set()
        await t_create

        fx_items = _drain(self.from_queues["fx"])
        ct = next(x for x in fx_items if isinstance(x, CreateThread))
        self.assertEqual(ct.starter_message_id, "msg-starter-fx")
        sms = [x for x in fx_items if isinstance(x, SendMessage)]
        self.assertEqual(
            [(m.room_id, m.message.content) for m in sms],
            [
                ("fx-th-99", "First early message"),
                ("fx-th-99", "Second early message"),
            ],
        )

        # Echo with truncated 100-char name does NOT loop
        await self.bridge.handle_event(
            ThreadCreated(
                connection_id="fx",
                thread_id="fx-th-99",
                name="x" * 100,
                parent_room_id="ch-fx",
                newly_created=True,
                is_forum_post=False,
            )
        )
        self.assertEqual([x for x in _drain(self.from_queues["dc"]) if isinstance(x, CreateThread)], [])

    async def test_autolink_links_forums_skips_threads_and_blocks_forum_text_mismatch(self) -> None:
        self._add_conn(
            "dc",
            "discord",
            [
                ChannelInfo(id="dc-gen", name="general", guild="G1", kind="text"),
                ChannelInfo(id="dc-forum", name="help", guild="G1", kind="forum"),
                ChannelInfo(id="dc-thread", name="topic", guild="G1", kind="text", is_thread=True),
            ],
        )
        self._add_conn(
            "fx",
            "fluxer",
            [
                ChannelInfo(id="fx-gen", name="general", guild="F1", kind="text"),
                ChannelInfo(id="fx-forum", name="help", guild="F1", kind="forum"),
                ChannelInfo(id="fx-thread", name="topic", guild="F1", kind="text", is_thread=True),
            ],
        )
        await self.db.create_bridge("seed", "dc", "dc-gen")
        await self.db.add_room_to_bridge("seed", "fx", "fx-gen")

        preview = await self._run_cmd("dc", "dc-gen", "autolink")
        self.assertIn("1 bridge(s) to link", preview)
        self.assertIn("Forum `#help`", preview)
        self.assertNotIn("topic", preview)

        # Forum cannot join a text bridge
        code = await self._run_cmd("dc", "dc-gen", "add")
        err = await self._run_cmd("fx", "fx-forum", "join", [code], room_kind="forum")
        self.assertIn("Cannot link a forum channel with a text channel", err)

    async def test_reaction_bridge_reference_counting_and_cleanup(self) -> None:
        self._add_conn("dc", "discord")
        self._add_conn("fx", "fluxer")
        self._add_conn("st", "stoat")

        await self.db.create_bridge("b1", "dc", "r-dc")
        await self.db.add_room_to_bridge("b1", "fx", "r-fx")
        await self.db.add_room_to_bridge("b1", "st", "r-st")
        # Link all 3 copies pairwise
        for c1, r1, m1, c2, r2, m2 in [
            ("dc", "r-dc", "m-dc", "fx", "r-fx", "m-fx"),
            ("dc", "r-dc", "m-dc", "st", "r-st", "m-st"),
            ("fx", "r-fx", "m-fx", "st", "r-st", "m-st"),
        ]:
            await self.db.add_message_link(c1, m1, "b1", c2, m2, room_id=r1, linked_room_id=r2)
            await self.db.add_message_link(c2, m2, "b1", c1, m1, room_id=r2, linked_room_id=r1)

        fire = EmojiPayload(name="🔥", is_custom=False)

        # User 1 on dc reacts -> bot adds reaction on fx and st
        await self.bridge.handle_event(
            ReactionAdded(connection_id="dc", room_id="r-dc", message_id="m-dc", user_id="u1", emoji=fire)
        )
        self.assertEqual(len([x for x in _drain(self.from_queues["fx"]) if isinstance(x, AddReaction)]), 1)
        self.assertEqual(len([x for x in _drain(self.from_queues["st"]) if isinstance(x, AddReaction)]), 1)

        # User 2 on dc also reacts with 🔥 -> already on fx & st, no duplicate AddReaction
        await self.bridge.handle_event(
            ReactionAdded(connection_id="dc", room_id="r-dc", message_id="m-dc", user_id="u2", emoji=fire)
        )
        self.assertEqual(_drain(self.from_queues["fx"]), [])
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # User 3 on fx reacts with 🔥 -> dc gets AddReaction, st already has it
        await self.bridge.handle_event(
            ReactionAdded(connection_id="fx", room_id="r-fx", message_id="m-fx", user_id="u3", emoji=fire)
        )
        self.assertEqual(len([x for x in _drain(self.from_queues["dc"]) if isinstance(x, AddReaction)]), 1)
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # User 1 removes -> User 2 still on dc, so fx and st keep 🔥
        await self.bridge.handle_event(
            ReactionRemoved(connection_id="dc", room_id="r-dc", message_id="m-dc", user_id="u1", emoji=fire)
        )
        self.assertEqual(_drain(self.from_queues["fx"]), [])
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # User 2 removes -> fx drops to 0 (RemoveReaction sent!), st still has User 3 from fx
        await self.bridge.handle_event(
            ReactionRemoved(connection_id="dc", room_id="r-dc", message_id="m-dc", user_id="u2", emoji=fire)
        )
        fx_rems = [x for x in _drain(self.from_queues["fx"]) if isinstance(x, RemoveReaction)]
        self.assertEqual(len(fx_rems), 1)
        self.assertEqual((fx_rems[0].room_id, fx_rems[0].message_id), ("r-fx", "m-fx"))
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # User 3 removes on fx -> dc AND st both drop to 0
        await self.bridge.handle_event(
            ReactionRemoved(connection_id="fx", room_id="r-fx", message_id="m-fx", user_id="u3", emoji=fire)
        )
        self.assertEqual(len([x for x in _drain(self.from_queues["dc"]) if isinstance(x, RemoveReaction)]), 1)
        self.assertEqual(len([x for x in _drain(self.from_queues["st"]) if isinstance(x, RemoveReaction)]), 1)

    async def test_legacy_thread_links_migration_to_child_bridges(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = f"{tmpdir}/legacy_threads.db"
            conn = await aiosqlite.connect(db_path)
            await conn.executescript(
                """
                CREATE TABLE bridges (id TEXT PRIMARY KEY);
                CREATE TABLE bridge_rooms (
                    bridge_id TEXT NOT NULL,
                    connection_id TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    PRIMARY KEY (bridge_id, connection_id, room_id)
                );
                CREATE TABLE message_links (
                    connection_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    bridge_id TEXT NOT NULL,
                    linked_connection_id TEXT NOT NULL,
                    linked_message_id TEXT NOT NULL,
                    PRIMARY KEY (connection_id, message_id, bridge_id, linked_connection_id, linked_message_id)
                );
                CREATE TABLE thread_links (
                    bridge_id TEXT NOT NULL,
                    connection_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    linked_connection_id TEXT NOT NULL,
                    linked_thread_id TEXT NOT NULL,
                    PRIMARY KEY (connection_id, thread_id, linked_connection_id, linked_thread_id)
                );
                INSERT INTO bridges VALUES ('parent1');
                INSERT INTO bridge_rooms VALUES ('parent1', 'dc', 'f1');
                INSERT INTO bridge_rooms VALUES ('parent1', 'fx', 'f2');
                INSERT INTO thread_links VALUES ('parent1', 'dc', 't1', 'fx', 't2');
                INSERT INTO thread_links VALUES ('parent1', 'fx', 't2', 'dc', 't1');
                """
            )
            await conn.commit()
            await conn.close()

            db = Database(SQLiteBackend(db_path))
            await db.connect()
            try:
                tb = await db.get_thread_bridge("dc", "t1")
                self.assertIsNotNone(tb)
                self.assertEqual(tb, await db.get_thread_bridge("fx", "t2"))
                self.assertEqual(await db.get_thread_links("dc", "t1"), [])
            finally:
                await db.close()


class ProtocolThreadsForumsAndReactionsTests(unittest.IsolatedAsyncioTestCase):
    async def test_discord_forum_reply_no_crash_edit_webhook_post_tags_and_reactions(self) -> None:
        to_bridge: queue.Queue = queue.Queue()
        proto = DiscordProtocol("tok", "dc", to_bridge, command_prefix="!sw ")
        proto.bot._connection.user = SimpleNamespace(id=999, name="swald", bot=True)

        # 1. list_channels includes forum_channels with kind="forum" and marks threads is_thread=True
        forum_ch = MagicMock(spec=discord.ForumChannel)
        forum_ch.id = 40
        forum_ch.name = "ideas"
        forum_ch.category = SimpleNamespace(id=5, name="Community")
        forum_ch.topic = "Share ideas"
        forum_ch.position = 2
        forum_ch.nsfw = False
        th = SimpleNamespace(id=41, name="post-1", parent=forum_ch)
        guild = SimpleNamespace(
            id=1,
            name="G",
            text_channels=[],
            voice_channels=[],
            forum_channels=[forum_ch],
            threads=[th],
            active_threads=AsyncMock(return_value=[th]),
            emojis=[SimpleNamespace(id=777, name="party")],
        )
        with patch.object(type(proto.bot), "guilds", new_callable=unittest.mock.PropertyMock, return_value=[guild]):
            chans = await proto.list_channels()
        self.assertEqual([(c.id, c.kind, c.is_thread) for c in chans], [
            ("40", "forum", False),
            ("41", "text", True),
        ])

        # 2. send_message reply inside a forum thread fetches reply from THREAD (not ForumChannel parent!)
        webhook = SimpleNamespace(
            user=proto.bot.user,
            send=AsyncMock(return_value=SimpleNamespace(id=5001, channel=SimpleNamespace(id=41))),
            edit_message=AsyncMock(),
        )
        forum_ch.guild = guild
        forum_ch.webhooks = AsyncMock(return_value=[webhook])
        # ForumChannel intentionally has NO fetch_message attribute!
        del forum_ch.fetch_message

        thread_obj = MagicMock(spec=discord.Thread)
        thread_obj.id = 41
        thread_obj.parent = forum_ch
        thread_obj.guild = guild
        thread_obj.fetch_message = AsyncMock(
            return_value=SimpleNamespace(author=SimpleNamespace(name="Alice"), content="OP", webhook_id=None)
        )
        proto.bot.get_channel = lambda cid: {40: forum_ch, 41: thread_obj}.get(cid)

        sent_id = await proto.send_message(
            "41",
            Message(id="src", user=User("u", "Bob"), reference=None, content="Reply", attachments=[], room_id="r", connection_id="fx"),
            reply_to="41",
        )
        self.assertEqual(sent_id, "5001")
        thread_obj.fetch_message.assert_awaited_once_with(41)

        # 3. edit_message works on Discord inside a thread
        await proto.edit_message("41", "5001", "Edited text")
        webhook.edit_message.assert_awaited_once()
        self.assertEqual(webhook.edit_message.await_args.kwargs["thread"], thread_obj)

        # 4. create_thread on ForumChannel uses webhook with thread_name, files, and requires_tag fallback
        tag_default = SimpleNamespace(id=888, name="General")
        forum_ch.available_tags = [tag_default]
        forum_ch.requires_tag = True
        webhook.send.reset_mock()
        webhook.send.return_value = SimpleNamespace(id=6000, channel=SimpleNamespace(id=6000))
        tid, fmid = await proto.create_thread(
            "40",
            "My Post",
            Message(
                id="m1",
                user=User("u", "Alice", "https://av"),
                reference=None,
                content="Hello forum",
                attachments=[Attachment(id="a1", filename="note.txt", url="https://u", size=4, data=b"test")],
                room_id="r",
                connection_id="fx",
            ),
            applied_tags=["NonExistentTag"],
        )
        self.assertEqual((tid, fmid), ("6000", "6000"))
        kw = webhook.send.await_args.kwargs
        self.assertEqual(kw["thread_name"], "My Post")
        self.assertEqual(kw["username"], "Alice")
        self.assertEqual(kw["applied_tags"], ["888"])
        self.assertEqual(len(kw["files"]), 1)

        # 4b. Webhook failure falls back to bot create_thread WITHOUT re-downloading attachment
        webhook.send = AsyncMock(
            side_effect=discord.HTTPException(SimpleNamespace(status=400, reason="bad"), "fail")
        )
        forum_ch.create_thread = AsyncMock(return_value=SimpleNamespace(id=6100, last_message_id=6101))
        download_calls = 0

        class _FakeResp:
            async def read(self):
                return b"fresh-bytes"

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_a):
                return None

        class _FakeSession:
            def get(self, _url):
                nonlocal download_calls
                download_calls += 1
                return _FakeResp()

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_a):
                return None

        with patch("swald.protocols.helpers.aiohttp.ClientSession", return_value=_FakeSession()):
            tid2, fmid2 = await proto.create_thread(
                "40",
                "Fallback Post",
                Message(
                    id="m2",
                    user=User("u", "Alice"),
                    reference=None,
                    content="With file",
                    attachments=[Attachment(id="a2", filename="doc.bin", url="https://cdn/doc.bin", size=11, data=None)],
                    room_id="r",
                    connection_id="fx",
                ),
            )
        self.assertEqual((tid2, fmid2), ("6100", "6101"))
        self.assertEqual(download_calls, 1)
        fallback_files = forum_ch.create_thread.await_args.kwargs["files"]
        self.assertEqual(len(fallback_files), 1)
        self.assertEqual(fallback_files[0].fp.read(), b"fresh-bytes")

        # 5. TextChannel on_thread_create emits is_forum_post=False
        text_parent = MagicMock(spec=discord.TextChannel)
        text_parent.id = 10
        text_thread = SimpleNamespace(
            id=111,
            name="Side discussion",
            parent_id=10,
            parent=text_parent,
            created_at=datetime.datetime.now(datetime.UTC),
            owner_id=202,
        )
        await proto.on_thread_create(text_thread)
        ev = _drain(to_bridge)[0]
        self.assertFalse(ev.is_forum_post)
        self.assertEqual(ev.starter_message_id, "111")

        # 6. Reactions add/remove events + custom/unicode add_reaction/remove_reaction
        await proto.on_raw_reaction_add(
            SimpleNamespace(user_id=999, channel_id=41, message_id=5001, emoji=SimpleNamespace(name="👍", id=None, animated=False))
        )
        self.assertEqual(_drain(to_bridge), [])  # bot own reaction ignored

        await proto.on_raw_reaction_add(
            SimpleNamespace(user_id=202, channel_id=41, message_id=5001, emoji=SimpleNamespace(name="party", id=777, animated=False))
        )
        r_ev = _drain(to_bridge)[0]
        self.assertIsInstance(r_ev, ReactionAdded)
        self.assertTrue(r_ev.emoji.is_custom)
        self.assertEqual(r_ev.emoji.name, "party")

        partial_msg = SimpleNamespace(add_reaction=AsyncMock(), remove_reaction=AsyncMock())
        thread_obj.get_partial_message = lambda _mid: partial_msg
        await proto.add_reaction("41", "5001", EmojiPayload(name="PARTY", is_custom=True))
        partial_msg.add_reaction.assert_awaited_once_with(guild.emojis[0])
        await proto.remove_reaction("41", "5001", EmojiPayload(name="👍", is_custom=False))
        partial_msg.remove_reaction.assert_awaited_once_with("👍", proto.bot.user)

    async def test_fluxer_unicode_reaction_partial_emoji_and_text_thread(self) -> None:
        to_bridge: queue.Queue = queue.Queue()
        proto = FluxerProtocol("tok", "fx", to_bridge, command_prefix="!sw ")
        proto.bot._user = SimpleNamespace(id=555, username="swald", bot=True)

        # Fluxer PartialEmoji.from_data puts demojized name in .name and actual char in .unicode!
        pe = FluxerPartialEmoji.from_data({"name": "👍", "id": None})
        await proto.on_raw_reaction_add(
            SimpleNamespace(user_id=202, channel_id=10, message_id=20, emoji=pe)
        )
        ev = _drain(to_bridge)[0]
        self.assertIsInstance(ev, ReactionAdded)
        self.assertEqual(ev.emoji.name, "👍")
        self.assertFalse(ev.emoji.is_custom)

        # Fluxer text-channel thread creation
        text_parent = SimpleNamespace(id=10, type=fluxer.ChannelType.GUILD_TEXT, is_forum=False)
        proto.bot._channels = {10: text_parent}
        th = SimpleNamespace(
            id=90,
            name="Quick thread",
            parent_id=10,
            created_at=datetime.datetime.now(datetime.UTC),
        )
        await proto.on_thread_create(th, newly_created=None)
        th_ev = _drain(to_bridge)[0]
        self.assertFalse(th_ev.is_forum_post)
        self.assertEqual(th_ev.thread_id, "90")

        # Fluxer on_thread_update ignores unchanged/empty updates and emits only real deltas
        await proto.on_thread_update(
            SimpleNamespace(id=90, name="Quick thread"),
            {"id": "90", "name": "Quick thread"},
        )
        self.assertEqual(_drain(to_bridge), [])

        await proto.on_thread_update(
            SimpleNamespace(id=90, name="Quick thread"),
            {"id": "90", "name": "Quick thread", "thread_metadata": {"archived": True}},
        )
        upd_ev = _drain(to_bridge)[0]
        self.assertIsInstance(upd_ev, ThreadUpdated)
        self.assertEqual((upd_ev.name, upd_ev.archived, upd_ev.locked), (None, True, None))

        # Re-receiving the same archived=True state emits nothing
        await proto.on_thread_update(
            SimpleNamespace(id=90, name="Quick thread"),
            {"id": "90", "name": "Quick thread", "thread_metadata": {"archived": True}},
        )
        self.assertEqual(_drain(to_bridge), [])

    async def test_stoat_and_spacebar_reactions_and_protocol_process_dispatch(self) -> None:
        # Stoat reactions (unicode + ULID custom emoji)
        st_q: queue.Queue = queue.Queue()
        st_proto = StoatProtocol("tok", "st", st_q, command_prefix="!sw ")
        st_proto.bot.state.me = SimpleNamespace(id="bot-st", name="swald", bot=True)

        await st_proto._on_message_react(
            SimpleNamespace(user_id="u1", channel_id="c1", message_id="m1", emoji="🔥")
        )
        ev1 = _drain(st_q)[0]
        self.assertIsInstance(ev1, ReactionAdded)
        self.assertEqual((ev1.emoji.name, ev1.emoji.is_custom), ("🔥", False))

        ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
        with patch.object(type(st_proto.bot), "get_emoji", return_value=SimpleNamespace(id=ulid, name="cool", animated=False)):
            await st_proto._on_message_unreact(
                SimpleNamespace(user_id="u1", channel_id="c1", message_id="m1", emoji=ulid)
            )
        ev2 = _drain(st_q)[0]
        self.assertIsInstance(ev2, ReactionRemoved)
        self.assertEqual((ev2.emoji.name, ev2.emoji.is_custom), ("cool", True))

        with (
            patch.object(type(st_proto.bot.http), "add_reaction_to_message", new=AsyncMock()) as add_m,
            patch.object(type(st_proto.bot.http), "remove_reactions_from_message", new=AsyncMock()) as rem_m,
        ):
            await st_proto.add_reaction("c1", "m1", EmojiPayload(name="🔥", is_custom=False))
            await st_proto.remove_reaction("c1", "m1", EmojiPayload(name="🔥", is_custom=False))
            add_m.assert_awaited_once_with("c1", "m1", "🔥")
            rem_m.assert_awaited_once_with("c1", "m1", "🔥", user="bot-st")

        # Spacebar reaction event + full threads/forums support
        sb_q: queue.Queue = queue.Queue()
        sb_proto = SpacebarProtocol("tok", "sb", sb_q, command_prefix="!sw ")
        sb_proto.bot._connection.user = SimpleNamespace(id=777, name="swald", bot=True)
        await sb_proto.on_raw_reaction_add(
            SimpleNamespace(user_id=123, channel_id=10, message_id=20, emoji=SimpleNamespace(name="❤️", id=None, animated=False))
        )
        self.assertEqual(_drain(sb_q)[0].emoji.name, "❤️")

        sb_text = MagicMock(spec=discord.TextChannel)
        sb_text.id = 10
        sb_text.name = "general"
        sb_text.category = None
        sb_text.topic = None
        sb_text.position = 0
        sb_text.nsfw = False
        sb_forum = MagicMock(spec=discord.ForumChannel)
        sb_forum.id = 40
        sb_forum.name = "ideas"
        sb_forum.category = None
        sb_forum.topic = None
        sb_forum.position = 1
        sb_forum.nsfw = False
        sb_thread = SimpleNamespace(
            id=111,
            name="sb-thread",
            parent_id=10,
            parent=sb_text,
            created_at=datetime.datetime.now(datetime.UTC),
            owner_id=123,
        )
        sb_guild = SimpleNamespace(
            id=1,
            name="SBGuild",
            text_channels=[sb_text],
            forum_channels=[sb_forum],
            threads=[sb_thread],
            active_threads=AsyncMock(return_value=[sb_thread]),
        )
        with patch.object(type(sb_proto.bot), "guilds", new_callable=unittest.mock.PropertyMock, return_value=[sb_guild]):
            sb_chans = await sb_proto.list_channels()
        self.assertEqual([(c.id, c.kind, c.is_thread) for c in sb_chans], [
            ("10", "text", False),
            ("40", "forum", False),
            ("111", "text", True),
        ])

        await sb_proto.on_thread_create(sb_thread)
        sb_th_ev = _drain(sb_q)[0]
        self.assertIsInstance(sb_th_ev, ThreadCreated)
        self.assertFalse(sb_th_ev.is_forum_post)
        self.assertEqual(sb_th_ev.thread_id, "111")

        sb_text.create_thread = AsyncMock(return_value=SimpleNamespace(id=222))
        sb_proto.bot.get_channel = lambda cid: {10: sb_text, 40: sb_forum}.get(cid)
        self.assertEqual(await sb_proto.create_thread("10", "Mirror thread", None), ("222", None))

        await sb_proto.on_thread_update(
            SimpleNamespace(id=111, name="old", archived=False, locked=False),
            SimpleNamespace(id=111, name="new", archived=True, locked=False),
        )
        sb_upd = _drain(sb_q)[0]
        self.assertIsInstance(sb_upd, ThreadUpdated)
        self.assertEqual((sb_upd.thread_id, sb_upd.name, sb_upd.archived), ("111", "new", True))

        await sb_proto.on_thread_delete(SimpleNamespace(id=111))
        self.assertEqual(_drain(sb_q)[0].thread_id, "111")

        # protocol_process dispatches UpdateThread, AddReaction, RemoveReaction
        to_b: queue.Queue = queue.Queue()
        bq: asyncio.Queue = asyncio.Queue()
        done_event = asyncio.Event()
        mock_proto = MagicMock()
        mock_proto.to_bridge = to_b
        mock_proto.update_thread = AsyncMock()
        mock_proto.add_reaction = AsyncMock()

        async def _on_remove(*_args, **_kwargs):
            done_event.set()

        mock_proto.remove_reaction = AsyncMock(side_effect=_on_remove)
        task = asyncio.create_task(_listen_bridge(mock_proto, bq, "connX"))
        try:
            em = EmojiPayload(name="🔥")
            await bq.put(UpdateThread(thread_id="t1", name="new", archived=True, locked=False))
            await bq.put(AddReaction(room_id="r1", message_id="m1", emoji=em))
            await bq.put(RemoveReaction(room_id="r1", message_id="m1", emoji=em))
            await asyncio.wait_for(done_event.wait(), timeout=2.0)
            mock_proto.update_thread.assert_awaited_once_with("t1", name="new", archived=True, locked=False)
            mock_proto.add_reaction.assert_awaited_once_with("r1", "m1", em)
            mock_proto.remove_reaction.assert_awaited_once_with("r1", "m1", em)
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
