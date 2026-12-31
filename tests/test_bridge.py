from __future__ import annotations

import asyncio
import queue
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from swald.bridge import Bridge
from swald.database import Database
from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    ChannelsList,
    CommandRequest,
    CommandResponse,
    CreateThread,
    CreateThreadResult,
    DeleteMessage,
    EditMessage,
    ListChannels,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    SendMessage,
    SendMessageResult,
    SendTyping,
    ThreadCreated,
    ThreadDeleted,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)


def _drain(q: queue.Queue) -> list:
    items = []
    while True:
        try:
            items.append(q.get_nowait())
        except queue.Empty:
            return items


class _AutoResponderQueue(queue.Queue):
    """Queue wrapper that schedules automatic bridge responses for RPC items."""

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


class BridgeFeaturesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.db = Database.from_config(":memory:")
        await self.db.connect()
        self.bridge = Bridge(self.db, prefix="!sw ")
        self.to_queues: dict[str, queue.Queue] = {}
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
                if send_id_prefix == "":
                    msg_id = None
                else:
                    counter += 1
                    msg_id = f"{send_id_prefix}-{counter}"
                return (
                    self.bridge,
                    SendMessageResult(
                        request_id=item.request_id,
                        connection_id=conn_id,
                        internal_id=item.internal_id,
                        message_id=msg_id,
                    ),
                )
            if isinstance(item, CreateThread):
                return (
                    self.bridge,
                    CreateThreadResult(
                        request_id=item.request_id,
                        connection_id=conn_id,
                        internal_id=item.internal_id,
                        thread_id=create_thread_result[0],
                        first_message_id=create_thread_result[1],
                    ),
                )
            return None

        to_q: queue.Queue = queue.Queue()
        from_q = _AutoResponderQueue(loop, respond)
        self.to_queues[conn_id] = to_q
        self.from_queues[conn_id] = from_q
        self.bridge.register_protocol_queue(conn_id, to_q, from_q, protocol_type=proto_type)
        return from_q

    async def _run_cmd(
        self,
        conn_id: str,
        room_id: str,
        cmd: str,
        args: list[str] | None = None,
        room_kind: str = "text",
    ) -> str:
        req_id = int(time.monotonic_ns() % 1_000_000)
        await self.bridge.handle_event(
            CommandRequest(
                request_id=req_id,
                command=cmd,
                connection_id=conn_id,
                room_id=room_id,
                args=args or [],
                room_kind=room_kind,  # type: ignore[arg-type]
            )
        )
        responses = [
            x for x in _drain(self.from_queues[conn_id]) if isinstance(x, CommandResponse)
        ]
        return responses[-1].result if responses else ""

    async def test_commands_ping_create_add_join_list_leave(self) -> None:
        self._add_conn(
            "dc",
            "discord",
            [
                ChannelInfo(id="r1", name="general", guild="GuildA"),
                ChannelInfo(id="r1b", name="general", guild="GuildB"),
            ],
        )
        self._add_conn("st", "stoat", [ChannelInfo(id="r2", name="chat", guild="StoatS")])
        self._add_conn("sb", "spacebar", [ChannelInfo(id="v_sb", name="voice", kind="voice")])

        pong = await self._run_cmd("dc", "r1", "ping")
        self.assertIn("Pong!", pong)
        self.assertIn("DB: OK", pong)

        with patch.object(self.db.backend, "fetchone", side_effect=RuntimeError("db down")):
            pong_err = await self._run_cmd("dc", "r1", "ping")
        self.assertIn("DB: Error: db down", pong_err)

        # Not in bridge checks
        self.assertIn("not in any bridge", await self._run_cmd("dc", "r1", "list"))
        self.assertIn("Use `!sw create`", await self._run_cmd("dc", "r1", "add"))
        self.assertIn("not in any bridge", await self._run_cmd("dc", "r1", "leave"))

        # Create + duplicate create
        res_create = await self._run_cmd("dc", "r1", "create")
        self.assertIn("Bridge `", res_create)
        self.assertIn("already in bridge", await self._run_cmd("dc", "r1", "create"))

        # Add code + expired code + invalid code + join errors & success
        code = await self._run_cmd("dc", "r1", "add")
        self.assertRegex(code, r"^[A-Z0-9]{8}$")

        self.assertIn("Usage:", await self._run_cmd("st", "r2", "join"))
        self.assertIn("Invalid or expired", await self._run_cmd("st", "r2", "join", ["NOPE9999"]))

        # Expired code handling
        await self.db.add_temporary_code("EXP12345", (await self.db.get_matching_bridges("dc", "r1"))[0], "dc", "r1", time.time() - 10)
        self.assertIn("Code expired", await self._run_cmd("st", "r2", "join", ["EXP12345"]))

        # Already bridged channel cannot join again
        self.assertIn("already in bridge", await self._run_cmd("dc", "r1", "join", [code]))

        # Spacebar voice rejected on join & create
        self.assertIn("Spacebar", await self._run_cmd("sb", "v_sb", "create", room_kind="voice"))
        self.assertIn("Spacebar", await self._run_cmd("sb", "v_sb", "join", [code], room_kind="voice"))

        # Join success
        res_join = await self._run_cmd("st", "r2", "join", [code])
        self.assertIn("Joined bridge", res_join)

        # Add second channel on dc and check list formatting with duplicate name suffix
        code2 = await self._run_cmd("dc", "r1", "add")
        self.assertIn("Joined bridge", await self._run_cmd("dc", "r1b", "join", [code2]))
        listed = await self._run_cmd("dc", "r1", "list")
        self.assertIn("dc: `#general` (`…r1`)", listed)
        self.assertIn("dc: `#general` (`…r1b`)", listed)
        self.assertIn("st: `#chat`", listed)

        # Leave keeps bridge while members remain, deletes on final leave
        self.assertIn("Left bridge", await self._run_cmd("dc", "r1", "leave"))
        self.assertEqual(len(await self.db.get_bridge_rooms((await self.db.get_matching_bridges("st", "r2"))[0])), 2)
        await self._run_cmd("dc", "r1b", "leave")
        await self._run_cmd("st", "r2", "leave")
        self.assertEqual(await self.db.get_matching_bridges("st", "r2"), [])

    async def test_autolink_confirm_selections_and_cancel(self) -> None:
        self._add_conn(
            "dc",
            "discord",
            [
                ChannelInfo(id="dc-gen", name="general", category="Main", guild="G1"),
                ChannelInfo(id="dc-art", name="art", category="Media", guild="G1"),
                ChannelInfo(id="dc-vc", name="Lounge", kind="voice", guild="G1"),
            ],
        )
        self._add_conn(
            "fx",
            "fluxer",
            [
                ChannelInfo(id="fx-gen", name="general", category="Main", guild="F1"),
                ChannelInfo(id="fx-art", name="ART", category="media", guild="F1"),
                ChannelInfo(id="fx-vc", name="lounge", kind="voice", guild="F1"),
            ],
        )

        # Not in bridge yet
        self.assertIn("Create or join one first", await self._run_cmd("dc", "dc-gen", "autolink"))
        self.assertIn("not in any bridge", await self._run_cmd("dc", "dc-gen", "confirm"))
        self.assertIn("not in any bridge", await self._run_cmd("dc", "dc-gen", "cancel"))

        # Link seed rooms first
        await self.db.create_bridge("seed", "dc", "dc-gen")
        await self.db.add_room_to_bridge("seed", "fx", "fx-gen")

        self.assertIn("Nothing" if False else "No pending autolink", await self._run_cmd("dc", "dc-gen", "cancel"))
        self.assertIn("No pending autolink", await self._run_cmd("dc", "dc-gen", "confirm"))

        preview = await self._run_cmd("dc", "dc-gen", "autolink")
        self.assertIn("2 bridge(s) to link", preview)
        self.assertIn("VC `#Lounge`", preview)

        # Cancel works
        self.assertEqual(await self._run_cmd("dc", "dc-gen", "cancel"), "Autolink cancelled.")
        self.assertEqual(await self._run_cmd("dc", "dc-gen", "cancel"), "No pending autolink to cancel.")

        # Re-run autolink and test invalid then selective reversed range (2-2) confirmation
        await self._run_cmd("dc", "dc-gen", "autolink")
        bad_sel = await self._run_cmd("dc", "dc-gen", "confirm", ["99"])
        self.assertIn("Invalid selection", bad_sel)
        bad_tok = await self._run_cmd("dc", "dc-gen", "confirm", ["abc"])
        self.assertIn("Invalid selection token", bad_tok)

        res_ok = await self._run_cmd("dc", "dc-gen", "confirm", ["2-1"])
        self.assertIn("Linked 2 channel pair(s).", res_ok)
        self.assertTrue(await self.db.get_matching_bridges("dc", "dc-art"))
        self.assertTrue(await self.db.get_matching_bridges("fx", "fx-vc"))

        # Now everything already linked
        self.assertEqual(await self._run_cmd("dc", "dc-gen", "autolink"), "No new channels to link found.")

    async def test_message_relay_reply_dedupe_download_edit_delete_typing_and_fuzzy(self) -> None:
        self._add_conn("dc", "discord", send_id_prefix="dc-out")
        self._add_conn("st", "stoat", send_id_prefix="st-out")
        self._add_conn("fx", "fluxer", send_id_prefix="")  # Returns None -> triggers fuzzy match

        await self.db.create_bridge("b1", "dc", "r-dc")
        await self.db.add_room_to_bridge("b1", "st", "r-st")
        await self.db.add_room_to_bridge("b1", "fx", "r-fx")

        # Empty message ignored
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="m-empty",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=None,
                    content="",
                    attachments=[],
                    room_id="r-dc",
                    connection_id="dc",
                ),
            )
        )
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # Attachment download + relay + fuzzy match creation for fx
        fake_resp = SimpleNamespace(read=self._async_val(b"file-bytes"))
        fake_session = _AsyncCM(
            SimpleNamespace(get=lambda _url: _AsyncCM(fake_resp))
        )
        with patch("aiohttp.ClientSession", return_value=fake_session):
            self.bridge._FUZZY_TTL = 0.2
            await self.bridge.handle_event(
                MessageReceived(
                    connection_id="dc",
                    message=MessagePayload(
                        id="m1",
                        user=UserPayload(id="u1", name="Alice"),
                        reference=None,
                        content="hello there",
                        attachments=[AttachmentPayload(id="a1", filename="pic.png", url="https://cdn/pic.png", size=10)],
                        room_id="r-dc",
                        connection_id="dc",
                    ),
                )
            )

        st_sent = [m for m in _drain(self.from_queues["st"]) if isinstance(m, SendMessage)]
        self.assertEqual(len(st_sent), 1)
        self.assertEqual(st_sent[0].message.attachments[0].data, b"file-bytes")

        # Mark fx fuzzy match resolved via WebhookMessageReceived before error timer fires
        await self.bridge.handle_event(
            WebhookMessageReceived(
                connection_id="fx",
                message=MessagePayload(
                    id="fx-msg-1",
                    user=UserPayload(id="wh", name="Alice"),
                    reference=None,
                    content="hello there",
                    attachments=[],
                    room_id="r-fx",
                    connection_id="fx",
                ),
            )
        )
        self.assertEqual(self.bridge._fuzzy_matches, [])
        self.assertEqual(self.bridge._pending_errors, {})

        # Loop prevention: replaying dc:m1 on b1 does nothing
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="m1",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=None,
                    content="hello there",
                    attachments=[],
                    room_id="r-dc",
                    connection_id="dc",
                ),
            )
        )
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # Reply from st referencing st-out-1 resolves reply_to -> m1 on dc
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="st",
                message=MessagePayload(
                    id="st-reply-1",
                    user=UserPayload(id="u2", name="Bob"),
                    reference=MessageReferencePayload(connection_id="st", room_id="r-st", message_id="st-out-1"),
                    content="replying back",
                    attachments=[],
                    room_id="r-st",
                    connection_id="st",
                ),
            )
        )
        dc_sent = [m for m in _drain(self.from_queues["dc"]) if isinstance(m, SendMessage)]
        self.assertEqual(dc_sent[0].reply_to, "m1")

        # Typing
        await self.bridge.handle_event(TypingReceived(connection_id="dc", room_id="r-dc"))
        self.assertTrue(any(isinstance(m, SendTyping) and m.room_id == "r-st" for m in _drain(self.from_queues["st"])))

        # Edit propagation
        await self.bridge.handle_event(MessageEdited(connection_id="dc", message_id="m1", content="edited!"))
        st_edits = [m for m in _drain(self.from_queues["st"]) if isinstance(m, EditMessage)]
        self.assertEqual(len(st_edits), 1)
        self.assertEqual((st_edits[0].message_id, st_edits[0].content), ("st-out-1", "edited!"))

        # Delete propagation & echo guard
        await self.bridge.handle_event(MessageDeleted(connection_id="dc", message_id="m1"))
        st_dels = [m for m in _drain(self.from_queues["st"]) if isinstance(m, DeleteMessage)]
        self.assertEqual(len(st_dels), 1)
        self.assertEqual(st_dels[0].message_id, "st-out-1")
        # Duplicate delete for same key ignored
        await self.bridge.handle_event(MessageDeleted(connection_id="dc", message_id="m1"))
        self.assertEqual(_drain(self.from_queues["st"]), [])

        # If fuzzy match does NOT arrive, delayed error notice is sent back to source
        _drain(self.from_queues["dc"])
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="m-fail",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=None,
                    content="will fail on fx",
                    attachments=[],
                    room_id="r-dc",
                    connection_id="dc",
                ),
            )
        )
        await asyncio.sleep(0.28)
        dc_notices = [m for m in _drain(self.from_queues["dc"]) if isinstance(m, SendMessage)]
        self.assertTrue(any("wasn't delivered on fx" in m.message.content for m in dc_notices))

    async def test_threads_forum_post_creation_message_routing_and_deletion(self) -> None:
        self._add_conn("dc", "discord", create_thread_result=("th-dc", "fm-dc"))
        self._add_conn("fx", "fluxer", create_thread_result=("th-fx", "fm-fx"), send_id_prefix="fx-tmsg")

        await self.db.create_bridge("b1", "dc", "forum-dc")
        await self.db.add_room_to_bridge("b1", "fx", "forum-fx")

        # Non-newly-created ignored
        await self.bridge.handle_event(
            ThreadCreated(connection_id="dc", thread_id="old", name="Old", parent_room_id="forum-dc", newly_created=False)
        )
        self.assertIsNone(await self.db.get_thread_bridge("dc", "old"))

        # Newly created forum post propagates and records first_message link on a child thread bridge
        first_msg = MessagePayload(
            id="op-1",
            user=UserPayload(id="u1", name="Alice"),
            reference=None,
            content="Opening post",
            attachments=[],
            room_id="th-dc-src",
            connection_id="dc",
        )
        await self.bridge.handle_event(
            ThreadCreated(
                connection_id="dc",
                thread_id="th-dc-src",
                name="Bug report",
                parent_room_id="forum-dc",
                newly_created=True,
                first_message=first_msg,
            )
        )
        th_bridge_id = await self.db.get_thread_bridge("dc", "th-dc-src")
        self.assertIsNotNone(th_bridge_id)
        th_rooms = await self.db.get_bridge_rooms(th_bridge_id)
        self.assertEqual(set(th_rooms), {("dc", "th-dc-src"), ("fx", "th-fx")})
        self.assertTrue(await self.db.has_been_traversed("dc", "op-1", th_bridge_id))

        # Own thread echo is ignored
        await self.bridge.handle_event(
            ThreadCreated(
                connection_id="fx",
                thread_id="th-fx",
                name="Bug report",
                parent_room_id="forum-fx",
                newly_created=True,
            )
        )
        # Re-drain to check no CreateThread was emitted back
        self.assertFalse(any(isinstance(x, CreateThread) for x in _drain(self.from_queues["dc"])))

        # Message inside linked thread routes to linked_thread_id (not parent forum)
        await self.bridge.handle_event(
            MessageReceived(
                connection_id="dc",
                message=MessagePayload(
                    id="tm-1",
                    user=UserPayload(id="u1", name="Alice"),
                    reference=MessageReferencePayload(connection_id="dc", room_id="th-dc-src", message_id="op-1"),
                    content="Follow up",
                    attachments=[],
                    room_id="th-dc-src",
                    connection_id="dc",
                ),
            )
        )
        fx_msgs = [x for x in _drain(self.from_queues["fx"]) if isinstance(x, SendMessage)]
        self.assertEqual(len(fx_msgs), 1)
        self.assertEqual(fx_msgs[0].room_id, "th-fx")
        self.assertEqual(fx_msgs[0].reply_to, "fm-fx")

        # Deleting thread cleans up the 2-member child thread bridge
        await self.bridge.handle_event(ThreadDeleted(connection_id="dc", thread_id="th-dc-src"))
        self.assertIsNone(await self.db.get_thread_bridge("dc", "th-dc-src"))
        self.assertIsNone(await self.db.get_thread_bridge("fx", "th-fx"))

    @staticmethod
    def _async_val(val):
        async def _coro():
            return val
        return _coro


class _AsyncCM:
    def __init__(self, obj):
        self.obj = obj

    async def __aenter__(self):
        return self.obj

    async def __aexit__(self, *_args):
        return None
