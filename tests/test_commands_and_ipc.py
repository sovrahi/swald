from __future__ import annotations

import asyncio
import logging
import queue
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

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
    MessagePayload,
    MessageReferencePayload,
    SendMessage,
    SendMessageResult,
    SendTyping,
    UserPayload,
    VoiceAudioFrame,
    VoiceJoin,
    VoiceLeave,
)
from swald.protocol_process import (
    _ConnectionFilter,
    _listen_bridge,
    _LiveKitNoiseFilter,
    _payload_to_message,
    send_command,
)
from swald.protocols.commands import CommandHandler


class _DummyCommands(CommandHandler):
    supports_voice = True

    def __init__(self, to_bridge: queue.Queue, *, admin: bool = True):
        self.connection_id = "dummy"
        self.command_prefix = "!bridge "
        self.to_bridge = to_bridge
        self._admin = admin
        self.kinds = {"100": "text", "200": "voice"}
        self.link_error: str | None = None
        self.author_vc: str | None = None

    def _channel_kind(self, room_id: str):
        return self.kinds.get(room_id, "text")

    def _channel_exists(self, room_id: str) -> bool:
        return room_id in self.kinds

    def _author_voice_channel_id(self, message):
        return self.author_vc

    async def _room_link_error(self, message, target_room_id: str | None = None):
        return self.link_error

    async def _check_admin(self, message) -> bool:
        return self._admin


def _fake_msg(content: str, channel_id: int = 100, *, dm_ok: bool = True, edit_ok: bool = True):
    sent_messages: list[SimpleNamespace] = []

    async def chan_send(text: str):
        m = SimpleNamespace(content=text, edits=[], deleted=False)

        async def edit(*, content: str):
            if not edit_ok:
                raise RuntimeError("edit blocked")
            m.edits.append(content)
            m.content = content

        async def delete():
            m.deleted = True

        m.edit = edit
        m.delete = delete
        sent_messages.append(m)
        return m

    dm_box: list[str] = []

    async def user_send(text: str):
        if not dm_ok:
            raise RuntimeError("DMs closed")
        dm_box.append(text)

    channel = SimpleNamespace(id=channel_id, send=chan_send, sent=sent_messages)
    author = SimpleNamespace(id=999, send=user_send, dms=dm_box)
    return SimpleNamespace(content=content, channel=channel, author=author)


class CommandHandlerTests(unittest.IsolatedAsyncioTestCase):
    async def test_prefix_help_ping_and_admin_guard(self) -> None:
        q: queue.Queue = queue.Queue()
        h = _DummyCommands(q, admin=False)

        self.assertFalse(await h._handle_command(_fake_msg("hello world")))
        self.assertTrue(h.is_command("!bridge"))
        self.assertTrue(h.is_command("!bridge ping"))
        self.assertFalse(h.is_command("!bridgex"))

        # Bare prefix shows help
        m_bare = _fake_msg("!bridge")
        self.assertTrue(await h._handle_command(m_bare))
        self.assertIn("Available commands", m_bare.channel.sent[0].content)

        # Explicit help works for non-admin
        m_help = _fake_msg("!bridge help")
        self.assertTrue(await h._handle_command(m_help))
        self.assertIn("!bridge vjoin", m_help.channel.sent[0].content)

        # ping and list work for non-admin
        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="Pong!")):
            m_ping = _fake_msg("!bridge ping")
            self.assertTrue(await h._handle_command(m_ping))
            self.assertEqual(m_ping.channel.sent[0].content, "Pong!")

        m_create_denied = _fake_msg("!bridge create")
        self.assertTrue(await h._handle_command(m_create_denied))
        self.assertIn("Administrator", m_create_denied.channel.sent[0].content)

    async def test_all_admin_commands_placeholders_dms_and_voice(self) -> None:
        q: queue.Queue = queue.Queue()
        h = _DummyCommands(q, admin=True)

        # add -> 8-char code triggers DM (success and fallback)
        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="AB12CD34")):
            m_dm_ok = _fake_msg("!bridge add", dm_ok=True)
            await h._handle_command(m_dm_ok)
            self.assertEqual(m_dm_ok.channel.sent[0].content, "Code sent via DM!")
            self.assertIn("AB12CD34", m_dm_ok.author.dms[0])

            m_dm_fail = _fake_msg("!bridge add", dm_ok=False)
            await h._handle_command(m_dm_fail)
            self.assertIn("can't send you a DM", m_dm_fail.channel.sent[0].content)
            self.assertIn("AB12CD34", m_dm_fail.channel.sent[0].content)

        # join usage, unknown channel, room link error, and <#id> mention resolution
        m_usage = _fake_msg("!bridge join")
        await h._handle_command(m_usage)
        self.assertIn("Usage:", m_usage.channel.sent[0].content)

        m_missing = _fake_msg("!bridge join CODE1234 <#999999>")
        await h._handle_command(m_missing)
        self.assertIn("Channel not found", m_missing.channel.sent[0].content)

        h.link_error = "Blocked room"
        m_err = _fake_msg("!bridge create <#200>")
        await h._handle_command(m_err)
        self.assertEqual(m_err.channel.sent[0].content, "Blocked room")
        h.link_error = None

        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="Joined!")) as mock_sc:
            m_join = _fake_msg("!bridge join XYZ99999 <#200>")
            await h._handle_command(m_join)
            self.assertEqual(m_join.channel.sent[0].content, "Joined!")
            self.assertEqual(mock_sc.await_args.kwargs["room_kind"], "voice")
            self.assertEqual(mock_sc.await_args.args[3], "200")

        # autolink / confirm placeholder editing and edit-failure fallback
        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="Linked 2 channel pair(s).")):
            m_confirm_edit = _fake_msg("!bridge confirm 1-2", edit_ok=True)
            await h._handle_command(m_confirm_edit)
            self.assertEqual(m_confirm_edit.channel.sent[0].edits, ["Linked 2 channel pair(s)."])

            m_confirm_fallback = _fake_msg("!bridge autolink", edit_ok=False)
            await h._handle_command(m_confirm_fallback)
            self.assertTrue(m_confirm_fallback.channel.sent[0].deleted)
            self.assertEqual(m_confirm_fallback.channel.sent[1].content, "Linked 2 channel pair(s).")

        # vjoin / vleave: unsupported vs missing target vs author VC vs explicit mention
        h.supports_voice = False
        m_unsupported = _fake_msg("!bridge vjoin")
        await h._handle_command(m_unsupported)
        self.assertIn("not supported", m_unsupported.channel.sent[0].content)
        h.supports_voice = True

        m_no_vc = _fake_msg("!bridge vjoin")
        await h._handle_command(m_no_vc)
        self.assertIn("Usage:", m_no_vc.channel.sent[0].content)

        h.author_vc = "200"
        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="Joining voice")) as mock_sc:
            m_vc = _fake_msg("!bridge vjoin")
            await h._handle_command(m_vc)
            self.assertEqual(m_vc.channel.sent[0].content, "Joining voice")
            self.assertEqual(mock_sc.await_args.args[3], "200")

        with patch("swald.protocols.commands.send_command", new=AsyncMock(return_value="Left voice")) as mock_sc:
            m_vc_leave = _fake_msg("!bridge vleave <#200>")
            await h._handle_command(m_vc_leave)
            self.assertEqual(m_vc_leave.channel.sent[0].content, "Left voice")
            self.assertEqual(mock_sc.await_args.args[1], "vleave")

    def test_perm_warning_cooldown(self) -> None:
        h = _DummyCommands(queue.Queue())
        with patch("swald.protocols.commands.time.monotonic", side_effect=[100.0, 200.0, 800.0]):
            self.assertTrue(h._should_warn_perm("123", "Connect"))
            self.assertFalse(h._should_warn_perm("123", "Connect"))
            self.assertTrue(h._should_warn_perm("123", "Connect"))


class ProtocolProcessTests(unittest.IsolatedAsyncioTestCase):
    def test_log_filters_and_payload_conversion(self) -> None:
        conn_filter = _ConnectionFilter("discord-main")
        rec = logging.LogRecord("test", logging.INFO, __file__, 1, "Connected", (), None)
        self.assertTrue(conn_filter.filter(rec))
        self.assertEqual(rec.msg, "[discord-main] Connected")
        # Already prefixed stays idempotent
        self.assertTrue(conn_filter.filter(rec))
        self.assertEqual(rec.msg, "[discord-main] Connected")

        lk_filter = _LiveKitNoiseFilter()
        noisy = logging.LogRecord("livekit", logging.WARNING, __file__, 1, "libwebrtc:67: SDP", (), None)
        data_track = logging.LogRecord(
            "livekit",
            logging.ERROR,
            __file__,
            1,
            "livekit::rtc_engine::rtc_session:742 - publisher data channel '_data_track' closed unexpectedly",
            (),
            None,
        )
        normal = logging.LogRecord("livekit", logging.INFO, __file__, 1, "Connected room", (), None)
        with patch.dict("os.environ", {}, clear=True):
            self.assertFalse(lk_filter.filter(noisy))
            self.assertFalse(lk_filter.filter(data_track))
            self.assertTrue(lk_filter.filter(normal))
        with patch.dict("os.environ", {"LIVEKIT_RTC_DEBUG": "1"}):
            self.assertTrue(lk_filter.filter(noisy))
            self.assertTrue(lk_filter.filter(data_track))

        payload = MessagePayload(
            id="m1",
            user=UserPayload(id="u1", name="Alice", avatar_url="https://img/a.png"),
            reference=MessageReferencePayload(connection_id="dc", room_id="r1", message_id="m0"),
            content="hi",
            attachments=[AttachmentPayload(id="a1", filename="f.txt", url="https://u", size=3, data=b"abc")],
            room_id="r1",
            connection_id="dc",
        )
        msg = _payload_to_message(payload)
        self.assertEqual(msg.user.name, "Alice")
        self.assertEqual(msg.reference.message_id, "m0")
        self.assertEqual(msg.attachments[0].data, b"abc")

    async def test_send_command_and_listen_bridge_dispatch_all_ipc(self) -> None:
        to_bridge: queue.Queue = queue.Queue()
        bridge_q: asyncio.Queue = asyncio.Queue()

        proto = MagicMock()
        proto.to_bridge = to_bridge
        proto.supports_voice = True
        proto.send_message = AsyncMock(side_effect=["sent-1", None])
        proto.send_typing = AsyncMock()
        proto.edit_message = AsyncMock()
        proto.delete_message = AsyncMock()
        proto.create_thread = AsyncMock(return_value=("t1", "fm1"))
        proto.list_channels = AsyncMock(return_value=[ChannelInfo(id="c1", name="general")])
        proto.join_voice = AsyncMock()
        proto.leave_voice = AsyncMock()
        proto.send_pcm = AsyncMock()

        task = asyncio.create_task(_listen_bridge(proto, bridge_q, "connA"))
        try:
            # send_command resolved by CommandResponse
            cmd_task = asyncio.create_task(
                send_command(to_bridge, "ping", "connA", "r1", timeout=2.0)
            )
            await asyncio.sleep(0.02)
            req = to_bridge.get_nowait()
            self.assertIsInstance(req, CommandRequest)
            await bridge_q.put(CommandResponse(request_id=req.request_id, result="Pong!"))
            self.assertEqual(await cmd_task, "Pong!")

            # SendMessage success and None
            msg_payload = MessagePayload(
                id="m1",
                user=UserPayload(id="u1", name="Bob"),
                reference=None,
                content="hi",
                attachments=[],
                room_id="r1",
                connection_id="connB",
            )
            await bridge_q.put(SendMessage(request_id=11, internal_id="i1", room_id="r2", message=msg_payload, reply_to="r0"))
            await bridge_q.put(SendMessage(request_id=12, internal_id="i2", room_id="r2", message=msg_payload))
            await bridge_q.put(SendTyping(room_id="r2"))
            await bridge_q.put(EditMessage(room_id="r2", message_id="sent-1", content="edited"))
            await bridge_q.put(DeleteMessage(room_id="r2", message_id="sent-1"))
            await bridge_q.put(CreateThread(request_id=13, internal_id="t0", room_id="r2", name="Thread", message=msg_payload))
            await bridge_q.put(ListChannels(request_id=14))
            await bridge_q.put(VoiceJoin(room_id="vc1"))
            await bridge_q.put(VoiceAudioFrame(room_id="vc1", pcm=b"\x01\x02"))
            await bridge_q.put(VoiceLeave(room_id="vc1"))

            # Also verify loop survives handler exceptions
            proto.send_typing.side_effect = RuntimeError("transient")
            await bridge_q.put(SendTyping(room_id="r2"))

            await asyncio.sleep(0.05)

            results = []
            while not to_bridge.empty():
                results.append(to_bridge.get_nowait())

            send_results = [r for r in results if isinstance(r, SendMessageResult)]
            self.assertEqual([(r.request_id, r.message_id) for r in send_results], [(11, "sent-1"), (12, None)])
            thread_res = next(r for r in results if isinstance(r, CreateThreadResult))
            self.assertEqual((thread_res.thread_id, thread_res.first_message_id), ("t1", "fm1"))
            list_res = next(r for r in results if isinstance(r, ChannelsList))
            self.assertEqual(list_res.channels[0].id, "c1")

            proto.edit_message.assert_awaited_once_with("r2", "sent-1", "edited")
            proto.delete_message.assert_awaited_once_with("r2", "sent-1")
            proto.join_voice.assert_awaited_once_with("vc1")
            proto.send_pcm.assert_awaited_once_with("vc1", b"\x01\x02")
            proto.leave_voice.assert_awaited_once_with("vc1")

            # Timeout on send_command returns ""
            timeout_res = await send_command(to_bridge, "ping", "connA", "r1", timeout=0.01)
            self.assertEqual(timeout_res, "")
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
