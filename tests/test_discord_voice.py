from __future__ import annotations

import asyncio
import math
import os
import queue
import struct
import tempfile
import unittest
from array import array
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import davey
import discord
import nacl.secret
from discord.opus import OPUS_SILENCE
from discord.utils import MISSING
from discord.voice.client import VoiceClient
from discord.voice.enums import OpCodes
from discord.voice.gateway import VoiceWebSocket
from discord.voice.state import VoiceConnectionState

from swald.bridge import Bridge
from swald.database import Database
from swald.ipc import CommandRequest, CommandResponse, VoiceAudioFrame, VoiceJoin
from swald.patches import discord as discord_patch
from swald.protocols.discord import DiscordProtocol
from swald.protocols.discord_voice import (
    STEREO_FRAME_BYTES,
    STEREO_SILENCE_FRAME,
    DiscordAudioReceiver,
    DiscordVoiceConnection,
    PCMQueueAudioSource,
    decrypt_rtp_payload,
    ensure_opus_loaded,
    make_transport_box,
)
from swald.voice import (
    VOICE_FRAME_BYTES,
    VOICE_FRAME_SAMPLES,
    VOICE_SAMPLE_RATE,
    VoiceRoomMixer,
    mono_to_stereo,
)


def _sine_mono_frame(freq_hz: float = 440.0, amplitude: int = 8000) -> bytes:
    return array(
        "h",
        (
            int(amplitude * math.sin(2.0 * math.pi * freq_hz * i / VOICE_SAMPLE_RATE))
            for i in range(VOICE_FRAME_SAMPLES)
        ),
    ).tobytes()


def _build_aead_rtp(
    key: bytes,
    ssrc: int,
    payload: bytes,
    *,
    seq: int = 1,
    ts: int = 960,
    nonce_int: int = 1,
    ext_words: int = 0,
    csrcs: tuple[int, ...] = (),
) -> bytes:
    """Construct a real Discord aead_xchacha20_poly1305_rtpsize UDP packet."""
    extended = ext_words > 0
    first = (2 << 6) | ((1 << 4) if extended else 0) | (len(csrcs) & 0x0F)
    header = bytearray(struct.pack(">BBHII", first, 120, seq, ts, ssrc))
    for csrc in csrcs:
        header.extend(struct.pack(">I", csrc))

    plaintext = payload
    if extended:
        header.extend(struct.pack(">2sH", b"\xbe\xde", ext_words))
        plaintext = (b"\x10\xaa" + b"\x00" * (ext_words * 4 - 2)) + payload

    nonce_tail = struct.pack(">I", nonce_int)
    nonce = nonce_tail + b"\x00" * 20
    box = nacl.secret.Aead(key)
    ciphertext = box.encrypt(plaintext, bytes(header), nonce).ciphertext
    return bytes(header) + ciphertext + nonce_tail


def _drain(q: queue.Queue) -> list:
    out = []
    while True:
        try:
            out.append(q.get_nowait())
        except queue.Empty:
            return out


class DiscordPatchesTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        discord_patch.apply()

    def test_remove_ssrc_safe_without_reader(self) -> None:
        vc = VoiceClient.__new__(VoiceClient)
        vc._id_to_ssrc = {42: 999}
        vc._ssrc_to_id = {999: 42}
        vc._reader = MISSING

        vc._remove_ssrc(user_id=42)
        self.assertEqual(vc._id_to_ssrc, {})
        self.assertEqual(vc._ssrc_to_id, {})

    async def test_dave_v02_transitions_invoked(self) -> None:
        calls: list[tuple] = []

        class FakeDaveSession:
            def process_commit(self, data: bytes) -> bool:
                calls.append(("process_commit", data))
                return True

            def process_welcome(self, data: bytes) -> None:
                calls.append(("process_welcome", data))

            def prepare_transition(self, tid: int, proto: int) -> None:
                calls.append(("prepare_transition", tid, proto))

            def execute_transition(self, tid: int) -> bool:
                calls.append(("execute_transition", tid))
                return True

            def set_passthrough_mode(self, enabled: bool, expiry: int = 10) -> None:
                calls.append(("passthrough", enabled, expiry))

        state = VoiceConnectionState.__new__(VoiceConnectionState)
        state.dave_session = FakeDaveSession()  # type: ignore[assignment]
        state.dave_protocol_version = 1
        state.dave_pending_transition = None
        state.downgraded_dave = False
        state.client = SimpleNamespace(channel=SimpleNamespace(id=123))  # type: ignore[assignment]

        sent_ready: list[int] = []

        ws = VoiceWebSocket.__new__(VoiceWebSocket)
        ws.state = state
        ws.seq_ack = 0

        async def _send_ready(tid: int) -> None:
            sent_ready.append(tid)

        ws.send_dave_transition_ready = _send_ready  # type: ignore[assignment]

        async def _noop_hook(_ws, _msg) -> None:
            return None

        ws._hook = _noop_hook  # type: ignore[assignment]

        # 1. MLS Welcome with transition_id=0 executes immediately
        welcome_pkt = struct.pack(">HBH", 1, int(OpCodes.mls_welcome), 0) + b"wdata"
        await ws.received_binary_message(welcome_pkt)
        self.assertIn(("process_welcome", b"wdata"), calls)
        self.assertIn(("prepare_transition", 0, 1), calls)
        self.assertIn(("execute_transition", 0), calls)

        # 2. MLS Commit with transition_id=7 prepares + sends ready, then execute_transition fires
        calls.clear()
        commit_pkt = (
            struct.pack(">HBH", 2, int(OpCodes.mls_commit_transition), 7) + b"cdata"
        )
        await ws.received_binary_message(commit_pkt)
        self.assertEqual(sent_ready, [7])
        self.assertEqual(
            calls,
            [("process_commit", b"cdata"), ("prepare_transition", 7, 1)],
        )

        await ws.received_message(
            {"op": int(OpCodes.dave_execute_transition), "d": {"transition_id": 7}}
        )
        self.assertIn(("execute_transition", 7), calls)


class DiscordVoicePipelineTests(unittest.TestCase):
    def test_aead_rtpsize_with_and_without_extensions_and_csrc(self) -> None:
        key = b"\x11" * 32
        box = make_transport_box("aead_xchacha20_poly1305_rtpsize", key)

        for ext_words in (0, 1, 2, 3):
            for csrcs in ((), (1001, 1002)):
                pkt = _build_aead_rtp(
                    key,
                    ssrc=777,
                    payload=b"hello-opus",
                    ext_words=ext_words,
                    csrcs=csrcs,
                )
                parsed = decrypt_rtp_payload(
                    pkt, "aead_xchacha20_poly1305_rtpsize", box
                )
                self.assertEqual(parsed, (777, b"hello-opus"))

        # RTCP and IP discovery packets return None
        self.assertIsNone(
            decrypt_rtp_payload(bytes([0x80, 200]) + b"\x00" * 20, "aead_xchacha20_poly1305_rtpsize", box)
        )
        self.assertIsNone(
            decrypt_rtp_payload(bytes([0x00, 0x02]) + b"\x00" * 72, "aead_xchacha20_poly1305_rtpsize", box)
        )

    def test_receiver_decrypts_aead_dave_and_opus_and_blocks_loopback(self) -> None:
        ensure_opus_loaded()
        encoder = discord.opus.Encoder()
        key = b"\x22" * 32
        tone_mono = _sine_mono_frame(440.0)
        opus_frame = encoder.encode(mono_to_stereo(tone_mono), 960)

        # Simulated DAVE XOR transform so we verify DAVE decryption runs BEFORE Opus decode
        def fake_dave_xor(data: bytes) -> bytes:
            return bytes(b ^ 0x5A for b in data)

        class FakeDave:
            ready = True

            def decrypt(self, uid: int, media_type: davey.MediaType, data: bytes) -> bytes:
                assert uid == 555
                assert media_type == davey.MediaType.audio
                return fake_dave_xor(data)

            def can_passthrough(self, _uid: int) -> bool:
                return False

        listeners: list = []
        state = SimpleNamespace(
            mode="aead_xchacha20_poly1305_rtpsize",
            secret_key=list(key),
            ssrc=999,
            ssrc_user_map={123: 555, 999: 888},
            dave_session=FakeDave(),
            dave_protocol_version=1,
            add_socket_listener=lambda cb: listeners.append(cb),
            remove_socket_listener=lambda cb: listeners.remove(cb),
        )
        vc = SimpleNamespace(_connection=state)
        emitted: list[tuple[str, bytes, str]] = []
        rx = DiscordAudioReceiver(
            vc,  # type: ignore[arg-type]
            "vc_1",
            lambda r, p, s: emitted.append((r, p, s)),
            bot_user_id=888,
        )
        rx.start()

        # 1. Human packet with RTP extension (1 word = 4 bytes) + DAVE encryption
        pkt_human = _build_aead_rtp(
            key, ssrc=123, payload=fake_dave_xor(opus_frame), ext_words=1
        )
        listeners[0](pkt_human)
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0][0], "vc_1")
        self.assertEqual(len(emitted[0][1]), VOICE_FRAME_BYTES)
        self.assertEqual(emitted[0][2], "555")
        self.assertEqual(rx.dave_decrypted, 1)
        self.assertEqual(rx.opus_errors, 0)

        # 2. Loopback packet (own SSRC) is ignored
        pkt_self = _build_aead_rtp(key, ssrc=999, payload=opus_frame)
        listeners[0](pkt_self)
        self.assertEqual(len(emitted), 1)

        # 3. OPUS_SILENCE packet is skipped without calling DAVE
        pkt_silence = _build_aead_rtp(key, ssrc=123, payload=OPUS_SILENCE)
        listeners[0](pkt_silence)
        self.assertEqual(len(emitted), 1)
        self.assertEqual(rx.dave_decrypted, 1)

        rx.stop()

    def test_pcm_queue_audio_source_upmix_and_idle_pause(self) -> None:
        pauses = 0

        def on_idle() -> None:
            nonlocal pauses
            pauses += 1

        src = PCMQueueAudioSource(idle_pause_ticks=3, on_idle=on_idle)
        mono = array("h", [123] * VOICE_FRAME_SAMPLES).tobytes()
        src.push_mono(mono)
        first = src.read()
        self.assertEqual(len(first), STEREO_FRAME_BYTES)
        self.assertEqual(first, mono_to_stereo(mono))

        # 3 empty reads trigger on_idle once
        for _ in range(3):
            self.assertEqual(src.read(), STEREO_SILENCE_FRAME)
        self.assertEqual(pauses, 1)

        src.close()
        self.assertEqual(src.read(), b"")

    def test_multi_speaker_same_platform_mixes_cleanly_in_n_minus_1(self) -> None:
        mixer = VoiceRoomMixer(target_frames=2, max_frames=6)
        f_alice = array("h", [200] * VOICE_FRAME_SAMPLES).tobytes()
        f_bob = array("h", [300] * VOICE_FRAME_SAMPLES).tobytes()
        for _ in range(2):
            mixer.push("dc1", f_alice, now=0.0, speaker_id="alice")
            mixer.push("dc1", f_bob, now=0.0, speaker_id="bob")

        out = mixer.tick(["dc1", "dc2"], now=0.0)
        self.assertNotIn("dc1", out)
        expected = array("h", [500] * VOICE_FRAME_SAMPLES).tobytes()
        self.assertEqual(out["dc2"], expected)


class DiscordToDiscordBridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        db_path = str(Path(self._tmpdir.name) / "dc2dc.db")
        self.db = Database.from_config(path=db_path)
        await self.db.connect()
        self.bridge = Bridge(self.db)
        self.q1_to: queue.Queue = queue.Queue()
        self.q1_from: queue.Queue = queue.Queue()
        self.q2_to: queue.Queue = queue.Queue()
        self.q2_from: queue.Queue = queue.Queue()
        self.bridge.register_protocol_queue("dc1", self.q1_to, self.q1_from, protocol_type="discord")
        self.bridge.register_protocol_queue("dc2", self.q2_to, self.q2_from, protocol_type="discord")

    async def asyncTearDown(self) -> None:
        await self.bridge.close()
        await self.db.close()
        self._tmpdir.cleanup()

    async def test_same_connection_voice_bridge_join_lazy_and_n_minus_1(self) -> None:
        # Link vc1 and vc2 on the SAME connection dc1
        await self.bridge.handle_event(
            CommandRequest(1, "create", "dc1", "vc1", [], room_kind="voice")
        )
        _drain(self.q1_from)
        await self.bridge.handle_event(
            CommandRequest(2, "add", "dc1", "vc1", [], room_kind="voice")
        )
        code = [
            i for i in _drain(self.q1_from) if isinstance(i, CommandResponse)
        ][-1].result

        await self.bridge.handle_event(
            CommandRequest(3, "join", "dc1", "vc2", [code], room_kind="voice")
        )
        res = [
            i for i in _drain(self.q1_from) if isinstance(i, CommandResponse)
        ][-1].result
        self.assertIn("Joined bridge", res)

        bridges = await self.db.get_matching_bridges("dc1", "vc1")
        self.assertEqual(len(bridges), 1)
        rooms = await self.db.get_bridge_rooms(bridges[0])
        self.assertEqual(set(rooms), {("dc1", "vc1"), ("dc1", "vc2")})

        # Human joins vc1 -> dc1 receives VoiceJoin for BOTH vc1 and vc2
        p1 = DiscordProtocol("tok1", "dc1", self.q1_to)
        p1.bot = SimpleNamespace(user=SimpleNamespace(id=9001))
        vc1 = discord.VoiceChannel.__new__(discord.VoiceChannel)
        vc1.id = 111
        vc1.guild = SimpleNamespace(
            id=10,
            _voice_states={7001: SimpleNamespace(channel=vc1)},
            get_member=lambda uid: SimpleNamespace(id=uid, bot=False),
            get_channel=lambda cid: vc1 if cid == 1001 else None,
        )
        p1.emit_voice_state("vc1", human_count=1)
        for ev in _drain(self.q1_to):
            await self.bridge.handle_event(ev)

        joins = {
            i.room_id for i in _drain(self.q1_from) if isinstance(i, VoiceJoin)
        }
        self.assertEqual(joins, {"vc1", "vc2"})

        # Audio from vc1 routes ONLY to vc2, audio from vc2 routes ONLY to vc1
        f1 = array("h", [150] * VOICE_FRAME_SAMPLES).tobytes()
        f2 = array("h", [350] * VOICE_FRAME_SAMPLES).tobytes()
        for _ in range(4):
            p1.on_pcm("vc1", f1, speaker_id="u1")
            p1.on_pcm("vc2", f2, speaker_id="u2")
        for ev in _drain(self.q1_to):
            await self.bridge.handle_event(ev)

        await asyncio.sleep(0.06)
        frames = [
            i for i in _drain(self.q1_from) if isinstance(i, VoiceAudioFrame)
        ]
        by_room: dict[str, list[bytes]] = {}
        for f in frames:
            by_room.setdefault(f.room_id, []).append(f.pcm)
        self.assertIn("vc1", by_room)
        self.assertIn("vc2", by_room)
        self.assertEqual(by_room["vc1"][0], f2)
        self.assertEqual(by_room["vc2"][0], f1)

    async def test_sqlite_migrates_legacy_bridge_rooms_pk(self) -> None:
        import aiosqlite

        legacy_path = str(Path(self._tmpdir.name) / "legacy.db")
        async with aiosqlite.connect(legacy_path) as raw:
            await raw.executescript(
                """
                CREATE TABLE bridges (id TEXT PRIMARY KEY);
                CREATE TABLE bridge_rooms (
                    bridge_id TEXT NOT NULL,
                    connection_id TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    PRIMARY KEY (bridge_id, connection_id),
                    FOREIGN KEY (bridge_id) REFERENCES bridges(id) ON DELETE CASCADE
                );
                INSERT INTO bridges (id) VALUES ('b1');
                INSERT INTO bridge_rooms (bridge_id, connection_id, room_id)
                VALUES ('b1', 'dc1', 'r1');
                """
            )
            await raw.commit()

        migrated = Database.from_config(path=legacy_path)
        await migrated.connect()
        try:
            await migrated.add_room_to_bridge("b1", "dc1", "r2")
            rooms = await migrated.get_bridge_rooms("b1")
            self.assertEqual(set(rooms), {("dc1", "r1"), ("dc1", "r2")})
        finally:
            await migrated.close()

    async def test_auto_leave_after_idle_when_both_sides_empty(self) -> None:
        from swald.ipc import VoiceLeave, VoiceStateUpdate
        from swald.voice import DEFAULT_VOICE_IDLE_SECONDS

        self.assertEqual(DEFAULT_VOICE_IDLE_SECONDS, 60.0)
        self.bridge._voice_idle_seconds = 0.05
        await self.db.create_bridge("idle_b", "dc1", "vc1")
        await self.db.add_room_to_bridge("idle_b", "dc1", "vc2")

        self.bridge._room_guilds[("dc1", "vc1")] = "G1"
        self.bridge._room_guilds[("dc1", "vc2")] = "G2"

        # Manual vjoin with 0 humans on both sides -> schedules auto-leave immediately
        await self.bridge.handle_event(
            CommandRequest(10, "vjoin", "dc1", "vc1", [], room_kind="voice")
        )
        _drain(self.q1_from)
        self.assertIn("idle_b", self.bridge._voice_sessions)
        self.assertIsNotNone(self.bridge._voice_sessions["idle_b"].idle_handle)

        # Human joins vc2 before timeout -> timer cancelled, stays connected
        await self.bridge.handle_event(
            VoiceStateUpdate(connection_id="dc1", room_id="vc2", human_count=1)
        )
        self.assertIsNone(self.bridge._voice_sessions["idle_b"].idle_handle)
        await asyncio.sleep(0.08)
        self.assertIn("idle_b", self.bridge._voice_sessions)

        # Last human leaves vc2 -> both sides empty -> leaves both vc1 and vc2 after timeout
        await self.bridge.handle_event(
            VoiceStateUpdate(connection_id="dc1", room_id="vc2", human_count=0)
        )
        await asyncio.sleep(0.08)
        self.assertNotIn("idle_b", self.bridge._voice_sessions)
        leaves = {
            i.room_id for i in _drain(self.q1_from) if isinstance(i, VoiceLeave)
        }
        self.assertEqual(leaves, {"vc1", "vc2"})

    async def test_discord_to_discord_voice_state_lazy_join_and_audio(self) -> None:
        await self.db.create_bridge("dc_v", "dc1", "1001")
        await self.db.add_room_to_bridge("dc_v", "dc2", "2002")

        p1 = DiscordProtocol("tok1", "dc1", self.q1_to)
        p1.bot = SimpleNamespace(user=SimpleNamespace(id=9001))

        vc1 = discord.VoiceChannel.__new__(discord.VoiceChannel)
        vc1.id = 1001
        vc1.guild = SimpleNamespace(
            id=10,
            _voice_states={7001: SimpleNamespace(channel=vc1)},
            get_member=lambda uid: SimpleNamespace(id=uid, bot=False),
            get_channel=lambda cid: vc1 if cid == 1001 else None,
        )
        human = SimpleNamespace(id=7001, bot=False)
        await p1.on_voice_state_update(
            human,  # type: ignore[arg-type]
            SimpleNamespace(channel=None),  # type: ignore[arg-type]
            SimpleNamespace(channel=vc1),  # type: ignore[arg-type]
        )

        # Forward emitted VoiceStateUpdate into Bridge
        for ev in _drain(self.q1_to):
            await self.bridge.handle_event(ev)

        self.assertEqual(
            [i.room_id for i in _drain(self.q1_from) if isinstance(i, VoiceJoin)],
            ["1001"],
        )
        self.assertEqual(
            [i.room_id for i in _drain(self.q2_from) if isinstance(i, VoiceJoin)],
            ["2002"],
        )

        # Feed PCM from dc1 -> dc2 receives it, dc1 gets no loopback
        frame = array("h", [444] * VOICE_FRAME_SAMPLES).tobytes()
        for _ in range(4):
            p1.on_pcm("1001", frame, speaker_id="7001")
        for ev in _drain(self.q1_to):
            await self.bridge.handle_event(ev)

        await asyncio.sleep(0.06)
        dc2_frames = [
            i for i in _drain(self.q2_from) if isinstance(i, VoiceAudioFrame)
        ]
        dc1_frames = [
            i for i in _drain(self.q1_from) if isinstance(i, VoiceAudioFrame)
        ]
        self.assertTrue(dc2_frames)
        self.assertEqual(dc2_frames[0].room_id, "2002")
        self.assertEqual(dc2_frames[0].pcm, frame)
        self.assertEqual(dc1_frames, [])

    async def test_discord_uncached_member_leave_still_emits_zero_humans(self) -> None:
        from discord.state import ConnectionState

        from swald.ipc import VoiceStateUpdate

        discord_patch.apply()

        p1 = DiscordProtocol("tok1", "dc1", self.q1_to)
        p1.bot = SimpleNamespace(user=SimpleNamespace(id=9001))

        vc = discord.VoiceChannel.__new__(discord.VoiceChannel)
        vc.id = 1001

        voice_states: dict[int, SimpleNamespace] = {
            7001: SimpleNamespace(channel=vc),
        }
        vc.guild = SimpleNamespace(  # type: ignore[assignment]
            id=55,
            _voice_states=voice_states,
            get_member=lambda _uid: None,  # Intents.members=False, user not in member cache
        )

        def _fake_update_voice_state(data, channel_id):
            uid = int(data["user_id"])
            before_vs = voice_states.get(uid) or SimpleNamespace(channel=None)
            if channel_id is None:
                voice_states.pop(uid, None)
                after_vs = SimpleNamespace(channel=None)
            else:
                after_vs = SimpleNamespace(channel=vc)
                voice_states[uid] = after_vs
            return None, before_vs, after_vs

        fake_guild = SimpleNamespace(
            id=55,
            _voice_states=voice_states,
            get_member=lambda _uid: None,
            get_channel=lambda cid: vc if cid == 1001 else None,
            _update_voice_state=_fake_update_voice_state,
        )

        dispatched: list[tuple] = []
        state = ConnectionState.__new__(ConnectionState)
        state.user = SimpleNamespace(id=9001)  # type: ignore[assignment]
        state.member_cache_flags = SimpleNamespace(voice=False, _voice_only=True)  # type: ignore[assignment]
        state._get_guild = lambda gid: fake_guild if gid == 55 else None  # type: ignore[assignment]
        state._get_voice_client = lambda _gid: None  # type: ignore[assignment]

        def _fake_dispatch(event_name, *args):
            if event_name == "raw_voice_state_update":
                dispatched.append(args)

        state.dispatch = _fake_dispatch  # type: ignore[assignment]

        # Human 7001 leaves without 'member' payload (real Discord leave packet)
        state.parse_voice_state_update(
            {"guild_id": "55", "channel_id": None, "user_id": "7001"}
        )
        self.assertEqual(len(dispatched), 1)
        await p1.on_raw_voice_state_update(*dispatched[0])

        updates = [i for i in _drain(self.q1_to) if isinstance(i, VoiceStateUpdate)]
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0].room_id, "1001")
        self.assertEqual(updates[0].human_count, 0)
        self.assertIs(updates[0].joined, False)

    async def test_discord_warns_on_missing_webhook_and_voice_permissions(self) -> None:
        from swald.models import Message, User

        p1 = DiscordProtocol("tok1", "dc1", self.q1_to)
        p1.bot = SimpleNamespace(user=SimpleNamespace(id=9001))

        # 1. Missing Manage Webhooks -> warns directly in the Discord channel and returns None
        sent_warnings: list[str] = []

        async def _send_text(msg: str) -> None:
            sent_warnings.append(msg)

        async def _forbidden_webhooks():
            raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), {"code": 50013})

        text_ch = SimpleNamespace(
            id=2001,
            guild=None,
            webhooks=_forbidden_webhooks,
            send=_send_text,
        )

        async def _resolve(rid):
            return text_ch if str(rid) == "2001" else None

        p1._resolve_channel = _resolve  # type: ignore[assignment]
        msg = Message(
            id="m1",
            user=User(id="u1", name="alice"),
            reference=None,
            content="hello",
            attachments=[],
            room_id="2001",
            connection_id="st",
        )
        res = await p1.send_message("2001", msg)
        self.assertIsNone(res)
        self.assertEqual(len(sent_warnings), 1)
        self.assertIn("Manage Webhooks", sent_warnings[0])

        # Second call within cooldown is rate-limited (no duplicate spam)
        res2 = await p1.send_message("2001", msg)
        self.assertIsNone(res2)
        self.assertEqual(len(sent_warnings), 1)

        # 2. Missing Connect on VoiceChannel (and cannot send in VC) -> warns in fallback guild text channel
        fallback_sent: list[str] = []

        async def _vc_send_fail(_msg: str) -> None:
            raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), {"code": 50013})

        async def _fallback_send(txt: str) -> None:
            fallback_sent.append(txt)

        fallback_txt = SimpleNamespace(
            id=3001,
            permissions_for=lambda _m: SimpleNamespace(send_messages=True),
            send=_fallback_send,
        )
        vc = discord.VoiceChannel.__new__(discord.VoiceChannel)
        vc.id = 4001
        vc.guild = SimpleNamespace(  # type: ignore[assignment]
            id=77,
            name="G",
            me=SimpleNamespace(id=9001),
            system_channel=fallback_txt,
            text_channels=[fallback_txt],
        )
        vc.permissions_for = lambda _m: SimpleNamespace(connect=False, speak=True)  # type: ignore[method-assign]
        vc.send = _vc_send_fail  # type: ignore[method-assign]

        async def _resolve_vc(rid):
            return vc if str(rid) == "4001" else None

        p1._resolve_channel = _resolve_vc  # type: ignore[assignment]
        await p1.join_voice("4001")
        self.assertEqual(len(fallback_sent), 1)
        self.assertIn("Connect", fallback_sent[0])
        self.assertIn("<#4001>", fallback_sent[0])


class OpusLoaderFallbackTests(unittest.TestCase):
    def test_ensure_opus_loaded_falls_back_to_ld_library_path_and_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_lib = Path(tmpdir) / "libopus.so.0"
            fake_lib.write_bytes(b"")

            loaded = {"flag": False}
            attempted: list[str] = []

            def _fake_load_opus(name: str) -> None:
                attempted.append(name)
                if name == str(fake_lib):
                    loaded["flag"] = True
                else:
                    raise OSError("not found")

            with (
                patch.dict(os.environ, {"LD_LIBRARY_PATH": tmpdir}, clear=False),
                patch("discord.opus.is_loaded", side_effect=lambda: loaded["flag"]),
                patch("discord.opus._load_default", return_value=False),
                patch("discord.opus.load_opus", side_effect=_fake_load_opus),
            ):
                ensure_opus_loaded()

            self.assertEqual(attempted, [str(fake_lib)])

            loaded["flag"] = False
            with (
                patch.dict(os.environ, {"LD_LIBRARY_PATH": ""}, clear=False),
                patch("discord.opus.is_loaded", return_value=False),
                patch("discord.opus._load_default", return_value=False),
                patch("discord.opus.load_opus", side_effect=OSError("missing")),
                self.assertRaises(discord.opus.OpusNotLoaded),
            ):
                ensure_opus_loaded()

    def test_send_audio_packet_drops_frame_on_dave_not_ready_and_source_recovers(self) -> None:
        discord_patch.apply()
        vc = VoiceClient.__new__(VoiceClient)
        vc.sequence = 0
        vc.timestamp = 0
        vc._incr_nonce = 0
        vc._player = None
        vc._connection = SimpleNamespace(
            ssrc=1,
            mode="aead_xchacha20_poly1305_rtpsize",
            secret_key=[0] * 32,
            dave_session=SimpleNamespace(
                ready=True,
                encrypt_opus=lambda _d: (_ for _ in ()).throw(
                    ValueError("Failed to encrypt: NotReady")
                ),
            ),
            send_packet=lambda _p: None,
            is_connected=lambda: True,
        )

        # Must not crash AudioPlayer thread when DAVE transitions to NotReady
        vc.send_audio_packet(b"\xf8\xff\xfe", encode=False)

        # DiscordVoiceConnection recovers if source.cleanup() was called after an exit
        played: list[PCMQueueAudioSource] = []
        fake_vc = SimpleNamespace(
            is_connected=lambda: True,
            is_paused=lambda: False,
            is_playing=lambda: False,
            play=lambda src: played.append(src),
        )
        conn = DiscordVoiceConnection(fake_vc, "123", lambda *_a: None)  # type: ignore[arg-type]
        old_source = conn.source
        old_source.cleanup()
        self.assertTrue(old_source.closed)

        conn.push_pcm(_sine_mono_frame())
        conn.push_pcm(_sine_mono_frame())
        self.assertIsNot(conn.source, old_source)
        self.assertEqual(len(played), 1)
        self.assertIs(played[0], conn.source)


if __name__ == "__main__":
    unittest.main()
