from __future__ import annotations

import asyncio
import queue
import tempfile
import unittest
from array import array
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import fluxer
from fluxer.voice import VoiceClient as FluxerVoiceClient
from livekit import rtc

from swald.bridge import Bridge
from swald.database import Database
from swald.ipc import VoiceAudioFrame, VoiceJoin, VoiceLeave, VoiceStateUpdate
from swald.patches import fluxer as fluxer_patch
from swald.protocols.fluxer import FluxerProtocol
from swald.voice import VOICE_FRAME_SAMPLES


class _FakeLiveKitRoom:
    def __init__(self, local_identity: str = "bot_1") -> None:
        self._handlers: dict[str, list] = {}
        self._connected = False
        self.disconnected = False
        self.published: list[tuple] = []
        self.remote_participants: dict[str, SimpleNamespace] = {}

        async def _publish(track, options) -> SimpleNamespace:
            self.published.append((track, options))
            return SimpleNamespace(sid="pub_local")

        self.local_participant = SimpleNamespace(
            identity=local_identity,
            publish_track=_publish,
        )

    def on(self, event: str, cb) -> None:
        self._handlers.setdefault(event, []).append(cb)

    def off(self, event: str, cb) -> None:
        if event in self._handlers and cb in self._handlers[event]:
            self._handlers[event].remove(cb)

    def emit(self, event: str, *args) -> None:
        for cb in list(self._handlers.get(event, [])):
            cb(*args)

    def isconnected(self) -> bool:
        return self._connected

    async def disconnect(self) -> None:
        self._connected = False
        self.disconnected = True


class _FakeAudioSource:
    def __init__(self, sample_rate: int, num_channels: int, queue_size_ms: int = 200) -> None:
        self.captured: list[rtc.AudioFrame] = []
        self.closed = False

    async def capture_frame(self, frame: rtc.AudioFrame) -> None:
        self.captured.append(frame)

    async def aclose(self) -> None:
        self.closed = True


class _FakeAudioStream:
    def __init__(self, frames: list[bytes]) -> None:
        self._frames = list(frames)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._frames:
            raise StopAsyncIteration
        return SimpleNamespace(frame=SimpleNamespace(data=memoryview(self._frames.pop(0))))

    async def aclose(self) -> None:
        return None


def _pcm_frame(sample: int) -> bytes:
    return array("h", [sample] * VOICE_FRAME_SAMPLES).tobytes()


def _drain(q: queue.Queue) -> list:
    out = []
    while True:
        try:
            out.append(q.get_nowait())
        except queue.Empty:
            return out


class FluxerPatchesTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        fluxer_patch.apply()

    def test_fluxer_voice_client_exposes_room_property(self) -> None:
        vc = FluxerVoiceClient(1, 2, gateway=None)  # type: ignore[arg-type]
        self.assertIsNone(vc.room)
        fake_room = _FakeLiveKitRoom("bot")
        vc._room = fake_room  # type: ignore[assignment]
        self.assertIs(vc.room, fake_room)

    async def test_guild_create_caches_initial_voice_states(self) -> None:
        bot = fluxer.Bot(command_prefix="!", intents=fluxer.Intents.default())
        await bot._dispatch(
            "GUILD_CREATE",
            {
                "id": "100",
                "name": "G",
                "channels": [],
                "voice_states": [
                    {"user_id": "501", "channel_id": "200", "session_id": "s1"}
                ],
            },
        )
        vs = bot.get_voice_state(100, 501)
        self.assertIsNotNone(vs)
        assert vs is not None
        self.assertEqual(vs.channel_id, 200)
        self.assertEqual(vs.guild_id, 100)


class FluxerProtocolVoiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        fluxer_patch.apply()

    async def test_join_leave_and_remote_track_receive(self) -> None:
        to_b: queue.Queue = queue.Queue()
        fp = FluxerProtocol("tok", "fx", to_b)
        fp._ready_event.set()

        fake_room = _FakeLiveKitRoom(local_identity="900")
        fake_room._connected = True
        disconnected_calls: list[bool] = []

        class FakeVC:
            guild_id = 10
            is_connected = True
            room = fake_room

            async def disconnect(self) -> None:
                disconnected_calls.append(True)
                await fake_room.disconnect()

        vc_channel = SimpleNamespace(
            id=20,
            name="Vocal",
            guild_id=10,
            is_voice_channel=True,
        )

        async def _join_voice(gid: int, cid: int):
            self.assertEqual((gid, cid), (10, 20))
            return FakeVC()

        fp.bot = SimpleNamespace(
            user=SimpleNamespace(id=900),
            get_channel=lambda cid: vc_channel if cid == 20 else None,
            join_voice=_join_voice,
            get_guild_voice_states=lambda _gid: [
                fluxer.VoiceState(user_id=777, guild_id=10, channel_id=20)
            ],
        )

        with (
            patch.object(
                rtc,
                "AudioSource",
                side_effect=lambda sr, ch, queue_size_ms=200: _FakeAudioSource(sr, ch, queue_size_ms),
            ),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
            patch.object(
                rtc.AudioStream,
                "from_track",
                side_effect=lambda **_kw: _FakeAudioStream([_pcm_frame(321)]),
            ),
        ):
            await fp.join_voice("20")
            self.assertIn("20", fp._voice_links)
            self.assertEqual(len(fake_room.published), 1)

            # Remote Fluxer user speaks -> on_pcm emits VoiceAudioFrame
            fake_room.emit(
                "track_subscribed",
                SimpleNamespace(kind=rtc.TrackKind.KIND_AUDIO, sid="tr1"),
                SimpleNamespace(sid="tr1"),
                SimpleNamespace(identity="777"),
            )
            await asyncio.sleep(0.05)
            emitted = _drain(to_b)
            audio = [e for e in emitted if isinstance(e, VoiceAudioFrame)]
            self.assertEqual(len(audio), 1)
            self.assertEqual(audio[0].pcm, _pcm_frame(321))
            self.assertEqual(audio[0].speaker_id, "777")

            # Send PCM to Fluxer
            await fp.send_pcm("20", _pcm_frame(654))
            _vc, link = fp._voice_links["20"]
            self.assertEqual(link.frames_sent, 1)

            # Leave disconnects cleanly
            await fp.leave_voice("20")
            self.assertEqual(disconnected_calls, [True])
            self.assertTrue(fake_room.disconnected)
            self.assertNotIn("20", fp._voice_links)

    async def test_fluxer_warns_on_missing_voice_permission_with_fallback(self) -> None:
        to_b: queue.Queue = queue.Queue()
        fp = FluxerProtocol("tok", "fx", to_b)
        fp._ready_event.set()

        fallback_sent: list[str] = []

        async def _fallback_send(txt: str) -> None:
            fallback_sent.append(txt)

        txt_ch = SimpleNamespace(
            id=30,
            type=fluxer.ChannelType.GUILD_TEXT,
            send=_fallback_send,
        )
        vc_ch = SimpleNamespace(
            id=20,
            name="LockedVC",
            guild_id=10,
            is_voice_channel=True,
        )

        async def _forbidden_join(_gid: int, _cid: int):
            raise fluxer.Forbidden(403, "50013", "Missing Permissions")

        fp.bot = SimpleNamespace(
            user=SimpleNamespace(id=900),
            get_channel=lambda cid: vc_ch if cid == 20 else None,
            guild_channels=lambda _gid: [vc_ch, txt_ch],
            join_voice=_forbidden_join,
        )

        await fp.join_voice("20")
        self.assertEqual(len(fallback_sent), 1)
        self.assertIn("Connect / Speak", fallback_sent[0])
        self.assertIn("<#20>", fallback_sent[0])

    async def test_voice_state_move_and_full_discord_fluxer_bridge(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Database.from_config(path=str(Path(tmpdir) / "df.db"))
            await db.connect()
            bridge = Bridge(db)
            bridge._voice_idle_seconds = 0.05

            dc_to, dc_from = queue.Queue(), queue.Queue()
            fx_to, fx_from = queue.Queue(), queue.Queue()
            bridge.register_protocol_queue("dc", dc_to, dc_from, protocol_type="discord")
            bridge.register_protocol_queue("fx", fx_to, fx_from, protocol_type="fluxer")

            await db.create_bridge("b_df", "dc", "dc_vc")
            await db.add_room_to_bridge("b_df", "fx", "20")

            fp = FluxerProtocol("tok", "fx", fx_to)
            guild_states: dict[int, fluxer.VoiceState] = {}
            fp.bot = SimpleNamespace(
                user=SimpleNamespace(id=900),
                get_guild_voice_states=lambda _gid: list(guild_states.values()),
                get_voice_state=lambda _gid, uid: guild_states.get(uid),
            )

            # Human joins Fluxer VC 20 -> lazy join on Discord + Fluxer
            vs_join = fluxer.VoiceState(user_id=501, guild_id=10, channel_id=20)
            guild_states[501] = vs_join
            await fp.on_voice_state_update(vs_join)
            for ev in _drain(fx_to):
                await bridge.handle_event(ev)

            self.assertEqual(
                [i.room_id for i in _drain(dc_from) if isinstance(i, VoiceJoin)],
                ["dc_vc"],
            )
            self.assertEqual(
                [i.room_id for i in _drain(fx_from) if isinstance(i, VoiceJoin)],
                ["20"],
            )

            # Audio Fluxer <-> Discord
            f_fx = _pcm_frame(111)
            f_dc = _pcm_frame(444)
            for _ in range(4):
                fp.on_pcm("20", f_fx, speaker_id="501")
                await bridge.handle_event(
                    VoiceAudioFrame(room_id="dc_vc", pcm=f_dc, connection_id="dc", speaker_id="h1")
                )
            for ev in _drain(fx_to):
                await bridge.handle_event(ev)

            await asyncio.sleep(0.06)
            dc_rx = [i for i in _drain(dc_from) if isinstance(i, VoiceAudioFrame)]
            fx_rx = [i for i in _drain(fx_from) if isinstance(i, VoiceAudioFrame)]
            self.assertTrue(dc_rx)
            self.assertTrue(fx_rx)
            self.assertEqual(dc_rx[0].pcm, f_fx)
            self.assertEqual(fx_rx[0].pcm, f_dc)

            # Human moves from VC 20 to VC 21 -> emits leave for 20, join for 21,
            # and b_df auto-leaves after idle timeout
            vs_move = fluxer.VoiceState(user_id=501, guild_id=10, channel_id=21)
            guild_states[501] = vs_move
            await fp.on_voice_state_update(vs_move)
            events = _drain(fx_to)
            updates = [e for e in events if isinstance(e, VoiceStateUpdate)]
            self.assertEqual([(u.room_id, u.joined, u.human_count) for u in updates], [("20", False, 0), ("21", True, 1)])
            for ev in updates:
                await bridge.handle_event(ev)

            await asyncio.sleep(0.08)
            self.assertEqual(
                [i.room_id for i in _drain(dc_from) if isinstance(i, VoiceLeave)],
                ["dc_vc"],
            )
            self.assertEqual(
                [i.room_id for i in _drain(fx_from) if isinstance(i, VoiceLeave)],
                ["20"],
            )

            await bridge.close()
            await db.close()


if __name__ == "__main__":
    unittest.main()
