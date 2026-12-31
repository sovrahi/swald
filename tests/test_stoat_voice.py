from __future__ import annotations

import asyncio
import queue
import tempfile
import unittest
from array import array
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import stoat
from livekit import rtc

from swald.bridge import Bridge
from swald.database import Database
from swald.ipc import VoiceAudioFrame, VoiceJoin, VoiceLeave, VoiceStateUpdate
from swald.protocols.livekit_voice import LiveKitVoiceConnection
from swald.protocols.stoat import StoatProtocol
from swald.voice import VOICE_FRAME_BYTES, VOICE_FRAME_SAMPLES


def _pcm_frame(sample: int) -> bytes:
    return array("h", [sample] * VOICE_FRAME_SAMPLES).tobytes()


def _drain(q: queue.Queue) -> list:
    out = []
    while True:
        try:
            out.append(q.get_nowait())
        except queue.Empty:
            return out


class FakeLiveKitRoom:
    def __init__(self, local_identity: str = "bot_1") -> None:
        self._handlers: dict[str, list] = {}
        self._connected = False
        self.connect_calls: list[tuple[str, str]] = []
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

    async def connect(self, url: str, token: str) -> None:
        self.connect_calls.append((url, token))
        self._connected = True

    async def disconnect(self) -> None:
        self._connected = False
        self.disconnected = True


class FakeAudioSource:
    def __init__(self, sample_rate: int, num_channels: int, queue_size_ms: int = 200) -> None:
        self.sample_rate = sample_rate
        self.num_channels = num_channels
        self.queue_size_ms = queue_size_ms
        self.captured: list[rtc.AudioFrame] = []
        self.closed = False

    async def capture_frame(self, frame: rtc.AudioFrame) -> None:
        self.captured.append(frame)

    async def aclose(self) -> None:
        self.closed = True


class FakeAudioStream:
    def __init__(self, frames: list[bytes]) -> None:
        self._frames = list(frames)
        self.closed = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._frames:
            raise StopAsyncIteration
        pcm = self._frames.pop(0)
        return SimpleNamespace(
            frame=SimpleNamespace(data=memoryview(pcm))
        )

    async def aclose(self) -> None:
        self.closed = True


class LiveKitVoiceConnectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_publish_subscribe_loopback_guard_and_stop(self) -> None:
        room = FakeLiveKitRoom(local_identity="stoat_bot")
        emitted: list[tuple[str, bytes, str]] = []
        created_sources: list[FakeAudioSource] = []
        created_streams: list[FakeAudioStream] = []

        def _make_source(sr, ch, queue_size_ms=200):
            s = FakeAudioSource(sr, ch, queue_size_ms)
            created_sources.append(s)
            return s

        def _make_stream(**kwargs):
            st = FakeAudioStream([_pcm_frame(111), _pcm_frame(222)])
            created_streams.append(st)
            return st

        with (
            patch.object(rtc, "AudioSource", side_effect=_make_source),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
            patch.object(rtc.AudioStream, "from_track", side_effect=_make_stream),
        ):
            link = LiveKitVoiceConnection(
                room,  # type: ignore[arg-type]
                "vc_stoat",
                lambda rid, pcm, spk: emitted.append((rid, pcm, spk)),
                bot_identity="stoat_bot",
            )
            await link.connect_and_start("wss://lk.example", "jwt_tok")

            self.assertEqual(room.connect_calls, [("wss://lk.example", "jwt_tok")])
            self.assertEqual(len(room.published), 1)

            # Outgoing PCM pushes AudioFrame to AudioSource
            await link.push_pcm(_pcm_frame(333))
            self.assertEqual(len(created_sources[0].captured), 1)
            self.assertEqual(len(bytes(created_sources[0].captured[0].data)), VOICE_FRAME_BYTES)

            # Self participant track is ignored (no loopback)
            room.emit(
                "track_subscribed",
                SimpleNamespace(kind=rtc.TrackKind.KIND_AUDIO, sid="t_self"),
                SimpleNamespace(sid="t_self"),
                SimpleNamespace(identity="stoat_bot"),
            )
            # Video track is ignored
            room.emit(
                "track_subscribed",
                SimpleNamespace(kind=rtc.TrackKind.KIND_VIDEO, sid="t_vid"),
                SimpleNamespace(sid="t_vid"),
                SimpleNamespace(identity="human_1"),
            )
            # Remote human audio track is consumed
            room.emit(
                "track_subscribed",
                SimpleNamespace(kind=rtc.TrackKind.KIND_AUDIO, sid="t_hum"),
                SimpleNamespace(sid="t_hum"),
                SimpleNamespace(identity="human_1"),
            )
            await asyncio.sleep(0.05)

            self.assertEqual(link.tracks_subscribed, 1)
            self.assertEqual(
                emitted,
                [
                    ("vc_stoat", _pcm_frame(111), "human_1"),
                    ("vc_stoat", _pcm_frame(222), "human_1"),
                ],
            )
            self.assertTrue(created_streams[0].closed)

            await link.stop()
            self.assertTrue(created_sources[0].closed)
            self.assertTrue(room.disconnected)


class StoatProtocolVoiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_modern_stoat_text_channel_with_voice_metadata_is_voice(self) -> None:
        to_b: queue.Queue = queue.Queue()
        sp = StoatProtocol("tok", "st", to_b)
        sp._ready_event.set()

        plain_text = stoat.TextChannel.__new__(stoat.TextChannel)
        plain_text.id = "t1"
        plain_text.name = "general"
        plain_text.category_id = None
        plain_text.server_id = None
        plain_text.voice = None

        modern_vc = stoat.TextChannel.__new__(stoat.TextChannel)
        modern_vc.id = "v1"
        modern_vc.name = "Vocal"
        modern_vc.category_id = None
        modern_vc.server_id = None
        modern_vc.voice = stoat.ChannelVoiceMetadata(max_users=0)

        sp.bot = SimpleNamespace(
            user=SimpleNamespace(id="bot_u"),
            channels={"t1": plain_text, "v1": modern_vc},
            voice_states={},
            get_user=lambda _uid: None,
            http=SimpleNamespace(
                join_call=lambda cid, **kw: asyncio.sleep(0, result=("lk_tok", "wss://lk.example"))
            ),
        )

        self.assertEqual(sp._channel_kind("t1"), "text")
        self.assertEqual(sp._channel_kind("v1"), "voice")
        listed = await sp.list_channels()
        self.assertEqual([(c.id, c.kind) for c in listed], [("t1", "text"), ("v1", "voice")])

        fake_room = FakeLiveKitRoom("bot_u")
        with (
            patch.object(rtc, "Room", return_value=fake_room),
            patch.object(
                rtc, "AudioSource", side_effect=lambda sr, ch, queue_size_ms=200: FakeAudioSource(sr, ch, queue_size_ms)
            ),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
        ):
            await sp.join_voice("v1")
            self.assertIn("v1", sp._voice_links)
            await sp.leave_voice("v1")

    async def test_join_voice_discovers_node_on_unknown_node(self) -> None:
        to_b: queue.Queue = queue.Queue()
        sp = StoatProtocol("tok", "st", to_b)
        sp._ready_event.set()

        vc = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc.id = "vc1"
        vc.name = "Lounge"

        join_calls: list[dict] = []

        async def _fake_join_call(cid, **kwargs):
            join_calls.append({"cid": cid, **kwargs})
            self.assertIn("node", kwargs)
            self.assertIn("force_disconnect", kwargs)
            if kwargs["node"] is None:
                exc = stoat.HTTPException.__new__(stoat.HTTPException)
                exc.type = "UnknownNode"
                raise exc
            return ("lk_token", "wss://stoat-lk.example")

        async def _fake_query_node():
            return SimpleNamespace(
                features=SimpleNamespace(
                    voice=SimpleNamespace(nodes=[SimpleNamespace(name="eu-west")])
                )
            )

        sp.bot = SimpleNamespace(
            user=SimpleNamespace(id="bot_u"),
            channels={"vc1": vc},
            voice_states={},
            get_user=lambda _uid: None,
            http=SimpleNamespace(join_call=_fake_join_call, query_node=_fake_query_node),
        )

        fake_room = FakeLiveKitRoom("bot_u")
        with (
            patch.object(rtc, "Room", return_value=fake_room),
            patch.object(
                rtc, "AudioSource", side_effect=lambda sr, ch, queue_size_ms=200: FakeAudioSource(sr, ch, queue_size_ms)
            ),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
        ):
            await sp.join_voice("vc1")
            self.assertEqual(len(join_calls), 2)
            self.assertEqual(join_calls[1]["node"], "eu-west")
            self.assertEqual(fake_room.connect_calls, [("wss://stoat-lk.example", "lk_token")])
            self.assertIn("vc1", sp._voice_links)

            # Emitted current human count on join
            emitted = _drain(to_b)
            self.assertTrue(any(isinstance(e, VoiceStateUpdate) and e.room_id == "vc1" for e in emitted))

            await sp.leave_voice("vc1")
            self.assertTrue(fake_room.disconnected)
            self.assertNotIn("vc1", sp._voice_links)

    async def test_join_voice_supports_multiple_simultaneous_channels(self) -> None:
        to_b: queue.Queue = queue.Queue()
        sp = StoatProtocol("tok", "st", to_b)
        sp._ready_event.set()

        vc1 = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc1.id = "vc1"
        vc1.name = "Alpha"
        vc2 = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc2.id = "vc2"
        vc2.name = "Beta"

        join_calls: list[dict] = []

        async def _fake_join_call(cid, **kwargs):
            join_calls.append({"cid": cid, **kwargs})
            self.assertIs(kwargs.get("force_disconnect"), False)
            return (f"tok_{cid}", f"wss://lk.example/{cid}")

        sp.bot = SimpleNamespace(
            user=SimpleNamespace(id="bot_u"),
            channels={"vc1": vc1, "vc2": vc2},
            voice_states={
                "vc1": SimpleNamespace(channel_id="vc1", participants={}, node="eu"),
                "vc2": SimpleNamespace(channel_id="vc2", participants={}, node="us"),
            },
            get_user=lambda _uid: None,
            http=SimpleNamespace(join_call=_fake_join_call),
        )

        rooms = [FakeLiveKitRoom("bot_u"), FakeLiveKitRoom("bot_u")]
        sources: list[FakeAudioSource] = []

        def _make_source(sr, ch, queue_size_ms=200):
            src = FakeAudioSource(sr, ch, queue_size_ms)
            sources.append(src)
            return src

        with (
            patch.object(rtc, "Room", side_effect=rooms),
            patch.object(rtc, "AudioSource", side_effect=_make_source),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
        ):
            await sp.join_voice("vc1")
            await sp.join_voice("vc2")

            self.assertEqual(set(sp._voice_links.keys()), {"vc1", "vc2"})
            self.assertTrue(rooms[0].isconnected())
            self.assertTrue(rooms[1].isconnected())
            self.assertFalse(rooms[0].disconnected)
            self.assertEqual(
                [(c["cid"], c["node"], c["force_disconnect"]) for c in join_calls],
                [("vc1", "eu", False), ("vc2", "us", False)],
            )

            await sp.send_pcm("vc1", _pcm_frame(101))
            await sp.send_pcm("vc2", _pcm_frame(202))
            self.assertEqual(len(sources[0].captured), 1)
            self.assertEqual(len(sources[1].captured), 1)
            self.assertEqual(bytes(sources[0].captured[0].data), _pcm_frame(101))
            self.assertEqual(bytes(sources[1].captured[0].data), _pcm_frame(202))

            # Leaving one channel does not disconnect the other
            await sp.leave_voice("vc1")
            self.assertTrue(rooms[0].disconnected)
            self.assertFalse(rooms[1].disconnected)
            self.assertEqual(set(sp._voice_links.keys()), {"vc2"})

            await sp.leave_voice("vc2")
            self.assertTrue(rooms[1].disconnected)
            self.assertEqual(sp._voice_links, {})

    async def test_already_connected_does_not_retry_with_force_disconnect(self) -> None:
        to_b: queue.Queue = queue.Queue()
        sp = StoatProtocol("tok", "st", to_b)
        sp._ready_event.set()

        vc1 = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc1.id = "vc1"
        vc1.name = "Alpha"
        vc2 = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc2.id = "vc2"
        vc2.name = "Beta"

        join_calls: list[dict] = []

        async def _fake_join_call(cid, **kwargs):
            join_calls.append({"cid": cid, **kwargs})
            if cid == "vc2":
                exc = stoat.HTTPException.__new__(stoat.HTTPException)
                exc.type = "AlreadyConnected"
                raise exc
            return ("tok_vc1", "wss://lk.example/vc1")

        sp.bot = SimpleNamespace(
            user=SimpleNamespace(id="bot_u"),
            channels={"vc1": vc1, "vc2": vc2},
            voice_states={},
            get_user=lambda _uid: None,
            http=SimpleNamespace(join_call=_fake_join_call),
        )

        room1 = FakeLiveKitRoom("bot_u")
        with (
            patch.object(rtc, "Room", return_value=room1),
            patch.object(
                rtc, "AudioSource", side_effect=lambda sr, ch, queue_size_ms=200: FakeAudioSource(sr, ch, queue_size_ms)
            ),
            patch.object(
                rtc.LocalAudioTrack,
                "create_audio_track",
                side_effect=lambda name, src: SimpleNamespace(name=name, source=src),
            ),
        ):
            await sp.join_voice("vc1")
            await sp.join_voice("vc2")

            self.assertEqual([c["force_disconnect"] for c in join_calls], [False, False])
            self.assertEqual(set(sp._voice_links.keys()), {"vc1"})
            self.assertTrue(room1.isconnected())
            await sp.leave_voice("vc1")

    async def test_discover_node_handles_missing_build_keyerror(self) -> None:
        from swald.protocols.stoat import discover_livekit_node

        async def _raw_request(_route, token=None):
            return {"features": {"livekit": {"enabled": True, "nodes": [{"name": "paris-1"}]}}}

        async def _broken_query_node():
            raise KeyError("build")

        http_raw = SimpleNamespace(request=_raw_request, query_node=_broken_query_node)
        self.assertEqual(await discover_livekit_node(http_raw), "paris-1")

        http_fallback = SimpleNamespace(query_node=_broken_query_node)
        self.assertEqual(await discover_livekit_node(http_fallback), "worldwide")

    async def test_stoat_warns_on_missing_voice_permission(self) -> None:
        to_b: queue.Queue = queue.Queue()
        sp = StoatProtocol("tok", "st", to_b)
        sp._ready_event.set()

        sent_warnings: list[str] = []
        vc = stoat.VoiceChannel.__new__(stoat.VoiceChannel)
        vc.id = "vc_perm"
        vc.name = "PrivateVC"
        vc.server_id = None

        async def _fake_send(_self, content: str, **_kw):
            sent_warnings.append(content)
            return SimpleNamespace(id="m_warn")

        async def _forbidden_join_call(_cid, **_kw):
            exc = stoat.HTTPException.__new__(stoat.HTTPException)
            exc.type = "MissingPermission"
            raise exc

        sp.bot = SimpleNamespace(
            user=SimpleNamespace(id="bot_u"),
            channels={"vc_perm": vc},
            voice_states={},
            get_user=lambda _uid: None,
            http=SimpleNamespace(join_call=_forbidden_join_call),
        )

        with patch.object(stoat.VoiceChannel, "send", new=_fake_send):
            await sp.join_voice("vc_perm")
        self.assertEqual(len(sent_warnings), 1)
        self.assertIn("Connect / Speak", sent_warnings[0])
        self.assertNotIn("vc_perm", sp._voice_links)

    def test_livekit_noise_filter_suppresses_libwebrtc_spam(self) -> None:
        import logging
        import os

        from swald.protocol_process import _LiveKitNoiseFilter

        flt = _LiveKitNoiseFilter()
        noisy = logging.LogRecord(
            "livekit",
            logging.WARNING,
            "",
            0,
            "%s:%s:%s - %s",
            ("libwebrtc", 67, "peer_connection.cc", "Candidate has an unknown component"),
            None,
        )
        real = logging.LogRecord(
            "livekit",
            logging.ERROR,
            "",
            0,
            "Failed to connect room",
            (),
            None,
        )
        prev = os.environ.pop("LIVEKIT_RTC_DEBUG", None)
        try:
            self.assertFalse(flt.filter(noisy))
            self.assertTrue(flt.filter(real))
            os.environ["LIVEKIT_RTC_DEBUG"] = "1"
            self.assertTrue(flt.filter(noisy))
        finally:
            if prev is None:
                os.environ.pop("LIVEKIT_RTC_DEBUG", None)
            else:
                os.environ["LIVEKIT_RTC_DEBUG"] = prev

    async def test_stoat_voice_events_and_discord_stoat_bridge_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Database.from_config(path=str(Path(tmpdir) / "ds.db"))
            await db.connect()
            bridge = Bridge(db)
            bridge._voice_idle_seconds = 0.05

            dc_to, dc_from = queue.Queue(), queue.Queue()
            st_to, st_from = queue.Queue(), queue.Queue()
            bridge.register_protocol_queue("dc", dc_to, dc_from, protocol_type="discord")
            bridge.register_protocol_queue("st", st_to, st_from, protocol_type="stoat")

            await db.create_bridge("b_ds", "dc", "dc_vc")
            await db.add_room_to_bridge("b_ds", "st", "st_vc")

            sp = StoatProtocol("tok", "st", st_to)
            sp.bot = SimpleNamespace(
                user=SimpleNamespace(id="st_bot"),
                voice_states={
                    "st_vc": SimpleNamespace(
                        channel_id="st_vc",
                        participants={"human_s": object(), "st_bot": object()},
                        node="worldwide",
                    )
                },
                get_user=lambda uid: SimpleNamespace(id=uid, bot=(uid == "st_bot")),
            )

            # _author_voice_channel_id works for !bridge vjoin without arg
            self.assertEqual(
                sp._author_voice_channel_id(SimpleNamespace(author=SimpleNamespace(id="human_s"))),
                "st_vc",
            )

            # Bot join event is ignored
            await sp._on_voice_join(
                SimpleNamespace(channel_id="st_vc", state=SimpleNamespace(user_id="st_bot"))  # type: ignore[arg-type]
            )
            self.assertEqual(_drain(st_to), [])

            # Human joins Stoat VC -> lazy join on both Discord & Stoat
            await sp._on_voice_join(
                SimpleNamespace(channel_id="st_vc", state=SimpleNamespace(user_id="human_s"))  # type: ignore[arg-type]
            )
            for ev in _drain(st_to):
                await bridge.handle_event(ev)

            self.assertEqual(
                [i.room_id for i in _drain(dc_from) if isinstance(i, VoiceJoin)],
                ["dc_vc"],
            )
            self.assertEqual(
                [i.room_id for i in _drain(st_from) if isinstance(i, VoiceJoin)],
                ["st_vc"],
            )

            # Bidirectional audio Discord <-> Stoat (N-1)
            f_st = _pcm_frame(200)
            f_dc = _pcm_frame(500)
            for _ in range(4):
                sp.on_pcm("st_vc", f_st, speaker_id="human_s")
                await bridge.handle_event(
                    VoiceAudioFrame(room_id="dc_vc", pcm=f_dc, connection_id="dc", speaker_id="human_d")
                )
            for ev in _drain(st_to):
                await bridge.handle_event(ev)

            await asyncio.sleep(0.06)
            dc_rx = [i for i in _drain(dc_from) if isinstance(i, VoiceAudioFrame)]
            st_rx = [i for i in _drain(st_from) if isinstance(i, VoiceAudioFrame)]
            self.assertTrue(dc_rx)
            self.assertTrue(st_rx)
            self.assertEqual(dc_rx[0].pcm, f_st)
            self.assertEqual(st_rx[0].pcm, f_dc)

            # Human leaves Stoat VC -> event.container STILL includes human_s before
            # stoat-py's event.process() runs; StoatProtocol must exclude leaving user.
            pre_process_container = SimpleNamespace(
                channel_id="st_vc",
                participants={"human_s": object(), "st_bot": object()},
            )
            sp.bot.voice_states["st_vc"] = pre_process_container
            await sp._on_voice_leave(
                SimpleNamespace(channel_id="st_vc", user_id="human_s", container=pre_process_container)  # type: ignore[arg-type]
            )
            events = _drain(st_to)
            updates = [e for e in events if isinstance(e, VoiceStateUpdate)]
            self.assertEqual(len(updates), 1)
            self.assertEqual(updates[0].human_count, 0)
            for ev in events:
                await bridge.handle_event(ev)

            await asyncio.sleep(0.08)
            self.assertEqual(
                [i.room_id for i in _drain(dc_from) if isinstance(i, VoiceLeave)],
                ["dc_vc"],
            )
            self.assertEqual(
                [i.room_id for i in _drain(st_from) if isinstance(i, VoiceLeave)],
                ["st_vc"],
            )

            await bridge.close()
            await db.close()


if __name__ == "__main__":
    unittest.main()
