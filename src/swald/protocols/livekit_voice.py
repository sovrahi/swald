from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from typing import Any

from livekit import rtc

from swald.voice import (
    VOICE_CHANNELS,
    VOICE_FRAME_BYTES,
    VOICE_FRAME_DURATION_MS,
    VOICE_FRAME_SAMPLES,
    VOICE_SAMPLE_RATE,
    normalize_pcm_frames,
)

logger = logging.getLogger(__name__)

DEFAULT_LIVEKIT_QUEUE_MS = 200


class LiveKitVoiceConnection:
    """Bidirectional mono 48 kHz PCM bridge over a LiveKit ``rtc.Room`` """

    def __init__(
        self,
        room: rtc.Room,
        room_id: str,
        on_pcm: Callable[[str, bytes, str], None],
        *,
        bot_identity: str | None = None,
        queue_size_ms: int = DEFAULT_LIVEKIT_QUEUE_MS,
        disconnect_on_stop: bool = True,
    ) -> None:
        self.room = room
        self.room_id = room_id
        self.on_pcm = on_pcm
        self.bot_identity = bot_identity
        self._queue_size_ms = queue_size_ms
        self._disconnect_on_stop = disconnect_on_stop

        self._source: rtc.AudioSource | None = None
        self._local_track: rtc.LocalAudioTrack | None = None
        self._publication: Any = None
        self._track_tasks: dict[str, asyncio.Task[None]] = {}
        self._active = False
        self._listeners_registered = False

        # Diagnostic counters
        self.tracks_subscribed = 0
        self.frames_emitted = 0
        self.frames_sent = 0
        self._logged_rx = False
        self._logged_tx = False

    def _register_listeners(self) -> None:
        if self._listeners_registered:
            return
        self.room.on("track_subscribed", self._on_track_subscribed)
        self.room.on("track_unsubscribed", self._on_track_unsubscribed)
        self.room.on("disconnected", self._on_room_disconnected)
        self._listeners_registered = True

    def _unregister_listeners(self) -> None:
        if not self._listeners_registered:
            return
        with contextlib.suppress(Exception):
            self.room.off("track_subscribed", self._on_track_subscribed)
        with contextlib.suppress(Exception):
            self.room.off("track_unsubscribed", self._on_track_unsubscribed)
        with contextlib.suppress(Exception):
            self.room.off("disconnected", self._on_room_disconnected)
        self._listeners_registered = False

    def _on_room_disconnected(self, reason: Any = None) -> None:
        logger.warning(
            "LiveKit room disconnected for room=%s (reason=%s)",
            self.room_id,
            reason,
        )

    def _is_self_participant(self, participant: Any) -> bool:
        identity = getattr(participant, "identity", None)
        if not identity:
            return False
        if self.bot_identity and identity == self.bot_identity:
            return True
        local = getattr(self.room, "local_participant", None)
        local_id = getattr(local, "identity", None) if local is not None else None
        return bool(local_id and identity == local_id)

    def _on_track_subscribed(
        self, track: Any, publication: Any, participant: Any
    ) -> None:
        if not self._active:
            return
        kind = getattr(track, "kind", None)
        if kind != rtc.TrackKind.KIND_AUDIO:
            return
        if publication.source == rtc.TrackSource.SOURCE_SCREENSHARE_AUDIO:
            return
        if self._is_self_participant(participant):
            return

        sid = getattr(track, "sid", None) or getattr(publication, "sid", None) or str(id(track))
        if sid in self._track_tasks and not self._track_tasks[sid].done():
            return

        speaker_id = str(getattr(participant, "identity", None) or sid)
        self.tracks_subscribed += 1
        logger.info(
            "Subscribed to LiveKit audio track sid=%s speaker=%s in room=%s",
            sid,
            speaker_id,
            self.room_id,
        )
        task = asyncio.create_task(
            self._consume_audio_track(track, sid, speaker_id),
            name=f"livekit-rx:{self.room_id}:{speaker_id}",
        )
        self._track_tasks[sid] = task

    def _on_track_unsubscribed(
        self, track: Any, publication: Any, _participant: Any
    ) -> None:
        sid = getattr(track, "sid", None) or getattr(publication, "sid", None) or str(id(track))
        task = self._track_tasks.pop(sid, None)
        if task is not None and not task.done():
            task.cancel()

    async def _consume_audio_track(
        self, track: Any, sid: str, speaker_id: str
    ) -> None:
        stream = rtc.AudioStream.from_track(
            track=track,
            sample_rate=VOICE_SAMPLE_RATE,
            num_channels=VOICE_CHANNELS,
            frame_size_ms=VOICE_FRAME_DURATION_MS,
        )
        try:
            async for event in stream:
                if not self._active:
                    break
                pcm = bytes(event.frame.data)
                if not pcm:
                    continue
                for frame in normalize_pcm_frames(pcm):
                    self.frames_emitted += 1
                    if not self._logged_rx:
                        self._logged_rx = True
                        logger.info(
                            "First LiveKit audio frame received in room=%s from speaker=%s (%dB)",
                            self.room_id,
                            speaker_id,
                            len(frame),
                        )
                    self.on_pcm(self.room_id, frame, speaker_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning(
                "LiveKit audio stream ended with error for room=%s speaker=%s",
                self.room_id,
                speaker_id,
                exc_info=True,
            )
        finally:
            with contextlib.suppress(Exception):
                await stream.aclose()
            if self._track_tasks.get(sid) is asyncio.current_task():
                self._track_tasks.pop(sid, None)

    def _subscribe_existing_tracks(self) -> None:
        remote_participants = getattr(self.room, "remote_participants", None) or {}
        for participant in remote_participants.values():
            publications = getattr(participant, "track_publications", None) or {}
            for publication in publications.values():
                track = getattr(publication, "track", None)
                if track is not None:
                    self._on_track_subscribed(track, publication, participant)

    async def connect_and_start(self, url: str, token: str) -> None:
        """Register listeners, connect the LiveKit Room, and start publish/receive."""
        self._active = True
        self._register_listeners()
        try:
            await self.room.connect(url, token)
            await self.start(publish=True)
        except BaseException:
            await self.stop()
            raise

    async def start(self, *, publish: bool = True) -> None:
        """Attach to an already-connected LiveKit Room and start publish/receive."""
        self._active = True
        self._register_listeners()
        self._subscribe_existing_tracks()

        if publish and self._source is None:
            self._source = rtc.AudioSource(
                VOICE_SAMPLE_RATE,
                VOICE_CHANNELS,
                queue_size_ms=self._queue_size_ms,
            )
            self._local_track = rtc.LocalAudioTrack.create_audio_track(
                "swald-voice", self._source
            )
            options = rtc.TrackPublishOptions(
                source=rtc.TrackSource.SOURCE_MICROPHONE
            )
            self._publication = await self.room.local_participant.publish_track(
                self._local_track, options
            )
            logger.info(
                "Published LiveKit audio track in room=%s (sid=%s)",
                self.room_id,
                getattr(self._publication, "sid", None),
            )

    async def push_pcm(self, pcm_mono: bytes) -> None:
        if not self._active or self._source is None:
            return
        if not self.room.isconnected():
            return
        for chunk in normalize_pcm_frames(pcm_mono):
            if len(chunk) != VOICE_FRAME_BYTES:
                continue
            frame = rtc.AudioFrame(
                data=chunk,
                sample_rate=VOICE_SAMPLE_RATE,
                num_channels=VOICE_CHANNELS,
                samples_per_channel=VOICE_FRAME_SAMPLES,
            )
            await self._source.capture_frame(frame)
            self.frames_sent += 1
            if not self._logged_tx:
                self._logged_tx = True
                logger.info("First LiveKit audio frame pushed to room=%s", self.room_id)

    async def stop(self) -> None:
        self._active = False
        self._unregister_listeners()

        tasks = list(self._track_tasks.values())
        self._track_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

        pub = self._publication
        self._publication = None
        if (
            not self._disconnect_on_stop
            and pub is not None
            and self.room.isconnected()
        ):
            with contextlib.suppress(Exception):
                await self.room.local_participant.unpublish_track(pub.sid)

        if self._source is not None:
            source = self._source
            self._source = None
            with contextlib.suppress(Exception):
                await source.aclose()

        self._local_track = None

        if self._disconnect_on_stop and self.room.isconnected():
            with contextlib.suppress(Exception):
                await self.room.disconnect()
