from __future__ import annotations

import asyncio
import sys
import time
from array import array
from collections import deque
from collections.abc import Hashable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TypeVar

EndpointT = TypeVar("EndpointT", bound=Hashable)
RoomKey = tuple[str, str]

# Intermediate PCM format: 48 kHz, 16-bit signed LE, mono, 20 ms frames
VOICE_SAMPLE_RATE = 48000
VOICE_CHANNELS = 1
VOICE_SAMPLE_WIDTH = 2
VOICE_FRAME_DURATION_MS = 20
VOICE_FRAME_SAMPLES = VOICE_SAMPLE_RATE * VOICE_FRAME_DURATION_MS // 1000  # 960
VOICE_FRAME_BYTES = VOICE_FRAME_SAMPLES * VOICE_CHANNELS * VOICE_SAMPLE_WIDTH  # 1920
VOICE_SILENCE_FRAME = b"\x00" * VOICE_FRAME_BYTES

DEFAULT_JITTER_TARGET_FRAMES = 4  # 80 ms
DEFAULT_JITTER_MAX_FRAMES = 15  # 300 ms
DEFAULT_VOICE_IDLE_SECONDS = 60.0


def _bytes_to_samples(pcm: bytes) -> array:
    samples = array("h")
    usable = len(pcm) - (len(pcm) % VOICE_SAMPLE_WIDTH)
    samples.frombytes(pcm[:usable])
    if sys.byteorder != "little":
        samples.byteswap()
    return samples


def _samples_to_bytes(samples: array) -> bytes:
    if sys.byteorder != "little":
        samples = array("h", samples)
        samples.byteswap()
    return samples.tobytes()


def normalize_pcm_frames(pcm: bytes) -> list[bytes]:
    """Split/pad raw mono PCM into exact 20 ms (1920-byte) frames."""
    if not pcm:
        return []
    aligned = len(pcm) - (len(pcm) % VOICE_SAMPLE_WIDTH)
    if aligned == 0:
        return []
    if aligned == VOICE_FRAME_BYTES:
        return [pcm[:VOICE_FRAME_BYTES]]

    frames: list[bytes] = []
    for offset in range(0, aligned, VOICE_FRAME_BYTES):
        chunk = pcm[offset : offset + VOICE_FRAME_BYTES]
        if len(chunk) < VOICE_FRAME_BYTES:
            chunk = chunk + b"\x00" * (VOICE_FRAME_BYTES - len(chunk))
        frames.append(chunk)
    return frames


def mono_to_stereo(pcm: bytes) -> bytes:
    """Duplicate 16-bit LE mono samples into interleaved stereo."""
    src = _bytes_to_samples(pcm)
    out = array("h", [0]) * (len(src) * 2)
    out[0::2] = src
    out[1::2] = src
    return _samples_to_bytes(out)


def stereo_to_mono(pcm: bytes) -> bytes:
    """Downmix 16-bit LE interleaved stereo samples to mono by averaging L/R."""
    src = _bytes_to_samples(pcm)
    pair_count = len(src) // 2
    if pair_count == 0:
        return b""
    left = src[0 : pair_count * 2 : 2]
    right = src[1 : pair_count * 2 : 2]
    out = array("h", ((l + r) // 2 for l, r in zip(left, right)))
    return _samples_to_bytes(out)


def mix_pcm_frames(frames: Sequence[bytes]) -> bytes:
    """Sum multiple 20 ms 16-bit LE mono PCM frames with signed 16-bit clamping."""
    if not frames:
        return VOICE_SILENCE_FRAME
    if len(frames) == 1:
        frame = frames[0]
        if len(frame) == VOICE_FRAME_BYTES:
            return frame
        return (frame + VOICE_SILENCE_FRAME)[:VOICE_FRAME_BYTES]

    acc = [0] * VOICE_FRAME_SAMPLES
    for frame in frames:
        samples = _bytes_to_samples(frame)
        limit = min(len(samples), VOICE_FRAME_SAMPLES)
        for i in range(limit):
            acc[i] += samples[i]

    out = array(
        "h",
        (min(32767, max(-32768, v)) for v in acc),
    )
    return _samples_to_bytes(out)


class JitterBuffer:
    """Per-source 20 ms PCM jitter buffer with priming and bounded latency."""

    def __init__(
        self,
        target_frames: int = DEFAULT_JITTER_TARGET_FRAMES,
        max_frames: int = DEFAULT_JITTER_MAX_FRAMES,
    ) -> None:
        if target_frames < 1:
            raise ValueError("target_frames must be >= 1")
        if max_frames < target_frames:
            raise ValueError("max_frames must be >= target_frames")
        self.target_frames = target_frames
        self.max_frames = max_frames
        self._frames: deque[bytes] = deque()
        self._primed = False
        self._first_pending_at: float | None = None
        self._prime_timeout = target_frames * (VOICE_FRAME_DURATION_MS / 1000.0)

    @property
    def primed(self) -> bool:
        return self._primed

    def __len__(self) -> int:
        return len(self._frames)

    def clear(self) -> None:
        self._frames.clear()
        self._primed = False
        self._first_pending_at = None

    def push(self, pcm: bytes, now: float | None = None) -> None:
        frames = normalize_pcm_frames(pcm)
        if not frames:
            return
        ts = time.monotonic() if now is None else now
        for frame in frames:
            if len(self._frames) >= self.max_frames:
                self._frames.popleft()
            if not self._frames and not self._primed:
                self._first_pending_at = ts
            self._frames.append(frame)
        if not self._primed and len(self._frames) >= self.target_frames:
            self._primed = True
            self._first_pending_at = None

    def pop(self, now: float | None = None) -> bytes | None:
        if not self._frames:
            self._primed = False
            self._first_pending_at = None
            return None

        if not self._primed:
            ts = time.monotonic() if now is None else now
            if (
                self._first_pending_at is not None
                and ts - self._first_pending_at >= self._prime_timeout
            ):
                self._primed = True
                self._first_pending_at = None
            else:
                return None

        frame = self._frames.popleft()
        if not self._frames:
            # re-prime when the next talk spurt arrives
            self._primed = False
            self._first_pending_at = None
        return frame


class VoiceRoomMixer:
    """N-1 audio mixer for a single bridged voice room. """

    def __init__(
        self,
        target_frames: int = DEFAULT_JITTER_TARGET_FRAMES,
        max_frames: int = DEFAULT_JITTER_MAX_FRAMES,
    ) -> None:
        self.target_frames = target_frames
        self.max_frames = max_frames
        self._buffers: dict[tuple[Hashable, str], JitterBuffer] = {}

    def push(
        self,
        endpoint: Hashable,
        pcm: bytes,
        now: float | None = None,
        speaker_id: str = "",
    ) -> None:
        key = (endpoint, speaker_id)
        buf = self._buffers.get(key)
        if buf is None:
            buf = JitterBuffer(
                target_frames=self.target_frames,
                max_frames=self.max_frames,
            )
            self._buffers[key] = buf
        buf.push(pcm, now=now)

    def remove_source(self, endpoint: Hashable) -> None:
        for key in [k for k in self._buffers if k[0] == endpoint]:
            del self._buffers[key]

    def clear(self) -> None:
        self._buffers.clear()

    def tick(
        self, targets: Iterable[EndpointT], now: float | None = None
    ) -> dict[EndpointT, bytes]:
        """Advance one 20 ms frame and compute N-1 mixes for each target."""
        active_frames: list[tuple[Hashable, bytes]] = []
        for (src_endpoint, _speaker), buf in self._buffers.items():
            frame = buf.pop(now=now)
            if frame is not None:
                active_frames.append((src_endpoint, frame))

        if not active_frames:
            return {}

        outputs: dict[EndpointT, bytes] = {}
        for target_endpoint in targets:
            sources = [
                pcm
                for src_endpoint, pcm in active_frames
                if src_endpoint != target_endpoint
            ]
            if sources:
                outputs[target_endpoint] = mix_pcm_frames(sources)
        return outputs


@dataclass
class VoiceSession:
    """Tracks an active bridged voice session and its mixer."""

    bridge_id: str
    rooms: set[RoomKey]
    joined: set[RoomKey] = field(default_factory=set)
    manual: bool = False
    mixer: VoiceRoomMixer = field(default_factory=VoiceRoomMixer)
    idle_handle: asyncio.TimerHandle | None = None
