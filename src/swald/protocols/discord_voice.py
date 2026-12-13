from __future__ import annotations

import logging
import os
import struct
import threading
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Any

import davey
import discord
import nacl.secret
from discord.enums import SpeakingState
from discord.opus import OPUS_SILENCE
from nacl.exceptions import CryptoError

from swald.voice import (
    VOICE_FRAME_BYTES,
    mono_to_stereo,
    stereo_to_mono,
)

logger = logging.getLogger(__name__)

STEREO_FRAME_BYTES = VOICE_FRAME_BYTES * 2  # 3840 bytes (48 kHz, 16-bit, stereo, 20 ms)
STEREO_SILENCE_FRAME = b"\x00" * STEREO_FRAME_BYTES
RTP_PAYLOAD_VOICE = 120
DEFAULT_OUTGOING_MAX_FRAMES = 20
DEFAULT_OUTGOING_PREBUFFER_FRAMES = 2  # 40 ms anti-jitter cushion on resume
DEFAULT_IDLE_PAUSE_TICKS = 10  # 200 ms of empty queue -> pause speaking


def ensure_opus_loaded() -> None:
    """Load libopus via py-cord, falling back to LD_LIBRARY_PATH/direct sonames """
    if discord.opus.is_loaded():
        return
    if discord.opus._load_default():
        return

    candidates: list[str] = []
    for env_var in ("OPUS_LIBRARY", "LIBOPUS_PATH"):
        val = os.environ.get(env_var, "").strip()
        if val:
            candidates.append(val)

    lib_names = ("libopus.so.0", "libopus.so", "libopus.0.dylib", "opus")
    ld_paths = os.environ.get("LD_LIBRARY_PATH", "")
    for directory in ld_paths.split(os.pathsep):
        directory = directory.strip()
        if not directory:
            continue
        for name in lib_names:
            candidate = Path(directory) / name
            if candidate.exists():
                candidates.append(str(candidate))
    candidates.extend(lib_names)

    for candidate in candidates:
        try:
            discord.opus.load_opus(candidate)
            if discord.opus.is_loaded():
                logger.info("Loaded libopus from %s", candidate)
                return
        except OSError:
            continue

    raise discord.opus.OpusNotLoaded()


def make_transport_box(mode: str, secret_key: bytes) -> Any:
    if mode.startswith("aead"):
        return nacl.secret.Aead(secret_key)
    return nacl.secret.SecretBox(secret_key)


def decrypt_rtp_payload(
    packet_data: bytes,
    mode: str,
    box: Any,
) -> tuple[int, bytes] | None:
    """Decrypt a Discord voice UDP RTP packet and strip any RTP header extension.

    Returns ``(ssrc, media_payload)`` for voice RTP packets, or ``None`` for
    RTCP, IP discovery, or non-voice packets.
    """
    if len(packet_data) < 12:
        return None

    # IP discovery response packet
    if len(packet_data) == 74 and packet_data[1] == 0x02:
        return None

    first = packet_data[0]
    if (first >> 6) != 2:
        return None

    second = packet_data[1]
    # RTCP packet types 200..204
    if 200 <= second <= 204:
        return None

    if (second & 0x7F) != RTP_PAYLOAD_VOICE:
        return None

    padding = bool(first & 0x20)
    extended = bool(first & 0x10)
    cc = first & 0x0F
    ssrc = struct.unpack_from(">I", packet_data, 8)[0]

    if mode == "aead_xchacha20_poly1305_rtpsize":
        aad_end = 12 + 4 * cc + (4 if extended else 0)
        if len(packet_data) <= aad_end + 4:
            return None
        aad = packet_data[:aad_end]
        ciphertext = packet_data[aad_end:-4]
        nonce = packet_data[-4:] + b"\x00" * 20
        plaintext = box.decrypt(ciphertext, aad, nonce)
        if extended:
            ext_words = struct.unpack_from(">H", aad, aad_end - 2)[0]
            ext_body_len = ext_words * 4
            if ext_body_len > len(plaintext):
                return None
            payload = plaintext[ext_body_len:]
        else:
            payload = plaintext
    elif mode in (
        "xsalsa20_poly1305",
        "xsalsa20_poly1305_suffix",
        "xsalsa20_poly1305_lite",
    ):
        header_end = 12 + 4 * cc
        if len(packet_data) <= header_end:
            return None
        header = packet_data[:12]
        body = packet_data[header_end:]
        if mode == "xsalsa20_poly1305":
            nonce = header + b"\x00" * 12
            ciphertext = body
        elif mode == "xsalsa20_poly1305_suffix":
            if len(body) <= 24:
                return None
            nonce = body[-24:]
            ciphertext = body[:-24]
        else:
            if len(body) <= 4:
                return None
            nonce = body[-4:] + b"\x00" * 20
            ciphertext = body[:-4]
        plaintext = box.decrypt(ciphertext, nonce)
        if extended:
            if len(plaintext) < 4:
                return None
            ext_words = struct.unpack_from(">H", plaintext, 2)[0]
            ext_total = 4 + ext_words * 4
            if ext_total > len(plaintext):
                return None
            payload = plaintext[ext_total:]
        else:
            payload = plaintext
    else:
        raise NotImplementedError(f"Unsupported Discord voice mode: {mode}")

    if padding and payload:
        pad_len = payload[-1]
        if 0 < pad_len <= len(payload):
            payload = payload[:-pad_len]

    return ssrc, payload


class PCMQueueAudioSource(discord.AudioSource):
    """Pull-based stereo 48 kHz PCM AudioSource backed by a bounded queue."""

    def __init__(
        self,
        *,
        max_frames: int = DEFAULT_OUTGOING_MAX_FRAMES,
        prebuffer_frames: int = DEFAULT_OUTGOING_PREBUFFER_FRAMES,
        idle_pause_ticks: int = DEFAULT_IDLE_PAUSE_TICKS,
        on_idle: Callable[[], None] | None = None,
    ) -> None:
        self._frames: deque[bytes] = deque(maxlen=max_frames)
        self._lock = threading.Lock()
        self._closed = False
        self._empty_ticks = 0
        self._prebuffer_frames = max(1, prebuffer_frames)
        self._idle_pause_ticks = idle_pause_ticks
        self._on_idle = on_idle

    def push_mono(self, pcm_mono: bytes) -> int:
        stereo = mono_to_stereo(pcm_mono)
        if len(stereo) < STEREO_FRAME_BYTES:
            stereo = stereo + b"\x00" * (STEREO_FRAME_BYTES - len(stereo))
        elif len(stereo) > STEREO_FRAME_BYTES:
            stereo = stereo[:STEREO_FRAME_BYTES]
        with self._lock:
            if not self._closed:
                self._frames.append(stereo)
                self._empty_ticks = 0
            return len(self._frames)

    @property
    def prebuffer_frames(self) -> int:
        return self._prebuffer_frames

    @property
    def closed(self) -> bool:
        return self._closed

    def read(self) -> bytes:
        should_pause = False
        with self._lock:
            if self._closed:
                return b""
            if self._frames:
                self._empty_ticks = 0
                return self._frames.popleft()
            self._empty_ticks += 1
            if (
                self._on_idle is not None
                and self._empty_ticks == self._idle_pause_ticks
            ):
                should_pause = True

        if should_pause and self._on_idle is not None:
            self._on_idle()
        return STEREO_SILENCE_FRAME

    def is_opus(self) -> bool:
        return False

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._frames.clear()

    def cleanup(self) -> None:
        self.close()


class DiscordAudioReceiver:
    """Decrypts incoming Discord RTP + DAVE packets and decodes Opus to mono PCM."""

    def __init__(
        self,
        vc: discord.VoiceClient,
        room_id: str,
        on_pcm: Callable[[str, bytes, str], None],
        *,
        bot_user_id: int | None = None,
    ) -> None:
        self.vc = vc
        self.room_id = room_id
        self.on_pcm = on_pcm
        self.bot_user_id = bot_user_id

        self._lock = threading.Lock()
        self._decoders: dict[int, discord.opus.Decoder] = {}
        self._box: Any = None
        self._box_key: tuple[str, bytes] | None = None
        self._active = False

        # Diagnostic counters
        self.packets_received = 0
        self.packets_decrypted = 0
        self.dave_decrypted = 0
        self.dave_errors = 0
        self.opus_errors = 0
        self.frames_emitted = 0
        self._logged_rx = False
        self._logged_missing_uid = False

    def start(self) -> None:
        if self._active:
            return
        ensure_opus_loaded()
        self.vc._connection.add_socket_listener(self._on_udp_packet)
        self._active = True

    def stop(self) -> None:
        if not self._active:
            return
        self._active = False
        try:
            self.vc._connection.remove_socket_listener(self._on_udp_packet)
        except Exception:
            logger.debug("Error removing Discord socket listener", exc_info=True)
        with self._lock:
            self._decoders.clear()

    def _get_box(self, mode: str, secret_key: bytes) -> Any:
        key = (mode, secret_key)
        if self._box is None or self._box_key != key:
            self._box = make_transport_box(mode, secret_key)
            self._box_key = key
        return self._box

    def _get_decoder(self, ssrc: int) -> discord.opus.Decoder:
        with self._lock:
            decoder = self._decoders.get(ssrc)
            if decoder is None:
                decoder = discord.opus.Decoder()
                self._decoders[ssrc] = decoder
            return decoder

    def _on_udp_packet(self, packet_data: bytes) -> None:
        if not self._active:
            return
        state = self.vc._connection
        mode = state.mode
        secret_key = state.secret_key
        if not mode or not secret_key:
            return

        self.packets_received += 1
        try:
            box = self._get_box(mode, bytes(secret_key))
            parsed = decrypt_rtp_payload(packet_data, mode, box)
        except CryptoError:
            logger.debug("CryptoError decrypting Discord RTP packet")
            return
        except Exception:
            logger.debug("Failed to parse/decrypt Discord UDP packet", exc_info=True)
            return

        if parsed is None:
            return
        ssrc, payload = parsed
        self.packets_decrypted += 1

        # Loopback protection
        if ssrc == state.ssrc:
            return
        uid = state.ssrc_user_map.get(ssrc)
        if self.bot_user_id is not None and uid == self.bot_user_id:
            return

        if not payload or payload == OPUS_SILENCE:
            return

        # DAVE E2EE decryption happens BEFORE Opus decoding
        dave = state.dave_session
        if dave is not None and state.dave_protocol_version > 0:
            if not dave.ready:
                return
            if uid is None:
                if not self._logged_missing_uid:
                    self._logged_missing_uid = True
                    logger.warning(
                        "Dropping Discord voice packet for unmapped ssrc=%s in room=%s (ssrc_user_map=%s)",
                        ssrc,
                        self.room_id,
                        state.ssrc_user_map,
                    )
                return
            try:
                payload = dave.decrypt(uid, davey.MediaType.audio, payload)
                self.dave_decrypted += 1
            except (ValueError, RuntimeError) as exc:
                if not dave.can_passthrough(uid):
                    self.dave_errors += 1
                    if self.dave_errors == 1 or self.dave_errors % 100 == 0:
                        logger.warning(
                            "DAVE decrypt failed (#%d) for uid=%s ssrc=%s in room=%s: %s",
                            self.dave_errors,
                            uid,
                            ssrc,
                            self.room_id,
                            exc,
                        )
                    return

        try:
            decoder = self._get_decoder(ssrc)
            pcm_stereo = decoder.decode(payload, fec=False)
        except (discord.opus.OpusError, ValueError) as exc:
            self.opus_errors += 1
            if self.opus_errors == 1 or self.opus_errors % 100 == 0:
                logger.warning(
                    "Opus decode failed (#%d) for ssrc=%s in room=%s: %s",
                    self.opus_errors,
                    ssrc,
                    self.room_id,
                    exc,
                )
            return

        if not pcm_stereo:
            return

        pcm_mono = stereo_to_mono(pcm_stereo)
        speaker_id = str(uid) if uid is not None else f"ssrc:{ssrc}"
        self.frames_emitted += 1
        if not self._logged_rx:
            self._logged_rx = True
            logger.info(
                "First Discord PCM frame decoded in room=%s from speaker=%s (dave=%s)",
                self.room_id,
                speaker_id,
                bool(dave and dave.ready and state.dave_protocol_version > 0),
            )
        self.on_pcm(self.room_id, pcm_mono, speaker_id)


class DiscordVoiceConnection:
    """Manages bidirectional PCM send + receive on one Discord VoiceClient."""

    def __init__(
        self,
        vc: discord.VoiceClient,
        room_id: str,
        on_pcm: Callable[[str, bytes, str], None],
        *,
        bot_user_id: int | None = None,
    ) -> None:
        self.vc = vc
        self.room_id = room_id
        self._stopped = False
        self.source = PCMQueueAudioSource(on_idle=self._on_playback_idle)
        self.receiver = DiscordAudioReceiver(
            vc,
            room_id,
            on_pcm,
            bot_user_id=bot_user_id,
        )

    def _on_playback_idle(self) -> None:
        if self.vc.is_playing() and not self.vc.is_paused():
            self.vc.pause()

    async def start(self) -> None:
        ensure_opus_loaded()
        self.receiver.start()
        # Send an initial speaking/silence burst so Discord starts forwarding
        # incoming RTP audio packets to this voice client.
        if self.vc.is_connected() and self.vc.ws:
            try:
                await self.vc.ws.speak(SpeakingState.voice)
                for _ in range(5):
                    self.vc.send_audio_packet(OPUS_SILENCE, encode=False)
                await self.vc.ws.speak(SpeakingState.none)
            except Exception:
                logger.debug(
                    "Initial silence pinhole burst failed for room %s",
                    self.room_id,
                    exc_info=True,
                )

    def push_pcm(self, pcm_mono: bytes) -> None:
        if self._stopped or not self.vc.is_connected():
            return
        if self.source.closed:
            self.source = PCMQueueAudioSource(on_idle=self._on_playback_idle)
        queued = self.source.push_mono(pcm_mono)
        if self.vc.is_paused():
            if queued >= self.source.prebuffer_frames:
                self.vc.resume()
        elif not self.vc.is_playing() and queued >= self.source.prebuffer_frames:
            logger.info("Starting Discord voice playback in room=%s", self.room_id)
            self.vc.play(self.source)

    async def stop(self) -> None:
        self._stopped = True
        self.receiver.stop()
        self.source.close()
        if self.vc.is_playing() or self.vc.is_paused():
            self.vc.stop()
        if self.vc.is_connected():
            await self.vc.disconnect(force=True)
