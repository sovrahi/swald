from __future__ import annotations

from multiprocessing import Queue

from swald.ipc import VoiceAudioFrame, VoiceStateUpdate


class VoiceAdapter:
    """Protocol-side voice interface (48 kHz, 16-bit LE, mono, 20 ms PCM)."""

    supports_voice: bool = False
    connection_id: str
    to_bridge: Queue

    async def join_voice(self, room_id: str) -> None:
        raise NotImplementedError

    async def leave_voice(self, room_id: str | None = None) -> None:
        raise NotImplementedError

    async def send_pcm(self, room_id: str, pcm: bytes) -> None:
        raise NotImplementedError

    def on_pcm(
        self, room_id: str, pcm: bytes, speaker_id: str = ""
    ) -> None:
        """Forward captured mono 48 kHz PCM from a protocol to the bridge."""
        self.to_bridge.put(
            VoiceAudioFrame(
                room_id=room_id,
                pcm=pcm,
                connection_id=self.connection_id,
                speaker_id=speaker_id,
            )
        )

    def emit_voice_state(
        self,
        room_id: str,
        *,
        human_count: int | None = None,
        user_id: str | None = None,
        joined: bool | None = None,
    ) -> None:
        """Notify the bridge when humans join or leave a voice channel."""
        self.to_bridge.put(
            VoiceStateUpdate(
                connection_id=self.connection_id,
                room_id=room_id,
                human_count=human_count,
                user_id=user_id,
                joined=joined,
            )
        )
