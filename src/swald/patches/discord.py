from __future__ import annotations

import json
import logging
import struct
from typing import Any

import discord
from discord.webhook.async_ import (
    MISSING,
    AsyncWebhookAdapter,
    Webhook,
    async_context,
    handle_message_parameters,
)

logger = logging.getLogger(__name__)


async def patched_execute_webhook(
    self,
    webhook_id: int,
    token: str,
    *,
    session,
    proxy=None,
    proxy_auth=None,
    payload: dict[str, Any] | None = None,
    multipart: list[dict[str, Any]] | None = None,
    files=None,
    thread_id: int | None = None,
    thread_name: str | None = None,
    with_components: bool | None = None,
    wait: bool = False,
    message_reference: dict[str, Any] | None = None,
) -> Any:
    params = {"wait": str(wait).lower()}
    if thread_id:
        params["thread_id"] = thread_id

    if thread_name:
        if multipart:
            for p in multipart:
                if p.get("name") == "payload_json":
                    data = json.loads(p["value"])
                    data["thread_name"] = thread_name
                    p["value"] = json.dumps(data)
                    break
        else:
            if payload is None:
                payload = {}
            payload["thread_name"] = thread_name

    if message_reference is not None:
        if multipart:
            for p in multipart:
                if p.get("name") == "payload_json":
                    data = json.loads(p["value"])
                    data["message_reference"] = message_reference
                    p["value"] = json.dumps(data)
                    break
        else:
            if payload is None:
                payload = {}
            payload["message_reference"] = message_reference

    if with_components is not None:
        params["with_components"] = int(with_components)

    # Strip the "attachments" metadata array that discord.py auto-generates from the files
    if multipart:
        for p in multipart:
            if p.get("name") == "payload_json":
                data = json.loads(p["value"])
                data.pop("attachments", None)
                p["value"] = json.dumps(data)
    elif payload is not None:
        payload.pop("attachments", None)

    route = discord.http.Route(
        "POST",
        "/webhooks/{webhook_id}/{webhook_token}",
        webhook_id=webhook_id,
        webhook_token=token,
    )
    data = await self.request(
        route,
        session,
        payload=payload,
        proxy=proxy,
        proxy_auth=proxy_auth,
        multipart=multipart,
        files=files,
        params=params,
    )
    if isinstance(data, str):
        # Spacebar responds with e.g. "application/json; charset=utf-8", which py-cord's webhook request does not match
        try:
            parsed = json.loads(data)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            return parsed
        logger.warning(
            "Webhook %s returned an unparsable string response: %.200r",
            webhook_id,
            data,
        )
        return None
    return data


async def patched_send(
    self,
    content: str = MISSING,
    *,
    username: str = MISSING,
    avatar_url: Any = MISSING,
    tts: bool = False,
    ephemeral: bool = False,
    file=MISSING,
    files=MISSING,
    embed=MISSING,
    embeds=MISSING,
    allowed_mentions=MISSING,
    view=MISSING,
    poll=MISSING,
    thread=MISSING,
    thread_name: str | None = None,
    applied_tags=MISSING,
    wait: bool = False,
    delete_after: float | None = None,
    silent: bool = False,
    suppress_embeds: bool = False,
    message_reference: dict[str, Any] | None = None,
) -> Any:
    if self.token is None:
        raise ValueError("This webhook does not have a token associated with it")

    previous_mentions = getattr(self._state, "allowed_mentions", None)

    params = handle_message_parameters(
        content=content,
        username=username,
        avatar_url=avatar_url,
        tts=tts,
        ephemeral=ephemeral,
        file=file,
        files=files,
        embed=embed,
        embeds=embeds,
        view=view,
        poll=poll,
        applied_tags=applied_tags,
        allowed_mentions=allowed_mentions,
        previous_allowed_mentions=previous_mentions,
        thread_name=thread_name,
        silent=silent,
        suppress_embeds=suppress_embeds,
    )
    adapter = async_context.get()
    thread_id = None
    if thread is not MISSING:
        thread_id = thread.id

    data = await adapter.execute_webhook(
        self.id,
        self.token,
        session=self.session,
        proxy=self.proxy,
        proxy_auth=self.proxy_auth,
        payload=params.payload,
        multipart=params.multipart,
        files=params.files,
        thread_id=thread_id,
        wait=wait,
        with_components=False,
        message_reference=message_reference,
    )

    msg = None
    if wait:
        if data is not None:
            msg = self._create_message(data)
            if msg is not None and isinstance(data, dict) and data.get("channel_id"):
                msg._webhook_channel_id = str(data["channel_id"])
        else:
            msg = None

    if view and not view.is_finished():
        message_id_val = None if msg is None else msg.id
        view.message = None if msg is None else msg
        if self.parent and not view.parent:
            view.parent = self.parent
        if msg:
            view._refresh(msg.components)
        if view.is_dispatchable():
            self._state.store_view(view, message_id_val)

    return msg


def _apply_voice_patches() -> None:
    from discord import utils as discord_utils
    from discord.state import ConnectionState
    from discord.voice.client import VoiceClient
    from discord.voice.enums import OpCodes
    from discord.voice.gateway import VoiceWebSocket
    from discord.voice.state import VoiceConnectionState

    if getattr(VoiceClient, "_swald_voice_patched", False):
        return

    orig_parse_voice_state = ConnectionState.parse_voice_state_update

    def patched_parse_voice_state_update(self, data: dict[str, Any]) -> None:
        guild_id = discord_utils._get_as_snowflake(data, "guild_id")
        guild = self._get_guild(guild_id)
        user_id = int(data["user_id"])
        before_vs = guild._voice_states.get(user_id) if guild is not None else None
        before_ch_id = before_vs.channel.id if before_vs and before_vs.channel else None

        orig_parse_voice_state(self, data)

        if guild is not None:
            after_vs = guild._voice_states.get(user_id)
            after_ch_id = after_vs.channel.id if after_vs and after_vs.channel else None
            if before_ch_id != after_ch_id:
                self.dispatch(
                    "raw_voice_state_update",
                    guild,
                    user_id,
                    before_ch_id,
                    after_ch_id,
                    data,
                )

    def patched_remove_ssrc(self, *, user_id: int) -> None:
        ssrc = self._id_to_ssrc.pop(user_id, None)
        if ssrc:
            if self._reader:
                self._reader.speaking_timer.drop_ssrc(ssrc)
            self._ssrc_to_id.pop(ssrc, None)

    orig_execute = VoiceConnectionState.execute_dave_transition

    async def patched_execute_dave_transition(self, transition: int) -> None:
        session = self.dave_session
        pending = self.dave_pending_transition
        if (
            session is not None
            and hasattr(session, "execute_transition")
            and ((pending and transition == pending["transition_id"]) or transition == 0)
        ):
            session.execute_transition(transition)
        await orig_execute(self, transition)

    orig_recv_msg = VoiceWebSocket.received_message

    async def patched_received_message(self, msg: dict[str, Any]) -> None:
        state = self.state
        if (
            msg.get("op") == OpCodes.dave_prepare_transition
            and state.dave_session is not None
            and hasattr(state.dave_session, "prepare_transition")
        ):
            data = msg.get("d", {})
            state.dave_session.prepare_transition(
                data["transition_id"], data["protocol_version"]
            )
        await orig_recv_msg(self, msg)

    orig_recv_bin = VoiceWebSocket.received_binary_message

    async def patched_received_binary_message(self, msg: bytes) -> None:
        if len(msg) < 3:
            return
        op = msg[2]
        state = self.state
        session = state.dave_session
        if session is not None and op in (
            OpCodes.mls_commit_transition,
            OpCodes.mls_welcome,
        ):
            self.seq_ack = struct.unpack_from(">H", msg, 0)[0]
            transt_id = struct.unpack_from(">H", msg, 3)[0]
            try:
                if op == OpCodes.mls_commit_transition:
                    should_prepare = session.process_commit(msg[5:])
                else:
                    session.process_welcome(msg[5:])
                    should_prepare = True

                if should_prepare is not False and hasattr(
                    session, "prepare_transition"
                ):
                    session.prepare_transition(
                        transt_id, state.dave_protocol_version
                    )

                if transt_id == 0:
                    if hasattr(session, "execute_transition"):
                        session.execute_transition(0)
                else:
                    state.dave_pending_transition = {
                        "transition_id": transt_id,
                        "protocol_version": state.dave_protocol_version,
                    }
                    await self.send_dave_transition_ready(transt_id)
            except (ValueError, RuntimeError) as exc:
                logger.debug(
                    "Recovering DAVE session after MLS op %s error: %s", op, exc
                )
                await state.recover_dave_from_invalid_commit(transt_id)
            return

        await orig_recv_bin(self, msg)

    orig_send_audio_packet = VoiceClient.send_audio_packet

    def patched_send_audio_packet(
        self, data: bytes, *, encode: bool = True
    ) -> None:
        try:
            orig_send_audio_packet(self, data, encode=encode)
        except (ValueError, RuntimeError) as exc:
            if "Failed to encrypt" in str(exc) or "NotReady" in str(exc):
                logger.debug(
                    "Dropping outgoing Discord voice packet during DAVE transition: %s",
                    exc,
                )
                return
            raise

    ConnectionState.parse_voice_state_update = patched_parse_voice_state_update
    VoiceClient._remove_ssrc = patched_remove_ssrc
    VoiceClient.send_audio_packet = patched_send_audio_packet
    VoiceConnectionState.execute_dave_transition = patched_execute_dave_transition
    VoiceWebSocket.received_message = patched_received_message
    VoiceWebSocket.received_binary_message = patched_received_binary_message
    VoiceClient._swald_voice_patched = True


def apply():
    AsyncWebhookAdapter.execute_webhook = patched_execute_webhook
    Webhook.send = patched_send
    _apply_voice_patches()
