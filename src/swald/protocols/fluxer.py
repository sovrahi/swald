import asyncio
import io
import logging
import re
from multiprocessing import Queue
from typing import Any

import aiohttp
import fluxer

from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    ChannelKind,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    ThreadCreated,
    ThreadDeleted,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)
from swald.patches.fluxer import THREAD_TYPES
from swald.patches.fluxer import Channel as FluxerChannel
from swald.mentions import (
    extract_discord_mentions,
    neutralize_everyone,
    resolve_discord_target_mentions,
    transform_outside_code,
)
from swald.protocols.commands import CommandHandler
from swald.protocols.livekit_voice import LiveKitVoiceConnection
from swald.protocols.voice import VoiceAdapter
from swald.recent import RecentIds

logger = logging.getLogger(__name__)


class FluxerProtocol(CommandHandler, VoiceAdapter):
    PLATFORM_MAX_ATTACHMENT = 500 * 1024 * 1024
    supports_voice = True

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024,
                 url: str | None = None):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = min(max_attachment_bridge, self.PLATFORM_MAX_ATTACHMENT)

        # TODO: Replace GUILD_MEMBERS intent with targeted member query + TTL cache
        bot_kwargs = {
            "command_prefix": "!",
            "intents": fluxer.Intents.default() | fluxer.Intents.MESSAGE_CONTENT | fluxer.Intents.GUILD_MEMBERS,
        }
        if url:
            bot_kwargs["api_url"] = url
        self.bot = fluxer.Bot(**bot_kwargs)
        self._webhooks: dict[str, fluxer.Webhook] = {}
        self._webhook_user_ids: set[int] = set()
        self._perm_warns: dict[tuple[str, str], float] = {}
        self._sent_message_ids = RecentIds()
        self._ready_event = asyncio.Event()
        self._voice_links: dict[str, tuple[Any, LiveKitVoiceConnection]] = {}
        self._guild_voice_rooms: dict[int, str] = {}
        self._user_voice_channel: dict[int, tuple[int, int]] = {}
        self._known_bot_ids: set[int] = set()

        self.bot.event(self.on_ready)
        self.bot.event(self.on_guild_join)
        self.bot.event(self.on_message)
        self.bot.event(self.on_message_delete)
        self.bot.event(self.on_message_edit)
        self.bot.event(self.on_typing_start)
        self.bot.event(self.on_thread_create)
        self.bot.event(self.on_thread_delete)
        self.bot.event(self.on_voice_state_update)

    async def on_ready(self):
        bot_id = self.bot.user.id
        self._known_bot_ids.add(bot_id)
        self._ready_event.set()
        logger.info("Connected to Fluxer")
        logger.info(
            f"Invite: https://web.canary.fluxer.app/oauth2/authorize"
            f"?client_id={bot_id}&scope=bot&permissions=8831554465295680"
        )
        for guild in self.bot.guilds:
            self._sync_guild_voice_states(guild.id)

    async def on_guild_join(self, guild) -> None:
        self._sync_guild_voice_states(guild.id)

    def _sync_guild_voice_states(self, guild_id: int) -> None:
        channel_counts: dict[int, int] = {}
        for vs in self.bot.get_guild_voice_states(guild_id):
            if vs.channel_id is None:
                continue
            self._user_voice_channel[vs.user_id] = (guild_id, vs.channel_id)
            if self._is_bot_voice_state(vs):
                continue
            channel_counts[vs.channel_id] = channel_counts.get(vs.channel_id, 0) + 1
        for channel_id, humans in channel_counts.items():
            if humans > 0:
                self.emit_voice_state(str(channel_id), human_count=humans)

    async def list_channels(self) -> list[ChannelInfo]:
        channels = []
        for guild in self.bot.guilds:
            guild_channels = {
                ch.id: ch for ch in self.bot.guild_channels(guild.id)
            }
            for channel in guild_channels.values():
                if channel.is_voice_channel:
                    kind: ChannelKind = "voice"
                elif channel.type in (
                    fluxer.ChannelType.GUILD_TEXT,
                    fluxer.ChannelType.GUILD_ANNOUNCEMENT,
                ) or channel.is_thread:
                    kind = "text"
                else:
                    continue
                category = None
                if channel.parent_id and channel.parent_id in guild_channels:
                    category = guild_channels[channel.parent_id].name
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=category,
                    guild=guild.name,
                    kind=kind,
                ))
        return channels

    def _channel_kind(self, room_id: str) -> ChannelKind:
        try:
            channel = self.bot.get_channel(int(room_id))
        except ValueError:
            return "text"
        if channel is not None and channel.is_voice_channel:
            return "voice"
        return "text"

    def _channel_exists(self, room_id: str) -> bool:
        try:
            return self.bot.get_channel(int(room_id)) is not None
        except ValueError:
            return False

    def _author_voice_channel_id(self, message) -> str | None:
        guild = getattr(message, "guild", None)
        author = getattr(message, "author", None)
        if guild is None or author is None:
            return None
        vs = self.bot.get_voice_state(guild.id, author.id)
        if vs is not None and vs.channel_id is not None:
            return str(vs.channel_id)
        return None

    def _is_bot_voice_state(self, vs) -> bool:
        uid = vs.user_id
        if self.bot.user is not None and uid == self.bot.user.id:
            return True
        if uid in self._known_bot_ids or uid in self._webhook_user_ids:
            return True
        member = getattr(vs, "member", None)
        member_user = getattr(member, "user", None)
        if member_user is not None and getattr(member_user, "bot", False):
            self._known_bot_ids.add(uid)
            return True
        return False

    def _count_humans(self, guild_id: int, channel_id: int) -> int:
        count = 0
        for vs in self.bot.get_guild_voice_states(guild_id):
            if vs.channel_id == channel_id and not self._is_bot_voice_state(vs):
                count += 1
        return count

    async def on_voice_state_update(self, voice_state: fluxer.VoiceState) -> None:
        uid = voice_state.user_id
        guild_id = voice_state.guild_id
        channel_id = voice_state.channel_id
        prev = self._user_voice_channel.get(uid)

        if guild_id is not None and channel_id is not None:
            self._user_voice_channel[uid] = (guild_id, channel_id)
        else:
            self._user_voice_channel.pop(uid, None)

        if self._is_bot_voice_state(voice_state):
            if (
                self.bot.user is not None
                and uid == self.bot.user.id
                and channel_id is None
                and guild_id is not None
            ):
                active_room = self._guild_voice_rooms.pop(guild_id, None)
                if active_room is not None:
                    entry = self._voice_links.pop(active_room, None)
                    if entry is not None:
                        _vc, link = entry
                        await link.stop()
            return

        if prev is not None and prev != (guild_id, channel_id):
            old_guild_id, old_channel_id = prev
            self.emit_voice_state(
                str(old_channel_id),
                human_count=self._count_humans(old_guild_id, old_channel_id),
                user_id=str(uid),
                joined=False,
            )

        if (
            guild_id is not None
            and channel_id is not None
            and prev != (guild_id, channel_id)
        ):
            self.emit_voice_state(
                str(channel_id),
                human_count=self._count_humans(guild_id, channel_id),
                user_id=str(uid),
                joined=True,
            )

    async def join_voice(self, room_id: str) -> None:
        if not self._ready_event.is_set() and getattr(self.bot, "user", None) is None:
            try:
                await asyncio.wait_for(self._ready_event.wait(), timeout=15.0)
            except TimeoutError:
                pass

        existing = self._voice_links.get(room_id)
        if existing is not None and existing[0].is_connected:
            return

        try:
            channel_int = int(room_id)
        except ValueError:
            logger.warning(f"[{self.connection_id}] Invalid Fluxer voice channel ID: {room_id}")
            return

        channel = self.bot.get_channel(channel_int)
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except (fluxer.NotFound, fluxer.Forbidden, fluxer.HTTPException):
                logger.warning(
                    f"[{self.connection_id}] Cannot join voice: channel {room_id} not found"
                )
                return

        if not channel.is_voice_channel or channel.guild_id is None:
            logger.warning(
                f"[{self.connection_id}] Cannot join voice: channel {room_id} is not a guild voice channel"
            )
            return

        guild_id = channel.guild_id
        prev_room_id = self._guild_voice_rooms.get(guild_id)
        if prev_room_id is not None and prev_room_id != room_id:
            logger.warning(
                f"[{self.connection_id}] Already connected to voice channel "
                f"{prev_room_id} in guild {guild_id}; leaving before joining {room_id}"
            )
            await self.leave_voice(prev_room_id)

        try:
            vc = await self.bot.join_voice(guild_id, channel.id)
        except fluxer.Forbidden as exc:
            await self._warn_perm(
                room_id,
                "Connect / Speak",
                "join this voice channel",
                exc,
                channel=channel,
            )
            return
        except fluxer.HTTPException as exc:
            if getattr(exc, "status", None) == 403 or getattr(exc, "code", None) == 50013:
                await self._warn_perm(
                    room_id,
                    "Connect / Speak",
                    "join this voice channel",
                    exc,
                    channel=channel,
                )
                return
            raise
        except TimeoutError:
            if hasattr(self.bot, "_pending_voice"):
                self.bot._pending_voice.pop(guild_id, None)
            logger.warning(
                f"[{self.connection_id}] Timeout connecting to Fluxer voice channel {room_id}"
            )
            return

        room = getattr(vc, "room", None) or getattr(vc, "_room", None)
        if room is None:
            logger.warning(
                f"[{self.connection_id}] Fluxer VoiceClient has no LiveKit Room for {room_id}"
            )
            await vc.disconnect()
            return

        bot_id = str(self.bot.user.id) if self.bot.user is not None else None
        link = LiveKitVoiceConnection(
            room,
            room_id,
            self.on_pcm,
            bot_identity=bot_id,
            disconnect_on_stop=False,
        )
        await link.start(publish=True)
        self._voice_links[room_id] = (vc, link)
        self._guild_voice_rooms[guild_id] = room_id
        self.emit_voice_state(
            room_id, human_count=self._count_humans(guild_id, channel.id)
        )
        logger.info(
            f"[{self.connection_id}] Joined Fluxer voice channel "
            f"#{channel.name} ({room_id})"
        )

    async def leave_voice(self, room_id: str | None = None) -> None:
        if room_id is None:
            for rid in list(self._voice_links):
                await self.leave_voice(rid)
            return

        entry = self._voice_links.pop(room_id, None)
        if entry is None:
            return
        vc, link = entry
        guild_id = getattr(vc, "guild_id", None)
        if guild_id is not None and self._guild_voice_rooms.get(guild_id) == room_id:
            self._guild_voice_rooms.pop(guild_id, None)
        await link.stop()
        try:
            await vc.disconnect()
        except Exception:
            logger.debug(
                f"[{self.connection_id}] Error disconnecting Fluxer VoiceClient {room_id}",
                exc_info=True,
            )
        logger.info(f"[{self.connection_id}] Left Fluxer voice channel {room_id}")

    async def send_pcm(self, room_id: str, pcm: bytes) -> None:
        entry = self._voice_links.get(room_id)
        if entry is not None:
            await entry[1].push_pcm(pcm)

    async def _check_admin(self, message) -> bool:
        if not hasattr(message, "guild") or not message.guild:
            return False
        if message.author.id == message.guild.owner_id:
            return True
        try:
            member = await message.guild.fetch_member(message.author.id)
            roles = await message.guild.fetch_roles()
            role_perms = 0
            member_role_ids = set(member.roles)
            for role in roles:
                if role.id == message.guild.id or role.id in member_role_ids:
                    role_perms |= role.permissions
            return bool(role_perms & int(fluxer.Permissions.ADMINISTRATOR))
        except (fluxer.NotFound, fluxer.Forbidden):
            return False

    async def _member_can_ping_everyone(self, guild, user_id) -> bool:
        if guild is None:
            return False
        if user_id == guild.owner_id:
            return True
        try:
            member = await guild.fetch_member(user_id)
            roles = await guild.fetch_roles()
        except (fluxer.NotFound, fluxer.Forbidden, fluxer.HTTPException):
            return False
        role_perms = 0
        member_role_ids = set(member.roles)
        for role in roles:
            if role.id == guild.id or role.id in member_role_ids:
                role_perms |= role.permissions or 0
        needed = int(fluxer.Permissions.MENTION_EVERYONE) | int(
            fluxer.Permissions.ADMINISTRATOR
        )
        return bool(role_perms & needed)

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except (fluxer.Forbidden, fluxer.HTTPException):
            return False

    def message_parsing(self, content: str) -> str:
        return transform_outside_code(
            content,
            lambda seg: re.sub(
                r"<a?:(\w+):(\d+)>",
                lambda match: (
                    f"[{match.group(1)}](https://fluxerusercontent.com/emojis/{match.group(2)}.webp?size=32)"
                ),
                seg,
            ),
        )

    def _extract_outgoing(self, content: str, message=None) -> tuple[str, dict[str, str]]:
        content = self.message_parsing(content)
        return extract_discord_mentions(content, message, self.bot)

    async def on_typing_start(self, data):
        if int(data["user_id"]) in self._webhook_user_ids | {self.bot.user.id}:
            return
        self.to_bridge.put(TypingReceived(
            connection_id=self.connection_id,
            room_id=str(data["channel_id"]),
        ))

    async def send_typing(self, room_id):
        channel = await self.bot.fetch_channel(int(room_id))
        if not channel:
            return
        await channel.trigger_typing()

    async def on_message_edit(self, message):
        if message.id in self._sent_message_ids:
            return
        if message.author.bot or message.author.id in self._webhook_user_ids:
            return
        parsed_content, channel_mentions = self._extract_outgoing(message.content, message)
        self.to_bridge.put(MessageEdited(
            connection_id=self.connection_id,
            message_id=str(message.id),
            content=parsed_content,
            channel_mentions=channel_mentions,
        ))

    async def on_thread_create(self, channel, newly_created: bool = False):
        logger.info(
            f"[{self.connection_id}] Thread created: "
            f"{channel.name} ({channel.id}) in {channel.parent_id}"
        )
        if not newly_created:
            return
        parent = self.bot.get_channel(int(channel.parent_id or 0))
        if parent is None or not parent.is_forum:
            return
        await asyncio.sleep(1)
        first_message = None
        try:
            messages = await channel.fetch_messages(limit=1)
        except Exception:
            logger.warning(
                f"[{self.connection_id}] Could not fetch first message "
                f"of new forum post {channel.id}"
            )
            messages = []
        if messages:
            msg = messages[0]
            first_message = MessagePayload(
                id=str(msg.id),
                user=UserPayload(
                    id=str(msg.author.id),
                    name=msg.author.username,
                    avatar_url=msg.author.avatar_url,
                ),
                reference=None,
                content=self.message_parsing(msg.content),
                attachments=[
                    AttachmentPayload(
                        id=str(a.id),
                        filename=a.filename,
                        url=a.url,
                        size=a.size,
                    )
                    for a in msg.attachments
                ],
                room_id=str(channel.id),
                connection_id=self.connection_id,
            )
        self.to_bridge.put(ThreadCreated(
            connection_id=self.connection_id,
            thread_id=str(channel.id),
            name=channel.name or "forum post",
            parent_room_id=str(channel.parent_id),
            newly_created=True,
            first_message=first_message,
        ))

    async def on_thread_delete(self, data):
        self.to_bridge.put(ThreadDeleted(
            connection_id=self.connection_id,
            thread_id=str(data["id"]),
        ))

    async def create_thread(self, room_id: str, name: str, message) -> tuple[str, str | None] | None:
        """Create a forum post (or a thread) in a room.

        Returns (thread_id, first_message_id); first_message_id is set when
        the first message was embedded into the post.
        """
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except fluxer.NotFound:
                raise ValueError(f"Channel {room_id} not found")

        content_parts = []
        if message is not None:
            if message.content:
                content_parts.append(message.content)
            for a in message.attachments:
                content_parts.append(f"{a.filename}: {a.url}")
        content = "\n".join(content_parts)

        if channel.is_forum:
            payload = {
                "name": (name or "forum post")[:100],
                "message": {"content": content or name or "forum post"},
            }
            data = await self.bot._http.start_thread(channel.id, payload)
            thread_id = data["id"]
            first_message_id = (data.get("message") or {}).get("id")
            self.bot._channels[int(thread_id)] = FluxerChannel.from_data(
                {**data, "type": 11, "guild_id": str(channel.guild_id),
                 "parent_id": str(channel.id)},
                self.bot._http,
            )
            return thread_id, first_message_id

        if channel.type in (fluxer.ChannelType.GUILD_TEXT,
                            fluxer.ChannelType.GUILD_ANNOUNCEMENT):
            data = await self.bot._http.start_thread(
                channel.id, {"name": (name or "thread")[:100], "type": 11}
            )
            self.bot._channels[int(data["id"])] = FluxerChannel.from_data(
                {**data, "guild_id": str(channel.guild_id),
                 "parent_id": str(channel.id)},
                self.bot._http,
            )
            return data["id"], None

        return None

    async def _resolve_target_channel(self, room_id: str):
        channel = self.bot.get_channel(int(room_id)) if str(room_id).isdigit() else None
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except Exception:
                return None
        return channel

    async def edit_message(self, room_id, message_id, content):
        try:
            webhook, thread_id = await self._resolve_webhook(room_id)
        except fluxer.Forbidden as e:
            await self._warn_webhook_perm(room_id, e)
            raise
        channel = await self._resolve_target_channel(room_id)
        if channel is not None:
            content, _ = resolve_discord_target_mentions(content, channel)
        await webhook.edit_message(
            int(message_id), content=content, thread_id=thread_id
        )

    async def on_message_delete(self, data):
        self.to_bridge.put(MessageDeleted(
            connection_id=self.connection_id,
            message_id=str(data["id"]),
        ))

    async def delete_message(self, room_id: str, message_id: str):
        await self.bot.delete_message(int(room_id), int(message_id))

    async def on_message(self, message):
        if message.author.bot or message.author.id in self._webhook_user_ids:
            self._sent_message_ids.add(message.id)
            self.to_bridge.put(WebhookMessageReceived(
                connection_id=self.connection_id,
                message=MessagePayload(
                    id=str(message.id),
                    user=UserPayload(
                        id=str(message.author.id),
                        name=message.author.username,
                        avatar_url=message.author.avatar_url,
                    ),
                    reference=None,
                    content=self.message_parsing(message.content),
                    attachments=[],
                    room_id=str(message.channel_id),
                    connection_id=self.connection_id,
                ),
            ))
            return

        if (self.is_command(message.content)
                and await self._handle_command(message)):
            return

        reference = None
        if message.referenced_message:
            reference = MessageReferencePayload(
                connection_id=self.connection_id,
                room_id=str(message.channel_id),
                message_id=str(message.referenced_message.id),
            )

        parsed_content, channel_mentions = self._extract_outgoing(message.content, message)
        guild = getattr(message, "guild", None)
        if guild is None:
            guild_id = getattr(message, "guild_id", None)
            guild = self.bot.get_guild(guild_id) if guild_id else None
        pings_everyone = (
            "@everyone" in (message.content or "")
            and await self._member_can_ping_everyone(guild, message.author.id)
        )
        self.to_bridge.put(MessageReceived(
            connection_id=self.connection_id,
            message=MessagePayload(
                id=str(message.id),
                user=UserPayload(
                    id=str(message.author.id),
                    name=message.author.username,
                    avatar_url=message.author.avatar_url,
                ),
                reference=reference,
                content=parsed_content,
                attachments=[
                    AttachmentPayload(
                        id=str(a.id),
                        filename=a.filename,
                        url=a.url,
                        size=a.size,
                    )
                    for a in message.attachments
                ],
                room_id=str(message.channel_id),
                connection_id=self.connection_id,
                channel_mentions=channel_mentions,
                pings_everyone=pings_everyone,
            ),
        ))

    async def _get_webhook(self, channel_id: str) -> fluxer.Webhook | None:
        if channel_id in self._webhooks:
            return self._webhooks[channel_id]
        webhooks = await self.bot.fetch_channel_webhooks(channel_id)
        for wh in webhooks:
            if wh.user.id == self.bot.user.id:
                self._webhooks[channel_id] = wh
                self._webhook_user_ids.add(wh.user.id)
                return wh
        wh = await self.bot.create_webhook(channel_id, name="swald")
        self._webhooks[channel_id] = wh
        self._webhook_user_ids.add(wh.user.id)
        return wh

    async def _resolve_webhook(self, room_id: str) -> tuple[fluxer.Webhook, int | str | None]:
        """Return the webhook to use for a room, plus the thread_id to post in. """
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except fluxer.NotFound:
                raise ValueError(f"Channel {room_id} not found")
        if channel.is_thread:
            webhook = await self._get_webhook(str(channel.parent_id))
            return webhook, channel.id
        webhook = await self._get_webhook(str(channel.id))
        return webhook, None

    async def _warn_perm(
        self,
        channel_id: int | str,
        perm_name: str,
        action_desc: str,
        exc: Exception | None = None,
        *,
        channel: Any = None,
    ) -> None:
        """Tell the Fluxer channel why an action failed."""
        if not self._should_warn_perm(str(channel_id), perm_name):
            return
        if channel is None:
            try:
                channel = self.bot.get_channel(int(channel_id))
            except ValueError:
                channel = None
        detail = f": {exc}" if exc is not None else ""
        logger.warning(
            f"[{self.connection_id}] Missing {perm_name} in channel "
            f"{channel_id}{detail}"
        )
        direct_msg = (
            f"!! **swald** cannot {action_desc} here: "
            f"I need the **{perm_name}** permission in this channel. "
            "Ask a server admin to grant it."
        )
        if channel is not None and hasattr(channel, "send"):
            try:
                await channel.send(direct_msg)
                return
            except (fluxer.HTTPException, AttributeError):
                pass

        guild_id = getattr(channel, "guild_id", None) if channel is not None else None
        if guild_id is None or not hasattr(self.bot, "guild_channels"):
            return
        fallback_msg = (
            f"!! **swald** cannot {action_desc} in <#{channel_id}>: "
            f"I need the **{perm_name}** permission there. "
            "Ask a server admin to grant it."
        )
        for ch in self.bot.guild_channels(guild_id):
            if str(ch.id) == str(channel_id):
                continue
            if ch.type in (
                fluxer.ChannelType.GUILD_TEXT,
                fluxer.ChannelType.GUILD_ANNOUNCEMENT,
            ):
                try:
                    await ch.send(fallback_msg)
                    return
                except fluxer.HTTPException:
                    continue

    async def _warn_webhook_perm(self, channel_id: int | str, exc: Exception):
        """Tell the channel why messages are not relayed."""
        await self._warn_perm(
            channel_id,
            "Manage Webhooks",
            "relay messages from other platforms",
            exc,
        )

    async def send_message(self, room_id: str, message, reply_to: str | None = None) -> str | None:
        try:
            webhook, thread_id = await self._resolve_webhook(room_id)
        except fluxer.Forbidden as e:
            await self._warn_webhook_perm(room_id, e)
            raise

        files = []
        extra_content_parts = []
        async with aiohttp.ClientSession() as session:
            for attachment in message.attachments:
                if attachment.size > self.max_attachment_bridge:
                    extra_content_parts.append(
                        f"{attachment.url} (File too big for {self.connection_id})"
                    )
                    continue
                if attachment.data is not None:
                    data = attachment.data
                else:
                    logger.info(
                        f"Downloading {attachment.filename} from "
                        f"{message.room_id} on {message.connection_id}"
                    )
                    async with session.get(attachment.url) as resp:
                        data = await resp.read()
                logger.info(
                    f"Uploading {attachment.filename} to "
                    f"{room_id} on {self.connection_id}"
                )
                files.append(
                    fluxer.File(io.BytesIO(data), filename=attachment.filename)
                )

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail

        target_channel = await self._resolve_target_channel(room_id)
        if target_channel is not None:
            content, _ = resolve_discord_target_mentions(content, target_channel)

        pings_everyone = bool(getattr(message, "pings_everyone", False))
        if pings_everyone:
            guild = None
            if target_channel is not None:
                guild = getattr(target_channel, "guild", None)
                if guild is None and getattr(target_channel, "guild_id", None):
                    guild = self.bot.get_guild(target_channel.guild_id)
            pings_everyone = await self._member_can_ping_everyone(
                guild, getattr(getattr(self.bot, "user", None), "id", None)
            )
            if not pings_everyone and content:
                content = neutralize_everyone(content)

        send_kwargs: dict[str, Any] = {
            "username": message.user.name,
            "avatar_url": message.user.avatar_url,
            "files": files if files else None,
            "message_reference": {
                "message_id": reply_to,
                "channel_id": room_id,
            } if reply_to else None,
            "thread_id": thread_id,
            "wait": True,
        }
        if content:
            send_kwargs["content"] = content

        sent_message = await webhook.send(**send_kwargs)
        if sent_message:
            self._sent_message_ids.add(sent_message.id)
        if pings_everyone and target_channel is not None:
            # webhooks can't ping @everyone, so ping as the bot itself
            try:
                await target_channel.send("@everyone ||(to make this ping work)||")
            except fluxer.HTTPException as e:
                logger.warning(
                    f"[{self.connection_id}] Could not ping @everyone in {room_id}: {e}"
                )
        return str(sent_message.id) if sent_message else None

    async def start(self):
        await self.bot.start(self.token)
