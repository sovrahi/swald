import logging
import re
from multiprocessing import Queue
from typing import Any

import discord
from discord.utils import MISSING

from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    ChannelKind,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)
from swald.mentions import (
    extract_discord_mentions,
    resolve_discord_member_id,
    resolve_discord_target_mentions,
    transform_outside_code,
)
from swald.protocols.commands import CommandHandler
from swald.protocols.discord_voice import (
    DiscordVoiceConnection,
    ensure_opus_loaded,
)
from swald.protocols.helpers import (
    PycordThreadAndReactionMixin,
    build_discord_files,
    prepare_attachment_bytes,
)
from swald.protocols.voice import VoiceAdapter
from swald.recent import RecentIds

logger = logging.getLogger(__name__)

intents = discord.Intents.default()
intents.message_content = True
# TODO: Replace privileged members intent with guild.query_members + TTL cache
intents.members = True


class DiscordProtocol(PycordThreadAndReactionMixin, CommandHandler, VoiceAdapter):
    PLATFORM_MAX_ATTACHMENT = 500 * 1024 * 1024
    supports_voice = True

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = min(max_attachment_bridge, self.PLATFORM_MAX_ATTACHMENT)

        self.bot = discord.Client(intents=intents)
        self._webhooks: dict[int, discord.Webhook] = {}
        self._webhook_user_ids: set[int] = set()
        self._sent_message_ids = RecentIds()
        self._perm_warns: dict[tuple[str, str], float] = {}
        self._voice_links: dict[str, DiscordVoiceConnection] = {}
        self._guild_voice_rooms: dict[int, str] = {}
        self._known_bot_ids: set[int] = set()

        self.bot.event(self.on_ready)
        self.bot.event(self.on_message)
        self.bot.event(self.on_raw_message_delete)
        self.bot.event(self.on_raw_message_edit)
        self.bot.event(self.on_typing)
        self.bot.event(self.on_thread_create)
        self.bot.event(self.on_thread_update)
        self.bot.event(self.on_thread_delete)
        self.bot.event(self.on_raw_reaction_add)
        self.bot.event(self.on_raw_reaction_remove)
        self.bot.event(self.on_raw_voice_state_update)

    async def on_ready(self):
        bot_id = self.bot.user.id
        self._known_bot_ids.add(bot_id)
        logger.info("Connected to Discord")
        logger.info(
            f"Invite: https://discord.com/oauth2/authorize"
            f"?client_id={bot_id}&permissions=8831554465295680"
        )
        for guild in self.bot.guilds:
            for channel in guild.voice_channels:
                humans = self._count_humans(channel)
                if humans > 0:
                    self.emit_voice_state(str(channel.id), human_count=humans)

    async def list_channels(self) -> list[ChannelInfo]:
        channels = []
        for guild in self.bot.guilds:
            raw_gid = getattr(guild, "id", None)
            guild_id = str(raw_gid) if raw_gid is not None else None
            for channel in guild.text_channels:
                cat = getattr(channel, "category", None)
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=cat.name if cat else None,
                    guild=guild.name,
                    kind="text",
                    guild_id=guild_id,
                    category_id=str(cat.id) if getattr(cat, "id", None) else None,
                    topic=getattr(channel, "topic", None),
                    position=getattr(channel, "position", None),
                    nsfw=bool(getattr(channel, "nsfw", False)),
                ))
            for channel in guild.voice_channels:
                cat = getattr(channel, "category", None)
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=cat.name if cat else None,
                    guild=guild.name,
                    kind="voice",
                    guild_id=guild_id,
                    category_id=str(cat.id) if getattr(cat, "id", None) else None,
                    position=getattr(channel, "position", None),
                ))
            for channel in getattr(guild, "forum_channels", []) or []:
                cat = getattr(channel, "category", None)
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=cat.name if cat else None,
                    guild=guild.name,
                    kind="forum",
                    guild_id=guild_id,
                    category_id=str(cat.id) if getattr(cat, "id", None) else None,
                    topic=getattr(channel, "topic", None),
                    position=getattr(channel, "position", None),
                    nsfw=bool(getattr(channel, "nsfw", False)),
                ))
            try:
                threads = await guild.active_threads()
            except discord.HTTPException:
                threads = guild.threads
            for thread in threads:
                parent = thread.parent
                channels.append(ChannelInfo(
                    id=str(thread.id),
                    name=thread.name,
                    category=parent.name if parent else None,
                    guild=guild.name,
                    kind="text",
                    guild_id=guild_id,
                    parent_id=str(parent.id) if getattr(parent, "id", None) else None,
                    is_thread=True,
                ))
        return channels

    @staticmethod
    def _channel_kind_for(channel) -> ChannelKind:
        if isinstance(channel, discord.ForumChannel):
            return "forum"
        if isinstance(channel, discord.VoiceChannel):
            return "voice"
        if isinstance(channel, discord.CategoryChannel):
            return "category"
        return "text"

    def _channel_kind(self, room_id: str) -> ChannelKind:
        try:
            channel = self.bot.get_channel(int(room_id))
        except ValueError:
            return "text"
        return self._channel_kind_for(channel)

    def _channel_exists(self, room_id: str) -> bool:
        try:
            return self.bot.get_channel(int(room_id)) is not None
        except ValueError:
            return False

    async def _resolve_uncached_room(
        self, room_id: str
    ) -> tuple[str, ChannelKind] | None:
        try:
            channel = await self._resolve_channel(room_id)
        except ValueError:
            return None
        if channel is None:
            return None
        return room_id, self._channel_kind_for(channel)

    def _author_voice_channel_id(self, message) -> str | None:
        voice = getattr(message.author, "voice", None)
        if voice and isinstance(voice.channel, discord.VoiceChannel):
            return str(voice.channel.id)
        return None

    def _count_humans(self, channel: discord.VoiceChannel) -> int:
        bot_id = self.bot.user.id if self.bot.user else None
        count = 0
        for uid in channel.voice_states:
            if uid == bot_id or uid in self._known_bot_ids:
                continue
            member = channel.guild.get_member(uid)
            if member is not None and member.bot:
                self._known_bot_ids.add(uid)
                continue
            count += 1
        return count

    async def on_raw_voice_state_update(
        self,
        guild: discord.Guild,
        user_id: int,
        before_channel_id: int | None,
        after_channel_id: int | None,
        data: dict[str, Any],
    ) -> None:
        if before_channel_id == after_channel_id:
            return

        member = guild.get_member(user_id)
        raw_user = (data.get("member") or {}).get("user") or {}
        is_bot = (
            (self.bot.user is not None and user_id == self.bot.user.id)
            or user_id in self._known_bot_ids
            or (member is not None and member.bot)
            or bool(raw_user.get("bot", False))
        )
        if is_bot:
            self._known_bot_ids.add(user_id)
            if (
                self.bot.user is not None
                and user_id == self.bot.user.id
                and before_channel_id is not None
                and after_channel_id is None
            ):
                room_id = str(before_channel_id)
                link = self._voice_links.pop(room_id, None)
                if link is not None:
                    self._guild_voice_rooms.pop(guild.id, None)
                    await link.stop()
            return

        if before_channel_id is not None:
            before_ch = guild.get_channel(before_channel_id)
            if isinstance(before_ch, discord.VoiceChannel):
                self.emit_voice_state(
                    str(before_channel_id),
                    human_count=self._count_humans(before_ch),
                    user_id=str(user_id),
                    joined=False,
                )

        if after_channel_id is not None:
            after_ch = guild.get_channel(after_channel_id)
            if isinstance(after_ch, discord.VoiceChannel):
                self.emit_voice_state(
                    str(after_channel_id),
                    human_count=self._count_humans(after_ch),
                    user_id=str(user_id),
                    joined=True,
                )

    async def on_voice_state_update(
        self,
        member: discord.Member,
        before: discord.VoiceState,
        after: discord.VoiceState,
    ) -> None:
        guild = (
            getattr(member, "guild", None)
            or getattr(after.channel, "guild", None)
            or getattr(before.channel, "guild", None)
        )
        if guild is None:
            return
        before_id = before.channel.id if before.channel else None
        after_id = after.channel.id if after.channel else None
        await self.on_raw_voice_state_update(
            guild,
            member.id,
            before_id,
            after_id,
            {"member": {"user": {"bot": member.bot}}},
        )

    async def join_voice(self, room_id: str) -> None:
        if hasattr(self.bot, "wait_until_ready"):
            await self.bot.wait_until_ready()

        existing = self._voice_links.get(room_id)
        if existing is not None and existing.vc.is_connected():
            return

        channel = await self._resolve_channel(room_id)
        if not isinstance(channel, discord.VoiceChannel):
            logger.warning(
                f"[{self.connection_id}] Cannot join voice: channel {room_id} is not a VoiceChannel"
            )
            return

        ensure_opus_loaded()

        me = getattr(channel.guild, "me", None)
        if me is not None and hasattr(channel, "permissions_for"):
            perms = channel.permissions_for(me)
            if not perms.connect:
                await self._warn_perm(
                    channel, "Connect", "join this voice channel"
                )
                return
            if not perms.speak:
                await self._warn_perm(
                    channel,
                    "Speak",
                    "transmit bridged audio in this voice channel",
                )

        guild_id = channel.guild.id
        prev_room_id = self._guild_voice_rooms.get(guild_id)
        if prev_room_id is not None and prev_room_id != room_id:
            logger.warning(
                f"[{self.connection_id}] Already connected to voice channel "
                f"{prev_room_id} in guild {channel.guild.name}; Discord only "
                f"allows one voice connection per bot per guild, moving to {room_id}"
            )
            prev_link = self._voice_links.pop(prev_room_id, None)
            if prev_link is not None:
                await prev_link.stop()

        guild_vc = channel.guild.voice_client
        try:
            if guild_vc is not None and guild_vc.is_connected():
                if guild_vc.channel and guild_vc.channel.id != channel.id:
                    await guild_vc.move_to(channel)
                vc = guild_vc
            else:
                vc = await channel.connect(reconnect=True)
        except discord.Forbidden as exc:
            await self._warn_perm(
                channel, "Connect / Speak", "join this voice channel", exc
            )
            return

        bot_user_id = self.bot.user.id if self.bot.user else None
        link = DiscordVoiceConnection(
            vc,
            room_id,
            self.on_pcm,
            bot_user_id=bot_user_id,
        )
        self._voice_links[room_id] = link
        self._guild_voice_rooms[guild_id] = room_id
        await link.start()
        self.emit_voice_state(room_id, human_count=self._count_humans(channel))
        logger.info(
            f"[{self.connection_id}] Joined Discord voice channel "
            f"#{channel.name} ({room_id}) [dave={vc.is_dave_connection()}]"
        )

    async def leave_voice(self, room_id: str | None = None) -> None:
        if room_id is None:
            for rid in list(self._voice_links):
                await self.leave_voice(rid)
            return

        link = self._voice_links.pop(room_id, None)
        if link is None:
            return
        guild_id = link.vc.guild.id if link.vc.guild else None
        if guild_id is not None and self._guild_voice_rooms.get(guild_id) == room_id:
            self._guild_voice_rooms.pop(guild_id, None)
        await link.stop()
        logger.info(f"[{self.connection_id}] Left Discord voice channel {room_id}")

    async def send_pcm(self, room_id: str, pcm: bytes) -> None:
        link = self._voice_links.get(room_id)
        if link is not None:
            link.push_pcm(pcm)

    async def _check_admin(self, message) -> bool:
        if not message.guild:
            return False
        return (
            message.author.id == message.guild.owner_id
            or message.author.guild_permissions.administrator
        )

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except discord.Forbidden:
            return False
        except Exception as e:
            logger.warning(
                f"[{self.connection_id}] DM to user {user.id} failed: {e}"
            )
            return False

    def message_parsing(self, content: str) -> str:
        return transform_outside_code(
            content,
            lambda seg: re.sub(
                r"<a?:(\w+):(\d+)>",
                lambda match: (
                    f"[{match.group(1)}](https://cdn.discordapp.com/emojis/{match.group(2)}.webp?size=32)"
                ),
                seg,
            ),
        )

    def _extract_outgoing(self, content: str, message=None) -> tuple[str, dict[str, str]]:
        content = self.message_parsing(content)
        return extract_discord_mentions(content, message, self.bot)

    async def on_typing(self, channel, user, when):
        if user.id in self._webhook_user_ids | {self.bot.user.id}:
            return
        self.to_bridge.put(TypingReceived(
            connection_id=self.connection_id,
            room_id=str(channel.id),
        ))

    async def _resolve_channel(self, room_id: int | str):
        """Look up a channel in cache, falling back to the API."""
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(int(room_id))
            except (discord.NotFound, discord.Forbidden):
                return None
        return channel

    async def send_typing(self, room_id):
        channel = await self._resolve_channel(room_id)
        if not channel or not hasattr(channel, "trigger_typing"):
            return
        await channel.trigger_typing()

    async def on_raw_message_edit(self, payload):
        if payload.message_id in self._sent_message_ids:
            return
        raw_data = getattr(payload, "data", None)
        if isinstance(raw_data, dict):
            if "content" not in raw_data:
                return
            if raw_data.get("webhook_id"):
                return
            author_data = raw_data.get("author")
            if isinstance(author_data, dict):
                if author_data.get("bot"):
                    return
                raw_aid = author_data.get("id")
                if raw_aid is not None and str(raw_aid).isdigit() and int(raw_aid) in self._webhook_user_ids:
                    return
        channel = await self._resolve_channel(payload.channel_id)
        if not channel:
            return
        try:
            message = await channel.fetch_message(payload.message_id)
        except (discord.NotFound, discord.Forbidden):
            return
        author = getattr(message, "author", None)
        if (
            getattr(author, "bot", False)
            or getattr(author, "id", None) in self._webhook_user_ids
            or getattr(message, "webhook_id", None) is not None
        ):
            return
        if (
            isinstance(raw_data, dict)
            and raw_data.get("edited_timestamp") is None
            and getattr(message, "edited_at", None) is None
        ):
            return
        parsed_content, channel_mentions = self._extract_outgoing(message.content, message)
        self.to_bridge.put(MessageEdited(
            connection_id=self.connection_id,
            message_id=str(message.id),
            content=parsed_content,
            channel_mentions=channel_mentions,
            room_id=str(payload.channel_id),
        ))

    async def edit_message(self, room_id, message_id, content):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        thread = channel if isinstance(channel, discord.Thread) else None
        if thread is not None:
            channel = thread.parent
        if channel is None:
            return
        try:
            webhook = await self._get_webhook(channel)
        except discord.HTTPException as e:
            if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                await self._warn_perm(
                    channel,
                    "Manage Webhooks",
                    "edit relayed messages from other platforms",
                    e,
                )
                return
            raise
        content, resolved_user_ids = resolve_discord_target_mentions(content, channel)
        allowed_mentions = discord.AllowedMentions(
            everyone=False,
            roles=False,
            users=[discord.Object(id=int(uid)) for uid in resolved_user_ids if uid.isdigit()],
        )
        if str(message_id).isdigit():
            self._sent_message_ids.add(int(message_id))
        try:
            await webhook.edit_message(
                int(message_id),
                content=content,
                thread=thread if thread is not None else MISSING,
                allowed_mentions=allowed_mentions,
            )
        except (discord.NotFound, discord.HTTPException) as e:
            logger.debug(f"[{self.connection_id}] Could not edit message {message_id}: {e}")

    async def on_raw_message_delete(self, payload):
        self.to_bridge.put(MessageDeleted(
            connection_id=self.connection_id,
            message_id=str(payload.message_id),
            room_id=str(getattr(payload, "channel_id", "")),
        ))

    async def delete_message(self, room_id: str, message_id: str):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        message = await channel.fetch_message(int(message_id))
        await message.delete()

    async def on_message(self, message):
        if message.author.bot or message.author.id in self._webhook_user_ids:
            self._sent_message_ids.add(message.id)
            self.to_bridge.put(WebhookMessageReceived(
                connection_id=self.connection_id,
                message=MessagePayload(
                    id=str(message.id),
                    user=UserPayload(
                        id=str(message.author.id),
                        name=message.author.name,
                        avatar_url=str(message.author.display_avatar.url),
                    ),
                    reference=None,
                    content=self.message_parsing(message.content),
                    attachments=[],
                    room_id=str(message.channel.id),
                    connection_id=self.connection_id,
                ),
            ))
            return

        if (self.is_command(message.content)
                and await self._handle_command(message)):
            return

        reference = None
        if message.reference and message.reference.message_id:
            reference = MessageReferencePayload(
                connection_id=self.connection_id,
                room_id=str(message.channel.id),
                message_id=str(message.reference.message_id),
            )

        parsed_content, channel_mentions = self._extract_outgoing(message.content, message)
        perms_for = getattr(message.channel, "permissions_for", None)
        can_everyone = bool(
            perms_for and perms_for(message.author).mention_everyone
        )
        self.to_bridge.put(MessageReceived(
            connection_id=self.connection_id,
            message=MessagePayload(
                id=str(message.id),
                user=UserPayload(
                    id=str(message.author.id),
                    name=message.author.name,
                    avatar_url=str(message.author.display_avatar.url),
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
                room_id=str(message.channel.id),
                connection_id=self.connection_id,
                channel_mentions=channel_mentions,
                pings_everyone=bool(getattr(message, "mention_everyone", False)) and can_everyone,
            ),
        ))

    async def _warn_perm(
        self,
        channel: Any,
        perm_name: str,
        action_desc: str,
        exc: Exception | None = None,
    ) -> None:
        """Notify the Discord channel (or a fallback guild channel) about a missing permission."""
        if not self._should_warn_perm(str(channel.id), perm_name):
            return
        detail = f": {exc}" if exc is not None else ""
        logger.warning(
            f"[{self.connection_id}] Missing {perm_name} in channel "
            f"{channel.id}{detail}"
        )
        direct_msg = (
            f"!! **swald** cannot {action_desc} here: "
            f"I need the **{perm_name}** permission in this channel. "
            "Ask a server admin to grant it."
        )
        try:
            await channel.send(direct_msg)
            return
        except (discord.HTTPException, AttributeError):
            pass

        guild = getattr(channel, "guild", None)
        if guild is None:
            return
        fallback_msg = (
            f"!! **swald** cannot {action_desc} in <#{channel.id}>: "
            f"I need the **{perm_name}** permission there. "
            "Ask a server admin to grant it."
        )
        me = getattr(guild, "me", None)
        candidates: list[Any] = []
        sys_ch = getattr(guild, "system_channel", None)
        if sys_ch is not None:
            candidates.append(sys_ch)
        for text_ch in getattr(guild, "text_channels", []):
            if text_ch not in candidates:
                candidates.append(text_ch)
        for target in candidates:
            if me is not None and hasattr(target, "permissions_for"):
                if not target.permissions_for(me).send_messages:
                    continue
            try:
                await target.send(fallback_msg)
                return
            except discord.HTTPException:
                continue

    async def _get_webhook(
        self, channel: discord.TextChannel | discord.ForumChannel
    ) -> discord.Webhook:
        if channel.id in self._webhooks:
            return self._webhooks[channel.id]
        webhooks = await channel.webhooks()
        for wh in webhooks:
            if wh.user == self.bot.user:
                self._webhooks[channel.id] = wh
                self._webhook_user_ids.add(wh.user.id)
                if getattr(wh, "id", None) is not None:
                    self._webhook_user_ids.add(wh.id)
                return wh
        wh = await channel.create_webhook(name="swald")
        self._webhooks[channel.id] = wh
        self._webhook_user_ids.add(wh.user.id)
        if getattr(wh, "id", None) is not None:
            self._webhook_user_ids.add(wh.id)
        return wh

    async def send_message(self, room_id: str, message, reply_to: str | None = None) -> str | None:
        channel = await self._resolve_channel(room_id)
        if not channel:
            raise ValueError(f"Channel {room_id} not found")

        thread = None
        if isinstance(channel, discord.Thread):
            thread = channel
            channel = channel.parent
        if channel is None:
            raise ValueError(f"Parent channel of thread {room_id} not found")
        try:
            webhook = await self._get_webhook(channel)
        except discord.HTTPException as e:
            if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                await self._warn_perm(
                    channel,
                    "Manage Webhooks",
                    "relay messages from other platforms",
                    e,
                )
                return None
            raise

        file_blobs, extra_content_parts = await prepare_attachment_bytes(
            room_id, self.connection_id, self.max_attachment_bridge, message
        )
        files = build_discord_files(file_blobs)

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail

        content, resolved_user_ids = resolve_discord_target_mentions(content, channel)

        view = None
        if reply_to:
            reply_author_name = None
            ref = None
            fetch_target = thread or channel
            try:
                ref = await fetch_target.fetch_message(int(reply_to))
                reply_author_name = getattr(ref.author, "name", None)
                label = f"{ref.author.name} > {ref.content}"
            except (discord.NotFound, discord.HTTPException, AttributeError):
                logger.warning(
                    f"Could not fetch replied message {reply_to} in {room_id}"
                )
                label = "Reply"
            if ref is not None and reply_author_name and getattr(ref, "webhook_id", None) is None:
                reply_uid = resolve_discord_member_id(reply_author_name, channel)
                if reply_uid:
                    spoiler_ping = f"||<@{reply_uid}>||"
                    content = f"{spoiler_ping}/ {content}" if content else spoiler_ping
                    if reply_uid not in resolved_user_ids:
                        resolved_user_ids.append(reply_uid)
            if channel.guild:
                base = f"https://discord.com/channels/{channel.guild.id}/{room_id}"
            else:
                base = f"https://discord.com/channels/@me/{room_id}"
            view = discord.ui.View()
            view.add_item(
                discord.ui.Button(
                    style=discord.ButtonStyle.url,
                    label=label[:80],
                    url=f"{base}/{reply_to}",
                )
            )

        allowed_mentions = discord.AllowedMentions(
            everyone=False,
            roles=False,
            users=[discord.Object(id=int(uid)) for uid in resolved_user_ids if uid.isdigit()],
        )

        send_kwargs: dict[str, Any] = {
            "wait": True,
            "username": message.user.name,
            "avatar_url": message.user.avatar_url,
            "files": files if files else None,
            "view": view,
            "allowed_mentions": allowed_mentions,
        }
        if thread is not None:
            send_kwargs["thread"] = thread
        if content:
            send_kwargs["content"] = content

        sent_message = await webhook.send(**send_kwargs)
        if sent_message:
            self._sent_message_ids.add(sent_message.id)
        if getattr(message, "pings_everyone", False):
            # usually webhooks can't ping @everyone, so ping as the bot itself
            try:
                await (thread or channel).send(
                    "@everyone ||(to make this ping work)||",
                    allowed_mentions=discord.AllowedMentions(
                        everyone=True, users=False, roles=False
                    ),
                )
            except discord.HTTPException as e:
                logger.warning(
                    f"[{self.connection_id}] Could not ping @everyone in {room_id}: {e}"
                )
        return str(sent_message.id) if sent_message else None

    async def start(self):
        await self.bot.start(self.token)
