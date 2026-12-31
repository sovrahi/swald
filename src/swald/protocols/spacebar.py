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
    resolve_discord_target_mentions,
    transform_outside_code,
)
from swald.patches.spacebar import SpacebarEndpoints, apply_compat_patch
from swald.protocols.commands import CommandHandler
from swald.protocols.helpers import (
    PycordThreadAndReactionMixin,
    build_discord_files,
    prepare_attachment_bytes,
)
from swald.recent import RecentIds

logger = logging.getLogger(__name__)

intents = discord.Intents.default()
intents.message_content = True
# TODO: Replace privileged members intent with guild.query_members + TTL cache
intents.members = True


class SpacebarProtocol(PycordThreadAndReactionMixin, CommandHandler):
    PLATFORM_MAX_ATTACHMENT = 9 * 1024 * 1024 # TODO: this change between instances
    supports_voice = False
    _require_nonempty_content = True

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024,
                 api: str | None = None, gateway: str | None = None, cdn: str | None = None):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = max_attachment_bridge
        self.api = api or "https://api.rory.server.spacebar.chat"
        self.gateway = gateway or "https://gateway.rory.server.spacebar.chat"
        self.cdn = cdn or "https://cdn.rory.server.spacebar.chat"

        SpacebarEndpoints(api=self.api, cdn=self.cdn, gateway=self.gateway).apply()
        apply_compat_patch()

        self.bot = discord.Client(intents=intents)
        self._webhooks: dict[int, discord.Webhook] = {}
        self._webhook_user_ids: set[int] = set()
        self._no_webhook_channels: set[int] = set()
        self._sent_message_ids = RecentIds()
        self._perm_warns: dict[int, float] = {}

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

    async def on_ready(self):
        bot_id = self.bot.user.id
        logger.info("Connected to Spacebar")
        logger.info(
            f"Invite: https://fermo.sbar.fyi/oauth2/authorize"
            f"?instance={self.api}"
            f"&client_id={bot_id}&scope=bot"
            f"&permissions=8831554465295680"
        )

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
            # Spacebar voice is unsupported
            threads = []
            if hasattr(guild, "active_threads"):
                try:
                    threads = await guild.active_threads()
                except discord.HTTPException:
                    threads = getattr(guild, "threads", []) or []
            else:
                threads = getattr(guild, "threads", []) or []
            for thread in threads:
                parent = getattr(thread, "parent", None)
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
        if isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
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

    async def _room_link_error(
        self, message, target_room_id: str | None = None
    ) -> str | None:
        channel = message.channel
        if target_room_id is not None and str(message.channel.id) != target_room_id:
            try:
                resolved = self.bot.get_channel(int(target_room_id))
            except ValueError:
                resolved = None
            if resolved is not None:
                channel = resolved
        if isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
            return "Voice channels cannot be bridged on Spacebar."
        return None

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
            # TODO: Fix spacebar
            logger.warning(
                f"[{self.connection_id}] DM to user {user.id} failed: {e}"
            )
            return False

    def message_parsing(self, content: str) -> str:
        if self.cdn:
            content = transform_outside_code(
                content,
                lambda seg: re.sub(
                    r"<a?:(\w+):(\d+)>",
                    lambda match: (
                        f"[{match.group(1)}]({self.cdn}/emojis/{match.group(2)}.webp?size=32)"
                    ),
                    seg,
                ),
            )
        return content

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
        if thread:
            channel = channel.parent
        if channel is None:
            return
        # Spacebar forbids webhooks on ForumChannels, but allows them directly on Threads
        webhook_target = (
            thread
            if thread is not None and isinstance(channel, discord.ForumChannel)
            else channel
        )
        webhook_thread = None if webhook_target is thread else thread
        webhook = None
        if webhook_target.id not in self._no_webhook_channels:
            try:
                webhook = await self._get_webhook(webhook_target)
            except discord.HTTPException as e:
                if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                    await self._warn_webhook_perm(channel, e)
                    raise
                if getattr(e, "status", None) == 400:
                    self._no_webhook_channels.add(webhook_target.id)
                else:
                    raise
        content, resolved_user_ids = resolve_discord_target_mentions(content, channel)
        allowed_mentions = discord.AllowedMentions(
            everyone=False,
            roles=False,
            users=[discord.Object(id=int(uid)) for uid in resolved_user_ids if uid.isdigit()],
        )
        if str(message_id).isdigit():
            self._sent_message_ids.add(int(message_id))
        if webhook is not None:
            try:
                await webhook.edit_message(
                    int(message_id), content=content,
                    thread=webhook_thread if webhook_thread is not None else MISSING,
                    allowed_mentions=allowed_mentions,
                )
                return
            except discord.HTTPException as e:
                if getattr(e, "status", None) != 401:
                    logger.debug(
                        f"[{self.connection_id}] Could not edit webhook message {message_id}: {e}"
                    )
                    return
                # 401 means the message belongs to the bot

        # Fallback for channels where Spacebar does not allow webhooks (e.g. ForumChannel threads)
        target = thread or channel
        try:
            existing = await target.fetch_message(int(message_id))
            prefix = ""
            if existing.content and existing.content.startswith("**"):
                colon_idx = existing.content.find("**: ")
                if colon_idx != -1:
                    prefix = existing.content[: colon_idx + 4]
            await existing.edit(
                content=f"{prefix}{content}",
                allowed_mentions=allowed_mentions,
            )
        except (discord.NotFound, discord.HTTPException) as e:
            logger.debug(f"[{self.connection_id}] Could not edit bot message {message_id}: {e}")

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
        if message.author.bot:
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

    async def _get_webhook(
        self, channel: discord.TextChannel | discord.ForumChannel | discord.Thread
    ) -> discord.Webhook:
        if channel.id in self._webhooks:
            return self._webhooks[channel.id]
        if hasattr(channel, "webhooks"):
            webhooks = await channel.webhooks()
        else:
            # py-cord's discord.Thread has no .webhooks() / .create_webhook() helpers, but Spacebar supports webhook endpoints directly on thread channels.
            state = self.bot._connection
            raw = await self.bot.http.channel_webhooks(channel.id)
            webhooks = [discord.Webhook.from_state(d, state=state) for d in raw]
        for wh in webhooks:
            if wh.user == self.bot.user:
                self._webhooks[channel.id] = wh
                if wh.user is not None:
                    self._webhook_user_ids.add(wh.user.id)
                if getattr(wh, "id", None) is not None:
                    self._webhook_user_ids.add(wh.id)
                return wh
        if hasattr(channel, "create_webhook"):
            wh = await channel.create_webhook(name="swald")
        else:
            state = self.bot._connection
            data = await self.bot.http.create_webhook(channel.id, name="swald")
            wh = discord.Webhook.from_state(data, state=state)
        self._webhooks[channel.id] = wh
        if wh.user is not None:
            self._webhook_user_ids.add(wh.user.id)
        if getattr(wh, "id", None) is not None:
            self._webhook_user_ids.add(wh.id)
        return wh

    async def _warn_webhook_perm(self, channel, exc: Exception):
        """Tell the channel why messages are not relayed. """
        import time

        now = time.monotonic()
        if now - self._perm_warns.get(channel.id, 0.0) < 600:
            return
        self._perm_warns[channel.id] = now
        logger.warning(
            f"[{self.connection_id}] Missing MANAGE_WEBHOOKS in channel "
            f"{channel.id}: {exc}"
        )
        try:
            await channel.send(
                "!! **swald** cannot relay messages from other platforms here: "
                "I need the **Manage Webhooks** permission in this channel. "
                "Ask a server admin to grant it."
            )
        except Exception:
            pass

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
        # Spacebar forbids webhooks on ForumChannels, but allows creating a webhook directly on the Thread channel itself.
        webhook_target = (
            thread
            if thread is not None and isinstance(channel, discord.ForumChannel)
            else channel
        )
        webhook_thread = None if webhook_target is thread else thread
        webhook = None
        if webhook_target.id not in self._no_webhook_channels:
            try:
                webhook = await self._get_webhook(webhook_target)
            except discord.HTTPException as e:
                if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                    await self._warn_webhook_perm(channel, e)
                    raise
                if getattr(e, "status", None) == 400:
                    logger.info(
                        f"[{self.connection_id}] Webhooks unsupported on channel "
                        f"{webhook_target.id}, falling back to bot messages: {e}"
                    )
                    self._no_webhook_channels.add(webhook_target.id)
                else:
                    raise

        file_blobs, extra_content_parts = await prepare_attachment_bytes(
            room_id, self.connection_id, self.max_attachment_bridge, message
        )
        files = build_discord_files(file_blobs)

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail
        if not content or not content.strip():
            content = "."

        content, resolved_user_ids = resolve_discord_target_mentions(content, channel)
        allowed_mentions = discord.AllowedMentions(
            everyone=False,
            roles=False,
            users=[discord.Object(id=int(uid)) for uid in resolved_user_ids if uid.isdigit()],
        )

        if webhook is None:
            target = thread or channel
            bot_content = f"**{message.user.name}**: {content}"
            ref = None
            if reply_to:
                ref = discord.MessageReference(
                    message_id=int(reply_to),
                    channel_id=int(room_id),
                    guild_id=channel.guild.id if getattr(channel, "guild", None) else None,
                    fail_if_not_exists=False,
                )
            send_kwargs = {
                "content": bot_content,
                "allowed_mentions": allowed_mentions,
            }
            if files:
                send_kwargs["files"] = files
            if ref is not None:
                send_kwargs["reference"] = ref
            sent_message = await target.send(**send_kwargs)
            if sent_message:
                self._sent_message_ids.add(sent_message.id)
            if getattr(message, "pings_everyone", False):
                try:
                    await target.send(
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

        message_reference = None
        if reply_to:
            message_reference = {
                "message_id": str(reply_to),
                "channel_id": str(room_id),
            }
            if getattr(channel, "guild", None):
                message_reference["guild_id"] = str(channel.guild.id)

        send_kwargs: dict[str, Any] = {
            "wait": True,
            "username": message.user.name,
            "avatar_url": message.user.avatar_url,
            "files": files if files else None,
            "message_reference": message_reference,
            "allowed_mentions": allowed_mentions,
        }
        if webhook_thread is not None:
            send_kwargs["thread"] = webhook_thread
        if content:
            send_kwargs["content"] = content

        sent_message = await webhook.send(**send_kwargs)
        if sent_message:
            self._sent_message_ids.add(sent_message.id)
        if getattr(message, "pings_everyone", False):
            # webhooks can't ping @everyone, so ping as the bot itself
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
