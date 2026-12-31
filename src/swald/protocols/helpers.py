from __future__ import annotations

import asyncio
import datetime
import io
import logging
from typing import Any, Iterable

import aiohttp
import discord

from swald.ipc import (
    AttachmentPayload,
    EmojiPayload,
    MessagePayload,
    ReactionAdded,
    ReactionRemoved,
    ThreadCreated,
    ThreadDeleted,
    ThreadUpdated,
    UserPayload,
)
from swald.mentions import resolve_discord_target_mentions

logger = logging.getLogger(__name__)


async def prepare_attachment_bytes(
    room_id: str,
    connection_id: str,
    max_attachment_bridge: int | None,
    message,
) -> tuple[list[tuple[str, bytes]], list[str]]:
    """Download/collect attachment bytes once so callers can retry without re-fetching.

    Returns (file_blobs, extra_content_parts) where file_blobs is a list of
    (filename, raw_bytes) pairs and extra_content_parts lists URLs for files
    that exceed max_attachment_bridge.
    """
    file_blobs: list[tuple[str, bytes]] = []
    extra_content_parts: list[str] = []
    if not message or not message.attachments:
        return file_blobs, extra_content_parts

    async with aiohttp.ClientSession() as session:
        for attachment in message.attachments:
            if (
                max_attachment_bridge is not None
                and attachment.size > max_attachment_bridge
            ):
                extra_content_parts.append(
                    f"{attachment.url} (File too big for {connection_id})"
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
                f"{room_id} on {connection_id}"
            )
            file_blobs.append((attachment.filename, data))
    return file_blobs, extra_content_parts


def build_discord_files(file_blobs: list[tuple[str, bytes]]) -> list[discord.File]:
    return [
        discord.File(io.BytesIO(data), filename=filename)
        for filename, data in file_blobs
    ]


def find_custom_emoji_by_name(
    name: str, *emoji_sources: Iterable[Any]
) -> Any | None:
    """Case-insensitive lookup for a custom emoji object across one or more iterables."""
    target = name.casefold()
    for source in emoji_sources:
        if not source:
            continue
        for emoji in source:
            if getattr(emoji, "name", "").casefold() == target:
                return emoji
    return None


def match_forum_tags(
    available_tags: Iterable[Any] | None,
    applied_tags: list[str] | None,
    *,
    requires_tag: bool = False,
) -> list[Any]:
    available = list(available_tags or [])
    if not available:
        return []
    wanted = {t.casefold() for t in (applied_tags or []) if t}
    matched = [
        tag for tag in available
        if getattr(tag, "name", "").casefold() in wanted
    ]
    if not matched and requires_tag:
        matched = [available[0]]
    return matched


class PycordThreadAndReactionMixin:
    """Shared thread, forum, and reaction logic for py-cord based protocols
    (Discord and Spacebar)."""

    _require_nonempty_content: bool = False

    def _reaction_emoji_payload(self, emoji) -> EmojiPayload:
        emoji_id = getattr(emoji, "id", None)
        return EmojiPayload(
            name=getattr(emoji, "name", None) or "",
            id=str(emoji_id) if emoji_id else None,
            animated=bool(getattr(emoji, "animated", False)),
            is_custom=bool(emoji_id),
        )

    async def on_raw_reaction_add(self, payload):
        if self.bot.user is not None and payload.user_id == self.bot.user.id:
            return
        emoji = self._reaction_emoji_payload(payload.emoji)
        if not emoji.name:
            return
        self.to_bridge.put(ReactionAdded(
            connection_id=self.connection_id,
            room_id=str(payload.channel_id),
            message_id=str(payload.message_id),
            user_id=str(payload.user_id),
            emoji=emoji,
        ))

    async def on_raw_reaction_remove(self, payload):
        if self.bot.user is not None and payload.user_id == self.bot.user.id:
            return
        emoji = self._reaction_emoji_payload(payload.emoji)
        if not emoji.name:
            return
        self.to_bridge.put(ReactionRemoved(
            connection_id=self.connection_id,
            room_id=str(payload.channel_id),
            message_id=str(payload.message_id),
            user_id=str(payload.user_id),
            emoji=emoji,
        ))

    def _resolve_target_emoji(self, emoji: EmojiPayload, channel) -> Any | None:
        if not emoji.is_custom:
            return emoji.name
        guild = getattr(channel, "guild", None)
        return find_custom_emoji_by_name(
            emoji.name,
            getattr(guild, "emojis", None) or (),
            getattr(self.bot, "emojis", None) or (),
        )

    async def add_reaction(self, room_id: str, message_id: str, emoji: EmojiPayload):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        target_emoji = self._resolve_target_emoji(emoji, channel)
        if target_emoji is None:
            return
        try:
            if hasattr(channel, "get_partial_message"):
                await channel.get_partial_message(int(message_id)).add_reaction(target_emoji)
            else:
                msg = await channel.fetch_message(int(message_id))
                await msg.add_reaction(target_emoji)
        except discord.Forbidden as e:
            warn_perm = getattr(self, "_warn_perm", None)
            if warn_perm is not None:
                await warn_perm(
                    channel, "Add Reactions", "bridge message reactions", e
                )
            else:
                logger.warning(
                    f"[{self.connection_id}] Missing Add Reactions in {room_id}: {e}"
                )
        except (discord.NotFound, discord.HTTPException) as e:
            logger.debug(
                f"[{self.connection_id}] Could not add reaction {emoji.name}: {e}"
            )

    async def remove_reaction(self, room_id: str, message_id: str, emoji: EmojiPayload):
        channel = await self._resolve_channel(room_id)
        if not channel or self.bot.user is None:
            return
        target_emoji = self._resolve_target_emoji(emoji, channel)
        if target_emoji is None:
            return
        try:
            if hasattr(channel, "get_partial_message"):
                await channel.get_partial_message(int(message_id)).remove_reaction(
                    target_emoji, self.bot.user
                )
            else:
                msg = await channel.fetch_message(int(message_id))
                await msg.remove_reaction(target_emoji, self.bot.user)
        except (discord.NotFound, discord.Forbidden, discord.HTTPException) as e:
            logger.debug(
                f"[{self.connection_id}] Could not remove reaction {emoji.name}: {e}"
            )

    async def _fetch_forum_starter_message(self, thread: discord.Thread):
        starter = getattr(thread, "starter_message", None)
        if starter is not None:
            return starter
        if hasattr(thread, "fetch_message"):
            for attempt in range(3):
                try:
                    return await thread.fetch_message(thread.id)
                except (discord.NotFound, discord.HTTPException):
                    if attempt < 2:
                        await asyncio.sleep(0.25)
        if hasattr(thread, "history"):
            try:
                history = [m async for m in thread.history(limit=1, oldest_first=True)]
            except TypeError:
                history = [m async for m in thread.history(limit=1)]
            except discord.HTTPException as e:
                logger.debug(
                    f"[{self.connection_id}] Failed to fetch history for thread {thread.id}: {e}"
                )
                history = []
            if history:
                return history[0]
        return None

    async def on_thread_create(self, thread: discord.Thread):
        parent = thread.parent
        is_forum = isinstance(parent, discord.ForumChannel)
        is_text = isinstance(parent, discord.TextChannel)
        if not is_forum and not is_text:
            return
        created_at = getattr(thread, "created_at", None)
        if (
            created_at is not None
            and datetime.datetime.now(datetime.UTC) - created_at
            > datetime.timedelta(seconds=15)
        ):
            return
        owner_id = getattr(thread, "owner_id", None)
        if owner_id is not None and (
            (self.bot.user is not None and owner_id == self.bot.user.id)
            or owner_id in self._webhook_user_ids
        ):
            return

        if is_forum:
            logger.info(
                f"[{self.connection_id}] Forum post created: "
                f"{thread.name} ({thread.id})"
            )
            msg = await self._fetch_forum_starter_message(thread)
            first_message = None
            if msg is not None:
                if (
                    getattr(msg.author, "bot", False)
                    or getattr(msg.author, "id", None) in self._webhook_user_ids
                ):
                    return
                parsed_content, channel_mentions = self._extract_outgoing(
                    msg.content, msg
                )
                perms_for = getattr(thread, "permissions_for", None)
                can_everyone = bool(
                    perms_for and perms_for(msg.author).mention_everyone
                )
                first_message = MessagePayload(
                    id=str(msg.id),
                    user=UserPayload(
                        id=str(msg.author.id),
                        name=msg.author.name,
                        avatar_url=str(msg.author.display_avatar.url),
                    ),
                    reference=None,
                    content=parsed_content,
                    attachments=[
                        AttachmentPayload(
                            id=str(a.id),
                            filename=a.filename,
                            url=a.url,
                            size=a.size,
                        )
                        for a in msg.attachments
                    ],
                    room_id=str(thread.id),
                    connection_id=self.connection_id,
                    channel_mentions=channel_mentions,
                    pings_everyone=bool(getattr(msg, "mention_everyone", False))
                    and can_everyone,
                )
            applied_tags = [
                t.name
                for t in (getattr(thread, "applied_tags", None) or [])
                if getattr(t, "name", None)
            ]
            self.to_bridge.put(ThreadCreated(
                connection_id=self.connection_id,
                thread_id=str(thread.id),
                name=thread.name or "forum post",
                parent_room_id=str(thread.parent_id),
                newly_created=True,
                first_message=first_message,
                starter_message_id=str(msg.id) if msg is not None else str(thread.id),
                is_forum_post=True,
                applied_tags=applied_tags,
            ))
            return

        logger.info(
            f"[{self.connection_id}] Text thread created: "
            f"{thread.name} ({thread.id}) in {thread.parent_id}"
        )
        self.to_bridge.put(ThreadCreated(
            connection_id=self.connection_id,
            thread_id=str(thread.id),
            name=thread.name or "thread",
            parent_room_id=str(thread.parent_id),
            newly_created=True,
            first_message=None,
            starter_message_id=str(thread.id),
            is_forum_post=False,
        ))

    async def on_thread_update(self, before: discord.Thread, after: discord.Thread):
        name = after.name if before.name != after.name else None
        archived = after.archived if before.archived != after.archived else None
        locked = after.locked if before.locked != after.locked else None
        if name is None and archived is None and locked is None:
            return
        self.to_bridge.put(ThreadUpdated(
            connection_id=self.connection_id,
            thread_id=str(after.id),
            name=name,
            archived=archived,
            locked=locked,
        ))

    async def on_thread_delete(self, thread):
        self.to_bridge.put(ThreadDeleted(
            connection_id=self.connection_id,
            thread_id=str(thread.id),
        ))

    async def _try_create_forum_post_via_webhook(
        self,
        channel: discord.ForumChannel,
        post_name: str,
        message,
        content: str | None,
        file_blobs: list[tuple[str, bytes]],
        matched_tags: list[Any],
    ) -> tuple[str, str | None] | None:
        resolved_content, resolved_user_ids = resolve_discord_target_mentions(
            content, channel
        )
        allowed_mentions = discord.AllowedMentions(
            everyone=False,
            roles=False,
            users=[
                discord.Object(id=int(uid))
                for uid in resolved_user_ids
                if uid.isdigit()
            ],
        )
        try:
            webhook = await self._get_webhook(channel)
            send_kwargs: dict[str, Any] = {
                "wait": True,
                "username": message.user.name,
                "avatar_url": message.user.avatar_url,
                "thread_name": post_name,
                "allowed_mentions": allowed_mentions,
            }
            if resolved_content and resolved_content.strip():
                send_kwargs["content"] = resolved_content
            elif not file_blobs:
                send_kwargs["content"] = post_name
            elif self._require_nonempty_content:
                send_kwargs["content"] = "."
            if file_blobs:
                send_kwargs["files"] = build_discord_files(file_blobs)
            if matched_tags:
                send_kwargs["applied_tags"] = [str(t.id) for t in matched_tags]
            sent = await webhook.send(**send_kwargs)
        except (discord.HTTPException, aiohttp.ClientError, TypeError, AttributeError) as e:
            if (
                isinstance(e, discord.HTTPException)
                and getattr(e, "status", None) == 400
                and "not a text channel" in str(e).casefold()
            ):
                no_wh = getattr(self, "_no_webhook_channels", None)
                if no_wh is not None:
                    no_wh.add(channel.id)
            logger.warning(
                f"[{self.connection_id}] Webhook forum post creation failed in "
                f"{channel.id}, falling back to bot create_thread: {e}"
            )
            return None

        if sent is not None and isinstance(getattr(sent, "id", None), (int, str)):
            self._sent_message_ids.add(sent.id)
            raw_ch_id = getattr(sent, "_webhook_channel_id", None)
            if isinstance(raw_ch_id, (int, str)) and str(raw_ch_id) != str(channel.id):
                created_thread_id = str(raw_ch_id)
            else:
                ch_id = getattr(getattr(sent, "channel", None), "id", None)
                if isinstance(ch_id, (int, str)) and str(ch_id) != str(channel.id):
                    created_thread_id = str(ch_id)
                else:
                    created_thread_id = str(sent.id)
            return created_thread_id, str(sent.id)
        return None

    async def create_thread(
        self,
        room_id: str,
        name: str,
        message,
        *,
        starter_message_id: str | None = None,
        applied_tags: list[str] | None = None,
    ) -> tuple[str, str | None] | None:
        channel = await self._resolve_channel(room_id)
        if channel is None:
            raise ValueError(f"Channel {room_id} not found")

        if isinstance(channel, discord.ForumChannel):
            post_name = (name or "forum post")[:100]
            matched_tags = match_forum_tags(
                getattr(channel, "available_tags", None),
                applied_tags,
                requires_tag=bool(getattr(channel, "requires_tag", False)),
            )
            file_blobs, extra_parts = await prepare_attachment_bytes(
                room_id, self.connection_id, self.max_attachment_bridge, message
            )
            content = message.content if message and message.content else None
            if extra_parts:
                tail = "\n".join(extra_parts)
                content = f"{content}\n{tail}" if content else tail

            if message is not None:
                no_wh = getattr(self, "_no_webhook_channels", None)
                if no_wh is None or channel.id not in no_wh:
                    webhook_result = await self._try_create_forum_post_via_webhook(
                        channel, post_name, message, content, file_blobs, matched_tags
                    )
                    if webhook_result is not None:
                        return webhook_result

            create_kwargs: dict[str, Any] = {}
            if file_blobs:
                create_kwargs["files"] = build_discord_files(file_blobs)
            if matched_tags:
                create_kwargs["applied_tags"] = matched_tags
            fallback_body = content or post_name
            if message is not None and getattr(message, "user", None) and getattr(message.user, "name", None):
                fallback_body = f"**{message.user.name}**: {fallback_body}"
            thread = await channel.create_thread(
                post_name, fallback_body, **create_kwargs
            )
            first_message_id = thread.last_message_id or thread.id
            return str(thread.id), (
                str(first_message_id) if first_message_id else None
            )

        if isinstance(channel, discord.TextChannel):
            thread_name = (name or "thread")[:100]
            if starter_message_id:
                try:
                    starter_msg = await channel.fetch_message(int(starter_message_id))
                    thread = await starter_msg.create_thread(name=thread_name)
                    return str(thread.id), None
                except (discord.NotFound, discord.HTTPException, AttributeError) as e:
                    logger.debug(
                        f"[{self.connection_id}] Could not attach thread to starter message "
                        f"{starter_message_id}, creating standalone thread: {e}"
                    )
            thread = await channel.create_thread(
                name=thread_name,
                type=discord.ChannelType.public_thread,
            )
            return str(thread.id), None

        return None

    async def update_thread(
        self,
        thread_id: str,
        *,
        name: str | None = None,
        archived: bool | None = None,
        locked: bool | None = None,
    ):
        channel = await self._resolve_channel(thread_id)
        if not isinstance(channel, discord.Thread):
            return
        kwargs: dict[str, Any] = {}
        if name is not None and name != channel.name:
            kwargs["name"] = name[:100]
        if archived is not None and archived != channel.archived:
            kwargs["archived"] = archived
        if locked is not None and locked != channel.locked:
            kwargs["locked"] = locked
        if not kwargs:
            return
        try:
            await channel.edit(**kwargs)
        except discord.Forbidden as e:
            warn_perm = getattr(self, "_warn_perm", None)
            if warn_perm is not None:
                await warn_perm(
                    channel, "Manage Threads", "sync thread updates", e
                )
            else:
                logger.warning(
                    f"[{self.connection_id}] Missing Manage Threads in {thread_id}: {e}"
                )
        except discord.HTTPException as e:
            logger.debug(
                f"[{self.connection_id}] Could not update thread {thread_id}: {e}"
            )
