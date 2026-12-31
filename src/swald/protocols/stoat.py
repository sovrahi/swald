import asyncio
import logging
import re
from multiprocessing import Queue
from typing import Any

import stoat
from livekit import rtc
from stoat import routes as stoat_routes

from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    ChannelKind,
    EmojiPayload,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    ReactionAdded,
    ReactionRemoved,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)
from swald.mentions import (
    match_member_name,
    neutralize_everyone,
    resolve_user_mentions,
    transform_outside_code,
)
from swald.protocols.commands import CommandHandler
from swald.protocols.helpers import (
    find_custom_emoji_by_name,
    prepare_attachment_bytes,
)
from swald.protocols.livekit_voice import LiveKitVoiceConnection
from swald.protocols.voice import VoiceAdapter
from swald.recent import RecentIds

logger = logging.getLogger(__name__)


def _is_voice_channel(channel: Any) -> bool:
    if isinstance(channel, stoat.VoiceChannel):
        return True
    return (
        isinstance(channel, stoat.TextChannel)
        and getattr(channel, "voice", None) is not None
    )


async def discover_livekit_node(http_client: Any) -> str:
    """Discover a LiveKit node name"""
    if hasattr(http_client, "request"):
        try:
            payload = await http_client.request(
                stoat_routes.ROOT.compile(), token=None
            )
            if isinstance(payload, dict):
                features = payload.get("features") or {}
                livekit_feat = features.get("livekit") or features.get("voice") or {}
                nodes = livekit_feat.get("nodes") or []
                if nodes and isinstance(nodes[0], dict) and nodes[0].get("name"):
                    return str(nodes[0]["name"])
        except (stoat.HTTPException, OSError, KeyError, TypeError, ValueError):
            logger.debug("Raw Stoat root query failed, trying query_node", exc_info=True)

    if hasattr(http_client, "query_node"):
        try:
            instance = await http_client.query_node()
            voice_feat = getattr(instance.features, "voice", None)
            nodes = getattr(voice_feat, "nodes", None) or []
            if nodes:
                return str(nodes[0].name)
        except (stoat.HTTPException, OSError, KeyError, TypeError, AttributeError):
            logger.debug("Stoat query_node failed, falling back to 'worldwide'", exc_info=True)

    return "worldwide"


class StoatProtocol(CommandHandler, VoiceAdapter):
    PLATFORM_MAX_ATTACHMENT = None
    supports_voice = True

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = max_attachment_bridge

        self.bot = stoat.Client(token=token)
        self._sent_message_ids = RecentIds()
        self._ready_event = asyncio.Event()
        self._voice_links: dict[str, LiveKitVoiceConnection] = {}
        self._default_voice_node: str | None = None
        self._known_bot_ids: set[str] = set()
        self._perm_warns: dict[tuple[str, str], float] = {}

        self.bot.on(stoat.MessageCreateEvent)(self._on_message_create)
        self.bot.on(stoat.MessageUpdateEvent)(self._on_message_update)
        self.bot.on(stoat.MessageDeleteEvent)(self._on_message_delete)
        self.bot.on(stoat.MessageReactEvent)(self._on_message_react)
        self.bot.on(stoat.MessageUnreactEvent)(self._on_message_unreact)
        self.bot.on(stoat.ChannelStartTypingEvent)(self._on_typing_start)
        self.bot.on(stoat.VoiceChannelJoinEvent)(self._on_voice_join)
        self.bot.on(stoat.VoiceChannelLeaveEvent)(self._on_voice_leave)
        self.bot.on(stoat.VoiceChannelMoveEvent)(self._on_voice_move)
        self.bot.on(stoat.ReadyEvent)(self._on_ready)

    async def _on_ready(self, event: stoat.ReadyEvent):
        if self.bot.user is not None:
            self._known_bot_ids.add(str(self.bot.user.id))
        self._ready_event.set()
        logger.info("Connected to Stoat")
        logger.info(
            "Go to the Stoat interface to get the bot invite link"
        )
        containers = getattr(event, "voice_states", None) or list(
            self.bot.voice_states.values()
        )
        for container in containers:
            humans = self._count_humans_in_channel(
                str(container.channel_id), container
            )
            if humans > 0:
                self.emit_voice_state(str(container.channel_id), human_count=humans)

    async def list_channels(self) -> list[ChannelInfo]:
        channels = []
        for channel in self.bot.channels.values():
            if isinstance(channel, (stoat.TextChannel, stoat.VoiceChannel)):
                category = None
                try:
                    cat = channel.category
                    if cat:
                        category = cat.name
                except stoat.NoData:
                    pass
                guild = None
                try:
                    if channel.server:
                        guild = channel.server.name
                except Exception:
                    pass
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=category,
                    guild=guild,
                    kind="voice" if _is_voice_channel(channel) else "text",
                ))
        return channels

    def _channel_kind(self, room_id: str) -> ChannelKind:
        channel = self.bot.channels.get(room_id)
        if _is_voice_channel(channel):
            return "voice"
        return "text"

    def _channel_exists(self, room_id: str) -> bool:
        return room_id in self.bot.channels

    def _author_voice_channel_id(self, message) -> str | None:
        author = getattr(message, "author", None)
        if author is None:
            return None
        author_id = str(author.id)
        for channel_id, container in self.bot.voice_states.items():
            if author_id in container.participants:
                return str(channel_id)
        return None

    def _is_bot_user(self, user_id: str) -> bool:
        if self.bot.user is not None and str(self.bot.user.id) == user_id:
            return True
        if user_id in self._known_bot_ids:
            return True
        user = self.bot.get_user(user_id)
        if user is not None and user.bot:
            self._known_bot_ids.add(user_id)
            return True
        return False

    def _count_humans_in_channel(
        self,
        channel_id: str,
        container=None,
        *,
        exclude_user_id: str | None = None,
        include_user_id: str | None = None,
    ) -> int:
        if container is None:
            container = self.bot.voice_states.get(channel_id)
        participants: set[str] = (
            {str(uid) for uid in container.participants}
            if container is not None
            else set()
        )
        if exclude_user_id is not None:
            participants.discard(exclude_user_id)
        if include_user_id is not None:
            participants.add(include_user_id)
        return sum(1 for uid in participants if not self._is_bot_user(uid))

    async def _on_voice_join(self, event: stoat.VoiceChannelJoinEvent) -> None:
        uid = str(event.state.user_id)
        if self._is_bot_user(uid):
            return
        channel_id = str(event.channel_id)
        humans = self._count_humans_in_channel(
            channel_id, include_user_id=uid
        )
        self.emit_voice_state(
            channel_id,
            human_count=humans,
            user_id=uid,
            joined=True,
        )

    async def _on_voice_leave(self, event: stoat.VoiceChannelLeaveEvent) -> None:
        uid = str(event.user_id)
        channel_id = str(event.channel_id)
        if self.bot.user is not None and uid == str(self.bot.user.id):
            link = self._voice_links.pop(channel_id, None)
            if link is not None:
                await link.stop()
            return
        if self._is_bot_user(uid):
            return
        # stoat-py dispatches handlers before event.process() removes the user
        humans = self._count_humans_in_channel(
            channel_id, event.container, exclude_user_id=uid
        )
        self.emit_voice_state(
            channel_id,
            human_count=humans,
            user_id=uid,
            joined=False,
        )

    async def _on_voice_move(self, event: stoat.VoiceChannelMoveEvent) -> None:
        uid = str(event.user_id)
        if self._is_bot_user(uid):
            return
        from_id = str(event.from_)
        to_id = str(event.to)
        self.emit_voice_state(
            from_id,
            human_count=self._count_humans_in_channel(
                from_id, event.old_container, exclude_user_id=uid
            ),
            user_id=uid,
            joined=False,
        )
        self.emit_voice_state(
            to_id,
            human_count=self._count_humans_in_channel(
                to_id, event.new_container, include_user_id=uid
            ),
            user_id=uid,
            joined=True,
        )

    async def _discover_voice_node(self) -> str:
        if self._default_voice_node:
            return self._default_voice_node
        self._default_voice_node = await discover_livekit_node(self.bot.http)
        return self._default_voice_node

    async def _request_join_call(
        self, room_id: str, node: str | None = None
    ) -> tuple[str, str]:
        try:
            return await self.bot.http.join_call(
                room_id, node=node, force_disconnect=False
            )
        except stoat.HTTPException as exc:
            if exc.type == "UnknownNode":
                discovered = await self._discover_voice_node()
                return await self.bot.http.join_call(
                    room_id, node=discovered, force_disconnect=False
                )
            raise

    async def _warn_perm(
        self,
        channel: Any,
        perm_name: str,
        action_desc: str,
        exc: Exception | None = None,
    ) -> None:
        """Notify the Stoat channel about a missing permission."""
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
        except (stoat.HTTPException, AttributeError):
            pass

        server = None
        try:
            server = getattr(channel, "server", None)
        except stoat.NoData:
            server = None
        if server is None:
            return
        fallback_msg = (
            f"!! **swald** cannot {action_desc} in <#{channel.id}>: "
            f"I need the **{perm_name}** permission there. "
            "Ask a server admin to grant it."
        )
        for ch in getattr(server, "channels", []):
            if str(ch.id) == str(channel.id):
                continue
            if isinstance(ch, stoat.TextChannel) and not _is_voice_channel(ch):
                try:
                    await ch.send(fallback_msg)
                    return
                except stoat.HTTPException:
                    continue

    async def join_voice(self, room_id: str) -> None:
        if not self._ready_event.is_set() and getattr(self.bot, "user", None) is None:
            try:
                await asyncio.wait_for(self._ready_event.wait(), timeout=15.0)
            except TimeoutError:
                pass

        existing = self._voice_links.get(room_id)
        if existing is not None:
            if existing.room.isconnected():
                return
            await self.leave_voice(room_id)

        channel = self.bot.channels.get(room_id)
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(room_id)
            except (stoat.NotFound, stoat.Forbidden, stoat.HTTPException):
                logger.warning(
                    f"[{self.connection_id}] Cannot join voice: channel {room_id} not found"
                )
                return
        if not _is_voice_channel(channel):
            logger.warning(
                f"[{self.connection_id}] Cannot join voice: channel {room_id} is not a voice channel"
            )
            return

        vs = self.bot.voice_states.get(room_id)
        node = vs.node if (vs is not None and vs.node) else None
        try:
            token, url = await self._request_join_call(room_id, node=node)
        except stoat.Forbidden as exc:
            await self._warn_perm(
                channel, "Connect / Speak", "join this voice channel", exc
            )
            return
        except stoat.HTTPException as exc:
            if exc.type == "MissingPermission":
                await self._warn_perm(
                    channel, "Connect / Speak", "join this voice channel", exc
                )
                return
            if exc.type == "AlreadyConnected":
                logger.warning(
                    f"[{self.connection_id}] Cannot join Stoat voice channel {room_id}: "
                    "server reports AlreadyConnected"
                )
                return
            raise
        if not url:
            logger.warning(
                f"[{self.connection_id}] Stoat instance returned no LiveKit URL for {room_id}"
            )
            return

        room = rtc.Room()
        bot_id = str(self.bot.user.id) if self.bot.user is not None else None
        link = LiveKitVoiceConnection(
            room,
            room_id,
            self.on_pcm,
            bot_identity=bot_id,
        )
        await link.connect_and_start(url, token)
        self._voice_links[room_id] = link
        self.emit_voice_state(
            room_id, human_count=self._count_humans_in_channel(room_id)
        )
        logger.info(
            f"[{self.connection_id}] Joined Stoat voice channel "
            f"#{channel.name} ({room_id})"
        )

    async def leave_voice(self, room_id: str | None = None) -> None:
        if room_id is None:
            for rid in list(self._voice_links):
                await self.leave_voice(rid)
            return

        link = self._voice_links.pop(room_id, None)
        if link is None:
            return
        await link.stop()
        logger.info(f"[{self.connection_id}] Left Stoat voice channel {room_id}")

    async def send_pcm(self, room_id: str, pcm: bytes) -> None:
        link = self._voice_links.get(room_id)
        if link is not None:
            await link.push_pcm(pcm)

    async def _check_admin(self, message) -> bool:
        try:
            server = message.server
        except stoat.NoData:
            return False
        if not server:
            return False
        try:
            author = message.author
            if str(author.id) == str(server.owner_id):
                return True
            channel = await self.bot.fetch_channel(str(message.channel_id))
            member = await server.fetch_member(author.id)
            perms = channel.permissions_for(member)
            return bool(
                perms & stoat.Permissions.manage_server
                or perms & stoat.Permissions.manage_channel
            )
        except (stoat.NotFound, stoat.HTTPException, stoat.NoData):
            return False

    @property
    def _admin_permission_message(self) -> str:
        return "This command requires **Manage Server** or **Manage Channel** permissions."

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except (stoat.Forbidden, stoat.HTTPException):
            return False

    def message_parsing(self, content: str) -> str:
        if not content:
            return content

        def _replace_emoji(match: re.Match[str]) -> str:
            emoji_id = match.group(1)
            emoji = self.bot.get_emoji(emoji_id) if hasattr(self.bot, "get_emoji") else None
            name = getattr(emoji, "name", None) or "emoji"
            image = getattr(emoji, "image", None)
            url = image.url() if image and hasattr(image, "url") else f"https://cdn.stoatusercontent.com/emojis/{emoji_id}"
            return f"[{name}]({url})"

        return transform_outside_code(
            content,
            lambda seg: re.sub(r":([0-9A-Z]{26}):", _replace_emoji, seg),
        )

    async def _extract_outgoing(self, content: str, message=None) -> tuple[str, dict[str, str]]:
        if not content:
            return content, {}

        # Resolve Stoat emojis first (fetching uncached emojis if needed)
        emoji_ids = set(re.findall(r":([0-9A-Z]{26}):", content))
        emoji_map: dict[str, tuple[str, str]] = {}
        for eid in emoji_ids:
            emoji = self.bot.get_emoji(eid) if hasattr(self.bot, "get_emoji") else None
            if emoji is None and hasattr(self.bot, "fetch_emoji"):
                try:
                    emoji = await self.bot.fetch_emoji(eid)
                except stoat.HTTPException:
                    emoji = None
            name = getattr(emoji, "name", None) or "emoji"
            image = getattr(emoji, "image", None)
            url = image.url() if image and hasattr(image, "url") else f"https://cdn.stoatusercontent.com/emojis/{eid}"
            emoji_map[eid] = (name, url)

        channel_mentions: dict[str, str] = {}
        channel = getattr(message, "channel", None) if message else None
        server = getattr(channel, "server", None) if channel else None

        def _resolve_user_name(uid: str) -> str | None:
            if server and hasattr(server, "get_member"):
                member = server.get_member(uid)
                if member:
                    return getattr(member, "display_name", None) or getattr(member, "name", None)
            if hasattr(self.bot, "get_user"):
                user = self.bot.get_user(uid)
                if user:
                    return getattr(user, "display_name", None) or getattr(user, "name", None)
            return None

        def _resolve_role_name(rid: str) -> str | None:
            if server and hasattr(server, "roles"):
                for role in server.roles:
                    if str(getattr(role, "id", "")) == rid:
                        return getattr(role, "name", None)
            return None

        def _sub_segment(seg: str) -> str:
            if emoji_map:
                seg = re.sub(
                    r":([0-9A-Z]{26}):",
                    lambda m: f"[{emoji_map[m.group(1)][0]}]({emoji_map[m.group(1)][1]})"
                    if m.group(1) in emoji_map
                    else m.group(0),
                    seg,
                )
            seg = re.sub(
                r"<@([0-9A-Z]{26})>",
                lambda m: f"@{_resolve_user_name(m.group(1))}"
                if _resolve_user_name(m.group(1))
                else m.group(0),
                seg,
            )
            seg = re.sub(
                r"<(?:%|@&)([A-Za-z0-9_-]+)>",
                lambda m: f"@{_resolve_role_name(m.group(1))}"
                if _resolve_role_name(m.group(1))
                else m.group(0),
                seg,
            )
            for m in re.finditer(r"<#([A-Za-z0-9_-]+)>", seg):
                cid = m.group(1)
                if cid not in channel_mentions and hasattr(self.bot, "get_channel"):
                    ch = self.bot.get_channel(cid)
                    if ch and getattr(ch, "name", None):
                        channel_mentions[cid] = ch.name
            return seg

        return transform_outside_code(content, _sub_segment), channel_mentions

    async def _resolve_target_mentions(self, content: str | None, channel) -> str | None:
        if not content or "@" not in content:
            return content
        server = getattr(channel, "server", None)
        if server is None and getattr(channel, "server_id", None) and hasattr(self.bot, "get_server"):
            server = self.bot.get_server(channel.server_id)
        if server is None:
            return content

        members = list(getattr(server, "members", []) or [])
        candidates = [
            (
                str(m.id),
                (
                    getattr(m, "name", None),
                    getattr(m, "display_name", None),
                    getattr(m, "nickname", None),
                ),
            )
            for m in members
        ]

        # Pre-fetch any @name not found in local member cache via query_members_by_name
        extra_map: dict[str, str] = {}
        if hasattr(server, "query_members_by_name"):
            for m in re.finditer(r"(?<![<\w])@([^\s@<>`]+)", content):
                q = m.group(1).rstrip(".,:!?;)]}\"'")
                if not q or q.casefold() in {"everyone", "here", "online"}:
                    continue
                if match_member_name(q, candidates) is None and q.casefold() not in extra_map:
                    try:
                        found = await server.query_members_by_name(q)
                        found_candidates = [
                            (
                                str(fm.id),
                                (
                                    getattr(fm, "name", None),
                                    getattr(fm, "display_name", None),
                                    getattr(fm, "nickname", None),
                                ),
                            )
                            for fm in (found or [])
                        ]
                        uid = match_member_name(q, found_candidates)
                        if uid:
                            extra_map[q.casefold()] = uid
                    except stoat.HTTPException:
                        pass

        def _lookup(name: str) -> str | None:
            return match_member_name(name, candidates) or extra_map.get(name.casefold())

        resolved, _ = resolve_user_mentions(content, _lookup)
        return resolved

    async def _on_typing_start(self, event: stoat.ChannelStartTypingEvent):
        user_id = str(event.user_id)
        if user_id == str(self.bot.user.id):
            return
        self.to_bridge.put(TypingReceived(
            connection_id=self.connection_id,
            room_id=str(event.channel_id),
        ))

    async def send_typing(self, room_id):
        try:
            channel = await self.bot.fetch_channel(room_id)
            await channel.begin_typing()
        except (stoat.NotFound, stoat.HTTPException):
            pass

    async def _on_message_update(self, event: stoat.MessageUpdateEvent):
        partial = getattr(event, "message", None)
        message = getattr(event, "after", None)
        msg_id = (
            str(message.id)
            if message is not None
            else (str(partial.id) if partial is not None else "")
        )
        if not msg_id or msg_id in self._sent_message_ids:
            return
        if partial is not None:
            partial_content = getattr(partial, "content", stoat.UNDEFINED)
            if partial_content is stoat.UNDEFINED:
                return
        if message is None:
            fetch = getattr(partial, "fetch", None)
            if not callable(fetch):
                return
            try:
                message = await fetch()
            except (stoat.NotFound, stoat.HTTPException) as e:
                logger.debug(
                    f"[{self.connection_id}] Could not fetch uncached edited message {msg_id}: {e}"
                )
                return
            if message is None:
                return
        if getattr(message, "webhook", None):
            return
        author = getattr(message, "author", None)
        if getattr(author, "bot", False):
            return
        bot_user = getattr(self.bot, "user", None)
        bot_user_id = str(bot_user.id) if bot_user is not None else None
        author_id = getattr(message, "author_id", None) or getattr(author, "id", None)
        if bot_user_id and author_id and str(author_id) == bot_user_id:
            return
        content = getattr(message, "content", None)
        if not isinstance(content, str):
            return
        parsed_content, channel_mentions = await self._extract_outgoing(
            content, message
        )
        self.to_bridge.put(MessageEdited(
            connection_id=self.connection_id,
            message_id=str(message.id),
            content=parsed_content,
            channel_mentions=channel_mentions,
            room_id=str(getattr(message, "channel_id", "")),
        ))

    async def edit_message(self, room_id, message_id, content):
        self._sent_message_ids.add(str(message_id))
        try:
            if content and "@" in content:
                channel = self.bot.get_channel(room_id) if hasattr(self.bot, "get_channel") else None
                if channel is None:
                    try:
                        channel = await self.bot.fetch_channel(room_id)
                    except stoat.HTTPException:
                        channel = None
                if channel is not None:
                    content = await self._resolve_target_mentions(content, channel)
            await self.bot.http.edit_message(
                str(room_id), str(message_id), content=content
            )
        except stoat.HTTPException:
            pass

    async def _on_message_delete(self, event: stoat.MessageDeleteEvent):
        self.to_bridge.put(MessageDeleted(
            connection_id=self.connection_id,
            message_id=str(event.message_id),
            room_id=str(getattr(event, "channel_id", "")),
        ))

    async def _stoat_emoji_to_payload(self, raw_emoji: str) -> EmojiPayload:
        if re.fullmatch(r"[0-9A-Z]{26}", raw_emoji):
            emoji = (
                self.bot.get_emoji(raw_emoji)
                if hasattr(self.bot, "get_emoji")
                else None
            )
            if emoji is None and hasattr(self.bot, "fetch_emoji"):
                try:
                    emoji = await self.bot.fetch_emoji(raw_emoji)
                except stoat.HTTPException:
                    emoji = None
            name = getattr(emoji, "name", None) or raw_emoji
            return EmojiPayload(
                name=name,
                id=raw_emoji,
                animated=bool(getattr(emoji, "animated", False)),
                is_custom=True,
            )
        return EmojiPayload(name=raw_emoji, is_custom=False)

    async def _on_message_react(self, event: stoat.MessageReactEvent):
        user_id = str(event.user_id)
        if self.bot.user is not None and user_id == str(self.bot.user.id):
            return
        emoji = await self._stoat_emoji_to_payload(str(event.emoji))
        if not emoji.name:
            return
        self.to_bridge.put(ReactionAdded(
            connection_id=self.connection_id,
            room_id=str(event.channel_id),
            message_id=str(event.message_id),
            user_id=user_id,
            emoji=emoji,
        ))

    async def _on_message_unreact(self, event: stoat.MessageUnreactEvent):
        user_id = str(event.user_id)
        if self.bot.user is not None and user_id == str(self.bot.user.id):
            return
        emoji = await self._stoat_emoji_to_payload(str(event.emoji))
        if not emoji.name:
            return
        self.to_bridge.put(ReactionRemoved(
            connection_id=self.connection_id,
            room_id=str(event.channel_id),
            message_id=str(event.message_id),
            user_id=user_id,
            emoji=emoji,
        ))

    async def _resolve_stoat_emoji(
        self, emoji: EmojiPayload, room_id: str
    ) -> str | None:
        if not emoji.is_custom:
            return emoji.name
        channel = (
            self.bot.channels.get(room_id)
            if hasattr(self.bot, "channels")
            else None
        )
        server = None
        if channel is not None:
            try:
                server = getattr(channel, "server", None)
            except stoat.NoData:
                server = None
        sources: list[Any] = []
        if server is not None:
            sources.append(getattr(server, "emojis", None) or ())
        if hasattr(self.bot, "emojis"):
            raw_emojis = self.bot.emojis
            sources.append(
                raw_emojis.values() if isinstance(raw_emojis, dict) else raw_emojis
            )
        found = find_custom_emoji_by_name(emoji.name, *sources)
        if found is not None:
            return str(found.id)
        if server is not None and hasattr(server, "fetch_emojis"):
            try:
                fetched = await server.fetch_emojis()
            except stoat.HTTPException as e:
                logger.debug(
                    f"[{self.connection_id}] Could not fetch server emojis for {room_id}: {e}"
                )
                return None
            found = find_custom_emoji_by_name(emoji.name, fetched)
            if found is not None:
                return str(found.id)
        return None

    async def add_reaction(self, room_id: str, message_id: str, emoji: EmojiPayload):
        stoat_emoji = await self._resolve_stoat_emoji(emoji, room_id)
        if not stoat_emoji:
            return
        try:
            await self.bot.http.add_reaction_to_message(
                str(room_id), str(message_id), stoat_emoji
            )
        except stoat.Forbidden as e:
            channel = self.bot.channels.get(room_id)
            if channel is not None:
                await self._warn_perm(
                    channel, "React", "bridge message reactions", e
                )
        except stoat.HTTPException as e:
            if getattr(e, "type", None) == "MissingPermission":
                channel = self.bot.channels.get(room_id)
                if channel is not None:
                    await self._warn_perm(
                        channel, "React", "bridge message reactions", e
                    )
            else:
                logger.debug(f"[{self.connection_id}] Could not add reaction {emoji.name}: {e}")

    async def remove_reaction(self, room_id: str, message_id: str, emoji: EmojiPayload):
        stoat_emoji = await self._resolve_stoat_emoji(emoji, room_id)
        if not stoat_emoji:
            return
        bot_id = str(self.bot.user.id) if self.bot.user is not None else None
        try:
            await self.bot.http.remove_reactions_from_message(
                str(room_id), str(message_id), stoat_emoji, user=bot_id
            )
        except stoat.HTTPException as e:
            logger.debug(f"[{self.connection_id}] Could not remove reaction {emoji.name}: {e}")

    async def delete_message(self, room_id: str, message_id: str):
        try:
            await self.bot.http.delete_message(str(room_id), str(message_id))
        except stoat.HTTPException:
            pass

    async def _on_message_create(self, event: stoat.MessageCreateEvent):
        message = event.message

        if hasattr(message, "webhook") and message.webhook:
            return

        if message.author.bot:
            self._sent_message_ids.add(str(message.id))
            self.to_bridge.put(WebhookMessageReceived(
                connection_id=self.connection_id,
                message=MessagePayload(
                    id=str(message.id),
                    user=UserPayload(
                        id=str(message.author.id),
                        name=message.author.name,
                        avatar_url=message.author.avatar.url() if hasattr(message.author, "avatar") and message.author.avatar else "",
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
        if message.replies:
            reference = MessageReferencePayload(
                connection_id=self.connection_id,
                room_id=str(message.channel_id),
                message_id=str(message.replies[0]),
            )

        author = message.author
        avatar_url = ""
        if hasattr(author, "avatar") and author.avatar:
            avatar_url = author.avatar.url()

        try:
            stoat_attachments = message.attachments
        except stoat.NoData:
            stoat_attachments = []

        parsed_content, channel_mentions = await self._extract_outgoing(
            message.content, message
        )
        self.to_bridge.put(MessageReceived(
            connection_id=self.connection_id,
            message=MessagePayload(
                id=str(message.id),
                user=UserPayload(
                    id=str(author.id),
                    name=author.name,
                    avatar_url=avatar_url,
                ),
                reference=reference,
                content=parsed_content,
                attachments=[
                    AttachmentPayload(
                        id=str(a.id),
                        filename=a.filename or "unknown",
                        url=a.url(),
                        size=a.size or 0,
                    )
                    for a in stoat_attachments
                ],
                room_id=str(message.channel_id),
                connection_id=self.connection_id,
                channel_mentions=channel_mentions,
                pings_everyone=bool(
                    getattr(getattr(message, "flags", None), "mention_everyone", False)
                ),
            ),
        ))

    async def _can_ping_everyone(self, channel) -> bool:
        server = getattr(channel, "server", None)
        if server is None or self.bot.user is None:
            return False
        try:
            member = server.get_member(self.bot.user.id)
            if member is None:
                member = await server.fetch_member(self.bot.user.id)
            perms = channel.permissions_for(member)
            return bool(perms & stoat.Permissions.mention_everyone)
        except (stoat.NotFound, stoat.HTTPException, stoat.NoData, AttributeError):
            return False

    async def send_message(self, room_id: str, message, reply_to: str | None = None) -> str | None:
        channel = await self.bot.fetch_channel(room_id)

        attachments, extra_content_parts = await prepare_attachment_bytes(
            room_id, self.connection_id, self.max_attachment_bridge, message
        )

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail

        content = await self._resolve_target_mentions(content, channel)

        pings_everyone = bool(getattr(message, "pings_everyone", False))
        if pings_everyone:
            pings_everyone = await self._can_ping_everyone(channel)
            if not pings_everyone and content:
                content = neutralize_everyone(content)

        replies = None
        if reply_to:
            replies = [stoat.Reply(id=reply_to, fail_if_not_exists=False)]

        masquerade = stoat.MessageMasquerade(
            name=message.user.name[:32],
            avatar=message.user.avatar_url[:256] if message.user.avatar_url else None,
        )

        send_kwargs: dict[str, Any] = {
            "attachments": attachments if attachments else None,
            "replies": replies,
            "masquerade": masquerade,
            "mention_everyone": pings_everyone,
            "mention_online": False,
        }
        if content:
            send_kwargs["content"] = content

        try:
            sent_message = await channel.send(**send_kwargs)
        except stoat.HTTPException as e:
            logger.warning(
                f"[{self.connection_id}] Masquerade send failed: {e}"
            )
            prefix = "I lack the masquerade permission, sending as myself\n"
            try:
                sent_message = await channel.send(
                    content=prefix + (content or ""),
                    attachments=attachments if attachments else None,
                    replies=replies,
                    mention_everyone=pings_everyone,
                )
            except stoat.Forbidden as e:
                await self._warn_perm(
                    channel,
                    "Send Messages",
                    "relay messages from other platforms",
                    e,
                )
                return None
            except stoat.HTTPException as e:
                if getattr(e, "type", None) == "MissingPermission":
                    await self._warn_perm(
                        channel,
                        "Send Messages",
                        "relay messages from other platforms",
                        e,
                    )
                else:
                    logger.error(
                        f"[{self.connection_id}] Failed to send to {room_id}: {e}"
                    )
                return None
        if sent_message:
            self._sent_message_ids.add(str(sent_message.id))
        return str(sent_message.id) if sent_message else None

    async def start(self):
        await self.bot.start()
