from __future__ import annotations

import asyncio
import dataclasses
import logging
import multiprocessing
import re
import time
import uuid

from swald.database import Database
from swald.mentions import replace_channel_mentions
from swald.ipc import (
    AddReaction,
    AttachmentPayload,
    ChannelInfo,
    ChannelKind,
    ChannelsList,
    CommandRequest,
    CommandResponse,
    CreateThread,
    CreateThreadResult,
    DeleteMessage,
    EditMessage,
    ListChannels,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    ReactionAdded,
    ReactionRemoved,
    RemoveReaction,
    SendMessage,
    SendMessageResult,
    SendTyping,
    ThreadCreated,
    ThreadDeleted,
    ThreadUpdated,
    TypingReceived,
    UpdateThread,
    UserPayload,
    VoiceAudioFrame,
    VoiceJoin,
    VoiceLeave,
    VoiceStateUpdate,
    WebhookMessageReceived,
)
from swald.voice import (
    DEFAULT_VOICE_IDLE_SECONDS,
    VOICE_FRAME_DURATION_MS,
    VoiceSession,
)

logger = logging.getLogger(__name__)

CODE_EXPIRY_SECONDS = 300


def _generate_code(length: int = 8) -> str:
    import secrets
    import string
    return "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(length))


class Bridge:
    def __init__(self, database: Database, prefix: str = "!bridge "):
        self.database = database
        self.prefix = prefix
        self.protocol_queues: dict[str, multiprocessing.Queue] = {}
        self.protocol_from_queues: dict[str, multiprocessing.Queue] = {}
        self.protocol_types: dict[str, str] = {}
        self._send_counter = 0
        self._pending_sends: dict[int, asyncio.Future] = {}
        self._pending_creates: dict[int, asyncio.Future] = {}
        self._pending_lists: dict[int, asyncio.Future] = {}
        self._deleted_message_ids: dict[str, float] = {}
        self._DELETED_MAX_SIZE = 10000
        self._DELETED_TTL = 300
        self._pending_autolinks: dict[str, list[tuple[str, str, str, str, str]]] = {}
        self._fuzzy_matches: list[dict] = []
        self._FUZZY_TTL = 100
        self._pending_errors: dict[str, asyncio.TimerHandle] = {}
        self._own_thread_ids: dict[tuple[str, str], float] = {}
        self._OWN_THREAD_TTL = 3600
        self._recent_thread_creates: dict[tuple[str, str, str], float] = {}
        self._RECENT_CREATE_TTL = 120
        self._in_flight_threads: dict[tuple[str, str], asyncio.Event] = {}
        self._in_flight_wait_timeout: float = 25.0
        self._pending_thread_messages: dict[tuple[str, str], list[MessageReceived]] = {}
        self._MAX_PENDING_THREAD_MESSAGES = 50
        self._recent_thread_updates: dict[
            tuple[str, str], list[tuple[str | None, bool | None, bool | None, float]]
        ] = {}
        self._THREAD_UPDATE_ECHO_TTL = 10.0
        self._recent_message_edits: dict[
            tuple[str, str], list[tuple[str, float]]
        ] = {}
        self._MESSAGE_EDIT_ECHO_TTL = 15.0
        self._room_kinds: dict[tuple[str, str], ChannelKind] = {}
        self._room_guilds: dict[tuple[str, str], str | None] = {}
        self._bridge_kinds: dict[str, ChannelKind] = {}
        self._code_kinds: dict[str, ChannelKind] = {}
        self._voice_participants: dict[tuple[str, str], set[str]] = {}
        self._voice_counts: dict[tuple[str, str], int] = {}
        self._voice_sessions: dict[str, VoiceSession] = {}
        self._voice_room_to_bridge: dict[tuple[str, str], str] = {}
        self._voice_mixer_task: asyncio.Task | None = None
        self._voice_idle_seconds: float = DEFAULT_VOICE_IDLE_SECONDS

    def _remember_own_thread(self, connection_id: str, thread_id: str) -> None:
        now = time.monotonic()
        self._own_thread_ids[(connection_id, str(thread_id))] = now
        if len(self._own_thread_ids) > 10000:
            cutoff = now - self._OWN_THREAD_TTL
            self._own_thread_ids = {
                key: ts for key, ts in self._own_thread_ids.items() if ts >= cutoff
            }

    def _is_own_thread(self, connection_id: str, thread_id: str) -> bool:
        created_at = self._own_thread_ids.get((connection_id, str(thread_id)))
        return (
            created_at is not None
            and created_at >= time.monotonic() - self._OWN_THREAD_TTL
        )

    @staticmethod
    def _normalize_thread_name(name: str) -> str:
        return (name or "")[:100].casefold()

    def _is_pending_own_create(
        self, connection_id: str, room_id: str, name: str
    ) -> bool:
        key = (connection_id, room_id, self._normalize_thread_name(name))
        deadline = self._recent_thread_creates.get(key)
        if deadline is None:
            return False
        if deadline < time.monotonic():
            self._recent_thread_creates.pop(key, None)
            return False
        return True

    def register_protocol_queue(
        self,
        connection_id: str,
        to_bridge: multiprocessing.Queue,
        from_bridge: multiprocessing.Queue,
        protocol_type: str | None = None,
    ):
        self.protocol_queues[connection_id] = to_bridge
        self.protocol_from_queues[connection_id] = from_bridge
        if protocol_type is not None:
            self.protocol_types[connection_id] = protocol_type

    def _from_queue(self, connection_id: str) -> multiprocessing.Queue | None:
        return self.protocol_from_queues.get(connection_id)

    def _is_spacebar(self, connection_id: str) -> bool:
        return self.protocol_types.get(connection_id) == "spacebar"

    async def close(self) -> None:
        for bridge_id in list(self._voice_sessions):
            self._leave_voice_session(bridge_id)
        if self._voice_mixer_task is not None:
            self._voice_mixer_task.cancel()
            self._voice_mixer_task = None

    async def handle_event(self, event):
        if isinstance(event, VoiceAudioFrame):
            self._on_voice_audio_frame(event)
        elif isinstance(event, VoiceStateUpdate):
            await self._on_voice_state_update(event)
        elif isinstance(event, SendMessageResult):
            self._resolve_send(event)
        elif isinstance(event, CreateThreadResult):
            self._resolve_create(event)
        elif isinstance(event, ChannelsList):
            self._resolve_list_channels(event)
        elif isinstance(event, ThreadCreated):
            await self._on_thread_created(event)
        elif isinstance(event, ThreadUpdated):
            await self._on_thread_updated(event)
        elif isinstance(event, ThreadDeleted):
            await self._on_thread_deleted(event)
        elif isinstance(event, ReactionAdded):
            await self._on_reaction_added(event)
        elif isinstance(event, ReactionRemoved):
            await self._on_reaction_removed(event)
        elif isinstance(event, WebhookMessageReceived):
            await self._on_webhook_message(event)
        elif isinstance(event, MessageReceived):
            await self._on_message_received(event)
        elif isinstance(event, MessageDeleted):
            await self._on_message_deleted(event)
        elif isinstance(event, MessageEdited):
            await self._on_message_edited(event)
        elif isinstance(event, TypingReceived):
            await self._on_typing_received(event)
        elif isinstance(event, CommandRequest):
            await self._on_command(event)

    def _resolve_create(self, event: CreateThreadResult):
        future = self._pending_creates.pop(event.request_id, None)
        if future and not future.done():
            future.set_result((event.thread_id, event.first_message_id))

    def _resolve_send(self, event: SendMessageResult):
        future = self._pending_sends.pop(event.request_id, None)
        if future and not future.done():
            future.set_result(event.message_id)

    def _resolve_list_channels(self, event: ChannelsList):
        future = self._pending_lists.pop(event.request_id, None)
        if future and not future.done():
            future.set_result(event.channels)

    def _cleanup_deleted_cache(self, now: float):
        if len(self._deleted_message_ids) > self._DELETED_MAX_SIZE:
            expired = [
                k for k, t in self._deleted_message_ids.items()
                if now - t > self._DELETED_TTL
            ]
            for k in expired:
                del self._deleted_message_ids[k]

    async def _try_fuzzy_match(self, msg, connection_id: str):
        now = time.time()
        remaining = []

        for pending in self._fuzzy_matches:
            if now - pending["timestamp"] > self._FUZZY_TTL:
                continue

            if pending["target_connection_id"] != connection_id:
                remaining.append(pending)
                continue

            if pending["target_room_id"] != msg.room_id:
                remaining.append(pending)
                continue

            if pending["content"] != msg.content:
                remaining.append(pending)
                continue

            if pending["user_name"] != msg.user.name:
                remaining.append(pending)
                continue

            logger.info(
                f"[bridge] Fuzzy match: {pending['internal_id']} -> "
                f"{connection_id}:{msg.id}"
            )

            error_key = f"{pending['source_connection_id']}:{pending['source_message_id']}"
            pending_handle = self._pending_errors.pop(error_key, None)
            if pending_handle:
                pending_handle.cancel()

            await self.database.record_bridged_message(
                pending["source_connection_id"],
                pending["source_message_id"],
                pending["bridge_id"],
                pending["target_connection_id"],
                msg.id,
                source_room_id=pending.get("source_room_id", ""),
                target_room_id=pending["target_room_id"],
            )
            continue

        self._fuzzy_matches = remaining

    async def _on_webhook_message(self, event: WebhookMessageReceived):
        await self._try_fuzzy_match(event.message, event.connection_id)

    async def _download_attachments(self, attachments: list[AttachmentPayload]):
        import aiohttp

        async with aiohttp.ClientSession() as session:
            for attachment in attachments:
                if attachment.data is not None:
                    continue
                logger.info(
                    f"[bridge] Downloading {attachment.filename} "
                    f"from {attachment.url}"
                )
                try:
                    async with session.get(attachment.url) as resp:
                        attachment.data = await resp.read()
                except Exception:
                    logger.exception(
                        f"[bridge] Failed to download {attachment.filename}"
                    )

    async def _on_thread_created(self, event: ThreadCreated):
        if not event.newly_created:
            return

        if self._is_own_thread(event.connection_id, event.thread_id):
            logger.info(
                f"[{event.connection_id}] Ignoring thread we created: "
                f"{event.thread_id}"
            )
            return

        if self._is_pending_own_create(
            event.connection_id, event.parent_room_id, event.name
        ):
            self._remember_own_thread(event.connection_id, event.thread_id)
            logger.info(
                f"[{event.connection_id}] Ignoring echo of in-flight thread "
                f"we are creating: {event.name} ({event.thread_id})"
            )
            return

        if await self.database.get_thread_bridge(
            event.connection_id, event.thread_id
        ):
            logger.info(
                f"[{event.connection_id}] Thread {event.thread_id} is "
                "already bridged, ignoring"
            )
            return

        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, event.parent_room_id
        )
        if not matching_bridges:
            return

        thread_key = (event.connection_id, event.thread_id)
        if thread_key in self._in_flight_threads:
            return
        ready_event = asyncio.Event()
        self._in_flight_threads[thread_key] = ready_event

        try:
            logger.info(
                f"[{event.connection_id}] New thread: {event.name} "
                f"({event.thread_id}) in {event.parent_room_id}"
            )

            if event.first_message and event.first_message.attachments:
                await self._download_attachments(event.first_message.attachments)

            for bridge_id in matching_bridges:
                rooms = await self.database.get_bridge_rooms(bridge_id)
                created_threads: list[tuple[str, str, str | None]] = []

                for target_conn_id, target_room_id in rooms:
                    if (target_conn_id, target_room_id) == (
                        event.connection_id, event.parent_room_id
                    ):
                        continue

                    queue = self._from_queue(target_conn_id)
                    if not queue:
                        logger.warning(
                            f"[bridge] No from_queue for connection_id={target_conn_id}"
                        )
                        continue

                    target_starter_msg_id = None
                    if event.starter_message_id and not event.is_forum_post:
                        starter_links = await self.database.get_message_links(
                            event.connection_id, event.starter_message_id
                        )
                        for sl in starter_links:
                            if (
                                sl["bridge_id"] == bridge_id
                                and sl["linked_connection_id"] == target_conn_id
                            ):
                                target_starter_msg_id = sl["linked_message_id"]
                                break

                    target_first_msg = event.first_message
                    if target_first_msg is not None:
                        translated = await self._translate_channel_mentions(
                            target_first_msg.content,
                            event.connection_id,
                            target_conn_id,
                            getattr(target_first_msg, "channel_mentions", {}),
                        )
                        if translated != target_first_msg.content:
                            target_first_msg = dataclasses.replace(
                                target_first_msg, content=translated
                            )

                    self._send_counter += 1
                    request_id = self._send_counter
                    internal_id = uuid.uuid4().hex[:8]
                    loop = asyncio.get_event_loop()
                    future = loop.create_future()
                    self._pending_creates[request_id] = future

                    create_key = (
                        target_conn_id,
                        target_room_id,
                        self._normalize_thread_name(event.name),
                    )
                    self._recent_thread_creates[create_key] = (
                        time.monotonic() + self._RECENT_CREATE_TTL
                    )
                    if len(self._recent_thread_creates) > 1000:
                        now = time.monotonic()
                        self._recent_thread_creates = {
                            key: deadline
                            for key, deadline in self._recent_thread_creates.items()
                            if deadline >= now
                        }

                    queue.put(CreateThread(
                        request_id=request_id,
                        internal_id=internal_id,
                        room_id=target_room_id,
                        name=event.name,
                        message=target_first_msg,
                        starter_message_id=target_starter_msg_id,
                        applied_tags=list(event.applied_tags),
                    ))

                    try:
                        thread_id, first_message_id = await asyncio.wait_for(
                            future, timeout=20
                        )
                    except TimeoutError:
                        self._pending_creates.pop(request_id, None)
                        self._recent_thread_creates.pop(create_key, None)
                        logger.warning(
                            f"[bridge] CreateThread {internal_id} "
                            f"{event.connection_id}:{event.parent_room_id} -> "
                            f"{target_conn_id}:{target_room_id}, Timeout"
                        )
                        continue

                    self._recent_thread_creates.pop(create_key, None)

                    if not thread_id:
                        logger.info(
                            f"[bridge] CreateThread {internal_id} not supported "
                            f"for {target_conn_id}:{target_room_id}"
                        )
                        continue

                    self._remember_own_thread(target_conn_id, thread_id)
                    self._room_kinds[(target_conn_id, thread_id)] = "text"
                    created_threads.append(
                        (target_conn_id, thread_id, first_message_id)
                    )
                    logger.info(
                        f"[bridge] Created mirror thread {internal_id} "
                        f"{event.connection_id}:{event.thread_id} <-> "
                        f"{target_conn_id}:{thread_id}"
                    )

                if not created_threads:
                    continue

                thread_bridge_id = f"th-{uuid.uuid4().hex[:8]}"
                bridge_members = [(event.connection_id, event.thread_id)] + [
                    (tc, tid) for tc, tid, _ in created_threads
                ]
                await self.database.create_thread_bridge(
                    thread_bridge_id, bridge_id, bridge_members
                )
                self._room_kinds[(event.connection_id, event.thread_id)] = "text"
                self._bridge_kinds[thread_bridge_id] = "text"

                # Link embedded first messages (or send them if target didn't embed)
                if event.first_message:
                    linked_openers: list[tuple[str, str, str]] = [
                        (event.connection_id, event.thread_id, event.first_message.id)
                    ]
                    for target_conn_id, tid, first_message_id in created_threads:
                        target_mid = first_message_id
                        if not target_mid:
                            # Target created an empty thread without embedding the opener
                            queue = self._from_queue(target_conn_id)
                            if not queue:
                                continue
                            target_mid = await self._send_single_message(
                                queue,
                                event.connection_id,
                                event.first_message,
                                target_conn_id,
                                tid,
                                reply_to=None,
                            )
                        if target_mid:
                            await self.database.record_bridged_message(
                                event.connection_id,
                                event.first_message.id,
                                thread_bridge_id,
                                target_conn_id,
                                target_mid,
                                source_room_id=event.thread_id,
                                target_room_id=tid,
                            )
                            linked_openers.append((target_conn_id, tid, target_mid))
                    # Link sibling target openers pairwise for 3+ way bridges
                    for i in range(1, len(linked_openers)):
                        c1, r1, m1 = linked_openers[i]
                        for j in range(i + 1, len(linked_openers)):
                            c2, r2, m2 = linked_openers[j]
                            await self.database.add_message_link(
                                c1, m1, thread_bridge_id, c2, m2,
                                room_id=r1, linked_room_id=r2,
                            )
                            await self.database.add_message_link(
                                c2, m2, thread_bridge_id, c1, m1,
                                room_id=r2, linked_room_id=r1,
                            )
        finally:
            ready_event.set()
            self._in_flight_threads.pop(thread_key, None)
            queued = self._pending_thread_messages.pop(thread_key, [])
            for queued_event in queued:
                await self._on_message_received(queued_event)

    async def _on_thread_updated(self, event: ThreadUpdated):
        key = (event.connection_id, event.thread_id)
        now = time.monotonic()
        pending_echoes = self._recent_thread_updates.get(key)
        if pending_echoes:
            fresh = [
                entry for entry in pending_echoes
                if now - entry[3] <= self._THREAD_UPDATE_ECHO_TTL
            ]
            matched_idx = None
            for idx, (e_name, e_arch, e_lock, _ts) in enumerate(fresh):
                if (
                    e_name == event.name
                    and e_arch == event.archived
                    and e_lock == event.locked
                ):
                    matched_idx = idx
                    break
            if matched_idx is not None:
                fresh.pop(matched_idx)
                if fresh:
                    self._recent_thread_updates[key] = fresh
                else:
                    self._recent_thread_updates.pop(key, None)
                return
            if fresh:
                self._recent_thread_updates[key] = fresh
            else:
                self._recent_thread_updates.pop(key, None)

        thread_bridge_id = await self.database.get_thread_bridge(
            event.connection_id, event.thread_id
        )
        if not thread_bridge_id:
            return

        rooms = await self.database.get_bridge_rooms(thread_bridge_id)
        for target_conn_id, target_thread_id in rooms:
            if (target_conn_id, target_thread_id) == key:
                continue
            queue = self._from_queue(target_conn_id)
            if not queue:
                continue
            target_key = (target_conn_id, target_thread_id)
            entries = [
                entry for entry in self._recent_thread_updates.get(target_key, [])
                if now - entry[3] <= self._THREAD_UPDATE_ECHO_TTL
            ]
            entries.append((event.name, event.archived, event.locked, now))
            self._recent_thread_updates[target_key] = entries
            queue.put(UpdateThread(
                thread_id=target_thread_id,
                name=event.name,
                archived=event.archived,
                locked=event.locked,
            ))

    async def _on_thread_deleted(self, event: ThreadDeleted):
        logger.info(
            f"[{event.connection_id}] Thread deleted: {event.thread_id}"
        )
        thread_bridge_id = await self.database.get_thread_bridge(
            event.connection_id, event.thread_id
        )
        if thread_bridge_id:
            deleted = await self.database.leave_bridge(
                thread_bridge_id, event.connection_id, event.thread_id
            )
            if not deleted:
                remaining = await self.database.get_bridge_rooms(thread_bridge_id)
                if len(remaining) <= 1:
                    for rem_conn, rem_room in remaining:
                        await self.database.leave_bridge(
                            thread_bridge_id, rem_conn, rem_room
                        )
                    self._bridge_kinds.pop(thread_bridge_id, None)
            else:
                self._bridge_kinds.pop(thread_bridge_id, None)
        await self.database.remove_thread_links(
            event.connection_id, event.thread_id
        )

    async def _send_single_message(
        self,
        queue: multiprocessing.Queue,
        source_connection_id: str,
        msg: MessagePayload,
        target_conn_id: str,
        target_room_id: str,
        reply_to: str | None = None,
    ) -> str | None:
        self._send_counter += 1
        request_id = self._send_counter
        internal_id = uuid.uuid4().hex[:8]
        loop = asyncio.get_event_loop()
        future = loop.create_future()
        self._pending_sends[request_id] = future

        translated_content = await self._translate_channel_mentions(
            msg.content,
            source_connection_id,
            target_conn_id,
            getattr(msg, "channel_mentions", {}),
        )
        target_msg = (
            dataclasses.replace(msg, content=translated_content)
            if translated_content != msg.content
            else msg
        )

        queue.put(SendMessage(
            request_id=request_id,
            internal_id=internal_id,
            room_id=target_room_id,
            message=target_msg,
            reply_to=reply_to,
        ))

        try:
            return await asyncio.wait_for(future, timeout=15)
        except TimeoutError:
            self._pending_sends.pop(request_id, None)
            logger.warning(
                f"[bridge] Queue {internal_id} "
                f"{source_connection_id}:{msg.room_id} -> "
                f"{target_conn_id}:{target_room_id} - Timeout"
            )
            return None

    async def _translate_channel_mentions(
        self,
        content: str,
        source_connection_id: str,
        target_connection_id: str,
        channel_mentions: dict[str, str],
    ) -> str:
        if not content or "<#" not in content:
            return content
        channel_ids = set(re.findall(r"<#([A-Za-z0-9_-]+)>", content))
        channel_map: dict[str, str] = {}
        for cid in channel_ids:
            linked = await self.database.get_linked_room_id(
                source_connection_id, cid, target_connection_id
            )
            if linked:
                channel_map[cid] = linked
        return replace_channel_mentions(content, channel_map, channel_mentions)

    async def _on_message_received(self, event: MessageReceived):
        msg = event.message

        await self._try_fuzzy_match(msg, event.connection_id)

        logger.info(
            f"[{event.connection_id}] {msg.id} by "
            f"{msg.user.name} in {msg.room_id}"
        )

        if not msg.content and not msg.attachments:
            logger.warning(
                f"[{event.connection_id}] Ignoring empty message "
                f"in room {msg.room_id}"
            )
            return

        if msg.attachments:
            await self._download_attachments(msg.attachments)

        thread_key = (event.connection_id, msg.room_id)
        in_flight = self._in_flight_threads.get(thread_key)
        if in_flight is not None:
            try:
                await asyncio.wait_for(
                    in_flight.wait(), timeout=self._in_flight_wait_timeout
                )
            except TimeoutError:
                if thread_key in self._in_flight_threads:
                    pending_list = self._pending_thread_messages.setdefault(
                        thread_key, []
                    )
                    if len(pending_list) < self._MAX_PENDING_THREAD_MESSAGES:
                        logger.warning(
                            f"[bridge] Thread {event.connection_id}:{msg.room_id} "
                            "still creating; queuing message for replay"
                        )
                        pending_list.append(event)
                    else:
                        logger.warning(
                            f"[bridge] Pending message buffer full for "
                            f"{event.connection_id}:{msg.room_id}; dropping {msg.id}"
                        )
                    return

        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, msg.room_id
        )

        for bridge_id in matching_bridges:
            if await self.database.has_been_traversed(
                event.connection_id, msg.id, bridge_id
            ):
                continue

            rooms = await self.database.get_bridge_rooms(bridge_id)
            sent_peers: list[tuple[str, str, str]] = []

            for target_conn_id, target_room_id in rooms:
                if (target_conn_id, target_room_id) == (
                    event.connection_id, msg.room_id
                ):
                    continue

                queue = self._from_queue(target_conn_id)
                if not queue:
                    logger.warning(
                        f"[bridge] No from_queue for connection_id={target_conn_id}"
                    )
                    continue

                reply_to = None
                if msg.reference:
                    ref_links = await self.database.get_message_links(
                        msg.reference.connection_id,
                        msg.reference.message_id,
                    )
                    for link in ref_links:
                        if (
                            link["bridge_id"] == bridge_id
                            and link["linked_connection_id"] == target_conn_id
                        ):
                            reply_to = link["linked_message_id"]
                            break

                self._send_counter += 1
                request_id = self._send_counter
                internal_id = uuid.uuid4().hex[:8]
                loop = asyncio.get_event_loop()
                future = loop.create_future()
                self._pending_sends[request_id] = future

                translated_content = await self._translate_channel_mentions(
                    msg.content,
                    event.connection_id,
                    target_conn_id,
                    getattr(msg, "channel_mentions", {}),
                )
                target_msg = (
                    dataclasses.replace(msg, content=translated_content)
                    if translated_content != msg.content
                    else msg
                )

                queue.put(SendMessage(
                    request_id=request_id,
                    internal_id=internal_id,
                    room_id=target_room_id,
                    message=target_msg,
                    reply_to=reply_to,
                ))

                try:
                    sent_message_id = await asyncio.wait_for(
                        future, timeout=15
                    )
                except TimeoutError:
                    self._pending_sends.pop(request_id, None)
                    logger.warning(
                        f"[bridge] Queue {internal_id} "
                        f"{event.connection_id}:{msg.room_id} -> "
                        f"{target_conn_id}:{target_room_id} - Timeout"
                    )
                    sent_message_id = None

                if not sent_message_id:
                    self._fuzzy_matches.append({
                        "source_connection_id": event.connection_id,
                        "source_room_id": msg.room_id,
                        "source_message_id": msg.id,
                        "bridge_id": bridge_id,
                        "target_connection_id": target_conn_id,
                        "target_room_id": target_room_id,
                        "internal_id": internal_id,
                        "content": msg.content,
                        "user_name": msg.user.name,
                        "timestamp": time.time(),
                    })

                    source_queue = self._from_queue(event.connection_id)
                    error_key = f"{event.connection_id}:{msg.id}"
                    if source_queue and error_key not in self._pending_errors:
                        def _send_error(q, m, tc):
                            error_msg = f"Your message wasn't delivered on {tc} because of an error"
                            q.put(SendMessage(
                                request_id=0,
                                internal_id="error",
                                room_id=m.room_id,
                                message=MessagePayload(
                                    id="",
                                    user=UserPayload(id="", name="swald"),
                                    reference=None,
                                    content=error_msg,
                                    attachments=[],
                                    room_id=m.room_id,
                                    connection_id=m.connection_id,
                                ),
                            ))

                        loop = asyncio.get_event_loop()
                        handle = loop.call_later(
                            self._FUZZY_TTL,
                            lambda q=source_queue, m=msg, tc=target_conn_id: _send_error(q, m, tc),
                        )
                        self._pending_errors[error_key] = handle
                    continue

                logger.info(
                    f"[bridge] Queue {internal_id} "
                    f"{event.connection_id}:{msg.room_id} -> "
                    f"{target_conn_id}:{target_room_id}"
                )

                await self.database.record_bridged_message(
                    event.connection_id,
                    msg.id,
                    bridge_id,
                    target_conn_id,
                    sent_message_id,
                    source_room_id=msg.room_id,
                    target_room_id=target_room_id,
                )
                sent_peers.append((target_conn_id, target_room_id, sent_message_id))

            # Link sibling copies pairwise so 3+ way replies/reactions/edits/deletes work from any side
            for i in range(len(sent_peers)):
                c1, r1, m1 = sent_peers[i]
                for j in range(i + 1, len(sent_peers)):
                    c2, r2, m2 = sent_peers[j]
                    await self.database.add_message_link(
                        c1, m1, bridge_id, c2, m2,
                        room_id=r1, linked_room_id=r2,
                    )
                    await self.database.add_message_link(
                        c2, m2, bridge_id, c1, m1,
                        room_id=r2, linked_room_id=r1,
                    )

    async def _on_message_deleted(self, event: MessageDeleted):
        msg_key = f"{event.connection_id}:{event.message_id}"
        now = time.time()

        self._cleanup_deleted_cache(now)

        if msg_key in self._deleted_message_ids:
            return

        logger.info(
            f"[{event.connection_id}] Message deleted: {event.message_id}"
        )

        links = await self.database.delete_bridged_message(
            event.connection_id, event.message_id
        )

        if not links:
            logger.debug(
                f"[bridge] No links found for delete "
                f"{event.connection_id}:{event.message_id}"
            )
            return

        self._deleted_message_ids[msg_key] = now

        for link in links:
            queue = self._from_queue(link["linked_connection_id"])
            if not queue:
                logger.warning(
                    f"[bridge] No queue for "
                    f"{link['linked_connection_id']}"
                )
                continue
            linked_room_id = link.get("linked_room_id") or ""
            room_ids = (
                [linked_room_id]
                if linked_room_id
                else await self.database.get_room_ids(
                    link["bridge_id"], link["linked_connection_id"]
                )
            )
            for target_room_id in room_ids:
                logger.info(
                    f"[bridge] Propagating delete to "
                    f"{link['linked_connection_id']}:{target_room_id} "
                    f"message {link['linked_message_id']}"
                )
                queue.put(DeleteMessage(
                    room_id=target_room_id,
                    message_id=link["linked_message_id"],
                ))

    async def _on_message_edited(self, event: MessageEdited):
        now = time.monotonic()
        edit_key = (event.connection_id, event.message_id)
        pending_edits = self._recent_message_edits.get(edit_key)
        if pending_edits:
            alive = [(c, exp) for c, exp in pending_edits if exp >= now]
            matched_idx = next(
                (i for i, (c, _) in enumerate(alive) if c == event.content),
                None,
            )
            if matched_idx is not None:
                alive.pop(matched_idx)
                if alive:
                    self._recent_message_edits[edit_key] = alive
                else:
                    self._recent_message_edits.pop(edit_key, None)
                logger.debug(
                    f"[bridge] Ignoring echoed edit for "
                    f"{event.connection_id}:{event.message_id}"
                )
                return
            if alive:
                self._recent_message_edits[edit_key] = alive
            else:
                self._recent_message_edits.pop(edit_key, None)

        logger.info(
            f"[{event.connection_id}] Message edited: {event.message_id}"
        )
        links = await self.database.get_message_links(
            event.connection_id, event.message_id
        )
        if not links:
            return

        if len(self._recent_message_edits) > 2000:
            self._recent_message_edits = {
                k: [(c, exp) for c, exp in entries if exp >= now]
                for k, entries in self._recent_message_edits.items()
            }
            self._recent_message_edits = {
                k: v for k, v in self._recent_message_edits.items() if v
            }

        for link in links:
            queue = self._from_queue(link["linked_connection_id"])
            if not queue:
                continue
            linked_room_id = link.get("linked_room_id") or ""
            room_ids = (
                [linked_room_id]
                if linked_room_id
                else await self.database.get_room_ids(
                    link["bridge_id"], link["linked_connection_id"]
                )
            )
            for target_room_id in room_ids:
                logger.info(
                    f"[bridge] Propagating edit to "
                    f"{link['linked_connection_id']}:{target_room_id} "
                    f"message {link['linked_message_id']}"
                )
                translated_content = await self._translate_channel_mentions(
                    event.content,
                    event.connection_id,
                    link["linked_connection_id"],
                    getattr(event, "channel_mentions", {}),
                )
                target_key = (link["linked_connection_id"], link["linked_message_id"])
                target_entries = [
                    (c, exp)
                    for c, exp in self._recent_message_edits.get(target_key, ())
                    if exp >= now
                ]
                target_entries.append(
                    (translated_content, now + self._MESSAGE_EDIT_ECHO_TTL)
                )
                self._recent_message_edits[target_key] = target_entries
                queue.put(EditMessage(
                    room_id=target_room_id,
                    message_id=link["linked_message_id"],
                    content=translated_content,
                ))

    async def _on_reaction_added(self, event: ReactionAdded):
        links = await self.database.get_message_links(
            event.connection_id, event.message_id
        )
        if not links:
            return

        emoji_key = event.emoji.key
        for link in links:
            target_conn = link["linked_connection_id"]
            queue = self._from_queue(target_conn)
            if not queue:
                continue
            linked_room_id = link.get("linked_room_id") or ""
            room_ids = (
                [linked_room_id]
                if linked_room_id
                else await self.database.get_room_ids(
                    link["bridge_id"], target_conn
                )
            )
            for target_room_id in room_ids:
                should_add = await self.database.add_bridged_reaction(
                    link["bridge_id"],
                    event.connection_id,
                    event.message_id,
                    event.user_id,
                    emoji_key,
                    target_conn,
                    target_room_id,
                    link["linked_message_id"],
                )
                if should_add:
                    queue.put(AddReaction(
                        room_id=target_room_id,
                        message_id=link["linked_message_id"],
                        emoji=event.emoji,
                    ))

    async def _on_reaction_removed(self, event: ReactionRemoved):
        to_remove = await self.database.remove_bridged_reaction(
            event.connection_id,
            event.message_id,
            event.user_id,
            event.emoji.key,
        )
        for target_conn, target_room_id, target_msg_id in to_remove:
            queue = self._from_queue(target_conn)
            if not queue:
                continue
            queue.put(RemoveReaction(
                room_id=target_room_id,
                message_id=target_msg_id,
                emoji=event.emoji,
            ))

    async def _on_typing_received(self, event: TypingReceived):
        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, event.room_id
        )
        for bridge_id in matching_bridges:
            rooms = await self.database.get_bridge_rooms(bridge_id)
            for target_conn_id, target_room_id in rooms:
                if (target_conn_id, target_room_id) == (
                    event.connection_id, event.room_id
                ):
                    continue
                queue = self._from_queue(target_conn_id)
                if queue:
                    queue.put(SendTyping(room_id=target_room_id))

    async def _request_list_channels(
        self, connection_id: str, timeout: float = 10.0
    ) -> list[ChannelInfo]:
        queue = self._from_queue(connection_id)
        if not queue:
            return []

        self._send_counter += 1
        request_id = self._send_counter
        loop = asyncio.get_event_loop()
        future = loop.create_future()
        self._pending_lists[request_id] = future

        queue.put(ListChannels(request_id=request_id))

        try:
            channels = await asyncio.wait_for(future, timeout=timeout)
        except TimeoutError:
            self._pending_lists.pop(request_id, None)
            logger.warning(
                f"[bridge] Timeout listing channels on {connection_id}"
            )
            return []
        for ch in channels:
            self._room_kinds[(connection_id, ch.id)] = ch.kind
            self._room_guilds[(connection_id, ch.id)] = ch.guild
        return channels

    async def _count_session_guilds(self, rooms: set[tuple[str, str]]) -> int:
        missing_conns = sorted(
            {cid for cid, rid in rooms if (cid, rid) not in self._room_guilds}
        )
        if missing_conns:
            await asyncio.gather(
                *(self._request_list_channels(cid, timeout=2.0) for cid in missing_conns)
            )
        guilds = {
            (cid, self._room_guilds.get((cid, rid)) or rid)
            for cid, rid in rooms
        }
        return len(guilds)

    async def _get_room_kind(
        self, connection_id: str, room_id: str
    ) -> ChannelKind:
        cached = self._room_kinds.get((connection_id, room_id))
        if cached is not None:
            return cached
        await self._request_list_channels(connection_id)
        return self._room_kinds.get((connection_id, room_id), "text")

    async def _get_bridge_kind(self, bridge_id: str) -> ChannelKind | None:
        cached = self._bridge_kinds.get(bridge_id)
        if cached is not None:
            return cached
        rooms = await self.database.get_bridge_rooms(bridge_id)
        for cid, rid in rooms:
            kind = self._room_kinds.get((cid, rid))
            if kind is not None:
                self._bridge_kinds[bridge_id] = kind
                return kind
        for cid, rid in rooms:
            kind = await self._get_room_kind(cid, rid)
            self._bridge_kinds[bridge_id] = kind
            return kind
        return None

    def _on_voice_audio_frame(self, event: VoiceAudioFrame) -> None:
        room_key = (event.connection_id, event.room_id)
        bridge_id = self._voice_room_to_bridge.get(room_key)
        if not bridge_id:
            return
        session = self._voice_sessions.get(bridge_id)
        if session:
            session.mixer.push(
                room_key, event.pcm, speaker_id=event.speaker_id
            )

    async def _on_voice_state_update(self, event: VoiceStateUpdate) -> None:
        key = (event.connection_id, event.room_id)
        self._room_kinds[key] = "voice"

        if event.user_id is not None and event.joined is not None:
            users = self._voice_participants.setdefault(key, set())
            if event.joined:
                users.add(event.user_id)
            else:
                users.discard(event.user_id)

        if event.human_count is not None:
            self._voice_counts[key] = max(0, event.human_count)
        else:
            self._voice_counts[key] = len(
                self._voice_participants.get(key, set())
            )

        bridges = await self.database.get_matching_bridges(
            event.connection_id, event.room_id
        )
        for bridge_id in bridges:
            rooms = await self.database.get_bridge_rooms(bridge_id)
            total_humans = sum(
                self._voice_counts.get((cid, rid), 0)
                for cid, rid in rooms
            )
            if total_humans > 0:
                await self._ensure_voice_session(bridge_id, rooms)
            elif bridge_id in self._voice_sessions:
                self._schedule_voice_idle_leave(bridge_id)

    async def _ensure_voice_session(
        self,
        bridge_id: str,
        rooms: list[tuple[str, str]],
        manual: bool = False,
    ) -> VoiceSession | None:
        voice_rooms = {
            (cid, rid)
            for cid, rid in rooms
            if not self._is_spacebar(cid)
        }
        if len(voice_rooms) < 2 and not manual:
            return None

        session = self._voice_sessions.get(bridge_id)
        if session is None:
            session = VoiceSession(
                bridge_id=bridge_id,
                rooms=set(voice_rooms),
                manual=manual,
            )
            self._voice_sessions[bridge_id] = session
        else:
            session.rooms = set(voice_rooms)
            session.manual = session.manual or manual

        if session.idle_handle is not None:
            session.idle_handle.cancel()
            session.idle_handle = None

        for cid, rid in voice_rooms:
            room_key = (cid, rid)
            self._voice_room_to_bridge[room_key] = bridge_id
            if room_key not in session.joined:
                q = self._from_queue(cid)
                if q:
                    q.put(VoiceJoin(room_id=rid))
                    session.joined.add(room_key)

        self._start_voice_mixer_if_needed()
        total_humans = sum(self._voice_counts.get(rk, 0) for rk in voice_rooms)
        if total_humans == 0:
            self._schedule_voice_idle_leave(bridge_id)
        return session

    def _schedule_voice_idle_leave(self, bridge_id: str) -> None:
        session = self._voice_sessions.get(bridge_id)
        if session is None or session.idle_handle is not None:
            return
        logger.info(
            f"[bridge] Voice bridge {bridge_id} has no humans, "
            f"leaving in {self._voice_idle_seconds:.0f}s"
        )
        loop = asyncio.get_running_loop()
        session.idle_handle = loop.call_later(
            self._voice_idle_seconds,
            self._leave_voice_session,
            bridge_id,
        )

    def _leave_voice_session(self, bridge_id: str) -> None:
        session = self._voice_sessions.pop(bridge_id, None)
        if session is None:
            return
        logger.info(f"[bridge] Leaving voice bridge {bridge_id}")
        if session.idle_handle is not None:
            session.idle_handle.cancel()
            session.idle_handle = None
        for cid, rid in session.joined:
            self._voice_room_to_bridge.pop((cid, rid), None)
            q = self._from_queue(cid)
            if q:
                q.put(VoiceLeave(room_id=rid))
        session.mixer.clear()
        if not self._voice_sessions and self._voice_mixer_task is not None:
            self._voice_mixer_task.cancel()
            self._voice_mixer_task = None

    def _remove_connection_from_voice_session(
        self, bridge_id: str, connection_id: str, room_id: str
    ) -> None:
        session = self._voice_sessions.get(bridge_id)
        if session is None:
            return
        room_key = (connection_id, room_id)
        session.rooms.discard(room_key)
        was_joined = room_key in session.joined
        session.joined.discard(room_key)
        self._voice_room_to_bridge.pop(room_key, None)
        session.mixer.remove_source(room_key)
        if was_joined:
            q = self._from_queue(connection_id)
            if q:
                q.put(VoiceLeave(room_id=room_id))
        if (len(session.joined) < 2 and not session.manual) or not session.joined:
            self._leave_voice_session(bridge_id)

    def _start_voice_mixer_if_needed(self) -> None:
        if self._voice_mixer_task is not None and not self._voice_mixer_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._voice_mixer_task = loop.create_task(self._voice_mixer_loop())

    async def _voice_mixer_loop(self) -> None:
        frame_interval = VOICE_FRAME_DURATION_MS / 1000.0
        next_tick = time.monotonic() + frame_interval
        try:
            while self._voice_sessions:
                now = time.monotonic()
                for session in list(self._voice_sessions.values()):
                    outputs = session.mixer.tick(session.joined, now=now)
                    for (target_cid, target_rid), mixed_pcm in outputs.items():
                        q = self._from_queue(target_cid)
                        if q:
                            q.put(VoiceAudioFrame(
                                room_id=target_rid,
                                pcm=mixed_pcm,
                            ))
                delay = next_tick - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                else:
                    await asyncio.sleep(0)
                    next_tick = time.monotonic()
                next_tick += frame_interval
        except asyncio.CancelledError:
            return

    async def _room_labels(
        self, conn_ids: list[str]
    ) -> dict[str, dict[str, str]]:
        """connection_id -> room_id -> readable label (`#name`) """
        async def fetch(conn_id: str):
            return conn_id, await self._request_list_channels(conn_id)

        fetched = await asyncio.gather(*(fetch(c) for c in conn_ids))
        labels: dict[str, dict[str, str]] = {}
        for conn_id, channels in fetched:
            by_name: dict[tuple[str, str], int] = {}
            for ch in channels:
                key = (ch.name.casefold(), ch.kind)
                by_name[key] = by_name.get(key, 0) + 1
            mapping: dict[str, str] = {}
            for ch in channels:
                if ch.kind == "voice":
                    prefix = "VC "
                elif ch.kind == "forum":
                    prefix = "Forum "
                else:
                    prefix = ""
                label = f"{prefix}`#{ch.name}`"
                if by_name[(ch.name.casefold(), ch.kind)] > 1:
                    label += f" (`…{ch.id[-4:]}`)"
                mapping[ch.id] = label
            labels[conn_id] = mapping
        return labels

    def _fmt_room(
        self, conn_id: str, room_id: str, labels: dict[str, dict[str, str]]
    ) -> str:
        label = labels.get(conn_id, {}).get(room_id)
        if label:
            return f"{conn_id}: {label}"
        return f"`{conn_id}:{room_id}`"

    async def _autolink(self, conn_id: str, bridge_id: str) -> str:
        bridge_rooms = await self.database.get_bridge_rooms(bridge_id)

        all_channels: dict[str, list[ChannelInfo]] = {}
        for conn_id_in_bridge in dict.fromkeys(cid for cid, _ in bridge_rooms):
            channels = await self._request_list_channels(conn_id_in_bridge)
            all_channels[conn_id_in_bridge] = channels

        endpoints: list[tuple[str, str | None]] = []
        seen_endpoints: set[tuple[str, str | None]] = set()
        for conn_id_in_bridge, room_id in bridge_rooms:
            ch = next(
                (c for c in all_channels[conn_id_in_bridge] if c.id == room_id),
                None,
            )
            ep = (conn_id_in_bridge, ch.guild if ch else None)
            if ep not in seen_endpoints:
                seen_endpoints.add(ep)
                endpoints.append(ep)

        def endpoint_channels(ep: tuple[str, str | None]) -> list[ChannelInfo]:
            cid, guild = ep
            return [
                c
                for c in all_channels.get(cid, [])
                if not c.is_thread
                and c.kind != "category"
                and (not guild or not c.guild or c.guild == guild)
            ]

        proposed: list[tuple[str, str, str, str, str]] = []

        parent: dict[tuple[str, str], tuple[str, str]] = {}
        root_endpoints: dict[tuple[str, str], set[tuple[str, str | None]]] = {}

        def find(x: tuple[str, str]) -> tuple[str, str]:
            parent.setdefault(x, x)
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def try_link(
            node_a: tuple[str, str], ep_a: tuple[str, str | None],
            node_b: tuple[str, str], ep_b: tuple[str, str | None],
        ) -> bool:
            ra, rb = find(node_a), find(node_b)
            if ra == rb:
                return False
            eps_a = root_endpoints.get(ra, {ep_a})
            eps_b = root_endpoints.get(rb, {ep_b})
            if eps_a & eps_b:
                return False
            parent[rb] = ra
            root_endpoints[ra] = eps_a | eps_b
            root_endpoints.pop(rb, None)
            return True

        for i, ep_a in enumerate(endpoints):
            conn_a = ep_a[0]
            channels_a = endpoint_channels(ep_a)
            for ep_b in endpoints[i + 1:]:
                conn_b = ep_b[0]
                channels_b = endpoint_channels(ep_b)

                for ch_a in channels_a:
                    for ch_b in channels_b:
                        if (conn_a, ch_a.id) == (conn_b, ch_b.id):
                            continue
                        if ch_a.kind != ch_b.kind:
                            continue
                        if ch_a.kind == "voice" and (
                            self._is_spacebar(conn_a) or self._is_spacebar(conn_b)
                        ):
                            continue
                        if ch_a.name.casefold() != ch_b.name.casefold():
                            continue
                        if (
                            ch_a.category
                            and ch_b.category
                            and ch_a.category.casefold() != ch_b.category.casefold()
                        ):
                            continue

                        existing = await self.database.get_matching_bridges(
                            conn_a, ch_a.id
                        )
                        already_linked = False
                        for eid in existing:
                            erooms = await self.database.get_bridge_rooms(eid)
                            if (conn_b, ch_b.id) in erooms:
                                already_linked = True
                                break
                        if already_linked:
                            continue

                        if not try_link(
                            (conn_a, ch_a.id), ep_a,
                            (conn_b, ch_b.id), ep_b,
                        ):
                            continue

                        proposed.append((
                            bridge_id, conn_a, ch_a.id, conn_b, ch_b.id
                        ))

        if not proposed:
            return "No new channels to link found."

        self._pending_autolinks[bridge_id] = proposed

        conn_ids = sorted({c for _, ca, ra, cb, rb in proposed for c in (ca, cb)})
        labels = await self._room_labels(conn_ids)

        groups: dict[tuple[str, str], list[int]] = {}
        for idx, (_, ca, ra, cb, rb) in enumerate(proposed):
            groups.setdefault(find((ca, ra)), []).append(idx)

        components = [
            [proposed[i] for i in groups[root]]
            for root in sorted(groups, key=lambda r: min(groups[r]))
        ]
        self._pending_autolinks[bridge_id] = components

        adjacency: dict[tuple[str, str], list[tuple[str, str]]] = {}
        for _, ca, ra, cb, rb in proposed:
            adjacency.setdefault((ca, ra), []).append((cb, rb))
            adjacency.setdefault((cb, rb), []).append((ca, ra))

        lines = []
        for bridge_no, comp in enumerate(components, start=1):
            lines.append(f"\n**Bridge #{bridge_no}**")

            nodes = sorted(
                {(ca, ra) for _, ca, ra, cb, rb in comp}
                | {(cb, rb) for _, ca, ra, cb, rb in comp}
            )
            visited: set[tuple[str, str]] = set()
            while len(visited) < len(nodes):
                unvisited_nodes = [n for n in nodes if n not in visited]
                current = min(
                    unvisited_nodes,
                    key=lambda n: len(
                        [x for x in adjacency.get(n, []) if x not in visited]
                    ),
                )
                chain = [current]
                visited.add(current)
                while True:
                    nxt = next(
                        (x for x in adjacency.get(current, []) if x not in visited),
                        None,
                    )
                    if nxt is None:
                        break
                    chain.append(nxt)
                    visited.add(nxt)
                    current = nxt
                lines.append(
                    "  "
                    + " <-> ".join(
                        self._fmt_room(c, r, labels) for c, r in chain
                    )
                )

        return (
            f"**{len(components)} bridge(s) to link** "
            f"({len(proposed)} channel pair(s)):\n"
            + "\n".join(lines)
            + "\n\nRun"
            + f" `{self.prefix}confirm` to link all,"
            + f" `{self.prefix}confirm 1-3 5` to link bridges by number,"
            + f" or `{self.prefix}cancel` to abort."
        )

    async def _confirm_autolink(
        self, bridge_id: str, selection: str | None = None
    ) -> str:
        pending = self._pending_autolinks.get(bridge_id)
        if not pending:
            return "No pending autolink to confirm."

        if selection:
            n = len(pending)
            selected: set[int] = set()
            for token in selection.split():
                m = re.fullmatch(r"(\d+)-(\d+)", token)
                if m:
                    lo, hi = int(m.group(1)), int(m.group(2))
                    if lo > hi:
                        lo, hi = hi, lo
                    if lo < 1 or hi > n:
                        return f"Invalid selection `{token}`: pick bridge numbers between 1 and {n}."
                    selected.update(range(lo - 1, hi))
                elif token.isdigit():
                    i = int(token)
                    if not 1 <= i <= n:
                        return f"Invalid selection `{token}`: pick bridge numbers between 1 and {n}."
                    selected.add(i - 1)
                else:
                    return f"Invalid selection token `{token}`: use numbers or ranges like `1-3`."
            if not selected:
                return "Nothing selected."
            proposed = [
                pair
                for i, component in enumerate(pending)
                if i in selected
                for pair in component
            ]
        else:
            proposed = [pair for component in pending for pair in component]

        self._pending_autolinks.pop(bridge_id, None)

        created = 0
        skipped = 0
        async with self.database.transaction():
            for bid, conn_a, room_a, conn_b, room_b in proposed:
                kind_a = await self._get_room_kind(conn_a, room_a)
                kind_b = await self._get_room_kind(conn_b, room_b)
                if kind_a != kind_b:
                    skipped += 1
                    continue
                if kind_a == "voice" and (
                    self._is_spacebar(conn_a) or self._is_spacebar(conn_b)
                ):
                    skipped += 1
                    continue

                existing_a = await self.database.get_matching_bridges(conn_a, room_a)
                existing_b = await self.database.get_matching_bridges(conn_b, room_b)

                if existing_a and existing_b:
                    skipped += 1
                    continue

                target_bridge = existing_a[0] if existing_a else (
                    existing_b[0] if existing_b else None
                )
                if target_bridge is not None:
                    target_kind = await self._get_bridge_kind(target_bridge)
                    if target_kind is not None and target_kind != kind_a:
                        skipped += 1
                        continue

                room_a_added = False
                if not target_bridge:
                    target_bridge = str(uuid.uuid4())[:8]
                    await self.database.create_bridge_with_room(
                        target_bridge, conn_a, room_a
                    )
                    room_a_added = True

                if not existing_a and not room_a_added:
                    await self.database.add_room_to_bridge(target_bridge, conn_a, room_a)
                if not existing_b:
                    await self.database.add_room_to_bridge(target_bridge, conn_b, room_b)
                self._bridge_kinds[target_bridge] = kind_a
                created += 1

        result = f"Linked {created} channel pair(s)."
        if skipped:
            result += f" Skipped {skipped} pair(s)."
        return result

    async def _on_command(self, event: CommandRequest):
        cmd = event.command
        conn_id = event.connection_id
        room_id = event.room_id
        room_kind = event.room_kind
        self._room_kinds[(conn_id, room_id)] = room_kind
        result = ""

        if cmd == "ping":
            import resource
            mem = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            mem_mib = mem / 1024
            try:
                await self.database.backend.fetchone("SELECT 1")
                db_status = "OK"
            except Exception as e:
                db_status = f"Error: {e}"
            result = f"Pong!\nDB: {db_status}\nMemory: {mem_mib:.1f} MiB"

        elif cmd == "list":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                all_conn_ids: set[str] = set()
                for bridge_id in bridges:
                    rooms = await self.database.get_bridge_rooms(bridge_id)
                    for cid, _rid in rooms:
                        all_conn_ids.add(cid)
                labels = await self._room_labels(sorted(all_conn_ids))

                lines = []
                for bridge_id in bridges:
                    rooms = await self.database.get_bridge_rooms(bridge_id)
                    members = "\n".join(
                        f"  - {self._fmt_room(cid, rid, labels)}"
                        for cid, rid in rooms
                    )
                    lines.append(f"**{bridge_id}**:\n{members}")
                result = "\n".join(lines)

        elif cmd == "create":
            if self._is_spacebar(conn_id) and room_kind == "voice":
                result = "Voice channels cannot be bridged on Spacebar."
            else:
                existing = await self.database.get_matching_bridges(conn_id, room_id)
                if existing:
                    result = f"This channel is already in bridge `{existing[0]}`"
                else:
                    bridge_id = str(uuid.uuid4())[:8]
                    await self.database.create_bridge(bridge_id, conn_id, room_id)
                    self._bridge_kinds[bridge_id] = room_kind
                    logger.info(f"[{conn_id}] Bridge created: {bridge_id}")
                    result = (
                        f"Bridge `{bridge_id}` created!\n"
                        f"Use `{self.prefix}add` to generate a code, then `{self.prefix}join <code>` on the other channel."
                    )

        elif cmd == "add":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = f"This channel is not in any bridge. Use `{self.prefix}create` first."
            else:
                now = time.time()
                await self.database.cleanup_expired_codes(now)
                code = _generate_code()
                while await self.database.get_temporary_code(code):
                    code = _generate_code()
                await self.database.add_temporary_code(
                    code, bridges[0], conn_id, room_id, now + CODE_EXPIRY_SECONDS
                )
                bridge_kind = await self._get_bridge_kind(bridges[0])
                if bridge_kind is not None:
                    self._code_kinds[code] = bridge_kind
                logger.info(f"[{conn_id}] Temporary code: {code} for bridge {bridges[0]}")
                result = code

        elif cmd == "join":
            if not event.args:
                result = f"Usage: `{self.prefix}join <code>`"
            elif self._is_spacebar(conn_id) and room_kind == "voice":
                result = "Voice channels cannot be bridged on Spacebar."
            else:
                code = event.args[0]
                code_data = await self.database.get_temporary_code(code)
                if not code_data:
                    result = "Invalid or expired code."
                elif time.time() > code_data["expires_at"]:
                    await self.database.remove_temporary_code(code)
                    self._code_kinds.pop(code, None)
                    result = f"Code expired. Request a new one with `{self.prefix}add` on the already bridged channel."
                else:
                    bridge_id = code_data["bridge_id"]
                    existing = await self.database.get_matching_bridges(conn_id, room_id)
                    if existing:
                        result = f"This channel is already in bridge `{existing[0]}`"
                    else:
                        source_kind = (
                            self._code_kinds.get(code)
                            or await self._get_bridge_kind(bridge_id)
                            or "text"
                        )
                        if room_kind != source_kind:
                            result = (
                                f"Cannot link a {room_kind} channel "
                                f"with a {source_kind} channel."
                            )
                        else:
                            await self.database.join_bridge(
                                bridge_id, code, conn_id, room_id
                            )
                            self._code_kinds.pop(code, None)
                            self._bridge_kinds[bridge_id] = source_kind
                            logger.info(f"[{conn_id}] Joined bridge {bridge_id}")
                            result = f"Joined bridge `{bridge_id}`!"

        elif cmd == "leave":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                deleted = await self.database.leave_bridge(
                    bridge_id, conn_id, room_id
                )
                if deleted:
                    self._leave_voice_session(bridge_id)
                    self._bridge_kinds.pop(bridge_id, None)
                    logger.info(f"[{conn_id}] Bridge deleted: {bridge_id}")
                else:
                    self._remove_connection_from_voice_session(
                        bridge_id, conn_id, room_id
                    )
                    logger.info(f"[{conn_id}] Left bridge {bridge_id}")
                result = f"Left bridge `{bridge_id}`."

        elif cmd == "autolink":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge. Create or join one first."
            else:
                bridge_id = bridges[0]
                result = await self._autolink(conn_id, bridge_id)

        elif cmd == "confirm":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                selection = " ".join(event.args) if event.args else None
                result = await self._confirm_autolink(bridge_id, selection)

        elif cmd == "cancel":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                if self._pending_autolinks.pop(bridge_id, None) is not None:
                    result = "Autolink cancelled."
                else:
                    result = "No pending autolink to cancel."

        elif cmd == "vjoin":
            if self._is_spacebar(conn_id):
                result = "Voice bridging is not supported on Spacebar."
            elif room_kind != "voice":
                result = "This command can only be used for a voice channel."
            else:
                bridges = await self.database.get_matching_bridges(conn_id, room_id)
                if not bridges:
                    result = "This voice channel is not in any bridge."
                else:
                    bridge_id = bridges[0]
                    rooms = await self.database.get_bridge_rooms(bridge_id)
                    session = await self._ensure_voice_session(
                        bridge_id, rooms, manual=True
                    )
                    if session and session.joined:
                        guild_count = await self._count_session_guilds(session.joined)
                        noun = "guild" if guild_count == 1 else "guilds"
                        result = f"Joining voice bridge between {guild_count} {noun}."
                    else:
                        result = "No voice-capable connections available in this bridge."

        elif cmd == "vleave":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges or bridges[0] not in self._voice_sessions:
                result = "Not currently in a bridged voice session for this channel."
            else:
                bridge_id = bridges[0]
                self._leave_voice_session(bridge_id)
                result = f"Left voice bridge `{bridge_id}`."

        queue = self._from_queue(conn_id)
        if queue and result:
            queue.put(CommandResponse(
                request_id=event.request_id,
                result=result,
            ))
