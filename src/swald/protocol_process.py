import asyncio
import itertools
import logging
import multiprocessing
import os
import queue
import threading
from typing import Any

from swald.mentions import neutralize_everyone
from swald.ipc import (
    AddReaction,
    ChannelKind,
    ChannelsList,
    CommandRequest,
    CommandResponse,
    CreateThread,
    CreateThreadResult,
    DeleteMessage,
    EditMessage,
    ListChannels,
    MessagePayload,
    RemoveReaction,
    SendMessage,
    SendMessageResult,
    SendTyping,
    UpdateThread,
    VoiceAudioFrame,
    VoiceJoin,
    VoiceLeave,
)

logger = logging.getLogger(__name__)

_request_counter = itertools.count()


class _ConnectionFilter(logging.Filter):
    def __init__(self, connection_id: str):
        super().__init__()
        self.connection_id = connection_id

    def filter(self, record: logging.LogRecord) -> bool:
        prefix = f"[{self.connection_id}] "
        if not isinstance(record.msg, str) or not record.msg.startswith(prefix):
            record.msg = f"{prefix}{record.msg}"
        return True


class _LiveKitNoiseFilter(logging.Filter):
    """Suppress benign libwebrtc/LiveKit SFU compatibility noise unless LIVEKIT_RTC_DEBUG is enabled."""

    def filter(self, record: logging.LogRecord) -> bool:
        if os.environ.get("LIVEKIT_RTC_DEBUG", "").strip().lower() in ("1", "true"):
            return True
        msg = record.getMessage()
        if msg.startswith("libwebrtc:"):
            return False
        return "publisher data channel '_data_track' closed unexpectedly" not in msg


async def send_command(
    to_bridge: multiprocessing.Queue,
    command: str,
    connection_id: str,
    room_id: str,
    args: list[str] | None = None,
    timeout: float = 5.0,
    room_kind: ChannelKind = "text",
) -> str:
    request_id = next(_request_counter)
    loop = asyncio.get_event_loop()
    future: asyncio.Future[str] = loop.create_future()
    pending[request_id] = future

    to_bridge.put(CommandRequest(
        request_id=request_id,
        command=command,
        connection_id=connection_id,
        room_id=room_id,
        args=args or [],
        room_kind=room_kind,
    ))

    try:
        return await asyncio.wait_for(future, timeout=timeout)
    except TimeoutError:
        return ""
    finally:
        pending.pop(request_id, None)


pending: dict[int, asyncio.Future[str]] = {}


def protocol_main(
    protocol_class: type,
    connection_id: str,
    to_bridge: multiprocessing.Queue,
    from_bridge: multiprocessing.Queue,
    token: str,
    protocol_kwargs: dict[str, Any],
) -> None:
    asyncio.run(
        _run_protocol(
            protocol_class,
            connection_id,
            to_bridge,
            from_bridge,
            token,
            protocol_kwargs,
        )
    )


async def _run_protocol(
    protocol_class: type,
    connection_id: str,
    to_bridge: multiprocessing.Queue,
    from_bridge: multiprocessing.Queue,
    token: str,
    protocol_kwargs: dict[str, Any],
) -> None:
    log_filter = _ConnectionFilter(connection_id)
    livekit_filter = _LiveKitNoiseFilter()

    root_logger = logging.getLogger()
    for handler in root_logger.handlers:
        handler.addFilter(log_filter)
    livekit_logger = logging.getLogger("livekit")
    livekit_logger.addFilter(livekit_filter)

    protocol = protocol_class(
        token,
        connection_id,
        to_bridge=to_bridge,
        **protocol_kwargs,
    )

    bridge_queue: asyncio.Queue = asyncio.Queue()
    loop = asyncio.get_event_loop()

    def _forward_to_async():
        while True:
            try:
                item = from_bridge.get(timeout=0.1)
                loop.call_soon_threadsafe(bridge_queue.put_nowait, item)
            except queue.Empty:
                pass
            except (OSError, EOFError):
                break

    forwarder = threading.Thread(target=_forward_to_async, daemon=True)
    forwarder.start()

    listen_task = asyncio.create_task(
        _listen_bridge(protocol, bridge_queue, connection_id)
    )

    logger.info(f"Starting {protocol_class.__name__}...")
    try:
        await protocol.start()
    except Exception:
        logger.exception("Protocol crashed")
    finally:
        listen_task.cancel()
        livekit_logger.removeFilter(livekit_filter)
        for handler in root_logger.handlers:
            handler.removeFilter(log_filter)


async def _listen_bridge(
    protocol, bridge_queue: asyncio.Queue, connection_id: str
):
    while True:
        item = await bridge_queue.get()
        try:
            if isinstance(item, SendMessage):
                msg = _payload_to_message(item.message)
                sent_id = await protocol.send_message(
                    item.room_id, msg, item.reply_to
                )
                if sent_id:
                    logger.info(
                        f"[{connection_id}] Sent {item.internal_id} "
                        f"- Success {sent_id}"
                    )
                else:
                    logger.warning(
                        f"[{connection_id}] Sent {item.internal_id} "
                        f"- Error, no message saved"
                    )
                protocol.to_bridge.put(SendMessageResult(
                    request_id=item.request_id,
                    connection_id=connection_id,
                    internal_id=item.internal_id,
                    message_id=str(sent_id) if sent_id else None,
                ))

            elif isinstance(item, SendTyping):
                await protocol.send_typing(item.room_id)

            elif isinstance(item, EditMessage):
                await protocol.edit_message(
                    item.room_id, item.message_id, item.content
                )

            elif isinstance(item, DeleteMessage):
                await protocol.delete_message(item.room_id, item.message_id)

            elif isinstance(item, CreateThread):
                creator = getattr(protocol, "create_thread", None)
                thread_id = None
                first_message_id = None
                if creator is not None:
                    msg_obj = (
                        _payload_to_message(item.message)
                        if item.message
                        else None
                    )
                    try:
                        result = await creator(
                            item.room_id,
                            item.name,
                            msg_obj,
                            starter_message_id=item.starter_message_id,
                            applied_tags=item.applied_tags,
                        )
                    except TypeError:
                        result = await creator(
                            item.room_id,
                            item.name,
                            msg_obj,
                        )
                    if result:
                        thread_id, first_message_id = result
                else:
                    logger.warning(
                        f"[{connection_id}] Protocol has no create_thread support"
                    )
                protocol.to_bridge.put(CreateThreadResult(
                    request_id=item.request_id,
                    connection_id=connection_id,
                    internal_id=item.internal_id,
                    thread_id=str(thread_id) if thread_id else None,
                    first_message_id=(
                        str(first_message_id) if first_message_id else None
                    ),
                ))

            elif isinstance(item, UpdateThread):
                updater = getattr(protocol, "update_thread", None)
                if updater is not None:
                    await updater(
                        item.thread_id,
                        name=item.name,
                        archived=item.archived,
                        locked=item.locked,
                    )

            elif isinstance(item, AddReaction):
                adder = getattr(protocol, "add_reaction", None)
                if adder is not None:
                    await adder(item.room_id, item.message_id, item.emoji)

            elif isinstance(item, RemoveReaction):
                remover = getattr(protocol, "remove_reaction", None)
                if remover is not None:
                    await remover(item.room_id, item.message_id, item.emoji)

            elif isinstance(item, ListChannels):
                channels = await protocol.list_channels()
                protocol.to_bridge.put(ChannelsList(
                    request_id=item.request_id,
                    connection_id=connection_id,
                    channels=channels,
                ))

            elif isinstance(item, VoiceJoin):
                joiner = getattr(protocol, "join_voice", None)
                if joiner is not None and getattr(protocol, "supports_voice", True):
                    try:
                        await joiner(item.room_id)
                    except NotImplementedError:
                        logger.warning(
                            f"[{connection_id}] join_voice not implemented yet"
                        )
                else:
                    logger.warning(
                        f"[{connection_id}] Protocol has no voice support"
                    )

            elif isinstance(item, VoiceLeave):
                leaver = getattr(protocol, "leave_voice", None)
                if leaver is not None and getattr(protocol, "supports_voice", True):
                    try:
                        await leaver(item.room_id)
                    except NotImplementedError:
                        logger.warning(
                            f"[{connection_id}] leave_voice not implemented yet"
                        )
                else:
                    logger.warning(
                        f"[{connection_id}] Protocol has no voice support"
                    )

            elif isinstance(item, VoiceAudioFrame):
                sender = getattr(protocol, "send_pcm", None)
                if sender is not None and getattr(protocol, "supports_voice", True):
                    try:
                        await sender(item.room_id, item.pcm)
                    except NotImplementedError:
                        logger.debug(
                            f"[{connection_id}] send_pcm not implemented yet"
                        )

            elif isinstance(item, CommandResponse):
                future = pending.get(item.request_id)
                if future and not future.done():
                    future.set_result(item.result)
        except Exception:
            logger.exception(
                f"[{connection_id}] Error handling bridge message {item}"
            )


def _payload_to_message(payload: MessagePayload):
    from swald.models import Attachment, Message, MessageReference, User

    reference = None
    if payload.reference:
        reference = MessageReference(
            connection_id=payload.reference.connection_id,
            room_id=payload.reference.room_id,
            message_id=payload.reference.message_id,
        )

    content = payload.content
    if not payload.pings_everyone:
        content = neutralize_everyone(content)

    return Message(
        id=payload.id,
        user=User(
            id=payload.user.id,
            name=payload.user.name,
            avatar_url=payload.user.avatar_url,
        ),
        reference=reference,
        content=content,
        attachments=[
            Attachment(
                id=a.id,
                filename=a.filename,
                url=a.url,
                size=a.size,
                data=a.data,
            )
            for a in payload.attachments
        ],
        room_id=payload.room_id,
        connection_id=payload.connection_id,
        pings_everyone=payload.pings_everyone,
    )
