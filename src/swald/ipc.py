from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

ChannelKind = Literal["text", "voice", "forum", "category"]


@dataclass
class EmojiPayload:
    name: str
    id: str | None = None
    animated: bool = False
    is_custom: bool = False

    @property
    def key(self) -> str:
        if self.is_custom:
            return f"custom:{self.name.casefold()}"
        return f"unicode:{self.name}"


@dataclass
class UserPayload:
    id: str
    name: str
    avatar_url: str | None = None


@dataclass
class AttachmentPayload:
    id: str
    filename: str
    url: str
    size: int = 0
    data: bytes | None = None


@dataclass
class MessageReferencePayload:
    connection_id: str
    room_id: str
    message_id: str


@dataclass
class MessagePayload:
    id: str
    user: UserPayload
    reference: MessageReferencePayload | None
    content: str
    attachments: list[AttachmentPayload]
    room_id: str
    connection_id: str
    channel_mentions: dict[str, str] = field(default_factory=dict)
    pings_everyone: bool = False


# Protocol -> Bridge
@dataclass
class MessageReceived:
    connection_id: str
    message: MessagePayload


@dataclass
class WebhookMessageReceived:
    connection_id: str
    message: MessagePayload


@dataclass
class MessageDeleted:
    connection_id: str
    message_id: str
    room_id: str = ""


@dataclass
class MessageEdited:
    connection_id: str
    message_id: str
    content: str
    channel_mentions: dict[str, str] = field(default_factory=dict)
    room_id: str = ""


@dataclass
class TypingReceived:
    connection_id: str
    room_id: str


@dataclass
class ThreadCreated:
    connection_id: str
    thread_id: str
    name: str
    parent_room_id: str
    newly_created: bool = False
    first_message: MessagePayload | None = None
    starter_message_id: str | None = None
    is_forum_post: bool = True
    applied_tags: list[str] = field(default_factory=list)


@dataclass
class ThreadUpdated:
    connection_id: str
    thread_id: str
    name: str | None = None
    archived: bool | None = None
    locked: bool | None = None


@dataclass
class ThreadDeleted:
    connection_id: str
    thread_id: str


@dataclass
class ReactionAdded:
    connection_id: str
    room_id: str
    message_id: str
    user_id: str
    emoji: EmojiPayload


@dataclass
class ReactionRemoved:
    connection_id: str
    room_id: str
    message_id: str
    user_id: str
    emoji: EmojiPayload


@dataclass
class CommandRequest:
    request_id: int
    command: str
    connection_id: str
    room_id: str
    args: list[str] = field(default_factory=list)
    room_kind: ChannelKind = "text"


# Bridge -> Protocol
@dataclass
class SendMessage:
    request_id: int
    internal_id: str
    room_id: str
    message: MessagePayload
    reply_to: str | None = None


# Protocol -> Bridge
@dataclass
class SendMessageResult:
    request_id: int
    connection_id: str
    internal_id: str
    message_id: str | None


# Bridge -> Protocol
@dataclass
class CreateThread:
    request_id: int
    internal_id: str
    room_id: str
    name: str
    message: MessagePayload | None = None
    starter_message_id: str | None = None
    applied_tags: list[str] = field(default_factory=list)


# Protocol -> Bridge
@dataclass
class CreateThreadResult:
    request_id: int
    connection_id: str
    internal_id: str
    thread_id: str | None
    first_message_id: str | None = None


@dataclass
class UpdateThread:
    thread_id: str
    name: str | None = None
    archived: bool | None = None
    locked: bool | None = None


@dataclass
class AddReaction:
    room_id: str
    message_id: str
    emoji: EmojiPayload


@dataclass
class RemoveReaction:
    room_id: str
    message_id: str
    emoji: EmojiPayload


@dataclass
class SendTyping:
    room_id: str


@dataclass
class EditMessage:
    room_id: str
    message_id: str
    content: str


@dataclass
class DeleteMessage:
    room_id: str
    message_id: str


@dataclass
class CommandResponse:
    request_id: int
    result: str


@dataclass
class ChannelInfo:
    id: str
    name: str
    category: str | None = None
    guild: str | None = None
    kind: ChannelKind = "text"
    guild_id: str | None = None
    category_id: str | None = None
    parent_id: str | None = None
    topic: str | None = None
    position: int | None = None
    nsfw: bool = False
    is_thread: bool = False


# Bridge -> Protocol (request channel list)
@dataclass
class ListChannels:
    request_id: int


# Protocol -> Bridge (response with channel list)
@dataclass
class ChannelsList:
    request_id: int
    connection_id: str
    channels: list[ChannelInfo]


# Bridge -> Protocol (voice)
@dataclass
class VoiceJoin:
    room_id: str


@dataclass
class VoiceLeave:
    room_id: str | None = None


# Bidirectional (Protocol <-> Bridge)
# Intermediate PCM format: 48 kHz, 16-bit signed LE, mono, 20 ms frames (1920 bytes)
@dataclass
class VoiceAudioFrame:
    room_id: str
    pcm: bytes
    connection_id: str = ""
    speaker_id: str = ""


# Protocol -> Bridge (voice)
@dataclass
class VoiceStateUpdate:
    connection_id: str
    room_id: str
    human_count: int | None = None
    user_id: str | None = None
    joined: bool | None = None
