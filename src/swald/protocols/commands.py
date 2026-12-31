import logging
import re
import time

from swald.ipc import ChannelKind
from swald.protocol_process import send_command

logger = logging.getLogger(__name__)


class CommandHandler:
    async def _cmd_help(self) -> str:
        p = self.command_prefix
        return (
            "**Available commands:**\n"
            f"`{p}ping` - Pong?\n"
            f"`{p}create` - Create a new bridge\n"
            f"`{p}add` - Generate a temporary code (DM)\n"
            f"`{p}join <code>` - Join a bridge with a code\n"
            f"`{p}list` - List bridges for this channel\n"
            f"`{p}leave` - Leave the bridge for this channel\n"
            f"`{p}autolink` - Auto-link channels by name across platforms\n"
            f"`{p}confirm [1-5 9]` - Confirm all or a selection of a pending action\n"
            f"`{p}cancel` - Cancel pending action\n"
            f"`{p}vjoin [channel]` - Join the linked voice channel\n"
            f"`{p}vleave [channel]` - Leave the linked voice channel\n"
            f"`{p}help` - Show this help"
        )

    async def _cmd_list(
        self, room_id: str, room_kind: ChannelKind = "text"
    ) -> str:
        return await send_command(
            self.to_bridge, "list", self.connection_id, room_id,
            room_kind=room_kind,
        )

    async def _cmd_create(
        self, room_id: str, room_kind: ChannelKind = "text"
    ) -> str:
        return await send_command(
            self.to_bridge, "create", self.connection_id, room_id,
            room_kind=room_kind,
        )

    async def _cmd_add(
        self, room_id: str, room_kind: ChannelKind = "text"
    ) -> str:
        return await send_command(
            self.to_bridge, "add", self.connection_id, room_id,
            room_kind=room_kind,
        )

    async def _cmd_join(
        self, code: str, room_id: str, room_kind: ChannelKind = "text"
    ) -> str:
        return await send_command(
            self.to_bridge, "join", self.connection_id, room_id, [code],
            room_kind=room_kind,
        )

    async def _cmd_leave(
        self, room_id: str, room_kind: ChannelKind = "text"
    ) -> str:
        return await send_command(
            self.to_bridge, "leave", self.connection_id, room_id,
            room_kind=room_kind,
        )

    async def _cmd_autolink(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "autolink", self.connection_id, room_id
        )

    async def _cmd_confirm(self, room_id: str, args: list[str] | None = None) -> str:
        return await send_command(
            self.to_bridge, "confirm", self.connection_id, room_id, args or []
        )

    async def _cmd_cancel(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "cancel", self.connection_id, room_id
        )

    async def _cmd_vjoin(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "vjoin", self.connection_id, room_id,
            room_kind="voice",
        )

    async def _cmd_vleave(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "vleave", self.connection_id, room_id,
            room_kind="voice",
        )

    def _channel_kind(self, room_id: str) -> ChannelKind:
        return "text"

    def _channel_exists(self, room_id: str) -> bool:
        return True

    def _author_voice_channel_id(self, message) -> str | None:
        return None

    @staticmethod
    def _parse_channel_arg(raw: str) -> str:
        match = re.fullmatch(r"<#([^>]+)>", raw.strip())
        return match.group(1) if match else raw.strip()

    def _message_room_id(self, message) -> str:
        channel = getattr(message, "channel", None)
        if channel is not None and getattr(channel, "id", None) is not None:
            return str(channel.id)
        return str(getattr(message, "channel_id", ""))

    def _resolve_target_room(
        self, message, channel_arg: str | None = None
    ) -> tuple[str, ChannelKind] | None:
        if channel_arg is not None:
            target_id = self._parse_channel_arg(channel_arg)
            if not self._channel_exists(target_id):
                return None
            return target_id, self._channel_kind(target_id)
        room_id = self._message_room_id(message)
        return room_id, self._channel_kind(room_id)

    async def _resolve_target_room_async(
        self, message, channel_arg: str | None = None
    ) -> tuple[str, ChannelKind] | None:
        resolved = self._resolve_target_room(message, channel_arg)
        if resolved is not None:
            return resolved
        if channel_arg is not None:
            fetcher = getattr(self, "_resolve_uncached_room", None)
            if fetcher is not None:
                target_id = self._parse_channel_arg(channel_arg)
                return await fetcher(target_id)
        return None

    def _resolve_voice_target(
        self, message, channel_arg: str | None = None
    ) -> str | None:
        if channel_arg is not None:
            target_id = self._parse_channel_arg(channel_arg)
            if (
                not self._channel_exists(target_id)
                or self._channel_kind(target_id) != "voice"
            ):
                return None
            return target_id
        room_id = str(message.channel.id)
        if self._channel_kind(room_id) == "voice":
            return room_id
        return self._author_voice_channel_id(message)

    def is_command(self, content: str) -> bool:
        stripped = content.strip()
        if stripped == self.command_prefix.rstrip():
            return True
        return content.startswith(self.command_prefix)

    def _should_warn_perm(
        self, room_id: str, perm: str, cooldown: float = 600.0
    ) -> bool:
        warns = getattr(self, "_perm_warns", None)
        if warns is None:
            warns = {}
            self._perm_warns = warns
        now = time.monotonic()
        key = (str(room_id), perm)
        last = warns.get(key)
        if last is not None and now - last < cooldown:
            return False
        warns[key] = now
        return True

    async def _room_link_error(
        self, message, target_room_id: str | None = None
    ) -> str | None:
        """Return an error message if this room cannot be bridged (None = OK). """
        return None

    async def _send_response(self, message, content: str):
        try:
            await message.channel.send(content)
        except Exception:
            logger.exception(f"[{self.connection_id}] Failed to send response")

    async def _handle_command(self, message) -> bool:
        content = message.content
        if not self.is_command(content):
            return False

        stripped = content.strip()
        bare_prefix = self.command_prefix.rstrip()
        if stripped == bare_prefix:
            await self._send_response(message, await self._cmd_help())
            return True

        args = content[len(self.command_prefix):].strip().split()
        if not args:
            await self._send_response(message, await self._cmd_help())
            return True

        cmd = args[0].lower()
        room_id = self._message_room_id(message)

        if cmd == "ping":
            result = await send_command(
                self.to_bridge, "ping", self.connection_id, room_id
            )
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "help":
            await self._send_response(message, await self._cmd_help())
            return True

        if cmd == "list":
            target = await self._resolve_target_room_async(message, args[1] if len(args) > 1 else None)
            if not target:
                await self._send_response(message, "Channel not found on this connection.")
                return True
            target_id, target_kind = target
            result = await self._cmd_list(target_id, target_kind)
            if result:
                await self._send_response(message, result)
            return True

        if not await self._check_admin(message):
            await self._send_response(message, self._admin_permission_message)
            return True

        if cmd == "create":
            target = await self._resolve_target_room_async(message, args[1] if len(args) > 1 else None)
            if not target:
                await self._send_response(message, "Channel not found on this connection.")
                return True
            target_id, target_kind = target
            error = await self._room_link_error(message, target_id)
            if error:
                await self._send_response(message, error)
                return True
            result = await self._cmd_create(target_id, target_kind)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "add":
            target = await self._resolve_target_room_async(message, args[1] if len(args) > 1 else None)
            if not target:
                await self._send_response(message, "Channel not found on this connection.")
                return True
            target_id, target_kind = target
            result = await self._cmd_add(target_id, target_kind)
            if result and re.fullmatch(r"[A-Z0-9]{8}", result):
                sent = await self._send_dm(
                    message.author,
                    f"Your bridge code: `{result}`\n"
                    f"Use `{self.command_prefix}join {result}` on the other channel.",
                )
                if sent:
                    await self._send_response(message, "Code sent via DM!")
                else:
                    await self._send_response(
                        message,
                        f"I can't send you a DM. Here's your code: `{result}`"
                    )
            else:
                await self._send_response(message, result)
            return True

        if cmd == "join":
            if len(args) < 2:
                await self._send_response(
                    message,
                    f"Usage: `{self.command_prefix}join <code> [channel]`"
                )
                return True
            target = await self._resolve_target_room_async(message, args[2] if len(args) > 2 else None)
            if not target:
                await self._send_response(message, "Channel not found on this connection.")
                return True
            target_id, target_kind = target
            error = await self._room_link_error(message, target_id)
            if error:
                await self._send_response(message, error)
                return True
            result = await self._cmd_join(args[1], target_id, target_kind)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "leave":
            target = await self._resolve_target_room_async(message, args[1] if len(args) > 1 else None)
            if not target:
                await self._send_response(message, "Channel not found on this connection.")
                return True
            target_id, target_kind = target
            result = await self._cmd_leave(target_id, target_kind)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "autolink":
            error = await self._room_link_error(message, room_id)
            if error:
                await self._send_response(message, error)
                return True
            await self._respond_with_placeholder(
                message,
                f"{self.command_prefix}autolink: preparing the channel list…",
                self._cmd_autolink(room_id),
            )
            return True

        if cmd == "confirm":
            await self._respond_with_placeholder(
                message,
                f"{self.command_prefix}confirm: linking channels…",
                self._cmd_confirm(room_id, args[1:]),
            )
            return True

        if cmd == "cancel":
            result = await self._cmd_cancel(room_id)
            if result:
                await self._send_response(message, result)
            return True

        if cmd in ("vjoin", "vleave"):
            if not getattr(self, "supports_voice", False):
                await self._send_response(
                    message, "Voice bridging is not supported on this platform."
                )
                return True
            voice_id = self._resolve_voice_target(
                message, args[1] if len(args) > 1 else None
            )
            if not voice_id:
                await self._send_response(
                    message,
                    f"Usage: `{self.command_prefix}{cmd} [voice_channel]` "
                    "(or run inside a voice channel).",
                )
                return True
            result = (
                await self._cmd_vjoin(voice_id)
                if cmd == "vjoin"
                else await self._cmd_vleave(voice_id)
            )
            if result:
                await self._send_response(message, result)
            return True

        return False

    async def _respond_with_placeholder(
        self, message, placeholder_text: str, result_coro
    ) -> None:
        """Send a "working…" message, then edit it with the final result. """
        placeholder = None
        try:
            placeholder = await message.channel.send(placeholder_text)
        except Exception:
            logger.debug(
                f"[{self.connection_id}] Could not send progress placeholder"
            )
        result = await result_coro
        edited = False
        if placeholder is not None and result:
            try:
                await placeholder.edit(content=result)
                edited = True
            except Exception:
                edited = False
        if not edited:
            if result:
                await self._send_response(message, result)
            if placeholder is not None:
                try:
                    await placeholder.delete()
                except Exception:
                    pass

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except Exception:
            return False

    async def _check_admin(self, message) -> bool:
        raise NotImplementedError

    @property
    def _admin_permission_message(self) -> str:
        return "This command requires **Administrator** permissions."
