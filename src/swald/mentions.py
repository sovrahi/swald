from __future__ import annotations

import re
from collections.abc import Callable

_CODE_SEGMENT_RE = re.compile(r"(```[\s\S]*?```|`[^`\n]+`)")
_CHANNEL_MENTION_RE = re.compile(r"<#([A-Za-z0-9_-]+)>")
_AT_MENTION_RE = re.compile(r"(?<![<\w])@([^\s@<>`]+)")
_TRAILING_PUNCT = ".,:!?;)]}\"'"
_RESERVED_AT = {"everyone", "here", "online"}


def transform_outside_code(content: str, fn: Callable[[str], str]) -> str:
    """Apply `fn` only to text outside Markdown inline code and fenced code blocks."""
    if not content:
        return content
    parts = _CODE_SEGMENT_RE.split(content)
    for i in range(0, len(parts), 2):
        if parts[i]:
            parts[i] = fn(parts[i])
    return "".join(parts)


def neutralize_everyone(content: str) -> str:
    if not content or "@everyone" not in content:
        return content
    return transform_outside_code(
        content, lambda seg: seg.replace("@everyone", "@ everyone")
    )


def replace_channel_mentions(
    content: str,
    channel_map: dict[str, str],
    channel_names: dict[str, str] | None = None,
) -> str:
    """Translate `<#source_id>` mentions using `channel_map` or fallback `channel_names`."""
    if not content or "<#" not in content:
        return content
    names = channel_names or {}

    def _sub_segment(segment: str) -> str:
        def _replace(match: re.Match[str]) -> str:
            cid = match.group(1)
            if cid in channel_map:
                return f"<#{channel_map[cid]}>"
            if cid in names:
                return f"#{names[cid]}"
            return match.group(0)

        return _CHANNEL_MENTION_RE.sub(_replace, segment)

    return transform_outside_code(content, _sub_segment)


def resolve_user_mentions(
    content: str,
    lookup: Callable[[str], str | None],
) -> tuple[str, list[str]]:
    """Resolve `@name` mentions outside code blocks via `lookup(name) -> user_id | None`. Returns `(updated_content, resolved_user_ids)`. """
    if not content or "@" not in content:
        return content, []

    resolved_ids: list[str] = []
    seen_ids: set[str] = set()

    def _sub_segment(segment: str) -> str:
        def _replace(match: re.Match[str]) -> str:
            raw = match.group(1)
            stripped = raw.rstrip(_TRAILING_PUNCT)
            trailing = raw[len(stripped):]
            if not stripped or stripped.casefold() in _RESERVED_AT:
                return match.group(0)
            uid = lookup(stripped)
            if not uid:
                return match.group(0)
            if uid not in seen_ids:
                seen_ids.add(uid)
                resolved_ids.append(uid)
            return f"<@{uid}>{trailing}"

        return _AT_MENTION_RE.sub(_replace, segment)

    return transform_outside_code(content, _sub_segment), resolved_ids


def match_member_name(
    query: str,
    candidates: list[tuple[str, tuple[str | None, ...]]],
) -> str | None:
    """Find a unique or best-matching user ID for `query` among `(user_id, names)` pairs. Prefers exact case-sensitive match, then case-insensitive match. """
    if not query:
        return None
    q_cf = query.casefold()
    exact: list[str] = []
    ci: list[str] = []
    for uid, names in candidates:
        valid = [n for n in names if n]
        if query in valid:
            exact.append(uid)
        elif any(n.casefold() == q_cf for n in valid):
            ci.append(uid)
    if exact:
        return exact[0]
    if ci:
        return ci[0]
    return None


def extract_discord_mentions(
    content: str,
    message=None,
    bot=None,
) -> tuple[str, dict[str, str]]:
    """Convert Discord-style `<@id>` and `<@&id>` mentions to `@name`, and collect `<#id>` names."""
    if not content:
        return content, {}

    channel_mentions: dict[str, str] = {}
    guild = getattr(message, "guild", None) if message else None

    users_by_id: dict[str, str] = {}
    for u in getattr(message, "mentions", None) or []:
        name = getattr(u, "display_name", None) or getattr(u, "global_name", None) or getattr(u, "name", None)
        if name:
            users_by_id[str(u.id)] = name

    roles_by_id: dict[str, str] = {}
    for r in getattr(message, "role_mentions", None) or []:
        if getattr(r, "name", None):
            roles_by_id[str(r.id)] = r.name

    channels_by_id: dict[str, str] = {}
    for ch in getattr(message, "channel_mentions", None) or []:
        if getattr(ch, "name", None):
            channels_by_id[str(ch.id)] = ch.name

    def _user_name(uid: str) -> str | None:
        if uid in users_by_id:
            return users_by_id[uid]
        if guild and hasattr(guild, "get_member"):
            m = guild.get_member(int(uid)) if uid.isdigit() else None
            if m:
                return getattr(m, "display_name", None) or getattr(m, "name", None)
        if bot and hasattr(bot, "get_user"):
            u = bot.get_user(int(uid)) if uid.isdigit() else None
            if u:
                return getattr(u, "display_name", None) or getattr(u, "global_name", None) or getattr(u, "name", None)
        return None

    def _role_name(rid: str) -> str | None:
        if rid in roles_by_id:
            return roles_by_id[rid]
        if guild and hasattr(guild, "get_role"):
            r = guild.get_role(int(rid)) if rid.isdigit() else None
            if r:
                return getattr(r, "name", None)
        return None

    def _sub_segment(seg: str) -> str:
        seg = re.sub(
            r"<@!?(\d+)>",
            lambda m: f"@{_user_name(m.group(1))}" if _user_name(m.group(1)) else m.group(0),
            seg,
        )
        seg = re.sub(
            r"<@&(\d+)>",
            lambda m: f"@{_role_name(m.group(1))}" if _role_name(m.group(1)) else m.group(0),
            seg,
        )
        for m in re.finditer(r"<#(\d+)>", seg):
            cid = m.group(1)
            if cid in channel_mentions:
                continue
            if cid in channels_by_id:
                channel_mentions[cid] = channels_by_id[cid]
            elif bot and hasattr(bot, "get_channel"):
                ch = bot.get_channel(int(cid))
                if ch and getattr(ch, "name", None):
                    channel_mentions[cid] = ch.name
        return seg

    return transform_outside_code(content, _sub_segment), channel_mentions


def _discord_guild_candidates(channel) -> list[tuple[str, tuple[str | None, ...]]]:
    guild = getattr(channel, "guild", None)
    if guild is None:
        return []
    members = getattr(guild, "members", None) or []
    return [
        (
            str(m.id),
            (
                getattr(m, "name", None),
                getattr(m, "global_name", None),
                getattr(m, "display_name", None),
                getattr(m, "nick", None),
            ),
        )
        for m in members
    ]


def resolve_discord_member_id(name: str, channel) -> str | None:
    """Resolve a username/display name to a Discord-like member ID in `channel.guild`."""
    candidates = _discord_guild_candidates(channel)
    return match_member_name(name, candidates)


def resolve_discord_target_mentions(
    content: str | None,
    channel,
) -> tuple[str | None, list[str]]:
    """Resolve `@name` mentions in `content` against `channel.guild.members`."""
    if not content or "@" not in content:
        return content, []
    candidates = _discord_guild_candidates(channel)
    if not candidates:
        return content, []
    return resolve_user_mentions(
        content,
        lambda q: match_member_name(q, candidates),
    )
