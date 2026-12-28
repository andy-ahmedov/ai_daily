from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit

from telethon import TelegramClient, functions, types


class FolderError(ValueError):
    """A safe, actionable folder configuration error."""


async def folder_peers(client: TelegramClient, name: str) -> list[types.InputPeerChannel]:
    """Only explicit selections. Never enumerate all dialogs or follow invites."""
    response = await client(functions.messages.GetDialogFiltersRequest())
    matches = []
    for item in getattr(response, "filters", response):
        title = getattr(item, "title", "")
        if getattr(title, "text", title).strip().casefold() == name.strip().casefold():
            matches.append(item)
    if not name.strip() or len(matches) != 1:
        raise FolderError("Expected exactly one Telegram folder with this name")
    folder = matches[0]
    if getattr(folder, "broadcasts", False):
        raise FolderError("Use a folder with explicitly selected channels, not All Channels")
    excluded = {
        p.channel_id
        for p in getattr(folder, "exclude_peers", [])
        if isinstance(p, types.InputPeerChannel)
    }
    selected = {
        p.channel_id: p
        for p in [*folder.pinned_peers, *folder.include_peers]
        if isinstance(p, types.InputPeerChannel) and p.channel_id not in excluded
    }
    if not selected:
        raise FolderError("No explicitly selected channel peers in this folder")
    return list(selected.values())


def public_channel(entity: Any) -> bool:
    return (
        isinstance(entity, types.Channel)
        and bool(entity.broadcast)
        and bool(entity.username)
        and not entity.megagroup
        and not entity.noforwards
        and not entity.restricted
    )


def source_links(message: types.Message) -> list[str]:
    """Read URLs and hidden link targets before any text cleanup. Never dereference them."""
    urls = []
    for entity, label in message.get_entities_text():
        if isinstance(entity, types.MessageEntityTextUrl):
            urls.append(entity.url)
        elif isinstance(entity, types.MessageEntityUrl):
            urls.append(label)
    urls.extend(re.findall(r"""https?://[^\s<>"']+""", message.message or "", re.I))
    result: dict[str, None] = {}
    for raw in urls:
        url = raw.strip().rstrip(".,;!?")
        if url.endswith(")") and url.count(")") > url.count("("):
            url = url[:-1]
        try:
            parts = urlsplit(url)
            host = (parts.hostname or "").rstrip(".")
        except ValueError:
            continue
        if not host or parts.scheme not in {"http", "https"} or parts.username is not None:
            continue
        if any(
            host == h or host.endswith("." + h) for h in ("t.me", "telegram.me", "telegram.dog")
        ):
            continue
        result[url] = None
    return list(result)
