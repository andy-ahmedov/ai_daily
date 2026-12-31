from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from telethon import TelegramClient, types
from telethon.errors import FloodWaitError

from aidigest.neuro.sources import FolderError, exclusion_reason, selected_folder, source_links

MOSCOW = ZoneInfo("Europe/Moscow")
OVERLAP = timedelta(hours=2)
Json = dict[str, Any]


def _utc(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


async def _scan(
    client: TelegramClient,
    channel: types.Channel,
    cursor: Json,
    end: datetime,
    excerpt_chars: int,
) -> tuple[Json, Json]:
    start = datetime.fromisoformat(cursor["until"])
    if start > end:
        raise ValueError("Clock moved backwards")
    seen = set(cursor["seen"])
    recent = set()
    posts = []
    suppressed = 0
    async for msg in client.iter_messages(channel, offset_date=end):
        if not isinstance(msg, types.Message) or not msg.date:
            continue
        posted = _utc(msg.date)
        if posted >= end:
            continue
        if posted < start - OVERLAP:
            break
        if msg.noforwards:
            suppressed += 1
            continue
        if posted >= end - OVERLAP:
            recent.add(msg.id)
        if msg.id in seen:
            continue
        seen.add(msg.id)
        post = {
            "id": msg.id,
            "url": f"https://t.me/{channel.username}/{msg.id}",
            "posted_at": posted.isoformat(),
            "posted_msk": posted.astimezone(MOSCOW).isoformat(),
            "edited_at": _utc(msg.edit_date).isoformat() if msg.edit_date else None,
            "late": posted < start,
            "links": source_links(msg),
            "has_media": bool(msg.media),
            "album": str(msg.grouped_id) if msg.grouped_id else None,
        }
        if excerpt_chars and msg.message:
            post["excerpt"] = msg.message[:excerpt_chars]
        posts.append(post)
    return (
        {
            "status": "ok",
            "from": start.isoformat(),
            "protected_skipped": suppressed,
            "posts": posts,
        },
        {"until": end.isoformat(), "seen": sorted(recent)},
    )


async def collect(
    client: TelegramClient,
    folder: str,
    state: Json,
    now: datetime,
    excerpt_chars: int = 0,
    first_run: datetime | None = None,
    approved: set[int] | None = None,
    folder_id: int | None = None,
) -> tuple[Json, Json]:
    end = _utc(now).replace(microsecond=0)
    initial = _utc(first_run or now).replace(microsecond=0) - timedelta(days=1)
    current_id, peers = await selected_folder(client, folder)
    if folder_id is not None and current_id != folder_id:
        raise FolderError("Folder was replaced. Run setup again.")
    if approved is not None:
        peers = [p for p in peers if p.channel_id in approved]
        if not peers:
            raise ValueError("No approved channels remain in the folder")
    rows: list[Json] = []
    next_state: Json = {}
    wait = None
    for peer in peers:
        key = str(peer.channel_id)
        cursor = state.get(key, {"until": initial.isoformat(), "seen": []})
        # Keep the original boundary even if the very first scan fails.
        next_state[key] = cursor
        row: Json = {"status": "error", "posts": []}
        rows.append(row)
        if wait is not None:
            row["reason"] = "deferred_after_flood_wait"
            continue
        try:
            channel = await client.get_entity(peer)
            if isinstance(channel, types.ChannelForbidden):
                row["reason"] = "channel_inaccessible"
                continue
            reason = exclusion_reason(channel)
            if reason:
                row.update(status="excluded", reason=reason)
                next_state.pop(key)
                continue
            row["channel"] = "@" + channel.username
            data, checkpoint = await _scan(client, channel, cursor, end, excerpt_chars)
            row.update(data)
            next_state[key] = checkpoint
        except FloodWaitError as exc:
            wait = exc.seconds
            row.update(reason="FloodWaitError", retry_after_seconds=wait)
        except Exception as exc:
            # Do not publish partial histories, session details or raw RPC messages.
            row["reason"] = type(exc).__name__

    counts = Counter(row["status"] for row in rows)
    packet = {
        "schema": "neuro-hooligan/v1",
        "until": end.isoformat(),
        "checked_msk": end.astimezone(MOSCOW).isoformat(),
        "overlap_hours": 2,
        "coverage": {
            "total": len(rows),
            "ok": counts["ok"],
            "error": counts["error"],
            "excluded": counts["excluded"],
            "empty": sum(r["status"] == "ok" and not r["posts"] for r in rows),
        },
        "channels": rows,
    }
    return packet, next_state
