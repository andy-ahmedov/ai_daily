"""Build, validate and deploy a private daily index. All output is public-safe."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta

import httpx
from telethon import TelegramClient
from telethon.sessions import StringSession

from aidigest.neuro.collect import MOSCOW, Json, collect
from aidigest.neuro.drive import Drive, authorize
from aidigest.neuro.window import START, due


async def scan(
    state: Json,
    now: datetime,
    first: datetime,
    approved: set[int] | None,
    folder_id: int | None = None,
) -> tuple[Json, Json]:
    client = TelegramClient(
        StringSession(os.environ["TG_SESSION"]),
        int(os.environ["TG_API_ID"]),
        os.environ["TG_API_HASH"],
        receive_updates=False,
        flood_sleep_threshold=0,
        connection_retries=2,
        request_retries=2,
        device_model="Neuro Hooligan",
    )
    try:
        await client.connect()
        me = await client.get_me()
        if not me or me.bot:
            raise RuntimeError("User session required")
        return await collect(
            client,
            os.environ["TG_FOLDER"],
            state,
            now,
            first_run=first,
            approved=approved,
            folder_id=folder_id,
        )
    finally:
        await client.disconnect()


def scope(value: str) -> tuple[set[int] | None, int | None]:
    # Only the explicit, locally approved folder policy may include new IDs.
    if value.startswith("folder:"):
        ident = int(value.removeprefix("folder:"))
        if ident <= 0:
            raise ValueError("Invalid folder")
        return None, ident
    if not all(token.isdecimal() for token in value.split(",")):
        raise ValueError("Missing or invalid approved IDs")
    return {int(i) for i in value.split(",")}, None


def validate(packet: Json, expected: int | None) -> bool:
    coverage = packet["coverage"]
    rows = packet["channels"]
    ok = [r for r in rows if r["status"] == "ok"]
    excluded = sum(r["status"] == "excluded" for r in rows)
    errors = sum(r["status"] == "error" for r in rows)
    live = expected is None
    if expected is None:
        expected = len(rows) - excluded
    if (
        packet["schema"] != "neuro-hooligan/v1"
        or len(rows) != coverage["total"]
        or len(ok) != coverage["ok"]
        or excluded != coverage["excluded"]
        or errors != coverage["error"]
        or excluded + errors + len(ok) != len(rows)
        or (not live and len(rows) > expected)
        or len({r["channel"].lower() for r in ok}) != len(ok)
    ):
        raise ValueError("Invalid coverage")
    end = datetime.fromisoformat(packet["until"])
    for row in ok:
        start = datetime.fromisoformat(row["from"])
        for post in row["posts"]:
            date = datetime.fromisoformat(post["posted_at"])
            if (
                "excerpt" in post
                or not start - timedelta(hours=2) <= date < end
                or post["late"] != (date < start)
                or post["url"] != f"https://t.me/{row['channel'][1:]}/{post['id']}"
            ):
                raise ValueError("Invalid post")
    coverage["expected"] = expected
    coverage["missing"] = 0 if live else expected - len(rows)
    coverage["selection"] = "folder" if live else "fixed"
    return expected > 0 and len(ok) == expected


def release(drive: Drive, now: datetime, mode: str) -> int:
    if mode not in ("check", "publish", "scheduled"):
        raise ValueError("Unknown mode")
    if mode == "scheduled" and not due(now):
        print("Outside the morning delivery window. No scan.")
        return 0
    approved, folder_id = scope(os.environ["TG_APPROVED"])
    print("Checking private Drive destinations")
    saved = drive.load()
    day = now.astimezone(MOSCOW).date().isoformat()
    if saved.get("retry_at") and now < datetime.fromisoformat(saved["retry_at"]):
        print("Telegram requested a longer pause. No scan.")
        return 2
    if (
        mode == "scheduled"
        and saved.get("complete")
        and saved.get("day") == day
        and saved.get("until", "")
        >= datetime.combine(now.astimezone(UTC).date(), START, UTC).isoformat()
    ):
        print("Already delivered today")
        return 0
    retry = saved.get("day") == day
    baseline = saved["baseline"] if retry else saved.get("channels", {})
    first = datetime.fromisoformat(saved["first"]) if retry else now
    print("Testing Telegram session, folder and initial boundaries")
    packet, updated = asyncio.run(scan(baseline, now, first, approved, folder_id))
    complete = validate(packet, len(approved) if approved is not None else None)
    counts = packet["coverage"]
    print(
        f"{packet['checked_msk']} | ok={counts['ok']}/{counts['expected']} empty={counts['empty']} "
        f"errors={counts['error']} excluded={counts['excluded']} missing={counts['missing']}"
    )
    wait = max((r.get("retry_after_seconds", 0) for r in packet["channels"]), default=0)
    if mode == "check":
        if wait:
            print(f"Telegram requested a pause of {wait} seconds before retrying.")
        print("Check only. No delivery.")
        return 0 if complete else 2
    if wait:
        saved["retry_at"] = (datetime.now(UTC) + timedelta(seconds=wait)).isoformat()
        drive.write(drive.cursor, {**saved, "report": drive.report})
        print("Telegram rate limit. Retry deferred.")
        return 2
    if not counts["ok"] or (
        retry
        and not (folder_id is not None and complete)
        and not set(saved.get("ok", [])).issubset(
            {r["channel"] for r in packet["channels"] if r["status"] == "ok"}
        )
    ):
        print("No improvement. Keeping the last successful delivery.")
        return 2
    if not saved:
        # Bind the two IDs before initial upload. No channel cursor is advanced here.
        drive.write(drive.cursor, {"report": drive.report})
    print("Deploying index and verifying its content")
    drive.write(drive.report, packet)
    # Retain missing peers' last good boundary without reading them.
    drive.write(
        drive.cursor,
        {
            "report": drive.report,
            "day": day,
            "until": packet["until"],
            "first": first.isoformat(),
            "baseline": baseline,
            "channels": updated if folder_id is not None else {**baseline, **updated},
            "complete": complete,
            "ok": [r["channel"] for r in packet["channels"] if r["status"] == "ok"],
        },
    )
    print("Verified report and checkpoint")
    return 0 if complete else 2


def main() -> int:
    logging.disable(logging.CRITICAL)
    try:
        with httpx.Client(timeout=35, trust_env=False) as client:
            print("Checking Google authorization")
            authorize(
                client,
                {
                    k: os.environ["DRIVE_" + k.upper()]
                    for k in ("client_id", "client_secret", "refresh_token")
                },
            )
            drive = Drive(client, os.environ["DRIVE_REPORT"], os.environ["DRIVE_CURSOR"])
            return release(drive, datetime.now(UTC), os.environ["NEURO_MODE"])
    except Exception as exc:
        # No raw tracebacks, channel names, request URLs, IDs or API messages in public logs.
        print(f"Failed at the previous stage ({type(exc).__name__}).")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
