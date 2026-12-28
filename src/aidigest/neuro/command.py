from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

import click

from aidigest.config import get_settings
from aidigest.neuro.collect import MOSCOW, Json, collect
from aidigest.neuro.sources import FolderError
from aidigest.telegram.user_client import UserTelegramClient

REPORT = "neuro-hooligan.json"


def _write(path: Path, payload: Json) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temp = NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="utf-8")
    staging = Path(temp.name)
    try:
        with temp:
            json.dump(payload, temp, ensure_ascii=False, indent=2)
            temp.flush()
            os.fsync(temp.fileno())
        staging.replace(path)
    finally:
        staging.unlink(missing_ok=True)


async def _read(
    folder: str, state: Json, chars: int, now: datetime, first_run: datetime
) -> tuple[Json, Json]:
    settings = get_settings()
    if not settings.tg_api_id or not settings.tg_api_hash:
        raise click.ClickException("Set TG_API_ID and TG_API_HASH and run aidigest tg:whoami")
    user = UserTelegramClient(settings.tg_api_id, settings.tg_api_hash, settings.tg_session_path)
    try:
        await user.connect(allow_interactive_login=False)
        return await collect(user.client, folder, state, now, chars, first_run)
    finally:
        await user.disconnect()


def _upload(path: Path, remote: str) -> None:
    # Only the report, never the state directory, session or credentials.
    subprocess.run(
        ["rclone", "copyto", str(path.resolve()), f"{remote}:NeuroHooligan/{REPORT}"],
        check=True,
        timeout=180,
    )


@click.command(name="neuro:export")
@click.option("--folder", default="AI", show_default=True, help="Explicit Telegram folder.")
@click.option(
    "--expect", type=click.IntRange(min=1), help="Warn if fewer public channels were read."
)
@click.option("--output-dir", type=click.Path(path_type=Path), default="data/neuro/out")
@click.option("--state-dir", type=click.Path(path_type=Path), default="data/neuro/state")
@click.option("--drive-remote", help="Optional configured private Google Drive rclone remote name.")
@click.option(
    "--excerpt-chars",
    type=click.IntRange(0, 500),
    default=0,
    show_default=True,
    help="Only enable for content authorized for sharing and processing.",
)
@click.option(
    "--dry-run", is_flag=True, help="Check coverage without writing a report or uploading."
)
def neuro_export(
    folder: str,
    expect: int | None,
    output_dir: Path,
    state_dir: Path,
    drive_remote: str | None,
    excerpt_chars: int,
    dry_run: bool,
) -> None:
    """Prepare a private research packet without publishing or invoking a model."""
    if drive_remote is not None and not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_-]+", drive_remote):
        raise click.BadParameter("Expected a remote name without ':'", param_hint="--drive-remote")
    if state_dir.resolve().is_relative_to(output_dir.resolve()):
        raise click.UsageError("Keep state outside the output directory")
    checkpoint = state_dir / "cursor.json"
    target = output_dir / REPORT
    try:
        saved = json.loads(checkpoint.read_text(encoding="utf-8")) if checkpoint.exists() else {}
        if saved and saved["folder"] != folder:
            raise click.ClickException("Use separate state and output directories for each folder")
        now = datetime.now(UTC)
        day = now.astimezone(MOSCOW).date().isoformat()
        # A retry must not replace today's complete report with just the last few minutes.
        previous = saved.get("channels", {})
        retry = saved.get("day") == day
        baseline = saved["baseline"] if retry else previous
        first = datetime.fromisoformat(saved["first"]) if retry else now
        packet, updated = asyncio.run(_read(folder, baseline, excerpt_chars, now, first))
        counts = packet["coverage"]
        if expect is not None:
            counts["expected"] = expect
            if counts["ok"] < expect:
                click.echo(
                    f"Incomplete coverage: expected at least {expect} public channels", err=True
                )
        click.echo(
            f"{packet['checked_msk']} | ok={counts['ok']}/{counts['total']} "
            f"empty={counts['empty']} errors={counts['error']} excluded={counts['excluded']} "
            f"posts={sum(len(row['posts']) for row in packet['channels'])}"
        )
        for index, row in enumerate(packet["channels"], 1):
            if row["status"] != "ok":
                click.echo(f"{row.get('channel', '#' + str(index))}: {row['reason']}", err=True)
        if not dry_run:
            _write(target, packet)
            if drive_remote:
                _upload(target, drive_remote)
            _write(
                checkpoint,
                {
                    "folder": folder,
                    "day": day,
                    "first": first.isoformat(),
                    "channels": updated,
                    "baseline": baseline,
                },
            )
            click.echo(str(target))
    except click.ClickException:
        raise
    except FolderError as exc:
        raise click.ClickException(str(exc)) from exc
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise click.ClickException("Drive upload failed. Cursor unchanged. Retry export.") from exc
    except Exception as exc:
        # Never send exceptions containing credentials or raw post data to cron logs.
        raise click.ClickException(
            f"Export failed ({type(exc).__name__}). Check folder, user session, paths and remote."
        ) from exc
    if counts["error"] or counts["ok"] < (expect or 1):
        raise click.exceptions.Exit(2)
