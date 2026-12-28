from __future__ import annotations

import asyncio
import json
import subprocess
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from click.testing import CliRunner
from telethon import functions, types
from telethon.errors import FloodWaitError

from aidigest.cli import main
from aidigest.neuro import command
from aidigest.neuro.collect import collect
from aidigest.neuro.sources import folder_peers

NOW = datetime(2026, 12, 28, 7, tzinfo=UTC)


def peer(i: int) -> types.InputPeerChannel:
    return types.InputPeerChannel(i, 1234)


def message(i: int, hours: int, body: str = "Игра") -> types.Message:
    return types.Message(
        id=i, peer_id=types.PeerChannel(1), date=NOW - timedelta(hours=hours), message=body
    )


class FakeClient:
    def __init__(self, total: int = 1) -> None:
        self.folder = types.DialogFilter(
            id=3,
            title=types.TextWithEntities("AI", []),
            pinned_peers=[peer(1)],
            include_peers=[peer(i) for i in range(1, total + 1)],
            exclude_peers=[],
        )
        self.channels = {
            i: types.Channel(
                i, "Channel", types.ChatPhotoEmpty(), NOW, broadcast=True, username=f"public{i}"
            )
            for i in range(1, total + 1)
        }
        self.history: dict[int, list[types.Message | Exception]] = {}
        self.read: list[int] = []

    async def __call__(self, request: object) -> SimpleNamespace:
        assert isinstance(request, functions.messages.GetDialogFiltersRequest)
        return SimpleNamespace(filters=[types.DialogFilterDefault(), self.folder])

    async def get_entity(self, source: types.InputPeerChannel) -> types.Channel:
        return self.channels[source.channel_id]

    async def iter_messages(
        self, entity: types.Channel, offset_date: datetime
    ) -> AsyncIterator[types.Message]:
        self.read.append(entity.id)
        assert offset_date.tzinfo == UTC
        for item in self.history.get(entity.id, []):
            if isinstance(item, Exception):
                raise item
            yield item


def test_folder_scope_and_private_chats() -> None:
    fake = FakeClient(6)
    fake.folder.include_peers.append(types.InputPeerUser(99, 123))
    fake.folder.exclude_peers = [peer(2)]
    fake.channels[3].username = None
    fake.channels[4].noforwards = True
    fake.channels[5].megagroup = True
    fake.channels[6].restricted = True
    report, state = asyncio.run(collect(fake, "ai", {}, NOW))
    assert fake.read == [1]
    assert set(state) == {"1"}
    assert report["coverage"] == {"ok": 1, "empty": 1, "excluded": 4, "error": 0, "total": 5}
    assert "public4" not in json.dumps(report)


def test_folder_selection_fails_closed() -> None:
    fake = FakeClient()
    with pytest.raises(ValueError, match="exactly one"):
        asyncio.run(folder_peers(fake, "missing"))
    fake.folder.broadcasts = True
    with pytest.raises(ValueError, match="explicitly"):
        asyncio.run(folder_peers(fake, "AI"))


def test_approved_channel_ids_only() -> None:
    fake = FakeClient(3)
    asyncio.run(collect(fake, "AI", {}, NOW, approved={2}))
    assert fake.read == [2]
    with pytest.raises(ValueError, match="approved"):
        asyncio.run(collect(fake, "AI", {}, NOW, approved={4}))


def test_boundary_links_and_privacy() -> None:
    fake = FakeClient()
    post = message(5, 24, "🔥 игра\nИсточник: https://example.org/a")
    post.entities = [types.MessageEntityTextUrl(3, 4, "https://example.org/demo")]
    post.edit_date = NOW
    hidden = message(6, 4)
    hidden.noforwards = True
    fake.history[1] = [message(7, 0), hidden, post, message(4, 26), message(3, 27)]
    report, _ = asyncio.run(collect(fake, "AI", {}, NOW))
    row = report["channels"][0]
    assert row["protected_skipped"] == 1
    assert [p["id"] for p in row["posts"]] == [5, 4]
    first, late = row["posts"]
    assert not first["late"] and late["late"]
    assert first["url"] == "https://t.me/public1/5"
    assert first["posted_msk"] == "2026-12-27T10:00:00+03:00"
    assert first["edited_at"] == NOW.isoformat()
    assert first["links"] == ["https://example.org/demo", "https://example.org/a"]
    assert "excerpt" not in first
    assert "игра" not in json.dumps(report, ensure_ascii=False)


def test_recovery_overlap_and_partial_failure() -> None:
    fake = FakeClient(2)
    fake.history = {1: [message(10, 1)], 2: [message(9, 3), RuntimeError("sensitive")]}
    first, state = asyncio.run(collect(fake, "AI", {}, NOW))
    assert first["coverage"]["error"] == 1
    assert first["channels"][1]["posts"] == []
    assert "sensitive" not in str(first)
    fake.history = {1: [message(11, 0), message(10, 1), message(8, 2)], 2: [message(9, 3)]}
    second, _ = asyncio.run(collect(fake, "AI", state, NOW + timedelta(days=1), 3))
    ok, recovered = second["channels"]
    assert [(p["id"], p["late"]) for p in ok["posts"]] == [(11, False), (8, True)]
    assert recovered["posts"][0]["excerpt"] == "Игр"
    assert not recovered["posts"][0]["late"]
    assert second["coverage"]["ok"] == 2


def test_flood_wait_stops_subsequent_requests() -> None:
    fake = FakeClient(3)
    fake.history[2] = [FloodWaitError(request=None, capture=120)]
    report, _ = asyncio.run(collect(fake, "AI", {}, NOW))
    assert fake.read == [1, 2]
    assert report["coverage"]["error"] == 2
    assert report["channels"][1]["retry_after_seconds"] == 120


def test_cli_delivery_and_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeClient(32)
    fake.history[1] = [message(1, 1)]
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        command,
        "get_settings",
        lambda: SimpleNamespace(tg_api_id=1, tg_api_hash="fake", tg_session_path="dummy"),
    )

    class Session:
        client = fake

        async def connect(self, allow_interactive_login: bool) -> None:
            assert not allow_interactive_login

        async def disconnect(self) -> None:
            pass

    class Clock:
        current = NOW

        @staticmethod
        def now(tz: object) -> datetime:
            return Clock.current

        fromisoformat = datetime.fromisoformat

    monkeypatch.setattr(command, "datetime", Clock)
    monkeypatch.setattr(command, "UserTelegramClient", lambda *_: Session())
    upload = Mock()
    monkeypatch.setattr(subprocess, "run", upload)
    runner = CliRunner()
    args = ["neuro:export", "--drive-remote", "private"]
    report = Path("data/neuro/out/neuro-hooligan.json")
    cursor = Path("data/neuro/state/cursor.json")
    check = runner.invoke(main, [*args, "--dry-run"])
    assert check.exit_code == 0, check.output
    assert "ok=32/32" in check.output
    assert not report.exists() and not cursor.exists()
    incomplete = runner.invoke(main, [*args, "--dry-run", "--expect", "33"])
    assert incomplete.exit_code == 2 and "Incomplete coverage" in incomplete.output
    upload.assert_not_called()
    upload.side_effect = subprocess.CalledProcessError(1, "rclone")
    assert runner.invoke(main, args).exit_code == 1
    assert not cursor.exists()
    upload.side_effect = None
    assert runner.invoke(main, args).exit_code == 0
    assert cursor.exists()
    assert upload.call_args.args[0] == [
        "rclone",
        "copyto",
        str(report.resolve()),
        "private:NeuroHooligan/neuro-hooligan.json",
    ]
    Clock.current += timedelta(hours=4)
    fake.history[1].append(message(2, 23))
    assert runner.invoke(main, args).exit_code == 0
    assert [p["id"] for p in json.loads(report.read_text())["channels"][0]["posts"]] == [1, 2]
    fake.history[2] = [RuntimeError("secret")]
    partial = runner.invoke(main, args)
    assert partial.exit_code == 2 and "errors=1" in partial.output
    assert "secret" not in partial.output
    assert runner.invoke(main, [*args, "--folder", "other"]).exit_code == 1
    Clock.current += timedelta(days=1)
    fake.history[2] = [message(7, 18)]
    assert runner.invoke(main, args).exit_code == 0
    rows = json.loads(report.read_text())["channels"]
    assert rows[0]["posts"] == []
    assert rows[1]["posts"][0]["id"] == 7
