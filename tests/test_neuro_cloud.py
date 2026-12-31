from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import unittest
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from telethon import types

import setup_neuro
from aidigest.neuro import cloud, drive
from aidigest.neuro.collect import Json, collect
from aidigest.neuro.window import due

NOW = datetime(2026, 12, 28, 6, 30, tzinfo=UTC)
APPROVED = ",".join(str(i) for i in range(32))


def build(n: int = 32) -> tuple[Json, Json]:
    return {
        "schema": "neuro-hooligan/v1",
        "until": NOW.isoformat(),
        "checked_msk": "09:30",
        "coverage": {"ok": n, "total": n, "empty": n, "error": 0, "excluded": 0},
        "channels": [
            {
                "channel": f"@item{i}",
                "from": (NOW - timedelta(days=1)).isoformat(),
                "status": "ok",
                "posts": [],
            }
            for i in range(n)
        ],
    }, {"0": {"until": NOW.isoformat(), "seen": [1]}}


@patch.dict(os.environ, {"TG_APPROVED": APPROVED})
class ReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.drive = Mock(report="report", cursor="cursor")
        self.drive.load.return_value = {}
        self.scan = AsyncMock(return_value=build())
        stub = patch.object(cloud, "scan", self.scan)
        stub.start()
        self.addCleanup(stub.stop)

    def test_check_does_not_deploy(self) -> None:
        self.assertEqual(cloud.release(self.drive, NOW, "check"), 0)
        self.drive.write.assert_not_called()

    def test_schedule_uses_actual_clock_and_leaves_late_cursor_alone(self) -> None:
        early = NOW - timedelta(minutes=45)
        late = NOW + timedelta(minutes=28)
        self.assertTrue(due(early))
        self.assertTrue(due(late - timedelta(seconds=1)))
        for outside in (early - timedelta(seconds=1), late, NOW + timedelta(hours=9)):
            self.assertEqual(cloud.release(self.drive, outside, "scheduled"), 0)
        self.drive.load.assert_not_called()
        self.scan.assert_not_awaited()
        self.assertEqual(cloud.release(self.drive, late, "check"), 0)
        self.scan.assert_awaited_once()

    def test_early_delivery_skips_both_morning_retries(self) -> None:
        early = NOW - timedelta(minutes=45)
        packet, state = build()
        packet["until"] = early.isoformat()
        self.scan.return_value = packet, state
        self.assertEqual(cloud.release(self.drive, early, "scheduled"), 0)
        self.drive.load.return_value = self.drive.write.call_args.args[1]
        for minutes in (0, 18):
            retry = NOW + timedelta(minutes=minutes)
            self.assertEqual(cloud.release(self.drive, retry, "scheduled"), 0)
        self.scan.assert_awaited_once()

    def test_daily_run_and_backup(self) -> None:
        self.assertEqual(cloud.release(self.drive, NOW, "scheduled"), 0)
        writes = self.drive.write.call_args_list
        self.assertEqual([x.args[0] for x in writes], ["cursor", "report", "cursor"])
        saved = writes[-1].args[1]
        self.drive.load.return_value = saved
        self.assertEqual(cloud.release(self.drive, NOW + timedelta(minutes=18), "scheduled"), 0)
        self.scan.assert_awaited_once()
        cloud.release(self.drive, NOW + timedelta(days=1), "scheduled")
        self.assertEqual(self.scan.await_args.args[0], saved["channels"])

    def test_partial_then_recover(self) -> None:
        self.scan.return_value = build(30)
        self.assertEqual(cloud.release(self.drive, NOW, "scheduled"), 2)
        saved = self.drive.write.call_args.args[1]
        self.drive.load.return_value = saved
        self.scan.return_value = build()
        self.assertEqual(cloud.release(self.drive, NOW + timedelta(minutes=18), "scheduled"), 0)
        self.assertEqual(self.scan.await_args.args[0], {})
        self.assertEqual(self.scan.await_args.args[2], NOW)

    def test_no_checkpoint_advance_if_upload_fails(self) -> None:
        self.drive.load.return_value = {"report": "report"}
        self.drive.write.side_effect = RuntimeError
        with self.assertRaises(RuntimeError):
            cloud.release(self.drive, NOW, "publish")
        self.drive.write.assert_called_once()
        self.assertEqual(self.drive.write.call_args.args[0], "report")

    def test_pause_after_rate_limit(self) -> None:
        packet, state = build(31)
        packet["channels"].append({"status": "error", "retry_after_seconds": 1200})
        packet["coverage"].update(total=32, error=1)
        self.scan.return_value = packet, state
        with patch.object(cloud, "datetime", wraps=datetime) as clock:
            clock.now.return_value = NOW
            self.assertEqual(cloud.release(self.drive, NOW, "scheduled"), 2)
        saved = self.drive.write.call_args.args[1]
        self.assertNotIn("channels", saved)
        self.drive.load.return_value = saved
        retry = datetime.fromisoformat(saved["retry_at"])
        self.assertEqual(retry, NOW + timedelta(minutes=20))
        self.assertEqual(cloud.release(self.drive, retry - timedelta(seconds=1), "scheduled"), 2)
        self.scan.assert_awaited_once()

    def test_no_excerpts(self) -> None:
        packet, _ = build()
        packet["channels"][0]["posts"] = [{"posted_at": NOW.isoformat(), "excerpt": "no"}]
        with self.assertRaises(ValueError):
            cloud.validate(packet, 32)

    def test_public_log_is_sanitized(self) -> None:
        with (
            patch.object(cloud, "authorize", side_effect=ValueError("private")),
            patch.dict(
                os.environ,
                {"DRIVE_CLIENT_ID": "a", "DRIVE_CLIENT_SECRET": "b", "DRIVE_REFRESH_TOKEN": "c"},
            ),
            redirect_stdout(io.StringIO()) as stdout,
        ):
            self.assertEqual(cloud.main(), 1)
        self.assertNotIn("private", stdout.getvalue())


class DriveTests(unittest.TestCase):
    def test_private_and_readback(self) -> None:
        shared = True
        content = b""

        def handle(request: httpx.Request) -> httpx.Response:
            nonlocal content
            if request.method == "PATCH":
                content = request.content
                return httpx.Response(200, json={})
            if "alt" in request.url.params:
                return httpx.Response(200, content=content + b"x")
            return httpx.Response(
                200,
                json={
                    "name": drive.REPORT,
                    "mimeType": "application/json",
                    "shared": shared,
                    "ownedByMe": True,
                    "trashed": False,
                },
            )

        with httpx.Client(transport=httpx.MockTransport(handle)) as client:
            target = drive.Drive(client, "file", "state")
            with self.assertRaisesRegex(ValueError, "private"):
                target.write("file", {"key": 1})
            self.assertFalse(content)
            shared = False
            with self.assertRaisesRegex(ValueError, "read-back"):
                target.write("file", {"key": 1})
            self.assertEqual(json.loads(content), {"key": 1})

    @patch("time.sleep")
    def test_retry_temporary_failure(self, sleep: Mock) -> None:
        client = Mock()
        req = httpx.Request("GET", drive.FILES)
        client.request.side_effect = [httpx.Response(i, request=req) for i in (503, 200)]
        self.assertEqual(drive._request(client, "GET", drive.FILES).status_code, 200)
        sleep.assert_called_once()


class FolderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = types.DialogFilter(
            id=3,
            title=types.TextWithEntities("AI", []),
            pinned_peers=[],
            include_peers=[types.InputPeerChannel(i, 1) for i in range(1, 51)],
            exclude_peers=[],
        )
        self.client = AsyncMock(return_value=[self.folder])
        self.client.get_entity.side_effect = lambda peer: types.Channel(
            peer.channel_id,
            "Folder item",
            types.ChatPhotoEmpty(),
            NOW,
            username=f"public{peer.channel_id}",
            broadcast=True,
            noforwards=peer.channel_id > 40,
        )
        self.client.get_me.return_value = SimpleNamespace(bot=False)
        self.client.iter_messages = Mock(return_value=AsyncMock())

    def test_setup_and_live_folder(self) -> None:
        with (
            patch("setup_neuro.TelegramClient", return_value=self.client),
            patch("setup_neuro.StringSession") as session,
            patch("setup_neuro.secret", side_effect=["12345", "a" * 32]),
            patch("builtins.input", side_effect=["AI", "folder", "yes"]),
            redirect_stdout(io.StringIO()) as stdout,
        ):
            session.return_value.save.return_value = "dummy"
            result = asyncio.run(setup_neuro.telegram())
        self.assertEqual(stdout.getvalue().count("защита от пересылки"), 10)
        self.assertEqual(result["TG_APPROVED"], "folder:3")
        with (
            patch.dict(os.environ, result),
            patch.object(cloud, "TelegramClient", return_value=self.client),
            patch.object(cloud, "StringSession"),
        ):
            target = Mock(report="report", cursor="cursor")
            target.load.return_value = {}
            with redirect_stdout(io.StringIO()) as log:
                self.assertEqual(cloud.release(target, NOW, "publish"), 0)
            self.assertIn("ok=40/40", log.getvalue())
            self.assertNotIn("@public", log.getvalue())
            packet = target.write.call_args_list[-2].args[1]
            self.assertEqual(packet["coverage"]["total"], 50)
            self.assertEqual(packet["coverage"]["excluded"], 10)
            self.assertNotIn("public41", json.dumps(packet))
            self.assertEqual(self.client.iter_messages.call_count, 40)
            self.folder.include_peers.pop(0)
            self.assertEqual(cloud.release(target, NOW, "check"), 0)
            self.assertEqual(self.client.iter_messages.call_count, 79)
            self.folder.include_peers.append(types.InputPeerChannel(1, 1))
            self.assertEqual(cloud.release(target, NOW, "check"), 0)
            self.assertEqual(self.client.iter_messages.call_count, 119)

    def test_replaced_folder_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            asyncio.run(collect(self.client, "AI", {}, NOW, folder_id=9))
        self.client.get_entity.assert_not_awaited()

    def test_policy_must_be_explicit(self) -> None:
        for bad in ("", "all", "folder:", "folder:0", "1,2,"):
            with self.assertRaises(ValueError):
                cloud.scope(bad)
        self.assertEqual(cloud.scope("4,6"), ({4, 6}, None))
        self.assertTrue(cloud.validate(build(2)[0], 2))
        self.assertFalse(cloud.validate(build(0)[0], None))
        packet, _ = build(1)
        packet["channels"].append({"status": "error", "posts": []})
        packet["coverage"].update(total=2, error=1)
        self.assertFalse(cloud.validate(packet, None))
        self.assertEqual(packet["coverage"]["expected"], 2)


class WizardTests(unittest.TestCase):
    def test_mask_and_backspace(self) -> None:
        fake = Mock()
        fake.getwch.side_effect = list("abc\bd\r")
        with (
            patch.dict(sys.modules, {"msvcrt": fake}),
            patch.object(setup_neuro.os, "name", "nt"),
            redirect_stdout(io.StringIO()) as output,
        ):
            self.assertEqual(setup_neuro.secret("> "), "abd")
        self.assertEqual(output.getvalue().count("*"), 4)
        self.assertNotIn("a", output.getvalue())

    @patch("setup_neuro.gh", return_value='{"workflow_run_id": 42}')
    @patch("setup_neuro.api")
    def test_activate_after_delivery_only(self, api: Mock, gh: Mock) -> None:
        done = {"status": "completed", "head_branch": "master", "conclusion": "success"}
        api.side_effect = [done, {"jobs": []}]
        with self.assertRaises(RuntimeError):
            setup_neuro.activate()
        gh.assert_called_once()
        api.side_effect = [
            done,
            {
                "jobs": [
                    {
                        "name": "index",
                        "conclusion": "success",
                        "steps": [
                            {"name": "Validate and deploy private index", "conclusion": "success"}
                        ],
                    }
                ]
            },
            {"value": "true"},
        ]
        setup_neuro.activate()
        self.assertEqual(gh.call_args.args[:3], ("variable", "set", "NEURO_ENABLED"))
