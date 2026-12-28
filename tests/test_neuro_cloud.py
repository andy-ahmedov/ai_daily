from __future__ import annotations

import io
import json
import os
import unittest
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock, patch

import httpx

from aidigest.neuro import cloud, drive
from aidigest.neuro.collect import Json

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
        packet["channels"].append({"status": "error", "retry_after_seconds": 3600})
        packet["coverage"].update(total=32, error=1)
        self.scan.return_value = packet, state
        self.assertEqual(cloud.release(self.drive, NOW, "scheduled"), 2)
        saved = self.drive.write.call_args.args[1]
        self.assertNotIn("channels", saved)
        self.drive.load.return_value = saved
        retry = datetime.fromisoformat(saved["retry_at"])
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
