"""Private Drive delivery. No service-account keys, public links or folder sync."""

from __future__ import annotations

import json
import re
import time
from typing import Any

import httpx

from aidigest.neuro.collect import Json

FILES = "https://www.googleapis.com/drive/v3/files"
UPLOAD = "https://www.googleapis.com/upload/drive/v3/files"
TOKEN = "https://oauth2.googleapis.com/token"
REPORT = "neuro-hooligan.json"
STATE = "neuro-cursor.json"
SCOPES = ["https://www.googleapis.com/auth/drive." + s for s in ("file", "appdata")]


def _request(client: httpx.Client, method: str, url: str, **kwargs: Any) -> httpx.Response:
    # Never blindly retry a create, the server may have committed it.
    for delay in (2, 6, 0):
        try:
            response = client.request(method, url, **kwargs)
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code not in (408, 429, 500, 502, 503, 504):
                raise
            retry = exc.response.headers.get("retry-after", "0")
            if not retry.isdigit() or int(retry) > 60:
                raise
            if not delay or (method == "POST" and url != TOKEN):
                raise
            delay = max(delay, int(retry))
        except httpx.TransportError:
            if not delay or (method == "POST" and url != TOKEN):
                raise
        time.sleep(delay)
    raise AssertionError("unreachable")


def authorize(client: httpx.Client, credentials: dict[str, str]) -> None:
    data = {"grant_type": "refresh_token", **credentials}
    token = _request(client, "POST", TOKEN, data=data).json()["access_token"]
    client.headers["Authorization"] = f"Bearer {token}"


def _check_drive_item(info: Json, name: str) -> None:
    if info.get("name") != name or info.get("trashed") is not False:
        raise ValueError("Unexpected Drive item")
    if info.get("shared") is not False or not info.get("ownedByMe"):
        raise ValueError("Drive item must be private and owned by the user")


def provision(client: httpx.Client) -> tuple[str, str]:
    """Run only on the owner's machine. Reuse resources created by this OAuth app."""

    def ensure(name: str, parent: str, mime: str) -> str:
        hidden = parent == "appDataFolder"
        query = f"name = '{name}' and trashed = false"
        if not hidden:
            query += f" and '{parent}' in parents"
        fields = "id,name,trashed,ownedByMe,shared,mimeType"
        result = _request(
            client,
            "GET",
            FILES,
            params={
                "q": query,
                "spaces": "appDataFolder" if hidden else "drive",
                "fields": f"nextPageToken,incompleteSearch,files({fields})",
            },
        ).json()
        items = result["files"]
        if len(items) > 1 or result.get("nextPageToken") or result.get("incompleteSearch"):
            raise ValueError("Ambiguous Drive destination")
        item = (
            items[0]
            if items
            else _request(
                client,
                "POST",
                FILES,
                params={"fields": fields},
                json={"name": name, "parents": [parent], "mimeType": mime},
            ).json()
        )
        if not hidden:
            _check_drive_item(item, name)
        if item["mimeType"] != mime:
            raise ValueError("Wrong Drive item type")
        return str(item["id"])

    folder = ensure("NeuroHooligan", "root", "application/vnd.google-apps.folder")
    return ensure(REPORT, folder, "application/json"), ensure(
        STATE, "appDataFolder", "application/json"
    )


class Drive:
    def __init__(self, client: httpx.Client, report: str, cursor: str) -> None:
        if report == cursor or not all(
            re.fullmatch(r"[a-zA-Z0-9_-]+", i) for i in [report, cursor]
        ):
            raise ValueError("Invalid Drive IDs")
        self.client, self.report, self.cursor = client, report, cursor

    def _info(self, file_id: str) -> Json:
        info: Json = _request(
            self.client,
            "GET",
            f"{FILES}/{file_id}",
            params={"fields": "name,shared,ownedByMe,trashed,spaces,size,mimeType"},
        ).json()
        if info["mimeType"] != "application/json" or info["trashed"]:
            raise ValueError("Unexpected Drive file")
        if file_id == self.report:
            _check_drive_item(info, REPORT)
        elif info["name"] != STATE or "appDataFolder" not in info["spaces"]:
            raise ValueError("Unexpected state destination")
        return info

    def _download(self, file_id: str) -> bytes:
        return _request(self.client, "GET", f"{FILES}/{file_id}", params={"alt": "media"}).content

    def load(self) -> Json:
        report = self._info(self.report)
        cursor = self._info(self.cursor)
        if not int(cursor.get("size", 0)):
            if int(report.get("size", 0)):
                raise ValueError("Missing state for existing report")
            return {}
        saved: Json = json.loads(self._download(self.cursor))
        if saved["report"] != self.report:
            raise ValueError("State belongs to a different report")
        return saved

    def write(self, file_id: str, payload: Json) -> None:
        if file_id not in {self.cursor, self.report}:
            raise ValueError("Unknown Drive file")
        self._info(file_id)
        content = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        _request(
            self.client,
            "PATCH",
            f"{UPLOAD}/{file_id}",
            params={"uploadType": "media"},
            content=content,
            headers={"Content-Type": "application/json"},
        )
        if self._download(file_id) != content:
            raise ValueError("Drive read-back failed")
