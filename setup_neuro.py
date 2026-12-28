"""One-time owner-side setup. No secrets in command-line arguments, files or stdout."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from getpass import getpass
from pathlib import Path
from typing import Any

import httpx
from google_auth_oauthlib.flow import InstalledAppFlow
from telethon import TelegramClient
from telethon.sessions import StringSession

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from aidigest.neuro.drive import SCOPES, TOKEN, Drive, authorize, provision  # noqa: E402
from aidigest.neuro.sources import folder_peers, public_channel  # noqa: E402

REPO = "andy-ahmedov/ai_daily"
ENV = "neuro-hooligan"


def gh(*args: str, data: str | None = None) -> str:
    result = subprocess.run(
        ["gh", *args],
        input=data,
        encoding="utf-8",
        capture_output=True,
        check=True,
        env={**os.environ, "GH_HOST": "github.com", "GH_PROMPT_DISABLED": "1", "GH_DEBUG": ""},
        timeout=60,
    )
    return result.stdout


def api(path: str, method: str = "GET", **body: Any) -> Any:
    url = f"repos/{REPO}/{path}"
    if method == "GET":
        return json.loads(gh("api", url))
    return json.loads(gh("api", url, "--method", method, "--input", "-", data=json.dumps(body)))


def prepare_environment() -> None:
    env_path = f"environments/{ENV}"
    policy_path = env_path + "/deployment-branch-policies"
    envs = api("environments?per_page=100")
    if envs["total_count"] > 100:
        raise ValueError("Check environments")
    if not any(item["name"].lower() == ENV for item in envs["environments"]):
        api(
            env_path,
            "PUT",
            deployment_branch_policy={
                "protected_branches": False,
                "custom_branch_policies": True,
            },
        )
    if not (api(env_path).get("deployment_branch_policy") or {}).get("custom_branch_policies"):
        raise ValueError("Set selected branches for the environment")
    if not api(policy_path)["total_count"]:
        api(policy_path, "POST", name="master", type="branch")
    policies = api(policy_path)
    rule = policies["branch_policies"][0]
    if (
        policies["total_count"] != 1
        or rule["name"] != "master"
        or rule.get("type", "branch") != "branch"
    ):
        raise ValueError("Only master can use this environment")


async def telegram() -> dict[str, str]:
    folder = input("Название папки [AI]: ").strip() or "AI"
    api_id = getpass("Telegram api_id: ").strip()
    api_hash = getpass("Telegram api_hash: ").strip()
    session = StringSession()
    client = TelegramClient(session, int(api_id), api_hash, device_model="Neuro Hooligan")
    try:
        await client.start(
            phone=lambda: getpass("Номер телефона с +: "),
            code_callback=lambda: getpass("Код Telegram: "),
            password=lambda: getpass("Пароль 2FA: "),
        )
        if (await client.get_me()).bot:
            raise ValueError("User session required")
        peers = await folder_peers(client, folder)
        approved = []
        for peer in peers:
            channel = await client.get_entity(peer)
            if public_channel(channel):
                approved.append(str(peer.channel_id))
                print(f"@{channel.username}")
        print(f"Разрешённых публичных каналов {len(approved)} из {len(peers)}.")
        if len(approved) != 32:
            raise ValueError("Expected 32 public channels")
        if (
            input("Проверил список и права на обработку. Передать сессию в GitHub? [yes]: ")
            != "yes"
        ):
            raise ValueError("Stopped")
        return {
            "TG_API_ID": api_id,
            "TG_API_HASH": api_hash,
            "TG_SESSION": session.save(),
            "TG_FOLDER": folder,
            "TG_APPROVED": ",".join(approved),
        }
    except BaseException:
        if await client.is_user_authorized():
            await client.log_out()
        raise
    finally:
        await client.disconnect()


def google() -> dict[str, str]:
    path = Path(input("Путь к JSON настольного OAuth-клиента Google: ").strip().strip('"'))
    config = json.loads(path.expanduser().read_text(encoding="utf-8"))["installed"]
    if config["token_uri"] != TOKEN or config["auth_uri"] not in {
        "https://accounts.google.com/o/oauth2/auth",
        "https://accounts.google.com/o/oauth2/v2/auth",
    }:
        raise ValueError("Unexpected OAuth endpoints")
    flow = InstalledAppFlow.from_client_config(
        {"installed": config}, SCOPES, autogenerate_code_verifier=True
    )
    creds = flow.run_local_server(
        host="127.0.0.1",
        port=0,
        prompt="consent",
        timeout_seconds=300,
        authorization_prompt_message="Открой окно браузера.",
    )
    if not creds.refresh_token:
        raise ValueError("No offline token")
    keys = {
        "client_id": config["client_id"],
        "client_secret": config["client_secret"],
        "refresh_token": creds.refresh_token,
    }
    with httpx.Client(timeout=35, trust_env=False) as client:
        authorize(client, keys)
        report, cursor = provision(client)
        Drive(client, report, cursor).load()
    return {
        "DRIVE_" + key.upper(): val
        for key, val in {**keys, "report": report, "cursor": cursor}.items()
    }


def main() -> None:
    if os.getenv("CI") or not sys.stdin.isatty():
        raise SystemExit("Запускайте только в своём интерактивном терминале.")
    print(f"GitHub.com / {REPO} / {ENV}. Скрипт создаёт окружение и записывает секреты.")
    print("Остановите активные запуски и отключите NEURO_ENABLED перед повторной настройкой.")
    if input("Продолжить? [yes]: ") != "yes":
        return
    stage = "GitHub CLI, права администратора и ограничение окружения веткой master"
    try:
        prepare_environment()
        stage = "Google OAuth, Drive API и приватность папки"
        values = google()
        stage = "Telegram, пользовательский вход и 32 канала в папке"
        values.update(asyncio.run(telegram()))
        for name, value in values.items():
            stage = f"запись секрета {name}, при сбое отзови новую сессию в Telegram"
            gh("secret", "set", name, "-R", REPO, "--env", ENV, data=value)
    except Exception as exc:
        raise SystemExit(f"Проверь этап «{stage}» ({type(exc).__name__}).") from None
    print("Готово. Запусти Neuro Hooligan в Actions в режиме check.")


if __name__ == "__main__":
    main()
