"""One-time owner-side setup. No secrets in command-line arguments, files or stdout."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import time
from getpass import getpass
from pathlib import Path
from typing import Any

import httpx
from telethon import TelegramClient
from telethon.sessions import StringSession

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from aidigest.neuro.drive import SCOPES, TOKEN, Drive, authorize, provision  # noqa: E402
from aidigest.neuro.sources import FolderError, exclusion_reason, selected_folder  # noqa: E402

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


def secret(label: str) -> str:
    """Mask pasted input on Windows Terminal, including Python 3.12."""
    if os.name != "nt":
        return getpass(label)
    import msvcrt

    print(label, end="", flush=True)
    chars: list[str] = []
    try:
        while True:
            char = msvcrt.getwch()
            if char in ("\r", "\n"):
                return "".join(chars)
            if char == "\x03":
                raise KeyboardInterrupt
            if char in ("\x00", "\xe0"):
                msvcrt.getwch()
            elif char == "\b" and chars:
                chars.pop()
                print("\b \b", end="", flush=True)
            elif char.isprintable():
                chars.append(char)
                print("*", end="", flush=True)
    finally:
        print()


def activate() -> None:
    """Dispatch one verified publication. Never enable cron on a failed or skipped job."""
    result = json.loads(
        gh(
            "api",
            f"repos/{REPO}/actions/workflows/neuro-hooligan.yml/dispatches",
            "--method",
            "POST",
            "-H",
            "X-GitHub-Api-Version: 2026-03-10",
            "--input",
            "-",
            data=json.dumps({"ref": "master", "inputs": {"mode": "publish"}}),
        )
    )
    run_id = int(result["workflow_run_id"])
    path = f"actions/runs/{run_id}"
    print(f"Проверяю доставку: https://github.com/{REPO}/actions/runs/{run_id}", flush=True)
    for _ in range(120):
        run = api(path)
        if run["status"] == "completed":
            if run["conclusion"] != "success" or run["head_branch"] != "master":
                raise RuntimeError("Delivery failed")
            jobs = api(path + "/jobs")["jobs"]
            if not any(
                job["name"] == "index"
                and job["conclusion"] == "success"
                and any(
                    step["name"] == "Validate and deploy private index"
                    and step["conclusion"] == "success"
                    for step in job.get("steps", [])
                )
                for job in jobs
            ):
                raise RuntimeError("Delivery skipped")
            gh("variable", "set", "NEURO_ENABLED", "--body", "true", "-R", REPO)
            if api("actions/variables/NEURO_ENABLED")["value"] != "true":
                raise RuntimeError("Schedule not confirmed")
            print("Доставка в Drive проверена. NEURO_ENABLED=true. Расписание включено.")
            return
        time.sleep(10)
    raise TimeoutError("Check workflow status")


async def telegram() -> dict[str, str]:
    folder = input("Название папки [AI]: ").strip() or "AI"
    api_id = secret("Telegram api_id: ").strip()
    api_hash = secret("Telegram api_hash: ").strip()
    if not api_id.isdecimal() or not re.fullmatch(r"[a-fA-F0-9]{32}", api_hash):
        raise FolderError("Проверь api_id (цифры) и api_hash (32 символа 0–9, a–f).")
    session = StringSession()
    client = TelegramClient(session, int(api_id), api_hash, device_model="Neuro Hooligan")
    try:
        await client.start(
            phone=lambda: secret("Номер телефона с +: "),
            code_callback=lambda: secret("Код Telegram: "),
            password=lambda: secret("Пароль 2FA: "),
        )
        if (await client.get_me()).bot:
            raise ValueError("User session required")
        folder_id, peers = await selected_folder(client, folder)
        reasons = {
            "channel_inaccessible": "нет доступа",
            "not_broadcast": "группа или чат",
            "restricted": "ограничен Telegram",
            "protected": "защита от пересылки",
            "no_public_username": "нет публичного имени",
        }
        approved = []
        for peer in peers:
            channel = await client.get_entity(peer)
            reason = exclusion_reason(channel)
            if reason:
                # Local terminal only. Do not copy private titles into Drive or Actions.
                title = getattr(channel, "title", "") or ""
                label = "".join(c for c in title if c.isprintable())[:80]
                print(f"Пропуск {label or peer.channel_id} — {reasons[reason]}")
            else:
                approved.append(str(peer.channel_id))
                print(f"@{channel.username}")
        print(f"Разрешённых публичных каналов {len(approved)} из {len(peers)}.")
        if not approved:
            raise FolderError("Нет доступных публичных каналов. Проверь состав папки.")
        print("folder — следить за этой папкой, включая будущие публичные каналы.")
        print("fixed — только подтверждённые сейчас каналы, пока они в папке.")
        policy = input("Режим [folder/fixed]: ").strip().lower()
        if policy not in ("folder", "fixed"):
            raise FolderError("Выбери folder или fixed.")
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
            "TG_APPROVED": f"folder:{folder_id}" if policy == "folder" else ",".join(approved),
        }
    except BaseException:
        if await client.is_user_authorized():
            await client.log_out()
        raise
    finally:
        await client.disconnect()


def google() -> dict[str, str]:
    from google_auth_oauthlib.flow import InstalledAppFlow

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
        stage = "Telegram, вход и проверка состава папки"
        values.update(asyncio.run(telegram()))
        for name, value in values.items():
            stage = f"запись секрета {name}, при сбое отзови новую сессию в Telegram"
            gh("secret", "set", name, "-R", REPO, "--env", ENV, data=value)
    except FolderError as exc:
        raise SystemExit(str(exc)) from None
    except ConnectionError:
        raise SystemExit(f"Нет соединения на этапе «{stage}». Проверь сеть и режим TUN.") from None
    except Exception as exc:
        raise SystemExit(f"Проверь этап «{stage}» ({type(exc).__name__}).") from None
    print("Секреты сохранены в GitHub.")
    if input("Проверить выгрузку в Drive и при успехе включить расписание? [yes]: ") == "yes":
        try:
            activate()
        except Exception as exc:
            raise SystemExit(
                f"Не удалось подтвердить запуск или расписание ({type(exc).__name__}). "
                f"Проверь https://github.com/{REPO}/actions/workflows/neuro-hooligan.yml "
                "Повторять вход для ручного запуска не нужно."
            ) from None
    else:
        print("Для ручного теста выбери Actions → Neuro Hooligan → check.")


if __name__ == "__main__":
    main()
