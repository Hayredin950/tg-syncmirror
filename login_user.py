#!/usr/bin/env python3
"""login_user.py — link YOUR Telegram account once (for private channels).

The bot cannot read a private channel unless it is a member. Your account
already is, so the bot can use your account as the engine (server-side copy,
no downloads).

Non-interactive, three steps:

    ./.venv/bin/python login_user.py --phone +15551234567   # sends the code
    ./.venv/bin/python login_user.py --code 12345           # finishes login
    ./.venv/bin/python login_user.py --password '2fa-pass'  # only if asked

The session string is written to .env as SESSION=..., and the bot picks it up
on its next start (./start.sh).

    ./.venv/bin/python login_user.py --status     # show current state
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from pathlib import Path

from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession

BASE = Path(__file__).resolve().parent
ENV = BASE / ".env"
STATE = BASE / ".login_state.json"
LOGIN_SESSION = str(BASE / "login_state")


def load_env() -> None:
    if not ENV.exists():
        return
    for line in ENV.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def write_env(key: str, value: str) -> None:
    lines = ENV.read_text(encoding="utf-8").splitlines() if ENV.exists() else []
    out, done = [], False
    for line in lines:
        if re.match(rf"^\s*{re.escape(key)}\s*=", line):
            out.append(f"{key}={value}")
            done = True
        else:
            out.append(line)
    if not done:
        out.append(f"{key}={value}")
    ENV.write_text("\n".join(out) + "\n", encoding="utf-8")


def creds() -> tuple[int, str]:
    api_id = os.environ.get("API_ID", "").strip()
    api_hash = os.environ.get("API_HASH", "").strip()
    if not api_id or not api_hash:
        sys.exit("API_ID / API_HASH missing from .env")
    return int(api_id), api_hash


async def finish(client) -> int:
    me = await client.get_me()
    string = StringSession.save(client.session)
    write_env("SESSION", string)
    print(f"LOGGED_IN id={me.id} name={me.first_name or ''} username=@{me.username}"
          if me.username else f"LOGGED_IN id={me.id} name={me.first_name or ''}")
    print("SESSION written to .env — restart the bot: ./start.sh")
    return 0


async def with_client():
    api_id, api_hash = creds()
    client = TelegramClient(LOGIN_SESSION, api_id, api_hash,
                            connection_retries=10, retry_delay=3,
                            request_retries=10, timeout=30)
    await client.connect()
    return client


async def cmd_status() -> int:
    sx = os.environ.get("SESSION", "").strip()
    print("in-progress login :", "yes" if STATE.exists() else "no")
    if not sx:
        print("SESSION           : missing (bot runs as a bot, public sources only)")
        return 0
    client = TelegramClient(StringSession(sx), *creds())
    await client.connect()
    try:
        if await client.is_user_authorized():
            me = await client.get_me()
            print(f"SESSION           : valid — {me.first_name} (id {me.id})")
            return 0
        print("SESSION           : set but NOT authorized")
        return 1
    finally:
        await client.disconnect()


async def cmd_phone(phone: str) -> int:
    client = await with_client()
    try:
        if await client.is_user_authorized():
            return await finish(client)
        sent = await client.send_code_request(phone)
        STATE.write_text(json.dumps({"phone": phone,
                                     "hash": sent.phone_code_hash}), encoding="utf-8")
        print("CODE_SENT — check Telegram (or SMS) for the login code.")
        print("Then run: ./.venv/bin/python login_user.py --code 12345")
        return 0
    except FloodWaitError as e:
        print(f"FLOOD_WAIT {e.seconds}s — try again later")
        return 5
    finally:
        await client.disconnect()


async def cmd_code(code: str) -> int:
    if not STATE.exists():
        print("No pending login. Run --phone +... first.")
        return 2
    st = json.loads(STATE.read_text(encoding="utf-8"))
    client = await with_client()
    try:
        await client.sign_in(phone=st["phone"], code=code,
                             phone_code_hash=st["hash"])
    except SessionPasswordNeededError:
        print("TWO_STEP_REQUIRED — send the 2FA password:")
        print("  ./.venv/bin/python login_user.py --password 'your-password'")
        return 3
    except PhoneCodeExpiredError:
        print("CODE_EXPIRED — run --phone again.")
        return 4
    except PhoneCodeInvalidError:
        print("CODE_INVALID — check the digits and try again.")
        return 6
    try:
        return await finish(client)
    finally:
        STATE.unlink(missing_ok=True)
        await client.disconnect()


async def cmd_password(password: str) -> int:
    client = await with_client()
    try:
        await client.sign_in(password=password)
    except PasswordHashInvalidError:
        print("PASSWORD_INVALID")
        return 7
    try:
        return await finish(client)
    finally:
        STATE.unlink(missing_ok=True)
        await client.disconnect()


def main() -> int:
    load_env()
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("--phone", help="international format, e.g. +15551234567")
    ap.add_argument("--code", help="login code Telegram just sent you")
    ap.add_argument("--password", help="two-step (2FA) password, if asked")
    ap.add_argument("--status", action="store_true", help="show login state")
    a = ap.parse_args()

    if not any([a.phone, a.code, a.password, a.status]):
        ap.print_help()
        return 1

    try:
        if a.status:
            return asyncio.run(cmd_status())
        if a.phone:
            return asyncio.run(cmd_phone(a.phone))
        if a.code:
            return asyncio.run(cmd_code(a.code.strip().replace(" ", "")))
        if a.password:
            return asyncio.run(cmd_password(a.password))
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
