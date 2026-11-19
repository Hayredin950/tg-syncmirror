#!/usr/bin/env python3
"""qr_web.py — link your Telegram account from a browser on this computer.

Open   http://127.0.0.1:8765/   in a browser here.

1. phone: Telegram → Settings → Devices → Link Desktop Device → scan
2. if your account has two-step verification (2FA), the page asks for the
   password right there — it never leaves this machine
3. SESSION is written to .env; the running bot switches engine within ~10 s

Run:  ./.venv/bin/python -u qr_web.py
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

import segno
from telethon import TelegramClient
from telethon.errors import PasswordHashInvalidError, SessionPasswordNeededError
from telethon.sessions import StringSession

BASE = Path(__file__).resolve().parent
ENV = BASE / ".env"
PNG = BASE / "qr.png"
PORT = int(os.environ.get("QR_PORT", "8765"))

LOOP: asyncio.AbstractEventLoop | None = None
CLIENT: TelegramClient | None = None
STATE = {"stage": "qr", "message": "", "who": ""}
POST_LOCK = threading.Lock()


# ------------------------------------------------------------------ .env ------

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


# ------------------------------------------------------------------ page ------

CSS = """
 body{background:#17212b;color:#e6e6e6;font-family:system-ui,sans-serif;
      display:flex;flex-direction:column;align-items:center;padding:32px}
 img{width:340px;height:340px;background:#fff;padding:12px;border-radius:12px}
 p{max-width:440px;text-align:center;line-height:1.55}
 input{font-size:20px;padding:10px 12px;border-radius:8px;border:1px solid #2b5278;
       background:#0e1621;color:#fff;width:280px;text-align:center}
 button{margin-top:14px;font-size:18px;padding:10px 22px;border-radius:8px;
        border:0;background:#2b5278;color:#fff;cursor:pointer}
 .err{color:#ff8a8a}.ok{color:#7ee787}.muted{color:#8b9bb0;font-size:13px}
"""


def page() -> str:
    stage = STATE["stage"]
    if stage == "done":
        body = f"""<h2 class="ok">Account linked</h2>
          <p>{STATE['who']}<br>The bot switches to your account within ~10 seconds.
          You can close this page.</p>"""
    elif stage == "password":
        body = f"""<h2>Two-step verification</h2>
          <p>Your account has a 2FA password. Enter it here to finish the login —
          it stays on this computer.</p>
          <form method="post" action="password">
            <input type="password" name="password" autofocus required>
            <br><button type="submit">Finish login</button>
          </form>
          <p class="err">{STATE['message']}</p>
          <p class="muted">Wrong password? Try again or rescan a fresh code.</p>"""
    else:
        body = f"""<meta http-equiv="refresh" content="3">
          <h2>Scan with your phone</h2>
          <img id="qr" src="qr.png" alt="QR code">
          <p>Telegram → <b>Settings</b> → <b>Devices</b> → <b>Link Desktop Device</b>,
          then point the camera at this screen.</p>
          <p class="err">{STATE['message']}</p>
          <p class="muted">The code refreshes automatically — keep this page open.</p>
          <script>setInterval(()=>{{document.getElementById('qr').src='qr.png?t='+Date.now()}},2000);</script>"""
    return f"""<!doctype html><html><head><meta charset="utf-8">
<title>Telegram login</title><style>{CSS}</style></head>
<body>{body}</body></html>"""


def answer(handler, code: int, body: bytes, ctype: str) -> None:
    handler.send_response(code)
    handler.send_header("Content-Type", ctype)
    handler.send_header("Cache-Control", "no-store, max-age=0")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    try:
        handler.wfile.write(body)
    except BrokenPipeError:
        pass


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path in ("/", "/qr.html", "/index.html"):
            answer(self, 200, page().encode("utf-8"), "text/html; charset=utf-8")
        elif self.path.startswith("/qr.png"):
            try:
                data = PNG.read_bytes()
            except FileNotFoundError:
                answer(self, 404, b"no qr yet", "text/plain")
                return
            answer(self, 200, data, "image/png")
        else:
            answer(self, 404, b"not found", "text/plain")

    def do_POST(self):
        if not self.path.startswith("/password"):
            answer(self, 404, b"not found", "text/plain")
            return
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n).decode("utf-8", "replace")
        pw = (parse_qs(raw).get("password") or [""])[0]
        if STATE["stage"] != "password":
            answer(self, 200, page().encode("utf-8"), "text/html; charset=utf-8")
            return
        if not pw:
            STATE["message"] = "Enter the password."
        elif not POST_LOCK.acquire(blocking=False):
            STATE["message"] = "Please wait…"
        else:
            try:
                fut = asyncio.run_coroutine_threadsafe(submit_password(pw), LOOP)
                ok, msg = fut.result(timeout=120)
                STATE["message"] = "" if ok else msg
            except Exception as e:
                STATE["message"] = f"{type(e).__name__}: {e}"
            finally:
                POST_LOCK.release()
        answer(self, 200, page().encode("utf-8"), "text/html; charset=utf-8")


# ------------------------------------------------------------------ login -----

async def submit_password(password: str) -> tuple[bool, str]:
    assert CLIENT is not None
    try:
        await CLIENT.sign_in(password=password)
    except PasswordHashInvalidError:
        return False, "Wrong password, try again."
    except SessionPasswordNeededError:
        return False, "Password still required."
    me = await CLIENT.get_me()
    write_env("SESSION", StringSession.save(CLIENT.session))
    STATE.update(stage="done", message="",
                 who=f"@{me.username}" if me.username else (me.first_name or str(me.id)))
    print(f"LOGGED_IN id={me.id} name={me.first_name or ''}", flush=True)
    print("SESSION written to .env — the bot picks it up within ~10 s", flush=True)
    return True, ""


async def main() -> int:
    global CLIENT, LOOP
    LOOP = asyncio.get_running_loop()
    load_env()
    api_id = int(os.environ["API_ID"])
    api_hash = os.environ["API_HASH"]

    client = TelegramClient(str(BASE / "login_state"), api_id, api_hash,
                            connection_retries=15, retry_delay=3,
                            request_retries=15, timeout=30)
    CLIENT = client
    await client.connect()
    try:
        if await client.is_user_authorized():
            me = await client.get_me()
            write_env("SESSION", StringSession.save(client.session))
            STATE.update(stage="done", who=me.first_name or str(me.id))
            print(f"ALREADY_LOGGED_IN id={me.id}; SESSION saved", flush=True)
            while True:
                await asyncio.sleep(3600)

        qr = await client.qr_login()
        attempt = 0
        while STATE["stage"] == "qr":
            attempt += 1
            tmp = PNG.with_suffix(".tmp.png")
            segno.make(qr.url, error="m").save(tmp, scale=8, border=2)
            tmp.replace(PNG)
            print(f"QR ready (attempt {attempt})", flush=True)
            try:
                await qr.wait(timeout=25)
                break
            except SessionPasswordNeededError:
                STATE.update(stage="password", message="")
                break
            except asyncio.TimeoutError:
                try:
                    await qr.recreate()
                except Exception as e:
                    print(f"recreate failed: {type(e).__name__}: {e}", flush=True)
                    await asyncio.sleep(2)

        if STATE["stage"] == "password":
            print("2FA_REQUIRED — enter the password on the page", flush=True)
            deadline = asyncio.get_running_loop().time() + 600
            while STATE["stage"] == "password" and \
                    asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(1)
            if STATE["stage"] == "password":
                STATE.update(stage="qr",
                             message="Password step timed out — scan a new code.")
                print("2FA timed out", flush=True)
                await client.disconnect()
                return 1
            print("DONE", flush=True)
            while True:
                await asyncio.sleep(3600)

        # approved without 2FA
        me = await client.get_me()
        write_env("SESSION", StringSession.save(client.session))
        STATE.update(stage="done", who=me.first_name or str(me.id))
        print(f"LOGGED_IN id={me.id} name={me.first_name or ''}", flush=True)
        print("SESSION written to .env — the bot picks it up within ~10 s", flush=True)
        while True:
            await asyncio.sleep(3600)
    finally:
        await client.disconnect()


if __name__ == "__main__":
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(f"OPEN http://127.0.0.1:{PORT}/ in a browser on this computer", flush=True)
    try:
        raise SystemExit(asyncio.run(main()))
    except KeyboardInterrupt:
        sys.exit(130)
