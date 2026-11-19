#!/usr/bin/env python3
"""qr_web.py — link your Telegram account by scanning a QR code.

Shows a self-refreshing page on this computer:

    http://127.0.0.1:8765/qr.html

Open it in a browser here, then on your phone: Telegram → Settings →
Devices → Link Desktop Device → scan the code on the screen.

The token is refreshed automatically, so the page always shows a live code.
As soon as you approve it, SESSION is written to .env and this script exits.

Run:  ./.venv/bin/python -u qr_web.py
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import segno
from telethon import TelegramClient
from telethon.sessions import StringSession

BASE = Path(__file__).resolve().parent
ENV = BASE / ".env"
PORT = int(os.environ.get("QR_PORT", "8765"))
PNG = BASE / "qr.png"
PAGE = BASE / "qr.html"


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


PAGE_HTML = """<!doctype html>
<html><head><meta charset="utf-8"><title>Telegram login</title>
<style>
 body{background:#17212b;color:#e6e6e6;font-family:system-ui,sans-serif;
      display:flex;flex-direction:column;align-items:center;padding:32px}
 img{width:340px;height:340px;background:#fff;padding:12px;border-radius:12px}
 p{max-width:420px;text-align:center;line-height:1.5}
 code{background:#0e1621;padding:2px 6px;border-radius:4px}
</style></head><body>
<h2>Scan with your phone</h2>
<img id="qr" src="qr.png" alt="QR">
<p>Telegram → <b>Settings</b> → <b>Devices</b> → <b>Link Desktop Device</b><br>
then point the camera at this screen.</p>
<p><small>This page refreshes the code automatically. Keep it open.</small></p>
<script>
setInterval(()=>{document.getElementById('qr').src='qr.png?t='+Date.now()},2000);
</script></body></html>
"""


def serve() -> None:
    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(BASE), **kw)

        def log_message(self, *a):
            pass

    PAGE.write_text(PAGE_HTML, encoding="utf-8")
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"OPEN http://127.0.0.1:{PORT}/qr.html in a browser on this computer",
          flush=True)
    srv.serve_forever()


async def main() -> int:
    load_env()
    api_id = int(os.environ["API_ID"])
    api_hash = os.environ["API_HASH"]

    client = TelegramClient(str(BASE / "login_state"), api_id, api_hash,
                            connection_retries=15, retry_delay=3,
                            request_retries=15, timeout=30)
    await client.connect()
    try:
        if await client.is_user_authorized():
            me = await client.get_me()
            write_env("SESSION", StringSession.save(client.session))
            print(f"ALREADY_LOGGED_IN id={me.id}; SESSION saved. Restart: ./start.sh")
            return 0

        qr = await client.qr_login()
        attempt = 0
        while True:
            attempt += 1
            tmp = PNG.with_suffix(".tmp.png")
            segno.make(qr.url, error="m").save(tmp, scale=8, border=2)
            tmp.replace(PNG)
            print(f"QR attempt {attempt} ready ({qr.url[:32]}…)", flush=True)
            try:
                await qr.wait(timeout=25)
                break
            except asyncio.TimeoutError:
                try:
                    await qr.recreate()
                except Exception as e:
                    print(f"recreate failed: {type(e).__name__}: {e}", flush=True)
                    await asyncio.sleep(3)
                    continue

        me = await client.get_me()
        write_env("SESSION", StringSession.save(client.session))
        print(f"LOGGED_IN id={me.id} name={me.first_name or ''}", flush=True)
        print("SESSION written to .env — restart the bot: ./start.sh", flush=True)
        return 0
    finally:
        await client.disconnect()


if __name__ == "__main__":
    threading.Thread(target=serve, daemon=True).start()
    try:
        raise SystemExit(asyncio.run(main()))
    except KeyboardInterrupt:
        sys.exit(130)
