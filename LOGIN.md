# Login & private chats — cheat sheet

Everything lives in `/home/hayredin/Music/tg-syncmirror`.
You only need to log in **once**; the session is saved in `.env` (`SESSION=…`)
and stays valid until you log out from Telegram → Devices.

## Link your account (QR — fastest)

```bash
cd /home/hayredin/Music/tg-syncmirror
./.venv/bin/python -u qr_web.py
```

Then, on this computer, open:

```
http://127.0.0.1:8765/
```

1. The page shows a QR code and refreshes it automatically.
2. Phone: **Telegram → Settings → Devices → Link Desktop Device** → scan.
3. If your account has **two-step verification**, the page changes to a
   password form by itself — type the 2FA password **there**.
   (It is used locally only; never written to a log or sent to the bot.)
4. "Account linked" appears, `SESSION` is written to `.env`, and the running
   bot switches to your account within ~10 s. Nothing else to do.

The script keeps running after login (so the page stays up). Stop it with
`Ctrl+C` or `pkill -f "[q]r_web.py"` — the bot keeps the session.

## Link your account (phone + code, no browser)

```bash
./.venv/bin/python login_user.py --phone +YOUR_NUMBER   # sends the code
./.venv/bin/python login_user.py --code 12345           # code from Telegram
./.venv/bin/python login_user.py --password 'your-2fa'  # only if asked
./.venv/bin/python login_user.py --status               # check
```

Start `qr_web.py` **or** the phone flow, not both at the same time.

## Everyday use

```bash
./start.sh        # start (auto-restarts after crashes/network loss)
./stop.sh         # stop
tail -f bot_ui.log
```

In the bot chat: paste the two links in one message → tap **Start**.

```
https://t.me/c/3900018111/39 https://t.me/c/3900018111/57
```

`/status` shows `🔑 engine: your account` when the session is active.

## Protected chats ("Restrict saving content")

If the source channel has *Restrict saving content* enabled, Telegram refuses
server-side copying:

```
ChatForwardsRestrictedError: You can't forward messages from a protected chat
```

There is no bypass — Telegram enforces this for user accounts and bots alike.
The bot detects it and falls back to **download + re-upload** (still in order,
just not instant). For normal chats the copy path stays in use (a 1.1 GiB file
copies in ~2 s; 19 posts in 1.5 s).

To get the fast path on a channel you own: **Channel settings → Restrict
saving content → off**.

## If the bot does not answer

```bash
tail -f bot_ui.log
```

* `[…] in 2078574296: '…'` — the message reached the bot
* no `in` line — it never arrived (connection drop). Resend it; the supervisor
  and the 45 s watchdog bring the bot back automatically.
* `[copy] … fell back to download: ChatForwardsRestrictedError` — protected
  chat, expected (see above)
* `./stop.sh && ./start.sh` to force a clean restart
