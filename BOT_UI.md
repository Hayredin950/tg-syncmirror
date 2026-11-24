# Interactive bot (@SyncMirrorBot)

`bot_ui.py` is the chat front-end. It reuses the same engine as `mirror.py`
(server-side copy, strict order, verification, rollback).

## One-time setup

1. In Telegram, open `@syncourse` -> **Add members** -> `@SyncMirrorBot`.
2. Make it **admin** with *Post messages* (recommended), or ensure members may post.
3. Same for any private source channel: add `@SyncMirrorBot` as a member
   (public sources need nothing).

## Run

```bash
cd /home/hayredin/Music/tg-syncmirror
./start.sh                # background
tail -f bot_ui.log        # watch
pkill -f bot_ui.py        # stop
```

Foreground instead:

```bash
./.venv/bin/python -u bot_ui.py
```

## Use it from Telegram

Open `https://t.me/SyncMirrorBot` -> **Start**, then:

1. first message link, e.g. `https://t.me/channel/100`
2. last message link, or `same` for only that message
3. destination: tap the default button (`@syncourse · topic 2`) or send another
   `@name`, t.me link, `-100…` id
4. topic id for forums (or `none`)
5. review card -> **Start now** (small ranges also auto-start)

The UI is card-based with inline buttons on every screen:

* **Home** — New mirror · Status · Recent jobs · Settings · Help
* **Review** — the range, payload size, protection/resume notes; Start · Target ·
  Topic · Cancel
* **Live job** — progress bar, delivered count, rate and ETA; Pause/Resume ·
  Stop · Open destination
* **Finished** — time, posts, rate, content check (matched/missing/duplicates);
  Continue after a stop · Verify · New mirror
* **Recent jobs** — last five runs, each with **Verify**
* **Settings** — auto-dedupe toggle, topic, destination

`/cancel` stops a running job (keeping delivered posts) or drops the current
step. `/menu`, `/status`, `/jobs`, `/settings` open the cards directly.

## Config (`.env`)

| key | meaning |
|---|---|
| `BOT_TOKEN` / `BOT_UI_TOKEN` | this bot's token |
| `ALLOWED_USERS` | comma-separated numeric ids allowed to use it |
| `DEFAULT_TARGET` | destination pre-filled by the button |
| `DEFAULT_TOPIC` | forum topic pre-filled (2 = Machine Learning) |
| `BOT_UI_SESSION` | session file name for the running bot |

Anyone not in `ALLOWED_USERS` is refused — and shown their own id so the owner
can add it.

## Notes

* jobs run one at a time; a second request gets "a job is running"
* captions over 1024 chars are automatically continued as a reply
* a failing post is skipped and listed; posts that already succeeded are kept
* duplicated posts a job creates are removed automatically after a verified run
* history of runs: `bot_ui_history.jsonl`

## Optional destination

At the "Where should I post?" step you can send `skip` (or `default`, `-`) and
the bot uses `DEFAULT_TARGET` + `DEFAULT_TOPIC` from `.env`. The same values are
offered as buttons. Only when neither a button nor `skip` is used does it ask
for a chat/topic explicitly.

## Fast path (recommended)

Paste **one or two links in one message**:

```
https://t.me/SOURCE/100 https://t.me/SOURCE/120
```

The bot verifies the range, shows the preview, and uses the default destination
(`DEFAULT_TARGET` + `DEFAULT_TOPIC`) — no target question. One tap on **Start**.

* one link only  -> that single message
* add `@otherchat` (or a `-100…` id) anywhere in the same message to override
  the destination for that run
* **Change destination** button on the preview, if you prefer the step-by-step

## Commands

| command | purpose |
|---|---|
| `/start` or `/mirror` | begin the guided flow |
| `/status` | idle/busy, default target, current range |
| `/cancel` | drop the current setup |
| `/help` | short instructions |

BotFather command list:

```
mirror - Mirror a range (paste start + end links)
status - Show state and defaults
cancel - Cancel the current setup
help - How to use the bot
```

## Default destination = this chat

`DEFAULT_TARGET=self` (the default in `.env`) makes the bot post the mirrored
messages **into the chat where you talk to it** (the bot DM). No group needed.

* add `@somechannel` in the same message to send that run elsewhere
* or tap **Change destination**
* `DEFAULT_TARGET=@syncourse` restores the group as default

## Private channels / groups (`t.me/c/...`)

A private chat has no username, so the bot can only read it if it is a member.

1. **Best:** add `@SyncMirrorBot` to the channel/group (admin with *Post
   messages* + history is ideal). Then the normal `t.me/c/<id>/<msg>` links work.
2. **Invite link:** send the invite link alone (`https://t.me/+HASH`) and the bot
   joins; or include the messages: `https://t.me/+HASH/39 https://t.me/+HASH/57`.
3. If the bot is refused (`ChatInviteRequestAdminApproval` etc.), an admin must
   approve it or add it directly.

## Private channels / groups — account engine (recommended)

A bot cannot read a chat it was never added to. Your own account already can,
so the bot can use **your account** as the engine: it reads/copies server-side
(no downloads, no re-upload) and still talks to you in the bot chat.

Link the account once — either way writes `SESSION=…` to `.env`:

**QR (no phone number needed)**
```bash
./.venv/bin/python -u qr_web.py
# open http://127.0.0.1:8765/qr.html on this computer
# phone: Settings → Devices → Link Desktop Device → scan
```

**Phone + code**
```bash
./.venv/bin/python login_user.py --phone +15551234567
./.venv/bin/python login_user.py --code 12345      # code Telegram sends you
./.venv/bin/python login_user.py --password '…'    # only if 2FA is on
```

The running bot watches `.env` and switches to the account engine within
~10 s — no restart. `/status` shows `🔑 engine: your account` when active.

Then private links work like any other:

```
https://t.me/c/3900018111/39 https://t.me/c/3900018111/57
```

Notes

* with the account engine, `DEFAULT_TARGET=self` posts into the bot chat via
  your account (server-side copy, instant); use `DEFAULT_TARGET=me` for Saved
  Messages, or `@group` / `-100…` for anywhere you can post
* remove the session with `./.venv/bin/python login_user.py --status` to check,
  or `sed -i 's/^SESSION=.*/SESSION=/' .env` + restart to go back to bot-only
* only one process may use a session file at a time; the daemon owns
  `bot_ui_syncmirror.session`, login helpers use their own files

## Running / stopping

```bash
./start.sh     # starts a supervisor that restarts the bot after crashes
./stop.sh      # stops supervisor + bot
tail -f bot_ui.log
```

The supervisor matters: when this machine loses connectivity for a while,
Telethon gives up after its retries; the supervisor relaunches it in 5 s.

## Linking the account (QR + 2FA)

```bash
./.venv/bin/python -u qr_web.py
```

Open `http://127.0.0.1:8765/` **on this computer**, scan with the phone. If the
account has two-step verification, the same page shows a password field — the
password is used locally and is never logged or sent to the bot. On success
`SESSION` goes into `.env` and the running bot switches within ~10 s.

Bare invite links now work too: send `https://t.me/+HASH` and the bot (or the
linked account) joins the chat; then normal `t.me/c/...` links resolve.

## Troubleshooting "no reply"

The bot logs every incoming update and pings Telegram every 45 s:

```bash
tail -f bot_ui.log
```

* `in 2078574296: '…' step=…` — the message reached the bot
* no `in` line at all — the update never arrived (network/connection)
* `[watchdog] ping failed` — connection is down; after 3 failures the process
  restarts itself, and the supervisor relaunches it if it exits
* still nothing? `./stop.sh && ./start.sh`

## Assistant

Two extra features ride on the same daemon (one Telegram connection):

* **DM drafts** — a private message to you produces a draft reply in the bot
  chat with Send / Edit / Rewrite / Dismiss. `dm_mode=auto` sends without asking.
  Off by default; `/ai on`.
* **Curated feed** — watches the sources you add, keeps the posts that match
  your preference profile, summarises them and posts them into the matching
  topic of your forum group. Deduped across sources, with a link to the
  original. `/feed on` after `/feed target @yourforum`.

Commands and environment knobs are listed in `COMMANDS.md`.
