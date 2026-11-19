# Setup on a fresh machine

Everything runs locally; there is no server component. The script is a Telegram
**client** that logs in as *your own bot* using MTProto (Telethon).

## What the bot is

`mirror.py` does not "call a bot service". It connects to Telegram **as the bot**:

```
mirror.py  ──MTProto──▶  Telegram servers
             using  API_ID + API_HASH   (app credentials)
                    BOT_TOKEN            (identity = the bot)
```

* `API_ID` / `API_HASH` identify the client application (free, from my.telegram.org)
* `BOT_TOKEN` identifies the account that sends the requests (free, from @BotFather)
* There is **no phone number, no OTP, no user login**

The bot's access is exactly its own: whatever chats it is a member of, and
whatever permissions it has there. That is why a public channel works with no
setup while a private `t.me/c/...` link needs the bot added first.

## 1. Requirements

* Linux/macOS (Windows works with minor path changes)
* Python **3.10+**
* Internet access to `api.telegram.org`

```bash
python3 -m venv .venv
./.venv/bin/pip install -r requirements.txt      # telethon + cryptg
```

## 2. Get your own credentials

1. **my.telegram.org** → log in → *API development tools* → create an app.
   Copy `api_id` and `api_hash`.
2. Open **@BotFather** in Telegram → `/newbot` → pick a name/username.
   Copy the token (`123456789:AA...`).

## 3. Create `.env` (never share it)

```ini
API_ID=1234567
API_HASH=0123456789abcdef0123456789abcdef
BOT_TOKEN=123456789:AAExampleTokenFromBotFather
# optional defaults:
# TARGET=@mydestination
# TOPIC=2
# SESSION=            # optional user session instead of the bot (see login.py)
```

```bash
chmod 600 .env
```

## 4. Give the bot access

| role | what to do |
|---|---|
| destination group/channel | add the bot; give it *Post messages* (admin) so it can post |
| destination forum topic | also pass `--topic N` (or set `TOPIC=N`) |
| public source | nothing, just use `https://t.me/name/123` |
| private source | add the bot, create an invite link, use `https://t.me/+HASH/123 --join` |

A bot **cannot** post to a user account unless that user pressed Start on the bot.

## 5. Run

```bash
./.venv/bin/python mirror.py \
  --start https://t.me/SOURCE_CHANNEL/100 \
  --end   https://t.me/SOURCE_CHANNEL/120 \
  --target @mydestination \
  --topic 2
```

Preview first:

```bash
./.venv/bin/python mirror.py --start https://t.me/SOURCE_CHANNEL/100 --end 120 \
  --target @mydestination --dry-run
```

## Files to copy to another machine

```
mirror.py          the tool
requirements.txt   dependencies
.env               YOUR credentials (do not share; create a new one instead)
```

Optional: `login.py` / `qr_login.py` only if you want a real user account
session instead of a bot.

## Limits you will hit (Telegram, not the script)

* bot captions: max **1024** chars → `--long-caption split` posts the rest as a reply
* premium custom emoji are stripped for bot senders (text/formatting/links stay)
* bots cannot DM users who never started them
* private sources require membership (invite link + `--join`)
* one process per session file at a time (`bot_mirror.session`); the script locks it

## Speed

Default `--mode auto` asks Telegram to **copy the file server-side**: no download,
no upload. A 1 GiB range takes seconds. `--mode upload` forces the old
download+re-upload path (parallel and resumable) if a copy is ever refused.
