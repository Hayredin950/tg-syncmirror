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
5. preview -> **Start**

It replies with the exact links of what it posted. `/cancel` stops at any step.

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
* if a step fails mid-run, the posts made by that run are deleted again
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
