# Channel → Group mirror

A small working replacement for `vasusen-code/SaveRestrictedContentBot`, built to do
the two things that repo cannot do: read a **public** channel (including channels with
"Restrict saving content" enabled) and **post into your own group**.

## Why the original repo fails here

Tested `SaveRestrictedContentBot` (cloned, installed, inspected, mocked):

1. **Public links crash.** In `main/plugins/pyroplug.py`:

   ```python
   if 't.me/c/' or 't.me/b/' in msg_link:      # always True
       chat = int('-100' + str(msg_link.split("/")[-2]))
   ```

   `'t.me/c/'` is a non-empty string, so the condition is always true. For
   `t.me/xcon950/20` it then runs `int("-100xcon950")` and raises `ValueError`
   before any `try` block. Every public channel and group link dies this way.
   The "public chat" branch below it is dead code.

2. **No group target.** All uploads go to `sender` — the user who sent the link in
   the bot's DM. There is no `TARGET`/forward-to-chat option anywhere in the code.

3. **Bot client is used for the public path**, so even after fixing the `if`,
   `copy_message` from a content-protected channel is rejected by Telegram
   (`CHAT_FORWARDS_RESTRICTED`). Protected content must be downloaded and
   re-uploaded with a user session.

4. **Python 3.13 broken.** Its pinned fork of Telethon 1.24.0 imports `imghdr`,
   removed in Python 3.13. It only imports on ≤3.12.

5. **50 MB upload cap** on the paths that upload through the bot.

## What this tool does

Telethon **user** session:

- resolves `t.me/<name>/<id>`, `t.me/c/<id>/<id>`, `t.me/b/<bot>/<id>`, invite links
- downloads the media over MTProto (works when "restrict saving" is on)
- re-uploads it to your target group as a normal, forwardable message
- keeps video/audio attributes, albums, captions, text messages
- `--scan` lists message ids, `--count N` mirrors a range, `--dry-run` previews

## Setup (one time)

```bash
cd /home/hayredin/Music/tg
cp .env.example .env
python login.py          # asks phone, login code, 2FA password; writes SESSION to .env
```

`API_ID` / `API_HASH` come from https://my.telegram.org → API development tools.

## Use

```bash
# see what is inside the channel and pick an id
./.venv/bin/python save.py --scan 20 t.me/xcon950

# mirror one post into the group
./.venv/bin/python save.py t.me/xcon950/12 --to @syncourse

# mirror 10 consecutive posts
./.venv/bin/python save.py t.me/xcon950/12 --count 10 --to @syncourse

# preview without uploading
./.venv/bin/python save.py t.me/xcon950/12 --to @syncourse --dry-run
```

The account must be a member of the target group (and of the source channel if it
is private; add `--join` to let the script join a public source).

Keep `.env` private — `SESSION` is a full login to the account.

## Live test results (this machine)

Verified against the real entities:

| What | Result |
| --- | --- |
| `@xcon950` | channel `-1004356133439`, **has_protected_content: true** |
| `@syncourse` | supergroup `-1004340808889`, `@syncourse_bot` is a member |
| Bot reads protected channel via MTProto | works (messages 1-5: text, photo, 2 zips) |
| Bot downloads protected media | works (photo 37 KB, zip 146 MB) |
| Bot posts into the group | works (photo -> https://t.me/syncourse/846) |

Bot-token mode needs **no user login / no OTP**:

```bash
# list what the bot can see
./.venv/bin/python save.py --bot --scan 20 t.me/xcon950

# mirror
./.venv/bin/python save.py --bot t.me/xcon950/4 --to @syncourse
./.venv/bin/python save.py --bot t.me/xcon950/4 --count 5 --to @syncourse
```

The bot must be able to see the source (public channels work without membership;
private ones need the bot added, or use a user `SESSION`).

## Strict, as-is ordered mirror

`mirror_ordered.py` is the safe mode:

1. downloads **every** message in the range first and hashes it
2. aborts if any message is missing/deleted in the source
3. posts only after all downloads succeeded, in ascending message id
4. rolls back (deletes what it just posted) if any upload fails
5. re-reads the target and checks caption/order, writes `mirror_manifest.json`

```bash
./.venv/bin/python mirror_ordered.py --bot --count 3 t.me/xcon950/9 --to @syncourse
```

Captions are sent exactly as stored, with no `parse_mode`, no prefixes/suffixes.
Media keeps its original attributes (filename, video/audio metadata).

## `mirror.py` — one command, any range, any destination

```bash
# your exact case: channel posts 9..11 -> your group
./.venv/bin/python mirror.py \
  --start https://t.me/xcon950/9 \
  --end   https://t.me/xcon950/11 \
  --target https://t.me/syncourse
```

Other forms:

```bash
# numeric ids + chat
./.venv/bin/python mirror.py --start 9 --end 11 --source @xcon950 --target @syncourse

# one single post
./.venv/bin/python mirror.py --start https://t.me/xcon950/9 --target @syncourse

# preview only (downloads/posts nothing)
./.venv/bin/python mirror.py --start https://t.me/xcon950/9 --end 11 --target @syncourse --dry-run

# forum topic (if the target group uses topics)
./.venv/bin/python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse --topic 42

# byte-exact photos as files instead of photo bubbles
./.venv/bin/python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse --photos-as-files
```

Guarantees:

* ascending order; albums are sent as albums
* **download-first**: if anything is missing or fails to download, nothing is posted
* upload failure → the posts made by that run are deleted again
* captions/text sent exactly as stored (formatting entities kept, no prefixes)
* after posting, target order and caption equality are re-checked
* `mirror_state.json` remembers what was mirrored, so re-runs skip finished
  units (and re-post them if you deleted them from the group); `--force` redoes
  everything
* `mirror_manifest.json` lists source id → target id → link → sha256

Notes:

* the message id in `--target https://t.me/syncourse/1/` is ignored; the chat is
  the destination. Use `--topic` for forum topics.
* protected channels cannot be forwarded; this always means download → re-upload
  (same bytes, new message, no "Forwarded from" header).
* bot mode works for public sources. For a private source, add the bot to it or
  use a user `SESSION`.
* a bot can upload larger than 50 MB over MTProto (the 50 MB cap is Bot API only).

## Running with a user/group target

The target must be something the bot (or your user session) can actually post to:

* a group/channel where `@syncourse_bot` is a member (public: just its `@name`,
  private: its `-100…` id or an invite link, plus `--join`)
* or a user who has pressed **Start** on the bot (then the bot may DM them)

`@xcon750` is a *user* (`t.me/xcon750` -> "Contact @xcon750"), so a bot cannot
post there unless that account starts the bot. Otherwise use the group/channel.

Example for 12..14:

```bash
./.venv/bin/python mirror.py \
  --start https://t.me/xcon950/12 \
  --end   https://t.me/xcon950/14 \
  --target @syncourse
```

## Big files / flaky connections

Downloads are now **resumable**. Partial files are kept in `/tmp/tgm-cache`
(or `--workdir DIR`), so if the network drops, just run the same command again —
it continues from the byte it stopped at instead of restarting. Size is verified
after the download; nothing is posted until every item in the range is complete.

Common errors:

* `Cannot resolve target …` -> bot is not in that chat / user never started it
* `Cannot access @source` -> add `--join`, or add the bot to the private source
* `ABORT: missing/deleted in source` -> one of the ids does not exist
* `ABORT ... ConnectionError` -> network; re-run the same command (it resumes)

## Speed

`--workers 8` (default) splits each file into 8 ranges and downloads them in
parallel, with per-segment progress saved to `<file>.parts.json`. This is
usually several times faster than one MTProto stream. If Telegram starts
returning flood waits, lower it (`--workers 4`) or use `--workers 1`.
Progress survives Ctrl-C / network drops: rerun the same command to continue.

## Fast mode: server-side copy (default since v2)

`mirror.py` now sends the source file **by reference** (`InputMediaPhoto` /
`InputMediaDocument`), so Telegram copies the file it already stores. Nothing
is downloaded and nothing is uploaded: 156 MiB that used to take 10+ minutes
takes ~0.4 s per message.

* photos keep the exact same file (`photo.id` is identical)
* documents keep size, name and mime type
* captions are sent from `raw_text` + entities, byte-identical
* premium **custom emoji** are stripped by Telegram for bot senders (the
  emoji character stays, the animated premium variant is lost)
* `--mode auto` (default) falls back to download+upload if a copy is refused
* `--mode upload` forces the old behaviour, `--mode copy` never falls back

```bash
# the normal command — fast copy, in order, verified
./.venv/bin/python mirror.py \
  --start https://t.me/xcon950/12 \
  --end   https://t.me/xcon950/14 \
  --target @syncourse
```

### Long captions

A bot may send at most **1024 characters** per caption. If a source caption is
longer (message 14 in `xcon950` has 1323), `--long-caption fail` (default)
aborts with a clear message; `--long-caption split` posts the media with the
first 1024 characters and the rest as a **reply** to it. For an exact single
message, use a Telegram Premium **user** session (put `SESSION=...` in `.env`)
instead of the bot.

### Targets a bot cannot use

`@xcon750` is a **user account**, not a group. A bot can only write to a user
who has pressed Start on it. Otherwise use a group/channel where the bot is a
member (`@name`, `-100…` id, or invite link with `--join`).

## Simulation and tests

`simulate.py` runs the assistant through fake Telegram events, against a
throwaway copy of `assistant.db`, with the model switched off. It never sends
a message and never writes to the live database.

```bash
./.venv/bin/python simulate.py          # 65 fast offline checks
./.venv/bin/python simulate.py --rag    # + live index, rerank, long RAG
```

What it checks:

| Group | Example |
| --- | --- |
| dates | `9 Dec`, `tomorrow`, `20/11`, `in two weeks`, year rollover |
| routing | `when is the assignment due` → `assignment`; `tell me a joke` → none |
| review | an exam with no date is queued; ordinary chatter is ignored |
| prompts | save a version, activate it, read the card, reset to built-in |
| commands | `/prompts`, `/intent`, `/review`, `/eval` through a fake event |
| chat | a real DM question answered from real posts, no invented date |
| buttons | command-centre groups and prompt callback payloads |
| rag | `--rag`: light+graph, dense+rerank, cited answer, long summary |

Every line prints `ok` or `FAIL`; the exit code is non-zero if anything fails.
The same frozen cases power `/eval` inside the bot, so a change that breaks
the simulation also fails the nightly eval.

### Prompt versions in practice

```text
/prompts                          list names, active version and saved count
/prompts show rag.answer          read the active body
/prompts add rag.answer <body>    save a new, inactive version
/prompts use rag.answer 3         activate version 3
/prompts reset rag.answer         go back to the built-in prompt
```

The 🧩 **Prompts** button in the command centre opens the same actions, with
one button per version. A prompt can change wording and extraction style;
dates and facts still come only from real class posts.
