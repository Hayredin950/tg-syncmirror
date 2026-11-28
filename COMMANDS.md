# SyncMirror — commands

Everything here works **from any directory** (the `syncmirror` command is in
`~/.local/bin`, which is on your PATH).

## The `syncmirror` command

```bash
syncmirror start      # start the bot (auto-restarts after crashes)
syncmirror stop       # stop it
syncmirror restart    # restart it
syncmirror status     # alive? + engine + last log line
syncmirror log        # follow the log, Ctrl+C to quit
syncmirror qr         # start the QR login page
syncmirror link       # print the QR page URL only
syncmirror login ...  # phone/code/2FA login (see below)
syncmirror update     # git pull + restart
syncmirror dir        # print the app directory
syncmirror help
```

The script itself lives in the repo (`bin/syncmirror`). If the command is
missing on a new machine:

```bash
install -Dm755 ~/Music/tg-syncmirror/bin/syncmirror ~/.local/bin/syncmirror
# or, before the repo is cloned:
SYNCMIRROR_DIR=/path/to/tg-syncmirror ~/.local/bin/syncmirror status
```

## Login (once)

QR — easiest:

```bash
syncmirror qr
```

Open **http://127.0.0.1:8765/** → phone: **Telegram → Settings → Devices →
Link Desktop Device** → scan. With 2FA the page switches to a password form by
itself. When it says *Account linked*, verify with `/status` in the bot.
`Ctrl+C` closes the page; the session stays.

Phone + code (no browser):

```bash
syncmirror login --phone +251XXXXXXXXX
syncmirror login --code 12345
syncmirror login --password 'your-2fa'   # only if asked
syncmirror login --status
```

## Bot commands (`@SyncMirrorBot`)

```
/menu       home card with buttons
/start      home menu (does not start a job)
/mirror     new mirror job
/ask <text> ask the assistant a question directly
/status     live job card, engine, destination, today's totals
/jobs       last five jobs, each with a Verify button
/settings   defaults, auto-dedupe toggle, engine
/help       how it works
/cancel     stop the running job (keeps what is delivered) / drop a step
```

## Assistant (DM drafts + curated feed)

```bash
/ai                  assistant card: drafts on/off, feed on/off, topics, digest
/ai on | /ai off     draft replies to people who DM you (nothing is sent until you tap Send)
/ai auto             opt into automatic replies signed by @SyncMirrorBot
/dm                   reply modes, master switch, per-person overrides
/dm on | /dm off      master switch for all DM handling
/dm mode <mode>       default mode: draft | auto_agent | auto | notify | off
/dm to <peer> <mode>  one person's mode (id, @user, name, or `last`)
/dm to list           show every per-person override
/dm sign <text>       set the agent signature; `/dm sign reset` restores it
/dm cap <n>           drafts/replies per 24 h (0 pauses new replies)
/dm cooldown <min>    minimum minutes between automatic replies to one person
/dm burst <seconds>   how long to wait for the rest of a burst (default 25)
/feed on | /feed off start/stop watching your sources
/feed target @group  destination forum group; creates one topic per category
/feed topic ml 123   manual topic id for a category
/feed every 300      poll interval in seconds
/feed now            read the sources once, right now
/feed field on|off   keep job/internship posts to software, AI and ML roles
/sources add @chan   watch a channel or group (also a t.me link, -100… id, or `dm`)
/sources remove @chan | /sources list
/topics              every topic, what keeps it alive, and when it last posted
/prefs               show the keyword profile per category
/prefs add ml rag, embeddings      (remove works the same way)
/digest              what happened in the last 24 h
/discover            scan free public sources now and post the best finds as the bot
/checkin             send today's agenda + one-tap actions to your DM

/drafts              every waiting DM draft, tap one to review and send
/waiting             who wrote and has not been answered yet (alias /unanswered)
/today               journal of what happened in your Telegram today
/yesterday           journal of yesterday
/history             the last five days at a glance
/ask <question>      ask anything (same as typing it in the chat)
/style               your learned voice: profile and real reply examples
/style learn         re-read your private chats + class groups and refresh your voice
/style reset         forget the learned voice and start over
/style settings      answer length + emoji preference (also /voice)
/memory              facts you asked me to remember
/remember <fact>     keep a fact for future answers and drafts
/forget <text>       remove a fact (`/forget all` clears them)
/reset               clear the chat history (memory and schedule stay)
/eval                run the frozen date, index and invented-date checks
/review              class posts with no readable date; add or dismiss one
/intent              phrasings the router has learned, and unmatched questions
/prompts             versioned prompts: read, try and roll back
```

### Eval and review (facts never learn)

`/eval` runs a frozen set stored in your own database:

- **Dates** — 26 fixed notices (`9 Dec`, `tomorrow`, `next Tuesday`,
  `in two weeks`, `20/11`, year rollover) parsed against the post's own
  timestamp, plus notices that state no date and must stay silent.
- **Index recall@5** — real class posts used as their own query; the right
  post must come back in the top five.
- **Review queue** — posts that should wait for you (exam with no date) must
  be queued, and ordinary chatter must not be.
- **Routing** — 14 phrasings, including the ones that must stay unmatched.
- **Prompts** — every active prompt must still be substantial and ask for
  JSON only, so a bad edit cannot quietly change the contract.
- **Invented dates** — an answer that names a date the posts do not contain
  must be caught. This is a hard fail, not a score.

A nightly run stores the result in `learning_runs` and DMs you if it fails.
`/health` shows the last result.

`/review` lists class posts that mention an exam, quiz, assignment or
deadline but no readable date. They are never shown as facts. Confirm one
with `/review add <id> YYYY-MM-DD`, or dismiss it with `/review skip <id>`.

### Routing by meaning (`/intent`)

Every free-text question is logged with the route it took. When a class
question falls through to the generic brief, it is kept as an unmatched
query. `/intent` shows those, plus how many phrasings are learned.

- `/intent add when is the lab report due => assignment`
- labels: `exam`, `assignment`, `material`, `update`, `final`, `mid`

A learned label only chooses a safe, read-only card. Dates and facts still
come from the real class posts, and the same phrasing set is checked by
`/eval` (routing accuracy) before any change is trusted.

### Prompt versions (`/prompts`)

Four prompts may change over time: `agenda.extract`, `rag.answer`,
`rag.deep`, `rag.rerank`. Every saved body is kept and only one is active.

- `/prompts` — every name, its active version and how many are saved
- `/prompts show rag.answer` — read the active body
- `/prompts add rag.answer <body>` — save a new version (inactive)
- `/prompts use rag.answer 3` — activate that version
- `/prompts reset rag.answer` — go back to the built-in prompt

A prompt changes wording and extraction style, never facts. `/eval` refuses
a version that is empty, too short, or no longer asks for JSON only. Tapping
a prompt name in the 🧩 Prompts card opens the same actions as buttons.

### Journal and questions

The assistant records what actually happens — class/islamic/movie posts it
relays, feed matches, DMs and drafted/sent replies, schedule changes — and
keeps a short written summary for each day. Ask in plain English:

```
do we have class today?
what is my schedule tomorrow?
what happened yesterday?
catch me up
```

Schedule questions are answered from the recorded agenda, **not** invented.
A post saying “No class tomorrow” is stored against the day it refers to (using
the post's own timestamp), kept as a cancellation notice, and answered the next
day. `/today`, `/yesterday`, `/history` show the journal; `what happened …`
uses it too.

### Class search with sources

`/lookup <question>` searches the real class posts (keywords + embeddings +
the entity graph), reranks them, then answers only from what the posts prove,
with post numbers and links. `/lookup deep <topic>` groups the answer by
course. `/rag` shows index coverage; its buttons reindex or fill vectors.
Nothing is answered from guesswork, and dates are checked against the posts.

### Discovery — the feed fills itself

Twice a day (08:00 and 17:00 by default) the assistant scans free public
sources and posts what is genuinely useful, always as **@SyncMirrorBot**:

| topic | discovered from |
|---|---|
| 💼 jobs | Remotive, Arbeitnow (junior / entry / remote roles) |
| 🎓 internships | the same boards, filtered for intern / trainee / graduate |
| 🤖 AI · ML · DL | arXiv (cs.AI, cs.LG, cs.CL), GitHub ML projects, Dev.to |
| 📖 learn | GitHub Python projects, Dev.to tutorials |
| 📰 tech | technology headlines, Dev.to engineering posts |
| 📎 other | Dev.to developer articles and extras |
| 🏫 campus | Google News for Addis Ababa University |

Every item is deduplicated by URL and headline, capped per category and per
day (default 16), and never repeated for five days. If the network is down the
run simply finds nothing — it does not fail or post filler. `/discover` runs a
scan immediately; the 🔎 **Discover** button does the same.

**Source of every post.** Nothing is posted anonymously:

- Telegram mirrors show `📡 Source: <channel/group>`, a `🔗 Channel:` link and
  a `🔗 Original post:` link.
- Discovered items show `📡 Source: <site>` with a link to the site and
  `🔗 Original:` with a direct link to the job, paper, repo or article.
- `/sources` lists every Telegram source and every discovery site with links.

### Media is never dropped

If a post has a photo, video, voice note, GIF, sticker or document, the media
goes with it. Normal sources are copied server-side through a private relay
channel. Protected (`noforwards`) sources — such as the instructor channel —
cannot be forwarded, so the bot downloads the attachment and re-uploads it
itself (up to the 50 MB bot limit), keeping the caption and source links. Only
if both paths are impossible does it post a text card that links the original,
so nothing disappears silently.

### Topics

The destination is a forum group. Related categories share one topic:

| topic | holds |
|---|---|
| 💼 jobs | junior / entry-level roles |
| 🎓 internships | internships, graduate programmes, traineeships |
| 🤖 AI · ML · DL | AI, machine learning and deep learning in one place |
| 📚 class | every class-group post as-is + schedule notices |
| 🏫 campus | university announcements |
| 🕌 islamic | the chosen Islamic channels, forwarded as posted |
| 🎬 movies & series | the three chosen movie channels |
| 📖 learn | courses and tutorials from the DevPack channels |
| 📥 inbox | every DM: who wrote, what they said, your reply, live summary |
| 🧠 for you / 🌙 evening | daily recommendations and the evening summary |
| 📎 other | anything relevant that fits nothing else |

`ml`/`dl` are aliased to `ai`, and `campus` to `class` (`topic_alias` in the
settings file), so merged categories never split again.

### Inbox mirror

Each DM is mirrored into **📥 inbox** with the sender, the message and the
drafted or sent reply. A pinned **📊 DM summary** card updates itself after
every send, rewrite or dismiss. Class groups and the instructor channel are
forwarded exactly as posted into **📚 class & campus** — reading them never
sends a read receipt.

Drafts arrive in the bot chat with **Send · Edit · Rewrite · Dismiss**. In
`draft` mode nothing leaves your account until **Send**; **Edit** takes the next
message you type as the reply text. Cooldown (10 min per person) and a daily
cap (25) stop loops.

**Bursts and mixed content** — messages are queued per person, then merged
into one reply after a short silence (`/dm burst`, default 25 s). Text, photo
captions, voice notes, round videos, video, audio, GIFs, stickers and files
are all described in the same card, so nothing is dropped. If the same person
writes again before you send, the existing draft is updated instead of
creating a duplicate. Different people are answered in parallel, up to three
at a time, and each person's messages stay in order. When the daily cap is
reached the messages stay queued and you get one notice — nothing is silently
discarded.

**After the machine was off** — a heartbeat remembers the last moment the
assistant was alive. On the next start it reads the gap before normal polling:
private messages are queued per person (up to the newest 30 per conversation),
channel posts are paged oldest-first so a long absence cannot skip older
items, and you get one **🌅 Back online** card with the duration, how many
updates were read, how many posts were recovered, and how many DMs are queued.
Feed recovery is capped by `catchup_max_posts` (default 20); anything still
waiting continues in the normal poll cycles, and source pointers are never
moved past an unread message.

**Reply modes** — set the default with `/dm mode`, then override anyone with
`/dm to <id|@user> <mode>`:

| mode | behaviour |
|---|---|
| `draft` | write a draft; send only when you tap ✅ Send |
| `auto_agent` | send automatically, signed `— By @SyncMirrorBot · he replies when he is available` |
| `auto` | send automatically with no signature |
| `notify` | send nothing; just tell you they wrote |
| `off` | ignore this person completely |

Per-person overrides win over the default, so you can keep the default `off`
and auto-answer only selected people. Every draft and receipt card has an
**⚙️ This person** button for switching that contact's mode without typing.

**Where to find drafts:** tap **📥 Drafts** on the home menu, send `/drafts`, or
open the **📥 inbox** topic in your group. Each card has the sender, their
message and the proposed reply. Nothing is ever sent automatically while the
mode is `draft`.

The feed **forwards the original post first**, so the real channel name, media
and layout are always visible. Only when a channel forbids forwarding does it
fall back to a card that names the source and prints the post link. The same
post seen in several channels is posted once, and the same headline is not
repeated within 72 hours. Keyword rules work offline; an LLM improves the
summary and the borderline calls:

```
LLM_API_KEY=sk-...
LLM_BASE_URL=https://api.openai.com/v1     # any OpenAI-compatible endpoint
LLM_MODEL=gpt-4o-mini
```

State lives in `assistant.db` and `assistant_settings.json` (both gitignored).

## Chat UI

Every screen is an editable card with inline buttons, so nothing is lost when
a callback is dropped by the network:

| screen | buttons |
|---|---|
| Home | New mirror · Status · Recent jobs · Drafts · Assistant · History · Settings · Help |
| Review | Start now · Target · Topic · Cancel |
| Live job | Pause/Resume · Stop · Open destination |
| Finished | Continue (after Stop) · Verify · New mirror · Recent jobs |
| Recent jobs | Verify job 1…5 · Refresh |
| Settings | Auto-dedupe on/off · Topic · Destination |

* **Pause** takes effect between posts; **Stop** keeps everything delivered and
  offers **Continue**, which resumes after the last delivered post.
* **Verify** re-reads the destination and compares content by file id/text —
  it reports matched / missing / duplicates and can delete surplus copies.
* Auto-dedupe (default on) removes duplicates a job created itself; turn it off
  in Settings (`bot_ui_settings.json`, not committed).
* A card that would not change is not re-sent, so repeated taps never spin.

Fastest use — paste the range **and the destination in one message**:

```
https://t.me/machine_learning_courses/1641 https://t.me/machine_learning_courses/1654 https://t.me/syncourse/1
https://t.me/Mosh4Learning/560 https://t.me/Mosh4Learning/570 @my_channel
https://t.me/c/3900018111/39 https://t.me/c/3900018111/57
https://t.me/Detectiv_Conan_AR_DUB/1468 https://t.me/Detectiv_Conan_AR_DUB/1469 saved
https://t.me/Mosh4Learning/2 https://t.me/Mosh4Learning/4 @SomePerson
```

Rules: links in the **same chat** are the range; a link to a **different chat**
is the destination, and its number is the forum topic (`/syncourse/1` → topic 1).
Without a destination it goes to `DEFAULT_TARGET`.

Destination can be any of:

- `@username` or a `t.me/…` link — a channel, a group, or a person
- `saved` / `me` / `myself` — your own **Saved Messages**
- `-100…` — a private channel/group id (optional; you normally never need it)
- omitted — `DEFAULT_TARGET` from `.env` (`self` = bot DM)

The bot shows the range, then **starts by itself after 6 s**. Tap **Start now**
to start immediately, **Cancel** (or `/cancel`) to stop. A text `start` also
works, in case a button press gets lost. Ranges over 40 messages or 2 GiB wait
for an explicit start.

**Progress is sent to the bot DM, never into the destination channel** — the
destination only receives the mirrored content. Example:

```
11/20 · 45..45 video 106.7 MiB
⬆️ ul 45: 47% · 50.0 MiB / 106.7 MiB
✅ Done in 18.8s · 13 post(s)
https://t.me/syncourse/1/1034 …
```

If one message cannot be posted it is skipped and listed at the end; everything
already posted stays (`⚠️ Done with issues`).

## BotFather (one time, command menu)

`@BotFather → /setcommands → @SyncMirrorBot` → paste this whole block:

```
start - Home menu and buttons
menu - Home menu and buttons
discover - Scan public sources now
scan - Scan public sources now
topics - Topic health and what keeps each topic alive
dm - DM reply modes, master switch and per-person settings
checkin - Send today's check-in
mirror - Start a new mirror job
ask - Ask the assistant a question
lookup - Search your class posts and answer with sources
rag - Class index status and reindex
schedule - Show today's class schedule
drafts - Waiting DM drafts
today - What happened in your Telegram today
yesterday - What happened yesterday
history - The last five days at a glance
status - Current job, engine and destination
jobs - Last five jobs
settings - Defaults and preferences
ai - Assistant status and DM draft mode
feed - Start or stop the curated feed
sources - List or edit watched sources
prefs - Show the keyword profile per category
digest - The last 24 hours at a glance
style - Answer length and emoji preference
memory - Facts I remember about you
remember - Save a fact for future answers
forget - Remove a fact
reset - Clear the chat history
help - How it works
cancel - Stop the current job or step
```

## Speed — server-side only

- **Public channels, groups, people, Saved Messages:** the bot copies
  server-side (Telegram re-uses the existing file) — a 1 GiB range takes
  seconds. Nothing is downloaded.
- **Protected channels** (“Restrict saving content”, `noforwards`): forwarding
  is forbidden, so the bot downloads the attachment and uploads it itself with
  the original caption and source links (up to 50 MB). Photos, videos, voice
  notes, GIFs and documents are all preserved.
- **Media in the curated feed:** normal channels are relayed through the
  private **SyncMirror relay** channel (created once, bot promoted) and copied
  to the topic by the bot — so the destination sender is always
  @SyncMirrorBot, with the media intact.
- **Private `t.me/c/…` channel the bot is not in:** the bot cannot read the
  source at all, so that one falls back to download + re-upload. Add
  `@SyncMirrorBot` to that channel/group (member is enough) and it becomes an
  instant server-side copy.

### Large ranges (1000+ messages)

These are on by default, no flags needed:

- the range is read in **120-id windows**, so the first post goes out in
  seconds instead of after a multi-minute fetch;
- chunk reads run **in parallel** with per-call retries;
- album expansion is a **single batched fetch**, not one request per album;
- protected sources use a **batched relay**: the bot forwards up to ~100
  messages per call to the DM, then your account forwards them to the
  destination in one call (`drop_author`, so no “Forwarded from” header);
- **resume:** progress is saved after every delivered unit. If the link drops
  and the job stops, send the same range again and press **Start** — it
  continues from the last delivered id, with no duplicates.

Tuning (optional, in `.env`):

```
FETCH_WINDOW=120        # ids read per window
RELAY_BATCH=20          # units per batched relay (capped at 100 messages)
CALL_TIMEOUT_SECS=45    # one Telegram call may not hang longer than this
AUTO_START_SECS=6       # auto-start delay for small ranges
AUTO_START_MAX_UNITS=40 # bigger ranges wait for an explicit Start
AUTO_START_MAX_BYTES=2147483648
```

The runtime resume marker is `bot_ui_resume.json` (not committed).

## Automatic verification (every job)

At the end of every job the bot re-reads what it posted and matches it to the
source **by content**, not by message id:

- media are matched by document/photo id + size (identical after a server-side
  copy), text by its full text;
- the source must appear in the destination as an **in-order** sequence, so a
  missing or reordered post fails the check;
- leftover destination copies with known content are **duplicates**; they are
  deleted automatically (they are only ever messages this job posted) and the
  count is reported.

The result is shown in the bot DM, never in the destination:

```
✅ Done in 812s · 1274 post(s)

🔎 content check: 1274 posts · missing 0 · duplicates 0
```

Turn the duplicate cleanup off with `DEDUPE_AFTER_JOB=0` in `.env`.

### Re-checking an old job (read-only)

```bash
syncmirror verify --source Detectiv_Conan_AR_DUB --start 3 --end 1469 \
                  --target @Natnael_Tigistu
```

It prints source vs destination counts, first/last posts side by side, anything
missing and any surplus copies. It never posts. Add `--delete-duplicates` to
remove the surplus copies it found (it refuses unless the whole range matched).


## Service details (this PC)

```bash
systemctl --user status syncmirror-bot
systemctl --user restart syncmirror-bot
journalctl --user -u syncmirror-bot -n 100
tail -f /home/hayredin/Music/tg-syncmirror/bot_ui.log
```

Survive logout / reboot (one time, asks your password):

```bash
sudo loginctl enable-linger hayredin
```

## Moving to a server later

The bot needs a **long-running process + persistent disk** for `.env`,
`*.session`, `bot_ui_seen.json` — not Vercel/GitHub Actions. Use a small VPS
(Oracle Always Free ARM, or Fly.io ~$2–3/mo, Railway $5/mo):

```bash
rsync -a ~/Music/tg-syncmirror/ user@host:~/tg-syncmirror/
ssh user@host 'cd ~/tg-syncmirror && python3 -m venv .venv && \
  ./.venv/bin/pip install -r requirements.txt'
# then install the same systemd unit, or:
docker run -d --restart=always --env-file .env \
  -v "$PWD:/app" -w /app python:3.12 \
  bash -lc './.venv/bin/python -u bot_ui.py'
```
