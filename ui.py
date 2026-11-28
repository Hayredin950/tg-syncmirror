"""Chat UI for SyncMirror: cards, bars and inline keyboards.

Pure rendering — no Telegram calls, no state. `bot_ui.py` owns the flow and
just asks this module for the text and the buttons.

Telegram bots cannot choose colours, so the palette is emoji + a monospace
progress bar + generous whitespace, which reads well on both mobile and
desktop and never breaks when a value is long.
"""

from __future__ import annotations

from telethon import Button

BAR_FULL, BAR_EMPTY = "▰", "▱"
RULE = "─" * 18


# ------------------------------------------------------------------ format ----

def num(n) -> str:
    try:
        return f"{int(n):,}"
    except (TypeError, ValueError):
        return "?"


def posts(n) -> str:
    """`1 post` / `12 posts`."""
    try:
        n = int(n)
    except (TypeError, ValueError):
        return "? posts"
    return f"{n:,} post" if n == 1 else f"{n:,} posts"


def bar(pct: float, width: int = 12) -> str:
    pct = max(0.0, min(100.0, float(pct or 0)))
    filled = int(round(width * pct / 100))
    return BAR_FULL * filled + BAR_EMPTY * (width - filled)


def dur(secs: float | None) -> str:
    if not secs or secs < 0:
        return "—"
    secs = int(secs)
    h, rem = divmod(secs, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def size(n) -> str:
    try:
        n = float(n or 0)
    except (TypeError, ValueError):
        return "—"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return "—"


def clip(text: str, n: int = 42) -> str:
    text = (text or "").replace("\n", " ").strip()
    return text if len(text) <= n else text[: n - 1] + "…"


def field(emoji: str, label: str, value: str) -> str:
    return f"{emoji} **{label}** · {value}"


def card(title: str, rows: list[str], note: str = "") -> str:
    body = "\n".join(rows)
    out = f"{title}\n{RULE}\n{body}"
    if note:
        out += f"\n{RULE}\n{note}"
    return out


# ------------------------------------------------------------------ screens ---

def welcome(engine_line: str = "", default: str = "", busy: bool = False) -> str:
    state = "🟡 working" if busy else "🟢 online"
    head = f"✨ **SyncMirror**  ·  {state}"
    rows = [
        field("📥", "Mirror", "any range · same order · same captions"),
        field("⚡", "Speed", "server-side copy when Telegram allows it"),
        field("🧭", "Destination", default or "tap Settings to choose"),
    ]
    if engine_line:
        rows.append(field("🔑", "Engine", engine_line))
    rows.append(" ")
    rows.append("🔎 **Auto-feed** · jobs · internships · AI · learn · campus")
    rows.append("🧠 **Assistant** · answers · DM drafts · daily briefs")
    return card(head, rows,
                "**Quick start** — paste both links in one message:\n"
                "`first-link  last-link  [destination]`\n"
                "Example: `t.me/chan/100 t.me/chan/120 @mychat`\n"
                "Everything else runs on its own.")


def kb_main(busy: bool = False):
    rows = []
    if busy:
        rows.append([Button.inline("📊 Live job", b"menu:status")])
    rows += [
        [Button.inline("⚡ Mirror", b"menu:new"),
         Button.inline("🔎 Discover", b"as:discover")],
        [Button.inline("🧠 Ask", b"menu:ask"),
         Button.inline("📥 Drafts", b"menu:drafts")],
        [Button.inline("🗓 Schedule", b"menu:schedule"),
         Button.inline("🗂 History", b"menu:history")],
        [Button.inline("📊 Status", b"menu:status"),
         Button.inline("🗂 Topics", b"as:health")],
        [Button.inline("✨ Assistant", b"menu:assistant"),
         Button.inline("⚙️ Settings", b"menu:settings")],
        [Button.inline("🧭 Commands", b"cmd:home"),
         Button.inline("❓ Help", b"menu:help")],
    ]
    return rows


def help_card() -> str:
    return (
        "❓ **Help**\n" + RULE + "\n"
        "**1 · The fast way**\n"
        "Send both links and the destination in one message:\n"
        "`https://t.me/chan/100  https://t.me/chan/120  @mychat`\n\n"
        "**2 · Step by step**\n"
        "Send the first link → last link (`same` for one post) → destination "
        "→ topic.\n\n"
        "**Destinations**\n"
        "`@name` · `t.me/…` · `-100…` id · `saved` (your Saved Messages) · "
        "`skip` for the default.\n\n"
        "**During a job**\n"
        "⏸ pause · ▶️ resume · 🛑 stop. A stopped job can be continued from "
        "the last delivered post — no duplicates.\n\n"
        "**What gets copied**\n"
        "Strict order, albums kept together, captions untouched. Media is "
        "never dropped: normal sources copy server-side; protected sources "
        "are re-uploaded with the original caption and source links.\n\n"
        "**Your journal**\n"
        "I remember what happened in your Telegram today, yesterday and the "
        "day before. `/today` · `/yesterday` · `/history`, or just ask "
        "\"what happened yesterday?\"\n\n"
        "**DM replies**\n"
        "Choose how I answer each person: 📝 **draft** (nothing sent until you "
        "tap ✅), 🤖 **auto · voice** (adds the @SyncMirrorBot signature), "
        "⚡ **auto · silent**, 📩 **notify only**, or 🔕 **off**. `/dm` sets "
        "the default and the master switch; `/dm to <id|@user> <mode>` sets "
        "one person. Drafts also appear in the 📥 inbox topic.\n\n"
        "**Class brief**\n"
        "`/brief` (or `/summary`, `/class`) gives the simple version: next "
        "exam, coverage, new files and no-class notices — read only from "
        "your real class sources. `/exams` shows only exams with a countdown "
        "and coverage. `/materials` groups files by course. Both take a "
        "course name, like `/exams wireless` or `/materials formal`. "
        "`/changes raw` keeps the full newest-first list. `/lookup <question>` "
        "searches those same posts and answers with sources.\n\n"
        "**Contacts**\n"
        "`/contacts` lists every person you have DM history with, grouped by "
        "the mode they are in. Change everyone at once, select several people, "
        "or tap one person. Modes: 📝 draft · 🤖 auto voice · ⚡ auto silent · "
        "📩 notify · 🔕 off.\n\n"
        "**Assistant**\n"
        "Open 🧠 **Assistant** or type anything in this chat. "
        "`/remember <fact>` · `/memory` · `/forget <text>` · `/style` · "
        "`/reset`\n\n"
        "**Health**\n"
        "`/health` shows the database, class sync, backups and model state. "
        "`/backup` takes a checked snapshot; `/rebuild` repairs the agenda "
        "from real class posts without inventing anything.\n\n"
        "**Discovery**\n"
        "Twice a day I scan free public sources — Remotive, Arbeitnow, GitHub, "
        "arXiv, Dev.to, technology headlines and campus news — and post the "
        "best finds into 💼 jobs, 🎓 internships, 🤖 AI, 📖 learn, 📰 tech, "
        "📎 other and 🏫 campus. `/discover` scans now. `/topics` shows how "
        "each topic stays alive.\n\n"
        "**Commands**\n"
        "`/commands` opens the button menu · `/menu` · `/start` · `/status` · "
        "`/health` · `/backup` · `/rebuild` · "
        "`/settings` · `/ask` · `/lookup` · `/rag` · `/brief` · `/exams` · "
        "`/materials` · "
        "`/changes` · `/today` · `/yesterday` · "
        "`/schedule` · `/history` · `/dm` · `/contacts` · `/drafts` · "
        "`/waiting` · "
        "`/ai` · `/style` · `/memory` · `/feed` · `/sources` · `/prefs` · "
        "`/digest` · `/discover` · `/topics` · `/checkin` · `/jobs` · "
        "`/eval` · `/review` · `/intent` · `/prompts` · "
        "`/mirror` · `/cancel` · `/help`"
    )


def kb_help():
    return [[Button.inline("🧭 Commands", b"cmd:home"),
             Button.inline("⚡ Start a mirror", b"menu:new")],
            [Button.inline("🏠 Menu", b"menu:home")]]


def status_card(info: dict) -> str:
    if info.get("busy"):
        rows = [
            field("🟡", "Job", "running" if not info.get("paused") else "paused"),
            field("📥", "Range", f"`{info.get('range', '?')}`"),
            field("📤", "Target", f"`{info.get('target', '?')}`"),
        ]
        if info.get("head"):
            rows.append(field("🧩", "Now", f"`{info['head']}`"))
        rows += [
            field("📦", "Delivered", posts(info.get('posted', 0))),
            field("📈", "Progress", f"{num(info.get('done', 0))} / "
                                     f"{num(info.get('total', 0))} ids · "
                                     f"{info.get('pct', 0):.0f}%"),
        ]
        note = f"{bar(info.get('pct', 0))} {info.get('pct', 0):.0f}%"
    else:
        rows = [
            field("🟢", "Bot", "running · idle"),
            field("🔑", "Engine", info.get("engine", "bot only")),
            field("✍️", "Posts as", info.get("posts_as", "the bot")),
            field("📥", "Default", info.get("default", "not set")),
            field("🧹", "Auto-dedupe", "ON" if info.get("dedupe", True) else "OFF"),
            field("📈", "Today", info.get("today", "no jobs yet")),
        ]
        note = "Tap **New mirror** to start, or paste two links right here."
    return card("📊 **Status**", rows, note)


def kb_status(busy: bool, paused: bool = False, url: str = ""):
    rows = []
    if busy:
        rows.append([
            Button.inline("▶️ Resume" if paused else "⏸ Pause",
                          b"job:resume" if paused else b"job:pause"),
            Button.inline("🛑 Stop", b"job:cancel"),
        ])
        if url:
            rows.append([Button.url("🔗 Open destination", url)])
    rows.append([Button.inline("🔄 Refresh", b"menu:status"),
                 Button.inline("⚡ New mirror", b"menu:new")])
    rows.append([Button.inline("🏠 Menu", b"menu:home")])
    return rows


def review_card(info: dict) -> str:
    src = info.get("source", "?")
    rows = [
        field("📥", "Source", f"`{src}`"),
        field("🎯", "Range", f"`{info.get('start', '?')} → {info.get('end', '?')}`"),
        field("📤", "Target", f"`{info.get('target', '?')}`"
                              + (f" · topic {info['topic']}" if info.get("topic") else "")),
    ]
    if info.get("units"):
        rows.append(field("🧩", "Payload",
                          f"{posts(info['units'])} · "
                          f"{size(info.get('total', 0)) if info.get('total') else 'size later'}"))
    else:
        rows.append(field("🧩", "Payload",
                          f"about {num(info.get('span', 0))} ids · read after start"))
    if info.get("protected"):
        rows.append(field("🔒", "Protected", "server-side relay, no download"))
    if info.get("resume_from"):
        rows.append(field("⏩", "Resume", f"continues after id {num(info['resume_from'])}"))
    if info.get("person"):
        rows.append(field("👤", "Person", "they must have pressed /start once"))
    if info.get("saved"):
        rows.append(field("🔖", "Destination", "your Saved Messages — private"))
    if info.get("long_caps"):
        rows.append(field("📝", "Captions", f"{num(info['long_caps'])} continue as a reply"))
    note = info.get("note", "")
    return card("🔍 **Review**", rows, note)


def kb_review(forum: bool = False):
    row = [Button.inline("🎯 Target", b"tgt:other")]
    if forum:
        row.append(Button.inline("🧵 Topic", b"topic:pick"))
    row.append(Button.inline("✖️ Cancel", b"cancel"))
    return [
        [Button.inline("▶️ Start now", b"go")],
        row,
    ]


def progress_card(info: dict) -> str:
    pct = float(info.get("pct", 0) or 0)
    paused = info.get("paused")
    head = ("⏸ **Paused**" if paused else "⚡ **Mirroring**") + \
           f"  ·  ⏱ {dur(info.get('elapsed'))}"
    rows = [
        f"{bar(pct)}  **{pct:.0f}%**",
        field("📦", "Delivered", f"{num(info.get('posted', 0))} posts"),
        field("📈", "Progress", f"{num(info.get('done', 0))} / {num(info.get('total', 0))} ids"),
    ]
    rate = info.get("rate")
    if rate:
        rows.append(field("🚀", "Rate", f"{rate:.1f}/min · ETA {dur(info.get('eta'))}"))
    if info.get("head"):
        rows.append(field("🧩", "Now", f"`{clip(info['head'], 40)}`"))
    if info.get("last"):
        rows.append(field("🖼", "Last", f"`{clip(info['last'], 36)}`"))
    note = "Pause stops between posts. Stop keeps everything already delivered."
    return card(head, rows, note)


def kb_progress(paused: bool = False, url: str = ""):
    rows = [[
        Button.inline("▶️ Resume" if paused else "⏸ Pause",
                      b"job:resume" if paused else b"job:pause"),
        Button.inline("🛑 Stop", b"job:cancel"),
    ]]
    if url:
        rows.append([Button.url("🔗 Open destination", url)])
    return rows


def done_card(ok: bool, info: dict) -> str:
    if ok:
        head = "✅ **Mirror finished**"
    elif info.get("stopped"):
        head = "⏹ **Stopped**"
    else:
        head = "⚠️ **Finished with issues**"
    rows = [
        field("⏱", "Time", dur(info.get("secs"))),
        field("📦", "Posted", posts(info.get('posted', 0))),
        field("🧩", "Units", num(info.get("units", 0))),
    ]
    if info.get("rate"):
        rows.append(field("🚀", "Rate", f"{info['rate']:.1f}/min"))
    if info.get("check"):
        rows.append(field("🔎", "Content check", info["check"]))
    if info.get("target"):
        rows.append(field("📤", "Target", f"`{info['target']}`"))
    if info.get("missing"):
        rows.append(field("❌", "Missing", posts(info['missing'])))
        for line in info.get("missing_rows", [])[:5]:
            rows.append(f"   • {line}")
    if info.get("failures"):
        rows.append(field("⚠️", "Issues", f"{num(len(info['failures']))}"))
        for line in info["failures"][:5]:
            rows.append(f"   • {clip(line, 70)}")
    note = info.get("note", "")
    return card(head, rows, note)


def kb_done(ok: bool, url: str = "", can_continue: bool = False):
    rows = []
    if can_continue:
        rows.append([Button.inline("▶️ Continue where it stopped", b"job:continue")])
    if url:
        rows.append([Button.url("🔗 Open destination", url)])
    rows.append([
        Button.inline("🔍 Verify", b"job:verify"),
        Button.inline("⚡ New mirror", b"menu:new"),
    ])
    rows.append([Button.inline("🗂 Recent jobs", b"menu:jobs"),
                 Button.inline("🏠 Menu", b"menu:home")])
    return rows


def jobs_card(rows: list[dict]) -> str:
    if not rows:
        return card("🗂 **Recent jobs**", ["No finished jobs yet."],
                    "Start one with **New mirror**.")
    out = []
    for i, r in enumerate(rows, 1):
        mark = "✅" if r.get("ok") else "⚠️"
        out.append(
            f"{mark} **{i}.** `{r.get('source', '?')}` "
            f"`{r.get('ids', ['?', '?'])[0]}→{r.get('ids', ['?', '?'])[-1]}`\n"
            f"   → `{r.get('target', '?')}` · {posts(r.get('posts', 0))} · "
            f"{dur(r.get('secs'))} · {r.get('when', '')}")
    return card("🗂 **Recent jobs**", out,
                "Tap a job below to verify what is in its destination.")


def kb_jobs(items: list[dict]):
    rows = []
    for i, it in enumerate(items, 1):
        rows.append([Button.inline(f"🔍 Verify job {i}", f"jobs:verify:{i}".encode())])
    rows.append([Button.inline("🔄 Refresh", b"menu:jobs"),
                 Button.inline("🏠 Menu", b"menu:home")])
    return rows


def settings_card(info: dict) -> str:
    rows = [
        field("📥", "Default destination", info.get("default", "not set")),
        field("🧵", "Default topic", info.get("topic") or "General"),
        field("🧹", "Auto-dedupe", "ON" if info.get("dedupe", True) else "OFF"),
        field("🔒", "Duplicate policy",
              "removes copies after a verified job" if info.get("dedupe", True)
              else "keeps every copy"),
        field("⏱", "Auto-start", f"{num(info.get('auto_start', 0))} s"),
        field("🔑", "Engine", info.get("engine", "bot only")),
        field("✍️", "Posts as", info.get("posts_as", "the bot")),
    ]
    return card("⚙️ **Settings**", rows,
                "Defaults come from `.env`. Toggles here are saved and apply "
                "to new jobs immediately.")


def kb_settings(dedupe: bool):
    return [
        [Button.inline(f"🧹 Auto-dedupe: {'ON' if dedupe else 'OFF'}",
                       b"set:dedupe")],
        [Button.inline("🧵 Topic", b"topic:def"),
         Button.inline("🎯 Destination", b"tgt:other")],
        [Button.inline("🏠 Menu", b"menu:home")],
    ]


def topic_card(suggest=None) -> str:
    rows = []
    if suggest is not None:
        rows.append(field("🎯", "Suggested", f"topic {suggest} (from the link)"))
    rows.append(field("💬", "General", "no topic — the main chat"))
    rows.append(field("🧵", "Topic", "send the topic id, e.g. `2`"))
    return card("🧵 **Choose a topic**", rows,
                "A forum link such as `t.me/syncourse/2` means topic `2`.")


def kb_topic(suggest=None):
    rows = []
    if suggest is not None:
        rows.append([Button.inline(f"✅ Use topic {suggest}", b"topic:def")])
    rows.append([Button.inline("💬 General", b"topic:none"),
                 Button.inline("✖️ Cancel", b"cancel")])
    return rows


def error_card(title: str, detail: str, hint: str = "") -> str:
    rows = [f"```{clip(detail, 300)}```"]
    if hint:
        rows.append(f"💡 {hint}")
    return card(f"⚠️ **{title}**", rows)
