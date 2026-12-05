#!/usr/bin/env python3
"""bot_ui.py — interactive front-end for mirror.py.

Chat flow:
    /start -> first link -> last link -> destination -> topic -> confirm -> posts

It reuses the engine from mirror.py (parse_link, copy_unit, send_unit, ...), so
content is still mirrored in strict order, as-is, with server-side copy.

Run:      ./.venv/bin/python bot_ui.py
Config:   .env  (API_ID, API_HASH, BOT_TOKEN or BOT_UI_TOKEN)
Optional: ALLOWED_USERS=123456789,987654321   DEFAULT_TARGET=@syncourse
          DEFAULT_TOPIC=2                     BOT_UI_SESSION=bot_ui
"""

from __future__ import annotations

import asyncio
import datetime as dt
import faulthandler
import json
import os
import re
import signal
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

from telethon import Button, TelegramClient, events, utils
from telethon.tl.types import MessageMediaWebPage
from telethon.sessions import StringSession

import assistant
import mirror
import orchestrator
import tasks
import ui
import verify as vfy
from mirror import (
    CAPTION_LIMIT_BOT,
    build_units,
    chat_key,
    copy_unit,
    expand_albums,
    fetch_ids,
    human,
    kind_of,
    media_size,
    parse_link,
    prepare_unit,
    resolve,
    send_unit,
)

HERE = Path(__file__).resolve().parent
HISTORY = HERE / "bot_ui_history.jsonl"
RESUME_FILE = HERE / "bot_ui_resume.json"

SETTINGS_FILE = HERE / "bot_ui_settings.json"


def load_settings() -> dict:
    try:
        d = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


SETTINGS: dict = load_settings()


def save_settings() -> None:
    try:
        SETTINGS_FILE.write_text(json.dumps(SETTINGS, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"[settings] save failed: {type(e).__name__}: {e}", flush=True)


def dedupe_on() -> bool:
    if "dedupe" in SETTINGS:
        return bool(SETTINGS["dedupe"])
    return os.environ.get("DEDUPE_AFTER_JOB", "1") != "0"


def target_label(st: dict) -> tuple[str, bool, bool]:
    """(name, is_other_person, is_saved) for cards."""
    ref = str(st.get("target_ref") or "").strip()
    ent = st.get("target")
    if ref.lower() in {"me", "saved", "myself"}:
        return "Saved Messages", False, True
    uname = getattr(ent, "username", None)
    if getattr(ent, "bot", False):
        return ("@" + uname) if uname else "this bot chat", False, False
    if type(ent).__name__ == "User":
        return (getattr(ent, "first_name", None) or ref or "their DM"), True, False
    return (getattr(ent, "title", None) or ref or "?"), False, False


def friendly_target(val: str) -> str:
    val = (val or "").strip()
    if val.lower() in SELF_VALUES:
        return "this chat"
    return val or "not set"


def welcome_text() -> str:
    default = friendly_target(CFG.get("target") if CFG else "")
    engine_line = ("your account · private chats OK" if WORKER is not None
                   else "bot only · public chats")
    return ui.welcome(engine_line, default, BUSY)


SESSIONS: dict[int, dict] = {}
BUSY = False
RUNNING: dict[int, dict] = {}      # uid -> state of the live job
_SAFE_EDIT: list = [None]          # set by run(); lets module helpers edit
LAST_JOB: dict[int, dict] = {}     # uid -> state of the last job
JOBS: dict[int, list] = {}         # uid -> recent history rows
VERIFY_CACHE: dict[int, dict] = {} # uid -> last on-demand check
AUTO_START = int(os.environ.get("AUTO_START_SECS", "6"))
# Ids of messages the mirror posted into the bot's own DM. They are the
# owner's own content coming back in, not commands, so the bot must ignore
# them instead of answering (which caused a reply loop on self-mirror).
MIRROR_POSTED: dict[int, float] = {}
MIRROR_POSTED_TTL = 900.0
# A short window after a self-mirror job when plain text in the DM is still
# considered mirrored content (covers a post that arrives just after the job).
SELF_MIRROR_UNTIL = 0.0
COUNTDOWNS: dict[int, asyncio.Task] = {}
# The capabilities behind each owner's last /agent answer, so a follow-up
# ("what about formal?") stays on the same capability.
AGENT_CONTEXT: dict[int, list] = {}


def remember_agent_plan(uid: int, plan) -> None:
    """Keep the last content capability as the base for a follow-up.

    A status check is not a useful thing to follow up on, so it leaves the
    previous subject in place.
    """
    kinds = [t.get("kind") for t in (plan or []) if isinstance(t, dict)]
    if not kinds or kinds == ["assistant.status"]:
        return
    AGENT_CONTEXT[uid] = plan
LIVE: set[asyncio.Task] = set()
CALL_TIMEOUT = int(os.environ.get("CALL_TIMEOUT_SECS", "45"))
STALL_SECS = int(os.environ.get("STALL_SECS", "600"))
# a range this big never starts on its own: a mistyped link must not kick off
# a 100 GiB download by accident
BIG_UNITS = int(os.environ.get("AUTO_START_MAX_UNITS", "40"))
BIG_BYTES = int(os.environ.get("AUTO_START_MAX_BYTES", str(4 * 1024 ** 3)))
WORKER: TelegramClient | None = None   # optional user session (member of private chats)
# Read .env now: the posting-engine choice below and every other env default
# must be known before cfg() runs.
mirror.load_env()
# Who writes the mirrored posts into the destination: the bot (server-side copy,
# instant) or the user account. Default `bot` keeps the old behaviour. A
# destination that is read by *another* bot must use `user`: Telegram never
# shows one bot the messages of another, so bot-authored posts are invisible to
# any consumer bot no matter how it tries to read them.
TARGET_ENGINE = os.environ.get("TARGET_ENGINE", "bot").strip().lower()
BOT_USERNAME = ""
PREMIUM = False
HISTORY_LOCK = asyncio.Lock()
RESUME_LOCK = asyncio.Lock()


def resume_key(st: dict) -> str:
    return (f"{st.get('start_chat')}:{st['start']['msg']}:{st['end']}:"
            f"{st.get('target_ref')}:{st.get('topic')}")


def resume_load() -> dict:
    try:
        return json.loads(RESUME_FILE.read_text())
    except Exception:
        return {}


async def resume_mark(key: str, last_id: int) -> None:
    async with RESUME_LOCK:
        data = resume_load()
        data[key] = max(int(data.get(key) or 0), int(last_id))
        RESUME_FILE.write_text(json.dumps(data, indent=2))


def resume_point(st: dict) -> int:
    """How far a previous run of this exact range got (0 = start fresh)."""
    data = resume_load()
    val = int(data.get(resume_key(st)) or 0)
    if val:
        return val
    prefix = f"{st.get('start_chat')}:{st['start']['msg']}:{st['end']}:"
    return max([int(v) for k, v in data.items() if k.startswith(prefix)] or [0])


async def resume_done(key: str) -> None:
    async with RESUME_LOCK:
        data = resume_load()
        if data.pop(key, None) is not None:
            RESUME_FILE.write_text(json.dumps(data, indent=2))
SEEN_FILE = HERE / "bot_ui_seen.json"
HANDLED: dict[int, list[int]] = {}   # chat -> recent handled message ids
INFLIGHT: set[int] = set()           # being handled right now
UPD_OFFSET: int | None = None  # Bot API getUpdates offset


# --------------------------------------------------------------------- config --

def cfg() -> dict:
    mirror.load_env()
    allowed = set()
    for part in os.environ.get("ALLOWED_USERS", "").replace(";", ",").split(","):
        part = part.strip()
        if part.lstrip("-").isdigit():
            allowed.add(int(part))
    return {
        "api_id": int(os.environ["API_ID"]),
        "api_hash": os.environ["API_HASH"],
        "token": os.environ.get("BOT_UI_TOKEN") or os.environ.get("BOT_TOKEN", ""),
        "session": os.environ.get("BOT_UI_SESSION", "bot_ui"),
        "allowed": allowed,
        "target": os.environ.get("DEFAULT_TARGET", "").strip(),
        "topic": int(os.environ["DEFAULT_TOPIC"]) if os.environ.get("DEFAULT_TOPIC", "").strip().isdigit() else None,
    }


SELF_VALUES = {"", "self", "here", "chat", "this", "@self", "@here", "@chat"}


_BOT_CHAT: list = [None]


async def resolve_bot_chat(client):
    """The bot's own DM as a user entity, without a username lookup.

    A StringSession keeps no entity cache, so after a restart the numeric id
    alone is not enough. GetDialogs is allowed for a user account and is not
    part of the ResolveUsername flood wait; do it once per process.
    """
    if _BOT_CHAT[0] is not None:
        return _BOT_CHAT[0]
    bid = int(getattr(assistant, "BOT_RELAY_ID", 0) or 0)
    refs = []
    if bid:
        refs.append(bid)
    if BOT_USERNAME and assistant.flood_ready():
        refs.append("@" + BOT_USERNAME)
    for ref in refs:
        try:
            ent = await client.get_entity(ref)
            if ent is not None:
                _BOT_CHAT[0] = ent
                return ent
        except Exception:
            pass
    if bid:
        try:
            async for d in client.iter_dialogs(limit=300):
                if getattr(d.entity, "id", None) == bid:
                    _BOT_CHAT[0] = d.entity
                    return d.entity
        except Exception as e:
            print(f"[target] bot chat lookup failed: "
                  f"{type(e).__name__}: {e}", flush=True)
    return None


async def resolve_default(client, event):
    """Default destination: a configured chat, or this chat / the bot chat."""
    val = (CFG.get("target") or "").strip()
    eng = WORKER or client
    if val.lower() in SELF_VALUES:
        if WORKER is not None:
            ent = await resolve_bot_chat(WORKER)
            if ent is not None:
                return ent, None
        return await event.get_chat(), None
    # The configured destination is already in the entity cache; rebuilding it
    # avoids a fresh lookup (and the flood wait that follows one).
    try:
        import assistant as _assistant
        cached = _assistant.cached_entity(val, eng)
        if cached is not None:
            return cached, CFG.get("topic")
    except Exception:
        pass
    return await eng.get_entity(val), CFG.get("topic")


class UserSessionOffline(SystemExit):
    """Raised when the user engine is required but not connected."""


def engine(event):
    """Client that reads/copies/sends: the user session when configured.

    With TARGET_ENGINE=user the bot session must never stand in for a user
    session that is down: its access hashes are different, so reads fail with
    ChannelInvalidError and private chats are invisible anyway. Fail clearly
    instead of silently switching accounts.
    """
    if TARGET_ENGINE == "user" and WORKER is None:
        raise UserSessionOffline(
            "Your user session is offline right now, so I cannot read or "
            "mirror that link. Reconnect the account and try again.")
    return WORKER or event.client


def env_value(key: str) -> str:
    """Read one key straight from .env (so a new login is picked up live)."""
    try:
        for line in (HERE / ".env").read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip().strip("'\"")
    except Exception:
        pass
    return ""


async def start_worker(sess: str) -> bool:
    """Connect the user session used as the engine for private chats."""
    global WORKER, PREMIUM
    w = None
    try:
        w = TelegramClient(StringSession(sess), CFG["api_id"], CFG["api_hash"],
                           connection_retries=15, retry_delay=3,
                           request_retries=15, timeout=30)
        await w.connect()
        if not await w.is_user_authorized():
            raise RuntimeError("SESSION is not authorized (run login_user.py)")
        wme = await w.get_me()
        WORKER = w
        try:
            assistant.register_account(w, "user")
        except Exception:
            pass
        PREMIUM = bool(getattr(wme, "premium", False))

        @w.on(events.MessageDeleted)
        async def on_deleted(event):
            """Forget a class post the instructor removed."""
            try:
                ref = str(event.chat_id or "")
                if not ref:
                    return
                ids = list(getattr(event, "deleted_ids", None) or [])
                if not ids and getattr(event, "deleted_id", None):
                    ids = [event.deleted_id]
                for mid in ids:
                    assistant.class_deleted(ref, int(mid))
            except Exception as e:
                print(f"[deleted] {type(e).__name__}: {e}", flush=True)

        print(f"Worker: user session as {wme.first_name} (id {wme.id}) "
              f"premium={PREMIUM}", flush=True)
        return True
    except Exception as e:
        print(f"Worker disabled: {type(e).__name__}: {e}", flush=True)
        if w is not None:
            try:
                await w.disconnect()
            except Exception:
                pass
        return False


async def watch_session():
    """Pick up a freshly linked account without restarting the bot."""
    seen = env_value("SESSION")
    while True:
        await asyncio.sleep(10)
        if WORKER is not None:
            return
        cur = env_value("SESSION")
        if not cur or cur == seen:
            continue
        seen = cur
        if await start_worker(cur):
            return


def load_seen() -> None:
    global HANDLED, UPD_OFFSET
    try:
        d = json.loads(SEEN_FILE.read_text(encoding="utf-8"))
        HANDLED = {int(k): list(v) for k, v in (d.get("handled") or {}).items()}
        UPD_OFFSET = d.get("offset")
    except Exception:
        pass


def save_seen() -> None:
    try:
        SEEN_FILE.write_text(json.dumps(
            {"offset": UPD_OFFSET,
             "handled": {str(k): v for k, v in HANDLED.items()}}), encoding="utf-8")
    except Exception:
        pass


def mark_handled(chat_id: int, msg_id: int) -> None:
    ids = HANDLED.setdefault(chat_id, [])
    if msg_id not in ids:
        ids.append(msg_id)
        if len(ids) > 300:
            del ids[:-300]
    save_seen()


def bot_api(method: str, params: dict) -> dict:
    url = (f"https://api.telegram.org/bot{CFG['token']}/{method}?"
           + urllib.parse.urlencode(params))
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read().decode())


def is_allowed(uid: int, allowed: set[int]) -> bool:
    return not allowed or uid in allowed


def is_mirror_echo(mid: int, text: str, busy: bool) -> bool:
    """True when an incoming message is content the mirror itself posted.

    Mirrored posts land in the bot's DM as ordinary messages, so without this
    the bot would answer them as if the owner had typed them. A recorded id is
    exact; `busy` is the safety net for the moment between sending a post and
    recording its id, when any plain text is still mirror traffic.
    """
    if mid and int(mid) in MIRROR_POSTED:
        MIRROR_POSTED.pop(int(mid), None)
        return True
    if busy or time.time() < SELF_MIRROR_UNTIL:
        return not (text or "").startswith("/")
    return False


def link_for(entity, msg_id: int, topic: int | None) -> str:
    if type(entity).__name__ == "User":
        return ""  # delivered straight into this chat
    username = getattr(entity, "username", None)
    if username:
        if topic:
            return f"https://t.me/{username}/{topic}/{msg_id}"
        return f"https://t.me/{username}/{msg_id}"
    cid = getattr(entity, "id", 0)
    return f"https://t.me/c/{cid}/{msg_id}"


def peer_key(client, entity) -> tuple:
    """Stable key for (client, chat), tolerant of unusual peer objects."""
    try:
        return (id(client), utils.get_peer_id(entity))
    except Exception:
        return (id(client), str(getattr(entity, "id", entity)))


def chat_url(entity, topic=None) -> str:
    """Public link to a destination chat (empty for a person / Saved Messages)."""
    if entity is None or type(entity).__name__ == "User":
        return ""
    username = getattr(entity, "username", None)
    if username:
        return f"https://t.me/{username}" + (f"/{topic}" if topic else "")
    return f"https://t.me/c/{getattr(entity, 'id', 0)}" + (f"/{topic}" if topic else "")


def today_stats() -> str:
    today = dt.datetime.now(dt.timezone.utc).date()
    jobs = ok = 0
    try:
        for line in HISTORY.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            when = dt.datetime.fromisoformat(row["time"])
            if when.date() != today:
                continue
            jobs += 1
            ok += 1 if row.get("ok") else 0
    except Exception:
        pass
    if not jobs:
        return "no jobs yet"
    return f"{jobs} jobs · {ok} ok" + (f" · {jobs - ok} issue(s)" if jobs > ok else "")


def recent_jobs(limit: int = 5) -> list[dict]:
    rows = []
    try:
        lines = HISTORY.read_text(encoding="utf-8").splitlines()
    except Exception:
        return rows
    for line in reversed(lines):
        try:
            r = json.loads(line)
        except Exception:
            continue
        when = dt.datetime.fromisoformat(r["time"]).astimezone()
        rows.append(r)
        if len(rows) >= limit:
            break
    return rows


def live_info(st: dict) -> dict:
    live = st.get("live") or {}
    start = st.get("start", {}) or {}
    return {
        "busy": True,
        "paused": bool(st.get("paused")),
        "range": f"{st.get('start_chat', '?')}/{start.get('msg', '?')} → {st.get('end', '?')}",
        "target": target_label(st)[0] if st.get("target") else "?",
        "head": live.get("head", ""),
        "posted": live.get("posted", 0),
        "done": live.get("done", 0),
        "total": live.get("total", 0),
        "pct": live.get("pct", 0),
    }


def status_payload(uid: int) -> tuple[str, list]:
    st = RUNNING.get(uid)
    if st is not None:
        return (ui.status_card(live_info(st)),
                ui.kb_status(True, bool(st.get("paused")),
                             chat_url(st.get("target"), st.get("topic"))))
    default = friendly_target(CFG["target"])
    if CFG["topic"]:
        default += f" · topic {CFG['topic']}"
    return (ui.status_card({
        "busy": False,
        "engine": ("your account · private chats OK" if WORKER is not None
                   else "bot only · public chats"),
        "posts_as": ("your account" if TARGET_ENGINE == "user" else "the bot"),
        "default": default,
        "dedupe": dedupe_on(),
        "today": today_stats(),
    }), ui.kb_status(False))


def jobs_payload(uid: int) -> tuple[str, list]:
    items = recent_jobs()
    JOBS[uid] = items
    rows = []
    for r in items:
        when = dt.datetime.fromisoformat(r["time"]).astimezone()
        rows.append({
            "ok": bool(r.get("ok")),
            "source": r.get("source", "?"),
            "ids": r.get("ids", ["?", "?"]),
            "target": r.get("target", "?"),
            "posts": len(r.get("posted") or []),
            "secs": r.get("seconds"),
            "when": when.strftime("%d %b %H:%M"),
        })
    return ui.jobs_card(rows), ui.kb_jobs(items)


def settings_payload() -> tuple[str, list]:
    default = friendly_target(CFG["target"])
    dedupe = dedupe_on()
    return (ui.settings_card({
        "default": default,
        "topic": CFG["topic"],
        "dedupe": dedupe,
        "auto_start": AUTO_START,
        "engine": ("your account · private chats OK" if WORKER is not None
                   else "bot only · public chats"),
        "posts_as": ("your account" if TARGET_ENGINE == "user" else "the bot"),
    }), ui.kb_settings(dedupe))


async def show_status(event) -> None:
    await event.respond(*status_payload(event.sender_id))


async def show_jobs(event) -> None:
    await event.respond(*jobs_payload(event.sender_id))


async def show_settings(event) -> None:
    await event.respond(*settings_payload())


def tasks_card(limit: int = 8) -> str:
    """What the durable bus has been doing lately."""
    stats = tasks.stats()
    rows = tasks.list_tasks(limit)
    lines = []
    if stats:
        lines.append(" · ".join(f"{k} {v}" for k, v in sorted(stats.items())))
    else:
        lines.append("No tasks recorded yet.")
    for r in rows:
        kind = r.get("kind") or "?"
        status = r.get("status") or "?"
        created = r.get("created") or 0
        when = dt.datetime.fromtimestamp(created).strftime("%H:%M")
        tail = ""
        if status == "failed" and (r.get("error") or "").strip():
            tail = " — " + ui.clip(r["error"], 42)
        lines.append(f"• {when} `{kind}` · {status}{tail}")
    return ui.card("🧵 **Tasks**", lines, "The durable bus behind /agent")


async def show_tasks(event) -> None:
    await event.respond(tasks_card(),
                        buttons=[[Button.inline("🔄 Refresh", b"cmd:run:tasks"),
                                  Button.inline("🧠 Agent", b"cmd:run:agent")],
                                 [Button.inline("🏠 Menu", b"menu:home")]])


# ------------------------------------------------------- command centre -----

CMD_DESC = {
    "ask": "ask about class, exams, assignments or the day",
    "agent": "one front door that delegates to the right capability",
    "tasks": "the durable task bus: queued, running, done, failed",
    "lookup": "search your real class posts and answer with sources",
    "rag": "class index status, reindex and fill vectors",
    "changes": "newest class posts from your real sources",
    "brief": "the short, simplified class brief with insights",
    "exams": "only the exams, with countdown and coverage",
    "materials": "files grouped by course",
    "today": "what happened today",
    "yesterday": "what happened yesterday",
    "schedule": "the week's schedule and exams",
    "history": "the last five days",
    "dm": "DM reply modes and per-person settings",
    "contacts": "every DM person grouped by reply mode",
    "drafts": "pending replies waiting for you",
    "waiting": "people still waiting for an answer",
    "ai": "assistant status and the master switches",
    "style": "how replies sound",
    "memory": "what the assistant keeps about you",
    "feed": "feed status and switches",
    "sources": "which channels and groups it reads",
    "prefs": "topics the feed should look for",
    "digest": "what was collected in the last day",
    "discover": "scan public sources right now",
    "topics": "topic health in your forum",
    "checkin": "send the daily check-in to your DM",
    "status": "mirror status and the current job",
    "jobs": "recent mirror jobs",
    "settings": "mirror defaults",
    "health": "database, class sync, backups and model health",
    "backup": "snapshot the database now and rotate old copies",
    "rebuild": "repair the agenda from real class posts",
    "eval": "frozen date, index and invented-date checks",
    "review": "class posts with no readable date, kept for you",
    "intent": "learn new phrasings for class questions",
    "prompts": "versioned prompts: read, try and roll back",
    "mirror": "start a new mirror job",
    "cancel": "stop the running job or clear a mode",
    "reset": "clear this chat's history",
    "remember": "save a fact for answers and drafts",
    "forget": "remove a saved fact",
    "help": "how the bot works",
    "menu": "the main menu",
}

CMD_GROUPS = [
    ("class", "📚", "Class", "brief, exams, materials, schedule", [
        ("📋", "Brief", "brief"),
        ("📝", "Exams", "exams"),
        ("📄", "Materials", "materials"),
        ("🔎", "Search posts", "lookup"),
        ("🧠", "Index", "rag"),
        ("🧭", "Routing", "intent"),
        ("🆕", "Raw posts", "changes"),
        ("❓", "Ask", "ask"),
        ("📅", "Today", "today"),
        ("📆", "Yesterday", "yesterday"),
        ("🗓", "Schedule", "schedule"),
        ("🗂", "History", "history"),
    ]),
    ("dm", "💬", "DMs", "reply modes, drafts, contacts and memory", [
        ("✉️", "DM modes", "dm"),
        ("👥", "Contacts", "contacts"),
        ("📥", "Drafts", "drafts"),
        ("⏳", "Waiting", "waiting"),
        ("🤖", "Assistant", "ai"),
        ("🗣", "Style", "style"),
        ("🧠", "Memory", "memory"),
    ]),
    ("feed", "📡", "Feed", "sources, preferences and discovery", [
        ("📡", "Feed status", "feed"),
        ("📚", "Sources", "sources"),
        ("⚙️", "Preferences", "prefs"),
        ("📊", "Digest", "digest"),
        ("🔎", "Discover", "discover"),
        ("🗂", "Topics", "topics"),
        ("☀️", "Check-in", "checkin"),
    ]),
    ("system", "⚙️", "System", "mirror jobs, health, settings and this chat", [
        ("🧠", "Agent", "agent"),
        ("🧵", "Tasks", "tasks"),
        ("📊", "Status", "status"),
        ("🩺", "Health", "health"),
        ("💾", "Backup", "backup"),
        ("🧩", "Rebuild", "rebuild"),
        ("🧪", "Eval", "eval"),
        ("🧐", "Review", "review"),
        ("🧩", "Prompts", "prompts"),
        ("🧾", "Jobs", "jobs"),
        ("⚙️", "Settings", "settings"),
        ("⚡", "Mirror", "mirror"),
        ("✖️", "Cancel", "cancel"),
        ("🔄", "Reset chat", "reset"),
        ("🧠", "Remember", "remember"),
        ("🗑", "Forget", "forget"),
        ("❓", "Help", "help"),
        ("🏠", "Menu", "menu"),
    ]),
]


def commands_home_text() -> str:
    rows = [f"{icon} **{title}** — {desc}"
            for _gid, icon, title, desc, _cmds in CMD_GROUPS]
    return ui.card("🧭 **Commands**", rows,
                   "Tap a group to open it · every command has buttons")


def commands_home_buttons():
    return [
        [Button.inline("📚 Class", b"cmd:grp:class"),
         Button.inline("💬 DMs", b"cmd:grp:dm")],
        [Button.inline("📡 Feed", b"cmd:grp:feed"),
         Button.inline("⚙️ System", b"cmd:grp:system")],
        [Button.inline("📊 Status", b"cmd:run:status"),
         Button.inline("🧠 Agent", b"cmd:run:agent")],
        [Button.inline("❓ Help", b"cmd:run:help")],
        [Button.inline("🏠 Menu", b"menu:home")],
    ]


def commands_group(gid: str):
    group = next((g for g in CMD_GROUPS if g[0] == gid), None)
    if group is None:
        return commands_home_text(), commands_home_buttons()
    _gid, icon, title, desc, cmds = group
    lines = [f"**{cmd}** — {CMD_DESC.get(cmd, '')}"
             for _i, _n, cmd in cmds]
    buttons, row = [], []
    for _icon, name, cmd in cmds:
        row.append(Button.inline(f"{_icon} {name}", f"cmd:run:{cmd}".encode()))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([Button.inline("⬅️ Commands", b"cmd:home"),
                    Button.inline("🏠 Menu", b"menu:home")])
    return ui.card(f"{icon} **{title}**", lines,
                   f"{desc} · tap a command below"), buttons


class _CbProxy:
    """Callback event that answers like a message, so handlers can edit."""

    def __init__(self, event):
        self._event = event
        self.client = event.client
        self.sender_id = event.sender_id
        self.chat_id = getattr(event, "chat_id", None)

    async def respond(self, text, buttons=None):
        await safe_edit(self._event, text, buttons=buttons)
        return self._event

    async def edit(self, *a, **k):
        return await self._event.edit(*a, **k)


async def run_command_button(event, name: str) -> None:
    """Run one command from the command centre, rendered as a card."""
    uid = event.sender_id or 0

    async def safe_edit(ev, text, buttons=None):
        fn = _SAFE_EDIT[0]
        if fn is not None:
            return await fn(ev, text, buttons=buttons)
        try:
            return await ev.edit(text, buttons=buttons)
        except Exception:
            return None
    back = [[Button.inline("⬅️ Commands", b"cmd:home"),
             Button.inline("🏠 Menu", b"menu:home")]]

    if name == "ask":
        await safe_edit(event, assistant.ask_card(), buttons=assistant.ask_buttons())
        return
    if name in ("agent", "agent_today", "agent_feed", "agent_status",
                "agent_exams", "agent_schedule", "agent_materials",
                "agent_assignments"):
        prompts = {
            "agent_today": "what did my class post today",
            "agent_exams": "when is the next exam",
            "agent_schedule": "what's my schedule tomorrow",
            "agent_materials": "show the course materials",
            "agent_assignments": "any assignments due",
            "agent_feed": "what's new in my feed",
            "agent_status": "status",
        }
        agent_kb = agent_buttons()
        if name in prompts:
            await safe_edit(event, "🧠 Working on it…", buttons=back)
            try:
                out = await orchestrator.run(prompts[name], owner=str(uid),
                                             previous=AGENT_CONTEXT.get(uid))
                remember_agent_plan(uid, out.get("plan"))
                text = (out.get("text") or "").strip() or "Nothing came back."
            except Exception as e:
                text = f"⚠️ Agent failed: {type(e).__name__}: {e}"
            parts = assistant.split_text(text, 3400)
            head = parts[0] + (f"\n\n`1/{len(parts)}`" if len(parts) > 1 else "")
            await safe_edit(event, head,
                            buttons=agent_kb if len(parts) == 1 else None)
            for i, part in enumerate(parts[1:], 2):
                await event.respond(part + f"\n\n`{i}/{len(parts)}`",
                                    buttons=agent_kb if i == len(parts) else None)
            return
        await safe_edit(event, orchestrator.help_text(), buttons=agent_kb)
        return
    if name == "tasks":
        await safe_edit(event, tasks_card(), buttons=[
            [Button.inline("🔄 Refresh", b"cmd:run:tasks"),
             Button.inline("🧠 Agent", b"cmd:run:agent")],
            [Button.inline("⬅️ Commands", b"cmd:home"),
             Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name == "lookup":
        await safe_edit(event, ui.card("🔎 **Search your class posts**", [
            "Send `/lookup <question>` and I search your real class posts, "
            "then answer with sources.",
            "`/lookup deep <topic>` gives a grouped summary.",
        ], "For example: “when is the wireless mid?”"),
            buttons=[[Button.inline("📚 Class brief", b"cls:brief"),
                      Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name == "rag":
        await safe_edit(event, assistant.rag_stats_card(),
                        buttons=assistant.rag_buttons())
        return
    if name == "brief":
        await safe_edit(event, assistant.class_brief_card(7),
                        buttons=assistant.class_brief_buttons(7))
        return
    if name == "exams":
        await safe_edit(event, assistant.exam_brief_card(), buttons=[
            [Button.inline("📚 Class brief", b"cls:brief"),
             Button.inline("📄 Materials", b"cls:materials")],
            [Button.inline("⬅️ Commands", b"cmd:home"),
             Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name == "materials":
        await safe_edit(event, assistant.class_materials_card(30), buttons=[
            [Button.inline("📚 Class brief", b"cls:brief"),
             Button.inline("📝 Exams", b"cls:exams")],
            [Button.inline("⬅️ Commands", b"cmd:home"),
             Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name == "changes":
        await safe_edit(event, assistant.class_changes_card(7),
                        buttons=[[Button.inline("✨ Simpler view", b"cls:brief"),
                                  Button.inline("📅 Today", b"cmd:run:today")],
                                 [Button.inline("⬅️ Commands", b"cmd:home"),
                                  Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name in ("today", "yesterday"):
        off = 0 if name == "today" else 1
        await safe_edit(event, assistant.day_card(off),
                        buttons=[[Button.inline("📅 Today", b"cmd:run:today"),
                                  Button.inline("📅 Yesterday", b"cmd:run:yesterday")],
                                 [Button.inline("🗂 History", b"cmd:run:history"),
                                  Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "history":
        await safe_edit(event, assistant.history_card(), buttons=[
            [Button.inline("📅 Today", b"cmd:run:today"),
             Button.inline("📅 Yesterday", b"cmd:run:yesterday")],
            [Button.inline("⬅️ Commands", b"cmd:home"),
             Button.inline("🏠 Menu", b"menu:home")]])
        return
    if name == "schedule":
        await safe_edit(event, assistant.schedule_card(dt.date.today()), buttons=[
            [Button.inline("📚 Class today", b"ask:class:0"),
             Button.inline("📚 Class tomorrow", b"ask:class:1")],
            [Button.inline("🗓 Tomorrow", b"ask:sched:1"),
             Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "dm":
        await safe_edit(event, assistant.dm_card(), buttons=assistant.dm_buttons())
        return
    if name == "contacts":
        await safe_edit(event, assistant.contacts_card(),
                        buttons=assistant.contacts_buttons())
        return
    if name == "drafts":
        await safe_edit(event, assistant.drafts_card(),
                        buttons=assistant.drafts_buttons())
        return
    if name == "waiting":
        await safe_edit(event, assistant.waiting_card(),
                        buttons=assistant.drafts_buttons())
        return
    if name in ("ai", "feed"):
        await safe_edit(event, assistant.status_card(),
                        buttons=assistant.kb_status())
        return
    if name == "style":
        await safe_edit(event, assistant.style_card(),
                        buttons=assistant.style_buttons())
        return
    if name == "memory":
        await safe_edit(event, assistant.memory_card(),
                        buttons=assistant.memory_buttons())
        return
    if name == "sources":
        await safe_edit(event, assistant.sources_card(), buttons=[
            [Button.inline("🔎 Discover", b"cmd:run:discover"),
             Button.inline("⚙️ Preferences", b"cmd:run:prefs")],
            [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "prefs":
        await safe_edit(event, assistant.prefs_card(), buttons=[
            [Button.inline("📚 Sources", b"cmd:run:sources"),
             Button.inline("📊 Digest", b"cmd:run:digest")],
            [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "digest":
        await safe_edit(event, assistant.digest_text(), buttons=[
            [Button.inline("🔄 Refresh", b"cmd:run:digest"),
             Button.inline("📡 Feed", b"cmd:run:feed")],
            [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "topics":
        await safe_edit(event, assistant.topics_card(), buttons=[
            [Button.inline("🔎 Discover", b"as:discover"),
             Button.inline("📚 Sources", b"cmd:run:sources")],
            [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "reset":
        await safe_edit(event, ui.card("🔄 **Reset conversation**", [
            "This clears our chat history. Memories, schedule, drafts and the "
            "feed are untouched."]),
            buttons=[[Button.inline("✅ Clear history", b"sty:resetok")],
                     [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "remember":
        await safe_edit(event, ui.card("🧠 **Remember**", [
            "Send `/remember <fact>` and I keep it in mind.",
            "Example: `/remember I prefer remote ML internships in Europe`",
        ], "It shapes answers, drafted replies and daily briefs."),
            buttons=[[Button.inline("🧠 Memory", b"cmd:run:memory")],
                     [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "forget":
        await safe_edit(event, ui.card("🗑 **Forget**", [
            "Send `/forget <text>` to remove one fact, or `/forget all`.",
            "`/memory` lists everything first.",
        ], "Only saved facts are touched — nothing else is deleted."),
            buttons=[[Button.inline("🧠 Memory", b"cmd:run:memory")],
                     [Button.inline("⬅️ Commands", b"cmd:home")]])
        return
    if name == "help":
        await safe_edit(event, ui.help_card(), buttons=ui.kb_help())
        return
    if name == "menu":
        await safe_edit(event, welcome_text(), buttons=ui.kb_main(BUSY))
        return
    if name == "status":
        text, buttons = status_payload(uid)
        await safe_edit(event, text, buttons=list(buttons) + back)
        return
    if name == "health":
        await safe_edit(event, assistant.health_card(),
                        buttons=assistant.health_buttons() + back)
        return
    if name == "backup":
        res = assistant.backup_db("command centre")
        await safe_edit(event, assistant.backup_card(res),
                        buttons=assistant.health_buttons() + back)
        return
    if name == "rebuild":
        res = assistant.rebuild_report(apply=False)
        await safe_edit(event, assistant.rebuild_card(res, False),
                        buttons=assistant.rebuild_buttons() + back)
        return
    if name == "eval":
        await safe_edit(event, assistant.eval_card(), buttons=back)
        return
    if name == "review":
        await safe_edit(event, assistant.review_card(), buttons=back)
        return
    if name == "intent":
        await safe_edit(event, assistant.intent_card(), buttons=back)
        return
    if name == "prompts":
        await safe_edit(event, assistant.prompt_versions_card(),
                        buttons=assistant.prompt_buttons())
        return
    if name == "jobs":
        text, buttons = jobs_payload(uid)
        await safe_edit(event, text, buttons=list(buttons) + back)
        return
    if name == "settings":
        text, buttons = settings_payload()
        await safe_edit(event, text, buttons=list(buttons) + back)
        return
    if name == "discover":
        await event.answer("Scanning now…")
        asyncio.create_task(assistant.discover_report(
            event.client, WORKER, uid, force=True))
        await safe_edit(event, ui.card("🔎 **Discovery started**", [
            "Reading free public sources now.",
            "Best finds land in the feed topics; a report comes here."],
            "Nothing is posted twice."), buttons=back)
        return
    if name == "checkin":
        await event.answer("Sending…")
        await assistant.post_checkin(WORKER, event.client)
        await safe_edit(event, ui.card("☀️ **Check-in**", [
            "Sent to your DM with the bot." if WORKER
            else "No linked account yet — link your account first."],
            "`/today` shows what is happening."), buttons=back)
        return
    if name == "mirror":
        await event.answer()
        await ask_start(_CbProxy(event))
        return
    if name == "cancel":
        await event.answer("Cancelled")
        cancel_countdown(uid)
        SESSIONS.pop(uid, None)
        assistant.EDITING.pop(uid, None)
        assistant.clear_ask(uid)
        if BUSY and RUNNING.get(uid) is not None:
            RUNNING[uid]["stop"] = True
            msg = "Stopping after the current post — delivered posts are kept."
        else:
            msg = "Nothing is running. Modes cleared."
        await safe_edit(event, ui.card("✖️ **Cancelled**", [msg],
                                       "Anything already delivered stays."),
                        buttons=back)
        return
    # fallback: route through the assistant command handler
    proxy = _CbProxy(event)
    if not await assistant.command(proxy, f"/{name}", []):
        await safe_edit(event, commands_home_text(),
                        buttons=commands_home_buttons())


LINK_RE = re.compile(r"^(https?://)?(www\.)?(t\.me|telegram\.me|telegram\.dog|tx\.me)/", re.I)


def extract_links(text: str) -> list[dict]:
    """All t.me message links in a message, in the order they appear."""
    out = []
    for tok in re.split(r"\s+", text or ""):
        if not LINK_RE.match(tok):
            continue
        parsed = parse_any_link(tok)
        if not parsed:
            continue
        if parsed.get("msg") or parsed.get("kind") == "invite":
            out.append(parsed)
    return out


TARGET_TOKEN_RE = re.compile(r"^(@[A-Za-z0-9_]{3,}|-100\d+|saved|me|myself|(https?://)?(t\.me|telegram\.me)/[A-Za-z0-9_]{3,}/?)$", re.I)


def extract_target(text: str) -> str | None:
    for tok in re.split(r"\s+", text or ""):
        if TARGET_TOKEN_RE.match(tok) and not extract_links(tok):
            return tok
    return None


def parse_any_link(text: str) -> dict | None:
    text = (text or "").strip()
    if not text:
        return None
    if re.fullmatch(r"-?\d+", text):
        return None
    if not re.match(r"^(https?://)?(www\.)?(t\.me|telegram\.me|telegram\.dog|tx\.me)/", text, re.I):
        text = "t.me/" + text.lstrip("@/")
    try:
        return parse_link(text)
    except Exception:
        return None


# ------------------------------------------------------------------ verify --

async def check_job(st: dict) -> dict:
    """Re-read source and destination and compare by content (read-only)."""
    client = WORKER
    if client is None:
        raise RuntimeError("link a user session to verify private chats")
    source = await resolve(client, st["start"], False)
    target = st.get("target")
    if target is None:
        ref = str(st.get("target_ref") or "")
        if ref.lower() in {"me", "saved", "myself"}:
            target = await client.get_entity("me")
        else:
            target = await client.get_entity(
                int(ref) if ref.lstrip("-").isdigit() else ref)
    ids = list(range(st["start"]["msg"], st["end"] + 1))
    got = await fetch_ids(client, source, ids)
    src = [got[i] for i in sorted(got) if vfy.deliverable(got[i])]
    if not src:
        raise RuntimeError("the source range has nothing deliverable")
    since = src[0].date - dt.timedelta(seconds=120)
    dst = []
    async for m in client.iter_messages(target):
        if m.date is not None and m.date < since:
            break
        if vfy.deliverable(m):
            dst.append(m)
    dst.reverse()
    return {"res": vfy.align(src, dst), "src": src, "dst": dst,
            "target": target}


async def deliver_verify(client, chat_id: int, st: dict) -> None:
    """Run check_job in the background and report in the requester's DM."""
    row = {"chat": chat_id}
    try:
        note = await client.send_message(chat_id, "🔎 **Checking…** reading the "
                                                  "source and the destination.")
    except Exception as e:
        print(f"[verify] cannot report: {type(e).__name__}: {e}", flush=True)
        return
    try:
        data = await check_job(st)
    except Exception as e:
        await note.edit(ui.error_card("Verify failed",
                                      f"{type(e).__name__}: {e}",
                                      "This check needs the linked user session."))
        return
    res = data["res"]
    VERIFY_CACHE[chat_id] = {"st": st, **data}
    rows = [
        ui.field("📥", "Source", f"`{st.get('start_chat', '?')}`"),
        ui.field("🎯", "Range", f"`{st['start']['msg']} → {st['end']}`"),
        ui.field("📤", "Target", f"**{st.get('target_ref', '?')}**"),
        ui.field("🔎", "Matched", f"{ui.num(len(res['matched']))} / "
                                  f"{ui.num(res['src_count'])}"),
        ui.field("❌", "Missing", ui.num(len(res["missing"]))),
        ui.field("🧹", "Duplicates", ui.num(len(res["surplus"]))),
    ]
    for i in res["missing"][:5]:
        rows.append(f"   ❌ {vfy.describe(data['src'][i])}")
    for j in res["surplus"][:5]:
        rows.append(f"   🧹 {vfy.describe(data['dst'][j])}")
    buttons = []
    if res["order_ok"] and res["surplus"]:
        buttons.append([Button.inline(
            f"🧹 Delete {ui.num(len(res['surplus']))} duplicates",
            b"job:dedupe")])
    buttons.append([Button.inline("🏠 Menu", b"menu:home")])
    head = ("✅ **Everything is there**" if res["order_ok"]
            else "❌ **Incomplete range**")
    await note.edit(ui.card(head, rows,
                            "Content is matched by file id/text, not by the "
                            "message id."), buttons=buttons)


# ------------------------------------------------------------------ the flow --

async def ask_start(event):
    SESSIONS[event.sender_id] = {"step": "start"}
    await event.respond(welcome_text(), buttons=ui.kb_main(BUSY))


async def handle_start_link(event, text):
    parsed = parse_any_link(text)
    if not parsed or not parsed.get("msg"):
        await event.respond("That is not a message link. Send something like "
                            "`https://t.me/channel/100`.")
        return
    try:
        client = engine(event)
        entity = await resolve(client, parsed, join=(parsed.get("kind") == "invite"))
        msg = await client.get_messages(entity, ids=parsed["msg"])
    except SystemExit as e:
        await event.respond(f"⚠️ {e}")
        return
    except Exception as e:
        await event.respond(f"⚠️ Cannot read that message: {type(e).__name__}: {e}")
        return
    if not msg:
        await event.respond("That message id does not exist (or was deleted). Send another link.")
        return
    SESSIONS[event.sender_id] = {
        "step": "end", "start": parsed, "start_chat": chat_key(parsed),
        "preview": f"{msg.id} · {kind_of(msg)} · {human(media_size(msg))}",
    }
    await event.respond(
        f"✅ First: `{chat_key(parsed)}/{parsed['msg']}` ({SESSIONS[event.sender_id]['preview']})\n\n"
        f"Now send the **last message link** (same channel), or `same` for only this one.")


def ref_of(entity, msg_id: int) -> dict:
    """A stable {kind, chat, msg} reference for a resolved entity."""
    if type(entity).__name__ == "User":
        return {"kind": "private", "chat": entity.id, "msg": msg_id}
    ref = {"kind": "private", "chat": int(f"-100{entity.id}"), "msg": msg_id}
    uname = getattr(entity, "username", None)
    if uname:
        # a bot cannot look a channel up by its numeric id (that needs
        # getDialogs); a public @username it can resolve
        ref["username"] = uname
    return ref


async def join_invite(event, parsed):
    try:
        entity = await resolve(engine(event), parsed, True)
    except SystemExit as e:
        await event.respond(f"⚠️ {e}")
        return None
    except Exception as e:
        await event.respond(f"⚠️ Cannot join that invite: {type(e).__name__}: {e}\n"
                            "Ask a channel admin to add @SyncMirrorBot instead.")
        return None
    return entity


def peer_matches_chat(entity, chat_id) -> bool:
    """True when `entity` is the chat with that Telethon chat_id."""
    if entity is None or not chat_id:
        return False
    try:
        return utils.get_peer_id(entity) == chat_id
    except Exception:
        return False


def set_notify(event, st: dict, dest) -> None:
    """Keep the chatter out of the destination.

    When the job posts into the chat the request came from, progress and
    previews go to the requester's DM with the bot instead of becoming
    posts in that channel.
    """
    st["origin"] = event.chat_id
    if peer_matches_chat(dest, event.chat_id) and event.sender_id:
        st["notify_chat"] = event.sender_id
    else:
        st.pop("notify_chat", None)


async def say(event, text, buttons=None, st=None):
    """Reply, in the requester's DM when the destination is this chat."""
    st = st if st is not None else (SESSIONS.get(event.sender_id) or {})
    chat = st.get("notify_chat")
    if chat and chat != event.chat_id:
        try:
            return await event.client.send_message(chat, text, buttons=buttons)
        except Exception as e:
            print(f"[say] DM {chat} failed: {type(e).__name__}: {e}", flush=True)
    return await event.respond(text, buttons=buttons)


def cancel_countdown(uid: int, keep=None) -> None:
    """Cancel the pending auto-start, but never the task calling this."""
    t = COUNTDOWNS.pop(uid, None)
    if t and not t.done() and t is not keep and t is not asyncio.current_task():
        t.cancel()


def spawn(coro) -> None:
    task = asyncio.create_task(coro)
    LIVE.add(task)
    task.add_done_callback(LIVE.discard)


def schedule_autostart(client, uid: int, st: dict) -> None:
    """Start the job even if the Start button press never reaches us.

    Callback queries are delivered once, over MTProto, and are lost forever if
    the connection drops at that moment (this network does that often). The
    pasted messages still arrive through the Bot API inbox, so the job must be
    able to start without anybody pressing a button.
    """
    cancel_countdown(uid)
    if AUTO_START <= 0:
        return

    async def later():
        try:
            await asyncio.sleep(AUTO_START)
        except asyncio.CancelledError:
            return
        if SESSIONS.get(uid) is not st or st.get("step") != "confirm":
            return
        if BUSY:
            return
        print(f"[auto] starting {st.get('start_chat')}/"
              f"{st.get('start', {}).get('msg')}..{st.get('end')}", flush=True)
        COUNTDOWNS.pop(uid, None)      # do not cancel ourselves below
        await start_pending(client, uid, st)

    task = asyncio.create_task(later())
    COUNTDOWNS[uid] = task
    LIVE.add(task)
    task.add_done_callback(LIVE.discard)


async def net(coro, what: str, secs: int | None = None):
    """A Telegram call that cannot hang forever.

    With request_retries=15 a single call on a flapping connection can block
    for many minutes; a stuck job would keep BUSY set and the bot unusable.
    """
    secs = secs or CALL_TIMEOUT
    try:
        return await asyncio.wait_for(coro, secs)
    except asyncio.TimeoutError:
        raise RuntimeError(f"{what}: no answer from Telegram in {secs}s "
                           "(network)") from None


async def wait_with_stall(task, stamp: dict, secs: int):
    """Await a job, but give up if it stops reporting progress."""
    while True:
        try:
            return await asyncio.wait_for(asyncio.shield(task), 30)
        except asyncio.TimeoutError:
            if time.time() - stamp.get("t", time.time()) > secs:
                task.cancel()
                try:
                    await task
                except BaseException:
                    pass
                raise RuntimeError(f"no progress for {secs}s — stopped "
                                   "(network)") from None


async def start_pending(client, uid: int, st: dict, edit_msg=None) -> None:
    """Run the job stored in `st`; report where the destination is not."""
    global BUSY
    if BUSY:
        return
    BUSY = True
    try:
        cancel_countdown(uid, keep=asyncio.current_task())
        st["uid"] = uid                 # the bot can always post to this DM
        if SESSIONS.get(uid) is st:
            SESSIONS.pop(uid, None)

        holder = {"m": edit_msg or st.get("preview_msg")}
        stamp = {"t": time.time()}

        edits = {"t": 0.0}

        async def status(text, buttons=None, force=True):
            stamp["t"] = time.time()
            m = holder["m"]
            if m is None:
                return
            now = time.time()
            if not force and now - edits["t"] < 1.5:
                return
            edits["t"] = now
            try:
                await m.edit(text, buttons=buttons)
            except Exception:
                pass

        if holder["m"] is not None:
            try:
                await holder["m"].edit("⏳ Starting…")
            except Exception:
                holder["m"] = None
        if holder["m"] is None:
            chat = st.get("notify_chat") or st.get("origin")
            try:
                holder["m"] = await client.send_message(chat, "⏳ Starting…")
            except Exception as e:
                print(f"[start] no status chat: {type(e).__name__}: {e}",
                      flush=True)

        RUNNING[uid] = st
        job = asyncio.create_task(run_job(client, st, status))
        LIVE.add(job)
        job.add_done_callback(LIVE.discard)
        ok, links, posted, secs, failures = await wait_with_stall(
            job, stamp, STALL_SECS)

        url = chat_url(st.get("target"), st.get("topic"))
        info = {
            "secs": secs,
            "posted": len(posted),
            "units": st.get("units_done", 0),
            "rate": st.get("rate"),
            "check": st.get("verify_summary"),
            "missing": st.get("missing_n", 0),
            "target": target_label(st)[0],
            "failures": failures,
            "stopped": bool(st.get("stopped")),
        }
        LAST_JOB[uid] = st
        st["preview_msg"] = holder["m"]
        if ok:
            await status(ui.done_card(True, info), ui.kb_done(True, url))
        elif st.get("stopped"):
            info["note"] = ("Continue picks up after the last delivered post — "
                            "nothing is repeated.")
            await status(ui.done_card(False, info),
                         ui.kb_done(False, url, can_continue=True))
        else:
            info["note"] = ("Successful posts were kept (nothing rolled back). "
                            "Send the same range again to fill the gaps.")
            await status(ui.done_card(False, info),
                         ui.kb_done(False, url, can_continue=True))
    except Exception as e:
        print(f"[job] {type(e).__name__}: {e}", flush=True)
        try:
            await status(ui.error_card("Job failed", f"{type(e).__name__}: {e}",
                                       "Send the same range again — it resumes "
                                       "from the last delivered post."),
                         ui.kb_done(False, "", can_continue=True))
        except Exception:
            pass
    finally:
        BUSY = False
        RUNNING.pop(uid, None)


async def quick_start(event, links, target_text=None):
    """Pasted link(s) -> range -> default destination (or the one given).

    A pasted link that points at a *different* chat is the destination, e.g.
        .../machine_learning_courses/1677 .../1684 https://t.me/syncourse/1
    (the number on a destination link is the forum topic, if any).
    """
    cancel_countdown(event.sender_id)
    src_key = chat_key(links[0])
    same = [l for l in links if chat_key(l) == src_key]
    others = [l for l in links if chat_key(l) != src_key]
    first = same[0] if same else links[0]
    last = same[-1] if same else first
    dest_link, dest_topic = None, None
    if others:
        dest_link = dict(others[-1])
        dest_topic = dest_link.pop("msg", None)
    if last["msg"] < first["msg"]:
        await event.respond("The second link is before the first one.")
        return

    try:
        client = engine(event)
        entity = await resolve(client, first, join=(first.get("kind") == "invite"))
        m = await client.get_messages(entity, ids=first["msg"])
        info = f" ({kind_of(m)} · {human(media_size(m))})" if m else ""
    except SystemExit as e:
        await event.respond(f"⚠️ {e}")
        return
    except Exception as e:
        await event.respond(f"⚠️ Cannot read that message: {type(e).__name__}: {e}")
        return

    if chat_key(last) != chat_key(first):
        try:
            other = await resolve(client, last, join=(last.get("kind") == "invite"))
        except SystemExit as e:
            await event.respond(f"⚠️ {e}")
            return
        except Exception as e:
            await event.respond(f"⚠️ Cannot read the second link: {type(e).__name__}: {e}")
            return
        if getattr(other, "id", None) != getattr(entity, "id", None):
            await event.respond("Both links must be in the same channel.")
            return

    first_ref = ref_of(entity, first["msg"])
    name = getattr(entity, "username", None) or str(getattr(entity, "id", "?"))
    st = {"step": "target", "start": first_ref, "start_chat": name, "end": last["msg"]}
    SESSIONS[event.sender_id] = st
    st["range_info"] = f"`{name}/{first['msg']}..{last['msg']}`{info}"

    if target_text:
        await handle_target_text(event, target_text)
        return

    if dest_link is not None:
        try:
            dest = await resolve(client, dest_link, join=False)
        except SystemExit as e:
            await event.respond(f"⚠️ {e}")
            return
        except Exception as e:
            await event.respond(f"⚠️ Cannot use that destination: "
                                f"{type(e).__name__}: {e}")
            return
        if getattr(dest, "bot", False):
            await event.respond("That link is a bot, not a channel. Send the "
                                "**channel** link (or `@name`) instead.")
            return
        st["target"] = dest
        st["target_ref"] = getattr(dest, "username", None) or str(getattr(dest, "id", "chat"))
        st["dTopic"] = dest_topic
        set_notify(event, st, dest)
        forum = getattr(dest, "forum", False)
        if forum and dest_topic:
            st["topic"] = dest_topic
            st["step"] = "confirm"
            await show_confirm(event)
        else:
            st["step"] = "topic"
            await ask_topic(event, forum, suggest=dest_topic)
        return

    try:
        target, dtopic = await resolve_default(event.client, event)
    except Exception:
        await event.respond(f"📥 Range {st['range_info']}")
        await ask_target(event)
        return
    st["target"] = target
    st["target_ref"] = getattr(target, "username", None) or str(getattr(target, "id", "chat"))
    st["dTopic"] = dtopic
    set_notify(event, st, target)
    if getattr(target, "forum", False) and dtopic is not None:
        st["topic"] = dtopic
        st["step"] = "confirm"
        await show_confirm(event, prefix=f"📥 Range {st['range_info']}")
    else:
        st["step"] = "topic"
        await ask_topic(event, getattr(target, "forum", False), suggest=dtopic,
                        prefix=f"📥 Range {st['range_info']}")


async def handle_end_link(event, text):
    st = SESSIONS.get(event.sender_id) or {}
    if text.strip().lower() in {"same", "only", "one", "-"}:
        end = st["start"]["msg"]
    else:
        parsed = parse_any_link(text)
        if parsed and parsed.get("msg") and \
                chat_key(parsed) != chat_key(st.get("start") or {}):
            # user pasted the destination link while we asked for the end
            ref = dict(parsed)
            topic = ref.pop("msg", None)
            try:
                client = engine(event)
                dest = await resolve(client, ref, join=False)
            except (SystemExit, Exception) as e:
                await event.respond(f"⚠️ Cannot use that destination: "
                                    f"{type(e).__name__}: {e}")
                return
            st["target"] = dest
            st["target_ref"] = (getattr(dest, "username", None)
                                or str(getattr(dest, "id", "chat")))
            st["end"] = st["start"]["msg"]
            set_notify(event, st, dest)
            st["step"] = "topic"
            forum = getattr(dest, "forum", False)
            if forum and topic:
                st["topic"] = topic
                st["step"] = "confirm"
                await show_confirm(event)
            else:
                await ask_topic(event, forum, suggest=topic)
            return
        if not parsed or not parsed.get("msg"):
            digits = text.strip()
            if digits.isdigit():
                parsed = {"kind": st["start"]["kind"], "chat": st["start"]["chat"],
                          "msg": int(digits)}
            else:
                await event.respond("Send the last message link, or `same`.")
                return
        if chat_key(parsed) != st["start_chat"]:
            await event.respond("The last link must be in the same channel as the first.")
            return
        end = parsed["msg"]
    if end < st["start"]["msg"]:
        await event.respond("The last id is before the first one.")
        return
    st.update(step="target", end=end)
    await ask_target(event)


async def ask_target(event):
    default = (CFG["target"] or "").strip()
    buttons = []
    if default.lower() in SELF_VALUES:
        buttons.append([Button.inline("Use this chat", b"tgt:default")])
    elif default:
        label = default + (f" · topic {CFG['topic']}" if CFG["topic"] else "")
        buttons.append([Button.inline(f"Use {label}", b"tgt:default")])
    buttons.append([Button.inline("Another destination…", b"tgt:other")])
    await event.respond("Where should I post?\n\n"
                        "Tap a button, send `skip` for the default, or send "
                        "`@name` / a t.me link / a `-100…` id.",
                        buttons=buttons)


async def handle_target_text(event, text):
    st = SESSIONS[event.sender_id]
    if text.strip().lower() in {"saved", "me", "myself"}:
        try:
            target = await engine(event).get_entity("me")
        except (SystemExit, Exception) as e:
            await event.respond(f"⚠️ Cannot open your Saved Messages: "
                                f"{type(e).__name__}: {e}")
            return
        st["target"] = target
        st["target_ref"] = "me"
        st["engine"] = "user"          # a bot cannot post into your Saved Messages
        set_notify(event, st, target)
        st["step"] = "topic"
        await ask_topic(event, False)
        return
    if text.strip().lower() in {"skip", "default", "-", "none", "same", "here"}:
        try:
            target, dtopic = await resolve_default(client, event)
        except Exception as e:
            await event.respond(f"⚠️ Default destination failed: {type(e).__name__}: {e}")
            return
        st["target"] = target
        st["target_ref"] = getattr(target, "username", None) or str(getattr(target, "id", "chat"))
        st["dTopic"] = dtopic
        set_notify(event, st, target)
        st["step"] = "topic"
        await ask_topic(event, getattr(target, "forum", False), suggest=dtopic)
        return

    parsed = parse_any_link(text)
    # Pasting the range again while we are asking "where should I post?"
    # must not silently use the source chat as the destination: that is the
    # channel the account usually cannot post to (ChatAdminRequired).
    src = st.get("start") or {}
    src_keys = {str(src.get("chat", "")).lower(),
                str(st.get("start_chat", "")).lower()}
    src_keys.discard("")
    if parsed:
        if chat_key(parsed) in src_keys:
            await event.respond(
                "That is the source chat — I need the destination.\n\n"
                "Send the destination `@name` / t.me link / `-100…` id, "
                "or `skip` for the default.")
            return
    elif re.fullmatch(r"-?\d+", text.strip()) and text.strip().lower() in src_keys:
        await event.respond(
            "That is the source chat — I need the destination.\n\n"
            "Send the destination `@name` / t.me link / `-100…` id, "
            "or `skip` for the default.")
        return
    try:
        client = engine(event)
        if parsed:
            target = await resolve(client, parsed, False)
            ref = chat_key(parsed)
        else:
            ref = text.strip()
            target = await client.get_entity(int(ref) if re.fullmatch(r"-?\d+", ref) else ref)
    except SystemExit as e:
        await event.respond(f"⚠️ {e}")
        return
    except Exception as e:
        await event.respond(f"⚠️ Cannot use that destination: {type(e).__name__}: {e}\n"
                            "The bot must be a member there (admin with 'Post messages').")
        return
    if getattr(target, "bot", False):
        await event.respond("That is a bot — Telegram does not let bots message bots.\n"
                            "Send `skip` to post here in this chat instead.")
        return
    st = SESSIONS[event.sender_id]
    st["target"] = target
    st["target_ref"] = getattr(target, "username", None) or ref
    set_notify(event, st, target)
    st["step"] = "topic"
    await ask_topic(event, getattr(target, "forum", False))


async def ask_topic(event, forum: bool, suggest=None, prefix: str = ""):
    if not forum:
        st = SESSIONS[event.sender_id]
        st["topic"] = None
        st["step"] = "confirm"
        await show_confirm(event)
        return
    await say(event, (prefix + "\n\n" if prefix else "") + ui.topic_card(suggest),
              buttons=ui.kb_topic(suggest))


async def handle_topic_text(event, text):
    st = SESSIONS[event.sender_id]
    t = text.strip()
    if t.lower() in {"none", "general", "0"}:
        st["topic"] = None
    elif t.isdigit():
        st["topic"] = int(t)
    else:
        await say(event, "Send a number (the topic id), or `none`.", st=st)
        return
    st["step"] = "confirm"
    await show_confirm(event)


async def show_confirm(event, prefix: str = ""):
    st = SESSIONS[event.sender_id]
    span = st["end"] - st["start"]["msg"] + 1
    try:
        src_ent = await resolve(engine(event), st["start"], False)
        st["protected"] = bool(getattr(src_ent, "noforwards", False))
    except (SystemExit, Exception):
        pass
    if span > BIG_UNITS:
        # counting a 1000-message range just to show a preview is slow and can
        # stall on this link; show the span and let the job read it after Start
        st["units"] = span
        st["total"] = 0
        long_caps = 0
    else:
        try:
            client = engine(event)
            source = await resolve(client, st["start"], False)
            ids = list(range(st["start"]["msg"], st["end"] + 1))
            budget = max(CALL_TIMEOUT, 20 * (len(ids) // 100 + 1))
            msgs = await net(fetch_ids(client, source, ids), "read the range",
                             secs=budget)
            missing = [i for i in ids if i not in msgs]
            if missing:
                await say(event, f"ℹ️ Skipping ids that don't exist in the source: {missing}",
                          st=st)
            if not msgs:
                await say(event, "⚠️ None of those ids exist in the source.", st=st)
                return
            msgs = await expand_albums(client, source, msgs)
            units = real_units(build_units(msgs))
            st["units"] = len(units)
            st["total"] = sum((media_size(m) or 0) for u in units for m in u)
            long_caps = sum(1 for u in units for m in u
                            if len(m.raw_text or "") > CAPTION_LIMIT_BOT)
        except SystemExit as e:
            await say(event, ui.error_card("Cannot open the source", str(e)), st=st)
            return
        except Exception as e:
            await say(event, ui.error_card("Cannot read the range",
                                           f"{type(e).__name__}: {e}",
                                           "Check that the bot/linked account can "
                                           "see that chat."), st=st)
            return

    tgt, person, saved = target_label(st)
    protected = bool(st.get("protected"))
    # A protected source is relayed server-side, so a large payload costs no
    # download. Only an unprotected range that would be downloaded needs the
    # explicit "Start now" tap.
    big = (span > BIG_UNITS
           or (not protected and (st.get("units", 0) > BIG_UNITS
                                  or st.get("total", 0) > BIG_BYTES)))
    resume_from = resume_point(st)
    if big:
        note = ("⏱ Large range — tap **Start now**: it will not start on its own."
                if resume_from else
                "⏱ Large range — tap **Start now** to begin.")
    elif AUTO_START > 0:
        note = f"⏱ Starting in {AUTO_START}s · tap **Cancel** to stop"
    else:
        note = ""
    sent = await say(
        event,
        (prefix + "\n\n" if prefix else "") + ui.review_card({
            "source": st["start_chat"],
            "start": st["start"]["msg"],
            "end": st["end"],
            "target": tgt,
            "topic": st.get("topic"),
            "units": st.get("units"),
            "total": st.get("total"),
            "span": span,
            "protected": st.get("protected"),
            "resume_from": resume_from,
            "person": person,
            "saved": saved,
            "long_caps": long_caps,
            "note": note,
        }),
        buttons=ui.kb_review(bool(getattr(st["target"], "forum", False))),
        st=st)
    st["preview_msg"] = sent
    st["step"] = "confirm"
    if not big:
        schedule_autostart(event.client, event.sender_id, st)


# --------------------------------------------------------------------- job ---

def progress_reporter(show, head):
    """Turn engine progress into a throttled card update (≤ 1 edit / 2 s)."""
    state = {"t": 0.0}

    def cb(phase: str, label: str, cur, total):
        now = time.time()
        if total and cur < total and now - state["t"] < 2:
            return
        state["t"] = now
        pct = (cur * 100 / total) if total else 0.0
        try:
            asyncio.get_running_loop().create_task(
                show(f"{head} · {phase} {pct:.0f}%"))
        except RuntimeError:
            pass

    return cb


def same_msg(a, b) -> bool:
    """Loose content match, used to align a forwarded batch with its source."""
    ta, tb = (getattr(a, "raw_text", "") or ""), (getattr(b, "raw_text", "") or "")
    if ta and tb and (ta == tb or ta.startswith(tb) or tb.startswith(ta)):
        return True
    fa = getattr(getattr(a, "file", None), "size", None)
    fb = getattr(getattr(b, "file", None), "size", None)
    return bool(fa and fb and fa == fb)


def real_units(units):
    """Drop service messages (pins/joins) and empty posts: nothing to copy."""
    return [u for u in units
            if any(getattr(m, "media", None) is not None or (m.raw_text or "")
                   for m in u)]


def make_args(topic, is_bot=None):
    if is_bot is None:
        is_bot = (WORKER is None)
    return SimpleNamespace(
        topic=topic, is_bot=is_bot,
        long_caption="split",
        caption_limit=(CAPTION_LIMIT_BOT if is_bot
                       else (4096 if (WORKER is not None and PREMIUM)
                             else CAPTION_LIMIT_BOT)),
        photos_as_files=False, upload_workers=8, workers=8,
        mode="auto", force=False, on_progress=None,
    )


async def run_job(client, st, status):
    """Mirror one unit at a time, in order; skip failures, never roll back."""
    global SELF_MIRROR_UNTIL
    job_start = time.time()
    def _t(msg):
        print(f"[job] {time.time():.1f} {msg}", flush=True)
    botc = client                      # the daemon client is the bot account
    if TARGET_ENGINE == "user" and WORKER is None:
        raise RuntimeError(
            "Your user session went offline, so the copy cannot start. "
            "Reconnect the account and send the link again.")
    client = WORKER or client
    args = make_args(st["topic"])
    _t("opening source")
    source = await net(resolve(client, st["start"], False), "open the source")
    _t("source open")
    if getattr(source, "noforwards", False):
        # the user account can never re-use media from this chat; go straight
        # to the server-side relay (and its batched fast path)
        st["protected"] = True
    target = st["target"]
    # Is the destination this bot's own DM? Then everything the mirror posts
    # arrives back as an incoming message to the bot. Remember the ids so the
    # handler ignores them instead of answering its own mirrored text.
    self_target = bool(
        BOT_USERNAME and str(st.get("target_ref") or "").lstrip("@").lower()
        == BOT_USERNAME.lower())
    if not self_target:
        try:
            self_target = (
                int(getattr(target, "id", 0) or 0)
                == int(getattr(assistant, "BOT_RELAY_ID", 0) or 0) != 0)
        except Exception:
            self_target = False

    def remember_posted(ids):
        if not self_target:
            return
        now = time.time()
        for i in ids:
            MIRROR_POSTED[int(i)] = now
        for k, ts in list(MIRROR_POSTED.items()):
            if now - ts > MIRROR_POSTED_TTL:
                MIRROR_POSTED.pop(k, None)
    try:
        if (getattr(source, "id", None) is not None
                and getattr(target, "id", None) is not None
                and utils.get_peer_id(source) == utils.get_peer_id(target)):
            raise RuntimeError("destination is the source chat")
    except RuntimeError:
        raise
    except Exception:
        pass

    # Protected chats refuse copies made by a *user* account, but Telegram
    # lets the bot re-use the media reference (server-side copy, instant).
    # So the bot is the preferred copy engine whenever it can see both ends.
    bot_args = make_args(st["topic"], is_bot=True)
    bot_source = bot_target = None
    # The bot needs its *own* access hash. Rebuilding the source from the
    # shared cache would hand it the user account's hash and every
    # GetMessages/SendMedia call would fail with ChannelInvalidError.
    try:
        src_peer_id = utils.get_peer_id(source)
    except Exception:
        src_peer_id = None
    last_err = None
    for ref in (src_peer_id, getattr(source, "id", None)):
        if ref is None:
            continue
        try:
            bot_source = await asyncio.wait_for(botc.get_entity(ref), 20)
            break
        except Exception as e:
            last_err = e
    if bot_source is None and BOT_USERNAME and assistant.flood_ready():
        uname = (getattr(source, "username", None)
                 or (st.get("start") or {}).get("username"))
        if uname:
            try:
                bot_source = await asyncio.wait_for(
                    botc.get_entity("@" + str(uname).lstrip("@")), 20)
            except Exception as e:
                last_err = e
    if bot_source is None:
        print(f"[bot-copy] source unavailable: "
              f"{type(last_err).__name__ if last_err else 'not found'}: "
              f"{last_err}", flush=True)
    # the bot's view of the destination (may legitimately fail: a person who
    # never started it, or a private chat it is not in) - the relay below does
    # not need it
    try:
        ref = str(st.get("target_ref") or "")
        if BOT_USERNAME and ref.lstrip("@").lower() == BOT_USERNAME.lower():
            # destination is "this chat": for the bot that is the user's DM,
            # not the bot itself (bots cannot message bots)
            peer = st.get("origin")
        elif ref.lower() in {"me", "saved", "myself"}:
            raise ValueError("saved messages are personal to the user account")
        else:
            peer = int(ref) if ref.lstrip("-").isdigit() else ref
        try:
            bot_target = await asyncio.wait_for(botc.get_entity(peer), 20)
        except Exception:
            # A bot cannot call contacts.getDialogs / resolve usernames, so it
            # cannot look a person up by @name. The user session can, and the
            # bot normally has that person cached from their messages to it.
            ent = await asyncio.wait_for(client.get_entity(peer), 20)
            bot_target = await asyncio.wait_for(botc.get_entity(ent.id), 20)
    except Exception as e:
        print(f"[bot-copy] target unavailable: {type(e).__name__}: {e}",
              flush=True)
        bot_target = None
    _t(f"bot source={bot_source is not None} target={bot_target is not None}")
    ids = list(range(st["start"]["msg"], st["end"] + 1))
    total_est = len(ids)
    _t(f"fetching {ids[0]}..{ids[-1]} ({total_est} ids)")
    budget = max(CALL_TIMEOUT, 90)
    window = int(os.environ.get("FETCH_WINDOW", "120"))
    posted_set: set[int] = set()
    rkey = resume_key(st)
    resume_from = resume_point(st)
    if resume_from:
        _t(f"resuming after {resume_from}")

    async def iter_units():
        """Read the range in windows and yield units in order.

        A 1000-message range is read 120 ids at a time, so the first post goes
        out in seconds instead of after a multi-minute fetch, and one bad
        window does not throw away what was already delivered.
        """
        for w_start in range(ids[0], ids[-1] + 1, window):
            w_end = min(w_start + window - 1, ids[-1])
            if w_end <= resume_from:
                continue
            wids = list(range(w_start, w_end + 1))
            _t(f"reading {w_start}..{w_end}")
            wmsgs = await net(fetch_ids(client, source, wids),
                              f"read {w_start}..{w_end}", secs=budget)
            wmsgs = await net(expand_albums(client, source, wmsgs),
                              "read the album", secs=budget)
            wmsgs = {k: v for k, v in wmsgs.items()
                     if k not in posted_set and k > resume_from
                     and not getattr(v, "action", None)
                     and (v.media is not None or (v.raw_text or ""))}
            for u in real_units(build_units(wmsgs)):
                yield u

    posted: list[int] = []
    groups: list[list[int]] = []
    senders: list[tuple] = []      # (client, target) that sent each group
    ok = True
    t0 = time.time()
    cached: dict[int, object] = {}
    stats = {"done": 0, "head": "", "last": ""}

    def refresh_live() -> str:
        elapsed = max(0.001, time.time() - t0)
        done = stats["done"]
        pct = (100.0 * done / total_est) if total_est else 0.0
        rate = (len(posted) / elapsed * 60) if posted else 0.0
        eta = ((total_est - done) / rate * 60) if rate else None
        st["live"] = {"head": stats["head"], "posted": len(posted),
                      "done": done, "total": total_est, "pct": pct,
                      "elapsed": elapsed}
        return ui.progress_card({
            "pct": pct, "posted": len(posted), "done": done,
            "total": total_est, "elapsed": elapsed, "rate": rate,
            "eta": eta, "head": stats["head"], "last": stats["last"],
            "paused": bool(st.get("paused")),
        })

    async def show_progress(head: str = "") -> None:
        if head:
            stats["head"] = head
        await status(refresh_live(),
                     ui.kb_progress(bool(st.get("paused")),
                                    chat_url(target, st.get("topic"))),
                     force=False)

    async def gate() -> bool:
        """Pause / stop checkpoints between posts (inline buttons)."""
        while st.get("paused") and not st.get("stop"):
            await asyncio.sleep(0.5)
        return not st.get("stop")

    async def unit_for_bot(unit):
        """Same album, but with the bot's own file references."""
        missing = [m.id for m in unit if m.id not in cached]
        if missing:
            got_map = await fetch_ids(botc, bot_source, missing)
            if not got_map:
                print(f"[bot-fetch] {missing} -> nothing", flush=True)
            cached.update(got_map)
        got = [cached.get(m.id) for m in unit]
        return got if all(got) else None

    relay_state = {"bot": None, "user": None, "args": None}

    async def relay_peers() -> bool:
        """Resolve the private relay channel on both accounts.

        A bot DM cannot be used: private-chat ids are numbered per sender and
        the user session cannot look the bot up by username during a flood
        wait. The relay channel keeps ids consistent and is cached for both
        sessions.
        """
        if (relay_state["bot"] is not None
                and relay_state["user"] is not None):
            return True
        ref = str(assistant.meta_get("relay_chat_id") or "").strip()
        if not ref:
            ref = "-1005687239773"
        try:
            relay_id = int(ref)
        except Exception:
            print("[relay] no relay channel configured", flush=True)
            return False
        if relay_id > 0:
            # meta stores Channel.id (5687239773); the entity key is -100…
            relay_id = int(f"-100{relay_id}")
        ruser = assistant.cached_entity(str(relay_id), client)
        if ruser is None:
            try:
                ruser = await asyncio.wait_for(client.get_entity(relay_id), 20)
            except Exception as e:
                print(f"[relay] user relay peer -> {type(e).__name__}: {e}",
                      flush=True)
                return False
        rbot = None
        try:
            rbot = await asyncio.wait_for(botc.get_entity(relay_id), 20)
        except Exception as e:
            print(f"[relay] bot relay peer -> {type(e).__name__}: {e}",
                  flush=True)
        if rbot is None:
            rbot = assistant.cached_entity(str(relay_id), botc)
        if rbot is None:
            print("[relay] bot cannot open the relay channel", flush=True)
            return False
        relay_state["bot"], relay_state["user"] = rbot, ruser
        relay_state["args"] = make_args(None, is_bot=True)
        return True

    async def relay_unit(unit, first, last):
        """Two server-side hops through the private relay channel.

        bot: source -> relay (re-uses protected media), then
        user: relay -> destination (the account that may post there).
        """
        if bot_source is None or not st.get("uid"):
            return None
        if not await relay_peers():
            return None
        rpeer_bot, rpeer_user = relay_state["bot"], relay_state["user"]
        try:
            same_dest = (utils.get_peer_id(rpeer_user)
                         == utils.get_peer_id(target))
        except Exception:
            same_dest = False
        if same_dest:
            return None
        runit = await unit_for_bot(unit)
        if not runit:
            return None
        rmsg = await copy_unit(botc, rpeer_bot, runit, relay_state["args"])
        rmsg = rmsg if isinstance(rmsg, list) else [rmsg]
        rids = [m.id for m in rmsg if m is not None]
        if not rids:
            return None
        print(f"[relay] {first.id}..{last.id} -> relay ({len(rids)})",
              flush=True)
        try:
            hop = await asyncio.wait_for(
                client.get_messages(rpeer_user, ids=rids), 30)
            hop = [m for m in hop if m is not None]
            if not hop:
                print(f"[relay] {first.id}..{last.id} -> relay read empty",
                      flush=True)
                return None
            out = await copy_unit(client, target, hop, args)
        finally:
            try:
                await client.delete_messages(rpeer_user, rids, revoke=True)
            except Exception:
                pass
        print(f"[relay] {first.id}..{last.id} -> target ok", flush=True)
        return out

    failures: list[str] = []

    async def run_one(unit, n):
        all_units.append(unit)
        first, last = unit[0], unit[-1]
        head = (f"{n}/~{total_est} · {first.id}..{last.id} · "
                f"{kind_of(first)} {human(media_size(first))}")
        stats["done"] = n - 1
        try:
            await show_progress(head)
            rep = progress_reporter(show_progress, head)
            args.on_progress = rep
            bot_args.on_progress = rep

            out, sender, starget = None, None, None

            # 1) the bot posts straight into the destination: one hop, and the
            #    only account Telegram lets re-use media of a protected chat.
            #    Skipped when TARGET_ENGINE=user (a consumer bot in the
            #    destination cannot read posts authored by another bot).
            direct_ok = (not st.get("bot_direct_dead")
                         and st.get("engine") != "user"
                         and (TARGET_ENGINE != "user"
                              or type(target).__name__ == "User"))
            if direct_ok and bot_source is not None and bot_target is not None:
                try:
                    bunit = await unit_for_bot(unit)
                    if bunit:
                        out = await copy_unit(botc, bot_target, bunit, bot_args)
                        sender, starget = botc, bot_target
                        print(f"[bot-copy] {first.id}..{last.id} ok", flush=True)
                except Exception as be:
                    print(f"[bot-copy] {first.id}..{last.id} -> "
                          f"{type(be).__name__}: {be}", flush=True)
                    if "PeerIdInvalid" in type(be).__name__:
                        st["bot_direct_dead"] = True
                    out = None

            # 2) protected source: relay server-side, never download. Once a
            #    unit proved the chat is protected, later units skip hop 3.
            if not out and st.get("protected"):
                try:
                    out = await relay_unit(unit, first, last)
                    if out:
                        sender, starget = client, target
                except Exception as e:
                    print(f"[relay] {first.id}..{last.id} failed: "
                          f"{type(e).__name__}: {e}", flush=True)
                    out = None

            # 3) the user account copies straight from the source
            if not out and not st.get("protected"):
                try:
                    out = await copy_unit(client, target, unit, args)
                    sender, starget = client, target
                except Exception as e:
                    why = type(e).__name__
                    print(f"[copy] {first.id}..{last.id} fell back: {why}: {e}",
                          flush=True)
                    if why == "ChatForwardsRestrictedError":
                        st["protected"] = True
                        await show_progress(f"🔒 {head} · relaying")
                        try:
                            out = await relay_unit(unit, first, last)
                            if out:
                                sender, starget = client, target
                        except Exception as re:
                            print(f"[relay] {first.id}..{last.id} failed: "
                                  f"{type(re).__name__}: {re}", flush=True)
                            out = None

            # 4) last resort only: download + upload
            if not out:
                cache = Path("/tmp/tgm-cache")
                cache.mkdir(parents=True, exist_ok=True)
                p = await prepare_unit(client, source, unit, args, cache)
                if (bot_target is not None and TARGET_ENGINE != "user"
                        and st.get("engine") != "user"):
                    out = await send_unit(botc, bot_target, p, bot_args)
                    sender, starget = botc, bot_target
                else:
                    out = await send_unit(client, target, p, args)
                    sender, starget = client, target

            out = out if isinstance(out, list) else [out]
            got = [m.id for m in out if m is not None]
            if not got:
                raise RuntimeError("nothing was posted")
            groups.append(got)
            senders.append((sender, starget))
            posted.extend(got)
            remember_posted(got)
            posted_set.update(m.id for m in unit)
            stats["last"] = ui.clip(first.raw_text or kind_of(first), 36)
            await resume_mark(rkey, last.id)
        except Exception as e:
            # keep everything that already went through; just note this unit
            why = type(e).__name__
            failures.append(f"{first.id}..{last.id}: {why}: {e}"[:200])
            print(f"[fail] {first.id}..{last.id}: {why}: {e}", flush=True)
            groups.append([])
            senders.append((botc, bot_target))
            try:
                stats["last"] = f"skipped {first.id}..{last.id} ({why})"
                await show_progress(f"⚠️ {n}/~{total_est} · skipped "
                                    f"{first.id}..{last.id} · {why}")
            except Exception:
                pass

    async def batched_relay(batch):
        """Relay each unit through the private relay channel, in order."""
        outs: list[list] = []
        for unit in batch:
            out = await relay_unit(unit, unit[0], unit[-1])
            outs.append(out if isinstance(out, list) else ([out] if out else []))
        return outs

    all_units: list[list] = []
    n = 0
    pending: list[list] = []
    batch_size = int(os.environ.get("RELAY_BATCH", "20"))
    it = iter_units()
    while True:
        if not await gate():
            break
        batch: list[list] = []
        async for unit in it:
            batch.append(unit)
            if len(batch) >= batch_size:
                break
        if not batch:
            break
        if (st.get("protected") and not st.get("topic")
                and bot_source is not None and st.get("uid")):
            try:
                outs = await batched_relay(batch)
                for unit, out in zip(batch, outs):
                    n += 1
                    all_units.append(unit)
                    got = [m.id for m in out if m is not None]
                    if not got:
                        groups.append([])
                        senders.append((client, target))
                        continue
                    groups.append(got)
                    senders.append((client, target))
                    posted.extend(got)
                    remember_posted(got)
                    posted_set.update(m.id for m in unit)
                    await resume_mark(rkey, unit[-1].id)
                stats["done"] = n
                stats["last"] = ui.clip(batch[-1][0].raw_text
                                        or kind_of(batch[-1][0]), 36)
                await show_progress(f"{n}/~{total_est} · "
                                    f"{batch[0][0].id}..{batch[-1][-1].id} · batch")
            except Exception as e:
                print(f"[relay] batch failed: {type(e).__name__}: {e}",
                      flush=True)
                for unit in batch:
                    if not await gate():
                        break
                    n += 1
                    await run_one(unit, n)
        else:
            for unit in batch:
                if not await gate():
                    break
                n += 1
                await run_one(unit, n)

    if st.get("stop"):
        st["stopped"] = True
        _t("stopped by user; delivered posts are kept")

    # ---- content verification (automatic, every job) --------------------
    # Re-read what this job posted and match it against the source by content,
    # not by message id (ids differ between source, bot DM and destination).
    # This proves the range landed in order, and finds copies a re-run left
    # behind. Runs with the client that did the posting.
    fetched = {}
    by_peer: dict[tuple, tuple] = {}
    for (sc, stg), gids in zip(senders, groups):
        if gids:
            key = peer_key(sc, stg)
            if key not in by_peer:
                by_peer[key] = (sc, stg, [])
            by_peer[key][2].extend(gids)
    for sc, stg, gids in by_peer.values():
        for i in range(0, len(gids), 100):
            try:
                chunk = await net(sc.get_messages(stg, ids=gids[i:i + 100]),
                                  "verify", secs=budget)
            except Exception:
                continue
            for m in chunk:
                if m is not None:
                    fetched[(peer_key(sc, stg), m.id)] = m

    src_msgs = [m for u in all_units for m in u if vfy.deliverable(m)]
    dst_msgs, dst_owner = [], []
    for (sc, stg), gids in zip(senders, groups):
        pid = peer_key(sc, stg)
        for gid in gids:
            m = fetched.get((pid, gid))
            if m is not None:
                dst_msgs.append(m)
                dst_owner.append((sc, stg))
    vres = vfy.align(src_msgs, dst_msgs)
    missing_n = len(vres["missing"])
    surplus = [(dst_owner[j], dst_msgs[j].id) for j in vres["surplus"]]

    # Surplus copies are exact duplicates of content this job already posted;
    # they are junk (interrupted/re-run job), so they are removed. Only when
    # the whole range matched — never half-verified.
    removed = 0
    if surplus and not missing_n and dedupe_on():
        grouped: dict[tuple, tuple] = {}
        for (sc, stg), mid in surplus:
            key = peer_key(sc, stg)
            if key not in grouped:
                grouped[key] = (sc, stg, [])
            grouped[key][2].append(mid)
        for sc, stg, mids in grouped.values():
            for i in range(0, len(mids), 100):
                try:
                    await sc.delete_messages(stg, mids[i:i + 100], revoke=True)
                    removed += len(mids[i:i + 100])
                except Exception as e:
                    print(f"[verify] dedupe failed: {type(e).__name__}: {e}",
                          flush=True)

    links = [link_for(target, dst_msgs[di].id, st["topic"])
             for _, di in vres["matched"]]
    if not src_msgs:
        # every id was already delivered by an earlier run of this range
        st["verify_summary"] = "already complete — nothing had to be re-sent"
    else:
        st["verify_summary"] = (
            f"{ui.num(len(vres['matched']))} matched · {missing_n} missing · "
            f"{len(surplus)} duplicate(s)"
            + (f" · removed {removed}" if removed else "")
            + (" · stopped early" if st.get("stopped") else ""))
    st["units_done"] = len(all_units)
    st["missing_n"] = missing_n
    elapsed = max(0.001, time.time() - t0)
    st["rate"] = len(posted) / elapsed * 60
    _t(st["verify_summary"])
    if missing_n:
        failures.append(f"verify: {missing_n} source post(s) missing in the "
                        "destination")
    ok = (not failures and missing_n == 0
          and len(groups) == len(all_units)
          and not st.get("stopped"))
    if ok:
        await resume_done(rkey)

    async with HISTORY_LOCK:
        with open(HISTORY, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "time": dt.datetime.now(dt.timezone.utc).isoformat(),
                "source": st["start_chat"], "ids": [st["start"]["msg"], st["end"]],
                "target": st.get("target_ref"), "topic": st["topic"],
                "posted": posted, "seconds": round(time.time() - t0, 1), "ok": ok,
            }, ensure_ascii=False) + "\n")

    # Self-mirror guard: the bot and the user see different message ids in
    # their DM, so read the chat as the bot and remember the ids it will get.
    # Anything posted by this job is then ignored instead of being answered.
    if self_target and bot_target is not None:
        try:
            recent = await asyncio.wait_for(
                botc.get_messages(bot_target, limit=50), 20)
            now = time.time()
            for m in recent:
                d = getattr(m, "date", None)
                if m is None or d is None:
                    continue
                if d.timestamp() >= job_start - 10:
                    MIRROR_POSTED[int(m.id)] = now
        except Exception as e:
            print(f"[self-mirror] id capture failed: "
                  f"{type(e).__name__}: {e}", flush=True)
    if self_target:
        SELF_MIRROR_UNTIL = time.time() + 15

    return ok, links, posted, round(time.time() - t0, 1), failures


def agent_buttons():
    """Capability shortcuts shown on the agent help card."""
    return [
        [Button.inline("🎓 Class today", b"cmd:run:agent_today"),
         Button.inline("📝 Exams", b"cmd:run:agent_exams")],
        [Button.inline("🗓 Schedule", b"cmd:run:agent_schedule"),
         Button.inline("📄 Materials", b"cmd:run:agent_materials")],
        [Button.inline("📌 Assignments", b"cmd:run:agent_assignments"),
         Button.inline("📡 Feed", b"cmd:run:agent_feed")],
        [Button.inline("📊 Status", b"cmd:run:agent_status"),
         Button.inline("⬅️ Commands", b"cmd:home")],
    ]


async def run_agent(event, request: str) -> None:
    """The agent front door: plan, delegate, then show the merged answer."""
    request = (request or "").strip()
    if not request:
        await event.respond(orchestrator.help_text(), buttons=agent_buttons())
        return
    uid = event.sender_id or 0
    links = extract_links(request)
    plan = orchestrator.plan(request)
    if plan.get("action") == "mirror":
        if not links:
            await event.respond("I see a link, but not a Telegram message "
                                "link with a message id.")
            return
        if BUSY:
            await event.respond("A job is running right now. Try again in "
                                "a moment.")
            return
        await quick_start(event, links, extract_target(request))
        return
    if not plan.get("tasks"):
        await event.respond("I'm not sure what to do with that. Try "
                            "`/agent help` to see what I can route.",
                            buttons=[[Button.inline("❓ Agent help",
                                                    b"cmd:run:agent"),
                                      Button.inline("🏠 Menu", b"menu:home")]])
        return
    note = await event.respond("🧠 Working on it…")
    try:
        out = await orchestrator.run(request, owner=str(uid),
                                     previous=AGENT_CONTEXT.get(uid))
    except Exception as e:
        await event.respond(f"⚠️ Agent failed: {type(e).__name__}: {e}")
        return
    remember_agent_plan(uid, out.get("plan"))
    text = (out.get("text") or "").strip()
    if not text:
        text = "Nothing came back from the capabilities I tried."
    buttons = [[Button.inline("🏠 Menu", b"menu:home"),
                Button.inline("❓ Agent help", b"cmd:run:agent")]]
    parts = assistant.split_text(text, 3400)
    head = parts[0] + (f"\n\n`1/{len(parts)}`" if len(parts) > 1 else "")
    try:
        await note.edit(head, buttons=buttons if len(parts) == 1 else None)
    except Exception:
        await event.respond(head, buttons=buttons if len(parts) == 1 else None)
    for i, part in enumerate(parts[1:], 2):
        await event.respond(part + f"\n\n`{i}/{len(parts)}`",
                            buttons=buttons if i == len(parts) else None)


# ------------------------------------------------------------------ handlers --

CFG: dict = {}


def main() -> None:
    global CFG
    faulthandler.register(signal.SIGUSR1)   # kill -USR1 <pid> -> stack dump
    CFG = cfg()
    if not CFG["token"]:
        raise SystemExit("No BOT_TOKEN (or BOT_UI_TOKEN) in .env")

    load_seen()
    client = TelegramClient(CFG["session"], CFG["api_id"], CFG["api_hash"],
                            connection_retries=15, retry_delay=3,
                            request_retries=15, timeout=30)

    @client.on(events.NewMessage(incoming=True))
    async def on_message(event):
        """Dedupe, run the handler, and only mark done if it finished."""
        uid = event.sender_id or 0
        mid = getattr(event.message, "id", 0)
        if uid and mid:
            if mid in HANDLED.get(uid, ()) or mid in INFLIGHT:
                return
            INFLIGHT.add(mid)
        try:
            await handle_message(event)
        except Exception as e:
            print(f"[handler] {type(e).__name__}: {e}", flush=True)
        else:
            if uid and mid:
                mark_handled(uid, mid)
        finally:
            INFLIGHT.discard(mid)

    async def handle_message(event):
        global BUSY
        uid = event.sender_id or 0
        mid = getattr(event.message, "id", 0)
        if not event.is_private:
            return          # never answer inside groups/channels we post to
        media = event.message.media
        if media and not isinstance(media, MessageMediaWebPage):
            return  # mirrored content arriving in this chat, not a command
        if getattr(event.message, "fwd_from", None):
            return  # relay traffic from the feed, not a command
        text = (event.raw_text or "").strip()
        print(f"[{dt.datetime.now():%H:%M:%S}] in {uid} chat={event.chat_id} "
              f"msg={mid}: {text[:110]!r} "
              f"step={SESSIONS.get(uid, {}).get('step', '-')}", flush=True)
        if not is_allowed(uid, CFG["allowed"]):
            await event.respond(f"⛔ Not authorized.\nYour id: `{uid}`\n"
                                "Ask the owner to add it to ALLOWED_USERS.")
            return

        # A post the mirror put into this chat is not a command. Never answer
        # it, or self-mirroring starts a reply loop.
        if is_mirror_echo(mid, text, BUSY):
            return

        if assistant.claims_text(uid, text):
            await assistant.take_text(event.client, WORKER, uid, text)
            return

        if (assistant.claims_ask(uid) and not text.startswith("/")
                and not extract_links(text)):
            assistant.clear_ask(uid)
            await assistant.chat(WORKER, uid, text, event)
            return

        if (not text.startswith("/") and not extract_links(text)
                and assistant.claims_chat(uid, text)
                and (not SESSIONS.get(uid)
                     or assistant.looks_like_question(text))):
            await assistant.chat(WORKER, uid, text, event)
            return

        if text.split()[0].lower() == "/ask":
            question = text[4:].strip()
            if not question:
                assistant.ASKING.add(uid)
                await event.respond(
                    "Ask me anything — send your question as the next "
                    "message. For example: when do we have the wireless "
                    "exam?")
                return
            await assistant.chat(WORKER, uid, question, event)
            return

        if text.split()[0].lower() in ("/agent", "/delegate"):
            parts = text.split(None, 1)
            request = parts[1].strip() if len(parts) > 1 else ""
            if request.lower() in ("help", "?", "commands"):
                await event.respond(orchestrator.help_text(),
                                    buttons=[[Button.inline("🏠 Menu", b"menu:home")]])
                return
            await run_agent(event, request)
            return

        cmd = text.split()[0].lower() if text.startswith("/") else ""
        if cmd == "/start":
            SESSIONS.pop(uid, None)
            await event.respond(welcome_text(), buttons=ui.kb_main(BUSY))
            return
        if cmd == "/mirror":
            if BUSY:
                await event.respond("A job is running right now. Try again in a moment.")
                return
            await ask_start(event)
            return
        if cmd == "/cancel":
            assistant.EDITING.pop(uid, None)
            assistant.clear_ask(uid)
            cancel_countdown(uid)
            if BUSY and RUNNING.get(uid) is not None:
                RUNNING[uid]["stop"] = True
                await event.respond("⏹ Stopping after the current post — "
                                    "everything already delivered is kept.")
                return
            SESSIONS.pop(uid, None)
            await event.respond("✖️ Cancelled.", buttons=ui.kb_main(BUSY))
            return
        if cmd == "/help":
            await event.respond(ui.help_card(), buttons=ui.kb_help())
            return
        if cmd in ("/commands", "/cmds", "/cmd"):
            await event.respond(commands_home_text(),
                                buttons=commands_home_buttons())
            return
        if cmd in ("/ai", "/assistant", "/feed", "/sources", "/prefs", "/digest",
                   "/style", "/voice", "/memory", "/remember", "/forget",
                   "/reset", "/drafts", "/today", "/yesterday", "/history",
                   "/schedule", "/discover", "/scan", "/checkin", "/topics",
                   "/changes", "/brief", "/summary", "/class", "/exams",
                   "/materials", "/dm", "/contacts", "/people", "/waiting",
                   "/unanswered", "/health", "/backup", "/rebuild",
                   "/lookup", "/find", "/rag", "/eval", "/evals",
                   "/review", "/queue", "/intent", "/intents", "/route",
                   "/prompts", "/prompt"):
            if await assistant.command(event, cmd, text.split()[1:]):
                return
        if cmd == "/menu":
            SESSIONS.pop(uid, None)
            await event.respond(welcome_text(), buttons=ui.kb_main(BUSY))
            return
        if cmd == "/status":
            await show_status(event)
            return
        if cmd == "/tasks":
            await show_tasks(event)
            return
        if cmd == "/jobs":
            await show_jobs(event)
            return
        if cmd == "/settings":
            await show_settings(event)
            return
        if BUSY:
            if WORKER is not None and not text.startswith("/"):
                return  # mirrored text landing in this chat, not a command
            await event.respond("A job is running right now. Wait for it to finish.")
            return

        links = extract_links(text)
        if len(links) == 1 and links[0].get("kind") == "invite" and not links[0].get("msg"):
            ent = await join_invite(event, links[0])
            if ent is not None:
                await event.respond(f"✅ Joined **{getattr(ent,'title','the channel')}**.\n"
                                    "Now send the two message links (or one link).")
            return

        st = SESSIONS.get(uid)
        if not st:
            if links:
                await quick_start(event, links, extract_target(text))
            else:
                await ask_start(event)
            return

        step = st.get("step")
        if step == "start":
            if len(links) >= 2:
                await quick_start(event, links, extract_target(text))
            else:
                await handle_start_link(event, text)
        elif step == "end":
            await handle_end_link(event, text)
        elif step == "target":
            await handle_target_text(event, text)
        elif step == "topic":
            await handle_topic_text(event, text)
        elif step == "confirm":
            cancel_countdown(uid)
            low = text.strip().lower()
            if low in {"start", "start now", "go", "yes", "ok", "run"}:
                # a text command survives a dropped callback; the button may not
                spawn(start_pending(event.client, uid, st))
                return
            if links:
                # a fresh paste replaces the preview that is waiting
                SESSIONS.pop(uid, None)
                await quick_start(event, links, extract_target(text))
                return
            await say(event, "Tap **Start now** or **Cancel** above, send "
                             "`start` to begin, or /cancel to drop it.", st=st)
        else:
            await ask_start(event)

    class SyntheticEvent:
        """Event stand-in for a message recovered through the Bot API."""

        def __init__(self, chat_id: int, msg_id: int, text: str):
            self.sender_id = chat_id
            self.chat_id = chat_id
            self.raw_text = text
            self.client = client
            self.is_private = True
            self.message = SimpleNamespace(id=msg_id, media=None)

        async def respond(self, text, buttons=None):
            return await client.send_message(self.chat_id, text, buttons=buttons)

        async def get_chat(self):
            return await client.get_entity(self.chat_id)

        async def edit(self, *a, **k):
            return None

        async def answer(self, *a, **k):
            return None

    async def inbox_recovery():
        """Drain the Bot API queue: replay messages MTProto never delivered."""
        global UPD_OFFSET
        print("Inbox: Bot API safety net on", flush=True)
        while True:
            try:
                if UPD_OFFSET is None:
                    # first run: skip history, but keep anything from the last 5 min
                    d = await asyncio.to_thread(bot_api, "getUpdates",
                                                {"offset": -1, "limit": 1})
                    for u in d.get("result", []):
                        m = u.get("message") or {}
                        cid = (m.get("chat") or {}).get("id")
                        mid = m.get("message_id") or 0
                        recent = time.time() - (m.get("date") or 0) < 300
                        UPD_OFFSET = u["update_id"] + (0 if recent else 1)
                        if not recent and cid and mid:
                            mark_handled(cid, mid)
                        print(f"Inbox: starting at update {UPD_OFFSET} "
                              f"(recent={recent})", flush=True)
                    save_seen()

                params = {"timeout": 0, "limit": 50,
                          "allowed_updates": '["message"]'}
                if UPD_OFFSET is not None:
                    params["offset"] = UPD_OFFSET
                d = await asyncio.to_thread(bot_api, "getUpdates", params)
                if not d.get("ok"):
                    await asyncio.sleep(15)
                    continue

                now = time.time()
                for u in d.get("result", []):
                    m = u.get("message") or {}
                    if not m:
                        UPD_OFFSET = u["update_id"] + 1
                        continue
                    if now - (m.get("date") or 0) < 3:
                        break  # too fresh: give MTProto the first chance
                    cid = (m.get("chat") or {}).get("id")
                    mid = m.get("message_id") or 0
                    UPD_OFFSET = u["update_id"] + 1
                    if not cid or not mid or not is_allowed(cid, CFG["allowed"]):
                        continue
                    if mid in HANDLED.get(cid, ()):
                        continue
                    if any(m.get(k) for k in ("photo", "document", "video",
                                               "audio", "voice", "sticker",
                                               "animation")):
                        mark_handled(cid, mid)
                        continue
                    text = m.get("text") or ""
                    print(f"[inbox] recovered {cid} #{mid}: {text[:90]!r}",
                          flush=True)
                    try:
                        # on_message() records the id itself; marking it here
                        # would make its own duplicate guard drop the message
                        await on_message(SyntheticEvent(cid, mid, text))
                    except Exception as e:
                        print(f"[inbox] handler failed: {type(e).__name__}: {e}",
                              flush=True)
                save_seen()
            except Exception as e:
                print(f"[inbox] {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(4)

    async def safe_edit(event, text, buttons=None):
        """Edit a card; Telegram errors when nothing changed — ignore that."""
        try:
            return await event.edit(text, buttons=buttons)
        except Exception as e:
            if type(e).__name__ != "MessageNotModifiedError":
                print(f"[ui] edit failed: {type(e).__name__}: {e}", flush=True)
            return None

    _SAFE_EDIT[0] = safe_edit

    @client.on(events.CallbackQuery)
    async def on_button(event):
        uid = event.sender_id or 0
        if not is_allowed(uid, CFG["allowed"]):
            await event.answer("Not authorized", alert=True)
            return
        data = event.data.decode()
        if data.startswith("cmd:"):
            parts = data.split(":")
            if len(parts) == 2 and parts[1] == "home":
                await safe_edit(event, commands_home_text(),
                                buttons=commands_home_buttons())
                return
            if len(parts) == 3 and parts[1] == "grp":
                text, buttons = commands_group(parts[2])
                await safe_edit(event, text, buttons=buttons)
                return
            if len(parts) == 3 and parts[1] == "run":
                await run_command_button(event, parts[2])
                return
        if data.startswith("ev:"):
            if data == "ev:run":
                await event.answer("Running the eval set…")
                try:
                    res = await asyncio.to_thread(assistant.run_eval)
                    await safe_edit(event, assistant.eval_card(res),
                                    buttons=assistant.eval_buttons())
                except Exception as e:
                    await safe_edit(event, ui.error_card(
                        "Eval failed", type(e).__name__, str(e)[:160]),
                        buttons=assistant.eval_buttons())
            return
        if data.startswith("rv:"):
            await safe_edit(event, assistant.review_card(),
                            buttons=assistant.review_buttons())
            return
        if data.startswith("in:"):
            await safe_edit(event, assistant.intent_card(),
                            buttons=assistant.intent_buttons())
            return
        if data.startswith("pm:"):
            name = data[3:]
            if name == "list":
                await safe_edit(event, assistant.prompt_versions_card(),
                                buttons=assistant.prompt_buttons())
            else:
                await safe_edit(event, assistant.prompt_detail_card(name),
                                buttons=assistant.prompt_detail_buttons(name))
            return
        if data.startswith("pv:"):
            name, _, vid = data[3:].partition(":")
            if not vid.isdigit() or not assistant.prompt_activate(name, int(vid)):
                await event.answer("That version is gone", alert=True)
                return
            await event.answer(f"Using v{vid}")
            await safe_edit(event, assistant.prompt_detail_card(name),
                            buttons=assistant.prompt_detail_buttons(name))
            return
        if data.startswith("pr:"):
            name = data[3:]
            if not assistant.prompt_reset(name):
                await event.answer("Unknown prompt", alert=True)
                return
            await event.answer("Built-in prompt restored")
            await safe_edit(event, assistant.prompt_detail_card(name),
                            buttons=assistant.prompt_detail_buttons(name))
            return
        if assistant.claims_cb(data):
            await assistant.handle_cb(event, event.client, WORKER, uid)
            return
        st = SESSIONS.get(uid)

        if data == "menu:home":
            await safe_edit(event, welcome_text(), buttons=ui.kb_main(BUSY))
            return

        if data == "menu:new":
            if BUSY:
                await event.answer("A job is running — stop it first", alert=True)
                return
            SESSIONS[uid] = {"step": "start"}
            await safe_edit(event, welcome_text(), buttons=ui.kb_main(False))
            return

        if data == "menu:status":
            text, buttons = status_payload(uid)
            await safe_edit(event, text, buttons=buttons)
            return

        if data == "menu:jobs":
            text, buttons = jobs_payload(uid)
            await safe_edit(event, text, buttons=buttons)
            return

        if data == "menu:settings":
            text, buttons = settings_payload()
            await safe_edit(event, text, buttons=buttons)
            return

        if data == "menu:help":
            await safe_edit(event, ui.help_card(), buttons=ui.kb_help())
            return

        if data == "menu:assistant":
            await assistant.show_style(event)
            return

        if data == "menu:ask":
            await assistant.show_ask(event)
            return

        if data == "menu:schedule":
            await safe_edit(
                event, assistant.schedule_card(dt.date.today()),
                buttons=[[Button.inline("📚 Class today", b"ask:class:0"),
                          Button.inline("📚 Class tomorrow", b"ask:class:1")],
                         [Button.inline("🗓 Tomorrow", b"ask:sched:1"),
                          Button.inline("⬅️ Menu", b"menu:home")]])
            return

        if data == "menu:drafts":
            await assistant.show_drafts(event)
            return

        if data == "menu:history":
            await assistant.show_history(event)
            return

        if data == "set:dedupe":
            SETTINGS["dedupe"] = not dedupe_on()
            save_settings()
            text, buttons = settings_payload()
            await safe_edit(event, text, buttons=buttons)
            await event.answer("Auto-dedupe " + ("on" if dedupe_on() else "off"))
            return

        if data in ("job:pause", "job:resume"):
            job = RUNNING.get(uid)
            if job is None:
                await event.answer("No job is running", alert=True)
                return
            job["paused"] = (data == "job:pause")
            await event.answer("Paused" if job["paused"] else "Resumed")
            text, buttons = status_payload(uid)
            await safe_edit(event, text, buttons=buttons)
            return

        if data == "job:cancel":
            job = RUNNING.get(uid)
            if job is None:
                await event.answer("No job is running", alert=True)
                return
            job["paused"] = False
            job["stop"] = True
            await event.answer("Stopping after the current post")
            return

        if data == "job:continue":
            job = LAST_JOB.get(uid)
            if job is None:
                await event.answer("Nothing to continue", alert=True)
                return
            if BUSY:
                await event.answer("A job is running", alert=True)
                return
            await event.answer("Continuing…")
            job.pop("stop", None)
            job["paused"] = False
            spawn(start_pending(event.client, uid, job,
                                edit_msg=getattr(event, "message", None)))
            return

        if data == "job:verify":
            job = LAST_JOB.get(uid) or RUNNING.get(uid)
            if job is None:
                await event.answer("No finished job yet", alert=True)
                return
            if BUSY:
                await event.answer("Wait for the job to finish", alert=True)
                return
            await event.answer("Checking…")
            spawn(deliver_verify(event.client, uid, job))
            return

        if data == "job:dedupe":
            cache = VERIFY_CACHE.get(uid)
            if not cache or not cache["res"]["surplus"]:
                await event.answer("Nothing to remove", alert=True)
                return
            sc = WORKER or event.client
            ids = [cache["dst"][j].id for j in cache["res"]["surplus"]]
            await event.answer(f"Removing {len(ids)} duplicates…")
            removed = 0
            for i in range(0, len(ids), 100):
                try:
                    await sc.delete_messages(cache["target"], ids[i:i + 100],
                                             revoke=True)
                    removed += len(ids[i:i + 100])
                except Exception as e:
                    print(f"[verify] delete failed: {type(e).__name__}: {e}",
                          flush=True)
            cache["res"]["surplus"] = []
            await safe_edit(event, ui.card("🧹 **Duplicates removed**", [
                ui.field("✅", "Removed", f"{ui.num(removed)} copies"),
                ui.field("📤", "Target", f"**{cache['st'].get('target_ref', '?')}**"),
            ], "Nothing else in the destination was touched."),
                buttons=[[Button.inline("🏠 Menu", b"menu:home")]])
            return

        if data.startswith("jobs:verify:"):
            idx = int(data.rsplit(":", 1)[1]) - 1
            items = JOBS.get(uid) or recent_jobs()
            if idx < 0 or idx >= len(items):
                await event.answer("That job is no longer listed", alert=True)
                return
            row = items[idx]
            src = str(row.get("source") or "")
            start_id = int(row["ids"][0])
            end_id = int(row["ids"][-1])
            link = (f"https://t.me/c/{src[4:]}/{start_id}" if src.startswith("-100")
                    else f"https://t.me/{src.lstrip('@')}/{start_id}")
            try:
                parsed = mirror.parse_link(link)
            except Exception as e:
                await event.answer(f"Cannot rebuild the job: {e}", alert=True)
                return
            await event.answer("Checking…")
            spawn(deliver_verify(event.client, uid, {
                "start": parsed, "start_chat": src, "end": end_id,
                "target_ref": str(row.get("target") or "").lstrip("@"),
                "topic": row.get("topic"),
            }))
            return

        if data == "cancel":
            cancel_countdown(uid)
            SESSIONS.pop(uid, None)
            await safe_edit(event, "Cancelled.")
            return

        if data == "tgt:default":
            try:
                target, dtopic = await resolve_default(event.client, event)
            except Exception as e:
                await event.answer(f"Cannot open the default destination: {e}", alert=True)
                return
            st.update(target=target,
                      target_ref=getattr(target, "username", None) or str(getattr(target, "id", "chat")))
            st["step"] = "confirm" if not getattr(target, "forum", False) else "topic"
            name = getattr(target, "title", None) or getattr(target, "first_name", None) or "this chat"
            await safe_edit(event, f"Destination: **{name}**")
            if st["step"] == "topic":
                if dtopic is not None:
                    st["topic"] = dtopic
                    st["step"] = "confirm"
                    await show_confirm(event)
                else:
                    await ask_topic(event, True)
            else:
                st["topic"] = None
                await show_confirm(event)
            return

        if data == "tgt:other":
            if st:
                st["step"] = "target"
            await safe_edit(event, "Send the destination: `@name`, a t.me link, or `-100…` id.")
            return

        if data == "topic:def":
            st["topic"] = CFG["topic"]
            st["step"] = "confirm"
            await safe_edit(event, f"Topic: {CFG['topic']}")
            await show_confirm(event)
            return

        if data == "topic:none":
            st["topic"] = None
            st["step"] = "confirm"
            await safe_edit(event, "Topic: General")
            await show_confirm(event)
            return

        if data == "go":
            if not st:
                await event.answer("Session expired, send /start", alert=True)
                return
            if BUSY:
                await event.answer("Already running", alert=True)
                return
            spawn(start_pending(event.client, uid, st))
            await event.answer("Started")
            return

        await event.answer()

    async def watchdog():
        """Ping every 45 s; force a clean restart if Telegram goes silent."""
        fails = 0
        while True:
            await asyncio.sleep(45)
            target = WORKER or client
            try:
                me = await asyncio.wait_for(target.get_me(), timeout=20)
                if fails:
                    print(f"[watchdog] back online as {me.username or me.id}", flush=True)
                fails = 0
            except Exception as e:
                fails += 1
                print(f"[watchdog] ping failed {fails}/3: {type(e).__name__}", flush=True)
                if fails >= 3:
                    print("[watchdog] restarting process", flush=True)
                    os._exit(1)   # supervisor brings it back in 5 s

    async def runner():
        global WORKER, BOT_USERNAME, PREMIUM
        await client.start(bot_token=CFG["token"])
        me = await client.get_me()
        BOT_USERNAME = me.username or ""
        sess = env_value("SESSION")
        if sess and not await start_worker(sess):
            asyncio.create_task(watch_session())
        elif not sess:
            print("Worker: none (public chats only until you link an account)",
                  flush=True)
            asyncio.create_task(watch_session())
        try:
            assistant.register(client, lambda: WORKER, sorted(CFG["allowed"]))
        except Exception as e:
            print(f"[ai] register failed: {type(e).__name__}: {e}", flush=True)
        try:
            moved = tasks.requeue_stale()
            if moved:
                print(f"Tasks: recovered {moved} stale task(s)", flush=True)
        except Exception as e:
            print(f"[tasks] recovery failed: {type(e).__name__}: {e}",
                  flush=True)
        try:
            assistant.repair_agenda_courses()
        except Exception as e:
            print(f"[agenda] repair failed: {type(e).__name__}: {e}",
                  flush=True)
        print(f"Bot @{me.username} is listening.")
        print(f"Allowed users: {sorted(CFG['allowed']) or 'EMPTY (everyone; ids are shown to you)'}")
        print(f"Default target: {CFG['target'] or '(none)'} topic={CFG['topic']}", flush=True)
        asyncio.create_task(watchdog())
        asyncio.create_task(inbox_recovery())
        print("Watchdog: on (45 s ping)", flush=True)
        await client.run_until_disconnected()

    asyncio.run(runner())


if __name__ == "__main__":
    main()
