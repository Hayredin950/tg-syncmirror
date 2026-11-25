#!/usr/bin/env python3
"""assistant.py — DM drafts and a curated feed for SyncMirror.

Two features, both driven by the account that is already linked:

1. **DM drafts** — when somebody messages you privately, the assistant writes
   a reply and sends it to the *bot chat* with buttons. Nothing leaves your
   account until you tap **Send**. This is the safest mode; an automatic mode
   exists but is opt-in.

2. **Curated feed** — it watches the channels and groups you add, picks the
   posts that match your preference profile (jobs, internships, ML, AI, deep
   learning, …), summarises them, and reposts them into the matching topic of
   your forum group. Duplicates are dropped across sources.

Nothing here opens its own Telegram connection: `bot_ui.py` calls
`register(...)` with the clients it already has.

Settings:  assistant_settings.json      (not committed)
State:     assistant.db                 (SQLite, not committed)
LLM:       LLM_API_KEY / LLM_BASE_URL / LLM_MODEL in .env (optional)
"""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.request
from pathlib import Path

from telethon import Button, events
from telethon.tl import functions, types

import ui
import verify as vfy
from mirror import human, kind_of, media_size

HERE = Path(__file__).resolve().parent
SETTINGS_FILE = HERE / "assistant_settings.json"
DB_FILE = HERE / "assistant.db"

CATS = ["jobs", "internship", "scholarship", "ml", "ai", "dl", "media", "other"]
TOPICS = CATS + ["class", "learn", "islamic", "campus", "inbox",
                 "recommend", "evening"]
CAT_LABEL = {
    "jobs": "💼 jobs",
    "internship": "🎓 internships & scholarships",
    "scholarship": "🏆 scholarships",
    "ml": "📊 machine learning",
    "ai": "🤖 AI · ML · DL",
    "dl": "🧠 deep learning",
    "media": "🎬 movies & series",
    "other": "📎 other",
    "class": "📚 class",
    "learn": "📖 learn",
    "islamic": "🕌 islamic",
    "campus": "🏫 campus",
    "inbox": "📥 inbox",
    "recommend": "🧠 for you",
    "evening": "🌙 evening",
}

DEFAULT_PREFS = {
    "jobs": ["job", "vacancy", "vacancies", "position", "hiring", "we are hiring",
             "salary", "full-time", "part-time", "remote", "onsite", "apply"],
    "internship": ["intern", "internship", "interns", "graduate program",
                   "trainee", "summer program"],
    "ml": ["machine learning", "ml engineer", "data science", "data scientist",
           "scikit", "xgboost", "feature engineering"],
    "ai": ["artificial intelligence", " ai ", "llm", "gpt", "agent", "prompt",
           "genai", "generative"],
    "dl": ["deep learning", "neural network", "pytorch", "tensorflow", "keras",
           "transformer", "diffusion", "cnn", "lstm"],
    "noise": ["casino", "betting", "giveaway", "airdrop", "crypto pump",
              "follow for follow", "subscribe to my", "dm me for promo"],
}

DEFAULT_SETTINGS = {
    "dm_enabled": False,
    "dm_mode": "draft",          # draft | auto
    "cooldown_min": 10,          # per person
    "daily_cap": 25,             # drafts/replies per day
    "collect_enabled": False,
    "poll_secs": 300,
    "max_posts_per_run": 8,
    "post_media": False,
    "target_chat": "",           # forum group, @name or -100…
    "topics": {},                # cat -> topic id
    "sources": [],               # ["@chan", "-100…", "dm"]
    "prefs": dict(DEFAULT_PREFS),
    "min_score": 1,
    "topic_alias": {"ml": "ai", "dl": "ai", "campus": "class",
                    "scholarship": "internship"},
    "chat_enabled": True,        # answer free-text questions in DM
    "morning_hour": 7,           # daily recommendations
    "evening_hour": 21,          # daily summary
    "summary_hour": 23,          # write the day's journal
    "profile": "",               # who the drafts are written for
    "reply_style": "balanced",   # brief | balanced | detailed
    "emoji_style": "some",       # some | none
    "quiet_hours": [],           # e.g. [[23, 7]]
}

SET: dict = {}
HASHES: dict[str, float] = {}
EDITING: dict[int, int] = {}
_STORE: sqlite3.Connection | None = None
_STARTED = False
_HANDLED: set[int] = set()       # id() of worker clients we already hooked
_LAST_DM_SCAN = 0.0


# ---------------------------------------------------------------- settings ---

def load() -> None:
    global SET
    data = {}
    try:
        data = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    SET = json.loads(json.dumps(DEFAULT_SETTINGS))
    for k, v in data.items():
        if k == "prefs" and isinstance(v, dict):
            base = json.loads(json.dumps(DEFAULT_PREFS))
            base.update({kk: vv for kk, vv in v.items() if isinstance(vv, list)})
            SET["prefs"] = base
        else:
            SET[k] = v          # sources, topics, alias map, profile, …
    if _STORE is not None:
        db = _STORE
        for cat, tid in (SET.get("topics") or {}).items():
            db.execute("insert or replace into topics(cat, topic_id) values (?,?)",
                       (cat, int(tid)))
        for ref in SET.get("sources") or []:
            db.execute("insert or ignore into sources(ref, added) values (?,?)",
                       (str(ref), time.time()))
        db.commit()


def save() -> None:
    try:
        SETTINGS_FILE.write_text(json.dumps(SET, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"[ai] settings save failed: {type(e).__name__}: {e}", flush=True)


def db() -> sqlite3.Connection:
    global _STORE
    if _STORE is None:
        _STORE = sqlite3.connect(DB_FILE, check_same_thread=False)
        _STORE.execute("pragma journal_mode=wal")
        _STORE.executescript("""
        create table if not exists seen(hash text primary key, ts real);
        create table if not exists sources(
            ref text primary key, last_id integer default 0,
            title text, added real,
            mode text default 'curated',      -- curated | all
            topic integer);
        create table if not exists agenda(
            key text primary key, kind text, course text, title text, date text,
            time text, note text, status text default 'active', source text,
            msg_id integer, ts real);
        create table if not exists matches(
            id integer primary key autoincrement, cat text, title text,
            summary text, source text, link text, ts real);
        create table if not exists chat(
            id integer primary key autoincrement, role text, text text, ts real);
        create table if not exists drafts(
            id integer primary key autoincrement, peer text, user_name text,
            incoming text, reply text, why text, msg_id integer,
            status text default 'open', ts real, inbox_msg_id integer);
        create table if not exists memory(
            id integer primary key autoincrement, text text unique, ts real);
        create table if not exists activity(
            id integer primary key autoincrement, ts real, kind text,
            source text, title text, text text, link text);
        create table if not exists daily(
            day text primary key, summary text, stats text, ts real);
        create table if not exists topics(cat text primary key, topic_id integer);
        create table if not exists meta(k text primary key, v text);
        """)
        cols = {r[1] for r in _STORE.execute("pragma table_info(sources)")}
        dcols = {r[1] for r in _STORE.execute("pragma table_info(drafts)")}
        if "inbox_msg_id" not in dcols:
            _STORE.execute("alter table drafts add column inbox_msg_id integer")
        for col, decl in (("mode", "text default 'curated'"), ("topic", "integer")):
            if col not in cols:
                _STORE.execute(f"alter table sources add column {col} {decl}")
        _STORE.commit()
    return _STORE


def meta_get(k: str, default=None):
    row = db().execute("select v from meta where k=?", (k,)).fetchone()
    return row[0] if row else default


def meta_set(k: str, v) -> None:
    db().execute("insert or replace into meta(k, v) values (?,?)", (k, str(v)))
    db().commit()


def log(msg: str) -> None:
    print(f"[ai] {time.time():.0f} {msg}", flush=True)


# --------------------------------------------------------------------- llm ---

def llm_ready() -> bool:
    return bool(os.environ.get("LLM_API_KEY", "").strip())


def _llm_call(payload: dict) -> dict:
    base = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    key = os.environ.get("LLM_API_KEY", "").strip()
    req = urllib.request.Request(
        base + "/chat/completions",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {key}"},
    )
    with urllib.request.urlopen(req, timeout=45) as r:
        return json.loads(r.read().decode())


async def llm_json(system: str, user: str, fallback: dict) -> dict:
    """A JSON answer from the model, or `fallback` when there is no key."""
    if not llm_ready():
        return fallback
    payload = {
        "model": os.environ.get("LLM_MODEL", "gpt-4o-mini"),
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
        "messages": [{"role": "system", "content": system},
                     {"role": "user", "content": user}],
    }
    models = [payload["model"]]
    for m in ("gemini-flash-lite-latest", "gemini-3.5-flash-lite"):
        if m not in models:
            models.append(m)
    last = None
    for attempt in range(5):
        payload["model"] = models[min(attempt, len(models) - 1)]
        try:
            out = await asyncio.to_thread(_llm_call, payload)
            text = out["choices"][0]["message"]["content"]
            data = json.loads(text[text.index("{"): text.rindex("}") + 1])
            return data if isinstance(data, dict) else fallback
        except Exception as e:
            last = e
            if attempt < 4:
                await asyncio.sleep(1.5 * (attempt + 1))
    log(f"llm failed: {type(last).__name__}: {last}")
    return fallback


# ------------------------------------------------------------ classification -

def norm(text: str) -> str:
    text = (text or "").lower()
    text = re.sub(r"https?://\S+", " ", text)
    text = re.sub(r"[^a-z0-9\u1200-\u137f ]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def links(text: str) -> list[str]:
    out = []
    for tok in re.split(r"\s+", text or ""):
        if "t.me/" in tok or "http" in tok:
            out.append(tok.strip(".,)»\"").lower())
    return out


def hash_text(text: str) -> str:
    return hashlib.sha1(norm(text).encode()).hexdigest()


def _hits(low: str, kw: str) -> int:
    """Whole-word matches for single words, substring for phrases."""
    kw = kw.strip().lower()
    if not kw:
        return 0
    if " " in kw:
        return low.count(kw)
    return len(re.findall(r"\b" + re.escape(kw) + r"\b", low))


def keyword_cat(text: str) -> tuple[str, int, list[str]]:
    """Cheap classifier used without an LLM (and as the LLM's hint)."""
    low = " " + norm(text) + " "
    prefs = SET.get("prefs") or DEFAULT_PREFS
    scores, words = {}, []
    for cat in CATS:
        score = 0
        for kw in prefs.get(cat) or []:
            hits = _hits(low, kw)
            if hits:
                score += hits * (2 if cat in ("ml", "ai", "dl") else 1)
                words.append(kw)
        scores[cat] = score
    noise = sum(_hits(low, kw) for kw in prefs.get("noise") or [] if kw)
    domains = ("ml", "ai", "dl")
    best = max(scores, key=scores.get)
    cat = best if scores[best] else "other"
    strong = ("hiring", "vacancy", "vacancies", "position", "we are hiring",
              "apply", "salary", "full-time", "part-time", "onsite", "remote")
    hiring = sum(1 for w in strong if w in low)
    if scores.get("internship"):
        cat = "internship"
    elif hiring >= 2 or "job" in low:
        cat = "jobs"
    if cat in ("jobs", "internship"):
        # keep the field (ML / AI / DL) as tags so the card still says what it is
        extra = [w for d in domains for w in (prefs.get(d) or [])
                 if _hits(low, w)]
        words = list(dict.fromkeys(extra + words))[:6]
    if scores[best] == 0 and cat == "other":
        return "other", 0, []
    return cat, max(0, scores[best] - noise * 3), words[:6]


def seen(keys: list[str]) -> bool:
    if not keys:
        return False
    q = ",".join("?" * len(keys))
    row = db().execute(f"select 1 from seen where hash in ({q}) limit 1",
                       keys).fetchone()
    return bool(row)


def mark_seen(keys: list[str]) -> None:
    now = time.time()
    db().executemany("insert or ignore into seen(hash, ts) values (?,?)",
                     [(k, now) for k in keys])
    db().commit()


def fingerprint_keys(msg) -> list[str]:
    text = msg.raw_text or ""
    keys = [hash_text(text)] if len(norm(text)) >= 8 else []
    for link in links(text):
        keys.append(hash_text("link:" + link))
    media = getattr(msg, "document", None) or getattr(msg, "photo", None)
    if media is not None:
        mid = getattr(media, "id", None)
        if mid:
            keys.append(hash_text(f"media:{mid}"))
    return list(dict.fromkeys(keys))


# ------------------------------------------------------------------ summary --

BOILER = re.compile(r"^(for you\b|see new posts\b|following\b|you might like\b|"
                    r"@?\w+\s*[·|]\s*$)", re.I)


def clean_lines(text: str) -> list[str]:
    """Drop hashtags, channel mentions and app boilerplate from a caption."""
    out = []
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        bare = re.sub(r"[#@][\w\u1200-\u137f]+|[^\w\s]", "", line).strip()
        if not bare:                       # only hashtags / emojis / links
            continue
        if BOILER.match(line):
            continue
        out.append(line)
    return out


def fallback_summary(text: str) -> dict:
    plain = re.sub(r"https?://\S+", "", text or "").strip()
    lines = clean_lines(plain)
    body = " ".join(lines) if lines else plain
    first = re.split(r"(?<=[.!?])\s+", body)[0] if body else ""
    title = (first[:80] or "New post").strip()
    return {"title": title, "summary": " ".join(lines[:3])[:420] or body[:420],
            "tags": [], "category": None, "score": 0}


def detect_facts(text: str) -> list[str]:
    facts = []
    low = text or ""
    if re.search(r"\b(remote|work from home|wfh)\b", low, re.I):
        facts.append("🌍 remote")
    m = re.search(r"(?:deadline|apply before|closing date)[:\s]+([^\n.,;]{3,30})",
                  low, re.I)
    if m:
        facts.append("⏳ " + m.group(1).strip())
    m = re.search(r"(\$|usd|etb|birr|eur)\s?[\d,.]+(?:\s?k)?(?:\s?/\s?(?:month|mo|yr|year))?",
                  low, re.I)
    if m:
        facts.append("💰 " + m.group(0).strip())
    m = re.search(r"\b(20\d\d)\b", low)
    if m and "year" in low.lower():
        facts.append("🎓 " + m.group(1))
    return facts[:4]


async def analyse(text: str) -> dict:
    """Category + title + summary + tags, with or without an LLM."""
    cat, score, words = keyword_cat(text)
    base = fallback_summary(text)
    base.update({"category": cat, "score": score, "hint": words})
    if not llm_ready():
        return base
    system = (
        "You classify Telegram posts for a personal feed. Reply with JSON only: "
        '{"keep": true|false, "category": "jobs|internship|scholarship|ml|ai|dl|media|other", '
        '"title": "max 70 chars", "summary": "2-3 sentences, factual, no hype", '
        '"tags": ["max","4"], "score": 0-10}. '
        "keep=false for ads, crypto spam, giveaways, politics, memes or anything "
        "that is not a job, internship, scholarship, course, paper, tool, learning "
        "resource or entertainment post."
    )
    user = (f"Preferences: {json.dumps(SET.get('prefs') or DEFAULT_PREFS)}\n"
            f"Keyword hint: {cat} ({score})\n\nPost:\n{text[:3500]}")
    out = await llm_json(system, user, base)
    merged = dict(base)
    for k in ("category", "title", "summary"):
        v = out.get(k)
        if isinstance(v, str) and v.strip():
            merged[k] = v.strip()
    if isinstance(out.get("tags"), list):
        merged["tags"] = [str(t)[:24] for t in out["tags"]][:4]
    if merged.get("category") not in CATS:
        merged["category"] = cat
    try:
        merged["score"] = int(out.get("score", score))
    except (TypeError, ValueError):
        merged["score"] = score
    merged["keep"] = out.get("keep", True) is not False
    if BOILER.match(str(merged.get("title") or "")):
        merged["title"] = base.get("title") or "New post"
    merged["title"] = ui.clip(str(merged.get("title") or "New post"), 78)
    return merged


def post_link(msg, ref: str) -> str:
    """Best public link to the original post."""
    ref = str(ref or "")
    if ref.startswith("@") and len(ref) > 2:
        return f"https://t.me/{ref[1:]}/{msg.id}"
    if ref.lstrip("-").isdigit():
        cid = ref.replace("-100", "", 1).lstrip("-")
        return f"https://t.me/c/{cid}/{msg.id}"
    if ref and not ref.isdigit():
        return f"https://t.me/{ref.lstrip('@')}/{msg.id}"
    return ""


# ------------------------------------------------------------------- topics --

_TARGET: list = [None]


async def target(client):
    """The destination entity, resolved from an invite link or a username/id."""
    if _TARGET[0] is not None:
        return _TARGET[0]
    ref = str(SET.get("target_chat") or "").strip()
    if not ref:
        return None
    if "t.me/+" in ref or ref.startswith("+"):
        h = ref.split("+")[-1].rstrip("/")
        r = await client(functions.messages.CheckChatInviteRequest(h))
        ent = getattr(r, "chat", None)
    elif ref.lstrip("-").isdigit():
        ent = await client.get_entity(int(ref))
    else:
        ent = await client.get_entity(ref)
    _TARGET[0] = ent
    return ent


async def ensure_topics(client) -> dict:
    """Create one forum topic per category in the target group."""
    if not (SET.get("target_chat") or "").strip():
        return {}
    try:
        ent = await target(client)
    except Exception as e:
        log(f"target unavailable: {type(e).__name__}: {e}")
        return {}
    forum = bool(getattr(ent, "forum", False))
    topics = dict(SET.get("topics") or {})
    if not forum:
        return topics
    for cat in TOPICS:
        if resolve_alias(cat) != cat:
            continue                      # merged into another topic
        if topics.get(cat):
            continue
        try:
            create = (getattr(functions.messages, "CreateForumTopicRequest", None)
                      or getattr(functions.channels, "CreateForumTopicRequest"))
            try:
                res = await client(create(peer=ent, title=CAT_LABEL[cat][:64]))
            except TypeError:               # older layers call it `channel`
                res = await client(create(channel=ent, title=CAT_LABEL[cat][:64]))
            tid = None
            for u in getattr(res, "updates", []) or []:
                if isinstance(u, types.UpdateNewChannelMessage):
                    m = getattr(u, "message", None)
                    if m is not None and getattr(m, "id", None):
                        tid = m.id
                if isinstance(u, types.UpdateMessageID):
                    tid = u.id
            if tid:
                topics[cat] = tid
                db().execute("insert or replace into topics(cat, topic_id) values (?,?)",
                             (cat, tid))
                db().commit()
                log(f"topic {cat} -> {tid}")
        except Exception as e:
            log(f"topic {cat} failed: {type(e).__name__}: {e}")
            break
    SET["topics"] = topics
    save()
    return topics


# ---------------------------------------------------------------- collector --

_WARMED = [0.0]


async def warm_entities(client) -> None:
    """Fill the session's entity cache after a restart.

    Numeric ids (private channels) have no access_hash in a fresh session, so
    `get_entity(-100…)` fails until dialogs have been fetched once.
    """
    now = time.time()
    if now - _WARMED[0] < 600:
        return
    _WARMED[0] = now
    try:
        async for _ in client.iter_dialogs(limit=400):
            pass
    except Exception as e:
        log(f"warm dialogs: {type(e).__name__}: {e}")


async def resolve_source(client, ref: str):
    ref = ref.strip()
    if ref.lstrip("-").isdigit():
        try:
            return await client.get_entity(int(ref))
        except ValueError:
            await warm_entities(client)
            return await client.get_entity(int(ref))
    return await client.get_entity("@" + ref.lstrip("@") if not ref.startswith("@")
                                   else ref)


async def forward_as(worker, dest, msg, ent, topic: int | None) -> None:
    """Forward one message into a forum topic (this layer wants top_msg_id)."""
    try:
        await worker.forward_messages(dest, msg.id, from_peer=ent,
                                      top_msg_id=topic)
    except TypeError:
        await worker.forward_messages(dest, msg.id, from_peer=ent,
                                      reply_to=topic)


async def repost_all(bot, worker, ent, msg, ref: str, title: str,
                     topic: int | None) -> str:
    """Post a message from a class group exactly as it is.

    1. forward it (keeps media, caption, layout — server-side, no download)
    2. if the source forbids forwarding, a card with the original link
    """
    dest = await target(worker)
    if dest is None:
        raise RuntimeError("no destination set")
    try:
        await forward_as(worker, dest, msg, ent, topic)
        return "forward"
    except Exception as e:
        first = e
    link = post_link(msg, ref if ref.startswith("@") else title)
    bits = [kind_of(msg)]
    size = media_size(msg)
    if size:
        bits.append(human(size))
    head = (msg.raw_text or "").strip().splitlines()
    rows = [f"**{ui.clip(head[0], 90)}**" if head else "*(media post)*",
            " · ".join(bits)]
    if link:
        rows.append(f"🔗 {link}")
    text = ui.card(f"📚 **{ui.clip(title, 40)}**", rows,
                   "forwarding is blocked here — open the original above")
    await worker.send_message(dest, text, reply_to=topic, link_preview=False)
    return f"card ({type(first).__name__})"


def recent_title_dup(title: str, hours: int = 72) -> bool:
    """True if the same headline was already posted recently."""
    nt = norm(title or "")[:60]
    if len(nt) < 8:
        return False
    cutoff = time.time() - hours * 3600
    for (old,) in db().execute("select title from matches where ts >= ?",
                               (cutoff,)):
        if norm(old or "")[:60] == nt:
            return True
    return False


async def post_curated(worker, ent, msg, ref: str, title: str, info: dict,
                       link: str, topic: int | None) -> str:
    """Curated feed post: forward the original first, card only as a fallback.

    The forward keeps the real channel header and the original media, so the
    owner can always see where a post came from. When a channel forbids
    forwarding, the fallback card names the source and prints the post link.
    """
    dest = await target(worker)
    if dest is None:
        raise RuntimeError("no destination set")
    try:
        await forward_as(worker, dest, msg, ent, topic)
        return "forward"
    except Exception as e:
        first = e
    cat = info.get("category", "other")
    facts = detect_facts(msg.raw_text or "")
    rows = [f"**{ui.clip(info.get('title') or 'Post', 70)}**"]
    summary = (info.get("summary") or "").strip()
    if summary:
        rows.append(summary[:600])
    line = [CAT_LABEL.get(cat, cat)] + facts
    tags = [t for t in info.get("tags") or [] if t]
    if tags:
        line.append(" ".join("#" + re.sub(r"\W+", "_", t.lower())
                             for t in tags[:4]))
    rows.append(" · ".join(line))
    when = msg.date.astimezone().strftime("%d %b %H:%M") if msg.date else ""
    rows.append(f"📥 `{title}`" + (f" · {when}" if when else ""))
    if link:
        rows.append(f"🔗 {link}")
    text = ui.card("📬 **New match**", rows,
                   "forwarding is blocked here — open the original above")
    buttons = [[Button.url("🔗 Open original", link)]] if link else None
    await worker.send_message(dest, text, buttons=buttons, reply_to=topic,
                              link_preview=False)
    return f"card ({type(first).__name__})"


async def collect_once(bot, worker, limit_per_source: int = 40) -> dict:
    """Read new posts from every source, classify, dedupe, and post."""
    stats = {"sources": 0, "read": 0, "posted": 0, "forwarded": 0,
             "skipped": 0, "dup": 0, "errors": []}
    log(f"collect started ({len(SET.get('sources') or [])} sources)")
    if not SET.get("collect_enabled"):
        return stats
    topics = await ensure_topics(worker)      # bots cannot resolve invite links
    budget = int(SET.get("max_posts_per_run") or 8)
    try:
        dest = await target(worker)
    except Exception as e:
        stats["errors"].append(f"target: {type(e).__name__}: {e}")
        return stats
    if dest is None:
        return stats
    rows = db().execute("select ref, last_id, mode, topic from sources").fetchall()
    media_topic = (topics or {}).get("media")
    media_sources = {r[0] for r in rows if r[3] == media_topic} if media_topic else set()
    for ref, last_id, mode, fixed_topic in rows:
        stats["sources"] += 1
        if budget <= 0:
            break
        if ref == "dm":
            continue
        try:
            ent = await asyncio.wait_for(resolve_source(worker, ref), 40)
        except Exception as e:
            stats["errors"].append(f"{ref}: {type(e).__name__}")
            log(f"resolve {ref} failed: {type(e).__name__}: {e}")
            continue
        title = getattr(ent, "username", None) or str(getattr(ent, "id", ref))
        try:
            msgs = await asyncio.wait_for(
                worker.get_messages(ent, limit=limit_per_source,
                                    min_id=int(last_id or 0)), 60)
        except Exception as e:
            stats["errors"].append(f"{ref}: {type(e).__name__}")
            log(f"read {ref} failed: {type(e).__name__}: {e}")
            continue
        msgs = [m for m in msgs if vfy.deliverable(m) and (m.raw_text or "").strip()]
        msgs.sort(key=lambda m: m.id)
        for msg in msgs:
            stats["read"] += 1
            keys = fingerprint_keys(msg)
            if (mode or "curated") == "all":
                if seen(keys):
                    stats["dup"] += 1
                    mark_seen(keys)
                    continue
                reply_to = fixed_topic or (topics or {}).get("class")
                try:
                    how = await repost_all(bot, worker, ent, msg, ref, title,
                                           reply_to)
                    mark_seen(keys)
                    stats["forwarded"] += 1
                    if how == "forward" or how == "bot-forward":
                        stats["posted"] += 1
                    kind = ("islamic" if reply_to == (topics or {}).get("islamic")
                            else "media" if reply_to == (topics or {}).get("media")
                            else "class")
                    log_activity(kind, title, msg.raw_text or kind_of(msg), title)
                    try:
                        await agenda_scan(
                            worker, msg.raw_text or "", ref, msg.id,
                            posted_at=(msg.date.timestamp() if msg.date else None))
                    except Exception as e:
                        log(f"agenda scan: {type(e).__name__}: {e}")
                    await asyncio.sleep(1.5)
                except Exception as e:
                    stats["errors"].append(f"{ref}/{msg.id}: {type(e).__name__}: {e}")
                continue
            if seen(keys):
                stats["dup"] += 1
                mark_seen(keys)
                continue
            body = " ".join(clean_lines(msg.raw_text or ""))
            if len(body) < 25:                # 'For you / Following' style noise
                mark_seen(keys)
                stats["skipped"] += 1
                continue
            cat, score, _ = keyword_cat(msg.raw_text or "")
            info = await analyse(msg.raw_text or "")
            keep = info.get("keep", True) and (info.get("score") or 0) >= int(SET.get("min_score") or 0) \
                and (info.get("category") != "other" or (info.get("score") or 0) > 0)
            mark_seen(keys)
            if not keep:
                stats["skipped"] += 1
                continue
            cat = info.get("category") or cat
            if cat == "media" and ref not in media_sources:
                stats["skipped"] += 1
                continue          # only the movie channels he picked, nothing else
            if recent_title_dup(info.get("title") or ""):
                stats["dup"] += 1
                continue
            link = post_link(msg, ref)
            reply_to = fixed_topic or topic_for(cat)
            try:
                how = await post_curated(worker, ent, msg, ref, title, info,
                                         link, reply_to)
                db().execute(
                    "insert into matches(cat,title,summary,source,link,ts) "
                    "values (?,?,?,?,?,?)",
                    (cat, info.get("title") or "", info.get("summary") or "",
                     title, link or "", time.time()))
                db().commit()
                log_activity("feed", f"{title} · {cat}",
                             info.get("summary") or body,
                             info.get("title") or "")
                stats["posted"] += 1
                if how.startswith("forward"):
                    stats["forwarded"] += 1
                budget -= 1
                await asyncio.sleep(2.0)
            except Exception as e:
                stats["errors"].append(f"post: {type(e).__name__}: {e}")
            if budget <= 0:
                break
        if msgs:
            db().execute("update sources set last_id=? where ref=?", (msgs[-1].id, ref))
            db().commit()
    log(f"collect done: read={stats['read']} posted={stats['posted']} "
        f"forwarded={stats['forwarded']} dup={stats['dup']} "
        f"skipped={stats['skipped']} errors={stats['errors'][:3]}")
    return stats


async def poll_loop(bot, get_worker) -> None:
    while True:
        await asyncio.sleep(max(60, int(SET.get("poll_secs") or 300)))
        worker = get_worker()
        if worker is None or not SET.get("collect_enabled"):
            continue
        try:
            stats = await collect_once(bot, worker)
            if stats["posted"] or stats["errors"]:
                log(f"collect: {stats['posted']} posted, {stats['skipped']} skipped, "
                    f"{stats['dup']} dup, errors={stats['errors'][:3]}")
        except Exception as e:
            log(f"collect failed: {type(e).__name__}: {e}")


# --------------------------------------------------------------- dm drafts ---

def dm_allowed(peer_id: int) -> bool:
    if not SET.get("dm_enabled"):
        return False
    if peer_id in (777000, 1087968824, 136817688):     # telegram / bots
        return False
    return True


def budget_left() -> bool:
    today = dt.datetime.now().date().isoformat()
    n = db().execute("select count(*) from drafts where ts >= ?",
                     (time.time() - 86400,)).fetchone()[0]
    return n < int(SET.get("daily_cap") or 25)


def recent_draft(peer_id: int) -> bool:
    cool = float(SET.get("cooldown_min") or 10) * 60
    row = db().execute("select ts from drafts where peer=? order by ts desc limit 1",
                       (str(peer_id),)).fetchone()
    return bool(row and time.time() - row[0] < cool)


def draft_text(row) -> str:
    _id, peer, name, incoming, reply, why = row
    return (f"✉️ **Draft reply** · #{_id}\n{ui.RULE}\n"
            f"👤 **From** · `{ui.clip(name or peer, 40)}`\n"
            f"💬 **They wrote**\n`{ui.clip(incoming or '(no text)', 220)}`\n"
            f"{ui.RULE}\n"
            f"📝 **Proposed reply**\n{reply[:900]}\n"
            f"{ui.RULE}\n"
            f"💡 {ui.clip(why or 'generated reply', 120)}")


def draft_buttons(_id: int):
    return [
        [Button.inline("✅ Send", f"as:ok:{_id}".encode()),
         Button.inline("✏️ Edit", f"as:ed:{_id}".encode())],
        [Button.inline("🔄 Rewrite", f"as:rw:{_id}".encode()),
         Button.inline("❌ Dismiss", f"as:no:{_id}".encode())],
        [Button.inline("⏸ Turn off drafts", b"as:off")],
    ]


async def make_reply(text: str) -> dict:
    base = {"reply": "Hi 👋 thanks for your message — I'll get back to you shortly.",
            "why": "template (no LLM key)"}
    if not llm_ready():
        return base
    system = (
        "You draft replies for the owner of this Telegram account. Reply with "
        'JSON only: {"reply": "...", "why": "one short line"}. '
        "Write as the owner, first person, warm and brief (max 3 sentences), no "
        "invented promises, no prices. If the message is a question you cannot "
        "answer, say you will check and come back. Never claim to be an AI."
    )
    profile = (SET.get("profile") or "").strip()
    user = ((f"About the owner:\n{profile[:1600]}\n\n" if profile else "")
            + f"Incoming message:\n{text[:1500]}")
    out = await llm_json(system, user, base)
    reply = (out.get("reply") or base["reply"]).strip()[:1200]
    return {"reply": reply, "why": (out.get("why") or "drafted reply")[:200]}


async def handle_dm(bot, worker, event, owners: list[int]) -> None:
    peer = event.sender_id
    if not peer or peer in owners or not event.is_private:
        return
    sender = await event.get_sender()
    if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
        return
    text = (event.raw_text or "").strip()
    if len(text) < 2:
        return
    if not dm_allowed(peer) or not budget_left() or recent_draft(peer):
        return
    info = await make_reply(text)
    name = " ".join(x for x in [getattr(sender, "first_name", ""),
                                getattr(sender, "last_name", "")] if x).strip()
    cur = db().execute(
        "insert into drafts(peer, user_name, incoming, reply, why, ts) "
        "values (?,?,?,?,?,?)",
        (str(peer), name or str(peer), text[:2000], info["reply"], info["why"],
         time.time()))
    db().commit()
    _id = cur.lastrowid
    log_activity("dm", name or str(peer),
                 f"“{text[:320]}” → {info['reply'][:320]}",
                 name or str(peer))
    await post_inbox(worker, _id)
    await refresh_summary(worker)
    card = draft_text((_id, str(peer), name or str(peer), text[:2000],
                       info["reply"], info["why"]))
    for owner in owners:
        try:
            sent = await bot.send_message(owner, card, buttons=draft_buttons(_id))
            db().execute("update drafts set msg_id=? where id=?", (sent.id, _id))
            db().commit()
            break
        except Exception as e:
            log(f"draft delivery failed: {type(e).__name__}: {e}")
    if SET.get("dm_mode") == "auto":
        await send_draft(bot, worker, owners[0], _id)


async def send_draft(bot, worker, owner_id: int, _id: int) -> str:
    row = db().execute("select peer, reply, status from drafts where id=?",
                       (_id,)).fetchone()
    if not row:
        return "that draft is gone"
    peer, reply, status = row
    if status != "open":
        return f"already {status}"
    try:
        ref = int(peer) if str(peer).lstrip("-").isdigit() else peer
        try:
            ent = await worker.get_entity(ref)
        except ValueError:
            await warm_entities(worker)
            ent = await worker.get_entity(ref)
        await worker.send_message(ent, reply)
    except Exception as e:
        log(f"send failed: {type(e).__name__}: {e}")
        return f"{type(e).__name__}: {e}"
    db().execute("update drafts set status='sent' where id=?", (_id,))
    db().commit()
    log_activity("sent", str(peer), reply)
    await update_inbox(worker, _id)
    await refresh_summary(worker)
    return ""


async def rewrite_draft(_id: int) -> str:
    row = db().execute("select incoming, peer from drafts where id=?", (_id,)).fetchone()
    if not row:
        return "missing"
    info = await make_reply(row[0])
    db().execute("update drafts set reply=?, why=? where id=?",
                 (info["reply"], info["why"], _id))
    db().commit()
    return info["reply"]


def resolve_alias(cat: str) -> str:
    """Follow merged-topic aliases, e.g. ml -> ai, dl -> ai, campus -> class."""
    alias = SET.get("topic_alias") or {}
    seen_cats = set()
    while cat in alias and cat not in seen_cats:
        seen_cats.add(cat)
        cat = alias[cat]
    return cat


def topic_for(cat: str):
    return (SET.get("topics") or {}).get(resolve_alias(cat))


STATUS_ICON = {"open": "🕓 waiting", "sent": "✅ replied",
               "dismissed": "🚫 dismissed"}


def inbox_text(_id: int) -> str:
    row = db().execute(
        "select peer, user_name, incoming, reply, why, status, ts from drafts "
        "where id=?", (_id,)).fetchone()
    if not row:
        return ""
    peer, name, incoming, reply, why, status, ts = row
    when = dt.datetime.fromtimestamp(ts or time.time()).strftime("%b %d · %H:%M")
    state = STATUS_ICON.get(status, status or "open")
    rows = [
        ui.field("👤", "From", f"{ui.clip(name or peer, 30)} · `{peer}`"),
        ui.field("🕒", "When", when),
        f"**They wrote**\n{ui.clip(incoming or '(no text)', 500)}",
        f"**{'Your reply' if status == 'sent' else 'Reply'}**\n"
        f"{ui.clip(reply or '—', 600)}",
    ]
    return ui.card(f"✉️ DM #{_id} · {state}", rows, ui.clip(why or "", 120))


def inbox_summary_text() -> str:
    since = time.time() - 86400
    counts = dict(db().execute(
        "select status, count(*) from drafts where ts >= ? group by status",
        (since,)).fetchall())
    total = sum(counts.values())
    latest = db().execute(
        "select id, user_name, incoming, status from drafts order by ts desc limit 8"
    ).fetchall()
    rows = [ui.field("📨", "Last 24h",
                     f"{total} DM{'s' if total != 1 else ''} · "
                     f"✅ {counts.get('sent', 0)} · 🕓 {counts.get('open', 0)} · "
                     f"🚫 {counts.get('dismissed', 0)}")]
    if latest:
        rows.append("**Latest conversations**")
        for _id, name, incoming, status in latest:
            mark = {"sent": "✅", "open": "🕓", "dismissed": "🚫"}.get(status, "•")
            snippet = (incoming or "").replace("\n", " ").strip()
            rows.append(f"{mark} `#{_id}` **{ui.clip(name or '', 22)}** — "
                        f"{ui.clip(snippet, 64)}")
    else:
        rows.append("No DMs yet — new messages will appear here.")
    return ui.card("📊 DM summary", rows,
                   "Auto-updates · `/digest` shows the full picture in DM.")


async def post_inbox(worker, _id: int) -> None:
    """Mirror a DM (sender, message, drafted reply) into the inbox topic."""
    if worker is None or not topic_for("inbox"):
        return
    try:
        dest = await target(worker)
        if dest is None:
            return
        m = await worker.send_message(dest, inbox_text(_id),
                                      reply_to=topic_for("inbox"),
                                      link_preview=False)
        db().execute("update drafts set inbox_msg_id=? where id=?", (m.id, _id))
        db().commit()
    except Exception as e:
        log(f"inbox post failed: {type(e).__name__}: {e}")


async def update_inbox(worker, _id: int) -> None:
    row = db().execute("select inbox_msg_id from drafts where id=?", (_id,)).fetchone()
    if worker is None or not row or not row[0]:
        return
    try:
        dest = await target(worker)
        if dest is None:
            return
        await worker.edit_message(dest, row[0], inbox_text(_id),
                                  link_preview=False)
    except Exception as e:
        if type(e).__name__ != "MessageNotModifiedError":
            log(f"inbox edit failed: {type(e).__name__}: {e}")


async def backfill_activity() -> None:
    """Seed the journal from matches, drafts and agenda already on disk."""
    try:
        if db().execute("select count(*) from activity").fetchone()[0] > 0:
            return
        n = 0
        for ts, cat, title, summary, source in db().execute(
                "select ts, cat, title, summary, source from matches "
                "order by ts"):
            log_activity("feed", f"{source or ''} · {cat or ''}",
                         summary or title or "", title or "", ts=ts)
            n += 1
        for ts, peer, name, incoming, reply, status in db().execute(
                "select ts, peer, user_name, incoming, reply, status from drafts"):
            log_activity("dm", name or str(peer),
                         f"“{(incoming or '')[:320]}” → {(reply or '')[:320]}",
                         name or str(peer), ts=ts)
            if status == "sent":
                log_activity("sent", str(peer), reply or "", ts=ts)
            n += 1
        for ts, kind, course, title, date, tm in db().execute(
                "select ts, kind, course, title, date, time from agenda"):
            log_activity("schedule", course or "class",
                         f"{title or kind} · {date or ''} {tm or ''}".strip(),
                         title or kind, ts=ts)
            n += 1
        db().commit()
        if n:
            log(f"journal seeded with {n} past events")
    except Exception as e:
        log(f"journal seed: {type(e).__name__}: {e}")


async def backfill_inbox(worker, limit: int = 12) -> None:
    """Mirror older drafts that were stored before the inbox topic existed."""
    if worker is None or not topic_for("inbox") or meta_get("inbox_backfilled"):
        return
    rows = db().execute(
        "select id from drafts where inbox_msg_id is null order by ts asc limit ?",
        (limit,)).fetchall()
    for (_id,) in rows:
        await post_inbox(worker, _id)
    meta_set("inbox_backfilled", 1)
    await refresh_summary(worker)
    if rows:
        log(f"inbox backfilled {len(rows)} draft(s)")


async def refresh_summary(worker) -> None:
    """Keep one pinned summary message up to date inside the inbox topic."""
    if worker is None or not topic_for("inbox"):
        return
    try:
        dest = await target(worker)
        if dest is None:
            return
        mid = meta_get("inbox_summary_id")
        text = inbox_summary_text()
        if mid and str(mid) not in ("None", "0", ""):
            try:
                await worker.edit_message(dest, int(mid), text, link_preview=False)
                return
            except Exception as e:
                if type(e).__name__ == "MessageNotModifiedError":
                    return                       # already up to date
                log(f"summary edit failed: {type(e).__name__}: {e}")
        m = await worker.send_message(dest, text, reply_to=topic_for("inbox"),
                                      link_preview=False)
        meta_set("inbox_summary_id", m.id)
        try:
            await worker.pin_message(dest, m.id)
        except Exception:
            pass
    except Exception as e:
        log(f"summary failed: {type(e).__name__}: {e}")


# ------------------------------------------------------------ bot commands ---

def status_card() -> str:
    rows = [
        ui.field("✉️", "DM drafts", "ON" if SET.get("dm_enabled") else "OFF"),
        ui.field("🚦", "DM mode", SET.get("dm_mode", "draft")),
        ui.field("⏱", "Cooldown", f"{SET.get('cooldown_min')} min · "
                                  f"{SET.get('daily_cap')} per day"),
        ui.field("📡", "Feed", "ON" if SET.get("collect_enabled") else "OFF"),
        ui.field("🎯", "Destination", SET.get("target_chat") or "not set"),
        ui.field("🧩", "Topics ready", str(len(SET.get("topics") or {}))),
        ui.field("🧵", "Topics", " · ".join(
            f"{CAT_LABEL.get(k, k)}" for k, v in (SET.get("topics") or {}).items()
            if k not in (SET.get("topic_alias") or {})) or "auto"),
        ui.field("📚", "Sources", str(len(SET.get("sources") or []))),
        ui.field("🧠", "Summary", "LLM" if llm_ready() else "local rules"),
        ui.field("🗓", "Agenda", f"{len(agenda_between(8))} upcoming"),
        ui.field("☀️", "Briefs", f"{SET.get('morning_hour', 7)}:00 · "
                                 f"{SET.get('evening_hour', 21)}:00"),
        ui.field("💬", "Chat", "ON" if SET.get("chat_enabled", True) else "OFF"),
        ui.field("🕒", "Every", f"{SET.get('poll_secs')} s"),
    ]
    return ui.card("🤖 **Assistant**", rows,
                   "`/ai on` drafts · `/ai off` stops · `/sources` · `/prefs` · "
                   "`/feed on` · `/digest`")


def kb_status():
    dm = bool(SET.get("dm_enabled"))
    feed = bool(SET.get("collect_enabled"))
    return [
        [Button.inline(f"✉️ Drafts: {'ON' if dm else 'OFF'}", b"as:dm"),
         Button.inline(f"📡 Feed: {'ON' if feed else 'OFF'}", b"as:feed")],
        [Button.inline("🧵 Create topics", b"as:topics"),
         Button.inline("📊 Digest", b"as:digest")],
        [Button.inline("🏠 Menu", b"menu:home")],
    ]


def prefs_card() -> str:
    rows = []
    for cat in CATS:
        words = (SET.get("prefs") or {}).get(cat) or []
        rows.append(f"{CAT_LABEL[cat]} · {', '.join(words[:6]) or '—'}")
    rows.append(f"🚫 noise · {', '.join((SET.get('prefs') or {}).get('noise', [])[:6])}")
    return ui.card("🎚 **Preferences**", rows,
                   "Send `/prefs add <category> word1, word2` or "
                   "`/prefs remove <category> word`.")


def sources_card() -> str:
    rows = db().execute("select ref, last_id, title, mode, topic from sources "
                        "order by added").fetchall()
    if not rows:
        return ui.card("📚 **Sources**", ["Nothing yet."],
                       "`/sources add @channel` · `/sources add -100… all` for a "
                       "class group that should post everything.")
    out = []
    for ref, last_id, title, mode, topic in rows:
        mode = mode or "curated"
        where = f"topic {topic}" if topic else ("class topic" if mode == "all"
                                                else "auto topic")
        out.append(f"• `{ref}` · {mode} · {where}"
                   + (f" · up to `{last_id}`" if last_id else " · new"))
    return ui.card("📚 **Sources**", out,
                   "`add <ref> [all|curated] [topic]` · `remove <ref>` · "
                   "`mode <ref> all|curated`")


def digest_text() -> str:
    since = time.time() - 86400
    rows = db().execute(
        "select count(*), sum(status='sent'), sum(status='open') from drafts "
        "where ts >= ?", (since,)).fetchone()
    total = db().execute("select count(*) from seen where ts >= ?",
                         (since,)).fetchone()[0]
    return ui.card("📊 **Last 24 hours**", [
        ui.field("📨", "Drafts", f"{rows[0] or 0} · sent {rows[1] or 0} · "
                                f"open {rows[2] or 0}"),
        ui.field("🗂", "Posts seen", str(total)),
        ui.field("📡", "Sources", str(len(SET.get("sources") or []))),
        ui.field("🎯", "Destination", SET.get("target_chat") or "not set"),
        ui.field("📥", "Inbox", "mirrored in the 📥 inbox topic"
                 if topic_for("inbox") else "not set"),
    ], "`/ai` opens the assistant card.")


async def command(event, cmd: str, args: list[str]) -> bool:
    """Handle /ai, /feed, /sources, /prefs, /digest. True = handled."""
    bot = event.client
    uid = event.sender_id

    if cmd in ("/ai", "/assistant"):
        if args and args[0] in ("on", "off"):
            SET["dm_enabled"] = args[0] == "on"
            save()
            await event.respond(status_card(), buttons=kb_status())
            return True
        if args and args[0] == "auto":
            SET["dm_mode"] = "auto" if SET.get("dm_enabled") else "draft"
            SET["dm_enabled"] = True
            save()
            await event.respond(status_card(), buttons=kb_status())
            return True
        await event.respond(status_card(), buttons=kb_status())
        return True

    if cmd == "/feed":
        worker = WORKER[0]
        sub = args[0].lower() if args else ""
        if sub in ("on", "off"):
            SET["collect_enabled"] = sub == "on"
            save()
            if SET["collect_enabled"] and worker is not None:
                asyncio.create_task(run_now(bot, worker, uid))
        elif sub == "target" and len(args) > 1:
            SET["target_chat"] = args[1]
            SET["topics"] = {}
            _TARGET[0] = None
            save()
            topics = await ensure_topics(WORKER[0] or bot)
            if topics:
                await event.respond(f"🎯 Destination set to `{args[1]}` with "
                                    f"{len(topics)} topic(s).")
            else:
                await event.respond(
                    ui.error_card("Cannot create topics", f"`{args[1]}`",
                                  "Add the bot to that forum group as admin with "
                                  "**Manage Topics**, then run `/feed target` again."))
        elif sub == "topic" and len(args) > 2 and args[1] in CATS:
            SET.setdefault("topics", {})[args[1]] = int(args[2])
            save()
        elif sub == "every" and len(args) > 1 and args[1].isdigit():
            SET["poll_secs"] = max(60, int(args[1]))
            save()
        elif sub == "now":
            if SET.get("collect_enabled") and worker is not None:
                asyncio.create_task(run_now(bot, worker, uid))
            else:
                await event.respond("Turn the feed on first: `/feed on`")
                return True
        await event.respond(status_card(), buttons=kb_status())
        return True

    if cmd == "/sources":
        if not args or args[0] in ("list", "ls"):
            await event.respond(sources_card())
            return True
        action, ref = args[0], (args[1] if len(args) > 1 else "")
        rest = [a.lower() for a in args[2:]]
        mode = next((m for m in rest if m in ("all", "curated")), None)
        topic = next((int(x) for x in rest if x.isdigit()), None)
        if action == "add" and ref:
            db().execute("insert or ignore into sources(ref, added) values (?,?)",
                         (ref, time.time()))
            if mode:
                db().execute("update sources set mode=? where ref=?", (mode, ref))
            if topic:
                db().execute("update sources set topic=? where ref=?", (topic, ref))
            db().commit()
            SET["sources"] = [r[0] for r in db().execute("select ref from sources")]
            save()
            if mode == "all":
                topics = await ensure_topics(WORKER[0] or bot)
                if topics and not topic:
                    db().execute("update sources set topic=? where ref=?",
                                 (topics.get("class"), ref))
                    db().commit()
            await event.respond(sources_card())
            return True
        if action == "mode" and ref and mode:
            db().execute("update sources set mode=? where ref=?", (mode, ref))
            db().commit()
            await event.respond(sources_card())
            return True
        if action == "remove" and ref:
            db().execute("delete from sources where ref=?", (ref,))
            db().commit()
            SET["sources"] = [r[0] for r in db().execute("select ref from sources")]
            save()
            await event.respond(sources_card())
            return True
        await event.respond(sources_card())
        return True

    if cmd == "/prefs":
        if len(args) >= 3 and args[0] in ("add", "remove"):
            cat = args[1].lower()
            words = [w.strip().lower() for w in " ".join(args[2:]).split(",")
                     if w.strip() and cat in CATS + ["noise"]]
            prefs = SET.setdefault("prefs", json.loads(json.dumps(DEFAULT_PREFS)))
            target = prefs.setdefault(cat, [])
            if args[0] == "add":
                target.extend([w for w in words if w not in target])
            else:
                prefs[cat] = [w for w in target if w not in words]
            save()
        await event.respond(prefs_card())
        return True

    if cmd == "/digest":
        await event.respond(digest_text())
        return True

    if cmd == "/style":
        await event.respond(style_card(), buttons=style_buttons())
        return True

    if cmd == "/schedule":
        off = 1 if (args and args[0].lower() in ("tomorrow", "tmrw", "1")) else 0
        await event.respond(
            schedule_card(dt.date.today() + dt.timedelta(days=off)),
            buttons=ask_back_buttons())
        return True

    if cmd == "/drafts":
        await event.respond(drafts_card(), buttons=drafts_buttons())
        return True

    if cmd == "/today":
        await event.respond(day_card(0))
        return True

    if cmd == "/yesterday":
        await event.respond(day_card(1))
        return True

    if cmd == "/history":
        await event.respond(history_card())
        return True

    if cmd == "/memory":
        await event.respond(memory_card(), buttons=memory_buttons())
        return True

    if cmd == "/remember":
        fact = " ".join(args).strip()
        if not fact:
            await event.respond(ui.card("🧠 **Remember**", [
                "Send `/remember <fact>` and I keep it in mind.",
                "Example: `/remember I prefer remote ML internships in Europe`",
            ], "It shapes my answers, drafted replies and daily briefs."))
            return True
        added = memory_add(fact)
        await event.respond(ui.card(
            "🧠 **Saved**" if added else "🧠 **Already known**",
            [f"• {ui.clip(fact, 180)}"],
            "Use `/memory` to review or `/forget <text>` to remove."))
        return True

    if cmd == "/forget":
        what = " ".join(args).strip()
        if not what:
            await event.respond("Use `/forget <text>` or `/forget all`.",
                                buttons=memory_buttons())
            return True
        if what.lower() == "all":
            n = db().execute("delete from memory").rowcount
        else:
            n = db().execute("delete from memory where text like ?",
                             (f"%{what[:120]}%",)).rowcount
        db().commit()
        await event.respond(ui.card("🧠 **Forgotten**",
                                    [f"Removed {n} item(s)."],
                                    "`/memory` shows what is left."))
        return True

    if cmd == "/reset":
        await event.respond(
            ui.card("🔄 **Reset conversation**", [
                "This clears our chat history. Memories, schedule, drafts and "
                "the feed are untouched."]),
            buttons=[[Button.inline("✅ Clear history", b"sty:resetok")],
                     [Button.inline("✖️ Cancel", b"menu:home")]])
        return True

    return False


async def run_now(bot, worker, owner_id: int) -> None:
    note = None
    try:
        note = await bot.send_message(owner_id, "📡 **Reading your sources…**")
        stats = await asyncio.wait_for(collect_once(bot, worker), 180)
        rows = [
            ui.field("📚", "Sources", str(stats["sources"])),
            ui.field("📥", "Read", str(stats["read"])),
            ui.field("📤", "Posted", str(stats["posted"])),
            ui.field("🧹", "Duplicates", str(stats["dup"])),
            ui.field("🚫", "Skipped", str(stats["skipped"])),
        ]
        if stats["errors"]:
            rows.append(ui.field("⚠️", "Errors", "; ".join(stats["errors"][:3])))
        await note.edit(ui.card("📡 **Feed run**", rows,
                                "Matches land in their topic."))
    except Exception as e:
        log(f"run_now failed: {type(e).__name__}: {e}")
        try:
            await note.edit(ui.error_card("Feed run failed",
                                          f"{type(e).__name__}: {e}",
                                          "Check that the account can read the "
                                          "source and the group."))
        except Exception:
            pass


# ---------------------------------------------------------------- agenda -----

AGENDA_RE = re.compile(
    r"\b(no class|classes?|lecture|exam|test|quiz|mid[- ]?term|mid[- ]?exam|"
    r"final|assign(?:ment)?s?|submit|submission|deadline|due|schedule|"
    r"timetable|cancell?ed|postponed?|room|lab|holiday|makeup|presentation|"
    r"project|credit hours?|registration)\b", re.I)

KIND_ICON = {"class": "📘", "exam": "📝", "midterm": "📝", "quiz": "❓",
             "assignment": "📌", "deadline": "⏰", "event": "📅",
             "cancel": "🚫"}


def agenda_between(days: int = 8):
    today = dt.date.today()
    end = today + dt.timedelta(days=days)
    return db().execute(
        "select kind, course, title, date, time, note from agenda "
        "where date >= ? and date <= ? and status='active' "
        "order by date, time", (today.isoformat(), end.isoformat())).fetchall()


def agenda_line(kind, course, title, tm, note) -> str:
    icon = KIND_ICON.get(kind, "•")
    bits = " · ".join(x for x in (tm, course) if x)
    out = f"{icon} **{ui.clip(title or kind, 52)}**"
    if bits:
        out += f"\n   `{bits}`"
    if note:
        out += f" — {ui.clip(note, 90)}"
    return out


def agenda_on(day: dt.date):
    return db().execute(
        "select kind, course, title, time, note from agenda "
        "where date=? and status='active' order by time, kind",
        (day.isoformat(),)).fetchall()


DAY_WORDS = (("day after tomorrow", 2), ("tomorrow", 1), ("tmrw", 1),
             ("tonight", 0), ("today", 0), ("yesterday", -1))
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday",
            "saturday", "sunday")


def parse_day(low: str) -> dt.date:
    """Turn 'today', 'tomorrow', 'next friday' into a date. Default: today."""
    for word, off in DAY_WORDS:
        if re.search(rf"\b{word}\b", low):
            return dt.date.today() + dt.timedelta(days=off)
    for i, name in enumerate(WEEKDAYS):
        if re.search(rf"\b{name}\b", low):
            today = dt.date.today()
            delta = (i - today.weekday()) % 7
            if delta == 0 and "next" in low:
                delta = 7
            return today + dt.timedelta(days=delta)
    return dt.date.today()


def day_label(day: dt.date) -> str:
    today = dt.date.today()
    if day == today:
        return "today"
    if day == today + dt.timedelta(days=1):
        return "tomorrow"
    if day == today - dt.timedelta(days=1):
        return "yesterday"
    return day.strftime("%A %d %b")


def schedule_card(day: dt.date, focus_class: bool = False) -> str:
    """A plain, deterministic answer from the agenda table (no LLM)."""
    label = day_label(day)
    rows = agenda_on(day)
    cancels = [r for r in rows if r[0] == "cancel"]
    items = [r for r in rows if r[0] != "cancel"]
    lines = []
    for kind, course, title, tm, note in items:
        icon = KIND_ICON.get(kind, "•")
        head = f"{icon} **{ui.clip(title or kind, 60)}**"
        bits = " · ".join(x for x in (tm, course) if x)
        if bits:
            head += f"\n   `{bits}`"
        if note:
            head += f"\n   {ui.clip(note, 160)}"
        lines.append(head)
    for _kind, _course, title, _tm, note in cancels:
        head = f"🚫 **{ui.clip(title or 'Cancellation', 60)}**"
        if note:
            head += f"\n   {ui.clip(note, 180)}"
        lines.append(head)
    classes = [r for r in items if r[0] == "class"]
    if focus_class:
        if cancels and not classes:
            head = f"🚫 **No class {label}**"
        elif classes:
            head = f"📚 **Class {label}**"
        else:
            head = f"📚 **Class {label}?**"
    else:
        head = f"🗓 **{label.title()}**"
    if not lines:
        if focus_class:
            lines = [f"I have no class notice for {label}.",
                     "Nothing was posted saying class is cancelled, moved or "
                     "extra. If a teacher posts a change, I will record it "
                     "and answer from that."]
        else:
            lines = [f"Nothing on the schedule for {label}.",
                     "No class, exam or deadline was posted for that day."]
    elif focus_class and cancels and not classes:
        lines.append("So: **no class** — the notice above is the reason.")
    return ui.card(head, lines,
                   f"{day:%a %d %b} · from your class channels · ask anytime")


def weekly_text() -> str:
    rows = agenda_between(8)
    if not rows:
        return ui.card("🗓 **This week**", [
            "Nothing scheduled yet.",
            "As soon as your class groups post exams, assignments, deadlines "
            "or changes, they appear here automatically.",
        ], "Pinned · updates itself")
    by_day = {}
    for kind, course, title, date, tm, note in rows:
        by_day.setdefault(date, []).append((kind, course, title, tm, note))
    lines = []
    for date in sorted(by_day):
        d = dt.date.fromisoformat(date)
        lines.append(f"**{d.strftime('%a %d %b')}**")
        for kind, course, title, tm, note in by_day[date]:
            lines.append(agenda_line(kind, course, title, tm, note))
    return ui.card("🗓 **This week**", lines, "Pinned · updates itself")


async def refresh_week(worker) -> None:
    if worker is None or not topic_for("class"):
        return
    try:
        dest = await target(worker)
        if dest is None:
            return
        text = weekly_text()
        mid = meta_get("week_card_id")
        if mid and str(mid) not in ("None", "", "0"):
            try:
                await worker.edit_message(dest, int(mid), text, link_preview=False)
                return
            except Exception as e:
                if type(e).__name__ == "MessageNotModifiedError":
                    return
        m = await worker.send_message(dest, text, reply_to=topic_for("class"),
                                      link_preview=False)
        meta_set("week_card_id", m.id)
        try:
            await worker.pin_message(dest, m.id)
        except Exception:
            pass
    except Exception as e:
        log(f"week card: {type(e).__name__}: {e}")


CANCEL_RE = re.compile(
    r"(\bno\s+(?:class|classes|lecture|lectures|session|sessions)\b|"
    r"\b(?:class(?:es)?|lecture(?:s)?|session(?:s)?)\s+(?:is|are|will be)\s+"
    r"(?:cancell?ed|off|suspended|postponed|moved)\b|"
    r"\b(?:class(?:es)?|lecture(?:s)?)\s+(?:cancell?ed|postponed|suspend)\b|"
    r"\bthere\s+(?:is|will be)\s+no\s+(?:class|lecture)\b)",
    re.I)


def detect_cancel(text: str, base: dt.datetime) -> list[dict]:
    """Offline safety net for 'no class tomorrow' style notices."""
    t = " ".join((text or "").split())
    if not CANCEL_RE.search(t):
        return []
    low = t.lower()
    day = base.date()
    if "day after tomorrow" in low:
        day += dt.timedelta(days=2)
    elif re.search(r"\btomorrow\b", low):
        day += dt.timedelta(days=1)
    elif not re.search(r"\btoday\b", low):
        for i, name in enumerate(WEEKDAYS):
            if name in low:
                delta = (i - base.weekday()) % 7
                if delta == 0 and "next" in low:
                    delta = 7
                day += dt.timedelta(days=delta)
                break
    kind_word = ("exam" if re.search(r"\bexams?\b", low)
                 else "quiz" if "quiz" in low
                 else "lab" if re.search(r"\blabs?\b", low)
                 else "class")
    course = ""
    m = re.search(r"\b([A-Za-z]{2,5}\s?\d{3})\b", t)
    if m:
        course = m.group(1).upper()
    title = f"No {kind_word}" + (f" — {course}" if course else "")
    return [{"kind": "cancel", "date": day.isoformat(), "course": course,
             "title": title, "time": "", "note": ui.clip(t, 180)}]


def record_cancel(source: str, msg_id: int, course: str, title: str,
                  date: str, tm: str, note: str) -> None:
    """Mark matching items cancelled and keep the notice itself."""
    clauses = ["date=?", "status='active'",
               "kind in ('class','exam','midterm','quiz','assignment',"
               "'deadline','event')"]
    args = [date]
    if course:
        clauses.append("lower(course)=lower(?)")
        args.append(course)
    elif norm(title):
        clauses.append("(lower(title) like ? or lower(note) like ?)")
        args.extend([f"%{title.lower()}%", f"%{title.lower()}%"])
    else:
        clauses.append("kind='class'")
    db().execute("update agenda set status='cancelled', ts=? where "
                 + " and ".join(clauses), [time.time()] + args)
    notice = title or (f"No {course}" if course else "Cancellation")
    key = "cancel|" + date + "|" + norm(notice)[:40]
    db().execute(
        "insert into agenda(key,kind,course,title,date,time,note,status,"
        "source,msg_id,ts) values (?,?,?,?,?,?,?,?,?,?,?) "
        "on conflict(key) do update set note=excluded.note, "
        "time=excluded.time, ts=excluded.ts",
        (key, "cancel", course, notice, date, tm, note or notice, "active",
         source, msg_id, time.time()))


async def agenda_scan(worker, text: str, source: str, msg_id: int,
                      quiet: bool = False, posted_at: float | None = None) -> None:
    """Read a class post, remember schedule facts, announce changes.

    `posted_at` is the original message time. Relative words like "tomorrow"
    must be resolved against when the post was written, not when we read it.
    """
    if not AGENDA_RE.search(text or ""):
        return
    now = (dt.datetime.fromtimestamp(posted_at) if posted_at
           else dt.datetime.now())
    out = {}
    changes = []

    # 1. always run the offline notice parser, even if the LLM is down
    for c in detect_cancel(text or "", now):
        record_cancel(source, msg_id, c["course"], c["title"], c["date"],
                      c["time"], c["note"])
        changes.append(c)

    # 2. let the LLM add exams, deadlines, rooms and other schedule facts
    if llm_ready():
        system = (
            "You extract academic schedule facts from a university class post. "
            f"Today is {now:%Y-%m-%d} ({now:%A}), local time {now:%H:%M}. "
            "Resolve relative dates (tomorrow, next Thursday) to YYYY-MM-DD. "
            'Reply JSON only: {"items":[{"kind":"class|exam|midterm|quiz|assignment|'
            'deadline|event|cancel","course":"","title":"short","date":"YYYY-MM-DD",'
            '"time":"HH:MM","note":"room/instructions/change","status":"active|cancelled"}],'
            '"summary":"one plain sentence"}. '
            'Use kind "cancel" when a class or exam is cancelled, moved or replaced. '
            "Only include schedule, exam, assignment, deadline, room or change facts. "
            'If there are none, return {"items":[]}.'
        )
        out = await llm_json(system, (text or "")[:3000], {"items": []})
        items = out.get("items") or []
        for it in (items[:8] if isinstance(items, list) else []):
            if not isinstance(it, dict):
                continue
            kind = str(it.get("kind") or "event").lower()[:20]
            date = str(it.get("date") or "").strip()[:10]
            title = str(it.get("title") or "").strip()[:120]
            course = str(it.get("course") or "").strip()[:80]
            tm = str(it.get("time") or "").strip()[:8]
            note = str(it.get("note") or "").strip()[:200]
            if kind == "cancel":
                if not date:
                    continue
                record_cancel(source, msg_id, course, title, date, tm, note)
                changes.append({"kind": "cancel", "date": date, "course": course,
                                "title": title or "Cancellation", "time": tm,
                                "note": note})
                continue
            status = ("cancelled"
                      if str(it.get("status", "")).lower() == "cancelled"
                      else "active")
            if not (date or title):
                continue
            key = "|".join([kind, date, norm(course), norm(title)[:40]])
            row = db().execute("select status from agenda where key=?",
                               (key,)).fetchone()
            db().execute(
                "insert into agenda(key,kind,course,title,date,time,note,status,"
                "source,msg_id,ts) values (?,?,?,?,?,?,?,?,?,?,?) "
                "on conflict(key) do update set note=excluded.note, "
                "status=excluded.status, time=excluded.time, ts=excluded.ts",
                (key, kind, course, title, date, tm, note, status, source,
                 msg_id, time.time()))
            if row is None or row[0] != status:
                changes.append({"kind": kind, "date": date, "course": course,
                                "title": title, "time": tm, "note": note})

    db().commit()
    # one line per real change, even if both parsers found the same notice
    seen_changes = set()
    unique = []
    for c in changes:
        k = (c["kind"], c["date"], norm(c.get("title") or "")[:50])
        if k in seen_changes:
            continue
        seen_changes.add(k)
        unique.append(c)
    changes = unique
    if not changes or quiet:
        return
    dest = await target(worker)
    if dest is not None:
        rows = []
        for c in changes[:5]:
            bits = " · ".join(x for x in (c["date"], c["time"], c["course"]) if x)
            rows.append(f"{KIND_ICON.get(c['kind'], '•')} "
                        f"**{ui.clip(c['title'], 60)}**"
                        + (f"\n`{bits}`" if bits else "")
                        + (f"\n{c['note']}" if c["note"] else ""))
        text = ui.card("🔔 **Schedule update**", rows,
                       ui.clip(out.get("summary") or "", 160))
        try:
            await worker.send_message(dest, text, reply_to=topic_for("class"),
                                      link_preview=False)
        except Exception as e:
            log(f"agenda notice: {type(e).__name__}: {e}")
        await refresh_week(worker)
    log_activity("schedule", source,
                 out.get("summary") or "; ".join(
                     ui.clip(c.get("title") or "", 80) for c in changes[:5]))
    log(f"agenda: {len(changes)} change(s) from {source}/{msg_id}")


# ------------------------------------------------------------- daily briefs --

def recent_matches(hours: int = 36, limit: int = 12):
    return db().execute(
        "select cat, title, summary, source, link, ts from matches "
        "where ts >= ? order by ts desc limit ?",
        (time.time() - hours * 3600, limit)).fetchall()


async def morning_brief(worker, bot=None, owner=None) -> None:
    if worker is None:
        return
    dest = await target(worker)
    if dest is None:
        return
    upcoming = agenda_between(3)
    matches = recent_matches(36, 12)
    open_drafts = db().execute("select count(*) from drafts where status='open'"
                               ).fetchone()[0]
    ag_txt = "\n".join(f"- {d} {tm} {k}: {c} {t} {n}".strip()
                        for k, c, t, d, tm, n in upcoming[:10]) or "none"
    mat_txt = "\n".join(f"- [{c}] {t} ({s})" for c, t, su, s, l, ts in matches) or "none"
    system = (
        "You write Hayredin's short morning brief. Be concrete and calm. "
        'Reply JSON only: {"headline":"max 60 chars","focus":"one sentence",'
        '"items":[{"title":"","why":""}],"deadline":""}. '
        "Use 2-3 items chosen only from the schedule and matches below. "
        "Never invent dates, deadlines or events."
    )
    user = (f"Profile:\n{SET.get('profile') or ''}\n\n"
            f"Upcoming schedule:\n{ag_txt}\n\nRecent matches:\n{mat_txt}\n\n"
            f"Open drafted replies: {open_drafts}")
    out = await llm_json(system, user, {})
    items = out.get("items") or []
    if not isinstance(items, list) or not items:
        items = [{"title": t, "why": f"{c} · {s}"}
                 for c, t, su, s, l, ts in matches[:3]]
    rows = []
    if out.get("focus"):
        rows.append(out["focus"])
    for it in items[:3]:
        if isinstance(it, dict):
            rows.append(f"• **{ui.clip(it.get('title') or '', 70)}** — "
                        f"{ui.clip(it.get('why') or '', 90)}")
    if upcoming:
        rows.append("**Coming up**")
        rows.extend(agenda_line(k, c, t, tm, n)
                    for k, c, t, d, tm, n in upcoming[:4])
    if out.get("deadline"):
        rows.append(f"⏰ {ui.clip(out['deadline'], 120)}")
    if not rows:
        rows.append("Nothing urgent today — a good day to study or apply.")
    card = ui.card(f"☀️ **{ui.clip(out.get('headline') or 'Good morning', 70)}**",
                   rows, "Daily brief · `/digest` for stats · ask me anything")
    try:
        await worker.send_message(dest, card, reply_to=topic_for("recommend"),
                                  link_preview=False)
    except Exception as e:
        log(f"morning post: {type(e).__name__}: {e}")
    if bot is not None and owner:
        try:
            await bot.send_message(owner, card)
        except Exception:
            pass
    log("morning brief posted")


async def evening_brief(worker, bot=None, owner=None) -> None:
    if worker is None:
        return
    dest = await target(worker)
    if dest is None:
        return
    today = dt.date.today()
    tom = (today + dt.timedelta(days=1)).isoformat()
    today_rows = db().execute(
        "select kind, course, title, time, note from agenda where date=? "
        "and status='active'", (today.isoformat(),)).fetchall()
    tom_rows = db().execute(
        "select kind, course, title, time, note from agenda where date=? "
        "and status='active'", (tom,)).fetchall()
    counts = dict(db().execute(
        "select cat, count(*) from matches where ts >= ? group by cat",
        (time.time() - 86400,)).fetchall())
    pending = db().execute("select count(*) from drafts where status='open'"
                           ).fetchone()[0]
    mat_txt = "\n".join(f"- [{c}] {t}" for c, t, su, s, l, ts in recent_matches(24, 8)) or "none"
    system = (
        "You write Hayredin's evening wrap-up. Warm, brief, no hype. "
        'Reply JSON only: {"headline":"max 55 chars","body":"2 short sentences",'
        '"tomorrow":"one sentence","tip":"one short practical suggestion"}.'
    )
    user = (f"Today: {today:%A %d %b}.\nMatches today by category: "
            f"{json.dumps(counts)}.\nPosts:\n{mat_txt}\n"
            f"Pending drafted replies: {pending}.\n"
            f"Tomorrow:\n" + ("\n".join(
                f"- {k}: {c} {t} {tm} {n}".strip() for k, c, t, tm, n in tom_rows)
                or "nothing scheduled"))
    out = await llm_json(system, user, {})
    rows = []
    if out.get("body"):
        rows.append(out["body"])
    if counts:
        rows.append(" · ".join(f"{CAT_LABEL.get(k, k)} {v}" for k, v in counts.items()))
    if pending:
        rows.append(f"🕓 {pending} drafted reply(ies) waiting for you.")
    rows.append("**Tomorrow**")
    if tom_rows:
        rows.extend(agenda_line(k, c, t, tm, n) for k, c, t, tm, n in tom_rows[:6])
    else:
        rows.append("Nothing scheduled yet — I will tell you if that changes.")
    if out.get("tip"):
        rows.append(f"💡 {ui.clip(out['tip'], 140)}")
    card = ui.card(f"🌙 **{ui.clip(out.get('headline') or 'Evening wrap-up', 60)}**",
                   rows, "Daily summary · see you in the morning")
    try:
        await worker.send_message(dest, card, reply_to=topic_for("evening"),
                                  link_preview=False)
    except Exception as e:
        log(f"evening post: {type(e).__name__}: {e}")
    if bot is not None and owner:
        try:
            await bot.send_message(owner, card)
        except Exception:
            pass
    log("evening brief posted")


async def summarise_day(day_iso: str, force: bool = False) -> str:
    """Write one durable journal entry for a day from the activity log."""
    row = db().execute("select summary from daily where day=?",
                       (day_iso,)).fetchone()
    if row and row[0] and not force:
        return row[0]
    d = dt.date.fromisoformat(day_iso)
    start = dt.datetime.combine(d, dt.time.min).timestamp()
    rows = db().execute(
        "select kind, source, title, text from activity "
        "where ts >= ? and ts < ? order by ts limit 150",
        (start, start + 86400)).fetchall()
    if not rows:
        return ""
    counts = {}
    for k, _s, _t, _x in rows:
        counts[k] = counts.get(k, 0) + 1
    lines = [f"{ACTIVITY_LABEL.get(k, k)} · {src}: {ui.clip(t or x, 180)}"
             for k, src, t, x in rows]
    system = (
        "You keep Hayredin's personal Telegram journal. Summarise one day in "
        "4-6 short sentences or bullets: classes, schedule changes, exams, "
        "deadlines, opportunities, DMs and anything worth remembering "
        "tomorrow. Include concrete names and dates. No hype, plain text."
    )
    user = (f"Date: {day_iso} ({d:%A})\nCounts: {json.dumps(counts)}\n"
            "Events, oldest first:\n" + "\n".join(lines[:120]))
    fallback = "\n".join(f"• {ln}" for ln in lines[:10])
    summary = await llm_text(
        [{"role": "system", "content": system},
         {"role": "user", "content": user}], fallback).strip()[:2200]
    if summary:
        db().execute(
            "insert or replace into daily(day, summary, stats, ts) "
            "values (?,?,?,?)",
            (day_iso, summary, json.dumps(counts), time.time()))
        db().commit()
        log(f"journal: {day_iso} -> {len(summary)} chars")
    return summary


BOT_REF: list = [None]
OWNERS: list = []


async def daily_loop(get_worker) -> None:
    while True:
        try:
            now = dt.datetime.now()
            worker = get_worker()
            if worker is not None:
                today = now.date().isoformat()
                mhour = int(SET.get("morning_hour") or 7)
                ehour = int(SET.get("evening_hour") or 21)
                if now.hour >= mhour and meta_get("brief_date") != today:
                    await morning_brief(worker, BOT_REF[0],
                                        OWNERS[0] if OWNERS else None)
                    meta_set("brief_date", today)
                if now.hour >= ehour and meta_get("evening_date") != today:
                    await evening_brief(worker, BOT_REF[0],
                                        OWNERS[0] if OWNERS else None)
                    meta_set("evening_date", today)
                stamp = f"{today}-{now.hour}"
                if meta_get("week_refresh") != stamp:
                    await refresh_week(worker)
                    meta_set("week_refresh", stamp)
                shour = int(SET.get("summary_hour") or 23)
                if now.hour >= shour and meta_get("day_summary_date") != today:
                    await summarise_day(today)
                    meta_set("day_summary_date", today)
                    db().execute("delete from activity where ts < ?",
                                 (time.time() - 120 * 86400,))
                    db().commit()
                yd = (now.date() - dt.timedelta(days=1)).isoformat()
                if now.hour >= 7 and meta_get("prev_summary_date") != yd:
                    await summarise_day(yd)
                    meta_set("prev_summary_date", yd)
        except Exception as e:
            log(f"daily loop: {type(e).__name__}: {e}")
        await asyncio.sleep(120)


# ------------------------------------------------------------------- chat -----

async def llm_text(messages: list, fallback: str) -> str:
    if not llm_ready():
        return fallback
    models = [os.environ.get("LLM_MODEL", "gemini-3.5-flash-lite"),
              "gemini-flash-lite-latest", "gemini-3.5-flash-lite"]
    last = None
    for attempt in range(4):
        payload = {"model": models[min(attempt, len(models) - 1)],
                   "temperature": 0.4, "messages": messages}
        try:
            out = await asyncio.to_thread(_llm_call, payload)
            text = (out["choices"][0]["message"]["content"] or "").strip()
            return text or fallback
        except Exception as e:
            last = e
            await asyncio.sleep(1.2 * (attempt + 1))
    log(f"chat llm failed: {type(last).__name__}: {last}")
    return fallback


def chat_context() -> str:
    parts = []
    prof = (SET.get("profile") or "").strip()
    if prof:
        parts.append("About Hayredin:\n" + prof)
    ag = agenda_between(7)
    if ag:
        parts.append("Upcoming schedule:\n" + "\n".join(
            f"- {d} {tm} {k}: {c} {t} {n}".strip()
            for k, c, t, d, tm, n in ag[:15]))
    notices = db().execute(
        "select date, title, note from agenda where kind='cancel' "
        "and status='active' and date >= ? order by date limit 10",
        (dt.date.today().isoformat(),)).fetchall()
    if notices:
        parts.append("Cancellation notices (class is off/changed):\n" + "\n".join(
            f"- {d}: {t} — {n or ''}".strip() for d, t, n in notices))
    ms = db().execute("select cat, title, source, ts from matches "
                      "where ts >= ? order by ts desc limit 10",
                      (time.time() - 3 * 86400,)).fetchall()
    if ms:
        parts.append("Recent feed matches:\n" + "\n".join(
            f"- [{c}] {t} ({s})" for c, t, s, ts in ms))
    mem = memory_context(12)
    if mem:
        parts.append("Things he told you to remember:\n" + mem)
    today = activity_digest(0, 18)
    if today:
        parts.append("Telegram activity today (newest first):\n" + today)
    for off, label in ((1, "Yesterday"), (2, "Day before")):
        d = day_of(off)
        row = db().execute("select summary from daily where day=?",
                           (d.isoformat(),)).fetchone()
        if row and row[0]:
            parts.append(f"{label} ({d:%a %d %b}):\n{row[0][:800]}")
        else:
            raw = activity_digest(off, 14)
            if raw:
                parts.append(f"{label} ({d:%a %d %b}) raw activity:\n{raw}")
    pending = db().execute("select count(*) from drafts where status='open'"
                           ).fetchone()[0]
    parts.append(f"Open drafted replies: {pending}")
    parts.append(f"Now: {dt.datetime.now():%Y-%m-%d %H:%M %A}")
    return "\n\n".join(parts)


STYLE_HINT = {
    "brief": "Keep answers very short: 1-3 sentences, no lists unless asked.",
    "balanced": "Keep answers tight: a short paragraph or a few bullets.",
    "detailed": "Give a structured answer with short labelled sections.",
}
EMOJI_HINT = {
    "some": "Use at most two tasteful emoji in a reply.",
    "none": "Do not use emoji at all.",
}


def style_directive() -> str:
    return (STYLE_HINT.get(SET.get("reply_style"), STYLE_HINT["balanced"]) + " "
            + EMOJI_HINT.get(SET.get("emoji_style"), EMOJI_HINT["some"]))


def memory_add(text: str) -> bool:
    text = " ".join((text or "").split())[:400]
    if len(text) < 4:
        return False
    cur = db().execute("insert or ignore into memory(text, ts) values (?,?)",
                       (text, time.time()))
    db().commit()
    return bool(cur.rowcount)


def memory_rows(limit: int = 20):
    return db().execute("select id, text from memory order by id desc limit ?",
                        (limit,)).fetchall()


def memory_context(limit: int = 12) -> str:
    rows = memory_rows(limit)
    return "\n".join("- " + r[1] for r in rows)


def memory_card() -> str:
    rows = memory_rows(20)
    lines = [f"• {ui.clip(t, 140)}" for _id, t in rows] or [
        "Nothing saved yet.",
        "Tell me `/remember I prefer remote ML internships` and I keep it.",
    ]
    total = db().execute("select count(*) from memory").fetchone()[0]
    return ui.card("🧠 **Memory**", lines,
                   f"{total} fact(s) · `/remember` · `/forget <text>` · "
                   "`/forget all`")


def memory_buttons():
    return [[Button.inline("🗑 Clear all", b"sty:mclear")],
            [Button.inline("⬅️ Back", b"sty:show")]]


def style_card() -> str:
    mem = db().execute("select count(*) from memory").fetchone()[0]
    pend = db().execute("select count(*) from drafts where status='open'"
                        ).fetchone()[0]
    rows = [
        ui.field("🧠", "Memory", f"{mem} saved fact(s)"),
        ui.field("🗓", "Schedule", f"{len(agenda_between(8))} upcoming item(s)"),
        ui.field("🕓", "Drafts", f"{pend} waiting"),
        " ",
        ui.field("🎯", "Reply style", SET.get("reply_style", "balanced")),
        ui.field("😊", "Emoji", SET.get("emoji_style", "some")),
    ]
    return ui.card("🧠 **Your assistant**", rows,
                   "These settings shape how I answer you and how I draft "
                   "your DM replies.")


def style_buttons():
    mode = SET.get("reply_style", "balanced")
    em = SET.get("emoji_style", "some")
    tag = lambda k, cur: ("• " if k == cur else "") + k.title()
    return [
        [Button.inline(tag("brief", mode), b"sty:s:brief"),
         Button.inline(tag("balanced", mode), b"sty:s:balanced"),
         Button.inline(tag("detailed", mode), b"sty:s:detailed")],
        [Button.inline(("• " if em == "some" else "") + "😊 Emoji",
                       b"sty:e:some"),
         Button.inline(("• " if em == "none" else "") + "🚫 No emoji",
                       b"sty:e:none")],
        [Button.inline("🧠 Memory", b"sty:mem"),
         Button.inline("📥 Drafts", b"sty:drafts")],
        [Button.inline("📅 Today", b"hist:0"),
         Button.inline("📅 Yesterday", b"hist:1")],
        [Button.inline("🔄 Reset chat", b"sty:reset"),
         Button.inline("⬅️ Back", b"menu:home")],
    ]


async def show_style(event) -> None:
    try:
        await event.edit(style_card(), buttons=style_buttons())
    except Exception:
        await event.respond(style_card(), buttons=style_buttons())


async def show_drafts(event) -> None:
    try:
        await event.edit(drafts_card(), buttons=drafts_buttons())
    except Exception:
        await event.respond(drafts_card(), buttons=drafts_buttons())


async def show_history(event) -> None:
    try:
        await event.edit(history_card(), buttons=[[Button.inline(
            "⬅️ Back", b"sty:show")]])
    except Exception:
        await event.respond(history_card(),
                            buttons=[[Button.inline("⬅️ Back", b"sty:show")]])


def split_text(text: str, limit: int = 3200) -> list[str]:
    """Split a long answer on line boundaries, never mid-word if avoidable."""
    text = (text or "").strip()
    if not text:
        return ["…"]
    if len(text) <= limit:
        return [text]
    parts, cur = [], ""
    for block in text.split("\n"):
        while len(block) > limit:
            cut = block.rfind(" ", 0, limit)
            cut = cut if cut > limit // 2 else limit
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(block[:cut].rstrip())
            block = block[cut:].lstrip()
        if len(cur) + len(block) + 1 > limit:
            parts.append(cur)
            cur = block
        else:
            cur = f"{cur}\n{block}" if cur else block
    if cur:
        parts.append(cur)
    return [p for p in parts if p] or [text[:limit]]


async def safe_send(client, uid: int, text: str):
    try:
        return await client.send_message(uid, text, parse_mode="md",
                                         link_preview=False)
    except Exception:
        return await client.send_message(uid, text, link_preview=False)


async def safe_edit_msg(msg, text: str) -> None:
    try:
        await msg.edit(text, parse_mode="md", link_preview=False)
    except Exception:
        try:
            await msg.edit(text, link_preview=False)
        except Exception:
            pass


ACTIVITY_LABEL = {
    "class": "📚 class", "islamic": "🕌 islamic", "media": "🎬 media",
    "feed": "📡 feed", "dm": "✉️ DM", "sent": "✅ sent",
    "schedule": "🗓 schedule", "brief": "☀️ brief", "note": "📝 note",
}


def log_activity(kind: str, source: str, text: str, title: str = "",
                 link: str = "", ts: float | None = None) -> None:
    """Remember what actually happened, so the assistant can recall it later."""
    text = " ".join((text or "").split())[:700]
    if not text and not title:
        return
    try:
        db().execute(
            "insert into activity(ts, kind, source, title, text, link) "
            "values (?,?,?,?,?,?)",
            (ts or time.time(), kind, (source or "")[:80], (title or "")[:200],
             text, (link or "")[:200]))
        db().execute("delete from activity where id not in "
                     "(select id from activity order by id desc limit 25000)")
        db().commit()
    except Exception as e:
        log(f"activity: {type(e).__name__}: {e}")


def day_of(offset: int = 0) -> dt.date:
    return dt.date.today() - dt.timedelta(days=offset)


def activity_rows(offset: int = 0, limit: int = 40):
    d = day_of(offset)
    start = dt.datetime.combine(d, dt.time.min).timestamp()
    return db().execute(
        "select kind, source, title, text, link from activity "
        "where ts >= ? and ts < ? order by ts desc limit ?",
        (start, start + 86400, limit)).fetchall()


def activity_counts(offset: int = 0) -> dict:
    d = day_of(offset)
    start = dt.datetime.combine(d, dt.time.min).timestamp()
    return dict(db().execute(
        "select kind, count(*) from activity where ts >= ? and ts < ? "
        "group by kind", (start, start + 86400)).fetchall())


def activity_digest(offset: int = 0, limit: int = 18) -> str:
    out = []
    for kind, source, title, text, link in activity_rows(offset, limit):
        # DMs and sent replies are useful because of what was said, not the name
        body = text if (kind in ("dm", "sent") and text) else (title or text)
        out.append(f"- {ACTIVITY_LABEL.get(kind, kind)} · "
                   f"{ui.clip(source or '', 24)}: {ui.clip(body, 110)}")
    return "\n".join(out)


def day_card(offset: int = 0) -> str:
    d = day_of(offset)
    when = "Today" if offset == 0 else "Yesterday" if offset == 1 else "Day before"
    counts = activity_counts(offset)
    rows = []
    cached = db().execute("select summary from daily where day=?",
                          (d.isoformat(),)).fetchone()
    if cached and cached[0]:
        rows.append(cached[0][:1200])
    else:
        rows.extend(activity_digest(offset, 22).split("\n") if counts
                    else ["Nothing recorded."])
    if counts:
        rows.append(" · ".join(f"{ACTIVITY_LABEL.get(k, k)} {v}"
                               for k, v in sorted(counts.items())))
    return ui.card(f"📅 **{when}** · {d:%a %d %b}", rows,
                   "Ask me about anything here · `/history` for more days")


def history_card(days: int = 5) -> str:
    rows = []
    for off in range(days):
        d = day_of(off)
        counts = activity_counts(off)
        if not counts:
            continue
        cached = db().execute("select summary from daily where day=?",
                              (d.isoformat(),)).fetchone()
        head = f"**{d:%a %d %b}** · " + " · ".join(
            f"{ACTIVITY_LABEL.get(k, k)} {v}" for k, v in sorted(counts.items()))
        if cached and cached[0]:
            head += f"\n   {ui.clip(cached[0], 180)}"
        rows.append(head)
    if not rows:
        rows = ["Nothing recorded yet.", "As posts and DMs arrive, I write them here."]
    return ui.card("🗂 **Activity history**", rows,
                   "`/today` · `/yesterday` · ask \"what happened yesterday?\"")


def open_drafts(limit: int = 10):
    return db().execute(
        "select id, user_name, incoming, ts from drafts where status='open' "
        "order by id desc limit ?", (limit,)).fetchall()


def drafts_card() -> str:
    rows = open_drafts()
    if not rows:
        return ui.card("📥 **Drafts**", [
            "Nothing waiting right now.",
            "When someone DMs you, the proposed reply lands here, in this bot "
            "chat, and in the 📥 inbox topic of your group.",
        ], "`/ai` shows the assistant status · `/ai auto` sends automatically")
    lines = []
    for _id, name, incoming, ts in rows:
        when = dt.datetime.fromtimestamp(ts).strftime("%d %b %H:%M")
        lines.append(f"**#{_id} {ui.clip(name or 'unknown', 24)}** · `{when}`\n"
                     f"   {ui.clip(incoming, 90)}")
    return ui.card("📥 **Drafts**", lines,
                   f"{len(rows)} waiting · tap one to review and send")


def drafts_buttons():
    btns = [[Button.inline(f"#{_id} · {ui.clip(name or 'unknown', 22)}",
                           f"as:open:{_id}".encode())]
            for _id, name, incoming, ts in open_drafts()]
    btns.append([Button.inline("⬅️ Back", b"menu:home")])
    return btns


ASKING: set[int] = set()


def ask_card() -> str:
    return ui.card("🧠 **Ask me anything**", [
        "Tap a quick question below, or tap **✍️ Type a question** and then "
        "send your question as the next message.",
        "I answer from your recorded schedule, cancelled classes, drafts, feed "
        "and the last few days of Telegram activity.",
    ], "Try “do we have class today?” or “what happened yesterday?”")


def ask_buttons():
    return [
        [Button.inline("📚 Class today", b"ask:class:0"),
         Button.inline("📚 Class tomorrow", b"ask:class:1")],
        [Button.inline("🗓 Schedule today", b"ask:sched:0"),
         Button.inline("🗓 Schedule tomorrow", b"ask:sched:1")],
        [Button.inline("🧾 What happened yesterday", b"ask:recap:1"),
         Button.inline("📥 Drafts", b"sty:drafts")],
        [Button.inline("✍️ Type a question", b"ask:free")],
        [Button.inline("⬅️ Back", b"menu:home")],
    ]


def ask_back_buttons():
    return [[Button.inline("⬅️ Ask something else", b"menu:ask")],
            [Button.inline("🏠 Menu", b"menu:home")]]


async def show_ask(event) -> None:
    try:
        await event.edit(ask_card(), buttons=ask_buttons())
    except Exception:
        await event.respond(ask_card(), buttons=ask_buttons())


def claims_ask(uid: int) -> bool:
    return uid in ASKING


def clear_ask(uid: int) -> None:
    ASKING.discard(uid)


_QUESTION_START = re.compile(
    r"^(what|who|whose|when|where|why|how|which|do|does|did|is|are|was|were|"
    r"can|could|should|would|will|have|has|had|tell me|show me|give me|any|"
    r"summar|explain|remind|list)\b", re.I)


def looks_like_question(text: str) -> bool:
    """True when text is clearly a question and not a mirror-flow instruction."""
    t = (text or "").strip()
    if not t:
        return False
    return bool(t.endswith("?") or _QUESTION_START.match(t)
                or re.search(r"\b(class|classes|schedule|exam|deadline|draft|"
                             r"yesterday|today|tomorrow)\b", t, re.I))


def claims_chat(uid: int, text: str) -> bool:
    return bool(SET.get("chat_enabled", True) and text and len(text) >= 2
                and not text.startswith("/"))


_CHAT_BUSY: set[int] = set()


async def chat(worker, uid: int, text: str, event) -> None:
    """Answer a free-text DM with honest feedback and safe long splitting."""
    body = " ".join(text.split())

    # small, deliberate shortcuts that keep the assistant predictable
    low = body.lower()
    if re.match(r"^(please\s+)?remember\b", low):
        fact = re.sub(r"^(please\s+)?remember(\s+that)?\s+", "", body,
                      flags=re.I).strip()
        added = memory_add(fact)
        await event.respond(ui.card(
            "🧠 **Saved**" if added else "🧠 **Already known**",
            [f"• {ui.clip(fact, 160)}"] if fact else ["Nothing to save."],
            "I will use it in answers, drafted replies and daily briefs."
            if added else "`/memory` shows everything I keep."))
        return
    if low in ("what do you remember", "your memory", "show memory"):
        await event.respond(memory_card(), buttons=memory_buttons())
        return
    if low in ("history", "show history", "activity", "my activity", "journal"):
        await event.respond(history_card(), buttons=[[Button.inline(
            "📅 Today", b"hist:0")], [Button.inline("📅 Yesterday", b"hist:1")]])
        return
    if re.search(r"\b(what happened|what did i miss|recap|catch me up|"
                 r"what was going on|any update)\b", low):
        off = (1 if ("yesterday" in low or "last night" in low)
               else 2 if "day before" in low else 0)
        await event.respond(day_card(off),
                            buttons=[[Button.inline("📅 Today", b"hist:0"),
                                      Button.inline("📅 Yesterday", b"hist:1")]])
        return
    # schedule questions are answered from the agenda table, never guessed
    has_day = bool(re.search(
        r"\b(today|tonight|tomorrow|tmrw|yesterday|this week|next week|"
        + "|".join(WEEKDAYS) + r")\b", low))
    asks = bool(re.search(r"\b(do we|is there|are there|any|have|has|what|when)\b",
                          low))
    is_class = bool(re.search(r"\b(class|classes|lecture|lectures)\b", low))
    is_exam = bool(re.search(r"\b(exam|exams|midterm|midterms|quiz|test|lab)\b",
                             low))
    if (("schedule" in low or "timetable" in low)
            or (is_class and (has_day or asks))
            or (is_exam and has_day)):
        day = parse_day(low)
        await event.respond(schedule_card(day, focus_class=is_class))
        return
    if re.match(r"^(clear|reset)\s+(chat|history|conversation)$", low):
        await event.respond(
            ui.card("🔄 **Reset conversation**", [
                "This clears our chat history. Memories, schedule, drafts and "
                "the feed are untouched."]),
            buttons=[[Button.inline("✅ Clear history", b"sty:resetok")],
                     [Button.inline("✖️ Cancel", b"menu:home")]])
        return
    if uid in _CHAT_BUSY:
        await event.respond("🧠 Still working on the previous question — "
                            "give me one more moment.")
        return
    _CHAT_BUSY.add(uid)
    note = None
    try:
        note = await safe_send(event.client, uid, "🧠 **Thinking…**")
    except Exception as e:
        log(f"chat placeholder: {type(e).__name__}: {e}")
    try:
        hist = db().execute("select role, text from chat order by id desc "
                            "limit 10").fetchall()[::-1]
        system = (
            "You are Synapse, Hayredin's personal assistant in his Telegram. "
            "Answer any question directly and practically. "
            "Use the context below; never invent schedules, deadlines or jobs. "
            "You also have a journal of his Telegram activity for today, "
            "yesterday and the day before; use it to answer what happened. "
            "If something is not in the context, say so and suggest /feed now, "
            "/digest or /memory. Reply in English unless he writes Amharic. "
            "Be warm, specific and useful, like a sharp friend who knows him. "
            + style_directive()
        )
        msgs = [{"role": "system", "content": system + "\n\n" + chat_context()}]
        for role, t in hist:
            msgs.append({"role": role if role in ("user", "assistant") else "user",
                         "content": t})
        msgs.append({"role": "user", "content": text})
        answer = await llm_text(
            msgs, "My brain is offline for a moment — ask again shortly, or "
                  "use `/digest` for the latest numbers.")
        chunks = split_text(answer, 3200)
        if note is not None:
            first = chunks[0] + (f"\n\n`1/{len(chunks)}`" if len(chunks) > 1 else "")
            await safe_edit_msg(note, first)
            for i, part in enumerate(chunks[1:], 2):
                await safe_send(event.client, uid,
                                part + f"\n\n`{i}/{len(chunks)}`")
        else:
            for i, part in enumerate(chunks, 1):
                await event.respond(part + (f"\n\n`{i}/{len(chunks)}`"
                                            if len(chunks) > 1 else ""))
        db().execute("insert into chat(role, text, ts) values ('user',?,?)",
                     (text[:1500], time.time()))
        db().execute("insert into chat(role, text, ts) values ('assistant',?,?)",
                     (answer[:3000], time.time()))
        db().commit()
        db().execute("delete from chat where id not in "
                     "(select id from chat order by id desc limit 40)")
        db().commit()
        log(f"chat: answered {len(answer)} chars in {len(chunks)} part(s)")
    except Exception as e:
        log(f"chat failed: {type(e).__name__}: {e}")
        try:
            if note is not None:
                await safe_edit_msg(note, "⚠️ I could not finish that answer. "
                                          "Try again in a moment.")
            else:
                await event.respond("⚠️ I could not finish that answer.")
        except Exception:
            pass
    finally:
        _CHAT_BUSY.discard(uid)


# --------------------------------------------------------------- callbacks ---

def claims_cb(data: str) -> bool:
    return data.startswith(("as:", "sty:", "hist:", "ask:"))


async def handle_cb(event, bot, worker, owner_id: int) -> None:
    # owner_id is whoever tapped the button; cards are identical per owner
    data = event.data.decode()
    parts = data.split(":")
    if parts[0] == "ask":
        act = parts[1] if len(parts) > 1 else "free"
        val = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
        if act == "free":
            ASKING.add(owner_id)
            await event.answer()
            await event.edit(
                ui.card("✍️ **Type your question**", [
                    "Send your question as your next message and I will answer "
                    "it here.",
                    "`/cancel` stops this mode.",
                ], "For example: “when is my next exam?”"),
                buttons=[[Button.inline("⬅️ Back", b"menu:ask")]])
            return
        day = dt.date.today() + dt.timedelta(days=val)
        await event.answer()
        if act == "class":
            await event.edit(schedule_card(day, focus_class=True),
                             buttons=ask_back_buttons())
        elif act == "sched":
            await event.edit(schedule_card(day), buttons=ask_back_buttons())
        elif act == "recap":
            await event.edit(
                day_card(max(0, val)),
                buttons=[[Button.inline("📅 Today", b"ask:recap:0"),
                          Button.inline("📅 Yesterday", b"ask:recap:1")],
                         [Button.inline("⬅️ Ask something else", b"menu:ask")]])
        else:
            await event.edit(ask_card(), buttons=ask_buttons())
        return
    if parts[0] == "hist":
        if len(parts) > 1 and parts[1] == "all":
            await event.answer()
            await event.edit(history_card(),
                             buttons=[[Button.inline("⬅️ Back", b"sty:show")]])
            return
        off = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        await event.answer()
        await event.edit(day_card(off),
                         buttons=[[Button.inline("📅 Today", b"hist:0"),
                                   Button.inline("📅 Yesterday", b"hist:1")],
                                  [Button.inline("🗂 5 days", b"hist:all"),
                                   Button.inline("⬅️ Back", b"sty:show")]])
        return
    if parts[0] == "sty":
        act = parts[1] if len(parts) > 1 else "show"
        val = parts[2] if len(parts) > 2 else ""
        if act == "drafts":
            await event.answer()
            await event.edit(drafts_card(), buttons=drafts_buttons())
            return
        if act == "history":
            await event.answer()
            await event.edit(history_card(),
                             buttons=[[Button.inline("⬅️ Back", b"sty:show")]])
            return
        if act == "s" and val in STYLE_HINT:
            SET["reply_style"] = val
            save()
            await event.answer(f"Style: {val}")
            await event.edit(style_card(), buttons=style_buttons())
            return
        if act == "e" and val in EMOJI_HINT:
            SET["emoji_style"] = val
            save()
            await event.answer("Emoji on" if val == "some" else "Emoji off")
            await event.edit(style_card(), buttons=style_buttons())
            return
        if act == "mem":
            await event.answer()
            await event.edit(memory_card(), buttons=memory_buttons())
            return
        if act == "mclear":
            await event.answer()
            await event.edit(
                ui.card("🧠 **Clear all memories?**",
                        ["This cannot be undone."]),
                buttons=[[Button.inline("🗑 Yes, clear", b"sty:mclearok")],
                         [Button.inline("✖️ Cancel", b"sty:mem")]])
            return
        if act == "mclearok":
            n = db().execute("delete from memory").rowcount
            db().commit()
            await event.answer(f"Cleared {n}")
            await event.edit(memory_card(), buttons=memory_buttons())
            return
        if act == "reset":
            await event.answer()
            await event.edit(
                ui.card("🔄 **Reset conversation**", [
                    "This clears our chat history. Memories, schedule, drafts "
                    "and the feed are untouched."]),
                buttons=[[Button.inline("✅ Clear history", b"sty:resetok")],
                         [Button.inline("✖️ Cancel", b"sty:show")]])
            return
        if act == "resetok":
            n = db().execute("delete from chat").rowcount
            db().commit()
            await event.answer("History cleared")
            await event.edit(ui.card("🔄 **Fresh start**",
                                     ["Chat history cleared.",
                                      "`/style` · `/memory` · ask me anything"],
                                     "Your data outside this chat is untouched."))
            return
        await event.answer()
        await event.edit(style_card(), buttons=style_buttons())
        return
    if parts[0] != "as":
        return
    act = parts[1] if len(parts) > 1 else ""
    _id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0

    if act == "dm":
        SET["dm_enabled"] = not SET.get("dm_enabled")
        save()
        await event.answer("Drafts on" if SET["dm_enabled"] else "Drafts off")
        await event.edit(status_card(), buttons=kb_status())
        return
    if act == "feed":
        SET["collect_enabled"] = not SET.get("collect_enabled")
        save()
        await event.answer("Feed on" if SET["collect_enabled"] else "Feed off")
        await event.edit(status_card(), buttons=kb_status())
        if SET["collect_enabled"] and worker is not None:
            asyncio.create_task(run_now(bot, worker, owner_id))
        return
    if act == "topics":
        await event.answer("Creating topics…")
        topics = await ensure_topics(worker or bot)
        await event.edit(status_card(), buttons=kb_status())
        if not topics:
            await event.respond("⚠️ Set the destination first: "
                                "`/feed target @yourforum`")
        return
    if act == "digest":
        await event.answer()
        await event.respond(digest_text())
        return
    if act == "off":
        SET["dm_enabled"] = False
        save()
        await event.answer("Drafts off")
        await event.edit("⏸ **Drafts are off.** `/ai on` brings them back.")
        return

    if act == "list":
        await event.answer()
        await event.edit(drafts_card(), buttons=drafts_buttons())
        return
    if act == "open":
        row = db().execute("select id, peer, user_name, incoming, reply, why "
                           "from drafts where id=?", (_id,)).fetchone()
        await event.answer()
        if not row:
            await event.edit(drafts_card(), buttons=drafts_buttons())
            return
        extra = [[Button.inline("⬅️ All drafts", b"as:list")]]
        await event.edit(draft_text(row), buttons=draft_buttons(_id) + extra)
        return

    row = db().execute("select peer, reply, status from drafts where id=?",
                       (_id,)).fetchone()
    if not row:
        await event.answer("That draft is gone", alert=True)
        return

    if act == "ok":
        await event.answer("Sending…")
        if worker is None:
            await event.answer("No linked account", alert=True)
            return
        err = await send_draft(bot, worker, owner_id, _id)
        if err:
            await event.answer(f"Failed: {err}"[:190], alert=True)
            return
        await event.edit(f"✅ **Sent to** `{ui.clip(row[0], 30)}`\n\n"
                         f"`{ui.clip(row[1], 300)}`")
        return
    if act == "no":
        db().execute("update drafts set status='dismissed' where id=?", (_id,))
        db().commit()
        await update_inbox(worker, _id)
        await refresh_summary(worker)
        await event.answer("Dismissed")
        await event.edit("🗑 **Draft dismissed** — nothing was sent.")
        return
    if act == "rw":
        await event.answer("Rewriting…")
        text = await rewrite_draft(_id)
        row = db().execute("select peer, user_name, incoming, reply, why from "
                           "drafts where id=?", (_id,)).fetchone()
        await update_inbox(worker, _id)
        await event.edit(draft_text((_id, *row)), buttons=draft_buttons(_id))
        return
    if act == "ed":
        EDITING[owner_id] = _id
        await event.answer("Send the new text")
        await event.answer()
        await event.edit(f"✏️ **Editing draft #{_id}**\n"
                         "Send the text I should use — or `/cancel`.")
        return


def claims_text(uid: int, text: str) -> bool:
    """True when the assistant takes this message (edit mode / commands)."""
    if uid in EDITING and not text.startswith("/"):
        return True
    return False


async def take_text(bot, worker, uid: int, text: str) -> None:
    _id = EDITING.pop(uid, None)
    if not _id:
        return
    text = text.strip()
    if not text:
        await bot.send_message(uid, "Nothing to save — send the reply text.")
        EDITING[uid] = _id
        return
    db().execute("update drafts set reply=?, why='edited by you' where id=?",
                 (text[:1500], _id))
    db().commit()
    row = db().execute("select peer, user_name, incoming, reply, why from drafts "
                       "where id=?", (_id,)).fetchone()
    await update_inbox(worker, _id)
    await refresh_summary(worker)
    await bot.send_message(uid, draft_text((_id, *row)), buttons=draft_buttons(_id))


# --------------------------------------------------------------- integration -

WORKER: list = [None]        # set by poll/registration


def register(bot, get_worker, owner: int | list[int]) -> None:
    """Hook the running daemon: DM drafts + collector."""
    global _STARTED
    if _STARTED:
        return
    _STARTED = True
    load()
    db()
    owners = sorted({owner} if isinstance(owner, int) else set(owner))
    WORKER[0] = get_worker()
    BOT_REF[0] = bot
    OWNERS[:] = owners
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(backfill_inbox(WORKER[0]))
        loop.create_task(backfill_activity())
        loop.create_task(daily_loop(get_worker))
    except RuntimeError:
        pass

    async def attach() -> None:
        while True:
            w = get_worker()
            WORKER[0] = w
            if w is not None and id(w) not in _HANDLED:
                _HANDLED.add(id(w))

                @w.on(events.NewMessage(incoming=True))
                async def on_private(event):
                    try:
                        if not event.is_private:
                            return
                        await handle_dm(bot, w, event, owners)
                    except Exception as e:
                        log(f"dm handler: {type(e).__name__}: {e}")

                log(f"dm watcher attached ({len(_HANDLED)})")
            await asyncio.sleep(20)

    asyncio.create_task(attach())
    asyncio.create_task(poll_loop(bot, get_worker))
    log(f"registered: dm={'on' if SET.get('dm_enabled') else 'off'} "
        f"feed={'on' if SET.get('collect_enabled') else 'off'} "
        f"llm={'on' if llm_ready() else 'off'}")
