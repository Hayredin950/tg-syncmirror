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

CATS = ["jobs", "internship", "ml", "ai", "dl", "other"]
TOPICS = CATS + ["class"]
CAT_LABEL = {
    "jobs": "💼 jobs",
    "internship": "🎓 internships",
    "ml": "📊 machine learning",
    "ai": "🤖 AI",
    "dl": "🧠 deep learning",
    "other": "📎 other",
    "class": "📚 class",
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
        elif k in SET or k in ("sources", "topics"):
            SET[k] = v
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
        create table if not exists drafts(
            id integer primary key autoincrement, peer text, user_name text,
            incoming text, reply text, why text, msg_id integer,
            status text default 'open', ts real);
        create table if not exists topics(cat text primary key, topic_id integer);
        create table if not exists meta(k text primary key, v text);
        """)
        cols = {r[1] for r in _STORE.execute("pragma table_info(sources)")}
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
    try:
        out = await asyncio.to_thread(_llm_call, payload)
        text = out["choices"][0]["message"]["content"]
        data = json.loads(text[text.index("{"): text.rindex("}") + 1])
        return data if isinstance(data, dict) else fallback
    except Exception as e:
        log(f"llm failed: {type(e).__name__}: {e}")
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
        '{"keep": true|false, "category": "jobs|internship|ml|ai|dl|other", '
        '"title": "max 70 chars", "summary": "2-3 sentences, factual, no hype", '
        '"tags": ["max","4"], "score": 0-10}. '
        "keep=false for ads, crypto spam, giveaways, politics, memes or anything "
        "that is not a job, internship, course, paper, tool or learning resource."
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
    return merged


def compose_post(msg, info: dict, source: str) -> str:
    cat = info.get("category", "other")
    facts = detect_facts(msg.raw_text or "")
    rows = [f"**{ui.clip(info.get('title') or 'Post', 90)}**"]
    summary = (info.get("summary") or "").strip()
    if summary:
        rows.append(summary[:600])
    line = [CAT_LABEL.get(cat, cat)] + facts
    tags = [t for t in info.get("tags") or [] if t]
    if tags:
        line.append(" ".join("#" + re.sub(r"\W+", "_", t.lower()) for t in tags[:4]))
    rows.append(" · ".join(line))
    when = msg.date.astimezone().strftime("%d %b %H:%M") if msg.date else ""
    rows.append(f"📥 `{source}`" + (f" · {when}" if when else ""))
    return ui.card("📬 **New match**", rows,
                   "Tap the link below to open the original.")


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

async def resolve_source(client, ref: str):
    ref = ref.strip()
    if ref.lstrip("-").isdigit():
        return await client.get_entity(int(ref))
    return await client.get_entity("@" + ref.lstrip("@") if not ref.startswith("@")
                                   else ref)


async def repost_all(bot, worker, ent, msg, ref: str, title: str,
                     topic: int | None) -> str:
    """Post a message from a class group exactly as it is.

    1. forward it (keeps media, caption, layout — server-side, no download)
    2. if the source forbids forwarding, let the bot re-use the media
    3. last resort: a card with what it is plus a link to the original
    """
    dest = await target(worker)
    if dest is None:
        raise RuntimeError("no destination set")
    try:
        # this layer wants the topic as `top_msg_id`, not `reply_to`
        try:
            await worker.forward_messages(dest, msg.id, from_peer=ent,
                                          top_msg_id=topic)
        except TypeError:
            await worker.forward_messages(dest, msg.id, from_peer=ent,
                                          reply_to=topic)
        return "forward"
    except Exception as e:
        first = e
    link = post_link(msg, ref if ref.startswith("@") else title)
    bits = [kind_of(msg)]
    size = media_size(msg)
    if size:
        bits.append(human(size))
    head = (msg.raw_text or "").strip().splitlines()
    text = ui.card(f"📚 **{ui.clip(title, 40)}**",
                   [f"**{ui.clip(head[0], 90)}**" if head else "*(media post)*",
                    " · ".join(bits) + (f" · [open]({link})" if link else "")],
                   "forwarding is blocked here — this is a pointer to the original")
    await worker.send_message(dest, text, reply_to=topic, link_preview=True)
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
                    await asyncio.sleep(1.5)
                except Exception as e:
                    stats["errors"].append(f"{ref}/{msg.id}: {type(e).__name__}: {e}")
                continue
            if seen(keys):
                stats["dup"] += 1
                mark_seen(keys)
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
            text = compose_post(msg, info, title)
            link = post_link(msg, ref)
            buttons = [[Button.url("🔗 Open original", link)]] if link else None
            reply_to = (topics or {}).get(cat)
            try:
                await worker.send_message(dest, text, buttons=buttons,
                                          reply_to=reply_to, link_preview=True)
                stats["posted"] += 1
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
    user = f"Incoming message:\n{text[:1500]}"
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
        ent = await worker.get_entity(int(peer) if str(peer).lstrip("-").isdigit()
                                      else peer)
        await worker.send_message(ent, reply)
    except Exception as e:
        log(f"send failed: {type(e).__name__}: {e}")
        return f"{type(e).__name__}: {e}"
    db().execute("update drafts set status='sent' where id=?", (_id,))
    db().commit()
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
        ui.field("🧵", "Topics", ", ".join(f"{k}={v}" for k, v in
                                          (SET.get("topics") or {}).items()) or "auto"),
        ui.field("📚", "Sources", str(len(SET.get("sources") or []))),
        ui.field("🧠", "Summary", "LLM" if llm_ready() else "local rules"),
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


# --------------------------------------------------------------- callbacks ---

def claims_cb(data: str) -> bool:
    return data.startswith("as:")


async def handle_cb(event, bot, worker, owner_id: int) -> None:
    # owner_id is whoever tapped the button; cards are identical per owner
    data = event.data.decode()
    parts = data.split(":")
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
        await event.answer("Dismissed")
        await event.edit("🗑 **Draft dismissed** — nothing was sent.")
        return
    if act == "rw":
        await event.answer("Rewriting…")
        text = await rewrite_draft(_id)
        row = db().execute("select peer, user_name, incoming, reply, why from "
                           "drafts where id=?", (_id,)).fetchone()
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
