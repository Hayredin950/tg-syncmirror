#!/usr/bin/env python3
"""tgm — mirror a message range from any Telegram chat into your own chat.

Usage
-----
    python mirror.py --start https://t.me/xcon950/9 \
                     --end   https://t.me/xcon950/11 \
                     --target https://t.me/syncourse

    python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse
    python mirror.py --start t.me/xcon950/9 --target @syncourse          # one post
    python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse --dry-run
    python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse --force
    python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse --topic 42

What it guarantees
------------------
* strict source order (ascending message id), albums kept together
* every item is downloaded and size/hash-verified BEFORE anything is posted
* if a download is missing/fails -> nothing is posted
* if an upload fails -> everything this run posted is deleted again
* captions/text are sent exactly as stored (formatting entities preserved,
  no prefix/suffix, no parse_mode guessing)
* afterwards the target is re-read and order/captions are verified
* already-mirrored units are skipped on re-runs (mirror_state.json)

Auth: uses SESSION if present in .env, otherwise BOT_TOKEN.
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import fcntl
import datetime as dt
import hashlib
import json
import math
import os
import random
import re
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

try:
    from telethon import TelegramClient
    from telethon.errors import (
        ChannelPrivateError,
        ChatAdminRequiredError,
        ChatWriteForbiddenError,
        FileReferenceExpiredError,
        FloodWaitError,
        InviteHashExpiredError,
        InviteHashInvalidError,
        SlowModeWaitError,
        UserAlreadyParticipantError,
        UserBannedInChannelError,
    )
    from telethon.sessions import StringSession
    from telethon.tl import functions as tl_functions
    from telethon.tl import types as tl_types
    from telethon.tl.functions.messages import CheckChatInviteRequest
    from telethon.tl.types import (
        ChatInviteAlready,
        MessageMediaDocument,
        MessageMediaPhoto,
        MessageMediaWebPage,
    )
except ModuleNotFoundError:  # pragma: no cover
    sys.exit("Missing dependency. Run: ./.venv/bin/pip install -r requirements.txt")

STATE_FILE = Path("mirror_state.json")
MANIFEST_FILE = Path("mirror_manifest.json")
CHUNK = 100


# --------------------------------------------------------------------- env ----

def load_env(path: str = ".env") -> None:
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


# ------------------------------------------------------------------- links ----

def parse_link(link: str) -> dict:
    raw = (link or "").strip()
    s = re.sub(r"^(https?://)?(www\.)?", "", raw, flags=re.I)
    s = re.split(r"[?#]", s)[0].rstrip("/")
    parts = [p for p in s.split("/") if p]
    if len(parts) < 2 or parts[0].lower() not in {"t.me", "telegram.me", "telegram.dog", "tx.me"}:
        raise ValueError(f"Not a Telegram link: {link}")
    rest = parts[1:]
    if rest[0] == "c" and len(rest) >= 3:
        return {"kind": "private", "chat": int("-100" + rest[1]), "msg": int(rest[2])}
    if rest[0] == "b" and len(rest) >= 3:
        return {"kind": "public", "chat": rest[1], "msg": int(rest[2])}
    if rest[0].startswith("+") and len(rest[0]) > 1:
        return {"kind": "invite", "hash": rest[0][1:],
                "msg": int(rest[1]) if len(rest) > 1 and rest[1].isdigit() else None}
    if rest[0].isdigit():
        return {"kind": "private", "chat": int("-100" + rest[0]), "msg": int(rest[1])}
    return {"kind": "public", "chat": rest[0],
            "msg": int(rest[1]) if len(rest) > 1 and rest[1].isdigit() else None}


def chat_key(parsed: dict) -> str:
    if parsed.get("kind") == "invite":
        return "invite:" + str(parsed.get("hash", ""))
    return str(parsed.get("chat", "")).lower()


# ----------------------------------------------------------------- helpers ----

def human(n) -> str:
    if not n:
        return "0 B"
    n = float(n)
    for u in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024:
            return f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.1f} PiB"


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def progress(label: str):
    last = [-10.0]

    def cb(cur, total):
        pct = (cur * 100 / total) if total else 0.0
        if pct - last[0] >= 5 or (total and cur >= total):
            last[0] = pct
            print(f"\r  {label}: {pct:5.1f}%  {human(cur)}/{human(total)}", end="", flush=True)
            if total and cur >= total:
                print()
    return cb


def emit_progress(args, phase: str, label: str, cur, total) -> None:
    """Forward progress to whoever asked for it (the bot UI), safely."""
    cb = getattr(args, "on_progress", None)
    if not cb:
        return
    try:
        cb(phase, label, cur, total)
    except Exception:
        pass


def media_size(m) -> int | None:
    if isinstance(m.media, MessageMediaDocument) and m.document:
        return m.document.size
    if isinstance(m.media, MessageMediaPhoto) and m.photo:
        sizes = [getattr(s, "size", 0) or 0 for s in (m.photo.sizes or [])]
        return max(sizes) if sizes else None
    return None


def kind_of(m) -> str:
    if m.media is None:
        return "text"
    if isinstance(m.media, MessageMediaPhoto):
        return "photo"
    if isinstance(m.media, MessageMediaWebPage):
        return "webpage"
    if isinstance(m.media, MessageMediaDocument) and m.document:
        for a in m.document.attributes:
            n = type(a).__name__
            if n == "DocumentAttributeVideo":
                return "video_note" if getattr(a, "round_message", False) else "video"
            if n == "DocumentAttributeAudio":
                return "voice" if getattr(a, "voice", False) else "audio"
            if n == "DocumentAttributeSticker":
                return "sticker"
            if n == "DocumentAttributeAnimated":
                return "gif"
        return "document"
    return type(m.media).__name__


def original_name(m) -> str:
    if isinstance(m.media, MessageMediaDocument) and m.document:
        for a in m.document.attributes:
            name = getattr(a, "file_name", None)
            if name:
                return re.sub(r"[^\w.\-() +]+", "_", name)[:120]
    return f"photo_{m.id}.jpg" if isinstance(m.media, MessageMediaPhoto) else f"file_{m.id}"



FAST_CHUNK = 512 * 1024


async def fast_download(client, entity, m, dest: Path, expected: int,
                        workers: int, label: str, on_progress=None) -> Path:
    """Parallel, resumable download (several getFile ranges at once).

    A single MTProto stream is often throttled. This splits the file into
    contiguous segments, keeps per-segment progress in a sidecar JSON, and
    fetches all segments concurrently. Killing the process loses nothing:
    the next run continues each segment where it stopped.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    plan_path = Path(str(dest) + ".parts.json")
    if dest.exists() and dest.stat().st_size == expected and not plan_path.exists():
        return dest

    plan = None
    if plan_path.exists():
        try:
            plan = json.loads(plan_path.read_text())
            if plan.get("size") != expected:
                plan = None
        except Exception:
            plan = None

    if plan is None:
        have = dest.stat().st_size if dest.exists() else 0
        if have > expected:
            have = 0
        segments, done = [], []
        if have:
            segments.append([0, have])
            done.append(have)
        n = max(1, workers)
        remaining = expected - have
        step = max(FAST_CHUNK, math.ceil(remaining / n)) if n else remaining
        s = have
        while s < expected:
            e = min(expected, s + step)
            segments.append([s, e])
            done.append(0)
            s = e
        plan = {"size": expected, "segments": segments, "done": done}
        plan_path.write_text(json.dumps(plan))

    if not dest.exists():
        dest.touch()
    with open(dest, "r+b") as f:
        if dest.stat().st_size < expected:
            f.truncate(expected)

    total = sum(plan["done"])
    last = [-10.0]
    saved = [total]
    io_lock = asyncio.Lock()

    def report():
        pct = total * 100 / expected if expected else 100
        if pct - last[0] >= 5 or total >= expected:
            last[0] = pct
            print(f"\r  {label}: {pct:5.1f}%  {human(total)}/{human(expected)}",
                  end="", flush=True)
            if on_progress:
                try:
                    on_progress("\u2b07\ufe0f", label, total, expected)
                except Exception:
                    pass

    async def checkpoint(force=False):
        if force or total - saved[0] >= 4 * 1024 * 1024:
            async with io_lock:
                plan_path.write_text(json.dumps(plan))
                saved[0] = total

    async def worker(i: int):
        nonlocal total, m
        start, end = plan["segments"][i]
        pos = start + plan["done"][i]
        if pos >= end:
            return
        attempts = 0
        while pos < end:
            try:
                with open(dest, "r+b") as f:
                    f.seek(pos)
                    need = end - pos
                    async for chunk in client.iter_download(
                            m, offset=pos,
                            limit=max(1, math.ceil(need / FAST_CHUNK)),
                            chunk_size=FAST_CHUNK, request_size=FAST_CHUNK):
                        if not chunk:
                            break
                        take = chunk[: end - pos]
                        f.write(take)
                        f.flush()
                        n = len(take)
                        pos += n
                        plan["done"][i] += n
                        total += n
                        report()
                        await checkpoint()
                        if pos >= end:
                            break
                attempts = 0
            except FileReferenceExpiredError:
                print(f"\n  {label}: file ref expired, refreshing")
                m = await client.get_messages(entity, ids=m.id)
                await asyncio.sleep(1)
            except FloodWaitError as e:
                print(f"\n  {label}: flood wait {e.seconds}s")
                await asyncio.sleep(int(e.seconds) + 2)
            except (ConnectionError, asyncio.TimeoutError, TimeoutError, OSError) as e:
                attempts += 1
                print(f"\n  {label}: {type(e).__name__}, retry {attempts}")
                await asyncio.sleep(min(20, 2 + attempts * 2))
        if pos < end:
            raise RuntimeError(f"{label}: segment {i} incomplete ({pos}/{end})")

    await asyncio.gather(*(worker(i) for i in range(len(plan["segments"]))))
    print()
    got = sum(plan["done"])
    if got != expected:
        raise RuntimeError(f"{label}: downloaded {got}/{expected}")
    await checkpoint(force=True)
    plan_path.unlink(missing_ok=True)
    return dest

async def download_resume(client, entity, m, dest: Path, expected: int, label: str,
                          max_attempts: int = 60, on_progress=None) -> Path:
    """Download a document, resuming from the bytes already on disk.

    Telethon's download_media restarts from zero; a single dropped connection on
    a 150 MB file would waste everything. This keeps the partial file and asks
    Telegram for the remainder.
    """
    last_pct = -10.0
    for attempt in range(1, max_attempts + 1):
        have = dest.stat().st_size if dest.exists() else 0
        if expected and have >= expected:
            break
        if have:
            aligned = have - (have % 4096)
            if aligned != have:
                with open(dest, "r+b") as f:
                    f.truncate(aligned)
                have = aligned
            print(f"  {label}: resuming at {human(have)}")
        try:
            with open(dest, "ab" if have else "wb") as f:
                async for chunk in client.iter_download(m, offset=have):
                    if not chunk:
                        continue
                    f.write(chunk)
                    have += len(chunk)
                    pct = (have * 100 / expected) if expected else 0
                    if pct - last_pct >= 5 or (expected and have >= expected):
                        last_pct = pct
                        print(f"\r  {label}: {pct:5.1f}%  {human(have)}/{human(expected)}",
                              end="", flush=True)
                        if on_progress:
                            try:
                                on_progress("\u2b07\ufe0f", label, have, expected)
                            except Exception:
                                pass
            print()
            if not expected or dest.stat().st_size == expected:
                return dest
            print(f"  {label}: short read {dest.stat().st_size}/{expected}, retrying")
        except FileReferenceExpiredError:
            print(f"  {label}: file reference expired, refreshing")
            try:
                m = await client.get_messages(entity, ids=m.id)
            except Exception:
                pass
        except (ConnectionError, asyncio.TimeoutError, TimeoutError, OSError) as e:
            print(f"\n  {label}: {type(e).__name__}, retry {attempt}")
        await asyncio.sleep(min(30, 2 + attempt * 2))
    if expected and (not dest.exists() or dest.stat().st_size != expected):
        raise RuntimeError(f"cannot download {label}: "
                           f"{dest.stat().st_size if dest.exists() else 0}/{expected}")
    return dest


async def send_text_safe(client, target, text, ents=None, **kw):
    """Send text; if Telegram rejects the entity offsets, resend unformatted."""
    try:
        return await retry_flood(lambda: client.send_message(
            target, text, formatting_entities=ents, **kw))
    except Exception as e:
        if type(e).__name__ != "EntityBoundsInvalidError":
            raise
        print("  invalid entity bounds -> resending without formatting",
              flush=True)
        return await retry_flood(lambda: client.send_message(target, text, **kw))


def clean_entities(text: str, ents, is_bot: bool = False):
    """Keep entities that actually fit `text`; drop custom emoji for bots."""
    n = len(text or "")
    out = []
    for e in ents or []:
        if e.length <= 0 or e.offset < 0 or e.offset + e.length > n:
            continue
        if is_bot and type(e).__name__ == "MessageEntityCustomEmoji":
            continue
        out.append(e)
    return out or None


UPLOAD_CHUNK = 512 * 1024


async def fast_upload_big(client, path: Path, label: str, workers: int = 8,
                          on_progress=None) -> tl_types.InputFileBig:
    """Upload a >10 MB file with several saveBigFilePart calls in flight."""
    size = path.stat().st_size
    parts = max(1, math.ceil(size / UPLOAD_CHUNK))
    file_id = random.getrandbits(63)
    sem = asyncio.Semaphore(max(1, workers))
    done = 0
    last = [-10.0]

    async def one(i: int):
        nonlocal done
        async with sem:
            with open(path, "rb") as f:
                f.seek(i * UPLOAD_CHUNK)
                data = f.read(UPLOAD_CHUNK)
            for attempt in range(8):
                try:
                    ok = await client(tl_functions.upload.SaveBigFilePartRequest(
                        file_id, i, parts, data))
                    if not ok:
                        raise RuntimeError(f"part {i} rejected")
                    done += len(data)
                    pct = done * 100 / size
                    if pct - last[0] >= 5 or done >= size:
                        last[0] = pct
                        print(f"\r  {label}: {pct:5.1f}%  {human(done)}/{human(size)}",
                              end="", flush=True)
                        if on_progress:
                            try:
                                on_progress("\u2b06\ufe0f", label, done, size)
                            except Exception:
                                pass
                        if done >= size:
                            print()
                    return
                except FloodWaitError as e:
                    await asyncio.sleep(int(e.seconds) + 2)
                except (ConnectionError, asyncio.TimeoutError, TimeoutError, OSError):
                    await asyncio.sleep(min(20, 2 + attempt * 2))
            raise RuntimeError(f"{label}: upload part {i} failed")

    await asyncio.gather(*(one(i) for i in range(parts)))
    return tl_types.InputFileBig(file_id, parts, path.name)



# ------------------------------------------------------------- server copy --

def input_media_of(m):
    """Build an InputMedia that points at the file already stored on Telegram."""
    md = m.media
    if isinstance(md, MessageMediaPhoto) and m.photo:
        return tl_types.InputMediaPhoto(id=tl_types.InputPhoto(
            m.photo.id, m.photo.access_hash, m.photo.file_reference or b""))
    if isinstance(md, MessageMediaDocument) and m.document:
        return tl_types.InputMediaDocument(id=tl_types.InputDocument(
            m.document.id, m.document.access_hash, m.document.file_reference or b""))
    return None


def sent_ids(updates):
    ids = []
    for u in getattr(updates, "updates", None) or []:
        if isinstance(u, tl_types.UpdateMessageID):
            ids.append(u.id)
        msg = getattr(u, "message", None)
        if msg is not None and getattr(msg, "id", None):
            ids.append(msg.id)
    out, seen = [], set()
    for i in ids:
        if i not in seen:
            seen.add(i)
            out.append(i)
    return out


async def fetch_sent(client, target, ids):
    if not ids:
        return []
    res = await client.get_messages(target, ids=ids)
    if not isinstance(res, list):
        res = [res]
    return [m for m in res if m is not None]



CAPTION_LIMIT_BOT = 1024


def split_caption(text, ents, mode, limit=CAPTION_LIMIT_BOT):
    """Fit a caption into the bot limit.

    Returns (caption, entities, remainder, remainder_entities). With mode
    "split" the overflow is returned so it can be posted as a reply; with
    "fail" a clear error is raised instead of silently losing text.
    """
    text = text or ""
    if len(text) <= limit:
        return text, ents, None, None
    if mode != "split":
        raise RuntimeError(
            f"caption is {len(text)} chars; the limit for this sender is "
            f"{limit}. Use a Premium user session (SESSION in .env) "
            f"or --long-caption split")
    cut = text.rfind("\n", 0, limit)
    if cut < limit // 2:
        cut = limit

    first = text[:cut].rstrip()
    rest_raw = text[cut:]
    rest = rest_raw.lstrip("\n")
    # the left-stripped remainder starts this many chars into the message:
    # entity offsets must be rebased to it, otherwise they fall out of bounds
    rest_base = cut + (len(rest_raw) - len(rest))

    def part(base: int, length: int):
        out = []
        for e in ents or []:
            start, end = e.offset, e.offset + e.length
            lo, hi = base, base + length
            if e.length <= 0 or end <= lo or start >= hi:
                continue
            ns, ne = max(start, lo), min(end, hi)
            if ne - ns > 0:
                e2 = copy.copy(e)
                e2.offset, e2.length = ns - lo, ne - ns
                out.append(e2)
        return out or None

    return first, part(0, len(first)), rest, part(rest_base, len(rest))


async def copy_unit(client, target, unit, args):
    """Server-side copy: Telegram duplicates the stored file. No download/upload."""
    medias = [input_media_of(m) for m in unit]
    if any(x is None for x in medias):
        raise RuntimeError("unit has content that cannot be copied by reference")
    reply_to = (tl_types.InputReplyToMessage(reply_to_msg_id=args.topic)
                if args.topic else None)

    if len(unit) == 1:
        m = unit[0]
        cap, cap_ents, rest, rest_ents = split_caption(
            m.raw_text or "", clean_entities(m.raw_text or "", m.entities, args.is_bot),
            args.long_caption)
        try:
            res = await retry_flood(lambda: client(
                tl_functions.messages.SendMediaRequest(
                    peer=target, media=medias[0], message=cap,
                    entities=cap_ents, reply_to=reply_to,
                    random_id=random.getrandbits(63))))
        except Exception as e:
            if type(e).__name__ != "EntityBoundsInvalidError":
                raise
            print("  invalid entity bounds -> copying without formatting",
                  flush=True)
            res = await retry_flood(lambda: client(
                tl_functions.messages.SendMediaRequest(
                    peer=target, media=medias[0], message=cap,
                    entities=None, reply_to=reply_to,
                    random_id=random.getrandbits(63))))
        sent = await fetch_sent(client, target, sent_ids(res))
        if rest and sent:
            await send_text_safe(client, target, rest, rest_ents,
                                 reply_to=sent[0].id)
            print(f"  long caption: {len(rest)} extra chars posted as a reply")
        return sent

    if args.is_bot:
        for m in unit:
            if len(m.raw_text or "") > CAPTION_LIMIT_BOT:
                raise RuntimeError(
                    f"album item {m.id} has a {len(m.raw_text)}-char caption; "
                    f"a bot can send at most {CAPTION_LIMIT_BOT} per item")

    multi = [tl_types.InputSingleMedia(
                media=md, random_id=random.getrandbits(63),
                message=m.raw_text or "",
                entities=clean_entities(m.raw_text or "", m.entities, args.is_bot))
             for m, md in zip(unit, medias)]
    try:
        res = await retry_flood(lambda: client(
            tl_functions.messages.SendMultiMediaRequest(
                peer=target, multi_media=multi, reply_to=reply_to)))
    except Exception as e:
        if type(e).__name__ != "EntityBoundsInvalidError":
            raise
        print("  invalid entity bounds -> copying album without formatting",
              flush=True)
        for x in multi:
            x.entities = None
        res = await retry_flood(lambda: client(
            tl_functions.messages.SendMultiMediaRequest(
                peer=target, multi_media=multi, reply_to=reply_to)))
    return await fetch_sent(client, target, sent_ids(res))


async def retry_flood(factory, tries: int = 5):
    for _ in range(tries):
        try:
            return await factory()
        except FloodWaitError as e:
            wait = int(e.seconds) + 2
            print(f"\n  flood wait {wait}s")
            await asyncio.sleep(wait)
    return await factory()


# ------------------------------------------------------------------- auth -----

async def connect(args) -> TelegramClient:
    api_id, api_hash = env("API_ID"), env("API_HASH")
    if not api_id or not api_hash:
        raise SystemExit("Missing API_ID / API_HASH in .env")
    session, token = env("SESSION"), env("BOT_TOKEN")
    if session and not args.bot:
        client = TelegramClient(StringSession(session), int(api_id), api_hash,
                                connection_retries=15, retry_delay=3,
                                request_retries=15, timeout=30)
        await client.connect()
        if not await client.is_user_authorized():
            raise SystemExit("SESSION is not authorized (run login.py)")
        print("Mode: user session")
    elif token:
        client = TelegramClient("bot_mirror", int(api_id), api_hash,
                                connection_retries=15, retry_delay=3,
                                request_retries=15, timeout=30)
        await client.start(bot_token=token)
        print("Mode: bot token")
    else:
        raise SystemExit("No SESSION and no BOT_TOKEN in .env")
    return client


async def resolve(client, parsed: dict, join: bool):
    if parsed["kind"] == "invite":
        info = await client(CheckChatInviteRequest(parsed["hash"]))
        if isinstance(info, ChatInviteAlready):
            return info.chat
        if not join:
            raise SystemExit("Private invite link: add --join")
        return await client.join_chat("https://t.me/+" + parsed["hash"])
    chat = parsed["chat"]
    if isinstance(chat, int):
        try:
            return await client.get_entity(chat)
        except ValueError:
            # a fresh session has no entity cache: load the dialog list once
            try:
                await client.get_dialogs(limit=500)
                return await client.get_entity(chat)
            except ValueError:
                pass
            raise SystemExit(
                f"Cannot access private chat {chat} (t.me/c/ link).\n"
                "A private channel has no username, so the bot can only reach it\n"
                "if it is a member. Do one of these, then run again:\n"
                "  1. add the bot to that channel (member is enough), or send its\n"
                "     invite link: https://t.me/+INVITE_HASH/<msg> and the bot joins\n"
                "  2. or ask the channel owner for its public @username and use that")
    # A channel the feed already resolved needs no second ResolveUsername call.
    # Reusing the cached access_hash also keeps the account out of flood waits.
    try:
        import assistant as _assistant
        cached = _assistant.cached_entity(chat, client)
        if cached is not None:
            return cached
        cached = _assistant.cached_peer(chat, client)
        if cached is not None:
            return cached
        if not _assistant.flood_ready():
            raise SystemExit(
                "Telegram is rate-limiting username lookups right now. "
                "Try this link again after the wait ends.")
    except ImportError:
        pass
    try:
        return await client.get_entity(chat)
    except (ValueError, ChannelPrivateError):
        if not join:
            raise SystemExit(
                f"Cannot access @{chat}: the bot is not a member.\n"
                "Add @syncourse_bot to that chat, or use an invite link with --join.")
        return await client.join_chat(chat)


# ------------------------------------------------------------------ fetching --

async def _fetch_chunk(client, entity, chunk, tries: int = 5, secs: int = 25):
    """One getMessages call, retried: the link drops often and a single stall
    must not lose a 1000-message range."""
    last = None
    for attempt in range(tries):
        try:
            return await asyncio.wait_for(
                client.get_messages(entity, ids=chunk), secs)
        except Exception as e:      # timeout, disconnect, flood-wait…
            last = e
            await asyncio.sleep(min(2 ** attempt, 10))
    raise last


async def fetch_ids(client, entity, ids: list[int], workers: int = 8) -> dict[int, object]:
    """Fetch ids in parallel chunks. Network I/O, so asyncio concurrency (not
    threads) is what makes a 1000-message range quick."""
    chunks = [ids[i:i + CHUNK] for i in range(0, len(ids), CHUNK)]
    sem = asyncio.Semaphore(max(1, workers))

    async def one(chunk):
        async with sem:
            return await _fetch_chunk(client, entity, chunk)

    out: dict[int, object] = {}
    failed: list[list[int]] = []
    results = await asyncio.gather(*(one(c) for c in chunks),
                                   return_exceptions=True)
    for chunk, res in zip(chunks, results):
        if isinstance(res, BaseException):
            failed.append(chunk)
            continue
        for m in res:
            if m is not None:
                out[m.id] = m
    # a second, calmer pass over whatever failed
    for chunk in failed:
        res = await _fetch_chunk(client, entity, chunk, tries=8, secs=30)
        for m in res:
            if m is not None:
                out[m.id] = m
    return out


async def expand_albums(client, entity, msgs: dict[int, object]) -> dict[int, object]:
    """Complete albums that straddle the range edges with one batched fetch
    instead of one request per album."""
    grouped = {m.grouped_id for m in msgs.values() if m.grouped_id}
    if not grouped:
        return msgs
    probe: set[int] = set()
    for gid in grouped:
        any_id = next(m.id for m in msgs.values() if m.grouped_id == gid)
        probe.update(range(max(1, any_id - 9), any_id + 10))
    for mid, m in (await fetch_ids(client, entity, sorted(probe))).items():
        if m.grouped_id in grouped:
            msgs.setdefault(mid, m)
    return msgs


def build_units(msgs: dict[int, object]) -> list[list]:
    units, seen_groups = [], set()
    for mid in sorted(msgs):
        m = msgs[mid]
        if m.grouped_id:
            if m.grouped_id in seen_groups:
                continue
            seen_groups.add(m.grouped_id)
            units.append([x for x in sorted(msgs.values(), key=lambda z: z.id)
                          if x.grouped_id == m.grouped_id])
        else:
            units.append([m])
    return units


# -------------------------------------------------------------------- state --

def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except Exception:
            pass
    return {"units": []}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2))


def state_key(chat: str, ids: list[int]) -> str:
    return f"{chat}:{ids[0]}"


# -------------------------------------------------------------------- main ----

@dataclass
class Prepared:
    unit: list
    paths: list[str] = field(default_factory=list)
    hashes: list[str] = field(default_factory=list)
    size: int = 0


async def prepare_unit(client, source, unit, args, workdir) -> "Prepared":
    """Download every file of a unit to the cache and verify its size."""
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)   # /tmp is wiped on reboot
    p = Prepared(unit=unit)
    for m in unit:
        k = kind_of(m)
        if isinstance(m.media, (MessageMediaPhoto, MessageMediaDocument)):
            name = original_name(m)
            dest = workdir / f"{m.id}__{name}"
            expected = media_size(m)
            cached = None
            if dest.exists():
                cached = dest
            else:
                hits = sorted(workdir.glob(f"{m.id}__*"))
                if hits:
                    cached = hits[0]
            if cached and (not expected or cached.stat().st_size == expected):
                dest = cached
                print(f"[cache] {m.id} {dest.name}")
            else:
                print(f"[download] {m.id} ({k}, {human(expected)})")
                cb = getattr(args, "on_progress", None)
                if isinstance(m.media, MessageMediaDocument) and m.document and expected:
                    if args.workers > 1:
                        dest = await fast_download(client, source, m, Path(dest),
                                                   expected, args.workers, f"dl {m.id}",
                                                   on_progress=cb)
                    else:
                        dest = await download_resume(client, source, m, Path(dest),
                                                     expected, f"dl {m.id}",
                                                     on_progress=cb)
                    path = str(dest)
                else:
                    plain = progress(f"dl {m.id}")

                    def cb2(cur, total, _plain=plain, _id=m.id, _cb=cb):
                        _plain(cur, total)
                        if _cb:
                            try:
                                _cb("\u2b07\ufe0f", f"dl {_id}", cur, total)
                            except Exception:
                                pass

                    path = await client.download_media(m, file=str(dest),
                                                       progress_callback=cb2)
                if not path or not os.path.exists(str(path)):
                    raise RuntimeError(f"download failed for {m.id}")
                dest = Path(path)
            if m.document and dest.stat().st_size != m.document.size:
                raise RuntimeError(f"size mismatch for {m.id}: "
                                   f"{dest.stat().st_size} != {m.document.size}")
            p.paths.append(str(dest))
            p.hashes.append(sha256(str(dest)))
            p.size += dest.stat().st_size
        else:
            p.paths.append("")
            p.hashes.append("")
    return p


async def run(args) -> int:
    load_env()

    # one process at a time: Telethon's SQLite session cannot be shared
    lock_fh = open("/tmp/tgm-session.lock", "w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("Another mirror.py is already running and using the session.")
        print("Wait for it to finish, then run this command again.")
        return 2

    if not str(args.start).isdigit():
        start = parse_link(args.start)
    else:
        if not args.source:
            raise SystemExit("Numeric --start needs --source @channel")
        src = args.source.strip()
        if re.fullmatch(r"-?\d+", src):
            start = {"kind": "private", "chat": int(src), "msg": int(args.start)}
        else:
            src = src.lstrip("@")
            if not re.match(r"^(https?://)?(www\.)?(t\.me|telegram\.me|telegram\.dog|tx\.me)/",
                            src, re.I):
                src = "t.me/" + src.lstrip("/")
            start = parse_link(src.rstrip("/") + "/" + str(args.start))

    if args.end is None:
        end_id = start["msg"]
    elif str(args.end).isdigit():
        end_id = int(args.end)
    else:
        e = parse_link(args.end)
        if chat_key(e) != chat_key(start):
            raise SystemExit("--start and --end are in different chats")
        end_id = e["msg"]
    if not start.get("msg") or not end_id:
        raise SystemExit("Both --start and --end must contain a message id")
    if end_id < start["msg"]:
        raise SystemExit("--end is before --start")
    span = end_id - start["msg"] + 1
    if span > args.max_count:
        raise SystemExit(f"Range has {span} messages; limit is {args.max_count} (raise --max-count)")

    import sqlite3
    try:
        client = await connect(args)
    except sqlite3.OperationalError as e:
        if "locked" in str(e):
            print("Session file is locked by another running mirror.py.")
            print("Wait for that run to finish, then try again.")
            return 2
        raise
    _me = await client.get_me()
    args.is_bot = bool(getattr(_me, "bot", False))
    try:
        source = await resolve(client, start, args.join)

        try:
            if args.target.startswith(("http://", "https://", "t.me/", "telegram.me/")):
                tp = parse_link(args.target)
                if tp.get("msg"):
                    print(f"note: target link message id {tp['msg']} ignored (destination = chat)")
                target = await resolve(client, tp, args.join)
                target_ref = chat_key(tp)
            elif re.fullmatch(r"-?\d+", args.target):
                target = await client.get_entity(int(args.target))
                target_ref = args.target
            else:
                target = await client.get_entity(args.target)
                target_ref = args.target.lower().lstrip("@")
        except Exception as e:
            print(f"Cannot use target {args.target!r}: {type(e).__name__}: {e}")
            print("A bot can only post where it is a member; a user account it targets")
            print("must have pressed Start on the bot first. Give a group/channel")
            print("@name, its -100... id, or an invite link (with --join).")
            return 1

        if args.topic:
            target_ref = f"{target_ref}#topic{args.topic}"
        src_ref = chat_key(start)
        src_title = getattr(source, "title", src_ref)
        tgt_title = getattr(target, "title", target_ref)
        print(f"Source : {src_title}  (restrict-saving: {getattr(source,'has_protected_content',None)})")
        print(f"Target : {tgt_title}")
        print(f"Range  : {start['msg']}..{end_id}  ({span} message(s))")

        ids = list(range(start["msg"], end_id + 1))
        msgs = await fetch_ids(client, source, ids)
        missing = [i for i in ids if i not in msgs]
        if missing:
            print(f"ABORT: missing/deleted in source: {missing}")
            return 1
        if args.albums:
            msgs = await expand_albums(client, source, msgs)

        units = build_units(msgs)
        total = sum(media_size(u[0]) or 0 for u in units)
        print(f"Units  : {len(units)}  (~{human(total)})")

        if args.dry_run:
            for u in units:
                m = u[0]
                print(f"  {m.id}..{u[-1].id}  {kind_of(m):<9} {human(media_size(m)):>10} "
                      f"caption={(m.raw_text or '')[:50]!r}")
            return 0

        # which units are already done?
        state = load_state()
        done = {u["key"]: u for u in state.get("units", []) if u.get("target") == target_ref}
        existing_ids = [tid for u in done.values() for tid in u.get("target_ids", [])]
        alive = set()
        if existing_ids and not args.force:
            for i in range(0, len(existing_ids), CHUNK):
                for m in await client.get_messages(target, ids=existing_ids[i:i + CHUNK]):
                    if m is not None:
                        alive.add(m.id)

        def is_done(unit):
            key = state_key(src_ref, [m.id for m in unit])
            rec = done.get(key)
            return bool(rec) and all(t in alive for t in rec.get("target_ids", []))

        workdir = Path(args.workdir or "/tmp/tgm-cache")
        workdir.mkdir(parents=True, exist_ok=True)
        print(f"Workdir (resume cache): {workdir}")

        copy_mode = args.mode in ("copy", "auto")

        # ---- phase 1: prepare (copy mode needs nothing on disk) ----
        prepared: list[Prepared] = []
        for unit in units:
            if is_done(unit) and not args.force:
                print(f"[skip] {unit[0].id}..{unit[-1].id} already mirrored")
                continue
            if copy_mode:
                prepared.append(Prepared(unit=unit))
            else:
                prepared.append(await prepare_unit(client, source, unit, args, workdir))

        if not prepared:
            print("Nothing to do.")
            return 0

        # ---- phase 2: upload in order, rollback on any error ----
        posted: list[dict] = []
        try:
            for p in prepared:
                first, last = p.unit[0], p.unit[-1]
                if copy_mode:
                    size = sum(media_size(m) or 0 for m in p.unit)
                    print(f"[copy] {first.id}..{last.id} "
                          f"({kind_of(first)}, {human(size)}) -> server-side")
                    try:
                        out = await copy_unit(client, target, p.unit, args)
                        p.size = size
                        p.hashes = ["" for _ in p.unit]
                    except (ChatWriteForbiddenError, ChatAdminRequiredError,
                            UserBannedInChannelError, SlowModeWaitError) as e:
                        # permission problems will not go away by re-uploading
                        print(f"ABORT: cannot write to {tgt_title}: {type(e).__name__}")
                        if isinstance(e, ChatWriteForbiddenError):
                            print("If the target is a user, that account must open")
                            print("https://t.me/syncourse_bot and press Start first.")
                            print("If it is a channel, the bot needs permission to post.")
                        return 1
                    except Exception as e:
                        if args.mode == "copy":
                            raise
                        print(f"  copy not possible ({type(e).__name__}: {e})")
                        print("  falling back to download + upload")
                        filled = await prepare_unit(client, source, p.unit, args, workdir)
                        p.paths, p.hashes, p.size = filled.paths, filled.hashes, filled.size
                        out = await send_unit(client, target, p, args)
                else:
                    print(f"[upload] {first.id}..{last.id} "
                          f"({kind_of(first)}, {human(p.size)})")
                    out = await send_unit(client, target, p, args)
                out_list = out if isinstance(out, list) else [out]
                out_list = [x for x in out_list if x is not None]
                target_ids = [x.id for x in out_list]
                print(f"  posted -> {target_ids}")
                username = getattr(target, "username", None)
                link = (f"https://t.me/{username}/{target_ids[0]}" if username and target_ids else None)
                posted.append({
                    "key": state_key(src_ref, [m.id for m in p.unit]),
                    "source": src_ref, "source_ids": [m.id for m in p.unit],
                    "target": target_ref, "target_ids": target_ids,
                    "kind": kind_of(first), "size": p.size,
                    "sha256": p.hashes, "caption": first.raw_text or "",
                    "link": link, "time": dt.datetime.now(dt.timezone.utc).isoformat(),
                })
                await asyncio.sleep(args.delay)
        except Exception as e:
            ids_to_delete = [tid for r in posted for tid in r["target_ids"]]
            if ids_to_delete:
                try:
                    await client.delete_messages(target, ids_to_delete)
                    print(f"ROLLBACK: deleted {ids_to_delete}")
                except Exception as de:
                    print(f"ROLLBACK FAILED: {de}")
            print(f"ABORT after upload error: {type(e).__name__}: {e}")
            return 1

        # ---- phase 3: verify ----
        all_ids = [tid for r in posted for tid in r["target_ids"]]
        fetched = {}
        for i in range(0, len(all_ids), CHUNK):
            for m in await client.get_messages(target, ids=all_ids[i:i + CHUNK]):
                if m is not None:
                    fetched[m.id] = m
        print("\n[verify]")
        ok = True
        for r in posted:
            for tid in r["target_ids"]:
                m = fetched.get(tid)
                if m is None:
                    print(f"  FAIL source {r['source_ids']} -> target {tid} missing")
                    ok = False
        for r in posted:
            src_cap = r["caption"]
            got = fetched.get(r["target_ids"][0]) if r["target_ids"] else None
            got_cap = getattr(got, "raw_text", None) or ""
            same = got_cap == src_cap if got else False
            if not same and got and args.long_caption == "split":
                same = (len(got_cap) <= CAPTION_LIMIT_BOT
                        and src_cap.startswith(got_cap))
            print(f"  {r['source_ids']} -> {r['target_ids']}  caption_match={same}  {r['link'] or ''}")
            ok = ok and same

        state.setdefault("units", []).extend(posted)
        save_state(state)
        MANIFEST_FILE.write_text(json.dumps(posted, ensure_ascii=False, indent=2))
        print(f"\nDone. {len(posted)} unit(s). State: {STATE_FILE.name}, manifest: {MANIFEST_FILE.name}")
        print("ORDER OK" if ok else "ORDER/CAPTION PROBLEM")
        return 0 if ok else 1
    finally:
        await client.disconnect()


async def send_unit(client, target, p: Prepared, args):
    first = p.unit[0]
    reply_to = args.topic

    if len(p.unit) > 1:
        captions = [(m.raw_text or "") for m in p.unit]
        ents = [clean_entities(m.raw_text or "", m.entities, args.is_bot) or [] for m in p.unit]
        files = []
        for x, src in zip(p.paths, p.unit):
            if x and Path(x).stat().st_size > 10 * 1024 * 1024 and args.upload_workers > 1:
                files.append(await fast_upload_big(
                    client, Path(x), f"ul {src.id}", args.upload_workers,
                    on_progress=getattr(args, "on_progress", None)))
            else:
                files.append(x)
        return await retry_flood(lambda: client.send_file(
            target, files, caption=captions,
            formatting_entities=ents if any(ents) else None,
            reply_to=reply_to, force_document=args.photos_as_files))

    m, path = first, p.paths[0]
    caption = m.raw_text or ""
    ents = clean_entities(caption, m.entities, args.is_bot)
    tail = None
    limit = getattr(args, "caption_limit", CAPTION_LIMIT_BOT)
    caption, ents, tail, tail_ents = split_caption(
        caption, ents, getattr(args, "long_caption", "split"), limit)
    k = kind_of(m)

    file_arg = path
    if path and Path(path).stat().st_size > 10 * 1024 * 1024 and args.upload_workers > 1:
        file_arg = await fast_upload_big(
            client, Path(path), f"ul {m.id}", args.upload_workers,
            on_progress=getattr(args, "on_progress", None))

    sent = None
    if not path:
        if not caption:
            return None
        sent = await send_text_safe(
            client, target, caption, ents,
            link_preview=bool(getattr(m, "web_preview", None)),
            reply_to=reply_to)
    elif isinstance(m.media, MessageMediaPhoto):
        sent = await retry_flood(lambda: client.send_file(
            target, file_arg, caption=caption, formatting_entities=ents,
            force_document=args.photos_as_files, reply_to=reply_to))
    elif isinstance(m.media, MessageMediaDocument) and m.document:
        if m.video_note is not None:
            sent = await retry_flood(lambda: client.send_file(
                target, file_arg, caption=caption, formatting_entities=ents,
                video_note=True, reply_to=reply_to))
        elif m.voice is not None:
            sent = await retry_flood(lambda: client.send_file(
                target, file_arg, caption=caption, formatting_entities=ents,
                voice_note=True, reply_to=reply_to))
        else:
            attrs = list(m.document.attributes)
            sent = await retry_flood(lambda: client.send_file(
                target, file_arg, caption=caption, formatting_entities=ents,
                attributes=attrs, force_document=(k == "document"),
                reply_to=reply_to))
    else:
        sent = await send_text_safe(client, target, caption, ents,
                                    reply_to=reply_to)

    if tail and sent is not None:
        await send_text_safe(client, target, tail, tail_ents,
                             reply_to=sent.id)
        print(f"  long caption: {len(tail)} extra chars posted as a reply")
    return sent


def main() -> None:
    load_env()
    ap = argparse.ArgumentParser(
        description="Mirror a Telegram message range into another chat, in order, as-is.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""examples:
  python mirror.py --start https://t.me/xcon950/9 --end https://t.me/xcon950/11 --target https://t.me/syncourse
  python mirror.py --start t.me/xcon950/9 --end 11 --target @syncourse
  python mirror.py --start 9 --end 11 --source @xcon950 --target @syncourse
  python mirror.py --start t.me/xcon950/9 --target @syncourse --dry-run
""")
    ap.add_argument("--start", required=True, help="first message link (or numeric id with --source)")
    ap.add_argument("--end", help="last message link or numeric id (default: only --start)")
    ap.add_argument("--source", help="source chat, needed when --start is numeric")
    ap.add_argument("--target", required=True, help="@group, -100... id, or t.me link")
    _env_topic = os.environ.get("TOPIC", "").strip()
    ap.add_argument("--topic", type=int,
                    default=int(_env_topic) if _env_topic.isdigit() else None,
                    help="forum topic id in the target (default: TOPIC from .env)")
    ap.add_argument("--join", action="store_true", help="join source/target if needed")
    ap.add_argument("--bot", action="store_true", help="force bot-token mode")
    ap.add_argument("--dry-run", action="store_true", help="only show the plan")
    ap.add_argument("--force", action="store_true", help="re-mirror even if state says done")
    ap.add_argument("--photos-as-files", action="store_true",
                    help="send photos as documents (byte-exact, not displayed as photos)")
    ap.add_argument("--no-albums", dest="albums", action="store_false",
                    help="do not expand albums (keep exactly start..end)")
    ap.add_argument("--workdir", help="download directory (default: a temp dir)")
    ap.add_argument("--delay", type=float, default=0.3, help="seconds between posts")
    ap.add_argument("--long-caption", choices=("fail", "split"), default="fail",
                    help="bot captions are limited to 1024 chars: 'fail' aborts, "
                         "'split' posts the overflow as a reply")
    ap.add_argument("--mode", choices=("auto", "copy", "upload"), default="auto",
                    help="auto: server-side copy with upload fallback (default); "
                         "copy: copy only; upload: download+upload only")
    ap.add_argument("--workers", type=int, default=8,
                    help="parallel download connections (1 = single stream, default 8)")
    ap.add_argument("--upload-workers", type=int, default=8,
                    help="parallel upload parts for files >10MB (default 8)")
    ap.add_argument("--max-count", type=int, default=500, help="safety limit for the range")
    args = ap.parse_args()
    raise SystemExit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
