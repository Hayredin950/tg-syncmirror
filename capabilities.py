#!/usr/bin/env python3
"""capabilities.py — the app's responsibilities as callable capabilities.

Each capability is one real thing the assistant already does, exposed through
the task bus with a small, stable contract:

    kind            payload                         result
    feed.digest     {offset, limit}                 {text}
    class.today     {days}                          {text}
    class.search    {query, limit, days, fast}      {text, query}
    dm.draft        {text, mode, peer}              {reply, react, why}
    assistant.status {}                             {text, counts}
    mirror.plan     {links}                         {text, links}

The handlers are thin adapters. They call the same functions the running bot
uses, so there is no second implementation to drift.
"""

from __future__ import annotations

import datetime as dt
import time

import assistant as A
import mirror as M
import tasks

CAPABILITIES: dict[str, dict] = {}


def _add(kind: str, description: str, handler, examples: list[str] | None = None):
    CAPABILITIES[kind] = {
        "kind": kind,
        "description": description,
        "examples": examples or [],
    }
    tasks.register(kind, handler)


def register_all() -> None:
    """Idempotent: safe to call from the orchestrator on every request."""
    if CAPABILITIES:
        return
    _add("feed.digest",
         "What happened today/yesterday across the feed and activity log",
         _feed_digest,
         ["what's new today", "what happened yesterday"])
    _add("class.today",
         "The short class brief: exams, cancellations, materials, assignments",
         _class_today,
         ["what did my class post today", "any class updates"])
    _add("class.search",
         "Search the indexed class posts and answer from them",
         _class_search,
         ["explain the wireless exam chapters", "what did the instructor say"])
    _add("class.schedule",
         "The day's schedule and the exams on it",
         _class_schedule,
         ["what's my schedule tomorrow", "what classes do I have tomorrow"])
    _add("class.exams",
         "Exam dates, countdowns and what they cover",
         _class_exams,
         ["when is the wireless exam", "next exams"])
    _add("class.materials",
         "Files posted for each course",
         _class_materials,
         ["any materials for wireless", "show the course files"])
    _add("class.assignments",
         "Assignments and homework that were actually announced",
         _class_assignments,
         ["any assignments due", "homework this week"])
    _add("day.history",
         "A day-by-day recap of class and feed activity",
         _day_history,
         ["what happened this week", "show the last few days"])
    _add("dm.draft",
         "Write a reply in the owner's voice for a private message",
         _dm_draft,
         ["draft a reply to 'are we meeting?'"])
    _add("assistant.status",
         "Service and data status",
         _status,
         ["status", "is everything healthy"])
    _add("mirror.plan",
         "Recognise Telegram message links and describe the mirror plan",
         _mirror_plan,
         ["mirror https://t.me/channel/10 https://t.me/channel/20"])


def describe() -> list[dict]:
    register_all()
    return [dict(v) for v in CAPABILITIES.values()]


def _feed_digest(p: dict) -> dict:
    offset = int(p.get("offset") or 0)
    limit = int(p.get("limit") or 18)
    text = A.activity_digest(offset, limit).strip()
    if not text:
        text = ("No activity recorded for that day yet. "
                "Run /feed now or /digest to refresh.")
    return {"text": text, "offset": offset}


def _class_today(p: dict) -> dict:
    days = int(p.get("days") or 7)
    return {"text": A.class_brief_card(days)}


async def _class_search(p: dict) -> dict:
    query = str(p.get("query") or "").strip()
    if not query:
        return {"text": "Tell me what to look for in the class posts.",
                "query": ""}
    limit = int(p.get("limit") or 6)
    days = int(p.get("days") or 30)
    fast = bool(p.get("fast", True))
    block = ""
    try:
        block = await A.rag_context(query, limit, fast=fast, days=days)
    except Exception as e:
        A.log(f"capability class.search: {type(e).__name__}: {e}")
    if not (block or "").strip():
        block = A.class_knowledge_context(query, limit, days)
    return {"text": (block or "").strip()
            or "Nothing in the class posts matches that yet.", "query": query}


def _class_schedule(p: dict) -> dict:
    offset = int(p.get("offset") or 0)
    day = dt.date.today() + dt.timedelta(days=offset)
    return {"text": A.schedule_card(day), "offset": offset}


def _class_exams(p: dict) -> dict:
    request = str(p.get("term") or "")
    term = A._exam_course(request) or ""
    return {"text": A.exam_brief_card(term), "term": term}


def _class_materials(p: dict) -> dict:
    days = int(p.get("days") or 30)
    term = str(p.get("term") or "")
    return {"text": A.class_materials_card(days, term), "days": days}


def _class_assignments(p: dict) -> dict:
    days = int(p.get("days") or 14)
    term = str(p.get("term") or "")
    return {"text": A.class_assignments_card(term, days), "days": days}


def _day_history(p: dict) -> dict:
    days = int(p.get("days") or 5)
    return {"text": A.history_card(days), "days": days}


async def _dm_draft(p: dict) -> dict:
    info = await A.make_reply(str(p.get("text") or ""),
                              mode=str(p.get("mode") or "draft"),
                              peer=p.get("peer"))
    return info


def _status(_p: dict) -> dict:
    counts = {}
    try:
        c = A.db()
        for name, sql in (
                ("sources", "select count(*) from sources"),
                ("class_posts", "select count(*) from class_knowledge"),
                ("activity", "select count(*) from activity"),
                ("chat_turns", "select count(*) from chat")):
            try:
                counts[name] = c.execute(sql).fetchone()[0]
            except Exception:
                counts[name] = None
        try:
            counts["rag_chunks"] = A.rag_engine().stats().get("chunks")
        except Exception:
            counts["rag_chunks"] = None
    except Exception as e:
        A.log(f"capability status: {type(e).__name__}: {e}")
    counts["tasks"] = tasks.stats()
    lines = [f"**{k.replace('_', ' ')}**: {v}" for k, v in counts.items()
             if not isinstance(v, dict)]
    if counts.get("tasks"):
        lines.append("**tasks**: " + ", ".join(
            f"{k} {v}" for k, v in counts["tasks"].items()))
    lines.append(f"**now**: {time.strftime('%Y-%m-%d %H:%M')}")
    return {"text": "📊 **Status**\n" + "\n".join(f"• {x}" for x in lines),
            "counts": counts}


def _mirror_plan(p: dict) -> dict:
    links = [str(x) for x in (p.get("links") or [])]
    parsed = []
    for link in links:
        try:
            item = M.parse_link(link)
        except Exception:
            item = None
        if item and item.get("msg"):
            parsed.append(item)
    if not parsed:
        return {"text": "No Telegram message links with a message id found.",
                "links": []}
    first, last = parsed[0], parsed[-1]
    span = abs(int(last["msg"]) - int(first["msg"])) + 1
    return {
        "text": (f"{len(parsed)} link(s) · range {first['msg']} → {last['msg']}"
                 f" · about {span} post(s). Send them normally to mirror."),
        "links": parsed,
    }
