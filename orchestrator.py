#!/usr/bin/env python3
"""orchestrator.py — one front door that plans and delegates.

The planner is deliberately small and deterministic. It turns a request into
one or more capability tasks, runs independent ones in parallel, and merges
the results. A model can be added later for ambiguous requests; the contract
does not change.

    plan("what did my class post today")
        -> {"action": "run", "tasks": [{"kind": "class.today", ...}]}
    plan("mirror https://t.me/x/1 https://t.me/x/2")
        -> {"action": "mirror", "links": [...]}
    await run("status")
        -> {"action": "run", "text": "...", "tasks": [...]}
"""

from __future__ import annotations

import json
import re

import capabilities
import tasks

_LINK = re.compile(r"https?://t\.me/[^\s]+", re.I)

_RECENCY = re.compile(
    r"\b(today|yesterday|tonight|new|latest|recent|update|updates|"
    r"happened|posted|post|now)\b", re.I)
_CLASS = re.compile(
    r"\b(class|classes|lecture|course|courses|exam|exams|quiz|quizzes|"
    r"assignment|assignments|instructor|material|materials|semester)\b", re.I)
_FEED = re.compile(
    r"\b(feed|digest|jobs?|internships?|scholarships?|news|activity|"
    r"opportunit(?:y|ies)|what'?s new)\b", re.I)
_STATUS = re.compile(r"\b(status|health|healthy|alive|running|uptime)\b", re.I)
_DRAFT = re.compile(r"\b(draft|reply|respond|answer)\b", re.I)
_SCHEDULE = re.compile(r"\b(schedule|timetable|time\s*table)\b", re.I)
_MATERIAL = re.compile(
    r"\b(materials?|files?|pdfs?|slides?|handouts?|notes?)\b", re.I)
_EXAMS = re.compile(r"\b(exams?|midterms?|finals?|quizzes?|quiz)\b", re.I)
_WHEN = re.compile(
    r"\b(when|date|dates|next|upcoming|schedule|timetable|time)\b", re.I)
_TOMORROW = re.compile(r"\btomorrow\b", re.I)
_ASSIGN = re.compile(
    r"\b(assignments?|homeworks?|submissions?|deadlines?)\b", re.I)
_DUE = re.compile(r"\bdue\b", re.I)
_HAPPENED = re.compile(r"\b(what happened|happened|activity|recap)\b", re.I)
_WEEK = re.compile(
    r"\b(this week|last week|few days|past few days|history|recap)\b", re.I)
_YESTERDAY = re.compile(r"\byesterday\b", re.I)

_HEAD = {
    "feed.digest": "🗞️ **Feed**",
    "class.today": "🎓 **Class**",
    "class.search": "🔎 **Class search**",
    "class.schedule": "🗓️ **Schedule**",
    "class.exams": "📝 **Exams**",
    "class.materials": "📄 **Materials**",
    "class.assignments": "📌 **Assignments**",
    "day.history": "🗂 **History**",
    "dm.draft": "✍️ **Draft**",
    "assistant.status": "📊 **Status**",
    "mirror.plan": "🪞 **Mirror**",
}


def _rule_tasks(request: str) -> list[dict]:
    """Deterministic routing from keywords. Empty means 'no rule matched'."""
    found: list[dict] = []

    def add(kind: str, payload: dict | None = None):
        if any(t["kind"] == kind for t in found):
            return
        found.append({"kind": kind, "payload": payload or {}})

    if _STATUS.search(request):
        add("assistant.status")

    if _SCHEDULE.search(request):
        add("class.schedule",
            {"offset": 1 if _TOMORROW.search(request) else 0})

    if _MATERIAL.search(request):
        add("class.materials", {"days": 30, "term": request})

    if _EXAMS.search(request) and _WHEN.search(request):
        add("class.exams", {"term": request})

    if _ASSIGN.search(request):
        add("class.assignments", {"days": 14, "term": request})
    elif _DUE.search(request) and not found:
        # "anything due soon?" is wider than assignments: the class brief
        # already lists both exams and assignments.
        add("class.today", {"days": 7})

    if _WEEK.search(request) and not found:
        add("day.history", {"days": 5})
    elif _HAPPENED.search(request) or _FEED.search(request):
        add("feed.digest",
            {"offset": 1 if _YESTERDAY.search(request) else 0, "limit": 18})

    if _CLASS.search(request):
        if _RECENCY.search(request):
            add("class.today", {"days": 7})
        elif not any(t["kind"] in ("class.exams", "class.materials",
                                   "class.schedule", "class.assignments",
                                   "day.history") for t in found):
            add("class.search", {"query": request, "limit": 6, "days": 30})

    if _DRAFT.search(request) and not found:
        add("dm.draft", {"text": request, "mode": "draft"})

    return found


def _default_tasks(request: str) -> list[dict]:
    # Unknown intent: search the class knowledge first, it is the widest
    # grounded corpus the assistant has.
    return [{"kind": "class.search",
             "payload": {"query": request, "limit": 6, "days": 30}}]


_FOLLOWUP_HEAD = re.compile(
    r"^(and|also|then|what about|how about|what of|same|only|for|just)\b",
    re.I)
_NEW_TOPIC = re.compile(
    r"^(who|why|how|what|when|where|which|explain|tell|show|find|search|"
    r"list|give|describe)\b", re.I)
_DAYWORD = re.compile(
    r"\b(today|tomorrow|tonight|yesterday|this week|next week|last week)\b",
    re.I)


def _looks_like_followup(request: str) -> bool:
    """A short continuation that only changes the subject or the day.

    Rules run first. This only decides what to do when no rule matched and
    the caller has a previous plan: "what about formal?" or "and tomorrow?".
    A fresh question ("who teaches formal?") keeps its own intent.
    """
    text = (request or "").strip()
    if not text or len(text) > 80:
        return False
    if _FOLLOWUP_HEAD.search(text):
        return True
    if _NEW_TOPIC.search(text):
        return False
    if _DAYWORD.search(text):
        return True
    try:
        import assistant as A
        return bool(A._course_labels(text))
    except Exception:
        return False


def followup_tasks(request: str, previous: list[dict] | None) -> list[dict]:
    """Reuse the previous capabilities, swapping in the new subject/day.

    This keeps the conversation on the same capability instead of falling
    back to a generic search. The subject is carried as the new request, so
    course extraction still happens in the capability, not here.
    """
    if not previous or not _looks_like_followup(request):
        return []
    low = (request or "").lower()
    feed_offset = 1 if "yesterday" in low else 0
    schedule_offset = -1 if "yesterday" in low else (1 if "tomorrow" in low else 0)
    out = []
    for item in previous:
        kind = str(item.get("kind") or "")
        if not kind:
            continue
        payload = dict(item.get("payload") or {})
        if kind == "class.schedule":
            payload["offset"] = schedule_offset
        elif kind == "feed.digest":
            payload["offset"] = feed_offset
        elif "term" in payload:
            payload["term"] = request
        elif "query" in payload:
            payload["query"] = request
        out.append({"kind": kind, "payload": payload})
    return out


def plan(request: str) -> dict:
    """A deterministic plan: one or more tasks, or a front-door action."""
    request = (request or "").strip()
    if not request:
        return {"action": "run", "tasks": []}

    links = _LINK.findall(request)
    if links:
        return {"action": "mirror", "links": links,
                "tasks": [{"kind": "mirror.plan", "payload": {"links": links}}]}

    found = _rule_tasks(request)
    return {"action": "run", "tasks": found or _default_tasks(request)}


async def _model_tasks(request: str,
                       previous: list[dict] | None = None) -> list[dict]:
    """Ask the model to pick capabilities only when no rule matched."""
    try:
        import assistant as A
        if not A.llm_ready():
            return []
        rows = capabilities.describe()
        catalog = "\n".join(
            f"- {r['kind']}: {r['description']}"
            + (f" (e.g. {r['examples'][0]})" if r.get("examples") else "")
            for r in rows)
        system = (
            "You route one request to a small set of capabilities. Return "
            "JSON only, shaped like {\"tasks\":[{\"kind\":\"...\","
            "\"payload\":{...}}]}. Use 1-3 tasks and only kinds from the "
            "list. If nothing fits, return {\"tasks\":[]}.")
        context = ""
        if previous:
            context = ("\nPrevious turn: " + json.dumps(previous)
                       + "\nA short follow-up keeps the previous capability "
                         "unless it clearly asks for something else.")
        user = f"Capabilities:\n{catalog}{context}\n\nRequest: {request}"
        out = await A.llm_json(system, user, {"tasks": []}, fast=True,
                               max_tokens=300, temperature=0.1)
        allowed = {r["kind"] for r in rows}
        picked = []
        for item in (out.get("tasks") or [])[:3]:
            if not isinstance(item, dict):
                continue
            kind = str(item.get("kind") or "")
            payload = item.get("payload")
            if kind in allowed and isinstance(payload, dict):
                picked.append({"kind": kind, "payload": payload})
        return picked
    except Exception:
        return []


async def plan_smart(request: str,
                     previous: list[dict] | None = None) -> dict:
    """Rules first; then a follow-up; the model only for the rest."""
    request = (request or "").strip()
    if not request:
        return {"action": "run", "tasks": []}
    links = _LINK.findall(request)
    if links:
        return {"action": "mirror", "links": links,
                "tasks": [{"kind": "mirror.plan", "payload": {"links": links}}]}
    found = _rule_tasks(request)
    if found:
        return {"action": "run", "tasks": found}
    follow = followup_tasks(request, previous)
    if follow:
        return {"action": "run", "tasks": follow}
    picked = await _model_tasks(request, previous=previous)
    return {"action": "run", "tasks": picked or _default_tasks(request)}


def _merge(results: list[dict]) -> str:
    blocks = []
    for item in results:
        text = (item.get("text") or "").strip()
        if not text:
            continue
        head = _HEAD.get(item.get("kind") or "")
        if head and len(results) > 1:
            blocks.append(f"{head}\n{text}")
        else:
            blocks.append(text)
    return "\n\n".join(blocks)


async def run(request: str, owner: str | None = None,
              timeout: float = 90,
              previous: list[dict] | None = None) -> dict:
    """Plan, enqueue, run, and merge. Never raises for a normal request."""
    capabilities.register_all()
    p = await plan_smart(request, previous=previous)
    if p["action"] == "mirror":
        # The interactive mirror needs the front-door event (target, topic,
        # confirmation). The caller executes it; the orchestrator only
        # recognises the intent and returns the parsed links.
        return {"action": "mirror", "links": p["links"],
                "text": "Mirror request recognised."}
    if not p["tasks"]:
        return {"action": "run", "text": "", "tasks": [], "results": [],
                "plan": []}

    ids = []
    for item in p["tasks"]:
        ids.append(tasks.enqueue(item["kind"], item.get("payload") or {},
                                 owner=owner, max_attempts=1))
    await tasks.run_until(ids, timeout=timeout)

    results = []
    for tid in ids:
        row = tasks.get(tid)
        if row is None:
            continue
        if row["status"] == "done":
            try:
                out = json.loads(row.get("result") or "{}")
            except Exception:
                out = {"text": row.get("result") or ""}
            out["kind"] = row["kind"]
            results.append(out)
        else:
            results.append({"kind": row["kind"],
                            "text": f"⚠️ {row['kind']} failed: "
                                    f"{row.get('error') or row['status']}"})
    return {"action": "run", "text": _merge(results), "tasks": ids,
            "results": results, "plan": p["tasks"]}


def help_text() -> str:
    rows = capabilities.describe()
    lines = ["🧠 **Agent** — ask once, I delegate.",
             "",
             "I can route to these capabilities:"]
    for row in rows:
        example = (row.get("examples") or [""])[0]
        lines.append(f"• **{row['kind']}** — {row['description']}"
                     + (f"\n  `{example}`" if example else ""))
    lines += ["",
              "Try:",
              "`/agent what did my class post today`",
              "`/agent what's my schedule tomorrow`",
              "`/agent any materials for wireless`",
              "`/agent what's new in my feed`",
              "`/agent explain the wireless exam chapters`",
              "`/agent mirror https://t.me/channel/10 https://t.me/channel/20`"]
    return "\n".join(lines)
