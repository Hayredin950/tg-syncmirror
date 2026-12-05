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

_HEAD = {
    "feed.digest": "🗞️ **Feed**",
    "class.today": "🎓 **Class**",
    "class.search": "🔎 **Class search**",
    "dm.draft": "✍️ **Draft**",
    "assistant.status": "📊 **Status**",
    "mirror.plan": "🪞 **Mirror**",
}


def plan(request: str) -> dict:
    """A deterministic plan: one or more tasks, or a front-door action."""
    request = (request or "").strip()
    if not request:
        return {"action": "run", "tasks": []}

    links = _LINK.findall(request)
    if links:
        return {"action": "mirror", "links": links,
                "tasks": [{"kind": "mirror.plan", "payload": {"links": links}}]}

    found: list[dict] = []

    def add(kind: str, payload: dict | None = None):
        if any(t["kind"] == kind for t in found):
            return
        found.append({"kind": kind, "payload": payload or {}})

    if _STATUS.search(request):
        add("assistant.status")

    if _CLASS.search(request):
        if _RECENCY.search(request):
            add("class.today", {"days": 7})
        else:
            add("class.search", {"query": request, "limit": 6, "days": 30})

    if _FEED.search(request):
        add("feed.digest", {"offset": 0, "limit": 18})

    if _DRAFT.search(request) and not found:
        add("dm.draft", {"text": request, "mode": "draft"})

    if not found:
        # Unknown intent: search the class knowledge first, it is the widest
        # grounded corpus the assistant has.
        add("class.search", {"query": request, "limit": 6, "days": 30})

    return {"action": "run", "tasks": found}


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
              timeout: float = 90) -> dict:
    """Plan, enqueue, run, and merge. Never raises for a normal request."""
    capabilities.register_all()
    p = plan(request)
    if p["action"] == "mirror":
        # The interactive mirror needs the front-door event (target, topic,
        # confirmation). The caller executes it; the orchestrator only
        # recognises the intent and returns the parsed links.
        return {"action": "mirror", "links": p["links"],
                "text": "Mirror request recognised."}
    if not p["tasks"]:
        return {"action": "run", "text": "", "tasks": [], "results": []}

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
            "results": results}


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
              "`/agent what's new in my feed`",
              "`/agent explain the wireless exam chapters`",
              "`/agent mirror https://t.me/channel/10 https://t.me/channel/20`"]
    return "\n".join(lines)
