#!/usr/bin/env python3
"""simulate.py — fake-event checks for the assistant, no Telegram needed.

The service is not touched. Every check runs against a throwaway copy of
`assistant.db`, with the model switched off, so the result is deterministic.

    ./.venv/bin/python simulate.py          # fast, offline checks
    ./.venv/bin/python simulate.py --rag    # also exercise the live index

What it covers:
    dates       relative words resolved against the post's own timestamp
    routing     learned/seed phrasings and the phrases that must stay silent
    review      class notices with no date, and chatter that must be ignored
    prompts     save / activate / roll back a versioned prompt
    commands    /prompts /intent /review /eval through a fake event
    chat        the same fake event the real DM handler receives
    buttons     command-centre groups and prompt callback data
    rag         (--rag) light, dense+rerank and long-RAG live smoke

Exit code is 0 only when every check passes.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
TMP = Path("/tmp/opencode")


def load_env() -> None:
    env = HERE / ".env"
    if not env.exists():
        return
    for line in env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def use_temp_db() -> Path:
    """Copy the real database so a simulation can never write to it."""
    TMP.mkdir(parents=True, exist_ok=True)
    dest = TMP / f"simulate-{os.getpid()}-{int(time.time())}.db"
    src = HERE / "assistant.db"
    if src.exists():
        source = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        target = sqlite3.connect(dest)
        source.backup(target)
        target.close()
        source.close()
    return dest


load_env()
import assistant as A          # noqa: E402
import bot_ui as B              # noqa: E402
import evals                    # noqa: E402

DB_COPY = use_temp_db()
A.DB_FILE = DB_COPY
A._STORE = None

PASS: list[str] = []
FAIL: list[tuple[str, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    if ok:
        PASS.append(name)
        print(f"  \033[32mok\033[0m   {name}"
              + (f" · {detail}" if detail else ""))
    else:
        FAIL.append((name, detail))
        print(f"  \033[31mFAIL\033[0m {name}"
              + (f" · {detail}" if detail else ""))


class FakeEvent:
    """The smallest event shape `command`, `chat` and `run_command_button` use."""

    def __init__(self, text: str = "", data: str = "", uid: int = 2078574296):
        self.raw_text = text
        self.message = SimpleNamespace(message=text)
        self.sender_id = uid
        self.client = object()
        self.data = data.encode()
        self.text: str | None = None
        self.buttons = None
        self.answers: list[str] = []

    async def respond(self, text, buttons=None, **_kw):
        self.text = text
        self.buttons = buttons
        return self

    async def reply(self, text, **_kw):
        self.text = text
        return self

    async def edit(self, text, buttons=None, **_kw):
        self.text = text
        self.buttons = buttons
        return self

    async def answer(self, text="", **_kw):
        self.answers.append(text)
        return self


def cb_data(button) -> bytes:
    """Inline callback payload, across Telethon button shapes."""
    return (getattr(getattr(button, "type", None), "data", None) or b"")


def test_dates() -> None:
    print("\n\033[1mdates\033[0m")
    base = dt.datetime(2026, 11, 28, 12, 0)
    cases = [
        ("9 Dec", "2026-12-09"),
        ("25/12", "2026-12-25"),
        ("20/11", "2027-11-20"),      # day/month already passed → next year
        ("1/12/26", "2026-12-01"),
        ("tomorrow", "2026-11-29"),
        ("in 11 days", "2026-12-09"),
        ("in two weeks", "2026-12-12"),
        ("next Wednesday", "2026-12-02"),
        ("today", "2026-11-28"),
        ("the exam was hard", ""),
        ("No exam date has been announced yet", ""),
    ]
    for text, want in cases:
        got = A._notice_date(text, base)
        got = got.isoformat() if got else ""
        check(f"_notice_date({text!r})", got == want, f"{got or 'none'} "
              f"(want {want or 'none'})")
    for day, want in [
        (dt.date(2026, 12, 9), "11 days from today"),
        (dt.date(2026, 11, 20), "8 days ago"),
        (dt.date(2026, 11, 28), "today"),
        (dt.date(2026, 10, 20), "about a month ago"),
    ]:
        got = A._relative_day(day)
        check(f"_relative_day({day})", want in got, got)


def test_routing() -> None:
    print("\n\033[1mrouting\033[0m")
    for text, want in evals.INTENT_CASES:
        got = A.match_intent(text)
        check(f"match_intent({text!r})", got == want,
              f"{got or 'none'} (want {want or 'none'})")


def test_review() -> None:
    print("\n\033[1mreview queue\033[0m")
    for text, want in evals.REVIEW_CASES:
        got = bool(A.review_worthy(text))
        check(f"review_worthy({text!r})", got == want,
              "queue" if got else "ignore")


def test_prompts() -> None:
    print("\n\033[1mprompt versions\033[0m")
    for name in A.PROMPT_DEFAULTS:
        body = A.active_prompt(name)
        check(f"built-in {name}", len(body) >= 80 and "json" in body.lower())
    before = A.active_prompt("rag.answer")
    body = ("You answer only from the numbered class posts and never invent a "
            "date. Reply JSON only: {\"answer\":\"\",\"cites\":[]}. "
            "Simulation version, long enough to be saved.")
    vid = A.prompt_save("rag.answer", body, note="simulation")
    check("save a version", bool(vid), f"v{vid}")
    check("short body rejected", A.prompt_save("rag.answer", "too short") == 0)
    check("unknown name rejected", A.prompt_save("rag.nope", body) == 0)
    check("activate version", A.prompt_activate("rag.answer", vid))
    check("active body changed", A.active_prompt("rag.answer") == body)
    card = A.prompt_detail_card("rag.answer")
    check("detail shows active version", f"v{vid}" in card and "active" in card)
    check("reset to built-in", A.prompt_reset("rag.answer"))
    check("built-in restored", A.active_prompt("rag.answer") == before)
    buttons = A.prompt_buttons()
    check("prompt buttons carry pm: callbacks",
          bool(buttons) and all(
              cb_data(b).startswith(b"pm:") or cb_data(b) == b"menu:home"
              for row in buttons for b in row))
    detail = A.prompt_detail_buttons("rag.answer")
    check("detail has built-in callback",
          any(cb_data(b).startswith(b"pr:") for row in detail for b in row))


async def test_commands() -> None:
    print("\n\033[1mcommands\033[0m")
    ev = FakeEvent()
    ok = await A.command(ev, "/prompts", [])
    check("/prompts handled", ok and ev.text and "Prompt versions" in ev.text,
          (ev.text or "").splitlines()[0] if ev.text else "no text")
    check("/prompts buttons", bool(ev.buttons))

    ev = FakeEvent()
    ok = await A.command(ev, "/intent", [])
    check("/intent handled", ok and ev.text and "Intent routing" in ev.text,
          (ev.text or "").splitlines()[0] if ev.text else "no text")

    ev = FakeEvent()
    ok = await A.command(ev, "/review", [])
    check("/review handled", ok and ev.text and "review" in ev.text.lower(),
          (ev.text or "").splitlines()[0] if ev.text else "no text")

    ev = FakeEvent()
    ok = await A.command(ev, "/eval", [])
    check("/eval handled", ok and ev.text and "Eval" in ev.text,
          (ev.text or "").splitlines()[0] if ev.text else "no text")

    ev = FakeEvent("/prompts show rag.answer")
    ok = await A.command(ev, "/prompts", ["show", "rag.answer"])
    check("/prompts show", ok and ev.text and "rag.answer" in ev.text,
          (ev.text or "").splitlines()[0] if ev.text else "no text")

    ev = FakeEvent("/prompts add rag.deep <body>")
    ok = await A.command(ev, "/prompts", ["add", "rag.deep", "<body>"])
    check("/prompts add rejects a short body", ok and ev.text
          and "Could not save" in ev.text,
          (ev.text or "").splitlines()[0] if ev.text else "no text")


async def test_chat() -> None:
    print("\n\033[1mchat (model off)\033[0m")
    old = A.llm_ready
    A.llm_ready = lambda: False
    try:
        ev = FakeEvent()
        await A.chat(None, 999001, "when is the wireless exam", ev)
        text = ev.text or ""
        check("wireless exam question answers from real posts",
              "wireless" in text.lower() and "2031" not in text,
              text.splitlines()[0] if text else "no text")
        ev = FakeEvent()
        await A.chat(None, 999001, "what did we cover in wireless", ev)
        text = ev.text or ""
        check("coverage question reads real posts",
              "wireless" in text.lower(), text.splitlines()[0] if text else "no text")
        ev = FakeEvent()
        await A.chat(None, 999001, "tell me a joke", ev)
        check("off-topic chat does not crash", bool(ev.text),
              (ev.text or "").splitlines()[0] if ev.text else "no text")
        ev = FakeEvent()
        await A.chat(None, 999001, "remember simulation marker 42", ev)
        check("remember saves to the temp database",
              "Saved" in (ev.text or "") or "Already known" in (ev.text or ""),
              (ev.text or "").splitlines()[0] if ev.text else "no text")
    finally:
        A.llm_ready = old


async def test_buttons() -> None:
    print("\n\033[1mbuttons\033[0m")
    system = next(g for g in B.CMD_GROUPS if g[0] == "system")
    cmds = [c for _icon, _name, c in system[4]]
    check("command centre has prompts", "prompts" in cmds)
    check("command centre describes prompts", "prompts" in B.CMD_DESC)
    ev = FakeEvent()
    await B.run_command_button(ev, "prompts")
    check("Prompts button renders a card",
          bool(ev.text) and "Prompt versions" in (ev.text or ""),
          (ev.text or "").splitlines()[0] if ev.text else "no text")


async def test_rag() -> None:
    print("\n\033[1mrag (live)\033[0m")
    engine = A.rag_engine()
    stats = engine.stats()
    check("index is populated", stats["chunks"] > 1000, str(stats["chunks"]))
    t0 = time.time()
    hits = engine.search_sync("wireless mid exam date", 5)
    check("light+graph search", bool(hits), f"{len(hits)} hits · "
          f"{time.time() - t0:.2f}s")
    t0 = time.time()
    hits = await engine.search("when is the wireless exam", 5,
                               fast=False, rerank=True)
    check("hybrid+dense+rerank", bool(hits), f"{len(hits)} hits · "
          f"{time.time() - t0:.2f}s")
    res = await engine.answer("when is the wireless exam")
    check("cited answer", bool(res.get("answer")), res["answer"][:80])
    check("no invented date in answer", not res.get("bad"), str(res.get("bad")))
    t0 = time.time()
    deep = await engine.deep_summary("what changed in my classes recently")
    check("long RAG summary", bool(deep.get("answer")),
          f"{len(deep.get('sources') or [])} sources · "
          f"{time.time() - t0:.2f}s")


async def main() -> int:
    parser = argparse.ArgumentParser(description="Fake-event simulation")
    parser.add_argument("--rag", action="store_true",
                        help="also run live index, rerank and long-RAG checks")
    args = parser.parse_args()

    print(f"simulating on {DB_COPY}")
    test_dates()
    test_routing()
    test_review()
    test_prompts()
    await test_commands()
    await test_chat()
    await test_buttons()
    if args.rag:
        await test_rag()

    print(f"\n{len(PASS)} passed · {len(FAIL)} failed")
    if FAIL:
        for name, detail in FAIL:
            print(f"  FAIL {name} · {detail}")
        return 1
    return 0


if __name__ == "__main__":
    try:
        code = asyncio.run(main())
    finally:
        for suffix in ("", "-wal", "-shm"):
            try:
                Path(str(DB_COPY) + suffix).unlink()
            except FileNotFoundError:
                pass
    sys.exit(code)
