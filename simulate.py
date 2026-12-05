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
import tasks as T               # noqa: E402
import capabilities as C        # noqa: E402
import orchestrator as O        # noqa: E402

DB_COPY = use_temp_db()
A.DB_FILE = DB_COPY
A._STORE = None
# Tests may toggle settings; never let that touch the real settings file.
A.SETTINGS_FILE = TMP / f"simulate-settings-{os.getpid()}.json"
T.set_db(DB_COPY)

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
        got = A._relative_day(day, today=dt.date(2026, 11, 28))
        check(f"_relative_day({day})", want in got, got)
    # a day word must never silently become "today" because of a misspelling
    today = dt.date.today()
    for text, want_off in [
        ("do we have class tommorow", 1),
        ("class tomorow", 1),
        ("class 2moro", 1),
        ("any class tmrw", 1),
        ("class today", 0),
        ("class yesterday", -1),
        ("class in 3 days", 3),
        ("class in two weeks", 14),
        ("class the day after tommorow", 2),
    ]:
        got, found = A.resolve_day(text)
        off = (got - today).days if got else None
        check(f"resolve_day({text!r})", found and off == want_off,
              f"{off} found={found} (want {want_off})")
    got, found = A.resolve_day("what is a class")
    check("resolve_day never defaults to today", not found, str(got))
    got, found = A.resolve_day("2026-12-09")
    check("resolve_day(ISO date)",
          found and got.isoformat() == "2026-12-09", str(got))
    got, found = A.resolve_day("class next monday")
    want = ((0 - today.weekday()) % 7) or 7
    check("resolve_day(next monday)",
          found and (got - today).days == want,
          f"{(got - today).days if got else None} (want {want})")


def test_human_schedule() -> None:
    print("\n\033[1mhuman schedule wording\033[0m")
    check("14:00 becomes 2:00 PM", A._fmt_clock("14:00") == "2:00 PM",
          A._fmt_clock("14:00"))
    check("09:05 becomes 9:05 AM", A._fmt_clock("09:05") == "9:05 AM",
          A._fmt_clock("09:05"))
    check("a bare hour is not given a guessed AM/PM",
          A._fmt_clock("2") == "2", A._fmt_clock("2"))
    check("LT is recognised as local time",
          A._is_lt("LT") and A._is_lt("L.T."), "LT")
    check("a real note is not mistaken for LT",
          not A._is_lt("room 204"), "room 204")
    # A synthetic Monday far enough out that no real post can collide.
    day = dt.date(2031, 6, 2)
    refs = A.class_sources()
    source = refs[0] if refs else ""
    A.db().execute("delete from agenda where date=?", (day.isoformat(),))
    for course, tm in (("Elective", "14:00"), ("Wireless", "16:00")):
        A.db().execute(
            "insert into agenda(key,kind,course,title,date,time,note,"
            "status,source,msg_id,ts) values (?,?,?,?,?,?,?,?,?,?,?)",
            (f"class|{day}|{course.lower()}", "class", course, course,
             day.isoformat(), tm, "LT", "active", source, 1,
             time.time() - 3600))
    A.db().commit()
    card = A.schedule_card(day, focus_class=True)
    check("card uses 12-hour times", "2:00 PM" in card and "4:00 PM" in card,
          card)
    check("card explains LT instead of showing it",
          "LT" not in card and "local time" in card, card)
    check("card does not repeat the course as both title and detail",
          card.count("Elective") == 1, card)
    check("card quotes the fresh post, not the old timetable",
          "latest class post" in card, card)
    facts = A.schedule_facts(day)
    check("facts keep the real post for the model",
          "Elective" in facts and "14:00" in facts, facts[:120])
    A.db().execute("delete from agenda where date=?", (day.isoformat(),))
    A.db().commit()
    # Splitting a long answer must break at sentences, not mid-word.
    text = " ".join(f"This is sentence number {i}." for i in range(1, 400))
    parts = A.split_text(text, 500)
    check("long answer is split", len(parts) > 1, str(len(parts)))
    check("no split part ends mid-sentence",
          all(p.rstrip().endswith((".", "!", "?")) for p in parts[:-1]),
          repr(parts[0][-40:]))
    check("no split part is over the limit",
          all(len(p) <= 500 for p in parts), str(max(map(len, parts))))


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
        await A.chat(None, 999001, "do we have class tommorow", ev)
        text = ev.text or ""
        check("misspelled tomorrow answers about tomorrow",
              "Class tomorrow" in text,
              text.splitlines()[0] if text else "no text")
        ev = FakeEvent()
        await A.chat(None, 999001, "do we have class", ev)
        text = ev.text or ""
        check("missing day asks instead of guessing today",
              "Which day" in text,
              text.splitlines()[0] if text else "no text")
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
    check("command centre has tasks", "tasks" in cmds)
    check("command centre describes tasks", "tasks" in B.CMD_DESC)
    ev = FakeEvent()
    await B.run_command_button(ev, "tasks")
    check("Tasks button renders a card",
          bool(ev.text) and "Tasks" in (ev.text or ""),
          (ev.text or "").splitlines()[0] if ev.text else "no text")
    ev = FakeEvent()
    await B.run_command_button(ev, "agent_exams")
    check("Agent exams button renders a card",
          bool(ev.text) and "Exams" in (ev.text or ""),
          (ev.text or "").splitlines()[0] if ev.text else "no text")
    ev = FakeEvent()
    await B.run_command_button(ev, "agent_materials")
    check("Agent materials button renders a card",
          bool(ev.text) and "materials" in (ev.text or "").lower(),
          (ev.text or "").splitlines()[0] if ev.text else "no text")
    check("agent button remembers its capability",
          [t.get("kind") for t in B.AGENT_CONTEXT.get(2078574296, [])]
          == ["class.materials"],
          str(B.AGENT_CONTEXT.get(2078574296)))
    before = list(B.AGENT_CONTEXT.get(2078574296, []))
    B.remember_agent_plan(2078574296, [{"kind": "assistant.status",
                                       "payload": {}}])
    check("status does not replace the follow-up base",
          B.AGENT_CONTEXT.get(2078574296) == before,
          str(B.AGENT_CONTEXT.get(2078574296)))
    ev = FakeEvent()
    await B.run_agent(ev, "")
    labels = [cb_data(b) for row in (ev.buttons or []) for b in row]
    check("bare /agent offers the capability buttons",
          b"cmd:run:agent_exams" in labels
          and b"cmd:run:agent_materials" in labels,
          str(labels)[:120])
    ev = FakeEvent()
    await B.run_command_button(ev, "prompts")
    check("Prompts button renders a card",
          bool(ev.text) and "Prompt versions" in (ev.text or ""),
          (ev.text or "").splitlines()[0] if ev.text else "no text")
    style_data = {
        getattr(btn, "data", None)
        or getattr(getattr(btn, "type", None), "data", None)
        for row in A.style_buttons() for btn in row}
    check("style buttons expose learning",
          b"sty:learn" in style_data and b"sty:learned" in style_data,
          str(sorted(x for x in style_data if x))[:120])
    ev = FakeEvent(data="sty:learned")
    await A.handle_cb(ev, None, None, 1)
    check("learned callback renders the guide",
          "What I learned" in (ev.text or ""),
          (ev.text or "").splitlines()[0] if ev.text else "no text")


async def test_dm_memory() -> None:
    print("\n\033[1mdm memory and grounded answers\033[0m")
    # A real class post says "Chapter [1-4]": that number must survive.
    ground = "Wireless portion is Chapter [1-4]. Nothing in the lab is on it."
    check("real chapter count is grounded",
          A._count_grounded("chapter 1 to 4, lab stuff is not on it", ground))
    check("word number is grounded", A._count_grounded("four chapters", ground))
    check("invented count is still refused",
          not A._count_grounded("seven chapters", ground))
    check("number extraction normalises words",
          A._numbers_in("four chapters, 1-4") >= {"4", "1"})
    # Live phrasings that must reach the transcript answer.
    for q in ("What we talked yesterday just tell me",
              "What did i ask you earlier?",
              "tell me what we talked about"):
        check(f"recall question matched: {q[:28]}",
              bool(A._RECALL_ASK.search(A._fold(q))))
    check("rhetorical 'what are you talking about' is not recall",
          not A._RECALL_ASK.search(A._fold("what are you talking about")))
    # Probes that must never get a technical answer.
    for q in ("How do you log things", "do you save our chats",
              "where do you store messages"):
        check(f"log probe matched: {q[:24]}", bool(A._LOG_PROBE.search(q)))
    check("database/log talk is meta",
          bool(A._META_RE.search("databases and code, not random conversations")))
    # A real transcript with a yesterday/today split.
    peer = "999000111"
    now = time.time()
    A.db().execute("delete from drafts where peer=?", (peer,))
    for text, reply, ts in (
            ("what files for wireless", "chapters 1 to 4", now - 26 * 3600),
            ("how many chapters", "four", now - 25 * 3600),
            ("and today", "we talked about exams", now - 3600)):
        A.db().execute(
            "insert into drafts(peer,user_name,incoming,reply,status,ts) "
            "values (?,?,?,?,'sent',?)",
            (peer, "Test", text, reply, ts))
    A.db().commit()
    transcript = A.peer_transcript(peer, 2, 24)
    check("transcript has day headers",
          "Yesterday" in transcript and "Today" in transcript, transcript[:40])
    check("transcript keeps both sides",
          "chapters 1 to 4" in transcript and "how many chapters" in transcript)
    saved_ready = A.llm_ready
    A.llm_ready = lambda: False
    answer = await A.recall_answer(peer, "what did we talk about yesterday", "en")
    A.llm_ready = saved_ready
    check("recall fallback uses real messages",
          "chapters" in answer.lower() or "wireless" in answer.lower(), answer)
    check("recall fallback never says random stuff",
          "random stuff" not in answer.lower(), answer)
    A.llm_ready = lambda: False
    A.db().execute("delete from drafts where peer=?", (peer,))
    A.db().commit()


async def test_learning() -> None:
    print("\n\033[1mlearning from real conversations\033[0m")
    tag = f"sim{int(time.time())}"
    peer = f"test-{tag}"
    check("social learning rejects links and ads",
          not A._social_ok("join now https://spam.example/x"))
    check("social learning keeps a real question",
          A._social_ok("where is the wireless lab manual?"))
    check("a question allows a longer reply gap",
          A._pair_gap_ok("where is the lab manual?", None, None))
    ctx = f"zorblax {tag} where is the wireless lab manual"
    rep = f"it is on the group zorblax {tag}, chapter 2"
    check("group exchange is stored",
          A.style_pair_add(peer, ctx, rep, source="Test Group",
                           kind="group", lang="en"))
    owner_hits = A.style_examples("zorblax wireless lab manual", 8)
    check("owner voice excludes group exchanges",
          all(rep != r for _i, r in owner_hits), str(owner_hits[:1]))
    hits = A.social_examples("zorblax where is the wireless lab manual", 10)
    check("social retrieval finds the matching exchange",
          any(rep == r for _c, r, _s, _k in hits), str(hits[:1]))
    old_ready = A.llm_ready
    A.llm_ready = lambda: False
    try:
        guide = await A.build_social_playbook(force=True, sample=20)
    finally:
        A.llm_ready = old_ready
    check("behaviour guide is learned from exchanges",
          bool(guide) and ("repl" in guide.lower() or "exchange" in guide.lower()),
          (guide or "")[:90])
    check("behaviour guide is stored", bool(A.meta_get("social_playbook")))
    A.meta_set("social_playbook", "* Test guide: answer short and direct.")
    card = A.learned_card()
    check("learned card shows the full guide", "Test guide" in card, card[:90])
    raw = ("* Greetings: answer with a short greeting and ask how they are.\n"
           "* Questions: answer directly or ask one short question back.\n"
           "* Flirting: use compliments and playful emojis to keep it fun.\n"
           "* Help: send the file or say plainly what you could do.")
    cleaned = A._clean_playbook(raw, "fallback guide with enough words to pass")
    check("learned guide drops romance but keeps behaviour",
          "flirt" not in cleaned.lower() and "greet" in cleaned.lower(),
          cleaned[:90])
    sc = A.social_context("zorblax where is the wireless lab manual", 8)
    check("social context carries the learned guide",
          "learned" in sc.lower() or "reply" in sc.lower(), sc[:90])
    check("social context shows a real exchange", "zorblax" in sc.lower(),
          sc[:120])
    edit_rep = f"owner edit zorblax {tag} reply"
    check("owner edit is stored", A.learn_from_owner_edit(peer, ctx, edit_rep))
    owner_hits = A.style_examples("zorblax owner edit", 10)
    check("owner edit becomes a voice example",
          any(edit_rep == r for _i, r in owner_hits), str(owner_hits[:1]))
    A.db().execute(
        "delete from style_pairs where (source in ('Test Group','owner edit') "
        "and (incoming like ? or reply like ?))", (f"%{tag}%", f"%{tag}%"))
    A.db().commit()


async def test_starter() -> None:
    print("\n\033[1mstarter mode and human wording\033[0m")
    check("duplicate word collapsed",
          A._dedupe_words("i was was going to to call") == "i was going to call",
          A._dedupe_words("i was was going to to call"))
    check("repeated connective collapsed",
          A._dedupe_words("we talked and and and left") == "we talked and left",
          A._dedupe_words("we talked and and and left"))
    check("natural sentence untouched",
          A._dedupe_words("i called you and you did not pick")
          == "i called you and you did not pick")
    check("run-on detected",
          A._run_on("i woke up and ate and went out and came back and slept"))
    check("run-on allows one connective",
          not A._run_on("i woke up and ate, then went out"))
    check("hour window day",
          A._in_hour_window(dt.datetime(2026, 11, 29, 12), [9, 22]))
    check("hour window rejects night",
          not A._in_hour_window(dt.datetime(2026, 11, 29, 3), [9, 22]))
    check("hour window wraps midnight",
          A._in_hour_window(dt.datetime(2026, 11, 29, 23), [22, 7]))
    check("starter mode is a real DM mode", "starter" in A.DM_MODES)
    check("starter replies like auto", "starter" in A.AUTO_MODES)
    # A person, not a dictionary.
    for t in ("Define algebra", "what is a derivative",
              "what's photosynthesis", "what does entropy mean"):
        check(f"definition request detected: {t[:24]}", A._is_define_ask(t))
    for t in ("what is your name", "what is the schedule tomorrow",
              "what is the wireless exam date", "define your problem"):
        check(f"personal question is not a definition: {t[:24]}",
              not A._is_define_ask(t))
    check("dictionary reply is recognised",
          A._explains_too_much(
              "Algebra is the branch of math that uses symbols and letters "
              "to represent numbers and quantities in formulas and equations"))
    check("a long explanation is recognised",
          A._explains_too_much(
              "the derivative measures how a function changes, it is the "
              "slope of the tangent line at a point, you compute it with "
              "limits, then use rules like the power rule, product rule, "
              "chain rule and quotient rule"))
    check("lazy line is accepted",
          not A._explains_too_much("idk man, ask the group"))
    check("definition after a full stop is caught",
          A._is_define_ask("ok forget it. define algebra"))
    check("personal explanation is not a definition",
          not A._is_define_ask("explain what happened yesterday"))
    check("English never gets an Amharic reply",
          A._bad_reply("almagegnim, grup yizebt", "en"))
    check("grief is not a fake shared past",
          not A._FAKE_PAST.search(A._fold("my grandma passed away last week"))
          and bool(A._GRIEF.search(A._fold("my grandma passed away last week"))))
    check("real fake past still caught",
          bool(A._FAKE_PAST.search(A._fold("you remember me from the library"))))
    check("no assistant stall lines",
          not any("one sec" in x or "get back to you" in x
                  for x in A._STALL_LINES["en"]), str(A._STALL_LINES["en"]))
    check("a condolence is not assistant talk",
          not A._bad_reply("damn, i'm sorry to hear that. you holding up?", "en"))
    check("a service apology is still assistant talk",
          A._bad_reply("sorry for the inconvenience", "en"))
    check("math refusal is not 'google it'",
          not any("google" in x for x in A._PESTER_NO["en"]),
          str(A._PESTER_NO["en"]))
    check("guard-style refusal is spotted",
          bool(A._POLICY_REFUSAL.search(A._fold("what no, i'm not doing that"))))
    check("confused probe lines exist", bool(A._JAILBREAK_CONFUSED["en"]))
    check("push after a definition is spotted",
          bool(A._PUSH_ASK.search("bro come on just answer properly")))
    sched = A._schedule_answer("whats my schedule monday")
    check("schedule reads like a person",
          "you got" in sched and "elective" in sched.lower()
          and ";" not in sched, sched)
    check("schedule keeps the day",
          "monday" in sched.lower() and "wireless" in sched.lower(), sched)
    check("bastard is real rudeness",
          bool(A._RUDE_RE.search("watch your mouth bastard")))
    check("misspelled piece of shit is real rudeness",
          bool(A._RUDE_RE.search("you're a pis of shi")))
    cold = A._cold_schedule(sched, {"text": "you moron"})
    check("cold schedule keeps the facts",
          "elective" in cold.lower() and "wireless" in cold.lower(), cold)
    check("cold schedule stays cold",
          "dont ask me again" in cold and "you got" not in cold, cold)
    check("an already cold schedule line is left alone",
          A._cold_schedule("check the group", {"text": "x"}) == "check the group")
    check("gif pack varies the same mood",
          A._mood_frame("laugh", 0, 14, 0).tobytes()
          != A._mood_frame("laugh", 0, 14, 1).tobytes())
    # Offline opener: no model, English peer, a real quiet transcript.
    peer = "999000222"
    now = time.time()
    A.db().execute("delete from drafts where peer=?", (peer,))
    A.db().execute("delete from peer_modes where peer=?", (peer,))
    A.db().execute(
        "insert into drafts(peer,user_name,incoming,reply,status,ts) "
        "values (?,?,?,?,'sent',?)",
        (peer, "Test", "are we still on for the lab", "yeah 2pm", now - 20 * 3600))
    A.db().commit()
    A.set_peer_mode(peer, "starter")
    saved_enabled = A.SET.get("dm_enabled")
    saved_hours = A.SET.get("starter_hours")
    A.SET["dm_enabled"] = True
    A.SET["starter_hours"] = [0, 24]
    A.meta_set(f"starter_ts:{peer}", 0)
    A.meta_set(f"starter_unanswered:{peer}", 0)
    check("starter ready for a quiet person",
          A._starter_ready(peer, dt.datetime.now()))
    A.meta_set(f"starter_unanswered:{peer}", 2)
    check("starter stops after ignored openers",
          not A._starter_ready(peer, dt.datetime.now()))
    A.meta_set(f"starter_unanswered:{peer}", 0)
    # A DM dropped during a short reconnect must be found on the next sweep.
    real_backfill = A.dm_backfill
    swept = []
    async def fake_backfill(bot, worker, owners, since, **_kw):
        swept.append(round(time.time() - since))
        return {"peers": 1, "queued": 1}
    A.dm_backfill = fake_backfill
    A.meta_set("dm_sweep_ts", time.time() - 3600)
    try:
        stats = await A.dm_sweep_once(None, lambda: object(), ["1"])
    finally:
        A.dm_backfill = real_backfill
    check("dm sweep looks back past the gap", swept and swept[0] >= 1200, str(swept))
    check("dm sweep reports what it recovered", stats.get("queued") == 1, str(stats))
    old_ready = A.llm_ready
    A.llm_ready = lambda: False
    am = "999000333"
    fresh = "999000444"
    try:
        opener = await A.starter_opener(peer, "Test")
        check("no generic opener into a real chat", opener == "", opener)
        A.db().execute("delete from drafts where peer=?", (fresh,))
        A.db().commit()
        opener = await A.starter_opener(fresh, "New")
        check("offline opener stays quiet instead of sending a random line",
              opener == "", opener)
        check("opener is not a bare greeting",
              not A._pure_greet(opener), opener)
        check("opener has no AI words", not A._bad_reply(opener, "en"), opener)
        check("opener does not repeat a connective", not A._run_on(opener),
              opener)
        A.db().execute(
            "insert into drafts(peer,user_name,incoming,reply,status,ts) "
            "values (?,?,?,?,'sent',?)",
            (am, "Test", "ሰላም እንዴት ነህ", "ጥሩ", now - 20 * 3600))
        A.db().commit()
        check("non-English never gets a broken opener",
              await A.starter_opener(am, "Test") == "")
    finally:
        A.llm_ready = old_ready
        A.SET["dm_enabled"] = saved_enabled
        A.SET["starter_hours"] = saved_hours
        A.db().execute("delete from drafts where peer in (?,?,?)",
                       (peer, am, fresh))
        A.db().execute("delete from peer_modes where peer in (?,?)",
                       (peer, am))
        A.db().commit()


async def test_clarify() -> None:
    print("\n\033[1mclarifying without a lecture\033[0m")
    for t in ("wym", "wdym", "what do you mean", "mn malet new",
              "what does that mean"):
        check(f"clarify ask detected: {t}",
              bool(A._CLARIFY_ASK.search(A._fold(t))))
    for t in ("your message was unclear, say it properly",
              "your last msg made no sense, say it clear",
              "say it properly"):
        check(f"clarity lecture detected: {t[:28]}",
              bool(A._CLARITY_META.search(A._fold(t))))
    old_ready, old_json = A.llm_ready, A.llm_json
    A.llm_ready = lambda: True

    async def fake_json(system, user, fallback, **kw):
        return {"reply": "i meant the lab moved to 2", "react": "",
                "why": "clarify"}

    A.llm_json = fake_json
    peer = "999000555"
    try:
        A.db().execute("delete from drafts where peer=?", (peer,))
        A.db().execute(
            "insert into drafts(peer,user_name,incoming,reply,status,ts) "
            "values (?,?,?,?,'sent',?)",
            (peer, "T", "are we meeting?", "lab at 2", time.time()))
        A.db().commit()
        info = await A.make_reply("wym", "auto_agent", peer)
        check("wym explains the previous line",
              "lab" in (info.get("reply") or "").lower(), str(info))
        check("clarify never repeats the clarity lecture",
              not A._CLARITY_META.search(A._fold(info.get("reply") or "")),
              str(info))
    finally:
        A.llm_ready, A.llm_json = old_ready, old_json
        A.db().execute("delete from drafts where peer=?", (peer,))
        A.db().commit()


async def test_resolve_cache() -> None:
    print("\n\033[1musername cache and flood gate\033[0m")
    A._FLOOD_UNTIL[0] = 0.0
    A._LAST_RESOLVE[0] = 0.0
    A.meta_set("flood_until", "0")
    A.db().execute("delete from entity_cache "
                   "where ref='learnpython3' or username='learnpython3'")
    A.db().commit()
    calls: list = []

    class Ent:
        id = -1001345965225
        access_hash = 123456789
        username = "LearnPython3"
        title = "Learn Python channel"
        forum = False

    class Client:
        async def get_entity(self, ref):
            calls.append(ref)
            return Ent()

    ent = await A.resolve_source(Client(), "@LearnPython3")
    check("resolves a source once",
          len(calls) == 1 and getattr(ent, "id", None) == -1001345965225,
          str(calls))
    peer = A.cached_peer("@LearnPython3")
    check("caches the access hash",
          peer is not None and peer.channel_id == 1345965225, str(peer))
    calls.clear()
    ent2 = await A.resolve_source(Client(), "@LearnPython3")
    check("second lookup uses the cache",
          not calls and getattr(ent2, "id", None) == 1345965225,
          str(calls))
    rebuilt = A.cached_entity("@LearnPython3")
    check("cache rebuilds a usable channel",
          rebuilt is not None and rebuilt.id == 1345965225
          and rebuilt.username == "learnpython3" and bool(rebuilt.title),
          str(rebuilt))
    A.meta_set("flood_until", str(time.time() + 3600))
    calls.clear()
    ent3 = await A.resolve_source(Client(), "@UnknownNewChannel")
    check("flood gate stops new lookups", ent3 is None and not calls,
          str(calls))
    A._FLOOD_UNTIL[0] = 0.0
    A.meta_set("flood_until", "0")

    # One access_hash per account: the bot must never receive the user
    # session's hash (that is the ChannelInvalidError from the mirror).
    class UserClient:
        pass

    class BotClient:
        pass

    uc, bc = UserClient(), BotClient()
    saved = dict(A._ACCOUNT_CLIENTS)
    try:
        A.register_account(uc, "user")
        A.register_account(bc, "bot")
        A.db().execute("delete from entity_cache where ref='isolationtest' "
                       "or username='isolationtest'")
        A.db().commit()
        A.cache_entity("@IsolationTest", Ent(), uc)
        check("the same account reads its own cached entity",
              A.cached_entity("@IsolationTest", uc) is not None)
        check("another account is not handed that access hash",
              A.cached_entity("@IsolationTest", bc) is None,
              str(A.cached_entity("@IsolationTest", bc)))
        check("the legacy namespace stays separate",
              A.cached_entity("@IsolationTest") is None)
    finally:
        A._ACCOUNT_CLIENTS.clear()
        A._ACCOUNT_CLIENTS.update(saved)
        A.db().execute("delete from entity_cache where ref='isolationtest' "
                       "or username='isolationtest'")
        A.db().commit()


async def test_engine_guard() -> None:
    print("\n\033[1mengine guard\033[0m")
    old_engine, old_worker = B.TARGET_ENGINE, B.WORKER
    try:
        B.TARGET_ENGINE = "user"
        B.WORKER = None
        ev = FakeEvent()
        try:
            B.engine(ev)
            raised = None
        except SystemExit as e:
            raised = str(e)
        check("offline user session is reported clearly",
              raised is not None and "offline" in raised.lower(),
              raised or "no error")

        ev = FakeEvent("https://t.me/LearnPython3/398", uid=999004)
        await B.handle_start_link(ev, ev.raw_text)
        check("a link read reports the offline session, not a bad channel",
              "offline" in (ev.text or "").lower()
              and "ChannelInvalid" not in (ev.text or ""),
              ev.text or "no text")

        B.TARGET_ENGINE = "bot"
        got = B.engine(ev)
        check("bot engine still falls back to the event client",
              got is ev.client, type(got).__name__)
    finally:
        B.TARGET_ENGINE, B.WORKER = old_engine, old_worker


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


def test_model_cleanup() -> None:
    print("\n\033[1mllm cleanup\033[0m")
    fenced = A._strip_reasoning(
        "```think\nweigh the options\n```\nUse the lab door.")
    check("think fence removed", fenced == "Use the lab door.", fenced)
    tagged = A._strip_reasoning(
        "<thinking>check dates</thinking>The exam is Friday.")
    check("thinking tag removed", tagged == "The exam is Friday.", tagged)
    jsonish = A._strip_reasoning(
        "```reasoning\n{\"fake\": true}\n```\n{\"answer\":\"ok\"}")
    check("reasoning before JSON removed", jsonish == "{\"answer\":\"ok\"}",
          jsonish)
    check("plain text untouched", A._strip_reasoning("Just a reply.") ==
          "Just a reply.")


def test_event_answer() -> None:
    print("\n\033[1mevent answer\033[0m")
    ref = "-1002943630631"
    old_sources = A.SET.get("class_sources")
    A.SET["class_sources"] = [ref]
    now = time.time()
    day = dt.date.today()
    at = lambda h, m, base=day: dt.datetime.combine(
        base, dt.time(h, m)).timestamp()
    rows = [
        ("sim-ev-1", "Discussion", 9001, "Is he in", at(10, 9)),
        ("sim-ev-2", "Discussion", 9002, "Yes", at(10, 17)),
        ("sim-ev-3", "Discussion", 9003, "Quiz eyale new", at(10, 17)),
        ("sim-ev-4", "Discussion", 9004,
         "And sm other shi Come thru fast before he closes the door",
         at(10, 20)),
        ("sim-ev-5", "Announcements", 9005,
         "Tomorrow’s schedule 4:00-6:00LT: AI 7:30-8:30LT: Wireless",
         at(20, 58, day - dt.timedelta(days=1))),
    ]
    for key, topic, mid, text, ts in rows:
        A.db().execute(
            "insert or replace into class_knowledge(key,ref,topic_id,"
            "topic_name,msg_id,kind,text,link,ts,first_seen,edited) "
            "values (?,?,?,?,?,?,?,?,?,?,?)",
            (key, ref, 9, topic, mid, "post", text, "", ts, now, now))
    A.db().commit()
    try:
        low = A._fix_class_typos(
            "what just happen today in the class do they take quize")
        check("event question is recognised", A._event_ask(low))
        check("upcoming quiz stays a schedule question",
              not A._event_ask("when is the quiz"))
        card = A.event_answer_card("did we take a quiz today")
        check("quiz answer is direct", "Yes" in card and "quiz" in card.lower(),
              card.splitlines()[1] if len(card.splitlines()) > 1 else card)
        check("quiz answer cites the post and time",
              "Quiz eyale new" in card and "10:17" in card)
        check("older schedule is labelled as a plan",
              "Earlier plan" in card and "Tomorrow" in card)
        recap = A.event_answer_card("what happened in class today")
        check("recap keeps the day timeline",
              "Quiz eyale new" in recap and "Is he in" in recap)
    finally:
        A.db().execute(
            "delete from class_knowledge where key like 'sim-ev-%'")
        A.db().commit()
        if old_sources is None:
            A.SET.pop("class_sources", None)
        else:
            A.SET["class_sources"] = old_sources


async def test_conversation() -> None:
    print("\n\033[1mconversation memory\033[0m")
    ref = "-1002943630631"
    old_sources = A.SET.get("class_sources")
    A.SET["class_sources"] = [ref]
    now = time.time()
    today = dt.date.today()
    at = lambda h, m: dt.datetime.combine(today, dt.time(h, m)).timestamp()
    rows = [
        ("sim-conv-1", "Discussion", 9101, "Is he in", at(10, 9)),
        ("sim-conv-2", "Discussion", 9102, "Yes", at(10, 17)),
        ("sim-conv-3", "Discussion", 9103, "Quiz eyale new", at(10, 17)),
    ]
    for key, topic, mid, text, ts in rows:
        A.db().execute(
            "insert or replace into class_knowledge(key,ref,topic_id,"
            "topic_name,msg_id,kind,text,link,ts,first_seen,edited) "
            "values (?,?,?,?,?,?,?,?,?,?,?)",
            (key, ref, 9, topic, mid, "post", text, "", ts, now, now))
    A.db().commit()
    A.db().execute("delete from chat")
    A.db().commit()
    old_ready, old_json, old_rag = A.llm_ready, A.llm_json, A.rag_context
    try:
        ev = FakeEvent()
        await A.chat(None, 999003, "did we take a quiz today", ev)
        turn = A.last_chat_turn()
        check("a shortcut card is remembered as the last turn",
              bool(turn) and "quiz" in (turn[0] or "").lower()
              and "Quiz eyale new" in (turn[1] or ""),
              (turn[1] or "").splitlines()[0] if turn else "no turn")

        async def says_followup(system, user, fallback, **_kw):
            return {"follow_up": True,
                    "answer": "The posts do not name the course — Eyob only "
                              "said 'Quiz eyale new'."}

        async def no_rag(*_a, **_kw):
            return ""

        A.llm_ready = lambda: True
        A.llm_json = says_followup
        A.rag_context = no_rag
        ev = FakeEvent()
        await A.chat(None, 999003, "what course was it", ev)
        check("a follow-up is answered from the previous turn",
              "do not name the course" in (ev.text or ""),
              (ev.text or "").splitlines()[0] if ev.text else "no text")
        turn = A.last_chat_turn()
        check("the follow-up is remembered too",
              bool(turn) and turn[0] == "what course was it")

        async def says_new_topic(system, user, fallback, **_kw):
            return {"follow_up": False}

        A.llm_json = says_new_topic
        ev = FakeEvent()
        await A.chat(None, 999003, "when is the wireless exam", ev)
        check("a standalone question is not treated as a follow-up",
              "Exams" in (ev.text or "")
              or "wireless" in (ev.text or "").lower(),
              (ev.text or "").splitlines()[0] if ev.text else "no text")

        async def no_model(system, user, fallback, **_kw):
            return {"follow_up": None}

        A.db().execute("delete from chat")
        A.db().commit()
        A.chat_turn_add("did we take a quiz today",
                        "🕘 Quiz check\n✅ Yes — a quiz/test came up today.\n"
                        "• 10:17 · Discussion — “Quiz eyale new”")
        A.llm_json = no_model
        ev = FakeEvent()
        await A.chat(None, 999003, "what course was it", ev)
        check("when the model is down the previous turn is kept",
              "last answer" in (ev.text or "")
              and "Quiz eyale new" in (ev.text or ""),
              (ev.text or "").splitlines()[0] if ev.text else "no text")
    finally:
        A.llm_ready, A.llm_json, A.rag_context = old_ready, old_json, old_rag
        A.db().execute(
            "delete from class_knowledge where key like 'sim-conv-%'")
        A.db().execute("delete from chat")
        A.db().commit()
        if old_sources is None:
            A.SET.pop("class_sources", None)
        else:
            A.SET["class_sources"] = old_sources


def test_stale_topic() -> None:
    """A deleted forum topic must fall back to the main chat, not fail."""
    check("stale topic detected",
          A._stale_thread("copyMessage: Bad Request: message thread not found"))
    check("deleted topic detected", A._stale_thread("TOPIC_DELETED"))
    check("other errors are not stale", not A._stale_thread("chat not found"))
    fixed = A._without_thread({"message_thread_id": 2, "text": "x"})
    check("stale topic stripped", "message_thread_id" not in fixed
          and fixed.get("text") == "x", str(fixed))


def test_exam_dedupe() -> None:
    """An unnamed exam on the same day as a named one is a duplicate."""
    rows = [
        ("exam", "Wireless", "Wireless Mid Exam", "2026-12-09", "08:00",
         "AAU CS section 1"),
        ("exam", "", "Mid Exam", "2026-12-09", "14:00",
         "AAU CS-4th-S1-2026"),
        ("exam", "", "Mid Exam", "2026-12-10", "14:00",
         "a day with no named exam"),
    ]
    out = A._dedupe_exams(rows)
    dec9 = [r for r in out if r[3] == "2026-12-09"]
    check("unnamed duplicate dropped", len(dec9) == 1
          and A.exam_title(dec9[0]) == "Wireless Mid Exam", str(dec9))
    check("unnamed exam kept when alone",
          any(r[3] == "2026-12-10" for r in out), str([r[3] for r in out]))
    check("exam course ignores filler",
          A._exam_course("There is an exam for B4 scheduled for today.") == "B4",
          A._exam_course("There is an exam for B4 scheduled for today."))
    check("exam course keeps a real name",
          A._exam_course("Wireless Mid Exam is on Dec 9") == "Wireless",
          A._exam_course("Wireless Mid Exam is on Dec 9"))
    check("exam title capitalises a lowercase course",
          A.exam_title(("exam", "formal", "formal Exam", "2026-12-06",
                        "09:30", "")) == "Formal Exam",
          A.exam_title(("exam", "formal", "formal Exam", "2026-12-06",
                        "09:30", "")))
    check("exam title keeps acronyms",
          A.exam_title(("exam", "COA", "COA Mid Exam", "2026-01-01",
                        "", "")) == "COA Mid Exam",
          A.exam_title(("exam", "COA", "COA Mid Exam", "2026-01-01",
                        "", "")))

    A.db().execute("delete from agenda where date='2099-01-01'")
    A.record_agenda_item("sim", 1, {
        "kind": "exam", "course": "There", "title": "There Exam",
        "date": "2099-01-01", "note":
        "There is an exam for B4 scheduled for today."})
    A.repair_agenda_courses()
    row = A.db().execute(
        "select course,title from agenda where date='2099-01-01' "
        "and kind='exam'").fetchone()
    check("agenda repair fixes a filler course",
          bool(row) and row[0] == "B4", str(row))
    A.db().execute("delete from agenda where date='2099-01-01'")
    A.db().commit()


def test_time_helpers() -> None:
    """Durations and timestamps must use different helpers.

    `_ago` once meant 'seconds elapsed' and later meant 'timestamp', so a
    duration handed to the timestamp version read as tens of thousands of
    days. Pin both contracts.
    """
    now = time.time()
    check("ago_span reads a duration",
          A._ago_span(30) == "just now" and A._ago_span(120) == "2 min ago",
          A._ago_span(120))
    check("ago reads a timestamp",
          A._ago(now - 120).endswith("m ago"), A._ago(now - 120))
    check("ago on a fresh timestamp is not days old",
          A._ago(now).endswith("s ago"), A._ago(now))


def test_discovery_helpers() -> None:
    """The discovery fetchers rely on the two-argument _plain; keep it.

    A second, single-argument _plain once shadowed this one and broke every
    feed source with a TypeError, so pin the contract here.
    """
    check("plain truncates", A._plain("x" * 50, 10) == "x" * 10)
    check("plain strips html", A._plain("<b>hi</b>  there") == "hi there")
    check("plain_block strips headings",
          A._plain_block("## Title\n\nbody") == "Title\nbody")
    item = A._job_item("Python Engineer", "Acme", "Remote",
                       "https://example.com/1", "<p>Build things</p>",
                       "Test", job_type="full-time", tags="python")
    check("job item builds", item.get("title") == "Python Engineer"
          and item.get("summary") == "Build things", str(item))


def test_course_materials() -> None:
    """Course aliases and file names decide which materials belong where."""
    lab = "HCIA-WLAN V3.0 Lab Guide (eNSP Pro).pdf"
    check("wlan is a Wireless alias",
          A._course_key(lab) == "Wireless", A._course_key(lab))
    check("file name matches the Wireless label",
          A._labels_match(["Wireless"], lab))
    check("alias matches among several courses",
          A._labels_match(["Wireless"], "formal.pdf " + lab))
    check("file name does not match another course",
          not A._labels_match(["Formal"], lab))
    check("material group matches by file name",
          A._material_group_match(
              ["Wireless"], "AAU CS-4th-S1-2026", {"files": [lab]}))
    check("material group matches by group name",
          A._material_group_match(
              ["Formal"], "Formal", {"files": ["chapter1.pdf"]}))
    check("material group rejects a different course",
          not A._material_group_match(
              ["Formal"], "Other", {"files": [lab]}))
    check("no labels keeps every group",
          A._material_group_match([], "Anything", {"files": []}))


async def test_task_bus() -> None:
    """The durable bus: enqueue, idempotency, claim, complete, retry, stale."""
    T.register("sim.echo", lambda p: {"echo": p.get("x")})
    tid = T.enqueue("sim.echo", {"x": 1}, idem="sim-echo-1")
    again = T.enqueue("sim.echo", {"x": 9}, idem="sim-echo-1")
    check("bus enqueue idempotent", tid == again, f"{tid} != {again}")

    await T.run_until([tid], timeout=5)
    row = T.get(tid)
    check("bus completes", bool(row) and row["status"] == "done",
          (row or {}).get("status", "missing"))
    import json as _json
    out = _json.loads(row["result"] or "{}") if row else {}
    check("bus stores result", out.get("echo") == 1, str(out))

    # claim moves queued -> running, and a second claim finds nothing.
    t2 = T.enqueue("sim.echo", {"x": 2})
    got = T.claim(["sim.echo"])
    check("bus claim moves to running",
          bool(got) and got["id"] == t2 and got["status"] == "running",
          str(got))
    check("bus no double claim", T.claim(["sim.echo"]) is None)
    T.complete(t2, {"ok": True})
    check("bus complete by id", T.get(t2)["status"] == "done")

    # A failing handler retries until max_attempts, then fails.
    calls = {"n": 0}

    def boom(_p):
        calls["n"] += 1
        raise ValueError("simulated")

    T.register("sim.boom", boom)
    t3 = T.enqueue("sim.boom", {}, max_attempts=2)
    await T.run_until([t3], timeout=5)
    row3 = T.get(t3)
    check("bus retry then fail",
          bool(row3) and row3["status"] == "failed" and calls["n"] == 2,
          f"{row3} calls={calls['n']}")

    # A crashed worker's running row returns to the queue.
    t4 = T.enqueue("sim.echo", {"x": 4})
    T.claim(["sim.echo"])
    T.conn().execute(
        "update tasks set status='running', started=? where id=?",
        (time.time() - 5000, t4))
    moved = T.requeue_stale(max_age=900)
    check("bus requeues stale", moved >= 1 and T.get(t4)["status"] == "queued",
          f"moved={moved} status={T.get(t4)['status']}")

    # Clean the simulator's own rows so they never leak into other checks.
    T.conn().execute("delete from tasks where kind like 'sim.%'")
    T.conn().commit()


async def test_orchestrator() -> None:
    """The planner routes intent and the runner merges real capability output."""
    p = O.plan("status")
    check("plan status",
          any(t["kind"] == "assistant.status" for t in p["tasks"]), str(p))
    p = O.plan("what did my class post today")
    check("plan class today",
          [t["kind"] for t in p["tasks"]] == ["class.today"],
          str([t["kind"] for t in p["tasks"]]))
    p = O.plan("what's new in my feed")
    check("plan feed",
          any(t["kind"] == "feed.digest" for t in p["tasks"]), str(p))
    p = O.plan("explain the wireless exam chapters")
    check("plan class search",
          any(t["kind"] == "class.search" for t in p["tasks"]), str(p))
    p = O.plan("what's my schedule tomorrow")
    check("plan schedule",
          [t["kind"] for t in p["tasks"]] == ["class.schedule"]
          and p["tasks"][0]["payload"].get("offset") == 1, str(p))
    p = O.plan("any materials for wireless")
    check("plan materials",
          [t["kind"] for t in p["tasks"]] == ["class.materials"], str(p))
    p = O.plan("when is the wireless exam")
    check("plan exams",
          [t["kind"] for t in p["tasks"]] == ["class.exams"], str(p))
    p = O.plan("any assignments due")
    check("plan assignments",
          [t["kind"] for t in p["tasks"]] == ["class.assignments"], str(p))
    p = O.plan("do I have anything due soon?")
    check("plan due soon is the brief",
          [t["kind"] for t in p["tasks"]] == ["class.today"], str(p))
    p = O.plan("what happened yesterday")
    check("plan yesterday digest",
          [t["kind"] for t in p["tasks"]] == ["feed.digest"]
          and p["tasks"][0]["payload"].get("offset") == 1, str(p))
    p = O.plan("what happened this week")
    check("plan history",
          [t["kind"] for t in p["tasks"]] == ["day.history"], str(p))
    p = O.plan("what's due this week")
    check("plan due week stays the brief",
          [t["kind"] for t in p["tasks"]] == ["class.today"], str(p))
    p = O.plan("homework this week")
    check("plan homework week stays assignments",
          [t["kind"] for t in p["tasks"]] == ["class.assignments"], str(p))
    p = O.plan("")
    check("plan empty", p["tasks"] == [], str(p))
    p = O.plan("mirror https://t.me/x/10 https://t.me/x/20")
    check("plan mirror",
          p.get("action") == "mirror" and len(p.get("links") or []) == 2,
          str(p))

    prev = O.plan("any materials for wireless")["tasks"]
    fu = O.followup_tasks("what about formal?", prev)
    check("follow-up reuses the capability",
          [t["kind"] for t in fu] == ["class.materials"]
          and fu[0]["payload"].get("term") == "what about formal?", str(fu))
    check("follow-up keeps the course extractable",
          A._course_labels(fu[0]["payload"]["term"]) == ["Formal"],
          str(A._course_labels(fu[0]["payload"]["term"])))
    sched = O.plan("what's my schedule tomorrow")["tasks"]
    fu = O.followup_tasks("and today?", sched)
    check("follow-up moves the day",
          bool(fu) and fu[0]["payload"].get("offset") == 0, str(fu))
    check("a fresh request is not a follow-up",
          O.followup_tasks("tell me a joke", sched) == [], "should be empty")
    check("a course question keeps its own intent",
          not O._looks_like_followup("who teaches formal?"), "")
    check("a bare course is a follow-up",
          O._looks_like_followup("formal?"), "")

    out = await O.run("status", timeout=30)
    text = (out.get("text") or "").strip()
    check("run status returns text",
          out.get("action") == "run" and bool(text), text[:80])

    out = await O.run("when is the wireless exam", timeout=30)
    text = (out.get("text") or "").strip()
    check("run exams returns a card",
          bool(text) and "Exams" in text, text[:80])

    out = await O.run("any assignments due", timeout=30)
    text = (out.get("text") or "").strip()
    check("run assignments returns a card",
          bool(text) and "Assignments" in text, text[:80])

    out = await O.run("what about formal?", previous=prev, timeout=30)
    check("run keeps a follow-up on the same capability",
          [t["kind"] for t in (out.get("plan") or [])] == ["class.materials"],
          str(out.get("plan")))

    out = await O.run("mirror https://t.me/x/10")
    check("run mirror returns links",
          out.get("action") == "mirror" and out.get("links") ==
          ["https://t.me/x/10"], str(out))

    kinds = {row["kind"] for row in C.describe()}
    check("capability registry",
          {"assistant.status", "class.today", "feed.digest",
           "class.search", "class.schedule", "class.exams",
           "class.materials", "class.assignments", "day.history",
           "mirror.plan"} <= kinds, str(sorted(kinds)))

    T.conn().execute("delete from tasks where kind like 'sim.%'")
    T.conn().commit()


async def test_smart_plan() -> None:
    """Rules first; the model only fills in requests the rules do not know."""
    p = await O.plan_smart("what did my class post today")
    check("smart plan keeps rules",
          [t["kind"] for t in p["tasks"]] == ["class.today"],
          str([t["kind"] for t in p["tasks"]]))

    prev = O.plan("any materials for wireless")["tasks"]
    p = await O.plan_smart("what about formal?", previous=prev)
    check("smart plan follows up on materials",
          [t["kind"] for t in p["tasks"]] == ["class.materials"],
          str([t["kind"] for t in p["tasks"]]))

    old_ready, old_json = A.llm_ready, A.llm_json
    prompts: list[str] = []

    async def fake_json(system, user, fallback, **kw):
        prompts.append(user)
        return {"tasks": [
            {"kind": "feed.digest", "payload": {"offset": 1, "limit": 5}},
            {"kind": "nope.not.real", "payload": {}}]}

    try:
        A.llm_ready = lambda: True
        A.llm_json = fake_json
        p = await O.plan_smart("please surprise me with something unrelated",
                               previous=prev)
        got = [t["kind"] for t in p["tasks"]]
        check("smart plan uses model", got == ["feed.digest"], str(got))
        check("smart plan drops unknown kinds", "nope.not.real" not in got)
        check("model sees the previous turn",
              "class.materials" in prompts[-1], prompts[-1][-140:])
        p = await O.plan_smart("what's new in my feed")
        got = [t["kind"] for t in p["tasks"]]
        check("smart plan prefers rules", got == ["feed.digest"], str(got))
    finally:
        A.llm_ready, A.llm_json = old_ready, old_json

    p = await O.plan_smart("please surprise me with something unrelated")
    check("smart plan falls back to class search",
          [t["kind"] for t in p["tasks"]] == ["class.search"],
          str([t["kind"] for t in p["tasks"]]))


async def test_mirror_echo() -> None:
    """Mirror posts landing in the bot's own DM must never be answered."""
    B.MIRROR_POSTED.clear()
    B.MIRROR_POSTED[4242] = time.time()
    check("mirror echo by id", B.is_mirror_echo(4242, "Full description", False))
    check("mirror echo id consumed", 4242 not in B.MIRROR_POSTED)
    check("mirror echo while busy", B.is_mirror_echo(1, "Assignments", True))
    check("command while busy is not echo",
          not B.is_mirror_echo(1, "/status", True))
    check("owner text when idle is not echo",
          not B.is_mirror_echo(1, "hello", False))
    B.MIRROR_POSTED.clear()


async def main() -> int:
    parser = argparse.ArgumentParser(description="Fake-event simulation")
    parser.add_argument("--rag", action="store_true",
                        help="also run live index, rerank and long-RAG checks")
    args = parser.parse_args()

    print(f"simulating on {DB_COPY}")
    test_dates()
    test_human_schedule()
    test_routing()
    test_review()
    test_prompts()
    test_model_cleanup()
    test_event_answer()
    test_stale_topic()
    test_exam_dedupe()
    test_time_helpers()
    test_discovery_helpers()
    test_course_materials()
    await test_dm_memory()
    await test_learning()
    await test_starter()
    await test_clarify()
    await test_resolve_cache()
    await test_engine_guard()
    await test_commands()
    await test_chat()
    await test_conversation()
    await test_buttons()
    await test_task_bus()
    await test_orchestrator()
    await test_smart_plan()
    await test_mirror_echo()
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
