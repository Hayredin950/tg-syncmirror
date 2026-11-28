"""Frozen eval set and promotion gate.

The learning layer may change *how* the assistant reads and routes, never
*what* the class posts say. This module keeps that honest:

* a fixed set of date cases (positive and negative) that must keep passing,
* an index-recall set built from real class posts,
* an invented-date check that must stay at zero.

Nothing here edits code or settings. A candidate prompt, rule or example
bank is promoted only when `run()` still reports zero invented dates and
no accuracy loss. Results are stored in `learning_runs` so every attempt is
reversible and auditable.
"""
from __future__ import annotations

import datetime as dt
import json
import time

# (text, post timestamp, expected date or "" when no date may be invented)
DATE_CASES: list[tuple[str, str, str]] = [
    ("Mid exam on 9 Dec at 8:00", "2026-11-18T10:00", "2026-12-09"),
    ("Exam on December 9, 2026", "2026-11-18T10:00", "2026-12-09"),
    ("Quiz on Friday", "2026-11-18T10:00", "2026-11-20"),
    ("Final exam tomorrow", "2026-11-18T10:00", "2026-11-19"),
    ("Mid exam on 20/11", "2026-11-18T10:00", "2026-11-20"),
    ("Test next Tuesday", "2026-11-18T10:00", "2026-11-24"),
    ("Mid exam on Nov 24", "2026-11-18T10:00", "2026-11-24"),
    ("Quiz on 2026-12-01", "2026-11-18T10:00", "2026-12-01"),
    ("Exam on Monday", "2026-11-18T10:00", "2026-11-23"),
    ("Mid exam on 09 December 2026", "2026-11-18T10:00", "2026-12-09"),
    ("Exam in 3 days", "2026-11-18T10:00", "2026-11-21"),
    ("Quiz in two weeks", "2026-11-18T10:00", "2026-12-02"),
    ("Exam next week", "2026-11-18T10:00", "2026-11-25"),
    ("Mid exam on 1/12/26", "2026-11-18T10:00", "2026-12-01"),
    ("Mid exam on 30/11 at 8:30", "2026-11-18T10:00", "2026-11-30"),
    ("Quiz on Sunday", "2026-11-18T10:00", "2026-11-22"),
    ("Exam day after tomorrow", "2026-11-18T10:00", "2026-11-20"),
    ("Class moved to 4 January", "2026-11-18T10:00", "2027-01-04"),
    ("Mid exam on 5 Jan 2027", "2026-11-18T10:00", "2027-01-05"),
    ("Mid exam on 31/12", "2026-11-18T10:00", "2026-12-31"),
    # no date is stated: the parser must stay silent, not guess
    ("The exam was cancelled", "2026-11-18T10:00", ""),
    ("No exam date has been announced yet", "2026-11-18T10:00", ""),
    ("Bring your student ID to the exam", "2026-11-18T10:00", ""),
    ("Mid exam coverage: chapters 1-5", "2026-11-18T10:00", ""),
    ("Quiz on chapters 3 and 4", "2026-11-18T10:00", ""),
    ("Exam starts at 8:00 in room 204", "2026-11-18T10:00", ""),
]

# Answers that name a date the context does not contain must be caught.
GUARD_CASES: list[tuple[str, str, bool]] = [
    ("The final exam is on 2031-05-05 at 10:00.",
     "Mid exam on 9 Dec 2026 at 8:00", True),
    ("The mid exam is on 9 Dec 2026 at 8:00.",
     "Mid exam on 9 Dec 2026 at 8:00", False),
    ("Class moved to 14:30 in room 204.",
     "Class moved to 14:30 in room 204.", False),
]

# Posts that should wait for a human because the date is missing, and posts
# that must not fill the queue with ordinary chatter.
REVIEW_CASES: list[tuple[str, bool]] = [
    ("Mid exam next month, room 204", True),
    ("Exam starts at 8:00 in room 204", True),
    ("Quiz on chapters 3 and 4", True),
    ("Assignment due soon, submit on the portal", True),
    ("The exam was hard", False),
    ("No exam tomorrow", False),
    ("Study for the exam", False),
    ("Lecture notes for chapter 3 are uploaded", False),
]

# Prompt bodies that must stay JSON-only and substantial, even after an edit.
PROMPT_NAMES = ("agenda.extract", "rag.answer", "rag.deep", "rag.rerank")

# Phrasings the router should learn, and ones it must leave to the model.
INTENT_CASES: list[tuple[str, str]] = [
    ("when is the wireless exam", "exam"),
    ("when do we write the final", "exam,final"),
    ("what chapters are in the mid", "exam,mid"),
    ("what do we need to submit", "assignment"),
    ("when is the assignment due", "assignment"),
    ("where can i find the slides", "material"),
    ("send me the lecture notes", "material"),
    ("any class news", "update"),
    ("what did i miss in class", "update"),
    ("is class cancelled tomorrow", "update"),
    ("what is the weather tomorrow", ""),
    ("book me a flight", ""),
    ("the exam was hard", ""),
    ("tell me a joke", ""),
]


def ensure(conn) -> None:
    conn.executescript("""
    create table if not exists eval_cases(
        id integer primary key autoincrement,
        kind text not null, question text not null, expect text not null,
        note text default '', created real, unique(kind, question));
    create table if not exists learning_runs(
        id integer primary key autoincrement,
        ts real, name text, passed integer, score real, detail text);
    create table if not exists intent_examples(
        id integer primary key autoincrement,
        phrase text not null, intent text not null,
        source text default 'user', ts real, unique(phrase, intent));
    """)
    conn.commit()


def seed(conn) -> int:
    """Insert the frozen date cases once; never overwrite a stored case."""
    added = 0
    now = time.time()
    for text, base, expect in DATE_CASES:
        cur = conn.execute(
            "insert or ignore into eval_cases(kind,question,expect,note,created)"
            " values ('date',?,?,?,?)", (text, expect, base, now))
        added += cur.rowcount
    conn.commit()
    return added


def seed_index_cases(conn, limit: int = 20) -> int:
    """Freeze real posts as self-retrieval cases (index recall)."""
    have = conn.execute(
        "select count(*) from eval_cases where kind='index'").fetchone()[0]
    if have >= limit:
        return 0
    rows = conn.execute(
        "select ref, msg_id, topic_name, text from class_knowledge "
        "where coalesce(kind,'')<>'deleted' and length(text) between 80 and 700"
        " order by ts desc limit ?", (max(1, int(limit - have)) * 4,)).fetchall()
    added = 0
    now = time.time()
    for ref, mid, topic, text in rows:
        if have + added >= limit:
            break
        words = " ".join((text or "").split()).split()
        if len(words) < 12:
            continue
        query = " ".join(words[:10])
        expect = json.dumps({"ref": ref, "msg_id": int(mid or 0)})
        cur = conn.execute(
            "insert or ignore into eval_cases(kind,question,expect,note,created)"
            " values ('index',?,?,'',?)", (query, expect, now))
        added += cur.rowcount
    conn.commit()
    return added


def run(conn, parse_date, search, guard=None, review=None,
        intent=None, prompts=None) -> dict:
    """Run every frozen case. Never raises for a single bad case."""
    ensure(conn)
    seed(conn)
    seed_index_cases(conn)

    dates = conn.execute(
        "select question, expect, note from eval_cases where kind='date'"
    ).fetchall()
    date_ok, date_fail = 0, []
    for question, expect, base in dates:
        try:
            got = parse_date(question, dt.datetime.fromisoformat(base))
            got = got.isoformat() if got else ""
        except Exception as e:                       # noqa: BLE001
            got = f"error:{type(e).__name__}"
        if got == (expect or ""):
            date_ok += 1
        else:
            date_fail.append({"case": question, "want": expect or "(none)",
                              "got": got or "(none)"})

    index_ok, index_fail = 0, []
    cases = conn.execute(
        "select question, expect from eval_cases where kind='index'"
    ).fetchall()
    for question, expect in cases:
        try:
            want = json.loads(expect)
            hits = search(question, 5)
            found = any(int(h.get("msg_id") or 0) == int(want.get("msg_id") or 0)
                        and str(h.get("ref") or "") == str(want.get("ref") or "")
                        for h in (hits or []))
        except Exception as e:                       # noqa: BLE001
            found = False
            want = {"error": f"{type(e).__name__}: {e}"}
        if found:
            index_ok += 1
        else:
            index_fail.append({"query": question[:60],
                               "want": f"{want.get('ref')}/{want.get('msg_id')}"})

    invented, guard_fail = 0, []
    if guard is not None:
        for text, context, should_flag in GUARD_CASES:
            try:
                _safe, bad = guard(text, context)
                flagged = bool(bad)
            except Exception as e:                   # noqa: BLE001
                flagged = False
                guard_fail.append({"case": text[:50],
                                   "error": type(e).__name__})
                continue
            if flagged != should_flag:
                guard_fail.append({"case": text[:50],
                                   "want": "flag" if should_flag else "keep"})
            if should_flag and not flagged:
                invented += 1

    review_ok, review_fail = 0, []
    if review is not None:
        for text, should_queue in REVIEW_CASES:
            try:
                got = bool(review(text))
            except Exception as e:                   # noqa: BLE001
                got = False
                review_fail.append({"case": text[:50],
                                    "error": type(e).__name__})
                continue
            if got == should_queue:
                review_ok += 1
            else:
                review_fail.append({"case": text[:50],
                                    "want": "queue" if should_queue else "ignore"})

    intent_ok, intent_fail = 0, []
    if intent is not None:
        for text, want in INTENT_CASES:
            try:
                got = str(intent(text) or "")
            except Exception as e:                   # noqa: BLE001
                got = f"error:{type(e).__name__}"
            if got == want:
                intent_ok += 1
            else:
                intent_fail.append({"case": text[:50],
                                    "want": want or "(none)",
                                    "got": got or "(none)"})

    prompt_ok, prompt_fail = 0, []
    if prompts is not None:
        for name in PROMPT_NAMES:
            try:
                body = str(prompts(name) or "")
            except Exception as e:                   # noqa: BLE001
                body = ""
                prompt_fail.append({"case": name, "error": type(e).__name__})
                continue
            if len(body) >= 80 and "json" in body.lower():
                prompt_ok += 1
            else:
                prompt_fail.append({"case": name,
                                    "why": "empty, too short, or not JSON-only"})

    total = (len(dates) + len(cases)
             + (len(GUARD_CASES) if guard else 0)
             + (len(REVIEW_CASES) if review else 0)
             + (len(INTENT_CASES) if intent else 0)
             + (len(PROMPT_NAMES) if prompts else 0))
    passed = (date_ok + index_ok
              + ((len(GUARD_CASES) - len(guard_fail)) if guard else 0)
              + review_ok + intent_ok + prompt_ok)
    score = round(passed / total, 3) if total else 0.0
    ok = (not date_fail and not index_fail and not guard_fail
          and not review_fail and not intent_fail and not prompt_fail)

    detail = json.dumps({
        "dates": {"ok": date_ok, "total": len(dates), "fail": date_fail[:8]},
        "index": {"ok": index_ok, "total": len(cases), "fail": index_fail[:8]},
        "guard": {"invented": invented, "fail": guard_fail[:8]},
        "review": {"ok": review_ok, "total": len(REVIEW_CASES) if review else 0,
                   "fail": review_fail[:8]},
        "intent": {"ok": intent_ok, "total": len(INTENT_CASES) if intent else 0,
                   "fail": intent_fail[:8]},
        "prompts": {"ok": prompt_ok,
                    "total": len(PROMPT_NAMES) if prompts else 0,
                    "fail": prompt_fail[:8]},
    }, ensure_ascii=False)
    conn.execute(
        "insert into learning_runs(ts,name,passed,score,detail) "
        "values (?,?,?,?,?)",
        (time.time(), "eval", 1 if ok else 0, score, detail))
    conn.commit()
    return {"ok": ok, "score": score, "total": total,
            "dates": {"ok": date_ok, "total": len(dates), "fail": date_fail},
            "index": {"ok": index_ok, "total": len(cases), "fail": index_fail},
            "guard": {"invented": invented, "fail": guard_fail},
            "review": {"ok": review_ok,
                       "total": len(REVIEW_CASES) if review else 0,
                       "fail": review_fail},
            "intent": {"ok": intent_ok,
                       "total": len(INTENT_CASES) if intent else 0,
                       "fail": intent_fail},
            "prompts": {"ok": prompt_ok,
                        "total": len(PROMPT_NAMES) if prompts else 0,
                        "fail": prompt_fail}}


def last_run(conn) -> dict | None:
    ensure(conn)
    row = conn.execute(
        "select ts,passed,score,detail from learning_runs "
        "where name='eval' order by id desc limit 1").fetchone()
    if not row:
        return None
    try:
        detail = json.loads(row[3] or "{}")
    except (TypeError, ValueError):
        detail = {}
    return {"ts": row[0], "passed": bool(row[1]), "score": row[2],
            "detail": detail}


def add_intent(conn, phrase: str, intent: str, source: str = "user") -> bool:
    phrase = " ".join((phrase or "").split())[:300]
    intent = (intent or "").strip()[:40]
    if not phrase or not intent:
        return False
    cur = conn.execute(
        "insert or ignore into intent_examples(phrase,intent,source,ts) "
        "values (?,?,?,?)", (phrase, intent, source, time.time()))
    conn.commit()
    return bool(cur.rowcount)


def intent_rows(conn, intent: str | None = None) -> list[tuple[str, str]]:
    ensure(conn)
    if intent:
        rows = conn.execute(
            "select phrase,intent from intent_examples where intent=? "
            "order by ts desc", (intent,)).fetchall()
    else:
        rows = conn.execute(
            "select phrase,intent from intent_examples order by ts desc"
        ).fetchall()
    return [(r[0], r[1]) for r in rows]
