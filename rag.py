"""rag.py — hybrid retrieval for SyncMirror's class knowledge.

The design is deliberately boring and auditable:

* **Light RAG** — every class post is a chunk, indexed in SQLite FTS5 (BM25).
* **Dense RAG** — optional embeddings (Gemini/OpenAI-compatible) stored as
  float32 blobs, cosine-ranked in pure Python. No numpy, no vector server.
* **Graph RAG** — courses, dates, people, files, rooms and acronyms become
  entities linked to chunks; a query links entities and walks one hop.
* **Long RAG** — broad questions are grouped by course/topic and summarised
  map-reduce style, with a deterministic excerpt fallback.
* **Rerank** — the LLM listwise-reranks the fused candidates. Every fact
  still comes from the retrieved posts; the module never invents text.

This module does not import assistant.py. The host injects the primitives it
already has (norm, clip, course labels, typo fixer, LLM JSON call, logging).
"""

from __future__ import annotations

import array
import hashlib
import json
import math
import os
import re
import sqlite3
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

# --------------------------------------------------------------- primitives --

_EMPTY_MARKERS = {"", "[photo]", "[video]", "[sticker]", "[gif]", "[file]",
                  "[deleted]", "[document]", "[audio]", "[voice]"}

_STOP = {
    "the", "and", "for", "you", "your", "with", "this", "that", "have",
    "from", "was", "were", "are", "what", "when", "where", "which", "how",
    "can", "could", "would", "should", "please", "about", "there", "here",
    "his", "her", "him", "she", "they", "them", "our", "not", "but", "all",
    "will", "just", "get", "got", "now", "today", "tomorrow", "week",
    "hello", "hey", "thanks", "thank", "okay", "ok", "yes", "yeah", "is",
    "my", "me", "we", "do", "does", "did", "on", "in", "at", "of", "to",
    "a", "an", "i", "it", "be", "any", "has", "had", "whats", "tell",
    "know", "give", "show", "find", "want", "need", "like", "some", "much",
    "many", "also", "still", "been", "being", "into", "than", "then",
}

# academic synonyms, so a question does not have to use the post's words
_SYNONYMS = {
    "exam": ("test", "midterm", "mid", "assessment", "quiz", "final"),
    "exams": ("exam", "test", "midterm", "assessment", "quiz"),
    "test": ("exam", "quiz", "assessment", "midterm"),
    "quiz": ("test", "exam", "midterm"),
    "midterm": ("mid", "exam", "test"),
    "final": ("exam", "final exam"),
    "assignment": ("homework", "hw", "task", "project", "submission",
                   "submit", "exercise", "deliverable"),
    "assignments": ("assignment", "homework", "hw", "tasks", "submissions"),
    "homework": ("assignment", "hw", "task"),
    "hw": ("homework", "assignment"),
    "deadline": ("due", "submit", "submission", "last date", "cutoff"),
    "due": ("deadline", "submit", "submission"),
    "submit": ("submission", "deadline", "due", "upload"),
    "material": ("materials", "pdf", "slide", "slides", "notes", "chapter",
                 "handout", "resource", "file", "document", "book"),
    "materials": ("material", "pdf", "slides", "notes", "chapters",
                  "handouts", "files", "resources"),
    "slides": ("slide", "pdf", "notes", "material", "chapter"),
    "notes": ("note", "slides", "material", "pdf"),
    "pdf": ("document", "slides", "notes", "material", "file"),
    "schedule": ("timetable", "class time", "lecture time", "weekly"),
    "timetable": ("schedule", "weekly classes", "class time"),
    "cancel": ("cancelled", "canceled", "postponed", "moved", "off",
               "suspended", "replaced"),
    "cancelled": ("cancel", "canceled", "postponed", "moved", "off"),
    "postponed": ("moved", "rescheduled", "cancel", "new date"),
    "moved": ("postponed", "rescheduled", "new date", "changed"),
    "room": ("hall", "classroom", "building", "venue", "lab", "section"),
    "lab": ("laboratory", "practical", "session", "group"),
    "teacher": ("instructor", "professor", "prof", "doctor", "lecturer"),
    "instructor": ("teacher", "professor", "prof", "lecturer"),
    "prof": ("professor", "instructor", "teacher"),
    "project": ("assignment", "group work", "final project", "deliverable",
                "proposal"),
    "presentation": ("demo", "defense", "present", "slides", "demo day"),
    "attendance": ("present", "roll", "register", "absent"),
    "group": ("team", "section", "group work", "members"),
    "coverage": ("covered", "covers", "topics", "chapters", "syllabus"),
    "covered": ("coverage", "topics", "chapters", "went through"),
    "chapter": ("chapters", "unit", "pdf", "slides", "material"),
}

_KIND_WORDS = {"exam", "exams", "quiz", "quizzes", "midterm", "midterms",
               "final", "finals", "test", "tests", "assignment",
               "assignments", "homework", "hw", "deadline", "deadlines",
               "material", "materials", "class", "classes", "lecture",
               "lectures", "schedule", "timetable"}

_GENERIC_QUERY = {"class", "classes", "lecture", "lectures", "schedule",
                  "timetable", "time", "post", "posts", "today", "tomorrow",
                  "week", "thing", "things", "stuff"}

_MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep",
           "oct", "nov", "dec")
_MONTH_PAT = "|".join(_MONTHS)

_BROAD = re.compile(
    r"\b(summar\w*|overview|roundup|recap|everything|all\s+(?:the\s+)?"
    r"(?:posts|updates|news|class)|what(?:'s| is| has| did)\s+(?:new|happened|"
    r"going on|been happening)|catch\s+me\s+up|this\s+week|last\s+week|"
    r"these\s+days|so\s+far|recently|latest|status|any\s+news)\b", re.I)

_DATE_RE = re.compile(
    r"\b(20\d{2}-\d{2}-\d{2}"
    r"|\d{1,2}(?:st|nd|rd|th)?\s+(?:" + _MONTH_PAT + r")[a-z]*\.?"
    r"(?:\s*,?\s*20\d{2})?"
    r"|(?:" + _MONTH_PAT + r")[a-z]*\.?\s+\d{1,2}(?:st|nd|rd|th)?"
    r"(?:\s*,?\s*20\d{2})?"
    r"|\d{1,2}:\d{2})\b", re.I)
_TIME_RE = re.compile(r"\b\d{1,2}:\d{2}\b")

_PEOPLE_RE = re.compile(
    r"\b(?:from|by|dr|dr\.|mr|mr\.|mrs|mrs\.|ms|ms\.|prof|prof\.|"
    r"instructor|teacher)\s+([A-Z][a-z]{2,}(?:\s+[A-Z][a-z]{2,})?)")
_FILE_RE = re.compile(
    r"\b[\w][\w\-. ]{1,48}\.(?:pdf|docx?|pptx?|xlsx?|zip|rar|7z|py|ipynb|"
    r"cpp|cc|java|txt|png|jpe?g)\b", re.I)
_PLACE_RE = re.compile(
    r"\b(?:room|hall|classroom|lab|building|block|section)\s*[A-Z]?\d{1,3}\b",
    re.I)
_ACRONYM_RE = re.compile(r"\b[A-Z]{2,6}\b")
_ACRONYM_STOP = {"THE", "AND", "FOR", "PDF", "YOU", "NOT", "BUT", "ALL",
                 "ANY", "NEW", "MID", "EXAM", "LAB", "TBA", "AM", "PM"}

EMBED_DEFAULT_MODEL = "gemini-embedding-001"
EMBED_DEFAULT_DIMS = 768


# ------------------------------------------------------------------- context --

@dataclass
class Ctx:
    conn: sqlite3.Connection
    norm: Callable[[str], str]
    clip: Callable[[str, int], str]
    course_labels: Callable[[str], list[str]]
    fix_typos: Callable[[str], str]
    log: Callable[[str], None]
    llm_json: Callable[..., Awaitable[dict]] | None = None
    llm_ready: Callable[[], bool] = lambda: False
    ref_link: Callable[[str, int], str] = lambda ref, mid: ""
    allowed_refs: Callable[[], set[str]] = lambda: set()
    prompt: Callable[[str, str], str] = lambda name, default: default
    now: Callable[[], float] = time.time


_C: Ctx | None = None
_READY = False
_VEC_CACHE: dict[str, Any] = {}
_QVEC: dict[str, list[float]] = {}
_RERANK_CACHE: dict[str, tuple[float, list[str]]] = {}
_LAST_INDEX = 0.0


def init(conn: sqlite3.Connection, *, norm, clip, course_labels, fix_typos,
         log, llm_json=None, llm_ready=None, ref_link=None,
         allowed_refs=None, now=None, prompt=None) -> None:
    """Inject the host's helpers once, after assistant.py has loaded."""
    global _C, _READY
    _C = Ctx(conn=conn, norm=norm, clip=clip, course_labels=course_labels,
             fix_typos=fix_typos, log=log, llm_json=llm_json,
             llm_ready=llm_ready or (lambda: False),
             ref_link=ref_link or (lambda ref, mid: ""),
             allowed_refs=allowed_refs or (lambda: set()),
             prompt=prompt or (lambda name, default: default),
             now=now or time.time)
    _READY = False


def _ctx() -> Ctx:
    if _C is None:
        raise RuntimeError("rag.init() was not called")
    return _C


def _one_line(text: str) -> str:
    return " ".join((text or "").split())


def _sha(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8", "ignore")).hexdigest()


def _meta_get(k: str) -> str:
    row = _ctx().conn.execute("select v from rag_meta where k=?", (k,)).fetchone()
    return row[0] if row else ""


def _meta_set(k: str, v: str) -> None:
    c = _ctx().conn
    c.execute("insert into rag_meta(k,v) values (?,?) on conflict(k) do update "
              "set v=excluded.v", (k, str(v)))
    c.commit()


# -------------------------------------------------------------------- schema --

def ensure() -> None:
    global _READY
    if _READY:
        return
    c = _ctx().conn
    c.executescript("""
    create table if not exists rag_chunks(
        id integer primary key, key text unique, ref text, msg_id integer,
        topic text, kind text, text text, link text, ts real, hash text);
    create virtual table if not exists rag_fts using fts5(
        text, topic, kind, content='rag_chunks', content_rowid='id',
        tokenize='porter unicode61 remove_diacritics 2');
    create trigger if not exists rag_ai after insert on rag_chunks begin
        insert into rag_fts(rowid,text,topic,kind)
        values (new.id,new.text,new.topic,new.kind);
    end;
    create trigger if not exists rag_ad after delete on rag_chunks begin
        insert into rag_fts(rag_fts,rowid,text,topic,kind)
        values ('delete',old.id,old.text,old.topic,old.kind);
    end;
    create trigger if not exists rag_au after update on rag_chunks begin
        insert into rag_fts(rag_fts,rowid,text,topic,kind)
        values ('delete',old.id,old.text,old.topic,old.kind);
        insert into rag_fts(rowid,text,topic,kind)
        values (new.id,new.text,new.topic,new.kind);
    end;
    create table if not exists rag_vec(
        key text primary key, model text, dim integer, vec blob, hash text,
        ts real);
    create table if not exists rag_qcache(
        hash text primary key, model text, dim integer, vec blob, ts real);
    create table if not exists rag_entities(
        id integer primary key, kind text, name text, unique(kind,name));
    create table if not exists rag_links(
        chunk_id integer, entity_id integer, weight real default 1,
        primary key(chunk_id,entity_id));
    create table if not exists rag_summaries(
        key text primary key, body text, sources text, ts real);
    create table if not exists rag_meta(k text primary key, v text);
    """)
    c.commit()
    _READY = True


# ------------------------------------------------------------------ indexing --

def _allowed(ref: str) -> bool:
    refs = _ctx().allowed_refs()
    return (not refs) or (str(ref) in refs)


def _chunk_text(topic: str, kind: str, text: str) -> str:
    """What the index sees. Topic and kind are searchable, but the raw post
    stays the authoritative text shown to the user."""
    body = _one_line(text)
    head = " · ".join(x for x in (_one_line(topic), (kind or "").lower()) if x)
    return (head + ". " + body).strip() if head else body


def _extract_entities(topic: str, kind: str, text: str) -> set[tuple[str, str]]:
    ctx = _ctx()
    blob = f"{topic or ''} {text or ''}"
    out: set[tuple[str, str]] = set()
    for label in ctx.course_labels(blob) or []:
        name = ctx.norm(str(label))
        if name:
            out.add(("course", name))
    for m in _DATE_RE.finditer(blob):
        token = ctx.norm(m.group(0))
        if token:
            if _TIME_RE.fullmatch(token):
                out.add(("time", token))
            else:
                out.add(("date", token))
    for m in _PEOPLE_RE.finditer(text or ""):
        name = ctx.norm(m.group(1))
        if len(name) >= 3:
            out.add(("person", name))
    for m in _FILE_RE.finditer(text or ""):
        name = ctx.norm(m.group(0)).strip(" .")
        if name:
            out.add(("file", name))
    for m in _PLACE_RE.finditer(blob):
        out.add(("place", ctx.norm(m.group(0))))
    for m in _ACRONYM_RE.finditer(text or ""):
        token = m.group(0)
        if token not in _ACRONYM_STOP and len(token) >= 2:
            out.add(("acronym", token.lower()))
    return out


def _index_graph(chunk_id: int, topic: str, kind: str, text: str) -> None:
    c = _ctx().conn
    c.execute("delete from rag_links where chunk_id=?", (chunk_id,))
    for ekind, name in _extract_entities(topic, kind, text):
        c.execute("insert or ignore into rag_entities(kind,name) values (?,?)",
                  (ekind, name))
        row = c.execute("select id from rag_entities where kind=? and name=?",
                        (ekind, name)).fetchone()
        if row:
            c.execute("insert or replace into rag_links(chunk_id,entity_id,"
                      "weight) values (?,?,1)", (chunk_id, row[0]))


def index_new(force: bool = False) -> dict:
    """Bring FTS + graph up to date. Cheap enough to run on a timer."""
    global _LAST_INDEX
    ensure()
    ctx = _ctx()
    c = ctx.conn
    rows = c.execute(
        "select key,ref,msg_id,topic_name,kind,text,link,ts from class_knowledge "
        "where coalesce(kind,'')<>'deleted'").fetchall()
    have = {}
    for cid, key, h in c.execute(
            "select id,key,hash from rag_chunks").fetchall():
        have[key] = (cid, h)
    live = set()
    added = updated = removed = 0
    for key, ref, mid, topic, kind, text, link, ts in rows:
        key = str(key)
        if not _allowed(ref):
            continue
        body = _one_line(text)
        live.add(key)
        h = _sha(ctx.norm(f"{topic or ''}|{kind or ''}|{body}"))
        if key not in have:
            cur = c.execute(
                "insert into rag_chunks(key,ref,msg_id,topic,kind,text,link,ts,"
                "hash) values (?,?,?,?,?,?,?,?,?)",
                (key, str(ref or ""), int(mid or 0), topic or "", kind or "",
                 body, link or "", float(ts or 0), h))
            _index_graph(int(cur.lastrowid), topic or "", kind or "", body)
            added += 1
        elif force or have[key][1] != h:
            cid = have[key][0]
            c.execute(
                "update rag_chunks set ref=?,msg_id=?,topic=?,kind=?,text=?,"
                "link=?,ts=?,hash=? where id=?",
                (str(ref or ""), int(mid or 0), topic or "", kind or "", body,
                 link or "", float(ts or 0), h, cid))
            _index_graph(cid, topic or "", kind or "", body)
            updated += 1
    for key, (cid, _h) in have.items():
        if key not in live:
            c.execute("delete from rag_chunks where id=?", (cid,))
            c.execute("delete from rag_links where chunk_id=?", (cid,))
            c.execute("delete from rag_vec where key=?", (key,))
            removed += 1
    # orphaned links/entities after removals
    c.execute("delete from rag_links where chunk_id not in "
              "(select id from rag_chunks)")
    c.execute("delete from rag_entities where id not in "
              "(select entity_id from rag_links)")
    c.commit()
    _LAST_INDEX = time.time()
    if added or updated or removed:
        ctx.log(f"rag index: +{added} ~{updated} -{removed} "
                f"({len(live)} chunks)")
        _meta_set("indexed_at", str(_LAST_INDEX))
    return {"chunks": len(live), "added": added, "updated": updated,
            "removed": removed}


def _maybe_index() -> None:
    try:
        if time.time() - _LAST_INDEX > 45:
            index_new()
    except Exception as e:
        _ctx().log(f"rag index skipped: {type(e).__name__}: {e}")


# ---------------------------------------------------------------- embeddings --

def embed_model() -> str:
    return (os.environ.get("RAG_EMBED_MODEL") or EMBED_DEFAULT_MODEL).strip()


def embed_dims() -> int:
    try:
        return max(64, min(3072, int(os.environ.get("RAG_EMBED_DIMS")
                                     or EMBED_DEFAULT_DIMS)))
    except ValueError:
        return EMBED_DEFAULT_DIMS


def _api_keys() -> list[str]:
    raw: list[str] = []
    for part in re.split(r"[,;\s]+", os.environ.get("LLM_API_KEY", "")):
        if part.strip():
            raw.append(part.strip())
    for part in re.split(r"[,;\s]+", os.environ.get("LLM_API_KEYS", "")):
        if part.strip():
            raw.append(part.strip())
    for name, value in os.environ.items():
        if re.fullmatch(r"LLM_API_KEY_\d+", name) and value.strip():
            raw.append(value.strip())
    out = []
    for k in raw:
        if k not in out:
            out.append(k)
    return out


def _embed_call(texts: list[str], timeout: float = 30) -> list[list[float]]:
    """One embeddings request. Rotates keys, returns [] on total failure."""
    base = (os.environ.get("LLM_BASE_URL")
            or "https://api.openai.com/v1").rstrip("/")
    model, dims = embed_model(), embed_dims()
    payload = json.dumps({"model": model, "input": texts,
                          "dimensions": dims}).encode()
    last = None
    for key in (_api_keys() or [""]):
        req = urllib.request.Request(
            base + "/embeddings", data=payload,
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {key}"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = json.loads(r.read().decode())
            items = data.get("data") or []
            items = sorted(items, key=lambda x: int(x.get("index", 0)))
            out = [list(map(float, it.get("embedding") or [])) for it in items]
            if len(out) == len(texts) and out and out[0]:
                return out
            raise ValueError(f"bad embedding count {len(out)}")
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (401, 403):
                continue
            if e.code == 429:
                time.sleep(1.2)
                continue
        except Exception as e:
            last = e
    if last:
        _ctx().log(f"rag embed: {type(last).__name__}: {str(last)[:120]}")
    return []


def _pack_vec(vec: list[float]) -> bytes:
    return array.array("f", vec).tobytes()


def _unpack_vec(blob: bytes) -> array.array:
    a = array.array("f")
    a.frombytes(blob)
    return a


def _normalize(vec: list[float]) -> list[float]:
    n = math.sqrt(sum(x * x for x in vec)) or 1.0
    return [x / n for x in vec]


def embed_pending(budget_s: float = 8.0, batch: int = 24) -> dict:
    """Embed chunks that have no vector yet. Resumable and rate-limit friendly."""
    ensure()
    ctx = _ctx()
    c = ctx.conn
    model, dims = embed_model(), embed_dims()
    if model != _meta_get("embed_model") or str(dims) != _meta_get("embed_dim"):
        # a model/dimension change invalidates every stored vector
        c.execute("delete from rag_vec")
        c.commit()
        _meta_set("embed_model", model)
        _meta_set("embed_dim", str(dims))
        _meta_set("embed_ok", "0")
    rows = c.execute(
        "select c.key,c.topic,c.kind,c.text,c.hash from rag_chunks c "
        "left join rag_vec v on v.key=c.key "
        "where v.key is null or v.hash<>c.hash or v.model<>? or v.dim<>? "
        "order by c.ts desc limit ?", (model, dims, max(1, int(batch)))).fetchall()
    if not rows:
        return {"embedded": 0, "pending": 0}
    texts = [f"topic: {topic or 'class'}. type: {kind or 'post'}. "
             f"{(text or '')[:1500]}" for _k, topic, kind, text, _h in rows]
    started = time.time()
    vecs = _embed_call(texts, timeout=max(4.0, budget_s))
    if not vecs:
        _meta_set("embed_last_error", str(int(time.time())))
        return {"embedded": 0, "pending": len(rows), "error": True}
    done = 0
    for (key, _t, _k, _text, h), vec in zip(rows, vecs):
        if len(vec) != dims:
            continue
        vec = _normalize(vec)
        c.execute("insert or replace into rag_vec(key,model,dim,vec,hash,ts) "
                  "values (?,?,?,?,?,?)",
                  (key, model, dims, _pack_vec(vec), h, time.time()))
        done += 1
    c.commit()
    _meta_set("embed_ok", "1")
    _meta_set("embed_at", str(int(time.time())))
    if done:
        ctx.log(f"rag embed: {done} chunk(s) in {time.time()-started:.1f}s")
    pending = c.execute(
        "select count(*) from rag_chunks c left join rag_vec v on v.key=c.key "
        "where v.key is null or v.hash<>c.hash or v.model<>? or v.dim<>?",
        (model, dims)).fetchone()[0]
    return {"embedded": done, "pending": int(pending or 0)}


def _query_vec(query: str, allow_api: bool = True) -> list[float] | None:
    q = _one_line(query)
    if not q:
        return None
    h = _sha(f"{embed_model()}|{embed_dims()}|{q.lower()}")
    if h in _QVEC:
        return _QVEC[h]
    row = _ctx().conn.execute(
        "select vec from rag_qcache where hash=? and model=? and dim=?",
        (h, embed_model(), embed_dims())).fetchone()
    if row:
        try:
            vec = list(_unpack_vec(row[0]))
            _QVEC[h] = vec
            return vec
        except Exception:
            pass
    if not allow_api:
        return None
    got = _embed_call([q], timeout=6)
    if not got:
        return None
    vec = _normalize(got[0])
    _QVEC[h] = vec
    try:
        _ctx().conn.execute(
            "insert or replace into rag_qcache(hash,model,dim,vec,ts) "
            "values (?,?,?,?,?)",
            (h, embed_model(), embed_dims(), _pack_vec(vec), time.time()))
        _ctx().conn.commit()
        _ctx().conn.execute(
            "delete from rag_qcache where hash not in "
            "(select hash from rag_qcache order by ts desc limit 400)")
        _ctx().conn.commit()
    except Exception:
        pass
    return vec


# ------------------------------------------------------------------ retrieval --

def _expand_terms(query: str) -> list[str]:
    ctx = _ctx()
    low = ctx.norm(ctx.fix_typos(query))
    words = re.findall(r"[a-z0-9][a-z0-9+#.\-]{1,}", low)
    out: list[str] = []
    for w in words:
        if w in _STOP or w in _GENERIC_QUERY:
            continue
        out.append(w)
        for s in _SYNONYMS.get(w, ()):
            for part in re.findall(r"[a-z0-9][a-z0-9+#.\-]{1,}", s):
                out.append(part)
    for label in ctx.course_labels(query) or []:
        out.append(ctx.norm(str(label)))
    seen, keep = set(), []
    for w in out:
        w = w.strip(".")
        if len(w) < 2 or w in seen:
            continue
        seen.add(w)
        keep.append(w)
    return keep[:20]


def _profile(query: str) -> tuple[set[str], set[str], set[str]]:
    """Courses named in the query, all content terms, and intent words."""
    ctx = _ctx()
    low = ctx.norm(ctx.fix_typos(query))
    courses = {ctx.norm(x) for x in (ctx.course_labels(query) or []) if x}
    terms = {w for w in re.findall(r"[a-z0-9][a-z0-9+#.\-]{1,}", low)
             if w not in _STOP and w not in _GENERIC_QUERY}
    kinds = {w for w in terms if w in _KIND_WORDS}
    return courses, terms, kinds


def _has(hay: str, term: str) -> bool:
    if not term:
        return False
    if len(term) <= 3:
        return bool(re.search(r"\b" + re.escape(term) + r"\b", hay))
    return term in hay


def _score_boost(query: str, item: dict) -> float:
    """Score after RRF: course precision, term coverage, phrase and recency."""
    ctx = _ctx()
    courses, terms, _kinds = _profile(query)
    hay = ctx.norm(f"{item.get('topic') or ''} {item.get('text') or ''}")
    boost = 0.0
    if courses:
        matched = [c for c in courses if _has(hay, c)]
        boost += 0.95 if matched else -0.42
        if len(matched) == len(courses) and len(courses) > 1:
            boost += 0.25
    rare = [t for t in terms if t not in _KIND_WORDS]
    if rare:
        boost += 0.22 * sum(1 for t in rare if _has(hay, t))
    phrase = " ".join(w for w in ctx.norm(query).split() if w not in _STOP)
    if phrase and phrase in hay:
        boost += 0.45
    kind = (item.get("kind") or "").lower()
    if re.search(r"\b(exam|test|quiz|midterm|final)\b", query or "", re.I):
        boost += 0.32 if kind in ("exam", "deadline") else 0.0
    if re.search(r"\b(assignment|homework|hw|project|deadline|due|submit)\b",
                 query or "", re.I):
        boost += 0.28 if kind in ("deadline", "assignment") else 0.0
    if re.search(r"\b(material|pdf|slide|notes|chapter|book|file)\b",
                 query or "", re.I):
        boost += 0.24 if kind == "material" else 0.0
    if re.search(r"\b(change|changed|new|cancel|postpone|moved|update)\b",
                 query or "", re.I):
        boost += 0.18 if kind in ("announcement", "update") else 0.0
    age = max(0.0, (time.time() - float(item.get("ts") or 0)) / 86400)
    boost += 0.22 * math.exp(-age / 50)
    return boost


def _fts_query(terms: list[str]) -> str:
    parts = []
    for t in terms:
        safe = t.replace('"', '""')
        if len(t) >= 4:
            parts.append(f'"{safe}"*')
        else:
            parts.append(f'"{safe}"')
    return " OR ".join(parts)


def _row_dict(row) -> dict:
    return {"id": row[0], "key": row[1], "ref": row[2], "msg_id": row[3],
            "topic": row[4], "kind": row[5], "text": row[6], "link": row[7],
            "ts": float(row[8] or 0)}


def _fts_rows(query: str, limit: int = 60) -> list[dict]:
    terms = _expand_terms(query)
    if not terms:
        return []
    expr = _fts_query(terms)
    try:
        rows = _ctx().conn.execute(
            "select c.id,c.key,c.ref,c.msg_id,c.topic,c.kind,c.text,c.link,"
            "c.ts, bm25(rag_fts,1.0,0.5,0.3) r "
            "from rag_fts join rag_chunks c on c.id=rag_fts.rowid "
            "where rag_fts match ? order by r limit ?",
            (expr, int(limit))).fetchall()
    except sqlite3.OperationalError as e:
        _ctx().log(f"rag fts: {e}")
        return []
    return [_row_dict(r) for r in rows]


def _recent_rows(limit: int = 30, days: int | None = None) -> list[dict]:
    since = time.time() - (days * 86400 if days else 400 * 86400)
    rows = _ctx().conn.execute(
        "select id,key,ref,msg_id,topic,kind,text,link,ts from rag_chunks "
        "where ts>=? and text not in ('[photo]','[video]','[sticker]','[gif]') "
        "order by ts desc limit ?", (since, int(limit))).fetchall()
    return [_row_dict(r) for r in rows]


def _dense_rows(query: str, limit: int = 60,
                allow_api: bool = True) -> list[dict]:
    vec = _query_vec(query, allow_api=allow_api)
    if not vec:
        return []
    model, dims = embed_model(), embed_dims()
    stamp = _ctx().conn.execute(
        "select count(*), coalesce(max(ts),0) from rag_vec "
        "where model=? and dim=?", (model, dims)).fetchone()
    ck = f"{model}|{dims}|{stamp[0]}|{stamp[1]}"
    cached = _VEC_CACHE.get("rows")
    if not cached or cached[0] != ck:
        rows = _ctx().conn.execute(
            "select v.key,v.vec,c.id,c.ref,c.msg_id,c.topic,c.kind,c.text,"
            "c.link,c.ts from rag_vec v join rag_chunks c on c.key=v.key "
            "where v.model=? and v.dim=?", (model, dims)).fetchall()
        parsed = []
        for key, blob, cid, ref, mid, topic, kind, text, link, ts in rows:
            try:
                parsed.append((key, _unpack_vec(blob),
                               (cid, key, ref, mid, topic, kind, text, link,
                                ts)))
            except Exception:
                continue
        cached = (ck, parsed)
        _VEC_CACHE["rows"] = cached
    scored = []
    for key, other, base in cached[1]:
        if len(other) != len(vec):
            continue
        dot = sum(map(float.__mul__, vec, other))
        scored.append((dot, base))
    scored.sort(key=lambda x: -x[0])
    out = []
    for _score, base in scored[:int(limit)]:
        d = _row_dict(base)
        if d["text"] not in _EMPTY_MARKERS:
            out.append(d)
    return out


def _query_entities(query: str) -> set[tuple[str, str]]:
    ctx = _ctx()
    low = ctx.norm(ctx.fix_typos(query))
    out: set[tuple[str, str]] = set()
    for label in ctx.course_labels(query) or []:
        out.add(("course", ctx.norm(str(label))))
    for m in _ACRONYM_RE.finditer(query or ""):
        if m.group(0) not in _ACRONYM_STOP:
            out.add(("acronym", m.group(0).lower()))
    for m in _DATE_RE.finditer(query or ""):
        out.add(("date", ctx.norm(m.group(0))))
    for m in _FILE_RE.finditer(query or ""):
        out.add(("file", ctx.norm(m.group(0)).strip(" .")))
    for tok in re.findall(r"[a-z]{4,}", low):
        if tok not in _STOP and tok not in _KIND_WORDS:
            # loosely match acronym/entity spellings, e.g. "wireless"
            out.add(("acronym", tok))
            out.add(("course", tok))
    return out


def _graph_rows(query: str, limit: int = 40) -> list[dict]:
    ents = _query_entities(query)
    if not ents:
        return []
    c = _ctx().conn
    ids = []
    for kind, name in ents:
        row = c.execute("select id, (select count(*) from rag_links where "
                        "entity_id=e.id) df from rag_entities e "
                        "where kind=? and name=?", (kind, name)).fetchone()
        if row:
            ids.append((row[0], max(1, int(row[1] or 1))))
    if not ids:
        return []
    weights: dict[int, float] = {}
    for eid, df in ids:
        for cid, in c.execute("select chunk_id from rag_links where entity_id=?",
                              (eid,)).fetchall():
            weights[cid] = weights.get(cid, 0.0) + 1.0 / math.log(2 + df)
    # one-hop neighbours through the strongest entities
    for eid, df in sorted(ids, key=lambda x: x[1])[:4]:
        for (cid,) in c.execute(
                "select distinct l2.chunk_id from rag_links l1 "
                "join rag_links l2 on l2.entity_id=l1.entity_id "
                "where l1.entity_id=? and l2.chunk_id not in "
                "(select chunk_id from rag_links where entity_id=?) limit 12",
                (eid, eid)).fetchall():
            weights[cid] = weights.get(cid, 0.0) + 0.25 / math.log(2 + df)
    top = sorted(weights.items(), key=lambda x: -x[1])[:int(limit)]
    if not top:
        return []
    marks = ",".join("?" for _ in top)
    by_id = {r[0]: r for r in c.execute(
        f"select id,key,ref,msg_id,topic,kind,text,link,ts from rag_chunks "
        f"where id in ({marks})", [cid for cid, _w in top]).fetchall()}
    out = []
    for cid, _w in top:
        row = by_id.get(cid)
        if row:
            out.append(_row_dict(row))
    return out


def _rrf(lists: list[tuple[str, list[dict]]], k: int = 50) -> dict[int, dict]:
    fused: dict[int, dict] = {}
    for name, rows in lists:
        for rank, row in enumerate(rows):
            cid = int(row["id"])
            item = fused.setdefault(cid, {**row, "rrf": 0.0, "why": []})
            item["rrf"] += 1.0 / (k + rank + 1)
            item["why"].append(name)
    return fused


def search_sync(query: str, limit: int = 8, days: int | None = None) -> list[dict]:
    """No network: FTS + graph + recency. Used inside sync context builders."""
    ensure()
    _maybe_index()
    if not _one_line(query):
        return _recent_rows(limit)
    rows = _recent_rows(60, days)
    if days:
        rows = [r for r in rows if time.time() - r["ts"] <= days * 86400]
    fused = _rrf([("fts", _fts_rows(query, 60)),
                  ("graph", _graph_rows(query, 40)),
                  ("recent", rows[:30])])
    ranked = sorted(fused.values(),
                    key=lambda x: -(x["rrf"] + _score_boost(query, x)))
    return ranked[:max(1, int(limit))]


# -------------------------------------------------------------------- rerank --

def _snippet(text: str, n: int = 220) -> str:
    body = _one_line(text)
    return body[:n]


async def _rerank(query: str, hits: list[dict], fast: bool) -> list[dict]:
    ctx = _ctx()
    if not hits or not ctx.llm_json or not ctx.llm_ready():
        return hits
    n = 10 if fast else 24
    cand = hits[:n]
    keys = [h["key"] for h in cand]
    ck = _sha(ctx.norm(query) + "|" + "|".join(keys))
    cached = _RERANK_CACHE.get(ck)
    if cached and time.time() - cached[0] < 600:
        order = cached[1]
        pos = {k: i for i, k in enumerate(order)}
        head = sorted(cand, key=lambda h: pos.get(h["key"], 99))
        return head + hits[n:]
    lines = []
    for i, h in enumerate(cand, 1):
        when = time.strftime("%d %b", time.localtime(h["ts"])) if h["ts"] else ""
        lines.append(f"{i}. [{h['kind'] or 'post'}] {when} "
                     f"{ctx.clip(h['topic'] or '', 26)} :: {_snippet(h['text'])}")
    system = _ctx().prompt("rag.rerank", _RERANK_PROMPT)
    user = "Question: " + _one_line(query)[:500] + "\n\nPosts:\n" + "\n".join(lines)
    data = await ctx.llm_json(
        system, user, {"order": []}, fast=fast, max_tokens=140,
        temperature=0, deadline=time.time() + (2.0 if fast else 6.0))
    order = data.get("order") or []
    if not isinstance(order, list):
        return hits
    picked = []
    for x in order:
        try:
            i = int(x)
        except (TypeError, ValueError):
            continue
        if 1 <= i <= len(cand) and cand[i - 1] not in picked:
            picked.append(cand[i - 1])
    if not picked:
        return hits
    if len(order) <= 12:
        _RERANK_CACHE[ck] = (time.time(), [h["key"] for h in picked])
        if len(_RERANK_CACHE) > 300:
            _RERANK_CACHE.clear()
    rest = [h for h in hits if h["key"] not in {p["key"] for p in picked}]
    return picked + rest


async def search(query: str, limit: int = 8, *, fast: bool = False,
                 rerank: bool = True, days: int | None = None) -> list[dict]:
    """Hybrid retrieval: FTS + dense + graph, fused, then LLM-reranked."""
    ensure()
    _maybe_index()
    if not _one_line(query):
        return _recent_rows(limit, days)
    recent = _recent_rows(50, days)
    lists = [("fts", _fts_rows(query, 60)),
             ("graph", _graph_rows(query, 40)),
             ("recent", recent[:25])]
    dense = _dense_rows(query, 60, allow_api=not fast)
    if dense:
        lists.insert(1, ("dense", dense))
    fused = _rrf(lists)
    ranked = sorted(fused.values(),
                    key=lambda x: -(x["rrf"] + _score_boost(query, x)))
    ranked = [r for r in ranked if (r.get("text") or "") not in _EMPTY_MARKERS]
    if rerank:
        ranked = await _rerank(query, ranked, fast)
    return ranked[:max(1, int(limit))]


# ------------------------------------------------------------------- packing --

def pack(hits: list[dict], limit: int = 7, budget: int = 5600) -> tuple[str, list[dict]]:
    """Numbered, provenance-first context. Duplicate posts are dropped."""
    ctx = _ctx()
    lines, sources, seen = [], [], set()
    used = 0
    for h in hits:
        body = _one_line(h.get("text") or "")
        if body in _EMPTY_MARKERS:
            continue
        fp = ctx.norm(body)[:180]
        if fp in seen:
            continue
        seen.add(fp)
        idx = len(sources) + 1
        when = (time.strftime("%d %b %Y", time.localtime(h["ts"]))
                if h.get("ts") else "")
        link = h.get("link") or ctx.ref_link(h.get("ref") or "",
                                             int(h.get("msg_id") or 0))
        head = f"[{idx}] {when} · {h.get('kind') or 'post'} · " \
               f"{ctx.clip(h.get('topic') or 'class', 34)}"
        block = f"{head}\n{body[:900]}"
        if link:
            block += f"\n   source: {link}"
        if used + len(block) > budget and sources:
            break
        lines.append(block)
        used += len(block)
        sources.append({"n": idx, "ref": h.get("ref") or "",
                        "msg_id": int(h.get("msg_id") or 0),
                        "topic": h.get("topic") or "", "kind": h.get("kind") or "",
                        "ts": h.get("ts") or 0, "link": link,
                        "preview": body[:160]})
        if len(sources) >= limit:
            break
    return "\n\n".join(lines), sources


def _age_label(ts: float) -> str:
    """How long ago a post was written, in plain words."""
    if not ts:
        return ""
    days = max(0.0, (time.time() - float(ts)) / 86400)
    if days < 1:
        return "today"
    if days < 2:
        return "yesterday"
    if days < 14:
        return f"{int(days)} days ago"
    if days < 25:
        return f"about {max(2, round(days / 7))} weeks ago"
    months = max(1, round(days / 30))
    return "about a month ago" if months == 1 else f"about {months} months ago"


def sources_markdown(sources: list[dict], limit: int = 6) -> list[str]:
    out, seen = [], set()
    for s in sources[:limit]:
        link = s.get("link") or ""
        key = (s.get("ref"), s.get("msg_id"))
        if key in seen:
            continue
        seen.add(key)
        when = (time.strftime("%d %b", time.localtime(s["ts"]))
                if s.get("ts") else "")
        age = _age_label(s.get("ts") or 0)
        if when and age:
            when = f"{when} · {age}"
        who = _ctx().clip(s.get("topic") or s.get("kind") or "class", 30)
        line = f"`[{s.get('n')}]` {when} · {who}"
        if link:
            line += f" · [open]({link})"
        out.append(line)
    return out


def _norm_date_token(token: str) -> set[str]:
    low = _one_line(token).lower().replace(",", "")
    out = {low}
    m = re.match(r"(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]{3})", low)
    if m:
        out.add(f"{int(m.group(1))} {m.group(2)}")
        out.add(f"{int(m.group(1))}/{m.group(2)}")
    return out


def _date_in_context(token: str, ctxn: str) -> bool:
    """Is this date/time actually present in the retrieved posts?

    The context is normalised (punctuation to spaces), so '8:00' must be
    compared as '8 00', 'Dec 9' must match 'december 9', and so on.
    """
    norm = _ctx().norm
    low = _one_line(token).lower().replace(",", "")
    flat = norm(low)
    if flat and flat in ctxn:
        return True
    m = re.match(r"(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]{3,9})", low)
    if m:
        day, mon = int(m.group(1)), m.group(2)[:3]
        return bool(re.search(rf"\b{mon}[a-z]*\s+{day}(?!\d)", ctxn))
    m = re.match(r"([a-z]{3,9})\s+(\d{1,2})(?!\d)", low)
    if m:
        mon, day = m.group(1)[:3], int(m.group(2))
        return bool(re.search(rf"\b{mon}[a-z]*\s+{day}(?!\d)", ctxn))
    m = re.match(r"(\d{1,2}):(\d{2})", low)
    if m:
        hour, minute = int(m.group(1)), int(m.group(2))
        return bool(re.search(rf"\b0?{hour}\s*{minute:02d}\b", ctxn))
    return any(v and v in ctxn for v in _norm_date_token(token))


def guard(answer: str, context: str) -> tuple[str, list[str]]:
    """Drop sentences with a date/time the retrieved posts do not contain."""
    ctxn = _ctx().norm(context)
    bad: list[str] = []
    for m in _DATE_RE.finditer(answer or ""):
        token = m.group(0)
        if not _date_in_context(token, ctxn):
            bad.append(token)
    if not bad:
        return (answer or "").strip(), []
    sents = re.split(r"(?<=[.!?])\s+", answer or "")
    kept = [s for s in sents
            if not any(b.lower() in s.lower() for b in bad)]
    return " ".join(kept).strip(), bad


# -------------------------------------------------------------------- answers --

def _now_line() -> str:
    """Current local date/time, and how to turn it into a plain answer.

    The server runs in Africa/Addis_Ababa, so this is the user's own clock.
    """
    return (f"Right now it is {time.strftime('%A %d %B %Y, %H:%M')} "
            "(Africa/Addis_Ababa). When the question asks how soon or how "
            "long ago something is, work it out from that and answer plainly "
            "with a relative phrase such as 'in 2 days' or 'about a month "
            "ago'; only name an exact date if the posts contain it.")


_ANSWER_PROMPT = (
    "You answer a university student's question about his classes using "
    "ONLY the numbered posts below. Rules: never invent a date, time, "
    "course, room or filename; if the posts do not prove it, say it is "
    "not confirmed; keep exact names and numbers; cite the post numbers "
    "you used like [2]. If two posts disagree about the same exam, class "
    "or deadline, give both versions and say which post is newer; never "
    "silently pick one. If the question asks for a summary, group the "
    "points by course and keep it short. Reply JSON only: "
    '{"answer":"plain text","cites":[numbers],"confidence":"high|medium|low"}.'
)

_DEEP_PROMPT = (
    "Summarise these university class posts for the student. Group by "
    "course, lead with what changed or is due, keep exact dates and names, "
    "and cite post numbers like [3]. If two posts disagree, show both and "
    "which is newer. Never add facts that are not in the "
    "posts. Reply JSON only: {\"answer\":\"short grouped summary\","
    "\"cites\":[numbers]}."
)

_RERANK_PROMPT = (
    "You rank university class posts by how well each one answers the "
    "student's question. Prefer posts that mention the same course, exact "
    "dates, file names, rooms or instructions. Ignore greetings, jokes and "
    "off-topic chatter. Reply JSON only: {\"order\":[post numbers, best "
    "first]}. Include only numbers that are useful, at most 12."
)


# Versioned prompts. The host may store a newer body in `prompt_versions`;
# the default below is always the safe fallback.
PROMPT_DEFAULTS = {
    "rag.answer": _ANSWER_PROMPT,
    "rag.deep": _DEEP_PROMPT,
    "rag.rerank": _RERANK_PROMPT,
}


def _answer_prompt() -> str:
    return _ctx().prompt("rag.answer", _ANSWER_PROMPT)


def _fallback_answer(sources: list[dict], bad: list[str] = ()) -> str:
    if not sources:
        return ("Nothing in the class posts proves that. I will not guess — "
                "if a teacher posts it, it will show up here.")
    head = ("I could not verify part of that from the posts I have, so here "
            "is exactly what they say:")
    if not bad:
        head = "Here is what the class posts actually say:"
    lines = [head]
    for s in sources[:4]:
        when = (time.strftime("%d %b", time.localtime(s["ts"]))
                if s.get("ts") else "")
        lines.append(f"• {when} {s.get('topic') or 'class'}: {s.get('preview')}")
    return "\n".join(lines)


async def answer(question: str, *, fast: bool = False,
                 limit: int | None = None) -> dict:
    """Cited answer over the class posts. Deterministic fallback on failure."""
    ctx = _ctx()
    broad = bool(_BROAD.search(question or ""))
    n = limit or (14 if broad else (9 if fast else 12))
    hits = await search(question, n, fast=fast, rerank=not fast)
    if not hits:
        return {"answer": _fallback_answer([]), "sources": [], "hits": [],
                "context": "", "bad": [], "broad": broad}
    context, sources = pack(hits, 9 if broad else 7,
                            budget=7000 if broad else 5200)
    if not context:
        return {"answer": _fallback_answer([]), "sources": [], "hits": hits,
                "context": "", "bad": [], "broad": broad}
    if not ctx.llm_json or not ctx.llm_ready():
        return {"answer": _fallback_answer(sources), "sources": sources,
                "hits": hits, "context": context, "bad": [], "broad": broad}
    user = (f"{_now_line()}\n\n"
            f"Posts:\n{context}\n\nQuestion: {_one_line(question)[:600]}")
    data = await ctx.llm_json(
        _answer_prompt(), user,
        {"answer": "", "cites": [], "confidence": "low"},
        fast=fast, max_tokens=520, temperature=0.1,
        deadline=time.time() + (18 if fast else 30))
    text = _one_line(str(data.get("answer") or ""))
    if not text or data.get("_failed"):
        return {"answer": _fallback_answer(sources), "sources": sources,
                "hits": hits, "context": context, "bad": [], "broad": broad}
    # citations must be real
    allowed = {s["n"] for s in sources}
    text = re.sub(r"\[(\d+)\]",
                  lambda m: m.group(0) if int(m.group(1)) in allowed else "",
                  text)
    safe, bad = guard(text, context)
    if not safe:
        return {"answer": _fallback_answer(sources, bad), "sources": sources,
                "hits": hits, "context": context, "bad": bad, "broad": broad}
    return {"answer": safe, "sources": sources, "hits": hits,
            "context": context, "bad": bad, "broad": broad}


async def context(query: str, limit: int = 6, *, fast: bool = False,
                  days: int | None = None) -> str:
    """Context block for another prompt (DM persona, general chat)."""
    try:
        hits = await search(query, limit, fast=fast, rerank=not fast, days=days)
    except Exception as e:
        _ctx().log(f"rag context: {type(e).__name__}: {e}")
        return ""
    block, _src = pack(hits, limit)
    return block


async def deep_summary(question: str, *, days: int | None = 45) -> dict:
    """Long-RAG map-reduce over course/topic groups with caching."""
    ctx = _ctx()
    hits = await search(question, 48, fast=True, rerank=False, days=days)
    if not hits:
        return await answer(question)
    groups: dict[str, list[dict]] = {}
    for h in hits:
        labels = ctx.course_labels(f"{h.get('topic') or ''} {h.get('text') or ''}")
        key = labels[0] if labels else (h.get("topic") or "class")
        groups.setdefault(key, []).append(h)
    ordered = sorted(groups.items(), key=lambda kv: -len(kv[1]))[:5]
    flat: list[dict] = []
    for _name, rows in ordered:
        for h in rows[:7]:
            if h["key"] not in {x["key"] for x in flat}:
                flat.append(h)
    context, sources = pack(flat, 22, budget=11000)
    cache_key = _sha(ctx.norm(question) + "|" + "|".join(
        h["key"] for h in flat[:30]))
    row = ctx.conn.execute("select body,sources,ts from rag_summaries "
                           "where key=?", (cache_key,)).fetchone()
    if row and time.time() - float(row[2] or 0) < 3600:
        return {"answer": row[0], "sources": json.loads(row[1] or "[]"),
                "hits": flat, "context": context, "bad": [], "broad": True,
                "cached": True}
    if not ctx.llm_json or not ctx.llm_ready():
        return {"answer": _fallback_answer(sources), "sources": sources,
                "hits": flat, "context": context, "bad": [], "broad": True}
    system = _ctx().prompt("rag.deep", _DEEP_PROMPT)
    data = await ctx.llm_json(
        system,
        f"{_now_line()}\n\nPosts:\n{context}\n\n"
        f"Question: {_one_line(question)[:400]}",
        {"answer": "", "cites": []}, fast=False, max_tokens=650,
        temperature=0.1, deadline=time.time() + 35)
    text = str(data.get("answer") or "").strip()
    if not text or data.get("_failed"):
        return {"answer": _fallback_answer(sources), "sources": sources,
                "hits": flat, "context": context, "bad": [], "broad": True}
    safe, bad = guard(text, context)
    if not safe:
        return {"answer": _fallback_answer(sources, bad), "sources": sources,
                "hits": flat, "context": context, "bad": bad, "broad": True}
    try:
        ctx.conn.execute(
            "insert or replace into rag_summaries(key,body,sources,ts) "
            "values (?,?,?,?)",
            (cache_key, safe, json.dumps(sources), time.time()))
        ctx.conn.commit()
    except Exception:
        pass
    return {"answer": safe, "sources": sources, "hits": flat,
            "context": context, "bad": bad, "broad": True}


# --------------------------------------------------------------------- status --

def stats() -> dict:
    ensure()
    c = _ctx().conn
    chunks = c.execute("select count(*) from rag_chunks").fetchone()[0] or 0
    vectors = c.execute("select count(*) from rag_vec where model=? and dim=?",
                        (embed_model(), embed_dims())).fetchone()[0] or 0
    entities = c.execute("select count(*) from rag_entities").fetchone()[0] or 0
    links = c.execute("select count(*) from rag_links").fetchone()[0] or 0
    try:
        indexed = float(_meta_get("indexed_at") or 0)
    except ValueError:
        indexed = 0.0
    return {"chunks": chunks, "vectors": vectors, "entities": entities,
            "links": links, "coverage": (vectors / chunks if chunks else 0.0),
            "model": embed_model(), "dims": embed_dims(),
            "indexed": indexed, "embed_ok": _meta_get("embed_ok") == "1"}


def health_line() -> str:
    s = stats()
    when = (time.strftime("%d %b %H:%M", time.localtime(s["indexed"]))
            if s["indexed"] else "never")
    return (f"RAG: {s['chunks']} chunks · {s['vectors']} vectors "
            f"({s['coverage']*100:.0f}%) · {s['entities']} entities · "
            f"indexed {when}")
