#!/usr/bin/env python3
"""tasks.py — a small durable bus between the app's capabilities.

One process (or several, later) can enqueue work, claim it, and read the
result. It is deliberately independent of `assistant.py`: a future mirror or
feed worker can import this module without dragging the whole monolith in.

    tasks.set_db(path)                 # tests / alternate deployments
    tasks.register("feed.digest", fn)  # a capability handler
    tid = tasks.enqueue("feed.digest", {"offset": 0}, idem="today")
    await tasks.run_until([tid])       # run it here, now
    tasks.get(tid)["result"]           # JSON string

Statuses: queued -> running -> done | failed (or back to queued on retry).
Every transition is a single SQLite statement, so a second worker cannot
claim the same row. `requeue_stale()` recovers work after a crash.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB_FILE = HERE / "assistant.db"

HANDLERS: dict[str, object] = {}
_conn: sqlite3.Connection | None = None


def set_db(path) -> None:
    """Point the bus at another database (the offline test copy)."""
    global DB_FILE, _conn
    if _conn is not None:
        try:
            _conn.close()
        except Exception:
            pass
    DB_FILE = Path(path)
    _conn = None


def close() -> None:
    global _conn
    if _conn is not None:
        try:
            _conn.close()
        except Exception:
            pass
        _conn = None


def conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(str(DB_FILE), check_same_thread=False,
                                isolation_level=None)
        _conn.row_factory = sqlite3.Row
        _conn.execute("pragma journal_mode=wal")
        _conn.execute("pragma busy_timeout=8000")
        _conn.execute("pragma synchronous=normal")
        _conn.executescript("""
        create table if not exists tasks(
            id text primary key,
            kind text not null,
            payload text,
            status text not null default 'queued',
            priority integer not null default 5,
            owner text,
            parent_id text,
            idem text,
            attempts integer not null default 0,
            max_attempts integer not null default 1,
            created real, started real, finished real,
            result text, error text);
        create unique index if not exists tasks_idem
            on tasks(idem) where idem is not null;
        create index if not exists tasks_queue
            on tasks(status, priority, created);
        """)
    return _conn


@contextmanager
def _tx():
    c = conn()
    c.execute("begin immediate")
    try:
        yield c
        c.execute("commit")
    except Exception:
        c.execute("rollback")
        raise


def register(kind: str, handler) -> None:
    """Bind a task kind to a sync or async handler."""
    HANDLERS[str(kind)] = handler


def enqueue(kind: str, payload: dict | None = None, *,
            priority: int = 5, owner: str | None = None,
            parent_id: str | None = None, idem: str | None = None,
            max_attempts: int = 1) -> str:
    """Add one task and return its id. `idem` makes it a no-op if seen."""
    c = conn()
    if idem:
        row = c.execute("select id from tasks where idem=?", (idem,)).fetchone()
        if row:
            return row[0]
    tid = uuid.uuid4().hex
    try:
        c.execute(
            "insert into tasks(id,kind,payload,status,priority,owner,parent_id,"
            "idem,attempts,max_attempts,created) "
            "values (?,?,?,?,?,?,?,?,0,?,?)",
            (tid, str(kind), json.dumps(payload or {}), "queued", int(priority),
             owner, parent_id, idem, max(1, int(max_attempts)), time.time()))
    except sqlite3.IntegrityError:
        row = c.execute("select id from tasks where idem=?", (idem,)).fetchone()
        if row:
            return row[0]
        raise
    return tid


def _row(r) -> dict | None:
    return dict(r) if r is not None else None


def get(tid: str) -> dict | None:
    return _row(conn().execute("select * from tasks where id=?", (tid,)).fetchone())


def list_tasks(limit: int = 20, status: str | None = None,
               owner: str | None = None) -> list[dict]:
    sql = "select * from tasks"
    where, args = [], []
    if status:
        where.append("status=?")
        args.append(status)
    if owner:
        where.append("owner=?")
        args.append(owner)
    if where:
        sql += " where " + " and ".join(where)
    sql += " order by created desc limit ?"
    args.append(int(limit))
    return [dict(r) for r in conn().execute(sql, args)]


def stats() -> dict:
    out = {}
    for row in conn().execute(
            "select status, count(*) from tasks group by status"):
        out[row[0]] = row[1]
    return out


def claim(kinds: list[str] | None = None) -> dict | None:
    """Atomically move the oldest queued task to running."""
    with _tx() as c:
        sql = "select * from tasks where status='queued'"
        args: list = []
        if kinds:
            sql += " and kind in (" + ",".join("?" * len(kinds)) + ")"
            args.extend(kinds)
        sql += " order by priority asc, created asc limit 1"
        row = c.execute(sql, args).fetchone()
        if row is None:
            return None
        cur = c.execute(
            "update tasks set status='running', started=?, "
            "attempts=attempts+1 where id=? and status='queued'",
            (time.time(), row["id"]))
        if cur.rowcount != 1:
            return None
        return dict(row) | {"status": "running",
                            "attempts": int(row["attempts"]) + 1}


def claim_id(tid: str) -> dict | None:
    """Claim one specific task (used by the inline orchestrator)."""
    with _tx() as c:
        cur = c.execute(
            "update tasks set status='running', started=?, "
            "attempts=attempts+1 where id=? and status='queued'",
            (time.time(), tid))
        if cur.rowcount != 1:
            return None
        return dict(c.execute("select * from tasks where id=?", (tid,)).fetchone())


def complete(tid: str, result=None) -> None:
    conn().execute(
        "update tasks set status='done', finished=?, result=?, error=null "
        "where id=?", (time.time(), json.dumps(result or {}), tid))


def fail(tid: str, error: str, *, retry: bool = True) -> None:
    row = get(tid)
    if row is None:
        return
    attempts = int(row.get("attempts") or 0)
    can_retry = retry and attempts < int(row.get("max_attempts") or 1)
    if can_retry:
        conn().execute(
            "update tasks set status='queued', started=null, error=? "
            "where id=?", (str(error)[:2000], tid))
    else:
        conn().execute(
            "update tasks set status='failed', finished=?, error=? where id=?",
            (time.time(), str(error)[:2000], tid))


def cancel(tid: str) -> None:
    conn().execute(
        "update tasks set status='cancelled', finished=? "
        "where id=? and status in ('queued','running')", (time.time(), tid))


def requeue_stale(max_age: float = 900) -> int:
    """Return tasks abandoned by a crashed worker to the queue."""
    cur = conn().execute(
        "update tasks set status='queued', started=null "
        "where status='running' and started < ?", (time.time() - max_age,))
    return cur.rowcount or 0


async def run_one(task: dict) -> None:
    handler = HANDLERS.get(task.get("kind") or "")
    if handler is None:
        fail(task["id"], f"no handler for {task.get('kind')}", retry=False)
        return
    try:
        payload = json.loads(task.get("payload") or "{}")
        out = handler(payload)
        if inspect.isawaitable(out):
            out = await out
        complete(task["id"], out)
    except Exception as e:
        fail(task["id"], f"{type(e).__name__}: {e}",
             retry=int(task.get("attempts") or 0)
             < int(task.get("max_attempts") or 1))


async def run_ids(ids: list[str], concurrency: int = 4) -> int:
    """Claim and run the given ids that are still queued."""
    todo = []
    for tid in ids:
        row = claim_id(tid)
        if row is not None:
            todo.append(row)
    if not todo:
        return 0
    sem = asyncio.Semaphore(max(1, concurrency))

    async def one(t):
        async with sem:
            await run_one(t)

    await asyncio.gather(*(one(t) for t in todo))
    return len(todo)


async def run_until(ids: list[str], timeout: float = 60,
                    concurrency: int = 4) -> None:
    """Run queued ids inline and wait for all of them to settle."""
    end = time.time() + max(1, timeout)
    while time.time() < end:
        rows = [get(tid) for tid in ids]
        live = [r for r in rows if r and r["status"] in ("queued", "running")]
        if not live:
            return
        await run_ids([r["id"] for r in live if r["status"] == "queued"],
                      concurrency)
        rows = [get(tid) for tid in ids]
        if all(r and r["status"] not in ("queued", "running") for r in rows):
            return
        await asyncio.sleep(0.2)


async def worker_loop(poll: float = 0.5, concurrency: int = 2,
                      kinds: list[str] | None = None, stop=None) -> None:
    """A persistent worker for a future separate process."""
    sem = asyncio.Semaphore(max(1, concurrency))

    async def one(t):
        async with sem:
            await run_one(t)

    running: set[asyncio.Task] = set()
    while not (stop and stop()):
        task = claim(kinds)
        if task is None:
            await asyncio.sleep(poll)
            continue
        job = asyncio.create_task(one(task))
        running.add(job)
        job.add_done_callback(running.discard)
    if running:
        await asyncio.gather(*running, return_exceptions=True)
