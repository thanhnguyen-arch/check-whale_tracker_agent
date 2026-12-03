"""Proof that concurrent workers never claim (and so never process) the same raw event.

SQLite tests always run. The PostgreSQL tests run against a real server when one is available:
  * `pip install pixeltable-pgserver` (embedded Postgres, nothing else needed), or
  * TEST_DATABASE_URL=postgresql://... pointing at a scratch database (NOT production; remote
    Supabase hosts are refused unless TEST_DATABASE_ALLOW_REMOTE=1). raw_events is emptied first.
"""
import asyncio
import json
import os
import random
import sqlite3
import sys
import tempfile
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import update
from sqlalchemy.dialects import postgresql, sqlite

from whale_tracker.db import Database, RawEvent, utcnow
from whale_tracker.tests.dbutil import make_db, q, q1

ROOT = Path(__file__).resolve().parent.parent
PG_FAKE = "postgresql://postgres:pw@db.example.com:5432/postgres"


def run(coro):
    return asyncio.run(coro)


async def seed(db: Database, n: int) -> list:
    ids = []
    for i in range(n):
        ids.append(await db.save_raw_event("ethereum", {"event": {"activity": [{"hash": f"0x{i:064x}"}]}}))
    return ids


async def drain(db: Database, worker: str, batch: int = 4, jitter: bool = True) -> list:
    """What a worker loop does: keep claiming until nothing is left; returns the ids it got."""
    mine = []
    while True:
        rows = await db.claim_pending_raw_events(limit=batch, worker_id=worker)
        if not rows:
            return mine
        mine += [r["id"] for r in rows]
        if jitter:
            await asyncio.sleep(random.random() * 0.005)  # interleave with the other workers


def assert_exactly_once(claimed: dict, all_ids: list, db: Database):
    flat = [i for ids in claimed.values() for i in ids]
    assert len(flat) == len(set(flat)), "an event was claimed twice"
    assert sorted(flat) == sorted(all_ids), "an event was never claimed"
    rows = q(db, "SELECT id, status, attempts, worker_id FROM raw_events")
    assert {r[1] for r in rows} == {"processing"} and {r[2] for r in rows} == {1}
    owner = {i: w for w, ids in claimed.items() for i in ids}
    assert all(owner[r[0]] == r[3] for r in rows), "worker_id does not match the claimant"


# ---------- SQLite: the dev/test fallback ----------

def test_three_concurrent_workers_claim_each_event_exactly_once(tmp_path):
    path = tmp_path / "q.db"
    db = make_db(path)
    ids = run(seed(db, 90))

    async def go():
        workers = {f"w{i}": Database(str(path)) for i in range(3)}  # separate engines: separate connections
        results = await asyncio.gather(*(drain(d, name) for name, d in workers.items()))
        return dict(zip(workers, results))

    claimed = run(go())
    assert_exactly_once(claimed, ids, db)
    assert sum(1 for v in claimed.values() if v) >= 2  # the work really was shared


CLAIMER = r'''
import asyncio, json, os, sys, time
sys.path.insert(0, sys.argv[4])
from whale_tracker.db import Database

async def main(path, name, go):
    db = Database(path)
    while not os.path.exists(go):      # start gate: all processes begin claiming at the same instant
        time.sleep(0.001)
    mine = []
    while True:
        rows = await db.claim_pending_raw_events(limit=5, worker_id=name)
        if not rows:
            break
        mine += [r["id"] for r in rows]
    print(json.dumps(mine))

asyncio.run(main(*sys.argv[1:4]))
'''


def test_three_separate_os_processes_claim_each_event_exactly_once(tmp_path):
    path, gate = tmp_path / "q.db", tmp_path / "go"
    db = make_db(path)
    ids = run(seed(db, 120))

    async def go():
        procs = [await asyncio.create_subprocess_exec(
            sys.executable, "-c", CLAIMER, str(path), f"proc{i}", str(gate), str(ROOT.parent),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE) for i in range(3)]
        await asyncio.sleep(2.5)  # let every interpreter finish importing
        gate.write_text("go")
        outs = await asyncio.gather(*(p.communicate() for p in procs))
        for p, (_, err) in zip(procs, outs):
            assert p.returncode == 0, err.decode()[-500:]
        return {f"proc{i}": json.loads(out.decode().strip().splitlines()[-1]) for i, (out, _) in enumerate(outs)}

    claimed = run(go())
    assert_exactly_once(claimed, ids, db)


def test_claim_returns_only_what_it_claimed_in_order_with_trace_fields(tmp_path):
    db = make_db(tmp_path / "q.db")
    ids = run(seed(db, 5))
    first = run(db.claim_pending_raw_events(limit=3, worker_id="A"))
    assert [r["id"] for r in first] == ids[:3]
    assert all(r["status"] == "processing" and r["worker_id"] == "A" and r["attempts"] == 1
               and r["claimed_at"] is not None for r in first)
    second = run(db.claim_pending_raw_events(limit=10, worker_id="B"))
    assert [r["id"] for r in second] == ids[3:]
    assert run(db.claim_pending_raw_events(limit=10, worker_id="C")) == []


def test_in_flight_events_are_not_handed_out_again(tmp_path):
    """The old query returned 'processing' rows too, so a second worker re-read a live worker's events."""
    db = make_db(tmp_path / "q.db")
    run(seed(db, 3))
    assert len(run(db.claim_pending_raw_events(limit=10, worker_id="A"))) == 3
    assert run(db.claim_pending_raw_events(limit=10, worker_id="B")) == []


def test_finished_events_are_never_claimed(tmp_path):
    db = make_db(tmp_path / "q.db")
    a, b, c = run(seed(db, 3))
    run(db.mark_raw_event(a, "done"))
    run(db.mark_raw_event(b, "error", "boom"))
    assert [r["id"] for r in run(db.claim_pending_raw_events(limit=10, worker_id="A"))] == [c]
    assert run(db.count_unfinished_raw_events()) == 1  # only c, still processing


async def _age(db, event_id, minutes, attempts=None):
    values = {"claimed_at": utcnow() - timedelta(minutes=minutes)}
    if attempts is not None:
        values["attempts"] = attempts
    async with db._sessions() as session:
        await session.execute(update(RawEvent).where(RawEvent.id == event_id).values(**values))
        await session.commit()


def test_stale_claim_from_a_dead_worker_is_recovered_but_fresh_ones_are_not(tmp_path):
    db = make_db(tmp_path / "q.db")
    dead, alive, untouched = run(seed(db, 3))
    run(db.claim_pending_raw_events(limit=3, worker_id="crashed"))
    run(_age(db, dead, minutes=10))      # claimed 10 min ago: past the 5-minute window
    run(_age(db, alive, minutes=1))      # claimed 1 min ago: still being worked on

    got = run(db.claim_pending_raw_events(limit=10, worker_id="rescuer"))
    assert [r["id"] for r in got] == [dead]
    assert got[0]["attempts"] == 2 and got[0]["worker_id"] == "rescuer"
    assert q1(db, "SELECT worker_id FROM raw_events WHERE id = :i", i=alive)[0] == "crashed"
    assert untouched not in [r["id"] for r in got]


def test_poison_events_stop_being_reclaimed_after_max_attempts(tmp_path):
    db = make_db(tmp_path / "q.db")
    (eid,) = run(seed(db, 1))
    run(db.claim_pending_raw_events(limit=1, worker_id="w"))
    run(_age(db, eid, minutes=10, attempts=5))
    assert run(db.claim_pending_raw_events(limit=1, worker_id="w2")) == []
    run(_age(db, eid, minutes=10, attempts=4))
    assert [r["id"] for r in run(db.claim_pending_raw_events(limit=1, worker_id="w2"))] == [eid]


# ---------- the claim is ONE statement in ONE transaction, with the right locking per database ----------

def _fake_session_db(url):
    db = Database(url)
    result = MagicMock()
    result.mappings.return_value.all.return_value = []
    session = AsyncMock()
    session.execute.return_value = result
    ctx = MagicMock()
    ctx.__aenter__.return_value = session
    ctx.__aexit__.return_value = False
    db._sessions = MagicMock(return_value=ctx)
    return db, session


def test_postgres_claim_uses_for_update_skip_locked_in_a_single_committed_statement():
    db, session = _fake_session_db(PG_FAKE)
    run(db.claim_pending_raw_events(limit=7, worker_id="w"))
    session.execute.assert_awaited_once()   # lock + state change are one statement...
    session.commit.assert_awaited_once()    # ...committed right away, releasing the locks
    sql = str(session.execute.await_args.args[0].compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert sql.index("FOR UPDATE SKIP LOCKED") < sql.index("UPDATE raw_events")  # lock taken in the sub-select
    assert "RETURNING" in sql and "claimed_at" in sql and "worker_id" in sql and "attempts" in sql


def test_sqlite_claim_has_no_lock_clause_but_is_still_one_statement(tmp_path):
    db, session = _fake_session_db(str(tmp_path / "q.db"))
    run(db.claim_pending_raw_events(limit=7, worker_id="w"))
    session.execute.assert_awaited_once()
    session.commit.assert_awaited_once()
    sql = str(session.execute.await_args.args[0].compile(dialect=sqlite.dialect()))
    assert "FOR UPDATE" not in sql and "RETURNING" in sql


def test_old_databases_gain_the_new_columns(tmp_path):
    path = tmp_path / "old.db"
    make_db(path)
    c = sqlite3.connect(path)
    c.executescript("ALTER TABLE raw_events DROP COLUMN claimed_at; ALTER TABLE raw_events DROP COLUMN worker_id;")
    c.close()
    db = make_db(path)
    cols = {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(raw_events)")}
    assert {"claimed_at", "worker_id"} <= cols
    run(seed(db, 1))
    assert run(db.claim_pending_raw_events(limit=1, worker_id="w"))[0]["worker_id"] == "w"


# ---------- real PostgreSQL ----------

def fresh_pg_db(url) -> Database:
    db = Database(url)
    run(db.init())
    run(db.execute("DELETE FROM raw_events"))
    return db


def test_pg_three_concurrent_workers_claim_each_event_exactly_once(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        await db.execute("DELETE FROM raw_events")
        ids = await seed(db, 150)
        workers = {f"w{i}": Database(pg_url) for i in range(3)}   # three pools = three real connections
        results = await asyncio.gather(*(drain(d, name, batch=5) for name, d in workers.items()))
        claimed = dict(zip(workers, results))
        flat = [i for v in claimed.values() for i in v]
        rows = await db.fetch_all("SELECT status, attempts, worker_id, id FROM raw_events")
        for d in [db, *workers.values()]:
            await d.dispose()
        return claimed, flat, ids, rows

    claimed, flat, ids, rows = run(go())
    assert len(flat) == len(set(flat)) and sorted(flat) == sorted(ids)
    assert {r["status"] for r in rows} == {"processing"} and {r["attempts"] for r in rows} == {1}
    owner = {i: w for w, v in claimed.items() for i in v}
    assert all(owner[r["id"]] == r["worker_id"] for r in rows)
    assert sum(1 for v in claimed.values() if v) >= 2


def test_pg_rows_locked_by_another_transaction_are_skipped_not_waited_on(pg_url):
    async def go():
        a, b = Database(pg_url), Database(pg_url)
        await a.init()
        await a.execute("DELETE FROM raw_events")
        ids = await seed(a, 10)

        async with a._sessions() as holder:                       # transaction A: holds row locks, no commit yet
            locked = (await holder.execute(RawEvent.__table__.select().with_only_columns(RawEvent.id)
                      .where(RawEvent.status == "pending").order_by(RawEvent.id).limit(4)
                      .with_for_update())).scalars().all()
            # B must neither block on A's rows nor receive them
            got = await asyncio.wait_for(b.claim_pending_raw_events(limit=10, worker_id="B"), timeout=5)
            await holder.rollback()                               # A lets go

        late = await asyncio.wait_for(b.claim_pending_raw_events(limit=10, worker_id="B"), timeout=5)
        for d in (a, b):
            await d.dispose()
        return ids, locked, [r["id"] for r in got], [r["id"] for r in late]

    ids, locked, got, late = run(go())
    assert len(locked) == 4
    assert sorted(got) == sorted(set(ids) - set(locked))   # the 6 unlocked rows, immediately
    assert sorted(late) == sorted(locked)                  # the 4 become claimable once A releases
