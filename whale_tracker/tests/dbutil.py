"""Sync helpers for tests: build a real (aiosqlite) Database and run raw queries on it."""
import asyncio
from typing import List, Optional, Tuple

from whale_tracker.db import Database


def make_db(path) -> Database:
    db = Database(str(path))
    asyncio.run(db.init())
    return db


def q(db: Database, sql: str, **params) -> List[Tuple]:
    """Rows as tuples. Named parameters: q(db, "SELECT ... WHERE x = :x", x=1)."""
    return [tuple(r.values()) for r in asyncio.run(db.fetch_all(sql, params))]


def q1(db: Database, sql: str, **params) -> Optional[Tuple]:
    rows = q(db, sql, **params)
    return rows[0] if rows else None


def x(db: Database, sql: str, **params) -> int:
    return asyncio.run(db.execute(sql, params))


def project_py(root):
    """The project's own .py files: never anything inside a virtualenv (venv/, dashboard/.venv/, ...)."""
    return [p for p in root.rglob("*.py") if not any(part in ("venv", ".venv") or part.endswith("site-packages") for part in p.parts)]
