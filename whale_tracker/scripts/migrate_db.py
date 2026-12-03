#!/usr/bin/env python3
"""Upgrade a SQLite Whale Tracker DB to the current schema (backs it up first).

Usage: python scripts/migrate_db.py [path/to/whale_tracker.db]
The same upgrade also runs automatically whenever the app starts (Database.init()), on SQLite and Postgres.
"""
import asyncio
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from whale_tracker.db import Database  # noqa: E402


async def migrate(path: Path) -> None:
    backup = path.with_suffix(path.suffix + ".bak")
    shutil.copy2(path, backup)
    print(f"Backup: {backup}")

    db = Database(str(path))
    try:
        await db.init()
        version = (await db.fetch_all("SELECT MAX(version) AS v FROM _schema"))[0]["v"]
        counts = (await db.fetch_all("SELECT COUNT(*) AS total, COUNT(tx_hash) AS with_tx FROM raw_events"))[0]
        print(f"Schema version {version}; raw_events with tx_hash: {counts['with_tx']}/{counts['total']}")
    finally:
        await db.dispose()


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "whale_tracker.db")
    if not path.exists():
        print(f"No database at {path}; nothing to migrate (it is created on first start).")
        return 0
    asyncio.run(migrate(path))
    return 0


if __name__ == "__main__":
    sys.exit(main())
