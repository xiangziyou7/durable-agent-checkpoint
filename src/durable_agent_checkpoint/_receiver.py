"""Independent durable receiver used by recovery simulations."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from ._core import canonical_json
from .idempotency import ToolReceipt
from .verifier import EffectAudit


class ReceiptStore:
    """A receiver-owned business table plus an append-only record of physical applications."""

    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS applications (key TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS live (key TEXT PRIMARY KEY);
            """)

    def apply(self, key: str, args: dict[str, Any]) -> object:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            cached = db.execute("SELECT value FROM receipts WHERE key=?", (key,)).fetchone()
            if cached:
                return json.loads(cached[0])
            if "output" in args:
                origin = args["output"]["receipt"]
                changed = db.execute("DELETE FROM live WHERE key=?", (origin,)).rowcount
                if changed != 1:
                    raise RuntimeError("undo target missing")
                result: object = {"released": origin}
            else:
                db.execute("INSERT INTO live VALUES (?)", (key,))
                result = {"receipt": key, "value": args["value"]}
            db.execute("INSERT INTO applications VALUES (?)", (key,))
            db.execute("INSERT INTO receipts VALUES (?,?)", (key, canonical_json(result)))
            return result

    def observe(self) -> EffectAudit:
        with closing(sqlite3.connect(self.path)) as db:
            counts = dict(db.execute("SELECT key,COUNT(*) FROM applications GROUP BY key"))
            live = tuple(r[0] for r in db.execute("SELECT key FROM live ORDER BY key"))
        return EffectAudit(applications=counts, live=live)

    def lookup(self, key: str) -> ToolReceipt | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT value FROM receipts WHERE key=?", (key,)).fetchone()
        return ToolReceipt(json.loads(row[0])) if row else None
