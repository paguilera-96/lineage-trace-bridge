"""Snapshot-versioned table store: a SQLite stand-in for Apache Iceberg.

Seam for production: replace current_snapshot() and scan() with PyIceberg
(`table.current_snapshot().snapshot_id`, `table.scan(snapshot_id=...)`).
Every commit creates an immutable snapshot with an increasing ID. A replica
can be told to lag behind the primary by N snapshots.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any


class SnapshotTableStore:
    def __init__(self, path: str = ":memory:", namespace: str = "iceberg://lakehouse"):
        self.namespace = namespace
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS snapshots(tbl TEXT, snapshot_id INTEGER, committed_at TEXT,
                PRIMARY KEY(tbl, snapshot_id));
            CREATE TABLE IF NOT EXISTS rows(tbl TEXT, snapshot_id INTEGER, pk TEXT, data TEXT);""")

    def commit(self, table: str, rows: list[dict[str, Any]], committed_at: str,
               pk: str = "product_id") -> int:
        """Write a full new version of the table; returns its snapshot ID."""
        snap = (self.db.execute("SELECT MAX(snapshot_id) FROM snapshots WHERE tbl=?",
                                (table,)).fetchone()[0] or 0) + 1
        self.db.execute("INSERT INTO snapshots VALUES(?,?,?)", (table, snap, committed_at))
        self.db.executemany("INSERT INTO rows VALUES(?,?,?,?)",
                            [(table, snap, str(r[pk]), json.dumps(r, sort_keys=True)) for r in rows])
        self.db.commit()
        return snap

    def current_snapshot(self, table: str, replica_lag: int = 0) -> int:
        """Head snapshot on the primary, or on a replica that lags by `replica_lag`."""
        head = self.db.execute("SELECT MAX(snapshot_id) FROM snapshots WHERE tbl=?",
                               (table,)).fetchone()[0]
        if head is None:
            raise KeyError(table)
        return max(1, head - replica_lag)

    def snapshot_at(self, table: str, ts: str) -> int:
        """Newest snapshot committed at or before `ts` (ISO-8601, UTC)."""
        r = self.db.execute("SELECT MAX(snapshot_id) FROM snapshots WHERE tbl=? AND committed_at<=?",
                            (table, ts)).fetchone()[0]
        if r is None:
            raise KeyError(f"{table} has no snapshot before {ts}")
        return int(r)

    def scan(self, table: str, snapshot_id: int) -> list[dict[str, Any]]:
        cur = self.db.execute("SELECT data FROM rows WHERE tbl=? AND snapshot_id=? ORDER BY pk",
                              (table, snapshot_id))
        return [json.loads(d) for (d,) in cur]
