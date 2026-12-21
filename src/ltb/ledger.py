"""Unsampled, content-free, hash-chained evidence ledger (principle P5).

One row per request: trace ID, manifest digest, chunk IDs and outcome flags.
No prompt or answer text. Each row commits to the previous row's hash.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any

GENESIS = "0" * 64


class EvidenceLedger:
    def __init__(self, path: str = ":memory:"):
        self.db = sqlite3.connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS evidence(
            seq INTEGER PRIMARY KEY, ts TEXT, trace_id TEXT, manifest_digest TEXT,
            chunk_ids TEXT, prompt_digest TEXT, flags TEXT, trace_kept INTEGER,
            prev_hash TEXT, row_hash TEXT)""")

    @staticmethod
    def _hash(prev: str, row: dict[str, Any]) -> str:
        body = json.dumps(row, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256((prev + body).encode()).hexdigest()

    def _last_hash(self) -> str:
        r = self.db.execute("SELECT row_hash FROM evidence ORDER BY seq DESC LIMIT 1").fetchone()
        return r[0] if r else GENESIS

    def append(self, *, ts: str, trace_id: str, manifest_digest: str, chunk_ids: list[str],
               prompt_digest: str, flags: dict[str, Any], trace_kept: bool) -> int:
        row = {"ts": ts, "trace_id": trace_id, "manifest_digest": manifest_digest,
               "chunk_ids": chunk_ids, "prompt_digest": prompt_digest, "flags": flags,
               "trace_kept": int(trace_kept)}
        prev = self._last_hash()
        h = self._hash(prev, row)
        cur = self.db.execute(
            "INSERT INTO evidence(ts,trace_id,manifest_digest,chunk_ids,prompt_digest,flags,"
            "trace_kept,prev_hash,row_hash) VALUES(?,?,?,?,?,?,?,?,?)",
            (ts, trace_id, manifest_digest, json.dumps(chunk_ids), prompt_digest,
             json.dumps(flags, sort_keys=True), int(trace_kept), prev, h))
        self.db.commit()
        return int(cur.lastrowid)

    def rows(self) -> list[dict[str, Any]]:
        cur = self.db.execute("SELECT seq,ts,trace_id,manifest_digest,chunk_ids,prompt_digest,"
                              "flags,trace_kept,prev_hash,row_hash FROM evidence ORDER BY seq")
        out = []
        for seq, ts, tid, dig, ch, pd, fl, kept, prev, h in cur:
            out.append({"seq": seq, "ts": ts, "trace_id": tid, "manifest_digest": dig,
                        "chunk_ids": json.loads(ch), "prompt_digest": pd,
                        "flags": json.loads(fl), "trace_kept": kept,
                        "prev_hash": prev, "row_hash": h})
        return out

    def verify(self) -> tuple[bool, int | None]:
        """Recompute the chain. Returns (intact, first bad seq)."""
        prev = GENESIS
        for r in self.rows():
            body = {k: r[k] for k in ("ts", "trace_id", "manifest_digest", "chunk_ids",
                                      "prompt_digest", "flags", "trace_kept")}
            if r["prev_hash"] != prev or self._hash(prev, body) != r["row_hash"]:
                return False, r["seq"]
            prev = r["row_hash"]
        return True, None
