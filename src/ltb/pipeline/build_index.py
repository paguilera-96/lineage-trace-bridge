"""Index build job: pin once, guard lag, chunk, embed, publish manifest, emit lineage.

Principles P1 (content identity), P2 (pinned reads) and P3 (manifest ships
with the artifact).
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from pathlib import Path

from ..manifest import BuildManifest, DatasetVersion
from ..openlineage_events import FileTransport, column_lineage, dataset, run_event
from .table_store import SnapshotTableStore

DIM = 64
ARTIFACT = "vector://rag/product_chunks"
TEMPLATE = "The {product} carries a {rate_type} rate of {rate}%."
TEMPLATE_COLUMNS = ("product", "rate_type", "rate")


class StaleInputError(RuntimeError):
    pass


def embed(text: str, dim: int = DIM) -> list[float]:
    """Deterministic hashing embedding (stand-in for a real embedding model)."""
    v = [0.0] * dim
    for tok in "".join(c.lower() if c.isalnum() else " " for c in text).split():
        h = int(hashlib.sha256(tok.encode()).hexdigest(), 16)
        v[h % dim] += 1.0 if (h >> 8) % 2 else -1.0
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / n for x in v]


def chunk_id(text: str, pk: str) -> str:
    return "c_" + hashlib.sha256(f"{pk}|{text}".encode()).hexdigest()[:16]


def open_index(path: str | Path) -> sqlite3.Connection:
    db = sqlite3.connect(str(path))
    db.execute("""CREATE TABLE IF NOT EXISTS chunks(digest TEXT, chunk_id TEXT, source_pk TEXT,
                  chunk_text TEXT, vec TEXT, PRIMARY KEY(digest, chunk_id))""")
    return db


def build_index(store: SnapshotTableStore, source_table: str, *, index_db: sqlite3.Connection,
                out_dir: str | Path, run_id: str, code_ref: str, artifact_version: str,
                built_at: str, transport: FileTransport, replica_lag: int = 0,
                max_lag_snapshots: int | None = None,
                parent: tuple[str, str, str] | None = None) -> BuildManifest:
    snap = store.current_snapshot(source_table, replica_lag=replica_lag)  # what we read
    lag = store.current_snapshot(source_table) - snap                    # vs. primary head
    source = DatasetVersion(store.namespace, source_table, str(snap))
    manifest = BuildManifest(
        artifact=ARTIFACT, artifact_version=artifact_version, job_namespace="rag-platform",
        job_name="build_product_chunks_index", run_id=run_id, inputs=(source,), code_ref=code_ref,
        params={"chunker": "row-template-v2", "embedding_model": "hash-embed-64@1", "dim": DIM,
                "source_lag_snapshots": {source_table: lag}},
        built_at=built_at)
    transport.emit(run_event("START", manifest, parent=parent))
    if max_lag_snapshots is not None and lag > max_lag_snapshots:
        transport.emit(run_event("FAIL", manifest, parent=parent))
        raise StaleInputError(f"{source_table}: read @{snap}, primary is {lag} snapshot(s) ahead")

    rows = [r for r in store.scan(source_table, snap) if r.get("status") == "published"]
    for r in rows:
        text = TEMPLATE.format(**r)
        index_db.execute("INSERT OR REPLACE INTO chunks VALUES(?,?,?,?,?)",
                         (manifest.digest, chunk_id(text, str(r["product_id"])),
                          str(r["product_id"]), text, json.dumps(embed(text))))
    index_db.commit()
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    manifest.write(out / f"{manifest.digest[7:19]}.manifest.json")

    output = dataset(DatasetVersion("vector://rag", "product_chunks", manifest.digest),
                     column_lineage(source, TEMPLATE_COLUMNS, ("status",),
                                    ("chunk_text", "source_pk")))
    transport.emit(run_event("COMPLETE", manifest, outputs=[output], parent=parent))
    return manifest
