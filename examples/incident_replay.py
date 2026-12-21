"""Replay the Monday incident end to end, with no external services.

Friday: the mortgage rate changes from 1.9% to 2.4% (snapshot 2).
Saturday: the index is rebuilt from a replica that lags one snapshot.
Monday: four answers are served from that build; one becomes a complaint.
"""

from __future__ import annotations

import tempfile
import uuid
from pathlib import Path

from ltb.forensics import backward, forward
from ltb.ledger import EvidenceLedger
from ltb.manifest import BuildManifest
from ltb.openlineage_events import FileTransport
from ltb.pipeline.build_index import build_index, open_index
from ltb.pipeline.table_store import SnapshotTableStore
from ltb.serving.rag import RagService

TABLE = "gold.product_rates"
PARENT = ("airflow", "rag_nightly", "a1b2c3d4-0000-4000-8000-000000000001")
ROWS_V1 = [
    {"product_id": 1, "product": "FlexHome Variable", "rate_type": "variable", "rate": 1.9, "status": "published"},
    {"product_id": 2, "product": "FixedPlus 10Y", "rate_type": "fixed", "rate": 2.1, "status": "published"},
    {"product_id": 3, "product": "GreenRenovate", "rate_type": "variable", "rate": 1.6, "status": "published"},
    {"product_id": 4, "product": "StarterHome Draft", "rate_type": "fixed", "rate": 0.9, "status": "draft"},
]
ROWS_V2 = [dict(r, rate=2.4) if r["product_id"] == 1 else r for r in ROWS_V1]
QUESTIONS = [
    ("2026-08-10T06:40:00+00:00", "What rate does the FlexHome Variable carry?"),
    ("2026-08-10T07:05:00+00:00", "Is the FlexHome Variable rate fixed or variable, and how much?"),
    ("2026-08-10T07:30:00+00:00", "What rate does GreenRenovate carry?"),
    ("2026-08-10T07:55:00+00:00", "FlexHome Variable rate today?"),
]


def show(b: dict) -> None:
    print(f"trace       {b['trace_id']}")
    print(f"answered_at {b['answered_at']}")
    print(f"manifest    {b['manifest'][:23]}...")
    print(f"built by    {b['job']} run={b['run_id']}")
    print(f"code        {b['code_ref']}")
    print(f"chunks      {', '.join(b['chunks'])}")
    for i in b["inputs"]:
        verdict = f"STALE by {i['stale_by']} snapshot(s)" if i["stale_by"] else "FRESH"
        print(f"input       {i['dataset']}@{i['read']}")
        print(f"            latest then @{i['latest_then']} -> {verdict}")
    print(f"groundedness g={b['groundedness']:.2f}")


def main() -> dict:
    work = Path(tempfile.mkdtemp(prefix="ltb-"))
    store = SnapshotTableStore()
    store.commit(TABLE, ROWS_V1, "2026-08-01T09:00:00+00:00")
    store.commit(TABLE, ROWS_V2, "2026-08-07T16:02:00+00:00")  # Friday 18:02 CEST
    transport = FileTransport(work / "openlineage.jsonl")
    index = open_index(work / "index.sqlite")
    ledger = EvidenceLedger()

    stale = build_index(store, TABLE, index_db=index, out_dir=work, run_id=str(uuid.uuid4()),
                        code_ref="git:3e1f9ab", artifact_version="2026-08-08T0300",
                        built_at="2026-08-08T01:00:00+00:00", transport=transport,
                        replica_lag=1, parent=PARENT)
    manifest = BuildManifest.read(work / f"{stale.digest[7:19]}.manifest.json")  # verified load
    svc = RagService(manifest, index, ledger)
    results = [svc.ask(q, ts=ts) for ts, q in QUESTIONS]
    print("=== Monday answers (served from the Saturday build) ===")
    for (ts, q), r in zip(QUESTIONS, results):
        print(f"{ts[11:16]}  g={r['groundedness']:.2f}  {r['answer']}")

    print("\n=== Backward: from the complained-about answer to the source snapshot ===")
    b = backward(results[0]["trace_id"], ledger, transport.events(), store)
    show(b)

    print("\n=== Forward: blast radius of the stale snapshot ===")
    f = forward(store.namespace, TABLE, "1", ledger, transport.events())
    print(f"dataset     {f['dataset']}")
    print(f"manifests   {len(f['manifests'])}   answers reached: {len(f['answers'])}"
          f"   full traces kept: {f['full_traces_kept']}")

    print("\n=== Ledger integrity ===")
    ok, _ = ledger.verify()
    print(f"hash chain intact: {ok}")
    ledger.db.execute("UPDATE evidence SET flags='{\"groundedness\": 0.2}' WHERE seq=2")
    ok2, bad = ledger.verify()
    print(f"after editing row 2: intact={ok2}, first bad seq={bad}")

    print("\n=== Fix: rebuild with a pinned, fresh read; same code, new digest ===")
    fixed = build_index(store, TABLE, index_db=index, out_dir=work, run_id=str(uuid.uuid4()),
                        code_ref="git:3e1f9ab", artifact_version="2026-08-10T1700",
                        built_at="2026-08-10T15:00:00+00:00", transport=transport,
                        max_lag_snapshots=0, parent=PARENT)
    ledger2 = EvidenceLedger()
    r = RagService(fixed, index, ledger2).ask(QUESTIONS[0][1], ts="2026-08-10T15:05:00+00:00")
    print(f"new digest: {fixed.digest[:23]}...  input {fixed.inputs[0].ref}")
    print(f"answer: {r['answer']}")
    b2 = backward(r["trace_id"], ledger2, transport.events(), store)
    i = b2["inputs"][0]
    print(f"latest then @{i['latest_then']} -> {'FRESH' if not i['stale_by'] else 'STALE'}")
    return {"backward": b, "forward": f, "tamper": (ok, ok2, bad), "fixed_answer": r["answer"],
            "fixed_stale_by": i["stale_by"], "stale_digest": stale.digest, "fixed_digest": fixed.digest,
            "events": transport.events()}


if __name__ == "__main__":
    main()
