"""Backward and forward walks over the evidence chain (principle P4).

Every hop is an equality join on an immutable value: trace ID -> manifest
digest -> build run -> dataset@snapshot, and back.
"""

from __future__ import annotations

from typing import Any

from .ledger import EvidenceLedger
from .pipeline.table_store import SnapshotTableStore


def _completes(events: list[dict]) -> list[dict]:
    return [e for e in events if e["eventType"] == "COMPLETE"]


def backward(trace_id: str, ledger: EvidenceLedger, events: list[dict],
             store: SnapshotTableStore) -> dict[str, Any]:
    row = next((r for r in ledger.rows() if r["trace_id"] == trace_id), None)
    if row is None:
        raise KeyError(f"trace {trace_id} not in ledger")
    run = next((e for e in _completes(events)
                if e["run"]["facets"]["aiBuildManifest"]["digest"] == row["manifest_digest"]), None)
    if run is None:
        raise KeyError(f"no COMPLETE event for {row['manifest_digest']}")
    inputs = []
    for i in run["inputs"]:
        read = int(i["facets"]["version"]["datasetVersion"])
        latest = store.snapshot_at(i["name"], row["ts"])
        inputs.append({"dataset": f"{i['namespace']}/{i['name']}", "read": read, "latest_then": latest,
                       "stale_by": latest - read})
    m = run["run"]["facets"]["aiBuildManifest"]
    return {"trace_id": trace_id, "answered_at": row["ts"], "manifest": row["manifest_digest"],
            "job": f"{run['job']['namespace']}/{run['job']['name']}", "run_id": run["run"]["runId"],
            "code_ref": m["codeRef"], "chunks": row["chunk_ids"], "inputs": inputs,
            "groundedness": row["flags"].get("groundedness")}


def forward(namespace: str, name: str, version: str, ledger: EvidenceLedger,
            events: list[dict]) -> dict[str, Any]:
    digests = {e["run"]["facets"]["aiBuildManifest"]["digest"] for e in _completes(events)
               if any(i["namespace"] == namespace and i["name"] == name
                      and i["facets"]["version"]["datasetVersion"] == version for i in e["inputs"])}
    rows = [r for r in ledger.rows() if r["manifest_digest"] in digests]
    return {"dataset": f"{namespace}/{name}@{version}", "manifests": sorted(digests),
            "answers": rows, "full_traces_kept": sum(r["trace_kept"] for r in rows)}
