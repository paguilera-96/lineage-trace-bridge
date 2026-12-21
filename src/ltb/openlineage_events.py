"""OpenLineage RunEvents for embedding and index builds.

Standard facets: version (inputs and outputs), columnLineage, parent.
Custom run facets: aiBuildManifest and traceContext (schemas/ folder).
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .manifest import BuildManifest, DatasetVersion

PRODUCER = "https://github.com/paguilera-96/lineage-trace-bridge"
SPEC = "https://openlineage.io/spec"
RUN_EVENT_SCHEMA = f"{SPEC}/2-0-2/OpenLineage.json#/$defs/RunEvent"
VERSION_FACET_SCHEMA = f"{SPEC}/facets/1-0-1/DatasetVersionDatasetFacet.json"
COLUMN_LINEAGE_SCHEMA = f"{SPEC}/facets/1-2-0/ColumnLineageDatasetFacet.json"
PARENT_FACET_SCHEMA = f"{SPEC}/facets/1-1-0/ParentRunFacet.json"
MANIFEST_FACET_SCHEMA = f"{PRODUCER}/blob/main/schemas/AiBuildManifestRunFacet.json"
TRACE_FACET_SCHEMA = f"{PRODUCER}/blob/main/schemas/TraceContextRunFacet.json"


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _facet(schema: str, **fields: Any) -> dict[str, Any]:
    return {"_producer": PRODUCER, "_schemaURL": schema, **fields}


def dataset(d: DatasetVersion, column_lineage: dict | None = None) -> dict[str, Any]:
    facets: dict[str, Any] = {"version": _facet(VERSION_FACET_SCHEMA, datasetVersion=d.version)}
    if column_lineage:
        facets["columnLineage"] = _facet(COLUMN_LINEAGE_SCHEMA, fields=column_lineage)
    return {"namespace": d.namespace, "name": d.name, "facets": facets}


def column_lineage(source: DatasetVersion, direct: Iterable[str], indirect: Iterable[str],
                   outputs: Iterable[str]) -> dict[str, Any]:
    """Map each output column to its DIRECT and INDIRECT source columns."""
    fields = {}
    for out in outputs:
        refs = [{"namespace": source.namespace, "name": source.name, "field": c,
                 "transformations": [{"type": "DIRECT", "subtype": "TRANSFORMATION"}]}
                for c in direct]
        refs += [{"namespace": source.namespace, "name": source.name, "field": c,
                  "transformations": [{"type": "INDIRECT", "subtype": "FILTER"}]}
                 for c in indirect]
        fields[out] = {"inputFields": refs}
    return fields


def run_event(event_type: str, manifest: BuildManifest, *, outputs: Iterable[dict] = (),
              parent: tuple[str, str, str] | None = None, trace_id: str | None = None) -> dict:
    run_facets: dict[str, Any] = {"aiBuildManifest": _facet(
        MANIFEST_FACET_SCHEMA, digest=manifest.digest, artifact=manifest.artifact,
        artifactVersion=manifest.artifact_version, codeRef=manifest.code_ref,
        params=manifest.params)}
    if parent:
        ns, name, rid = parent
        run_facets["parent"] = _facet(PARENT_FACET_SCHEMA, job={"namespace": ns, "name": name},
                                      run={"runId": rid})
    if trace_id:
        run_facets["traceContext"] = _facet(TRACE_FACET_SCHEMA, traceId=trace_id)
    return {"eventType": event_type, "eventTime": _now(), "producer": PRODUCER,
            "schemaURL": RUN_EVENT_SCHEMA,
            "run": {"runId": manifest.run_id, "facets": run_facets},
            "job": {"namespace": manifest.job_namespace, "name": manifest.job_name},
            "inputs": [dataset(i) for i in manifest.inputs],
            "outputs": list(outputs)}


class FileTransport:
    """Append events as JSON lines. Swap for HTTP to Marquez in production."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def emit(self, event: dict) -> None:
        with self.path.open("a") as f:
            f.write(json.dumps(event, sort_keys=True) + "\n")

    def events(self) -> list[dict]:
        if not self.path.exists():
            return []
        return [json.loads(line) for line in self.path.read_text().splitlines() if line]
