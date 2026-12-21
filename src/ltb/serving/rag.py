"""RAG service: loads the manifest once, stamps lineage.* on spans, appends to the ledger.

Attributes are built by pure functions so the span contract is unit-testable
without a collector. The serving path never calls the lineage backend.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from typing import Any

from .. import semconv as sc
from ..ledger import EvidenceLedger
from ..manifest import BuildManifest
from ..pii import Scrubber
from ..pipeline.build_index import embed
from ..sampling import TailPolicy, TraceSummary
from ..tracing import RecordingTracer

PROMPT_TEMPLATE = ("Answer only from the context. If the context does not contain the answer, "
                   "say so.\nContext:\n{context}\nQuestion: {question}")
PROMPT_DIGEST = "sha256:" + hashlib.sha256(PROMPT_TEMPLATE.encode()).hexdigest()
MODEL = "acme-llm-2026-07"


def source_lag(m: BuildManifest) -> int:
    return int(max(m.params.get("source_lag_snapshots", {}).values(), default=0))


def lineage_attributes(m: BuildManifest) -> dict[str, Any]:
    return {
        sc.LINEAGE_SOURCE_LAG: source_lag(m),
        sc.LINEAGE_MANIFEST_DIGEST: m.digest,
        sc.LINEAGE_RUN_ID: m.run_id,
        sc.LINEAGE_JOB: f"{m.job_namespace}/{m.job_name}",
        sc.LINEAGE_SOURCE_DATASETS: [i.ref for i in m.inputs],
        sc.LINEAGE_INDEX_VERSION: m.artifact_version,
    }


def retrieval_attributes(m: BuildManifest, top_k: int, chunk_ids: list[str]) -> dict[str, Any]:
    return sc.with_dual_emit({
        sc.GEN_AI_OPERATION_NAME: sc.OP_RETRIEVAL,
        sc.GEN_AI_DATA_SOURCE_ID: m.artifact,
        sc.GEN_AI_RETRIEVAL_TOP_K: top_k,
        sc.LINEAGE_CHUNK_IDS: chunk_ids,
        **lineage_attributes(m),
    })


def chat_attributes(input_tokens: int, output_tokens: int, groundedness: float) -> dict[str, Any]:
    return sc.with_dual_emit({
        sc.GEN_AI_OPERATION_NAME: sc.OP_CHAT,
        sc.GEN_AI_PROVIDER_NAME: "acme",
        sc.GEN_AI_REQUEST_MODEL: MODEL,
        sc.GEN_AI_RESPONSE_MODEL: MODEL,
        sc.GEN_AI_USAGE_INPUT_TOKENS: input_tokens,
        sc.GEN_AI_USAGE_OUTPUT_TOKENS: output_tokens,
        sc.LINEAGE_PROMPT_DIGEST: PROMPT_DIGEST,
        sc.EVAL_GROUNDEDNESS: round(groundedness, 3),
    })


def _tokens(text: str) -> list[str]:
    return re.findall(r"[a-z0-9.]+", text.lower())


def groundedness(answer: str, context: str) -> float:
    """Share of answer tokens found in the retrieved context.

    It measures faithfulness to the context, not truth: a faithful answer over
    stale context scores 1.0. That is why freshness needs lineage.
    """
    ctx = set(_tokens(context))
    toks = [t.rstrip(".") for t in _tokens(answer)]
    toks = [t for t in toks if t]
    return sum(t in ctx or t + "." in ctx for t in toks) / max(1, len(toks))


class RagService:
    def __init__(self, manifest: BuildManifest, index_db: sqlite3.Connection,
                 ledger: EvidenceLedger, tracer: RecordingTracer | Any | None = None,
                 policy: TailPolicy | None = None, scrubber: Scrubber | None = None,
                 capture_content: bool = False):
        self.manifest = manifest          # loaded once; verified by BuildManifest.read()
        self.index_db = index_db
        self.ledger = ledger
        self.tracer = tracer or RecordingTracer()
        self.policy = policy or TailPolicy()
        self.scrubber = scrubber or Scrubber(key=b"demo-key")
        self.capture_content = capture_content
        self.kept: set[str] = set()

    def _search(self, question: str, top_k: int) -> list[tuple[str, str, float]]:
        q = embed(question)
        rows = self.index_db.execute("SELECT chunk_id, chunk_text, vec FROM chunks WHERE digest=?",
                                     (self.manifest.digest,)).fetchall()
        scored = [(cid, txt, sum(a * b for a, b in zip(q, json.loads(v)))) for cid, txt, v in rows]
        return sorted(scored, key=lambda x: -x[2])[:top_k]

    @staticmethod
    def _generate(question: str, hits: list[tuple[str, str, float]]) -> str:
        """Stand-in LLM: answers faithfully from the best chunk."""
        return hits[0][1] if hits else "I could not find that in the context."

    def ask(self, question: str, *, ts: str, top_k: int = 3, flagged: bool = False) -> dict[str, Any]:
        with self.tracer.start_as_current_span("POST /ask", kind="SERVER") as root:
            with self.tracer.start_as_current_span("retrieval product_chunks") as span:
                hits = self._search(question, top_k)
                chunk_ids = [h[0] for h in hits]
                span.set_attributes(retrieval_attributes(self.manifest, top_k, chunk_ids))
            context = "\n".join(h[1] for h in hits)
            with self.tracer.start_as_current_span(f"chat {MODEL}", kind="CLIENT") as span:
                answer = self._generate(question, hits)
                g = groundedness(answer, context)
                prompt = PROMPT_TEMPLATE.format(context=context, question=question)
                span.set_attributes(chat_attributes(len(prompt.split()), len(answer.split()), g))
                if self.capture_content:  # opt-in, scrubbed in process before it touches a span
                    span.set_attribute(sc.GEN_AI_INPUT_MESSAGES, self.scrubber.scrub(question)[0])
            root.set_attribute(sc.FEEDBACK_FLAGGED, flagged)
            trace_id = root.trace_id
        summary = TraceSummary(trace_id=trace_id, groundedness=g, lag_snapshots=source_lag(self.manifest),
                               flagged=flagged, manifest_digest=self.manifest.digest)
        reasons = self.policy.reasons(summary)
        if reasons:
            self.kept.add(trace_id)
        self.ledger.append(ts=ts, trace_id=trace_id, manifest_digest=self.manifest.digest,
                           chunk_ids=chunk_ids, prompt_digest=PROMPT_DIGEST,
                           flags={"groundedness": round(g, 3), "lag_snapshots": summary.lag_snapshots,
                                  "kept_by": reasons},
                           trace_kept=bool(reasons))
        return {"answer": answer, "trace_id": trace_id, "groundedness": g, "kept_by": reasons}
