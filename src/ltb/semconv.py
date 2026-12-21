"""Every telemetry attribute key used by the bridge, in one place (principle P7).

The OpenTelemetry GenAI conventions (gen_ai.*) are still at Development
stability. Keeping every key here means a rename costs one commit. When
DUAL_EMIT is on, legacy names are emitted next to the current ones.
"""

from __future__ import annotations

import os
from typing import Any

# --- OpenTelemetry GenAI (Development stability) -------------------------
GEN_AI_OPERATION_NAME = "gen_ai.operation.name"
GEN_AI_PROVIDER_NAME = "gen_ai.provider.name"
GEN_AI_REQUEST_MODEL = "gen_ai.request.model"
GEN_AI_RESPONSE_MODEL = "gen_ai.response.model"
GEN_AI_USAGE_INPUT_TOKENS = "gen_ai.usage.input_tokens"
GEN_AI_USAGE_OUTPUT_TOKENS = "gen_ai.usage.output_tokens"
GEN_AI_DATA_SOURCE_ID = "gen_ai.data_source.id"
GEN_AI_RETRIEVAL_TOP_K = "gen_ai.retrieval.top_k"
GEN_AI_INPUT_MESSAGES = "gen_ai.input.messages"
GEN_AI_SYSTEM_INSTRUCTIONS = "gen_ai.system_instructions"

OP_RETRIEVAL = "retrieval"
OP_CHAT = "chat"

# Legacy names that some backends still read.
LEGACY = {
    GEN_AI_PROVIDER_NAME: "gen_ai.system",
    GEN_AI_USAGE_INPUT_TOKENS: "gen_ai.usage.prompt_tokens",
    GEN_AI_USAGE_OUTPUT_TOKENS: "gen_ai.usage.completion_tokens",
}

# --- Bridge namespace (this design, not an OpenTelemetry standard) -------
LINEAGE_MANIFEST_DIGEST = "lineage.manifest.digest"
LINEAGE_RUN_ID = "lineage.openlineage.run_id"
LINEAGE_JOB = "lineage.openlineage.job"
LINEAGE_SOURCE_DATASETS = "lineage.source.datasets"
LINEAGE_SOURCE_LAG = "lineage.source.lag_snapshots"
LINEAGE_INDEX_VERSION = "lineage.index.version"
LINEAGE_CHUNK_IDS = "lineage.retrieval.chunk_ids"
LINEAGE_PROMPT_DIGEST = "lineage.prompt.digest"

EVAL_GROUNDEDNESS = "eval.groundedness"
FEEDBACK_FLAGGED = "feedback.flagged"
POLICY_HIT = "policy.hit"

# Keys the collector's redaction processor keeps. A unit test checks that
# collector/gateway.yaml allows exactly these keys, so nothing is dropped silently.
SAFE_KEYS = frozenset({
    GEN_AI_OPERATION_NAME, GEN_AI_PROVIDER_NAME, GEN_AI_REQUEST_MODEL,
    GEN_AI_RESPONSE_MODEL, GEN_AI_USAGE_INPUT_TOKENS, GEN_AI_USAGE_OUTPUT_TOKENS,
    GEN_AI_DATA_SOURCE_ID, GEN_AI_RETRIEVAL_TOP_K,
    LINEAGE_MANIFEST_DIGEST, LINEAGE_RUN_ID, LINEAGE_JOB, LINEAGE_SOURCE_DATASETS,
    LINEAGE_SOURCE_LAG, LINEAGE_INDEX_VERSION, LINEAGE_CHUNK_IDS, LINEAGE_PROMPT_DIGEST,
    EVAL_GROUNDEDNESS, FEEDBACK_FLAGGED, POLICY_HIT,
    *LEGACY.values(),
})

DUAL_EMIT = os.environ.get("LTB_DUAL_EMIT", "0") == "1"


def with_dual_emit(attrs: dict[str, Any], dual: bool | None = None) -> dict[str, Any]:
    """Return attrs, plus legacy copies of renamed keys when dual emission is on."""
    if not (DUAL_EMIT if dual is None else dual):
        return dict(attrs)
    out = dict(attrs)
    for key, legacy in LEGACY.items():
        if key in attrs:
            out[legacy] = attrs[key]
    return out
