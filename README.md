# lineage-trace-bridge

**Deterministic provenance for non-deterministic RAG answers.** A small, opinionated bridge that joins
[OpenLineage](https://openlineage.io) dataset versions with OpenTelemetry `gen_ai.*` spans through a
content-addressed build manifest, so that *“which rows produced this answer?”* becomes a join, not a war room.

Companion code for the article **“Deterministic traceability for non-deterministic pipelines”**
(Pablo Aguilera Aguilar, 2026).

> Code written in 2026; results below are compared with the figures the article reports. The [reproducibility report](#reproducibility-report) below lists what
> reproduces and what does not.

## What it does

```
table snapshot ──pin──▶ index build ──manifest digest──▶ RAG spans (lineage.*) ──▶ evidence ledger
     ▲                      │ OpenLineage START/COMPLETE            │ tail sampling + PII scrubbing
     └──────── forensic join: backward (answer → snapshot) and forward (snapshot → answers) ────────┘
```

| Layer | Module | Principle |
|---|---|---|
| Pin every data version, guard replica lag | `pipeline/table_store.py`, `pipeline/build_index.py` | P1, P2 |
| Content-addressed manifest that ships with the index | `manifest.py` | P1, P3 |
| OpenLineage events with `version`, `columnLineage`, `parent` and custom facets | `openlineage_events.py`, `schemas/` | P1 |
| `gen_ai.*` spans plus `lineage.*` bridge attributes | `serving/rag.py`, `semconv.py` | P4, P7 |
| Tail-sampling policy that knows data freshness | `sampling.py`, `collector/gateway.yaml` | P5 |
| Unsampled, content-free, hash-chained ledger | `ledger.py` | P5 |
| Regex + checksum PII scrubbing with keyed pseudonyms | `pii.py`, `collector/gateway.yaml` | P6 |
| Backward and forward forensic walks | `forensics.py`, `queries/forensics.sql` | P4 |

SQLite stands in for Iceberg, the vector store and the ledger so that the logic is visible. Each stand-in
has a marked seam for the production component (PyIceberg, pgvector or Qdrant, Marquez, an OTLP backend).

## Quickstart

```bash
pip install -e ".[dev]"
make test   # 14 passed
make demo   # incident replay: backward, forward, integrity, fix
make sim    # head vs tail sampling on 200,000 synthetic requests
make up     # optional: Marquez :3000, Jaeger :16686, collector :4317 (needs Docker)
```

Python 3.11+. Runtime dependencies: `numpy` and `pyyaml`. The serving code uses a small recording tracer with
the OpenTelemetry API's shape; pass a real tracer (`pip install -e ".[otel]"`) in production.

### Incident replay (`make demo`)

```
=== Backward: from the complained-about answer to the source snapshot ===
manifest    sha256:b5a587baa08a239a...
built by    rag-platform/build_product_chunks_index
code        git:3e1f9ab
input       iceberg://lakehouse/gold.product_rates@1
            latest then @2 -> STALE by 1 snapshot(s)
groundedness g=1.00

=== Forward: blast radius of the stale snapshot ===
manifests   1   answers reached: 4   full traces kept: 4

=== Ledger integrity ===
hash chain intact: True
after editing row 2: intact=False, first bad seq=2

=== Fix: rebuild with a pinned, fresh read; same code, new digest ===
new digest: sha256:cdb63845711e9fe4...  input iceberg://lakehouse/gold.product_rates@2
answer: The FlexHome Variable carries a variable rate of 2.4%.
latest then @2 -> FRESH
```

## Tests

| Test | Property it protects |
|---|---|
| `test_digest_ignores_run_id_timestamp_and_input_order` | P1: identity depends on content only |
| `test_digest_changes_when_any_input_version_changes` | P1: any input change is visible |
| `test_manifest_roundtrip_detects_tampering` | P3: a forged manifest fails at load |
| `test_scrubs_email_iban_card_ahv` | P6: recall on structured PII |
| `test_checksums_avoid_false_positives` | P6: Luhn, IBAN mod-97 and AHV checks keep false positives low |
| `test_pseudonyms_are_stable_and_keyed` | P6: joinable, unlinkable without the key |
| `test_tail_policy_keeps_interesting_and_some_baseline` | P5: policy semantics and baseline rate |
| `test_ledger_hash_chain_detects_edits` | Integrity of evidence |
| `test_end_to_end_backward_and_forward` | Backward and forward completeness; article digests; SQL query |
| `test_fail_fast_on_stale_input` | P2: `max_lag_snapshots=0` emits FAIL and ships nothing |
| `test_retrieval_span_contract` | Bridge attributes present and allow-listed |
| `test_collector_allow_list_covers_every_emitted_key` | P6 and P7: no silent drops by redaction |
| `test_groundedness_measures_faithfulness_not_truth` | Why freshness needs lineage |
| `test_dual_emit` | P7: safe semantic-convention migrations |

## Reproducibility report

Run on Python 3.13, NumPy 2.5, December 2026.

**Reproduces exactly**

| Article claim | Result |
|---|---|
| Stale build digest `sha256:b5a587baa08a…` (sections 6 and 11) | identical, bit for bit |
| Fixed build digest `sha256:cdb63845711e…` (section 11) | identical with `artifactVersion="2026-08-10T1700"` |
| Pseudonyms `<EMAIL:5bf4bd1b>`, `<IBAN:726fa35c>` (section 10) | identical |
| Backward walk: read @1, latest @2, STALE by 1, groundedness 1.00 | identical |
| Forward walk: 1 manifest, 4 answers, 4 full traces kept | identical |
| Ledger tamper test: first bad seq = 2 | identical |
| Fix: answer 2.4%, walk reports FRESH | identical |
| 14 tests and a lint check pass | yes |

**Reproduces within sampling noise** (`make sim`, seed 7; seeds 1 to 3 give the same picture)

| Strategy | Article: stored / bad kept / stale kept | This repo |
|---|---|---|
| Head sampling 5% | 5.0 / 5.1 / 5.1 | 5.1 / 5.0 / 5.0 |
| Head sampling 1% | 1.0 / 1.0 / 1.0 | 1.1 / 1.1 / 1.0 |
| Tail: errors + p95 latency | 5.4 / 9.2 / 5.6 | 5.4 / 9.4 / 5.3 |
| Tail: + groundedness + 2% baseline | 10.0 / 41.2 / 10.1 | 10.0 / 41.6 / 10.1 |
| Tail: + stale-input signal | 15.4 / 100 / 100 | 15.3 / 100 / 100 |

Traffic: p95 latency 2.97 s (article: about 2.97 s); bad share 9.0% (article: 9.2%); stale share 5.9%
(article: about 6%).

**Differs from the article**

- Trace IDs, run IDs and chunk IDs printed in the article are examples; they are random or derived from a
  slightly different chunk-ID formula, so yours will differ. The digests above do not depend on them.
- Size: the article says about 1,500 lines of Python; this repository has about 1,200.
- Ledger rows: the article estimates about 300 bytes per row; this implementation stores hashes and digests
  as hex text, about 460 bytes per row. Binary encoding of the hashes brings it near 300 bytes.
- The collector configurations are validated in CI with the official contrib image; they were not run
  against a live collector while writing this repository.

## License

Apache-2.0.
