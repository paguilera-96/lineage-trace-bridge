"""The executable version of the design principles. Each test guards one property."""

from __future__ import annotations

import json
import sqlite3
import sys
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))

from ltb import semconv as sc
from ltb.ledger import EvidenceLedger
from ltb.manifest import BuildManifest, DatasetVersion
from ltb.openlineage_events import FileTransport
from ltb.pii import Scrubber
from ltb.pipeline.build_index import StaleInputError, build_index, open_index
from ltb.pipeline.table_store import SnapshotTableStore
from ltb.sampling import TailPolicy, TraceSummary
from ltb.serving.rag import RagService, groundedness, retrieval_attributes


def _manifest(**kw) -> BuildManifest:
    base = {"artifact": "vector://rag/product_chunks", "artifact_version": "v1", "job_namespace": "ns",
                "job_name": "job", "run_id": "run-1",
                "inputs": (DatasetVersion("iceberg://lake", "a", "1"), DatasetVersion("iceberg://lake", "b", "7")),
                "code_ref": "git:abc", "params": {"dim": 64}, "built_at": "2026-08-08T01:00:00Z"}
    base.update(kw)
    return BuildManifest(**base)


@pytest.fixture(scope="module")
def replay():
    import incident_replay
    return incident_replay.main()


# P1 -----------------------------------------------------------------------
def test_digest_ignores_run_id_timestamp_and_input_order():
    a = _manifest()
    b = _manifest(run_id="run-2", built_at="2027-01-01T00:00:00Z", inputs=tuple(reversed(a.inputs)))
    assert a.digest == b.digest


def test_digest_changes_when_any_input_version_changes():
    a = _manifest()
    b = _manifest(inputs=(DatasetVersion("iceberg://lake", "a", "2"), a.inputs[1]))
    c = _manifest(params={"dim": 128})
    assert len({a.digest, b.digest, c.digest}) == 3


# P3 -----------------------------------------------------------------------
def test_manifest_roundtrip_detects_tampering(tmp_path):
    m = _manifest()
    p = tmp_path / "m.json"
    m.write(p)
    assert BuildManifest.read(p) == m
    body = json.loads(p.read_text())
    body["code_ref"] = "git:evil"
    p.write_text(json.dumps(body))
    with pytest.raises(ValueError, match="digest mismatch"):
        BuildManifest.read(p)


# P6 -----------------------------------------------------------------------
def test_scrubs_email_iban_card_ahv():
    text = ("anna.muster@example.ch IBAN CH93 0076 2011 6238 5295 7 card 4111 1111 1111 1111 "
            "AHV 756.9217.0769.85")
    out, counts = Scrubber(key=b"k").scrub(text)
    assert counts == {"EMAIL": 1, "IBAN": 1, "AHV": 1, "CARD": 1}
    for raw in ("anna.muster", "CH93", "4111", "756.9217"):
        assert raw not in out


def test_checksums_avoid_false_positives():
    text = "order 1234 5678 9012 3456, ref CH94 0076 2011 6238 5295 7, id 756.9217.0769.84"
    out, counts = Scrubber(key=b"k").scrub(text)
    assert counts == {} and out == text


def test_pseudonyms_are_stable_and_keyed():
    s1, s2 = Scrubber(key=b"key-1"), Scrubber(key=b"key-2")
    a = s1.scrub("mail anna.muster@example.ch")[0]
    assert a == s1.scrub("mail anna.muster@example.ch")[0]          # joinable
    assert a != s2.scrub("mail anna.muster@example.ch")[0]          # unlinkable without the key
    assert Scrubber(key=b"demo-key").scrub(
        "Mail anna.muster@example.ch, IBAN CH93 0076 2011 6238 5295 7"
    ) == ("Mail <EMAIL:5bf4bd1b>, IBAN <IBAN:726fa35c>", {"EMAIL": 1, "IBAN": 1})  # article, section 10


# P5 -----------------------------------------------------------------------
def test_tail_policy_keeps_interesting_and_some_baseline():
    pol = TailPolicy(p95_s=3.0, baseline=0.02)
    tid = lambda i: f"{i:032x}"[::-1]
    assert pol.keep(TraceSummary(tid(1), error=True))
    assert pol.keep(TraceSummary(tid(2), duration_s=3.5))
    assert pol.keep(TraceSummary(tid(3), groundedness=0.3))
    assert pol.keep(TraceSummary(tid(4), lag_snapshots=1))
    assert pol.keep(TraceSummary(tid(5), flagged=True))
    healthy = [pol.keep(TraceSummary(f"{(i * 2654435761) % 2**128:032x}")) for i in range(20000)]
    assert 0.01 < sum(healthy) / len(healthy) < 0.03


def test_ledger_hash_chain_detects_edits():
    led = EvidenceLedger()
    for i in range(3):
        led.append(ts=f"t{i}", trace_id=f"{i:032x}", manifest_digest="sha256:x", chunk_ids=["c"],
                   prompt_digest="sha256:p", flags={}, trace_kept=False)
    assert led.verify() == (True, None)
    led.db.execute("UPDATE evidence SET chunk_ids='[\"forged\"]' WHERE seq=2")
    assert led.verify() == (False, 2)


# End to end -----------------------------------------------------------------
def test_end_to_end_backward_and_forward(replay, tmp_path):
    b, f = replay["backward"], replay["forward"]
    assert b["inputs"][0]["read"] == 1 and b["inputs"][0]["latest_then"] == 2
    assert b["groundedness"] == 1.0                    # faithful to stale context
    assert len(f["answers"]) == 4 and f["full_traces_kept"] == 4
    assert replay["tamper"] == (True, False, 2)
    assert replay["fixed_answer"].endswith("2.4%.") and replay["fixed_stale_by"] == 0
    # The two digests printed in the article (sections 6 and 11) reproduce bit for bit.
    assert replay["stale_digest"].startswith("sha256:b5a587baa08a239a")
    assert replay["fixed_digest"].startswith("sha256:cdb63845711e9fe4")
    # queries/forensics.sql runs on SQLite against the same evidence.
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE ol_events(event TEXT)")
    db.execute("CREATE TABLE evidence(ts TEXT, trace_id TEXT, manifest_digest TEXT, flags TEXT, trace_kept INT)")
    for e in replay["events"]:
        db.execute("INSERT INTO ol_events VALUES(?)", (json.dumps(e),))
    for r in f["answers"]:
        db.execute("INSERT INTO evidence VALUES(?,?,?,?,?)", (r["ts"], r["trace_id"], r["manifest_digest"],
                                                               json.dumps(r["flags"]), r["trace_kept"]))
    forward_sql = "--" + (ROOT / "queries/forensics.sql").read_text().split("-- name: forward")[1].split("-- name:")[0]
    rows = db.execute(forward_sql, {"dataset_name": "gold.product_rates", "bad_version": "1"}).fetchall()
    assert sum(r[1] for r in rows) == 4 and sum(r[2] for r in rows) == 4


def test_fail_fast_on_stale_input(tmp_path):
    store = SnapshotTableStore()
    row = {"product_id": 1, "product": "P", "rate_type": "fixed", "rate": 1.0, "status": "published"}
    store.commit("t", [row], "2026-01-01")
    store.commit("t", [dict(row, rate=2.0)], "2026-01-02")
    tr = FileTransport(tmp_path / "ol.jsonl")
    with pytest.raises(StaleInputError):
        build_index(store, "t", index_db=open_index(tmp_path / "i.sqlite"), out_dir=tmp_path,
                    run_id="r", code_ref="g", artifact_version="v", built_at="", transport=tr,
                    replica_lag=1, max_lag_snapshots=0)
    assert [e["eventType"] for e in tr.events()] == ["START", "FAIL"]


# Span contract --------------------------------------------------------------
def test_retrieval_span_contract(replay):
    m = _manifest(params={"source_lag_snapshots": {"a": 1}})
    attrs = retrieval_attributes(m, 3, ["c_1", "c_2", "c_3"])
    for key in (sc.GEN_AI_OPERATION_NAME, sc.GEN_AI_DATA_SOURCE_ID, sc.GEN_AI_RETRIEVAL_TOP_K,
                sc.LINEAGE_MANIFEST_DIGEST, sc.LINEAGE_RUN_ID, sc.LINEAGE_SOURCE_DATASETS,
                sc.LINEAGE_SOURCE_LAG, sc.LINEAGE_CHUNK_IDS):
        assert key in attrs
    assert attrs[sc.LINEAGE_MANIFEST_DIGEST] == m.digest and attrs[sc.LINEAGE_SOURCE_LAG] == 1
    assert set(attrs) <= sc.SAFE_KEYS


def test_collector_allow_list_covers_every_emitted_key(tmp_path):
    cfg = yaml.safe_load((ROOT / "collector/gateway.yaml").read_text())
    allowed = set(cfg["processors"]["redaction"]["allowed_keys"])
    assert allowed == set(sc.SAFE_KEYS)
    store = SnapshotTableStore()
    store.commit("t", [{"product_id": 1, "product": "P", "rate_type": "fixed", "rate": 1.0,
                        "status": "published"}], "2026-01-01")
    m = build_index(store, "t", index_db=open_index(tmp_path / "i.sqlite"), out_dir=tmp_path,
                    run_id="r", code_ref="g", artifact_version="v", built_at="",
                    transport=FileTransport(tmp_path / "ol.jsonl"))
    svc = RagService(m, open_index(tmp_path / "i.sqlite"), EvidenceLedger())
    svc.ask("rate of P?", ts="2026-01-02")
    emitted = {k for s in svc.tracer.spans for k in s.attributes}
    assert emitted <= allowed, emitted - allowed


def test_groundedness_measures_faithfulness_not_truth():
    stale_ctx = "The FlexHome Variable carries a variable rate of 1.9%."
    assert groundedness("The FlexHome Variable carries a variable rate of 1.9%.", stale_ctx) == 1.0
    assert groundedness("The FlexHome Variable carries a variable rate of 2.4%.", stale_ctx) < 1.0


def test_dual_emit():
    attrs = {sc.GEN_AI_PROVIDER_NAME: "acme", sc.GEN_AI_USAGE_INPUT_TOKENS: 10}
    assert sc.with_dual_emit(attrs, dual=False) == attrs
    out = sc.with_dual_emit(attrs, dual=True)
    assert out["gen_ai.system"] == "acme" and out["gen_ai.usage.prompt_tokens"] == 10
    assert replace(_manifest()).digest == _manifest().digest
