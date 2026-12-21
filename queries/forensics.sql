-- Forensic queries over two tables:
--   ol_events(event JSON)  : raw OpenLineage events
--   evidence(...)          : the evidence ledger (see src/ltb/ledger.py)
-- Dialect: SQLite 3.38+ (JSON ->, ->>, json_each). The same queries run on
-- PostgreSQL with jsonb operators and jsonb_array_elements; on Postgres use
-- date_trunc('hour', ts::timestamptz) instead of substr(ts, 1, 13).

-- name: backward  (params: :trace_id)
SELECT ev.trace_id, ev.ts AS answered_at, ev.manifest_digest,
       e.event ->> '$.job.name'  AS job,
       e.event ->> '$.run.runId' AS run_id,
       i.value ->> '$.name'      AS input_dataset,
       i.value ->> '$.facets.version.datasetVersion' AS input_version
FROM evidence ev
JOIN ol_events e
  ON e.event ->> '$.eventType' = 'COMPLETE'
 AND e.event ->> '$.run.facets.aiBuildManifest.digest' = ev.manifest_digest
JOIN json_each(e.event -> '$.inputs') AS i
WHERE ev.trace_id = :trace_id;

-- name: forward  (params: :dataset_name, :bad_version) -- blast radius by hour
WITH bad_runs AS (
  SELECT e.event ->> '$.run.facets.aiBuildManifest.digest' AS digest
  FROM ol_events e, json_each(e.event -> '$.inputs') AS i
  WHERE e.event ->> '$.eventType' = 'COMPLETE'
    AND i.value ->> '$.name' = :dataset_name
    AND i.value ->> '$.facets.version.datasetVersion' = :bad_version
)
SELECT substr(ts, 1, 13) AS hour, count(*) AS answers, sum(trace_kept) AS full_traces
FROM evidence
WHERE manifest_digest IN (SELECT digest FROM bad_runs)
GROUP BY 1 ORDER BY 1;

-- name: drift  -- answers per build, with the lag each build recorded
SELECT ev.manifest_digest, count(*) AS answers,
       max(json_extract(ev.flags, '$.lag_snapshots')) AS lag_snapshots
FROM evidence ev GROUP BY 1 ORDER BY 2 DESC;
