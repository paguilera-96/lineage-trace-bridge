"""Airflow 3 sketch: pin once, pass the OpenLineage parent run to the build task.

Not executed in CI (Airflow is not a dependency). It shows the wiring only.
"""

from __future__ import annotations

try:
    from airflow.providers.openlineage.plugins.macros import lineage_job_name, lineage_job_namespace, lineage_run_id
    from airflow.sdk import dag, task
except ImportError:  # pragma: no cover - documentation sketch
    dag = task = None

if dag is not None:  # pragma: no cover

    @dag(schedule="0 3 * * *", catchup=False, tags=["rag"])
    def rag_nightly():
        @task
        def build(**ctx):
            import uuid

            from ltb.openlineage_events import FileTransport
            from ltb.pipeline.build_index import build_index, open_index
            from ltb.pipeline.table_store import SnapshotTableStore  # swap for PyIceberg

            ti = ctx["ti"]
            parent = (lineage_job_namespace(), lineage_job_name(ti), lineage_run_id(ti))
            build_index(SnapshotTableStore("/data/lakehouse.sqlite"), "gold.product_rates",
                        index_db=open_index("/data/index.sqlite"), out_dir="/data/manifests",
                        run_id=str(uuid.uuid4()), code_ref="git:${GIT_SHA}",
                        artifact_version=ctx["ds_nodash"], built_at=ctx["ts"],
                        transport=FileTransport("/data/openlineage.jsonl"),
                        max_lag_snapshots=0, parent=parent)

        build()

    rag_nightly()
