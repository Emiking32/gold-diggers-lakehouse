"""Run the course sample and compare CRM joins in an isolated lakehouse."""

import argparse
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import median
from urllib.request import urlopen

from pyspark.sql import functions as F

from dq.run_gate import run as gate
from spark_jobs.bronze import (
    ingest_clients,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver import (
    transform_clients,
    transform_crm_events,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_projects,
    transform_surveys,
)


def load_day(spark, root, day):
    ingest_clients.ingest_clients(spark, day, lakehouse_root=root)
    for job in (ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys):
        job.run(spark, day, lakehouse_root=root)
    gate(spark, root, day, "bronze", "sample")
    transform_clients.transform_clients(spark, day, root, "sample")
    transform_projects.run(spark, day, root)
    for job in (
        transform_fx_rates,
        transform_invoices_expenses,
        transform_crm_events,
        transform_surveys,
    ):
        job.run(spark, day, root, "sample")
    gate(spark, root, day, "silver", "sample")
    print(f"Finished {day}", flush=True)


def snapshot(spark, root, zones=("bronze", "silver", "silver_quarantine", "dq")):
    rows = {}
    volatile = {
        "_ingested_at",
        "_silver_updated_at",
        "_quarantined_at",
        "checked_at",
        "run_id",
    }
    for zone in zones:
        for path in sorted((root / zone).iterdir()):
            if not (path / "_delta_log").is_dir():
                continue
            data = spark.read.format("delta").load(str(path))
            columns = sorted(set(data.columns) - volatile)
            rows[f"{zone}/{path.name}"] = tuple(
                data.agg(F.count("*"), F.sum(F.xxhash64(*columns).cast("decimal(38,0)"))).first()
            )
    return rows


def crm_comparison(spark, root):
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    if root is None:
        landing = Path("/opt/workspace/data/landing")
        files = [
            str(landing / f"crm_events/date=2026-01-{i:02}/part-000.jsonl") for i in range(1, 15)
        ]
        events = spark.read.schema("event_id string, client_id string").json(files)
        clients = spark.read.option("header", True).csv(str(landing / "clients/clients.csv"))
    else:
        events = spark.read.format("delta").load(str(root / "bronze/crm_events"))
        clients = spark.read.format("delta").load(str(root / "silver/silver_clients"))
    clients = clients.select("client_id", "tier")
    context = spark.sparkContext
    api = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}"

    def get(path):
        with urlopen(api + path, timeout=30) as response:
            return json.load(response)

    output = {}
    for label, lookup in (
        ("sort_merge", clients.hint("merge")),
        ("broadcast", F.broadcast(clients)),
    ):
        context.setJobGroup(label, label)
        query = events.join(lookup, "client_id", "left").agg(
            F.count("*"), F.sum(F.xxhash64("event_id", "tier").cast("decimal(38,0)"))
        )
        result = tuple(query.collect()[0])
        plan = query._jdf.queryExecution().executedPlan().toString()
        stages = []
        for stage_id in sorted(
            {
                stage
                for job in get("/jobs")
                if job.get("jobGroup") == label
                for stage in job["stageIds"]
            }
        ):
            stage = get(f"/stages/{stage_id}")[0]
            tasks = get(f"/stages/{stage_id}/{stage['attemptId']}/taskList?length=10000")
            durations = [t["duration"] for t in tasks if t.get("duration") is not None]
            sizes = [
                sum(
                    t.get("taskMetrics", {}).get("shuffleReadMetrics", {}).get(key, 0)
                    for key in ("localBytesRead", "remoteBytesRead")
                )
                for t in tasks
            ]
            started = stage.get("submissionTime")
            finished = stage.get("completionTime")
            elapsed_ms = None
            if started and finished:
                format_ = "%Y-%m-%dT%H:%M:%S.%fGMT"
                elapsed_ms = round(
                    (
                        datetime.strptime(finished, format_) - datetime.strptime(started, format_)
                    ).total_seconds()
                    * 1000
                )
            stages.append(
                {
                    "stage": stage_id,
                    "duration_ms": elapsed_ms,
                    "submission": stage.get("submissionTime"),
                    "completion": stage.get("completionTime"),
                    "max_task_ms": max(durations, default=0),
                    "median_task_ms": median(durations) if durations else 0,
                    "max_shuffle_read_bytes": max(sizes, default=0),
                    "memory_spill_bytes": stage.get("memoryBytesSpilled"),
                    "disk_spill_bytes": stage.get("diskBytesSpilled"),
                }
            )
        assert stages, f"No Spark UI stage metrics found for {label}"
        output[label] = {"result": result, "plan": plan, "stages": stages}
    assert output["sort_merge"]["result"] == output["broadcast"]["result"]
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--resume-after", type=date.fromisoformat)
    parser.add_argument("--report-only", action="store_true")
    parser.add_argument("--audit-writer-only", action="store_true")
    parser.add_argument("--crm-only", action="store_true")
    args = parser.parse_args()
    if args.resume_after or args.report_only or args.audit_writer_only:
        if not (args.root / "bronze").is_dir():
            parser.error("The existing sample output is missing.")
    else:
        args.root.mkdir(parents=True, exist_ok=False)
    spark = get_spark_session(
        "bronze-silver-sample",
        master="local[4]",
        shuffle_partitions=8,
        extra_conf={
            "spark.ui.retainedJobs": "100",
            "spark.ui.retainedStages": "200",
            "spark.databricks.delta.snapshotPartitions": "4",
        },
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.crm_only:
            evidence = args.evidence or args.root / "crm-evidence.json"
            evidence.write_text(json.dumps(crm_comparison(spark, None), default=str, indent=2))
            return
        if args.audit_writer_only:
            expected = snapshot(spark, args.root, ("dq",))
            for layer in ("bronze", "silver"):
                gate(spark, str(args.root), "2026-01-14", layer, "audit-writer-replay")
            assert snapshot(spark, args.root, ("dq",)) == expected
            print("Audit writer replay preserved the sample checksums.", flush=True)
            return
        for index in range(14):
            day = date(2026, 1, 1) + timedelta(days=index)
            if not args.report_only and (args.resume_after is None or day > args.resume_after):
                load_day(spark, str(args.root), day.isoformat())
        before = snapshot(spark, args.root)
        load_day(spark, str(args.root), "2026-01-14")
        after = snapshot(spark, args.root)
        assert before == after, [
            key for key in before.keys() | after.keys() if before.get(key) != after.get(key)
        ]
        report = {"sample_and_replay": after}
        evidence = args.evidence or args.root / "evidence.json"
        evidence.write_text(json.dumps(report, default=str, indent=2))
        report["crm"] = crm_comparison(spark, args.root)
        evidence.write_text(json.dumps(report, default=str, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
