#!/usr/bin/env python3
"""
Script to generate realistic sample Spark event logs and YARN logs.
Run once to populate the data/ directory.

Usage: uv run scripts/generate_sample_data.py
"""
from __future__ import annotations

import json
import os
import random
from pathlib import Path

random.seed(42)

ROOT = Path(__file__).parent.parent
SPARK_DIR = ROOT / "data" / "spark_event_logs"
YARN_DIR = ROOT / "data" / "yarn_logs"
SPARK_DIR.mkdir(parents=True, exist_ok=True)
YARN_DIR.mkdir(parents=True, exist_ok=True)

# ─── Helpers ───────────────────────────────────────────────────────────────────

def ms(seconds: float) -> int:
    return int(seconds * 1_000)


def generate_spark_event_log(app_id: str, app_name: str, start_epoch_ms: int, jobs_cfg: list[dict]) -> list[dict]:
    """
    Produce a sequence of Spark listener events for one application.
    jobs_cfg: list of dicts with keys: num_stages, tasks_per_stage, anomaly_type
    """
    events: list[dict] = []
    t = start_epoch_ms

    # ── Application Start ──────────────────────────────────────────────────────
    events.append({
        "Event": "SparkListenerApplicationStart",
        "App Name": app_name,
        "App ID": app_id,
        "Timestamp": t,
        "User": "spark",
        "Spark User": "spark",
    })
    t += ms(2)

    executor_ids = [f"executor-{i}" for i in range(1, 9)]

    # ── Executor Added ─────────────────────────────────────────────────────────
    for exe_id in executor_ids:
        events.append({
            "Event": "SparkListenerExecutorAdded",
            "Timestamp": t,
            "Executor ID": exe_id,
            "Executor Info": {
                "Host": f"node-{exe_id}.cluster.local",
                "Total Cores": 4,
                "Log Urls": {},
                "Attributes": {},
                "Resources": {},
                "Resource Profile Id": 0,
            },
        })
        t += ms(0.1)

    job_id = 0
    stage_id = 0

    for job_cfg in jobs_cfg:
        num_stages = job_cfg["num_stages"]
        tasks_per_stage = job_cfg["tasks_per_stage"]
        anomaly = job_cfg.get("anomaly_type", "none")

        # ── Job Start ─────────────────────────────────────────────────────────
        job_start = t
        stage_ids_for_job = list(range(stage_id, stage_id + num_stages))

        events.append({
            "Event": "SparkListenerJobStart",
            "Job ID": job_id,
            "Submission Time": t,
            "Stage IDs": stage_ids_for_job,
            "Stage Infos": [],
            "Properties": {"spark.job.description": f"{app_name} Job {job_id}"},
        })
        t += ms(0.5)

        for sid in stage_ids_for_job:
            stage_start = t
            input_bytes_stage = 0
            shuffle_read_stage = 0
            shuffle_write_stage = 0

            events.append({
                "Event": "SparkListenerStageSubmitted",
                "Stage Info": {
                    "Stage ID": sid,
                    "Stage Attempt ID": 0,
                    "Stage Name": f"stage_{sid}",
                    "Number of Tasks": tasks_per_stage,
                    "RDD Info": [],
                    "Parent IDs": [sid - 1] if sid > 0 else [],
                    "Details": "",
                    "Submission Time": t,
                    "Accumulables": [],
                },
            })
            t += ms(0.2)

            task_durations: list[float] = []

            for task_idx in range(tasks_per_stage):
                task_start = t
                executor_id = random.choice(executor_ids)

                events.append({
                    "Event": "SparkListenerTaskStart",
                    "Stage ID": sid,
                    "Stage Attempt ID": 0,
                    "Task Info": {
                        "Task ID": stage_id * 1000 + task_idx,
                        "Index": task_idx,
                        "Attempt": 0,
                        "Partition ID": task_idx,
                        "Launch Time": t,
                        "Executor ID": executor_id,
                        "Host": f"node-{executor_id}.cluster.local",
                        "Locality": "NODE_LOCAL",
                        "Speculative": False,
                        "Getting Result Time": 0,
                        "Finish Time": 0,
                        "Failed": False,
                        "Killed": False,
                        "Accumulables": [],
                    },
                })
                t += ms(0.05)

                # Task duration depends on anomaly type
                if anomaly == "data_skew" and task_idx == 0:
                    base_duration = random.uniform(30, 45)  # hot partition
                else:
                    base_duration = random.uniform(2, 6)

                if anomaly == "long_gc":
                    gc_time_ms = int(base_duration * 1000 * random.uniform(0.20, 0.35))
                else:
                    gc_time_ms = int(base_duration * 1000 * random.uniform(0.02, 0.08))

                if anomaly == "shuffle_spill":
                    input_bytes = random.randint(500_000_000, 2_000_000_000)
                    shuffle_read = random.randint(800_000_000, 3_000_000_000)
                    shuffle_write = random.randint(600_000_000, 2_500_000_000)
                    disk_bytes_spilled = random.randint(200_000_000, 1_000_000_000)
                    memory_bytes_spilled = random.randint(50_000_000, 300_000_000)
                else:
                    input_bytes = random.randint(10_000_000, 200_000_000)
                    shuffle_read = random.randint(5_000_000, 100_000_000)
                    shuffle_write = random.randint(5_000_000, 80_000_000)
                    disk_bytes_spilled = 0
                    memory_bytes_spilled = 0

                cpu_time_ns = int(base_duration * 1e9 * random.uniform(0.6, 0.95))
                executor_run_time = int(base_duration * 1000)

                input_bytes_stage += input_bytes
                shuffle_read_stage += shuffle_read
                shuffle_write_stage += shuffle_write
                task_durations.append(base_duration)

                finish_time = task_start + ms(base_duration)

                events.append({
                    "Event": "SparkListenerTaskEnd",
                    "Stage ID": sid,
                    "Stage Attempt ID": 0,
                    "Task Type": "ResultTask" if sid == stage_ids_for_job[-1] else "ShuffleMapTask",
                    "Task End Reason": {"Reason": "Success"},
                    "Task Info": {
                        "Task ID": stage_id * 1000 + task_idx,
                        "Index": task_idx,
                        "Attempt": 0,
                        "Partition ID": task_idx,
                        "Launch Time": task_start,
                        "Executor ID": executor_id,
                        "Host": f"node-{executor_id}.cluster.local",
                        "Locality": "NODE_LOCAL",
                        "Speculative": False,
                        "Getting Result Time": 0,
                        "Finish Time": finish_time,
                        "Failed": False,
                        "Killed": False,
                        "Accumulables": [],
                    },
                    "Task Executor Metrics": {
                        "JVMHeapMemory": random.randint(800_000_000, 4_000_000_000),
                        "JVMOffHeapMemory": random.randint(50_000_000, 300_000_000),
                        "OnHeapExecutionMemory": random.randint(100_000_000, 2_000_000_000),
                        "OffHeapExecutionMemory": 0,
                        "OnHeapStorageMemory": random.randint(50_000_000, 500_000_000),
                        "OffHeapStorageMemory": 0,
                        "OnHeapUnifiedMemory": random.randint(200_000_000, 2_500_000_000),
                        "OffHeapUnifiedMemory": 0,
                        "DirectPoolMemory": random.randint(1_000_000, 50_000_000),
                        "MappedPoolMemory": 0,
                        "ProcessTreeJVMVMemory": 0,
                        "ProcessTreeJVMRSSMemory": 0,
                        "ProcessTreePythonVMemory": 0,
                        "ProcessTreePythonRSSMemory": 0,
                        "ProcessTreeOtherVMemory": 0,
                        "ProcessTreeOtherRSSMemory": 0,
                        "MinorGCCount": random.randint(5, 50),
                        "MinorGCTime": gc_time_ms // 2,
                        "MajorGCCount": random.randint(0, 5),
                        "MajorGCTime": gc_time_ms // 2,
                        "TotalGCTime": gc_time_ms,
                    },
                    "Task Metrics": {
                        "Executor Deserialize Time": random.randint(10, 200),
                        "Executor Deserialize CPU Time": random.randint(10_000_000, 100_000_000),
                        "Executor Run Time": executor_run_time,
                        "Executor CPU Time": cpu_time_ns,
                        "Peak Execution Memory": random.randint(50_000_000, 2_000_000_000),
                        "Result Size": random.randint(1_000, 50_000),
                        "JVM GC Time": gc_time_ms,
                        "Result Serialization Time": random.randint(1, 20),
                        "Memory Bytes Spilled": memory_bytes_spilled,
                        "Disk Bytes Spilled": disk_bytes_spilled,
                        "Shuffle Read Metrics": {
                            "Remote Blocks Fetched": random.randint(0, 500),
                            "Local Blocks Fetched": random.randint(0, 200),
                            "Fetch Wait Time": random.randint(0, 5000),
                            "Remote Bytes Read": shuffle_read // 2,
                            "Remote Bytes Read To Disk": disk_bytes_spilled // 4,
                            "Local Bytes Read": shuffle_read // 2,
                            "Total Records Read": random.randint(10_000, 5_000_000),
                        },
                        "Shuffle Write Metrics": {
                            "Shuffle Bytes Written": shuffle_write,
                            "Shuffle Write Time": random.randint(100_000_000, 5_000_000_000),
                            "Shuffle Records Written": random.randint(10_000, 5_000_000),
                        },
                        "Input Metrics": {
                            "Bytes Read": input_bytes,
                            "Records Read": random.randint(50_000, 10_000_000),
                        },
                        "Output Metrics": {
                            "Bytes Written": 0,
                            "Records Written": 0,
                        },
                        "Updated Blocks": [],
                    },
                })
                t = finish_time + ms(0.05)

            stage_duration_s = (t - stage_start) / 1000

            events.append({
                "Event": "SparkListenerStageCompleted",
                "Stage Info": {
                    "Stage ID": sid,
                    "Stage Attempt ID": 0,
                    "Stage Name": f"stage_{sid}",
                    "Number of Tasks": tasks_per_stage,
                    "RDD Info": [],
                    "Parent IDs": [sid - 1] if sid > 0 else [],
                    "Details": "",
                    "Submission Time": stage_start,
                    "Completion Time": t,
                    "Accumulables": [
                        {"ID": 1, "Name": "input bytes", "Value": str(input_bytes_stage)},
                        {"ID": 2, "Name": "shuffle read bytes", "Value": str(shuffle_read_stage)},
                        {"ID": 3, "Name": "shuffle write bytes", "Value": str(shuffle_write_stage)},
                    ],
                    "Task Durations": task_durations,
                },
            })
            stage_id += 1
            t += ms(1)

        job_end = t
        events.append({
            "Event": "SparkListenerJobEnd",
            "Job ID": job_id,
            "Completion Time": job_end,
            "Job Result": {"Result": "JobSucceeded"},
        })
        job_id += 1
        t += ms(5)

    # ── Application End ────────────────────────────────────────────────────────
    events.append({
        "Event": "SparkListenerApplicationEnd",
        "Timestamp": t,
    })

    return events


def generate_yarn_log(app_id: str, app_name: str, start_epoch_ms: int, duration_s: float,
                      num_containers: int, anomaly_type: str = "none") -> str:
    """Generate a realistic YARN ResourceManager log for one application."""
    import datetime

    lines: list[str] = []
    t_ms = start_epoch_ms

    def ts(offset_ms: int = 0) -> str:
        dt = datetime.datetime.fromtimestamp((t_ms + offset_ms) / 1000, tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S,%f")[:-3]

    def log(level: str, component: str, message: str, offset_ms: int = 0) -> str:
        return f"{ts(offset_ms)} {level:5s} [{component}] - {message}"

    lines.append(log("INFO", "RMAppImpl", f"Storing application with id {app_id}", 0))
    lines.append(log("INFO", "RMAppImpl", f"Application {app_id} ({app_name}) submitted by user spark", 10))
    lines.append(log("INFO", "RMAppImpl", f"application_state: NEW -> SUBMITTED for {app_id}", 50))
    lines.append(log("INFO", "RMAppImpl", f"application_state: SUBMITTED -> ACCEPTED for {app_id}", 200))

    memory_mb = 4096
    vcores = 4

    lines.append(log("INFO", "CapacityScheduler",
                     f"Application {app_id} moved to queue: default, user: spark", 300))
    lines.append(log("INFO", "RMAppAttemptImpl",
                     f"AM container allocated for {app_id}: container_AM memory={memory_mb}MB vcores={vcores}", 500))
    lines.append(log("INFO", "RMAppImpl",
                     f"application_state: ACCEPTED -> RUNNING for {app_id}", 800))

    for c in range(1, num_containers + 1):
        offset = int((c / num_containers) * duration_s * 800)
        container_id = f"container_{app_id}_{c:06d}_01"
        container_mem = memory_mb + random.randint(-512, 2048)
        container_vcores = random.choice([2, 4])
        lines.append(log("INFO", "CapacityScheduler",
                         f"Allocated container: {container_id} on node node-{(c % 8) + 1}.cluster.local "
                         f"memory={container_mem}MB vcores={container_vcores} "
                         f"queue=default priority=0", offset))

    if anomaly_type == "long_gc":
        for i in range(3):
            offset = int(duration_s * 1000 * (0.3 + i * 0.2))
            lines.append(log("WARN", "ExecutorRunner",
                             f"Full GC detected on executor-{random.randint(1, 8)}: "
                             f"GC time={random.randint(8000, 25000)}ms exceeds threshold (5000ms)", offset))
    elif anomaly_type == "shuffle_spill":
        for i in range(5):
            offset = int(duration_s * 1000 * (0.2 + i * 0.15))
            lines.append(log("WARN", "ExternalSorter",
                             f"Executor executor-{random.randint(1, 8)}: "
                             f"Spilling in-memory map of {random.randint(200, 900)}MB to disk "
                             f"(memoryBytesSpilled={random.randint(50, 300)}MB)", offset))
    elif anomaly_type == "data_skew":
        lines.append(log("WARN", "TaskSetManager",
                         f"Speculative task {random.randint(0, 2)} in stage 0 is running slowly "
                         f"(median task duration 3s, this task has been running 38s)", int(duration_s * 400)))

    # Container releases
    for c in range(1, num_containers + 1):
        offset = int(duration_s * 1000 * 0.9 + c * 10)
        container_id = f"container_{app_id}_{c:06d}_01"
        lines.append(log("INFO", "CapacityScheduler",
                         f"Released container: {container_id}", offset))

    total_mem_seconds = int(memory_mb * num_containers * duration_s / 1024)
    total_vcore_seconds = int(vcores * num_containers * duration_s)

    lines.append(log("INFO", "RMAppImpl",
                     f"Application {app_id} completed successfully. "
                     f"aggregate-resource-allocation: {total_mem_seconds} MB-seconds, "
                     f"{total_vcore_seconds} vcore-seconds", int(duration_s * 1000)))
    lines.append(log("INFO", "RMAppImpl",
                     f"application_state: RUNNING -> FINISHED for {app_id}", int(duration_s * 1000) + 100))

    return "\n".join(lines)


# ─── Generate Apps ─────────────────────────────────────────────────────────────

APPS = [
    {
        "app_id": "application_1709487200_0001",
        "app_name": "ETL_Pipeline_Daily",
        "start_offset_s": 0,
        "jobs_cfg": [
            {"num_stages": 3, "tasks_per_stage": 50, "anomaly_type": "none"},
            {"num_stages": 2, "tasks_per_stage": 30, "anomaly_type": "none"},
        ],
        "num_containers": 32,
        "yarn_anomaly": "none",
    },
    {
        "app_id": "application_1709487200_0002",
        "app_name": "ML_Feature_Engineering",
        "start_offset_s": 300,
        "jobs_cfg": [
            {"num_stages": 2, "tasks_per_stage": 200, "anomaly_type": "data_skew"},
            {"num_stages": 3, "tasks_per_stage": 100, "anomaly_type": "data_skew"},
        ],
        "num_containers": 64,
        "yarn_anomaly": "data_skew",
    },
    {
        "app_id": "application_1709487200_0003",
        "app_name": "Aggregation_Report",
        "start_offset_s": 600,
        "jobs_cfg": [
            {"num_stages": 4, "tasks_per_stage": 80, "anomaly_type": "shuffle_spill"},
            {"num_stages": 1, "tasks_per_stage": 20, "anomaly_type": "none"},
        ],
        "num_containers": 48,
        "yarn_anomaly": "shuffle_spill",
    },
    {
        "app_id": "application_1709487200_0004",
        "app_name": "Stream_Micro_Batch",
        "start_offset_s": 900,
        "jobs_cfg": [
            {"num_stages": 2, "tasks_per_stage": 16, "anomaly_type": "long_gc"},
            {"num_stages": 2, "tasks_per_stage": 16, "anomaly_type": "long_gc"},
            {"num_stages": 1, "tasks_per_stage": 8,  "anomaly_type": "long_gc"},
        ],
        "num_containers": 16,
        "yarn_anomaly": "long_gc",
    },
    {
        "app_id": "application_1709487200_0005",
        "app_name": "Historical_Backfill",
        "start_offset_s": 1200,
        "jobs_cfg": [
            {"num_stages": 5, "tasks_per_stage": 200, "anomaly_type": "none"},
        ],
        "num_containers": 128,
        "yarn_anomaly": "none",
    },
]

BASE_EPOCH_MS = 1_709_487_200_000  # 2024-03-03 12:00:00 UTC

for app in APPS:
    app_id = app["app_id"]
    start_ms = BASE_EPOCH_MS + int(app["start_offset_s"] * 1_000)
    events = generate_spark_event_log(
        app_id=app_id,
        app_name=app["app_name"],
        start_epoch_ms=start_ms,
        jobs_cfg=app["jobs_cfg"],
    )

    spark_file = SPARK_DIR / f"{app_id}.json"
    with open(spark_file, "w") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")

    duration_s = (events[-1].get("Timestamp", start_ms) - start_ms) / 1_000
    yarn_log = generate_yarn_log(
        app_id=app_id,
        app_name=app["app_name"],
        start_epoch_ms=start_ms,
        duration_s=max(duration_s, 1),
        num_containers=app["num_containers"],
        anomaly_type=app["yarn_anomaly"],
    )

    yarn_file = YARN_DIR / f"{app_id}.log"
    with open(yarn_file, "w") as f:
        f.write(yarn_log)

    print(f"[OK] {app_id}: {len(events)} events -> {spark_file.name}  |  {yarn_file.name}")

print(f"\nSpark logs written to: {SPARK_DIR}")
print(f"YARN  logs written to: {YARN_DIR}")
