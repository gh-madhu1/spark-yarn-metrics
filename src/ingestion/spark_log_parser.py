"""
Spark Event Log Parser

Reads NDJSON Spark event logs and produces structured dataclasses for:
  - ApplicationInfo
  - JobMetrics
  - StageMetrics
  - TaskMetrics
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


# ─── Dataclasses ───────────────────────────────────────────────────────────────

@dataclass
class TaskMetrics:
    task_id: int
    stage_id: int
    executor_id: str
    launch_time_ms: int
    finish_time_ms: int
    duration_ms: int
    executor_run_time_ms: int
    executor_cpu_time_ns: int
    jvm_gc_time_ms: int
    input_bytes: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    memory_bytes_spilled: int
    disk_bytes_spilled: int
    failed: bool = False


@dataclass
class StageMetrics:
    stage_id: int
    stage_name: str
    num_tasks: int
    submission_time_ms: int
    completion_time_ms: int
    duration_ms: int
    total_input_bytes: int
    total_shuffle_read_bytes: int
    total_shuffle_write_bytes: int
    tasks: list[TaskMetrics] = field(default_factory=list)

    @property
    def task_duration_ms_list(self) -> list[float]:
        return [t.duration_ms for t in self.tasks]

    @property
    def max_task_duration_ms(self) -> float:
        return max(self.task_duration_ms_list) if self.tasks else 0.0

    @property
    def median_task_duration_ms(self) -> float:
        durations = sorted(self.task_duration_ms_list)
        n = len(durations)
        if n == 0:
            return 0.0
        mid = n // 2
        return (durations[mid - 1] + durations[mid]) / 2 if n % 2 == 0 else durations[mid]

    @property
    def total_gc_time_ms(self) -> int:
        return sum(t.jvm_gc_time_ms for t in self.tasks)

    @property
    def total_executor_run_time_ms(self) -> int:
        return sum(t.executor_run_time_ms for t in self.tasks)


@dataclass
class JobMetrics:
    job_id: int
    app_id: str
    submission_time_ms: int
    completion_time_ms: int
    duration_ms: int
    stage_ids: list[int]
    succeeded: bool
    stages: list[StageMetrics] = field(default_factory=list)

    @property
    def total_input_bytes(self) -> int:
        return sum(s.total_input_bytes for s in self.stages)

    @property
    def total_shuffle_read_bytes(self) -> int:
        return sum(s.total_shuffle_read_bytes for s in self.stages)

    @property
    def total_shuffle_write_bytes(self) -> int:
        return sum(s.total_shuffle_write_bytes for s in self.stages)

    @property
    def total_gc_time_ms(self) -> int:
        return sum(s.total_gc_time_ms for s in self.stages)

    @property
    def total_executor_run_time_ms(self) -> int:
        return sum(s.total_executor_run_time_ms for s in self.stages)

    @property
    def total_memory_spilled(self) -> int:
        return sum(t.memory_bytes_spilled for s in self.stages for t in s.tasks)

    @property
    def total_disk_spilled(self) -> int:
        return sum(t.disk_bytes_spilled for s in self.stages for t in s.tasks)


@dataclass
class ApplicationInfo:
    app_id: str
    app_name: str
    start_time_ms: int
    end_time_ms: int
    user: str
    jobs: list[JobMetrics] = field(default_factory=list)

    @property
    def duration_ms(self) -> int:
        return self.end_time_ms - self.start_time_ms


# ─── Parser ────────────────────────────────────────────────────────────────────

class SparkLogParser:
    """
    Parses a Spark event log file (NDJSON format) and returns an ApplicationInfo.
    Each line in the file is a complete JSON object representing one Spark listener event.
    """

    def parse_file(self, path: Path) -> ApplicationInfo | None:
        """Parse a single Spark event log file."""
        logger.info("Parsing Spark log: %s", path)
        events: list[dict[str, Any]] = []
        try:
            with open(path, encoding="utf-8") as f:
                for lineno, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        events.append(json.loads(line))
                    except json.JSONDecodeError as exc:
                        logger.warning("Skipping malformed JSON at line %d: %s", lineno, exc)
        except OSError as exc:
            logger.error("Cannot read %s: %s", path, exc)
            return None

        return self._build_app_info(events)

    def parse_directory(self, directory: Path) -> list[ApplicationInfo]:
        """Parse all .json log files in a directory."""
        results: list[ApplicationInfo] = []
        json_files = sorted(directory.glob("*.json"))
        if not json_files:
            logger.warning("No .json files found in %s", directory)
        for f in json_files:
            info = self.parse_file(f)
            if info:
                results.append(info)
        return results

    # ─── Internal ─────────────────────────────────────────────────────────────

    def _build_app_info(self, events: list[dict]) -> ApplicationInfo | None:
        # ── Pass 1: application-level bookkeeping ──────────────────────────────
        app_start: dict | None = next(
            (e for e in events if e.get("Event") == "SparkListenerApplicationStart"), None
        )
        app_end: dict | None = next(
            (e for e in events if e.get("Event") == "SparkListenerApplicationEnd"), None
        )
        if not app_start:
            logger.error("No SparkListenerApplicationStart found")
            return None

        app_id = app_start.get("App ID", "unknown")
        app_name = app_start.get("App Name", "unknown")
        start_time = app_start.get("Timestamp", 0)
        end_time = app_end.get("Timestamp", start_time) if app_end else start_time
        user = app_start.get("User", "unknown")

        # ── Pass 2: collect stage info keyed by stage_id ──────────────────────
        stage_submitted: dict[int, dict] = {}
        stage_completed: dict[int, dict] = {}
        for e in events:
            evt = e.get("Event")
            if evt == "SparkListenerStageSubmitted":
                info = e.get("Stage Info", {})
                sid = info.get("Stage ID")
                if sid is not None:
                    stage_submitted[sid] = info
            elif evt == "SparkListenerStageCompleted":
                info = e.get("Stage Info", {})
                sid = info.get("Stage ID")
                if sid is not None:
                    stage_completed[sid] = info

        # ── Pass 3: task events (group by stage id) ────────────────────────────
        task_ends: dict[int, list[dict]] = {}
        for e in events:
            if e.get("Event") == "SparkListenerTaskEnd":
                sid = e.get("Stage ID")
                if sid is not None:
                    task_ends.setdefault(sid, []).append(e)

        # ── Pass 4: build StageMetrics ─────────────────────────────────────────
        stages_by_id: dict[int, StageMetrics] = {}
        for sid, sub_info in stage_submitted.items():
            comp_info = stage_completed.get(sid, {})

            accs = {a["Name"]: a["Value"] for a in comp_info.get("Accumulables", [])}
            total_input = int(accs.get("input bytes", 0))
            total_shuffle_read = int(accs.get("shuffle read bytes", 0))
            total_shuffle_write = int(accs.get("shuffle write bytes", 0))

            sub_time = sub_info.get("Submission Time", 0)
            comp_time = comp_info.get("Completion Time", sub_time)

            tasks: list[TaskMetrics] = []
            for te in task_ends.get(sid, []):
                t_info = te.get("Task Info", {})
                t_metrics = te.get("Task Metrics", {})
                t_exec_metrics = te.get("Task Executor Metrics", {})

                launch = t_info.get("Launch Time", 0)
                finish = t_info.get("Finish Time", launch)
                dur = finish - launch

                tasks.append(TaskMetrics(
                    task_id=t_info.get("Task ID", 0),
                    stage_id=sid,
                    executor_id=t_info.get("Executor ID", "unknown"),
                    launch_time_ms=launch,
                    finish_time_ms=finish,
                    duration_ms=dur,
                    executor_run_time_ms=t_metrics.get("Executor Run Time", dur),
                    executor_cpu_time_ns=t_metrics.get("Executor CPU Time", 0),
                    jvm_gc_time_ms=t_metrics.get("JVM GC Time",
                                                  t_exec_metrics.get("TotalGCTime", 0)),
                    input_bytes=t_metrics.get("Input Metrics", {}).get("Bytes Read", 0),
                    shuffle_read_bytes=(
                        t_metrics.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0)
                        + t_metrics.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0)
                    ),
                    shuffle_write_bytes=t_metrics.get("Shuffle Write Metrics", {}).get(
                        "Shuffle Bytes Written", 0
                    ),
                    memory_bytes_spilled=t_metrics.get("Memory Bytes Spilled", 0),
                    disk_bytes_spilled=t_metrics.get("Disk Bytes Spilled", 0),
                    failed=t_info.get("Failed", False),
                ))

            # Recompute totals from actual task data if available
            if tasks:
                total_input = sum(t.input_bytes for t in tasks)
                total_shuffle_read = sum(t.shuffle_read_bytes for t in tasks)
                total_shuffle_write = sum(t.shuffle_write_bytes for t in tasks)

            stage = StageMetrics(
                stage_id=sid,
                stage_name=sub_info.get("Stage Name", f"stage_{sid}"),
                num_tasks=sub_info.get("Number of Tasks", len(tasks)),
                submission_time_ms=sub_time,
                completion_time_ms=comp_time,
                duration_ms=comp_time - sub_time,
                total_input_bytes=total_input,
                total_shuffle_read_bytes=total_shuffle_read,
                total_shuffle_write_bytes=total_shuffle_write,
                tasks=tasks,
            )
            stages_by_id[sid] = stage

        # ── Pass 5: build JobMetrics ───────────────────────────────────────────
        jobs: list[JobMetrics] = []
        job_starts: dict[int, dict] = {}
        job_ends: dict[int, dict] = {}
        for e in events:
            evt = e.get("Event")
            if evt == "SparkListenerJobStart":
                jid = e.get("Job ID")
                if jid is not None:
                    job_starts[jid] = e
            elif evt == "SparkListenerJobEnd":
                jid = e.get("Job ID")
                if jid is not None:
                    job_ends[jid] = e

        for jid, js in job_starts.items():
            je = job_ends.get(jid, {})
            sub_time = js.get("Submission Time", start_time)
            comp_time = je.get("Completion Time", sub_time)
            stage_ids: list[int] = js.get("Stage IDs", [])
            result = je.get("Job Result", {}).get("Result", "JobFailed")

            job_stages = [stages_by_id[sid] for sid in stage_ids if sid in stages_by_id]

            jobs.append(JobMetrics(
                job_id=jid,
                app_id=app_id,
                submission_time_ms=sub_time,
                completion_time_ms=comp_time,
                duration_ms=comp_time - sub_time,
                stage_ids=stage_ids,
                succeeded=(result == "JobSucceeded"),
                stages=job_stages,
            ))

        return ApplicationInfo(
            app_id=app_id,
            app_name=app_name,
            start_time_ms=start_time,
            end_time_ms=end_time,
            user=user,
            jobs=sorted(jobs, key=lambda j: j.submission_time_ms),
        )
