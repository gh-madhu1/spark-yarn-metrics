"""
Metrics Calculator

Aggregates parsed Spark/YARN dataclasses into per-job KPI dictionaries
suitable for storage in SQLite and LLM prompt construction.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from src.ingestion.spark_log_parser import ApplicationInfo, JobMetrics, StageMetrics
from src.ingestion.yarn_log_parser import YarnAppInfo

logger = logging.getLogger(__name__)


# ─── KPI Dataclasses ───────────────────────────────────────────────────────────

@dataclass
class JobKPIs:
    app_id: str
    app_name: str
    job_id: int
    duration_ms: int
    num_stages: int
    num_tasks: int
    total_input_bytes: int
    total_shuffle_read_bytes: int
    total_shuffle_write_bytes: int
    total_gc_time_ms: int
    total_executor_run_time_ms: int
    total_memory_spilled_bytes: int
    total_disk_spilled_bytes: int
    gc_ratio: float          # gc_time / executor_run_time  (0.0 – 1.0)
    cpu_efficiency: float    # cpu_time / (wall_time * num_tasks) (0.0 – 1.0)
    max_data_skew_ratio: float  # max_task_duration / median_task_duration
    succeeded: bool

    # YARN-derived (may be None if no YARN log matched)
    yarn_containers_allocated: int = 0
    yarn_peak_memory_mb: int = 0
    yarn_gc_warnings: int = 0
    yarn_spill_warnings: int = 0
    yarn_total_mb_seconds: int = 0
    yarn_total_vcore_seconds: int = 0
    am_restarts: int = 0


@dataclass
class StageKPIs:
    app_id: str
    job_id: int
    stage_id: int
    stage_name: str
    duration_ms: int
    num_tasks: int
    total_input_bytes: int
    total_shuffle_read_bytes: int
    total_shuffle_write_bytes: int
    total_gc_time_ms: int
    max_task_duration_ms: float
    median_task_duration_ms: float
    data_skew_ratio: float


# ─── Calculator ────────────────────────────────────────────────────────────────

class MetricsCalculator:
    """
    Computes KPIs from parsed ApplicationInfo and optional YarnAppInfo objects.
    """

    def compute(
        self,
        app_info: ApplicationInfo,
        yarn_info: YarnAppInfo | None = None,
    ) -> tuple[list[JobKPIs], list[StageKPIs]]:
        """
        Returns (job_kpis, stage_kpis) for all jobs in the application.
        """
        job_kpis: list[JobKPIs] = []
        stage_kpis: list[StageKPIs] = []

        for job in app_info.jobs:
            j_kpis, s_kpis = self._compute_job(app_info, job, yarn_info)
            job_kpis.append(j_kpis)
            stage_kpis.extend(s_kpis)

        logger.info(
            "[%s] Computed %d job KPIs, %d stage KPIs",
            app_info.app_id, len(job_kpis), len(stage_kpis),
        )
        return job_kpis, stage_kpis

    # ─── Internal ─────────────────────────────────────────────────────────────

    def _compute_job(
        self,
        app: ApplicationInfo,
        job: JobMetrics,
        yarn: YarnAppInfo | None,
    ) -> tuple[JobKPIs, list[StageKPIs]]:
        num_tasks = sum(s.num_tasks for s in job.stages)

        # CPU efficiency: total CPU time (ns→ms) / (wall time * num_tasks)
        total_cpu_ms = sum(
            t.executor_cpu_time_ns / 1e6
            for s in job.stages
            for t in s.tasks
        )
        denominator = job.duration_ms * max(num_tasks, 1)
        cpu_efficiency = min(total_cpu_ms / denominator, 1.0) if denominator > 0 else 0.0

        # GC ratio
        total_gc = job.total_gc_time_ms
        total_exec = max(job.total_executor_run_time_ms, 1)
        gc_ratio = min(total_gc / total_exec, 1.0)

        # Data skew: max over all stages of (max_task_dur / median_task_dur)
        skew_ratios = [
            s.max_task_duration_ms / max(s.median_task_duration_ms, 1)
            for s in job.stages
            if s.tasks
        ]
        max_skew = max(skew_ratios) if skew_ratios else 1.0

        # YARN-derived metrics (defaults to 0 if not available)
        yarn_containers = yarn.num_containers_allocated if yarn else 0
        yarn_peak_mem = yarn.peak_memory_mb if yarn else 0
        yarn_gc_warns = yarn.total_gc_warnings if yarn else 0
        yarn_spill_warns = yarn.total_spill_warnings if yarn else 0
        yarn_mb_seconds = yarn.total_mb_seconds if yarn else 0
        yarn_vcore_seconds = yarn.total_vcore_seconds if yarn else 0
        am_restarts = yarn.am_restarts if yarn else 0

        job_kpi = JobKPIs(
            app_id=app.app_id,
            app_name=app.app_name,
            job_id=job.job_id,
            duration_ms=job.duration_ms,
            num_stages=len(job.stages),
            num_tasks=num_tasks,
            total_input_bytes=job.total_input_bytes,
            total_shuffle_read_bytes=job.total_shuffle_read_bytes,
            total_shuffle_write_bytes=job.total_shuffle_write_bytes,
            total_gc_time_ms=total_gc,
            total_executor_run_time_ms=total_exec,
            total_memory_spilled_bytes=job.total_memory_spilled,
            total_disk_spilled_bytes=job.total_disk_spilled,
            gc_ratio=round(gc_ratio, 4),
            cpu_efficiency=round(cpu_efficiency, 4),
            max_data_skew_ratio=round(max_skew, 2),
            succeeded=job.succeeded,
            yarn_containers_allocated=yarn_containers,
            yarn_peak_memory_mb=yarn_peak_mem,
            yarn_gc_warnings=yarn_gc_warns,
            yarn_spill_warnings=yarn_spill_warns,
            yarn_total_mb_seconds=yarn_mb_seconds,
            yarn_total_vcore_seconds=yarn_vcore_seconds,
            am_restarts=am_restarts,
        )

        stage_kpis = [self._compute_stage(app.app_id, job.job_id, s) for s in job.stages]
        return job_kpi, stage_kpis

    @staticmethod
    def _compute_stage(app_id: str, job_id: int, stage: StageMetrics) -> StageKPIs:
        median = stage.median_task_duration_ms
        skew = stage.max_task_duration_ms / max(median, 1)

        return StageKPIs(
            app_id=app_id,
            job_id=job_id,
            stage_id=stage.stage_id,
            stage_name=stage.stage_name,
            duration_ms=stage.duration_ms,
            num_tasks=stage.num_tasks,
            total_input_bytes=stage.total_input_bytes,
            total_shuffle_read_bytes=stage.total_shuffle_read_bytes,
            total_shuffle_write_bytes=stage.total_shuffle_write_bytes,
            total_gc_time_ms=stage.total_gc_time_ms,
            max_task_duration_ms=stage.max_task_duration_ms,
            median_task_duration_ms=median,
            data_skew_ratio=round(skew, 2),
        )
