"""
Anomaly Detector

Uses Z-score and threshold-based rules to flag unusual behaviour
across a collection of JobKPIs. Returns Anomaly dataclasses with
severity levels: INFO / WARNING / CRITICAL.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum
from statistics import mean, stdev
from typing import Callable

import config as cfg
from src.metrics.calculator import JobKPIs

logger = logging.getLogger(__name__)


class Severity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


@dataclass
class Anomaly:
    app_id: str
    job_id: int
    metric_name: str
    observed_value: float
    threshold_or_baseline: float
    severity: Severity
    description: str

    def __str__(self) -> str:
        return (
            f"[{self.severity.value}] {self.app_id}/job{self.job_id} | "
            f"{self.metric_name}: {self.observed_value:.3f} "
            f"(threshold: {self.threshold_or_baseline:.3f}) | {self.description}"
        )


# ─── Detector ──────────────────────────────────────────────────────────────────

class AnomalyDetector:
    """
    Detects performance anomalies using two complementary strategies:

    1. **Threshold-based** – absolute rules (e.g. GC > 15% of exec time).
    2. **Z-score-based** – statistical outliers across the job population.
       Requires at least 3 jobs to compute meaningful z-scores.
    """

    def detect(self, jobs: list[JobKPIs]) -> list[Anomaly]:
        if not jobs:
            return []

        anomalies: list[Anomaly] = []
        anomalies.extend(self._threshold_checks(jobs))
        if len(jobs) >= 3:
            anomalies.extend(self._zscore_checks(jobs))
        else:
            logger.info("Skipping Z-score checks (need >=3 jobs, got %d)", len(jobs))

        # Sort: CRITICAL first
        anomalies.sort(key=lambda a: list(Severity).index(a.severity))
        return anomalies

    # ─── Threshold-based ──────────────────────────────────────────────────────

    def _threshold_checks(self, jobs: list[JobKPIs]) -> list[Anomaly]:
        anomalies: list[Anomaly] = []

        for job in jobs:
            # ── GC ratio ──────────────────────────────────────────────────────
            if job.gc_ratio > cfg.ANOMALY_GC_RATIO_THRESHOLD:
                severity = Severity.CRITICAL if job.gc_ratio > 0.30 else Severity.WARNING
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="gc_ratio",
                    observed_value=job.gc_ratio,
                    threshold_or_baseline=cfg.ANOMALY_GC_RATIO_THRESHOLD,
                    severity=severity,
                    description=(
                        f"GC consuming {job.gc_ratio * 100:.1f}% of executor time. "
                        "Likely heap pressure – consider increasing executor memory or "
                        "tuning spark.memory.fraction."
                    ),
                ))

            # ── Data skew ─────────────────────────────────────────────────────
            if job.max_data_skew_ratio >= cfg.ANOMALY_SKEW_RATIO_THRESHOLD:
                severity = (
                    Severity.CRITICAL if job.max_data_skew_ratio >= 10 else Severity.WARNING
                )
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="data_skew_ratio",
                    observed_value=job.max_data_skew_ratio,
                    threshold_or_baseline=cfg.ANOMALY_SKEW_RATIO_THRESHOLD,
                    severity=severity,
                    description=(
                        f"Max task is {job.max_data_skew_ratio:.1f}x longer than median task. "
                        "Indicates data skew. Consider salting keys or using AQE."
                    ),
                ))

            # ── Disk spill ────────────────────────────────────────────────────
            if job.total_disk_spilled_bytes > 0:
                spill_gb = job.total_disk_spilled_bytes / 1024 ** 3
                severity = Severity.CRITICAL if spill_gb > 5 else Severity.WARNING
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="disk_bytes_spilled",
                    observed_value=spill_gb,
                    threshold_or_baseline=0.0,
                    severity=severity,
                    description=(
                        f"Disk spill of {spill_gb:.2f} GB detected. "
                        "Increase spark.executor.memory or reduce partition size."
                    ),
                ))

            # ── Memory spill ──────────────────────────────────────────────────
            if job.total_memory_spilled_bytes > 0:
                spill_mb = job.total_memory_spilled_bytes / 1024 ** 2
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="memory_bytes_spilled",
                    observed_value=spill_mb,
                    threshold_or_baseline=0.0,
                    severity=Severity.INFO,
                    description=(
                        f"Memory spill of {spill_mb:.1f} MB. "
                        "May indicate under-provisioned executor memory."
                    ),
                ))

            # ── Low CPU efficiency ────────────────────────────────────────────
            if job.cpu_efficiency < 0.3 and job.num_tasks >= 10:
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="cpu_efficiency",
                    observed_value=job.cpu_efficiency,
                    threshold_or_baseline=0.3,
                    severity=Severity.WARNING,
                    description=(
                        f"CPU efficiency is only {job.cpu_efficiency * 100:.1f}%. "
                        "Executors may be blocked on I/O, network, or GC."
                    ),
                ))

            # ── AM restarts ───────────────────────────────────────────────────
            if job.am_restarts > 0:
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="am_restarts",
                    observed_value=float(job.am_restarts),
                    threshold_or_baseline=0.0,
                    severity=Severity.CRITICAL,
                    description=(
                        f"ApplicationMaster restarted {job.am_restarts} time(s). "
                        "Indicates OOM or container failure."
                    ),
                ))

            # ── YARN GC warnings ──────────────────────────────────────────────
            if job.yarn_gc_warnings > 0:
                anomalies.append(Anomaly(
                    app_id=job.app_id,
                    job_id=job.job_id,
                    metric_name="yarn_gc_warnings",
                    observed_value=float(job.yarn_gc_warnings),
                    threshold_or_baseline=0.0,
                    severity=Severity.WARNING,
                    description=(
                        f"YARN reported {job.yarn_gc_warnings} full GC warning(s). "
                        "Consider G1GC or ZGC and larger heap."
                    ),
                ))

        return anomalies

    # ─── Z-score-based ────────────────────────────────────────────────────────

    def _zscore_checks(self, jobs: list[JobKPIs]) -> list[Anomaly]:
        anomalies: list[Anomaly] = []

        metrics: list[tuple[str, Callable[[JobKPIs], float], str]] = [
            ("duration_ms", lambda j: j.duration_ms,
             "Job duration is a statistical outlier – may indicate resource contention."),
            ("shuffle_read_bytes", lambda j: j.total_shuffle_read_bytes,
             "Unusually high shuffle read volume – consider broadcast joins or partition pruning."),
            ("shuffle_write_bytes", lambda j: j.total_shuffle_write_bytes,
             "Unusually high shuffle write volume – review groupBy/reduceByKey operations."),
        ]

        for metric_name, extractor, desc in metrics:
            values = [extractor(j) for j in jobs]
            if len(values) < 2:
                continue
            mu = mean(values)
            sigma = stdev(values)
            if sigma == 0:
                continue

            for job, val in zip(jobs, values):
                z = abs((val - mu) / sigma)
                if z >= cfg.ANOMALY_ZSCORE_THRESHOLD:
                    severity = Severity.CRITICAL if z >= 3.5 else Severity.WARNING
                    anomalies.append(Anomaly(
                        app_id=job.app_id,
                        job_id=job.job_id,
                        metric_name=f"{metric_name}_zscore",
                        observed_value=round(z, 2),
                        threshold_or_baseline=cfg.ANOMALY_ZSCORE_THRESHOLD,
                        severity=severity,
                        description=f"Z-score={z:.2f}. {desc}",
                    ))

        return anomalies
