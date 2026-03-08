"""
SQLite Metrics Storage

Schema:
  - jobs       : per-job KPIs
  - stages     : per-stage KPIs
  - anomalies  : detected anomalies
  - recommendations : LLM-generated or rule-based recommendations
"""
from __future__ import annotations

import logging
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, Generator

from src.metrics.anomaly_detector import Anomaly
from src.metrics.calculator import JobKPIs, StageKPIs

logger = logging.getLogger(__name__)

# ─── Schema DDL ────────────────────────────────────────────────────────────────

_DDL = """
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS jobs (
    id                           INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id                       TEXT NOT NULL,
    app_name                     TEXT NOT NULL,
    job_id                       INTEGER NOT NULL,
    duration_ms                  INTEGER,
    num_stages                   INTEGER,
    num_tasks                    INTEGER,
    total_input_bytes            INTEGER,
    total_shuffle_read_bytes     INTEGER,
    total_shuffle_write_bytes    INTEGER,
    total_gc_time_ms             INTEGER,
    total_executor_run_time_ms   INTEGER,
    total_memory_spilled_bytes   INTEGER,
    total_disk_spilled_bytes     INTEGER,
    gc_ratio                     REAL,
    cpu_efficiency               REAL,
    max_data_skew_ratio          REAL,
    succeeded                    INTEGER,
    yarn_containers_allocated    INTEGER,
    yarn_peak_memory_mb          INTEGER,
    yarn_gc_warnings             INTEGER,
    yarn_spill_warnings          INTEGER,
    yarn_total_mb_seconds        INTEGER,
    yarn_total_vcore_seconds     INTEGER,
    am_restarts                  INTEGER,
    created_at                   TEXT DEFAULT (datetime('now')),
    UNIQUE(app_id, job_id)
);

CREATE TABLE IF NOT EXISTS stages (
    id                           INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id                       TEXT NOT NULL,
    job_id                       INTEGER NOT NULL,
    stage_id                     INTEGER NOT NULL,
    stage_name                   TEXT,
    duration_ms                  INTEGER,
    num_tasks                    INTEGER,
    total_input_bytes            INTEGER,
    total_shuffle_read_bytes     INTEGER,
    total_shuffle_write_bytes    INTEGER,
    total_gc_time_ms             INTEGER,
    max_task_duration_ms         REAL,
    median_task_duration_ms      REAL,
    data_skew_ratio              REAL,
    created_at                   TEXT DEFAULT (datetime('now')),
    UNIQUE(app_id, stage_id)
);

CREATE TABLE IF NOT EXISTS anomalies (
    id                           INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id                       TEXT NOT NULL,
    job_id                       INTEGER NOT NULL,
    metric_name                  TEXT,
    observed_value               REAL,
    threshold_or_baseline        REAL,
    severity                     TEXT,
    description                  TEXT,
    created_at                   TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS recommendations (
    id                           INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id                       TEXT NOT NULL,
    job_id                       INTEGER,
    source                       TEXT,   -- "llm" | "rule"
    recommendation               TEXT,
    confidence                   TEXT,
    created_at                   TEXT DEFAULT (datetime('now'))
);
"""


# ─── DB Class ──────────────────────────────────────────────────────────────────

class MetricsDB:
    """Thread-safe SQLite wrapper for storing Spark monitoring metrics."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Generator[sqlite3.Connection, None, None]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(_DDL)
        logger.info("DB schema initialised at %s", self.db_path)

    # ─── Insert ───────────────────────────────────────────────────────────────

    def insert_job_metrics(self, kpis: list[JobKPIs]) -> None:
        sql = """
        INSERT OR REPLACE INTO jobs (
            app_id, app_name, job_id, duration_ms, num_stages, num_tasks,
            total_input_bytes, total_shuffle_read_bytes, total_shuffle_write_bytes,
            total_gc_time_ms, total_executor_run_time_ms,
            total_memory_spilled_bytes, total_disk_spilled_bytes,
            gc_ratio, cpu_efficiency, max_data_skew_ratio, succeeded,
            yarn_containers_allocated, yarn_peak_memory_mb,
            yarn_gc_warnings, yarn_spill_warnings,
            yarn_total_mb_seconds, yarn_total_vcore_seconds, am_restarts
        ) VALUES (
            :app_id, :app_name, :job_id, :duration_ms, :num_stages, :num_tasks,
            :total_input_bytes, :total_shuffle_read_bytes, :total_shuffle_write_bytes,
            :total_gc_time_ms, :total_executor_run_time_ms,
            :total_memory_spilled_bytes, :total_disk_spilled_bytes,
            :gc_ratio, :cpu_efficiency, :max_data_skew_ratio, :succeeded,
            :yarn_containers_allocated, :yarn_peak_memory_mb,
            :yarn_gc_warnings, :yarn_spill_warnings,
            :yarn_total_mb_seconds, :yarn_total_vcore_seconds, :am_restarts
        )
        """
        with self._connect() as conn:
            for kpi in kpis:
                row = asdict(kpi)
                row["succeeded"] = int(row["succeeded"])
                conn.execute(sql, row)
        logger.info("Inserted %d job KPI row(s)", len(kpis))

    def insert_stage_metrics(self, kpis: list[StageKPIs]) -> None:
        sql = """
        INSERT OR REPLACE INTO stages (
            app_id, job_id, stage_id, stage_name, duration_ms, num_tasks,
            total_input_bytes, total_shuffle_read_bytes, total_shuffle_write_bytes,
            total_gc_time_ms, max_task_duration_ms, median_task_duration_ms, data_skew_ratio
        ) VALUES (
            :app_id, :job_id, :stage_id, :stage_name, :duration_ms, :num_tasks,
            :total_input_bytes, :total_shuffle_read_bytes, :total_shuffle_write_bytes,
            :total_gc_time_ms, :max_task_duration_ms, :median_task_duration_ms, :data_skew_ratio
        )
        """
        with self._connect() as conn:
            for kpi in kpis:
                conn.execute(sql, asdict(kpi))
        logger.info("Inserted %d stage KPI row(s)", len(kpis))

    def insert_anomalies(self, anomalies: list[Anomaly]) -> None:
        sql = """
        INSERT INTO anomalies (
            app_id, job_id, metric_name, observed_value,
            threshold_or_baseline, severity, description
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """
        with self._connect() as conn:
            for a in anomalies:
                conn.execute(sql, (
                    a.app_id, a.job_id, a.metric_name, a.observed_value,
                    a.threshold_or_baseline, a.severity.value, a.description,
                ))
        logger.info("Inserted %d anomaly row(s)", len(anomalies))

    def insert_recommendation(
        self,
        app_id: str,
        job_id: int | None,
        source: str,
        recommendation: str,
        confidence: str = "medium",
    ) -> None:
        sql = """
        INSERT INTO recommendations (app_id, job_id, source, recommendation, confidence)
        VALUES (?, ?, ?, ?, ?)
        """
        with self._connect() as conn:
            conn.execute(sql, (app_id, job_id, source, recommendation, confidence))

    # ─── Query ────────────────────────────────────────────────────────────────

    def get_all_jobs(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM jobs ORDER BY app_id, job_id").fetchall()
        return [dict(r) for r in rows]

    def get_all_stages(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM stages ORDER BY app_id, stage_id").fetchall()
        return [dict(r) for r in rows]

    def get_all_anomalies(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM anomalies ORDER BY severity DESC, app_id"
            ).fetchall()
        return [dict(r) for r in rows]

    def get_recommendations(self, app_id: str | None = None) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if app_id:
                rows = conn.execute(
                    "SELECT * FROM recommendations WHERE app_id=? ORDER BY id", (app_id,)
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM recommendations ORDER BY app_id, id"
                ).fetchall()
        return [dict(r) for r in rows]
