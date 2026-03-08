"""
SparkMonitor – End-to-end pipeline orchestrator

Pipeline:
  1. Parse Spark event logs (directory scan)
  2. Parse YARN logs (directory scan, matched by app_id)
  3. Compute job + stage KPIs
  4. Detect anomalies
  5. Persist metrics to SQLite
  6. Generate LLM / rule-based recommendations
  7. Render visualisation charts
  8. Print Rich summary to console
"""
from __future__ import annotations

import logging
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box

import config as cfg
from src.ingestion.spark_log_parser import SparkLogParser, ApplicationInfo
from src.ingestion.yarn_log_parser import YarnLogParser, YarnAppInfo
from src.metrics.calculator import MetricsCalculator, JobKPIs
from src.metrics.anomaly_detector import AnomalyDetector, Anomaly, Severity
from src.storage.db import MetricsDB
from src.llm.recommender import LLMRecommender
from src.visualization.dashboard import Dashboard

logger = logging.getLogger(__name__)
console = Console()

_SEVERITY_STYLE = {
    Severity.CRITICAL: "bold red",
    Severity.WARNING: "bold yellow",
    Severity.INFO: "bold cyan",
}


class SparkMonitor:
    """Orchestrates the full Spark monitoring pipeline."""

    def __init__(
        self,
        db_path: Path | None = None,
        charts_dir: Path | None = None,
    ) -> None:
        self.db = MetricsDB(db_path or cfg.DB_PATH)
        self.spark_parser = SparkLogParser()
        self.yarn_parser = YarnLogParser()
        self.calculator = MetricsCalculator()
        self.anomaly_detector = AnomalyDetector()
        self.recommender = LLMRecommender()
        self.dashboard = Dashboard(self.db, charts_dir)

    # ─── Main Entry ───────────────────────────────────────────────────────────

    def run(
        self,
        spark_log_dir: Path,
        yarn_log_dir: Path | None = None,
    ) -> None:
        """Execute the full monitoring pipeline."""
        console.rule("[bold blue]🔥 Spark Job Monitor – Starting Pipeline")

        # ── Step 1: Ingest ────────────────────────────────────────────────────
        with console.status("[cyan]Parsing Spark event logs…"):
            apps = self.spark_parser.parse_directory(spark_log_dir)
        console.print(f"[green]✓ Parsed {len(apps)} Spark application log(s)")

        yarn_by_app: dict[str, YarnAppInfo] = {}
        if yarn_log_dir and yarn_log_dir.exists():
            with console.status("[cyan]Parsing YARN logs…"):
                yarn_infos = self.yarn_parser.parse_directory(yarn_log_dir)
            yarn_by_app = {y.app_id: y for y in yarn_infos}
            console.print(f"[green]✓ Parsed {len(yarn_infos)} YARN log(s)")

        if not apps:
            console.print("[red]No Spark logs found – aborting pipeline.")
            return

        # ── Step 2: Compute KPIs ──────────────────────────────────────────────
        all_job_kpis: list[JobKPIs] = []
        all_stage_kpis = []

        with console.status("[cyan]Computing metrics…"):
            for app in apps:
                yarn = yarn_by_app.get(app.app_id)
                j_kpis, s_kpis = self.calculator.compute(app, yarn)
                all_job_kpis.extend(j_kpis)
                all_stage_kpis.extend(s_kpis)

        console.print(
            f"[green]✓ Computed {len(all_job_kpis)} job KPI(s), "
            f"{len(all_stage_kpis)} stage KPI(s)"
        )

        # ── Step 3: Detect Anomalies ──────────────────────────────────────────
        with console.status("[cyan]Detecting anomalies…"):
            anomalies = self.anomaly_detector.detect(all_job_kpis)
        console.print(f"[green]✓ Detected {len(anomalies)} anomaly/anomalies")

        # ── Step 4: Persist to SQLite ─────────────────────────────────────────
        with console.status("[cyan]Persisting to SQLite…"):
            self.db.insert_job_metrics(all_job_kpis)
            self.db.insert_stage_metrics(all_stage_kpis)
            if anomalies:
                self.db.insert_anomalies(anomalies)
        console.print(f"[green]✓ Stored metrics in {cfg.DB_PATH}")

        # ── Step 5: LLM Recommendations ───────────────────────────────────────
        provider_label = cfg.LLM_PROVIDER.upper()
        with console.status(f"[cyan]Generating recommendations (provider: {provider_label})…"):
            recommendations = self.recommender.recommend(all_job_kpis, anomalies)
        console.print(f"[green]✓ Generated {len(recommendations)} recommendation set(s)")

        for rec in recommendations:
            self.db.insert_recommendation(
                app_id=rec.app_id,
                job_id=rec.job_id,
                source=rec.source,
                recommendation=rec.text,
                confidence=rec.confidence,
            )

        # ── Step 6: Visualisation ─────────────────────────────────────────────
        with console.status("[cyan]Generating charts…"):
            chart_paths = self.dashboard.generate_all()
        console.print(f"[green]✓ Saved {len(chart_paths)} chart(s) to {cfg.CHARTS_DIR}")

        # ── Step 7: Print Summary ─────────────────────────────────────────────
        self._print_jobs_table(apps, all_job_kpis)
        self._print_anomalies_table(anomalies)
        self._print_recommendations(recommendations)
        self._print_chart_paths(chart_paths)

        console.rule("[bold green]✅  Pipeline Complete")

    # ─── Rich Output ──────────────────────────────────────────────────────────

    @staticmethod
    def _print_jobs_table(apps: list[ApplicationInfo], kpis: list[JobKPIs]) -> None:
        table = Table(
            title="📊 Job Metrics Summary",
            box=box.ROUNDED,
            show_lines=True,
            style="bold",
            header_style="bold bright_blue",
        )
        table.add_column("App Name", style="cyan", no_wrap=True, max_width=22)
        table.add_column("Job", justify="right")
        table.add_column("Duration", justify="right")
        table.add_column("Tasks", justify="right")
        table.add_column("Input", justify="right")
        table.add_column("Shuffle R/W", justify="right")
        table.add_column("GC %", justify="right")
        table.add_column("Skew", justify="right")
        table.add_column("Disk Spill", justify="right")
        table.add_column("Status")

        for kpi in kpis:
            dur = f"{kpi.duration_ms / 1000:.1f}s"
            inp = _fmt_bytes(kpi.total_input_bytes)
            shuf = f"{_fmt_bytes(kpi.total_shuffle_read_bytes)}/{_fmt_bytes(kpi.total_shuffle_write_bytes)}"
            gc_pct = f"{kpi.gc_ratio * 100:.1f}%"
            gc_style = "red" if kpi.gc_ratio > 0.30 else "yellow" if kpi.gc_ratio > 0.15 else "green"
            skew = f"{kpi.max_data_skew_ratio:.1f}x"
            skew_style = "red" if kpi.max_data_skew_ratio >= 10 else "yellow" if kpi.max_data_skew_ratio >= 3 else "green"
            spill = _fmt_bytes(kpi.total_disk_spilled_bytes)
            status = "[green]✓ OK" if kpi.succeeded else "[red]✗ FAILED"

            table.add_row(
                kpi.app_name[:22], str(kpi.job_id), dur, str(kpi.num_tasks),
                inp, shuf,
                f"[{gc_style}]{gc_pct}[/]",
                f"[{skew_style}]{skew}[/]",
                spill, status,
            )
        console.print(table)

    @staticmethod
    def _print_anomalies_table(anomalies: list[Anomaly]) -> None:
        if not anomalies:
            console.print("[green]No anomalies detected 🎉")
            return

        table = Table(
            title=f"🚨 Detected Anomalies ({len(anomalies)})",
            box=box.ROUNDED,
            show_lines=True,
            header_style="bold bright_red",
        )
        table.add_column("Severity", no_wrap=True)
        table.add_column("App ID", no_wrap=True, max_width=20)
        table.add_column("Job", justify="right")
        table.add_column("Metric")
        table.add_column("Value", justify="right")
        table.add_column("Description", max_width=50)

        for a in anomalies:
            style = _SEVERITY_STYLE.get(a.severity, "")
            table.add_row(
                f"[{style}]{a.severity.value}[/]",
                a.app_id[-20:],
                str(a.job_id),
                a.metric_name,
                f"{a.observed_value:.3f}",
                a.description[:100],
            )
        console.print(table)

    @staticmethod
    def _print_recommendations(recommendations) -> None:
        for rec in recommendations:
            source_label = "🤖 LLM" if rec.source == "llm" else "📏 Rule-Based"
            console.print(Panel(
                rec.text,
                title=f"[bold yellow]{source_label} Recommendations – {rec.app_id[-20:]}",
                border_style="yellow",
                padding=(1, 2),
            ))

    @staticmethod
    def _print_chart_paths(paths: list[Path]) -> None:
        if not paths:
            return
        console.print("\n[bold blue]📈 Charts saved:")
        for p in paths:
            console.print(f"   [dim]→[/] {p}")


# ─── Utility ──────────────────────────────────────────────────────────────────

def _fmt_bytes(b: int) -> str:
    if b == 0:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if b < 1024:
            return f"{b:.1f}{unit}"
        b /= 1024
    return f"{b:.1f}PB"
