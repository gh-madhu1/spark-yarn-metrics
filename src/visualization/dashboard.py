"""
Metrics Visualization Dashboard

Reads job/stage/anomaly data from SQLite and renders 4 Matplotlib charts:
  1. Job Duration Timeline (bar chart per app)
  2. GC Time Ratio per Job (bar with threshold line)
  3. Shuffle Read/Write Bytes per Stage (grouped bar)
  4. Anomaly Severity Heatmap (app × metric)

Charts are saved as PNG files to the configured CHARTS_DIR.
"""
from __future__ import annotations

import logging
from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # non-interactive backend for server environments
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd

import config as cfg
from src.storage.db import MetricsDB

logger = logging.getLogger(__name__)

_COLORS = {
    "primary": "#4F86C6",
    "secondary": "#F4A261",
    "danger": "#E76F51",
    "success": "#57CC99",
    "warning": "#FFCA3A",
    "bg": "#1A1A2E",
    "surface": "#16213E",
    "text": "#E0E0E0",
}

_SEVERITY_COLORS = {
    "CRITICAL": _COLORS["danger"],
    "WARNING": _COLORS["warning"],
    "INFO": _COLORS["primary"],
}


class Dashboard:
    """Generates and saves 4 performance charts from the metrics database."""

    def __init__(self, db: MetricsDB, output_dir: Path | None = None) -> None:
        self.db = db
        self.output_dir = output_dir or cfg.CHARTS_DIR
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._setup_style()

    # ─── Entry Point ──────────────────────────────────────────────────────────

    def generate_all(self) -> list[Path]:
        """Generate all charts and return their file paths."""
        jobs_df = pd.DataFrame(self.db.get_all_jobs())
        stages_df = pd.DataFrame(self.db.get_all_stages())
        anomalies_df = pd.DataFrame(self.db.get_all_anomalies())

        if jobs_df.empty:
            logger.warning("No job data in DB – skipping chart generation")
            return []

        paths: list[Path] = []
        paths.append(self._chart_job_duration_timeline(jobs_df))
        paths.append(self._chart_gc_ratio(jobs_df))
        if not stages_df.empty:
            paths.append(self._chart_shuffle_bytes(stages_df))
        if not anomalies_df.empty:
            paths.append(self._chart_anomaly_heatmap(jobs_df, anomalies_df))

        logger.info("Generated %d chart(s) in %s", len(paths), self.output_dir)
        return paths

    # ─── Chart 1: Job Duration Timeline ───────────────────────────────────────

    def _chart_job_duration_timeline(self, df: pd.DataFrame) -> Path:
        fig, ax = plt.subplots(figsize=(14, 6))
        self._style_axes(ax, fig)

        df = df.copy()
        df["label"] = df["app_name"].str[:20] + " #" + df["job_id"].astype(str)
        df["duration_s"] = df["duration_ms"] / 1000

        colors = [_COLORS["success"] if s else _COLORS["danger"] for s in df["succeeded"]]
        bars = ax.barh(df["label"], df["duration_s"], color=colors, edgecolor="none", height=0.6)

        for bar, val in zip(bars, df["duration_s"]):
            ax.text(
                bar.get_width() + 0.5, bar.get_y() + bar.get_height() / 2,
                f"{val:.1f}s", va="center", ha="left",
                color=_COLORS["text"], fontsize=9,
            )

        ax.set_xlabel("Duration (seconds)", color=_COLORS["text"])
        ax.set_title("🕐  Job Duration Timeline", color=_COLORS["text"], fontsize=14, pad=15)
        ax.xaxis.set_major_formatter(mticker.FormatStrFormatter("%.0fs"))

        from matplotlib.patches import Patch
        legend_elements = [
            Patch(facecolor=_COLORS["success"], label="Succeeded"),
            Patch(facecolor=_COLORS["danger"], label="Failed"),
        ]
        ax.legend(handles=legend_elements, loc="lower right",
                  facecolor=_COLORS["surface"], labelcolor=_COLORS["text"])

        path = self.output_dir / "1_job_duration_timeline.png"
        fig.savefig(path, dpi=cfg.CHART_DPI, bbox_inches="tight")
        plt.close(fig)
        logger.info("Saved: %s", path)
        return path

    # ─── Chart 2: GC Ratio per Job ────────────────────────────────────────────

    def _chart_gc_ratio(self, df: pd.DataFrame) -> Path:
        fig, ax = plt.subplots(figsize=(14, 6))
        self._style_axes(ax, fig)

        df = df.copy()
        df["label"] = df["app_name"].str[:20] + " #" + df["job_id"].astype(str)
        gc_ratio = df["gc_ratio"].fillna(0)

        bar_colors = [
            _COLORS["danger"] if v > 0.30 else
            _COLORS["warning"] if v > cfg.ANOMALY_GC_RATIO_THRESHOLD else
            _COLORS["success"]
            for v in gc_ratio
        ]

        x = np.arange(len(df))
        bars = ax.bar(x, gc_ratio * 100, color=bar_colors, width=0.6, edgecolor="none")

        # Threshold line
        ax.axhline(
            cfg.ANOMALY_GC_RATIO_THRESHOLD * 100,
            color=_COLORS["warning"], linestyle="--", linewidth=1.5,
            label=f"Threshold ({cfg.ANOMALY_GC_RATIO_THRESHOLD:.0%})",
        )
        ax.axhline(30, color=_COLORS["danger"], linestyle="--", linewidth=1.5,
                   label="Critical (30%)")

        ax.set_xticks(x)
        ax.set_xticklabels(df["label"], rotation=30, ha="right", fontsize=9,
                           color=_COLORS["text"])
        ax.set_ylabel("GC Time %", color=_COLORS["text"])
        ax.set_title("🔥  GC Time Ratio per Job", color=_COLORS["text"], fontsize=14, pad=15)
        ax.yaxis.set_major_formatter(mticker.PercentFormatter())
        ax.legend(facecolor=_COLORS["surface"], labelcolor=_COLORS["text"])

        path = self.output_dir / "2_gc_ratio_per_job.png"
        fig.savefig(path, dpi=cfg.CHART_DPI, bbox_inches="tight")
        plt.close(fig)
        return path

    # ─── Chart 3: Shuffle Bytes per Stage ────────────────────────────────────

    def _chart_shuffle_bytes(self, df: pd.DataFrame) -> Path:
        fig, ax = plt.subplots(figsize=(16, 6))
        self._style_axes(ax, fig)

        df = df.copy().head(20)  # top 20 stages
        df["label"] = "s" + df["stage_id"].astype(str) + " (" + df["app_id"].str[-4:] + ")"
        df["read_gb"] = df["total_shuffle_read_bytes"] / 1024**3
        df["write_gb"] = df["total_shuffle_write_bytes"] / 1024**3

        x = np.arange(len(df))
        w = 0.35
        ax.bar(x - w / 2, df["read_gb"], width=w, label="Shuffle Read",
               color=_COLORS["primary"], edgecolor="none")
        ax.bar(x + w / 2, df["write_gb"], width=w, label="Shuffle Write",
               color=_COLORS["secondary"], edgecolor="none")

        ax.set_xticks(x)
        ax.set_xticklabels(df["label"], rotation=30, ha="right", fontsize=9,
                           color=_COLORS["text"])
        ax.set_ylabel("Data Volume (GB)", color=_COLORS["text"])
        ax.set_title("📊  Shuffle Read/Write per Stage (Top 20)", color=_COLORS["text"],
                     fontsize=14, pad=15)
        ax.legend(facecolor=_COLORS["surface"], labelcolor=_COLORS["text"])

        path = self.output_dir / "3_shuffle_bytes_per_stage.png"
        fig.savefig(path, dpi=cfg.CHART_DPI, bbox_inches="tight")
        plt.close(fig)
        return path

    # ─── Chart 4: Anomaly Severity Heatmap ────────────────────────────────────

    def _chart_anomaly_heatmap(self, jobs_df: pd.DataFrame, anom_df: pd.DataFrame) -> Path:
        sev_map = {"CRITICAL": 3, "WARNING": 2, "INFO": 1}
        anom_df = anom_df.copy()
        anom_df["sev_num"] = anom_df["severity"].map(sev_map).fillna(0)
        anom_df["app_short"] = anom_df["app_id"].str[-13:]

        pivot = anom_df.pivot_table(
            index="metric_name", columns="app_short", values="sev_num",
            aggfunc="max", fill_value=0,
        )

        fig, ax = plt.subplots(figsize=(max(10, len(pivot.columns) * 2), max(6, len(pivot) * 0.8)))
        self._style_axes(ax, fig)

        cmap = matplotlib.colors.LinearSegmentedColormap.from_list(
            "severity", ["#1A1A2E", _COLORS["primary"], _COLORS["warning"], _COLORS["danger"]]
        )
        im = ax.imshow(pivot.values, cmap=cmap, vmin=0, vmax=3, aspect="auto")

        ax.set_xticks(range(len(pivot.columns)))
        ax.set_xticklabels(pivot.columns, rotation=30, ha="right", fontsize=9,
                           color=_COLORS["text"])
        ax.set_yticks(range(len(pivot.index)))
        ax.set_yticklabels(pivot.index, fontsize=9, color=_COLORS["text"])

        # Cell labels
        for i in range(len(pivot.index)):
            for j in range(len(pivot.columns)):
                val = pivot.values[i, j]
                label = {3: "CRIT", 2: "WARN", 1: "INFO", 0: ""}.get(int(val), "")
                if label:
                    ax.text(j, i, label, ha="center", va="center",
                            fontsize=8, fontweight="bold", color="white")

        cbar = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.04)
        cbar.set_ticks([0, 1, 2, 3])
        cbar.set_ticklabels(["None", "INFO", "WARN", "CRIT"])
        cbar.ax.yaxis.set_tick_params(color=_COLORS["text"])
        plt.setp(cbar.ax.yaxis.get_ticklabels(), color=_COLORS["text"])

        ax.set_title("🚨  Anomaly Severity Heatmap", color=_COLORS["text"], fontsize=14, pad=15)

        path = self.output_dir / "4_anomaly_severity_heatmap.png"
        fig.savefig(path, dpi=cfg.CHART_DPI, bbox_inches="tight")
        plt.close(fig)
        return path

    # ─── Style helpers ────────────────────────────────────────────────────────

    @staticmethod
    def _setup_style() -> None:
        plt.rcParams.update({
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.spines.top": False,
            "axes.spines.right": False,
        })

    @staticmethod
    def _style_axes(ax: plt.Axes, fig: plt.Figure) -> None:
        fig.patch.set_facecolor(_COLORS["bg"])
        ax.set_facecolor(_COLORS["surface"])
        for spine in ax.spines.values():
            spine.set_edgecolor("#333355")
        ax.tick_params(colors=_COLORS["text"])
        ax.xaxis.label.set_color(_COLORS["text"])
        ax.yaxis.label.set_color(_COLORS["text"])
        ax.grid(axis="y", color="#333355", linewidth=0.5, alpha=0.7)
