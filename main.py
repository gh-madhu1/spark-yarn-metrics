#!/usr/bin/env python3
"""
main.py – CLI entry point for the Spark Job Monitor.

Usage examples:
  # Run with default data directories
  uv run main.py

  # Specify custom log directories
  uv run main.py --spark-logs data/spark_event_logs --yarn-logs data/yarn_logs

  # Skip YARN log parsing
  uv run main.py --spark-logs data/spark_event_logs --no-yarn

  # Custom DB and chart output
  uv run main.py --db output/my_metrics.db --charts-dir output/my_charts
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from rich.logging import RichHandler

import config as cfg
from src.monitor import SparkMonitor


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(message)s",
        datefmt="[%X]",
        handlers=[RichHandler(rich_tracebacks=True, show_path=False)],
    )
    # Silence noisy third-party loggers
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("openai").setLevel(logging.WARNING)
    logging.getLogger("matplotlib").setLevel(logging.WARNING)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="spark-monitor",
        description="Apache Spark job monitor with LLM-powered optimization recommendations.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--spark-logs",
        type=Path,
        default=cfg.SPARK_LOGS_DIR,
        help="Directory containing Spark event log JSON files",
    )
    parser.add_argument(
        "--yarn-logs",
        type=Path,
        default=cfg.YARN_LOGS_DIR,
        help="Directory containing YARN log files",
    )
    parser.add_argument(
        "--no-yarn",
        action="store_true",
        help="Skip YARN log parsing",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=cfg.DB_PATH,
        help="SQLite database path",
    )
    parser.add_argument(
        "--charts-dir",
        type=Path,
        default=cfg.CHARTS_DIR,
        help="Output directory for charts",
    )
    parser.add_argument(
        "--generate-data",
        action="store_true",
        help="Generate sample data before running the pipeline",
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    return parser.parse_args()


def _ensure_sample_data(spark_dir: Path, yarn_dir: Path) -> None:
    """Generate sample data if the directories are empty."""
    has_spark = any(spark_dir.glob("*.json")) if spark_dir.exists() else False
    has_yarn = any(yarn_dir.glob("*.log")) if yarn_dir.exists() else False

    if not has_spark or not has_yarn:
        from rich.console import Console
        console = Console()
        console.print(
            "[yellow]⚠  No sample data found. Generating synthetic logs…[/yellow]"
        )
        import subprocess
        result = subprocess.run(
            [sys.executable, "scripts/generate_sample_data.py"],
            capture_output=False,
        )
        if result.returncode != 0:
            console.print("[red]Failed to generate sample data. Check scripts/generate_sample_data.py")
            sys.exit(1)


def main() -> None:
    args = _parse_args()
    _configure_logging(args.verbose)

    spark_dir: Path = args.spark_logs
    yarn_dir: Path | None = None if args.no_yarn else args.yarn_logs

    # Auto-generate sample data if needed
    if args.generate_data or not spark_dir.exists() or not any(spark_dir.glob("*.json")):
        _ensure_sample_data(spark_dir, yarn_dir or cfg.YARN_LOGS_DIR)

    if not spark_dir.exists():
        logging.error("Spark log directory not found: %s", spark_dir)
        sys.exit(1)

    monitor = SparkMonitor(db_path=args.db, charts_dir=args.charts_dir)
    monitor.run(spark_log_dir=spark_dir, yarn_log_dir=yarn_dir)


if __name__ == "__main__":
    main()
