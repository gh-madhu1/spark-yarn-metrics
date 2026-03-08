"""
Central configuration for the Spark Monitor system.
Loads settings from environment variables with sensible defaults.
"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# ─── Project Layout ────────────────────────────────────────────────────────────
ROOT_DIR = Path(__file__).parent
DATA_DIR = ROOT_DIR / "data"
OUTPUT_DIR = ROOT_DIR / "output"
CHARTS_DIR = OUTPUT_DIR / Path(os.getenv("CHARTS_DIR", "output/charts")).name
DB_PATH = OUTPUT_DIR / Path(os.getenv("DB_PATH", "output/metrics.db")).name

SPARK_LOGS_DIR = DATA_DIR / "spark_event_logs"
YARN_LOGS_DIR = DATA_DIR / "yarn_logs"

# ─── LLM Configuration ─────────────────────────────────────────────────────────
LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "none")  # "openai" | "ollama" | "none"
OPENAI_API_KEY: str = os.getenv("OPENAI_API_KEY", "")
OPENAI_MODEL: str = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
OLLAMA_BASE_URL: str = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
OLLAMA_MODEL: str = os.getenv("OLLAMA_MODEL", "llama3.2")

# ─── Anomaly Detection Thresholds ──────────────────────────────────────────────
ANOMALY_GC_RATIO_THRESHOLD: float = float(os.getenv("ANOMALY_GC_RATIO_THRESHOLD", "0.15"))
ANOMALY_SKEW_RATIO_THRESHOLD: float = float(os.getenv("ANOMALY_SKEW_RATIO_THRESHOLD", "3.0"))
ANOMALY_ZSCORE_THRESHOLD: float = float(os.getenv("ANOMALY_ZSCORE_THRESHOLD", "2.5"))

# ─── Visualization ─────────────────────────────────────────────────────────────
CHART_DPI: int = 150
CHART_STYLE: str = "dark_background"
