# 🔥 Spark YARN Metrics Monitor

> A production-grade POC that ingests Apache Spark event logs and YARN logs, computes performance KPIs, detects anomalies using statistical methods, persists results to SQLite, visualises metrics as charts, and generates optimization recommendations powered by an LLM (or rule-based fallback).

---

## Table of Contents

1. [Overview](#overview)
2. [How It Works – Full Workflow](#how-it-works--full-workflow)
3. [Project Structure](#project-structure)
4. [Module Descriptions](#module-descriptions)
5. [Prerequisites & Installation](#prerequisites--installation)
6. [Running Steps](#running-steps)
7. [CLI Reference](#cli-reference)
8. [LLM Configuration](#llm-configuration)
9. [Sample Data & Anomaly Scenarios](#sample-data--anomaly-scenarios)
10. [Metrics & KPIs Computed](#metrics--kpis-computed)
11. [Anomaly Detection Rules](#anomaly-detection-rules)
12. [SQLite Schema & Querying](#sqlite-schema--querying)
13. [Output Charts](#output-charts)
14. [Optimization Recommendations](#optimization-recommendations)

---

## Overview

```
Spark Event Logs  ──┐
                    ├──► Parse ──► Compute KPIs ──► Detect Anomalies ──► SQLite DB
YARN Log Files    ──┘                                                         │
                                                                              │
                                                    LLM / Rule-Based Recs ◄──┤
                                                    Matplotlib Charts      ◄──┘
                                                    Rich Console Summary   ◄──┘
```

The system works entirely from **log files** — no running cluster required. You can point it at real production logs or use the included synthetic data generator.

---

## How It Works – Full Workflow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 1 – INGEST                                                            │
│                                                                             │
│  data/spark_event_logs/*.json  ──► SparkLogParser                          │
│    • Reads NDJSON Spark listener events (line-by-line)                      │
│    • 5-pass parser: App → Executors → Stages → Tasks → Jobs                │
│    • Produces: ApplicationInfo → JobMetrics → StageMetrics → TaskMetrics   │
│                                                                             │
│  data/yarn_logs/*.log  ──► YarnLogParser                                    │
│    • Regex line-by-line parser                                              │
│    • Extracts: container allocation, GC warnings, spill events,            │
│      resource totals (MB-seconds, vcore-seconds), AM restarts              │
│    • Produces: YarnAppInfo                                                  │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 2 – COMPUTE METRICS                                                   │
│                                                                             │
│  MetricsCalculator(app_info, yarn_info)                                     │
│    • Per-job KPIs: gc_ratio, cpu_efficiency, data_skew_ratio               │
│    • Per-stage KPIs: shuffle bytes, max/median task duration, spill        │
│    • YARN enrichment: container count, peak memory, GC/spill warnings      │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 3 – DETECT ANOMALIES                                                  │
│                                                                             │
│  AnomalyDetector(all_job_kpis)                                              │
│    • Threshold checks: GC >15%, skew >3x, disk spill >0, CPU <30%         │
│    • Z-score checks (requires ≥3 jobs): duration, shuffle read/write       │
│    • Returns: Anomaly(severity=INFO|WARNING|CRITICAL, description, ...)    │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 4 – PERSIST TO SQLITE                                                 │
│                                                                             │
│  MetricsDB (output/metrics.db)                                              │
│    • Tables: jobs, stages, anomalies, recommendations                      │
│    • WAL mode for better write concurrency                                  │
│    • UPSERT semantics (INSERT OR REPLACE on app_id + job/stage id)        │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 5 – LLM RECOMMENDATIONS                                               │
│                                                                             │
│  LLMRecommender(jobs, anomalies)                                            │
│    • Builds a structured prompt with job metrics + anomaly context         │
│    • Calls OpenAI API  ──► if LLM_PROVIDER=openai                          │
│    • Calls local Ollama ──► if LLM_PROVIDER=ollama                         │
│    • Falls back to deterministic rule-based recs if LLM unavailable       │
│    • Stores recommendations in SQLite                                       │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 6 – VISUALISE                                                         │
│                                                                             │
│  Dashboard.generate_all()                                                   │
│    • Chart 1: Job Duration Timeline (bar chart, colour = pass/fail)        │
│    • Chart 2: GC Time Ratio per Job (with WARNING / CRITICAL thresholds)   │
│    • Chart 3: Shuffle Read/Write bytes per Stage (grouped bar)             │
│    • Chart 4: Anomaly Severity Heatmap (metrics × apps)                    │
│    • Saved as PNG to output/charts/                                         │
└──────────────────────────────┬──────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Step 7 – RICH CONSOLE SUMMARY                                              │
│                                                                             │
│  Prints to terminal:                                                        │
│    • Job Metrics table (duration, tasks, shuffle, GC%, skew, spill)       │
│    • Anomaly table (severity, metric, value, description)                  │
│    • Recommendation panels (per app, LLM or rule-based)                    │
│    • Chart file paths                                                       │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
spark-yarn-metrics/
│
├── main.py                          # CLI entry point (argparse)
├── config.py                        # Centralised config from .env
├── pyproject.toml                   # UV project: Python 3.11, all deps
├── .env.example                     # Template for environment variables
│
├── scripts/
│   └── generate_sample_data.py      # Generates 5 realistic synthetic apps
│
├── data/                            # Input log files
│   ├── spark_event_logs/            # *.json  – Spark NDJSON event logs
│   └── yarn_logs/                   # *.log   – YARN ResourceManager logs
│
├── src/                             # All source packages
│   ├── ingestion/
│   │   ├── spark_log_parser.py      # SparkLogParser → ApplicationInfo dataclass tree
│   │   └── yarn_log_parser.py       # YarnLogParser  → YarnAppInfo dataclass
│   ├── metrics/
│   │   ├── calculator.py            # MetricsCalculator → JobKPIs, StageKPIs
│   │   └── anomaly_detector.py      # AnomalyDetector  → list[Anomaly]
│   ├── storage/
│   │   └── db.py                    # MetricsDB – SQLite CRUD (4 tables)
│   ├── llm/
│   │   └── recommender.py           # LLMRecommender – OpenAI/Ollama/rule fallback
│   ├── visualization/
│   │   └── dashboard.py             # Dashboard – 4 dark-theme Matplotlib charts
│   └── monitor.py                   # SparkMonitor – orchestrates all 7 steps
│
└── output/                          # Auto-created on first run
    ├── metrics.db                   # SQLite database
    └── charts/
        ├── 1_job_duration_timeline.png
        ├── 2_gc_ratio_per_job.png
        ├── 3_shuffle_bytes_per_stage.png
        └── 4_anomaly_severity_heatmap.png
```

---

## Module Descriptions

| Module | Class | Responsibility |
|--------|-------|---------------|
| `src/ingestion/spark_log_parser.py` | `SparkLogParser` | Parses NDJSON Spark event logs into `ApplicationInfo → JobMetrics → StageMetrics → TaskMetrics` |
| `src/ingestion/yarn_log_parser.py` | `YarnLogParser` | Regex-based YARN log parser producing `YarnAppInfo` with container events, GC/spill warnings |
| `src/metrics/calculator.py` | `MetricsCalculator` | Aggregates raw dataclasses into `JobKPIs` and `StageKPIs` including GC ratio, CPU efficiency, skew ratio |
| `src/metrics/anomaly_detector.py` | `AnomalyDetector` | Dual-strategy detection: absolute thresholds + Z-score outlier checks across job population |
| `src/storage/db.py` | `MetricsDB` | SQLite persistence with WAL mode, UPSERT semantics, and query helpers |
| `src/llm/recommender.py` | `LLMRecommender` | Prompt engineering → OpenAI/Ollama call → structured `Recommendation` objects; deterministic fallback |
| `src/visualization/dashboard.py` | `Dashboard` | Dark-theme Matplotlib charts from SQLite data |
| `src/monitor.py` | `SparkMonitor` | Orchestrates all pipeline steps and renders Rich terminal output |
| `main.py` | – | `argparse` CLI: flags for log dirs, db path, chart dir, LLM provider override |
| `config.py` | – | All config from `.env`: paths, LLM settings, anomaly thresholds |

---

## Prerequisites & Installation

### Requirements

| Tool | Version | Install |
|------|---------|---------|
| [UV](https://docs.astral.sh/uv/) | latest | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| Python | 3.11+ | Managed automatically by UV |
| SQLite | built-in | Ships with Python |
| [Ollama](https://ollama.com) | any | _Optional_ – for local LLM inference |

### Install

```bash
# 1. Clone the repository
git clone <repo-url>
cd spark-yarn-metrics

# 2. Install all Python dependencies via UV
#    (creates .venv, installs 49 packages)
uv sync

# 3. Set up environment variables
cp .env.example .env
#    Open .env and set LLM_PROVIDER if desired (default: "none")
```

---

## Running Steps

### Step 1 — Generate Synthetic Sample Data

```bash
uv run scripts/generate_sample_data.py
```

This creates **5 Spark event log + YARN log pairs** in `data/`, each simulating a different anomaly:

| App | Job Name | Anomaly Injected |
|-----|----------|-----------------|
| `_0001` | ETL_Pipeline_Daily | None – healthy baseline |
| `_0002` | ML_Feature_Engineering | Data skew (one partition 10× larger) |
| `_0003` | Aggregation_Report | Shuffle spill to disk (173+ GB) |
| `_0004` | Stream_Micro_Batch | Excessive GC time (24–30% of exec time) |
| `_0005` | Historical_Backfill | None – large-scale baseline |

> **Skip this step** if you have real Spark event logs — just point `--spark-logs` at your directory.

---

### Step 2 — Run the Full Pipeline

```bash
uv run main.py
```

This automatically uses:
- `data/spark_event_logs/` for Spark logs
- `data/yarn_logs/` for YARN logs
- `output/metrics.db` for SQLite storage
- `output/charts/` for chart PNGs

**Expected terminal output:**

```
──────── 🔥 Spark Job Monitor – Starting Pipeline ────────
✓ Parsed 5 Spark application log(s)
✓ Parsed 5 YARN log(s)
✓ Computed 10 job KPI(s), 28 stage KPI(s)
✓ Detected 22 anomaly/anomalies
✓ Stored metrics in output/metrics.db
✓ Generated 5 recommendation set(s)
✓ Saved 4 chart(s) to output/charts

┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ 📊 Job Metrics Summary ━━━━━━┓
┃ App Name             │ Job │ Duration │ GC%  │ Skew  │ Disk Spill ┃
┃ Aggregation_Report   │  0  │  432.1s  │ 5.0% │ 1.56x │  173.5 GB  ┃
┃ ML_Feature_Eng...    │  0  │  618.4s  │ 5.0% │10.54x │    0.0 B   ┃
┃ Stream_Micro_Batch   │  0  │   28.3s  │27.5% │ 1.99x │    0.0 B   ┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛

┏━━━━━━━━━━━━━━━━━━ 🚨 Detected Anomalies ━━━━━━━━━━━━━━━━┓
┃ CRITICAL │ data_skew_ratio    10.54 │ Max task 10.5x longer... ┃
┃ CRITICAL │ disk_bytes_spilled 173.5 │ 173.52 GB disk spill...  ┃
┃ WARNING  │ gc_ratio           0.293 │ GC consuming 29.3%...    ┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛

╭─ 📏 Rule-Based Recommendations – Aggregation_Report ─╮
│  ⚠️  SHUFFLE SPILL TO DISK DETECTED (173.52 GB)       │
│  1. spark.executor.memory=12g                          │
│  2. spark.executor.memoryOverhead=2g                   │
│  3. spark.memory.fraction=0.8                          │
│  4. spark.sql.shuffle.partitions=1000                  │
╰────────────────────────────────────────────────────────╯

📈 Charts saved:
   → output/charts/1_job_duration_timeline.png
   → output/charts/2_gc_ratio_per_job.png
   → output/charts/3_shuffle_bytes_per_stage.png
   → output/charts/4_anomaly_severity_heatmap.png

──────── ✅  Pipeline Complete ────────
```

---

### Step 3 — Inspect the SQLite Database

```bash
# List all tables
sqlite3 output/metrics.db ".tables"
# jobs  stages  anomalies  recommendations

# View job KPIs
sqlite3 output/metrics.db \
  "SELECT app_name, job_id,
          round(duration_ms/1000.0,1) || 's' as duration,
          round(gc_ratio*100,1) || '%'        as gc_pct,
          max_data_skew_ratio                 as skew,
          round(total_disk_spilled_bytes/1073741824.0,2) || ' GB' as disk_spill
   FROM jobs ORDER BY app_name, job_id;"

# View CRITICAL anomalies
sqlite3 output/metrics.db \
  "SELECT app_id, metric_name, round(observed_value,2), description
   FROM anomalies WHERE severity='CRITICAL';"

# View recommendations
sqlite3 output/metrics.db \
  "SELECT app_id, source, substr(recommendation,1,120) FROM recommendations;"
```

---

### Step 4 — View Charts

Open the PNG files in `output/charts/`:

```bash
open output/charts/           # macOS Finder
# or
ls -lh output/charts/
```

| Chart | Description |
|-------|-------------|
| `1_job_duration_timeline.png` | Horizontal bars per job, colour = pass/fail |
| `2_gc_ratio_per_job.png` | GC% with WARNING (15%) and CRITICAL (30%) threshold lines |
| `3_shuffle_bytes_per_stage.png` | Grouped bars: shuffle read vs write per stage |
| `4_anomaly_severity_heatmap.png` | Heatmap: each cell = worst severity for (metric, app) |

---

### Step 5 — Generate the Static HTML Dashboard

```bash
uv run scripts/generate_dashboard.py
open output/dashboard.html
```

This generates a **fully self-contained** `output/dashboard.html` that works offline — all 4 charts are embedded as base64 images, no server required.

**Dashboard sections:**

| Section | What's shown |
|---------|--------------|
| **KPI Cards** | Total jobs · Critical/warning counts · Avg GC% · Max skew · Total disk spill |
| **Job Metrics Table** | Duration · Tasks · Shuffle R/W · GC% bar · Skew badge · Disk spill · Status |
| **Anomaly Table** | Severity badges · Metric · Observed value · Full description |
| **Charts** | All 4 Matplotlib PNGs embedded (no external files needed) |
| **Recommendations** | Per-app cards with 🤖 LLM or 📏 Rule-Based label and confidence badge |

---

## CLI Reference

```
uv run main.py [OPTIONS]

Options:
  --spark-logs  PATH    Spark event log directory  [default: data/spark_event_logs]
  --yarn-logs   PATH    YARN log directory         [default: data/yarn_logs]
  --no-yarn             Skip YARN log parsing
  --db          PATH    SQLite database path       [default: output/metrics.db]
  --charts-dir  PATH    Chart output directory     [default: output/charts]
  --generate-data       Re-generate synthetic sample data before running
  -v, --verbose         Enable DEBUG logging
  -h, --help            Show this help message
```

**Examples:**

```bash
# Use real production logs
uv run main.py --spark-logs /path/to/spark/history --yarn-logs /path/to/yarn/logs

# Skip YARN and use custom DB
uv run main.py --no-yarn --db /tmp/my_metrics.db

# Force re-generate sample data then run
uv run main.py --generate-data

# Debug mode
uv run main.py -v
```

---

## LLM Configuration

Set `LLM_PROVIDER` in your `.env` file (or as an environment variable):

| Provider | Setup | Quality |
|----------|-------|---------|
| `none` _(default)_ | No setup required | Rule-based, deterministic |
| `ollama` | Install [Ollama](https://ollama.com), pull a model | Good – local, free |
| `openai` | Set `OPENAI_API_KEY` | Best – GPT-4o-mini or above |

```bash
# Ollama setup
brew install ollama
ollama pull llama3.2
LLM_PROVIDER=ollama uv run main.py

# OpenAI
LLM_PROVIDER=openai OPENAI_API_KEY=sk-... uv run main.py
```

**How the LLM prompt works:**

The system sends the LLM a structured message containing:
1. Job metrics summary (duration, shuffle volumes, GC%, CPU efficiency, skew ratio)
2. All detected anomalies with severity and descriptions
3. Instructions to return root-cause analysis + 3-5 specific `spark.*` config fixes with expected improvement %

If the LLM call fails (network error, model not found, etc.), it automatically falls back to rule-based recommendations with no interruption.

---

## Sample Data & Anomaly Scenarios

`scripts/generate_sample_data.py` produces realistic NDJSON Spark event logs and YARN log files using a seeded random generator (`seed=42`). The 5 applications simulate real-world patterns:

```
App 0001 - ETL_Pipeline_Daily       Healthy: GC ~5%, skew ~1.6x, no spill
App 0002 - ML_Feature_Engineering   Skew: one partition 10.5x larger than median
App 0003 - Aggregation_Report       Disk spill: 173 GB spilled during shuffle
App 0004 - Stream_Micro_Batch       GC: 25–30% of executor time spent in GC
App 0005 - Historical_Backfill      Scale: 200 tasks/stage, 128 containers
```

---

## Metrics & KPIs Computed

### Per-Job KPIs (`JobKPIs`)

| KPI | Formula | Meaning |
|-----|---------|---------|
| `gc_ratio` | `gc_time_ms / executor_run_time_ms` | Fraction of time in GC; >15% = bad |
| `cpu_efficiency` | `cpu_time_ns / (wall_time_ms × tasks)` | How well CPUs are utilised |
| `max_data_skew_ratio` | `max(task_dur) / median(task_dur)` | How uneven the data distribution is |
| `total_shuffle_read_bytes` | Sum across all stages | Total shuffle read volume |
| `total_disk_spilled_bytes` | Sum across all tasks | Data that couldn't fit in memory |
| `yarn_containers_allocated` | Count of YARN container events | Cluster resource footprint |
| `yarn_gc_warnings` | Count of WARN lines in YARN log | GC warnings from YARN perspective |

### Per-Stage KPIs (`StageKPIs`)

| KPI | Meaning |
|-----|---------|
| `max_task_duration_ms` | Slowest task in the stage |
| `median_task_duration_ms` | Typical task duration |
| `data_skew_ratio` | `max / median` – skew in this stage |
| `total_shuffle_read/write_bytes` | Shuffle IO volume |

---

## Anomaly Detection Rules

### Threshold-Based (applied to every job)

| Check | Condition | Severity |
|-------|-----------|----------|
| GC Ratio | `gc_ratio > 0.30` | CRITICAL |
| GC Ratio | `gc_ratio > 0.15` | WARNING |
| Data Skew | `skew_ratio >= 10` | CRITICAL |
| Data Skew | `skew_ratio >= 3` | WARNING |
| Disk Spill | `disk_spill > 5 GB` | CRITICAL |
| Disk Spill | `disk_spill > 0` | WARNING |
| Memory Spill | `mem_spill > 0` | INFO |
| CPU Efficiency | `cpu_eff < 30%` (10+ tasks) | WARNING |
| AM Restarts | `am_restarts > 0` | CRITICAL |
| YARN GC Warnings | `count > 0` | WARNING |

### Z-Score-Based (requires ≥3 jobs; threshold σ=2.5)

| Metric | What it catches |
|--------|----------------|
| `duration_ms` | Abnormally slow jobs vs peers |
| `shuffle_read_bytes` | Unusual shuffle volume |
| `shuffle_write_bytes` | Unusual shuffle write |

Thresholds are configurable via `.env`:
```ini
ANOMALY_GC_RATIO_THRESHOLD=0.15
ANOMALY_SKEW_RATIO_THRESHOLD=3.0
ANOMALY_ZSCORE_THRESHOLD=2.5
```

---

## SQLite Schema & Querying

```sql
-- Jobs table: one row per (app_id, job_id)
CREATE TABLE jobs (
    app_id, app_name, job_id,
    duration_ms, num_stages, num_tasks,
    total_input_bytes, total_shuffle_read_bytes, total_shuffle_write_bytes,
    total_gc_time_ms, total_executor_run_time_ms,
    total_memory_spilled_bytes, total_disk_spilled_bytes,
    gc_ratio, cpu_efficiency, max_data_skew_ratio, succeeded,
    yarn_containers_allocated, yarn_peak_memory_mb,
    yarn_gc_warnings, yarn_spill_warnings,
    yarn_total_mb_seconds, yarn_total_vcore_seconds, am_restarts
);

-- Stages table: one row per (app_id, stage_id)
CREATE TABLE stages (
    app_id, job_id, stage_id, stage_name, duration_ms, num_tasks,
    total_input_bytes, total_shuffle_read_bytes, total_shuffle_write_bytes,
    total_gc_time_ms, max_task_duration_ms, median_task_duration_ms, data_skew_ratio
);

-- Anomalies table: one row per detected issue
CREATE TABLE anomalies (
    app_id, job_id, metric_name,
    observed_value, threshold_or_baseline, severity, description
);

-- Recommendations table: one row per recommendation
CREATE TABLE recommendations (
    app_id, job_id, source,   -- "llm" or "rule"
    recommendation, confidence
);
```

**Useful queries:**

```bash
# Jobs with worst GC
sqlite3 output/metrics.db \
  "SELECT app_name, job_id, round(gc_ratio*100,1) as gc_pct
   FROM jobs ORDER BY gc_ratio DESC LIMIT 5;"

# Stages with worst data skew
sqlite3 output/metrics.db \
  "SELECT app_id, stage_id, data_skew_ratio, num_tasks
   FROM stages ORDER BY data_skew_ratio DESC LIMIT 10;"

# All CRITICAL anomalies
sqlite3 output/metrics.db \
  "SELECT app_id, metric_name, observed_value, description
   FROM anomalies WHERE severity='CRITICAL';"

# All LLM-generated recommendations
sqlite3 output/metrics.db \
  "SELECT app_id, source, recommendation FROM recommendations WHERE source='llm';"
```

---

## Output Charts

Charts are dark-themed PNG files saved to `output/charts/` after each run:

| File | What to look for |
|------|-----------------|
| `1_job_duration_timeline.png` | Long bars = slow jobs; red = failed jobs |
| `2_gc_ratio_per_job.png` | Bars above yellow line = GC issue; red = critical |
| `3_shuffle_bytes_per_stage.png` | Tall bars = large shuffle; review joins/groupBys |
| `4_anomaly_severity_heatmap.png` | Red cells = CRITICAL issues per app and metric |

---

## Optimization Recommendations

The rule-based engine (and LLM prompt) targets four problem categories:

### 🔴 High GC Pressure
```
spark.executor.memory=8g
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:G1HeapRegionSize=16m
spark.memory.fraction=0.8
spark.executor.cores=2
```

### 🔴 Data Skew
```
spark.sql.adaptive.enabled=true
spark.sql.adaptive.skewJoin.enabled=true
spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes=256MB
spark.sql.shuffle.partitions=800
spark.sql.autoBroadcastJoinThreshold=100MB
```

### 🔴 Shuffle / Disk Spill
```
spark.executor.memory=12g
spark.executor.memoryOverhead=2g
spark.memory.fraction=0.8
spark.sql.shuffle.partitions=1000
spark.io.compression.codec=lz4
```

### 🟡 Low CPU Efficiency
```
spark.reducer.maxSizeInFlight=96m
spark.shuffle.file.buffer=1m
spark.speculation=true
```

---

## Development

```bash
# Lint
uv run ruff check .

# Format
uv run ruff format .

# Tests
uv run pytest tests/ -v --cov=src

# Regenerate data and rerun
uv run scripts/generate_sample_data.py && uv run main.py
```
