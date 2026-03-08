"""
LLM Recommender

Builds a structured prompt from job KPIs + anomalies and sends it to
the configured LLM backend (OpenAI, Ollama, or rule-based fallback).

Supported LLM_PROVIDER values:
  "openai"  – calls OpenAI Chat Completions API
  "ollama"  – calls local Ollama REST API
  "none"    – deterministic rule-based recommendations only
"""
from __future__ import annotations

import logging
import textwrap
from dataclasses import dataclass

import config as cfg
from src.metrics.anomaly_detector import Anomaly, Severity
from src.metrics.calculator import JobKPIs

logger = logging.getLogger(__name__)


@dataclass
class Recommendation:
    app_id: str
    job_id: int | None
    source: str       # "llm" | "rule"
    text: str
    confidence: str   # "high" | "medium" | "low"


# ─── Recommender ───────────────────────────────────────────────────────────────

class LLMRecommender:
    """
    Generates optimization recommendations for Spark jobs.
    Tries the configured LLM first; falls back to rule-based if unavailable.
    """

    def recommend(
        self,
        jobs: list[JobKPIs],
        anomalies: list[Anomaly],
    ) -> list[Recommendation]:
        """Return a list of Recommendation objects (one per app_id)."""
        # Group by app_id
        jobs_by_app: dict[str, list[JobKPIs]] = {}
        for j in jobs:
            jobs_by_app.setdefault(j.app_id, []).append(j)

        anomalies_by_app: dict[str, list[Anomaly]] = {}
        for a in anomalies:
            anomalies_by_app.setdefault(a.app_id, []).append(a)

        recommendations: list[Recommendation] = []
        for app_id, app_jobs in jobs_by_app.items():
            app_anomalies = anomalies_by_app.get(app_id, [])
            rec = self._recommend_for_app(app_id, app_jobs, app_anomalies)
            recommendations.extend(rec)

        return recommendations

    # ─── Per-app logic ────────────────────────────────────────────────────────

    def _recommend_for_app(
        self,
        app_id: str,
        jobs: list[JobKPIs],
        anomalies: list[Anomaly],
    ) -> list[Recommendation]:
        prompt = self._build_prompt(app_id, jobs, anomalies)

        if cfg.LLM_PROVIDER == "openai":
            text = self._call_openai(prompt)
        elif cfg.LLM_PROVIDER == "ollama":
            text = self._call_ollama(prompt)
        else:
            text = None

        if text:
            return [Recommendation(
                app_id=app_id,
                job_id=None,
                source="llm",
                text=text,
                confidence="high",
            )]

        # Fallback: deterministic rule-based
        return self._rule_based(app_id, jobs, anomalies)

    # ─── Prompt Builder ───────────────────────────────────────────────────────

    @staticmethod
    def _build_prompt(app_id: str, jobs: list[JobKPIs], anomalies: list[Anomaly]) -> str:
        job_lines: list[str] = []
        for j in jobs:
            job_lines.append(
                f"- Job {j.job_id}: duration={j.duration_ms / 1000:.1f}s, "
                f"stages={j.num_stages}, tasks={j.num_tasks}, "
                f"input={j.total_input_bytes / 1024**3:.2f}GB, "
                f"shuffle_read={j.total_shuffle_read_bytes / 1024**3:.2f}GB, "
                f"shuffle_write={j.total_shuffle_write_bytes / 1024**3:.2f}GB, "
                f"gc_ratio={j.gc_ratio:.1%}, "
                f"cpu_efficiency={j.cpu_efficiency:.1%}, "
                f"skew_ratio={j.max_data_skew_ratio:.1f}x, "
                f"disk_spill={j.total_disk_spilled_bytes / 1024**2:.1f}MB, "
                f"succeeded={'yes' if j.succeeded else 'no'}"
            )

        anomaly_lines: list[str] = []
        for a in anomalies:
            anomaly_lines.append(
                f"  [{a.severity.value}] {a.metric_name}: {a.description}"
            )

        system = textwrap.dedent("""
        You are a senior Apache Spark performance engineer.
        Analyze the job metrics and anomalies below, then provide:
        1. A concise root-cause analysis (2-3 sentences)
        2. 3-5 specific, actionable Spark configuration changes or code fixes
        3. Expected performance improvement for each fix
        Format your response in clear sections. Be specific about config keys and values.
        """).strip()

        user = textwrap.dedent(f"""
        Application: {app_id}
        App Name: {jobs[0].app_name if jobs else "unknown"}

        Job Metrics:
        {chr(10).join(job_lines)}

        Detected Anomalies:
        {chr(10).join(anomaly_lines) if anomaly_lines else "None"}

        Provide optimization recommendations.
        """).strip()

        return f"{system}\n\n{user}"

    # ─── LLM Backends ─────────────────────────────────────────────────────────

    @staticmethod
    def _call_openai(prompt: str) -> str | None:
        try:
            from openai import OpenAI  # type: ignore
            client = OpenAI(api_key=cfg.OPENAI_API_KEY)
            response = client.chat.completions.create(
                model=cfg.OPENAI_MODEL,
                messages=[{"role": "user", "content": prompt}],
                temperature=0.3,
                max_tokens=1024,
            )
            return response.choices[0].message.content
        except Exception as exc:
            logger.warning("OpenAI call failed: %s – falling back to rule-based", exc)
            return None

    @staticmethod
    def _call_ollama(prompt: str) -> str | None:
        try:
            import ollama  # type: ignore
            response = ollama.chat(
                model=cfg.OLLAMA_MODEL,
                messages=[{"role": "user", "content": prompt}],
                options={"temperature": 0.3},
            )
            return response["message"]["content"]
        except Exception as exc:
            logger.warning("Ollama call failed: %s – falling back to rule-based", exc)
            return None

    # ─── Rule-Based Fallback ──────────────────────────────────────────────────

    @staticmethod
    def _rule_based(
        app_id: str,
        jobs: list[JobKPIs],
        anomalies: list[Anomaly],
    ) -> list[Recommendation]:
        """Deterministic rule-based recommendations when no LLM is available."""
        recs: list[Recommendation] = []
        metric_names = {a.metric_name for a in anomalies}
        severities = {a.severity for a in anomalies}

        # ── GC pressure ───────────────────────────────────────────────────────
        if "gc_ratio" in metric_names or "yarn_gc_warnings" in metric_names:
            max_gc_ratio = max((j.gc_ratio for j in jobs), default=0)
            text = (
                "⚠️  HIGH GC PRESSURE DETECTED\n"
                f"   Observed GC ratio: {max_gc_ratio:.1%}\n\n"
                "Recommendations:\n"
                "  1. Increase executor heap:\n"
                "       spark.executor.memory=8g  (from default 4g)\n"
                "  2. Switch to G1GC:\n"
                "       spark.executor.extraJavaOptions=-XX:+UseG1GC\n"
                "       -XX:G1HeapRegionSize=16m -XX:MaxGCPauseMillis=200\n"
                "  3. Increase memory fraction for execution:\n"
                "       spark.memory.fraction=0.8 (default 0.6)\n"
                "       spark.memory.storageFraction=0.3 (default 0.5)\n"
                "  4. Reduce executor cores to lower memory competition:\n"
                "       spark.executor.cores=2 (from 4)\n"
                "  Expected: 30-50% reduction in GC overhead."
            )
            recs.append(Recommendation(app_id=app_id, job_id=None, source="rule",
                                       text=text, confidence="high"))

        # ── Data skew ─────────────────────────────────────────────────────────
        if "data_skew_ratio" in metric_names:
            max_skew = max((j.max_data_skew_ratio for j in jobs), default=1)
            text = (
                "⚠️  DATA SKEW DETECTED\n"
                f"   Max skew ratio: {max_skew:.1f}x (max task / median task)\n\n"
                "Recommendations:\n"
                "  1. Enable Adaptive Query Execution (AQE):\n"
                "       spark.sql.adaptive.enabled=true\n"
                "       spark.sql.adaptive.skewJoin.enabled=true\n"
                "       spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes=256MB\n"
                "  2. Increase shuffle partitions to spread skewed data:\n"
                "       spark.sql.shuffle.partitions=800 (default 200)\n"
                "  3. Salt hot keys in join operations:\n"
                "       Add a random suffix (0-N) to the join key to distribute load.\n"
                "  4. Use broadcast join for smaller tables:\n"
                "       spark.sql.autoBroadcastJoinThreshold=100MB\n"
                "  Expected: stragglers eliminated, 40-60% wall-clock improvement."
            )
            recs.append(Recommendation(app_id=app_id, job_id=None, source="rule",
                                       text=text, confidence="high"))

        # ── Shuffle/disk spill ─────────────────────────────────────────────────
        if "disk_bytes_spilled" in metric_names or "yarn_spill_warnings" in metric_names:
            max_spill_gb = max(
                (j.total_disk_spilled_bytes / 1024**3 for j in jobs), default=0
            )
            text = (
                "⚠️  SHUFFLE SPILL TO DISK DETECTED\n"
                f"   Total disk spill: {max_spill_gb:.2f} GB\n\n"
                "Recommendations:\n"
                "  1. Increase executor memory:\n"
                "       spark.executor.memory=12g\n"
                "  2. Increase off-heap memory for shuffle:\n"
                "       spark.executor.memoryOverhead=2g\n"
                "  3. Tune memory fraction to give more room to execution:\n"
                "       spark.memory.fraction=0.8\n"
                "  4. Reduce partition size to keep data in memory:\n"
                "       spark.sql.shuffle.partitions=1000\n"
                "       spark.sql.files.maxPartitionBytes=64MB\n"
                "  5. Enable compression for shuffle:\n"
                "       spark.shuffle.compress=true\n"
                "       spark.io.compression.codec=lz4\n"
                "  Expected: eliminate disk spill, 20-40% speedup on shuffle-heavy jobs."
            )
            recs.append(Recommendation(app_id=app_id, job_id=None, source="rule",
                                       text=text, confidence="high"))

        # ── Low CPU efficiency ────────────────────────────────────────────────
        if "cpu_efficiency" in metric_names:
            avg_cpu_eff = (
                sum(j.cpu_efficiency for j in jobs) / len(jobs) if jobs else 0
            )
            text = (
                "⚡ LOW CPU EFFICIENCY DETECTED\n"
                f"   Average CPU efficiency: {avg_cpu_eff:.1%}\n\n"
                "Recommendations:\n"
                "  1. Review I/O bound operations – prefer columnar formats:\n"
                "       Use Parquet/ORC with predicate pushdown.\n"
                "  2. Reduce network overhead:\n"
                "       spark.reducer.maxSizeInFlight=96m\n"
                "       spark.shuffle.file.buffer=1m\n"
                "  3. Enable speculative execution for slow tasks:\n"
                "       spark.speculation=true\n"
                "       spark.speculation.multiplier=2.0\n"
                "  Expected: 15-25% CPU utilization improvement."
            )
            recs.append(Recommendation(app_id=app_id, job_id=None, source="rule",
                                       text=text, confidence="medium"))

        # ── No issues ─────────────────────────────────────────────────────────
        if not recs:
            text = (
                "✅ No critical anomalies detected.\n\n"
                "General best practices:\n"
                "  1. Enable AQE: spark.sql.adaptive.enabled=true\n"
                "  2. Use columnar storage (Parquet) with ZSTD compression.\n"
                "  3. Monitor with Spark History Server and set retention policies.\n"
                "  4. Review data partitioning strategy for optimal parallelism."
            )
            recs.append(Recommendation(app_id=app_id, job_id=None, source="rule",
                                       text=text, confidence="low"))

        return recs
