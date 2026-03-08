#!/usr/bin/env python3
"""
generate_dashboard.py

Reads metrics from SQLite and generates a fully self-contained static HTML
dashboard at output/dashboard.html.
All chart images are embedded as base64 so the file is portable.
The dashboard is opened automatically in your default browser after generation.

Usage:
    uv run scripts/generate_dashboard.py            # generate + auto-open
    uv run scripts/generate_dashboard.py --no-open  # generate only
"""
from __future__ import annotations

import argparse
import base64
import sqlite3
import sys
import webbrowser
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).parent.parent
DB_PATH = ROOT / "output" / "metrics.db"
CHARTS_DIR = ROOT / "output" / "charts"
OUTPUT_HTML = ROOT / "output" / "dashboard.html"


# ─── DB Helpers ────────────────────────────────────────────────────────────────

def query(sql: str, db: str = str(DB_PATH)) -> list[dict]:
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(sql).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def img_b64(path: Path) -> str:
    with open(path, "rb") as f:
        return base64.b64encode(f.read()).decode()


# ─── Data Gathering ────────────────────────────────────────────────────────────

def gather_data() -> dict:
    jobs = query("SELECT * FROM jobs ORDER BY app_name, job_id")
    stages = query("SELECT * FROM stages ORDER BY app_id, stage_id")
    anomalies = query(
        "SELECT * FROM anomalies ORDER BY "
        "CASE severity WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END, app_id"
    )
    recs = query("SELECT * FROM recommendations ORDER BY app_id, id")

    # Summary KPIs
    total_jobs = len(jobs)
    total_anomalies = len(anomalies)
    critical_count = sum(1 for a in anomalies if a["severity"] == "CRITICAL")
    warning_count = sum(1 for a in anomalies if a["severity"] == "WARNING")
    avg_gc = (sum(j["gc_ratio"] for j in jobs) / len(jobs) * 100) if jobs else 0
    max_skew = max((j["max_data_skew_ratio"] for j in jobs), default=0)
    total_spill_gb = sum(j["total_disk_spilled_bytes"] for j in jobs) / 1024**3

    charts: dict[str, str] = {}
    chart_files = {
        "duration": "1_job_duration_timeline.png",
        "gc": "2_gc_ratio_per_job.png",
        "shuffle": "3_shuffle_bytes_per_stage.png",
        "heatmap": "4_anomaly_severity_heatmap.png",
    }
    for key, fname in chart_files.items():
        p = CHARTS_DIR / fname
        if p.exists():
            charts[key] = img_b64(p)

    return {
        "jobs": jobs,
        "stages": stages,
        "anomalies": anomalies,
        "recommendations": recs,
        "summary": {
            "total_jobs": total_jobs,
            "total_anomalies": total_anomalies,
            "critical_count": critical_count,
            "warning_count": warning_count,
            "avg_gc_pct": round(avg_gc, 1),
            "max_skew": round(max_skew, 1),
            "total_spill_gb": round(total_spill_gb, 2),
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        },
        "charts": charts,
    }


# ─── Rendering Helpers ─────────────────────────────────────────────────────────

def fmt_bytes(b: int) -> str:
    if b == 0:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if b < 1024:
            return f"{b:.1f} {unit}"
        b /= 1024
    return f"{b:.1f} PB"


def severity_badge(sev: str) -> str:
    cls = {"CRITICAL": "badge-critical", "WARNING": "badge-warning"}.get(sev, "badge-info")
    return f'<span class="badge {cls}">{sev}</span>'


def gc_bar(ratio: float) -> str:
    pct = min(ratio * 100, 100)
    cls = "bar-danger" if pct > 30 else "bar-warning" if pct > 15 else "bar-ok"
    return (
        f'<div class="bar-wrap" title="{pct:.1f}%">'
        f'<div class="bar {cls}" style="width:{pct:.1f}%"></div>'
        f'<span>{pct:.1f}%</span></div>'
    )


def skew_badge(ratio: float) -> str:
    cls = "badge-critical" if ratio >= 10 else "badge-warning" if ratio >= 3 else "badge-ok"
    return f'<span class="badge {cls}">{ratio:.1f}×</span>'


def rec_icon(src: str) -> str:
    return "🤖" if src == "llm" else "📏"


# ─── HTML Template ─────────────────────────────────────────────────────────────

def render_html(data: dict) -> str:
    s = data["summary"]
    jobs = data["jobs"]
    anomalies = data["anomalies"]
    recs = data["recommendations"]
    charts = data["charts"]

    # ── Job rows ──────────────────────────────────────────────────────────────
    job_rows = ""
    for j in jobs:
        status = '<span class="badge badge-ok">✓ OK</span>' if j["succeeded"] else '<span class="badge badge-critical">✗ FAILED</span>'
        spill = fmt_bytes(j["total_disk_spilled_bytes"])
        spill_cls = ' class="text-danger"' if j["total_disk_spilled_bytes"] > 0 else ""
        job_rows += f"""
        <tr>
          <td><span class="app-name">{j['app_name']}</span></td>
          <td class="center">{j['job_id']}</td>
          <td class="center">{j['duration_ms']/1000:.1f}s</td>
          <td class="center">{j['num_stages']}</td>
          <td class="center">{j['num_tasks']:,}</td>
          <td class="center">{fmt_bytes(j['total_input_bytes'])}</td>
          <td class="center">{fmt_bytes(j['total_shuffle_read_bytes'])}</td>
          <td class="center">{fmt_bytes(j['total_shuffle_write_bytes'])}</td>
          <td class="center">{gc_bar(j['gc_ratio'])}</td>
          <td class="center">{skew_badge(j['max_data_skew_ratio'])}</td>
          <td class="center"{spill_cls}>{spill}</td>
          <td class="center">{j['yarn_containers_allocated']}</td>
          <td class="center">{status}</td>
        </tr>"""

    # ── Anomaly rows ──────────────────────────────────────────────────────────
    anom_rows = ""
    for a in anomalies:
        anom_rows += f"""
        <tr>
          <td class="center">{severity_badge(a['severity'])}</td>
          <td><code>{a['app_id'][-22:]}</code></td>
          <td class="center">{a['job_id']}</td>
          <td><span class="metric-name">{a['metric_name']}</span></td>
          <td class="center mono">{a['observed_value']:.3f}</td>
          <td class="desc">{a['description']}</td>
        </tr>"""

    # ── Recommendation cards ──────────────────────────────────────────────────
    rec_cards = ""
    for r in recs:
        icon = rec_icon(r["source"])
        src_label = "LLM" if r["source"] == "llm" else "Rule-Based"
        body = r["recommendation"].replace("\n", "<br>")
        conf_cls = {"high": "conf-high", "medium": "conf-mid", "low": "conf-low"}.get(r["confidence"], "conf-low")
        rec_cards += f"""
        <div class="rec-card">
          <div class="rec-header">
            <span class="rec-icon">{icon}</span>
            <span class="rec-title">{r['app_id'][-24:]}</span>
            <span class="rec-src">{src_label}</span>
            <span class="conf-badge {conf_cls}">{r['confidence'].upper()}</span>
          </div>
          <div class="rec-body">{body}</div>
        </div>"""

    # ── Chart sections ────────────────────────────────────────────────────────
    def chart_section(key: str, title: str, desc: str) -> str:
        if key not in charts:
            return f'<div class="chart-placeholder">Chart not found: {title}</div>'
        return f"""
        <div class="chart-card">
          <div class="chart-title">{title}</div>
          <div class="chart-desc">{desc}</div>
          <img src="data:image/png;base64,{charts[key]}" alt="{title}" class="chart-img"/>
        </div>"""

    chart_html = (
        chart_section("duration", "🕐 Job Duration Timeline",
                      "Bar length = job duration. Green = succeeded, Red = failed.") +
        chart_section("gc", "🔥 GC Time Ratio per Job",
                      "Yellow dashed = 15% WARNING threshold. Red dashed = 30% CRITICAL threshold.") +
        chart_section("shuffle", "📊 Shuffle Read / Write per Stage",
                      "Blue = shuffle read, Orange = shuffle write. Large bars indicate heavy shuffle operations.") +
        chart_section("heatmap", "🚨 Anomaly Severity Heatmap",
                      "Each cell = worst severity for a (metric, application) pair. Dark red = CRITICAL.")
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1.0"/>
  <title>Spark YARN Metrics Monitor</title>
  <link rel="preconnect" href="https://fonts.googleapis.com"/>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet"/>
  <style>
    /* ── Reset & Base ── */
    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}

    :root {{
      --bg:         #0d1117;
      --surface:    #161b22;
      --surface2:   #1c2330;
      --border:     #30363d;
      --text:       #e6edf3;
      --text-muted: #8b949e;
      --primary:    #4493f8;
      --success:    #3fb950;
      --warning:    #d29922;
      --danger:     #f85149;
      --info:       #79c0ff;
      --purple:     #bc8cff;
      --font:       'Inter', sans-serif;
      --mono:       'JetBrains Mono', monospace;
      --radius:     10px;
      --shadow:     0 4px 24px rgba(0,0,0,0.4);
    }}

    html {{ scroll-behavior: smooth; }}
    body  {{
      font-family: var(--font);
      background: var(--bg);
      color: var(--text);
      line-height: 1.6;
      min-height: 100vh;
    }}

    a {{ color: var(--primary); text-decoration: none; }}
    code {{ font-family: var(--mono); font-size: 0.85em; color: var(--info); }}

    /* ── Layout ── */
    .container {{ max-width: 1440px; margin: 0 auto; padding: 0 24px; }}

    /* ── Header ── */
    .header {{
      background: linear-gradient(135deg, #0d1117 0%, #161b22 40%, #1a233a 100%);
      border-bottom: 1px solid var(--border);
      padding: 32px 0 28px;
      position: sticky; top: 0; z-index: 100;
      backdrop-filter: blur(12px);
    }}
    .header-inner {{
      display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 12px;
    }}
    .header-brand {{ display: flex; align-items: center; gap: 14px; }}
    .brand-icon {{
      width: 48px; height: 48px; border-radius: 12px;
      background: linear-gradient(135deg, #f85149, #ff9500);
      display: flex; align-items: center; justify-content: center;
      font-size: 24px; box-shadow: 0 0 20px rgba(248,81,73,0.4);
    }}
    .brand-text h1 {{ font-size: 1.4rem; font-weight: 700; letter-spacing: -0.5px; }}
    .brand-text p  {{ font-size: 0.8rem; color: var(--text-muted); }}
    .header-meta  {{ font-size: 0.78rem; color: var(--text-muted); text-align: right; }}
    .generated-at {{ font-family: var(--mono); }}

    /* ── Nav ── */
    .nav {{
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      padding: 0;
    }}
    .nav-inner {{
      display: flex; gap: 0; overflow-x: auto;
    }}
    .nav a {{
      padding: 14px 20px; color: var(--text-muted); font-size: 0.85rem;
      font-weight: 500; border-bottom: 2px solid transparent;
      transition: all 0.2s; white-space: nowrap; display: flex; align-items: center; gap: 6px;
    }}
    .nav a:hover {{ color: var(--text); background: var(--surface2); }}

    /* ── Main content ── */
    .main {{ padding: 32px 0 64px; }}
    section {{ margin-bottom: 48px; }}
    .section-title {{
      font-size: 1.1rem; font-weight: 700;
      color: var(--text); margin-bottom: 20px;
      display: flex; align-items: center; gap: 10px;
      padding-bottom: 12px;
      border-bottom: 1px solid var(--border);
    }}

    /* ── KPI Cards ── */
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 16px; margin-bottom: 40px;
    }}
    .kpi-card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 20px;
      position: relative; overflow: hidden;
      transition: transform 0.2s, box-shadow 0.2s;
    }}
    .kpi-card:hover {{ transform: translateY(-2px); box-shadow: var(--shadow); }}
    .kpi-card::before {{
      content: ''; position: absolute; top: 0; left: 0; right: 0; height: 3px;
      background: var(--accent, var(--primary));
    }}
    .kpi-label {{ font-size: 0.72rem; text-transform: uppercase; letter-spacing: 1px; color: var(--text-muted); margin-bottom: 8px; }}
    .kpi-value {{ font-size: 2rem; font-weight: 700; line-height: 1; }}
    .kpi-sub   {{ font-size: 0.75rem; color: var(--text-muted); margin-top: 6px; }}
    .kpi-card.red    {{ --accent: var(--danger);  }} .kpi-card.red    .kpi-value {{ color: var(--danger); }}
    .kpi-card.yellow {{ --accent: var(--warning); }} .kpi-card.yellow .kpi-value {{ color: var(--warning); }}
    .kpi-card.green  {{ --accent: var(--success); }} .kpi-card.green  .kpi-value {{ color: var(--success); }}
    .kpi-card.blue   {{ --accent: var(--primary); }} .kpi-card.blue   .kpi-value {{ color: var(--primary); }}
    .kpi-card.purple {{ --accent: var(--purple);  }} .kpi-card.purple .kpi-value {{ color: var(--purple); }}

    /* ── Tables ── */
    .table-wrap {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      overflow-x: auto;
      box-shadow: var(--shadow);
    }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.84rem; }}
    thead th {{
      background: var(--surface2);
      padding: 12px 14px;
      text-align: left; font-weight: 600; color: var(--text-muted);
      font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.8px;
      border-bottom: 1px solid var(--border); white-space: nowrap;
    }}
    tbody tr {{ border-bottom: 1px solid var(--border); transition: background 0.15s; }}
    tbody tr:last-child {{ border-bottom: none; }}
    tbody tr:hover {{ background: var(--surface2); }}
    tbody td {{ padding: 11px 14px; vertical-align: middle; }}
    .center {{ text-align: center; }}
    .mono {{ font-family: var(--mono); }}
    .desc {{ max-width: 380px; font-size: 0.8rem; color: var(--text-muted); line-height: 1.4; }}
    .text-danger {{ color: var(--danger); font-weight: 600; }}
    .app-name {{ font-weight: 600; }}
    .metric-name {{ font-family: var(--mono); font-size: 0.8rem; color: var(--info); }}

    /* ── Badges ── */
    .badge {{
      display: inline-block; padding: 3px 9px; border-radius: 20px;
      font-size: 0.7rem; font-weight: 700; letter-spacing: 0.5px; white-space: nowrap;
    }}
    .badge-critical {{ background: rgba(248,81,73,0.2);  color: var(--danger);  border: 1px solid rgba(248,81,73,0.4); }}
    .badge-warning  {{ background: rgba(210,153,34,0.2); color: var(--warning); border: 1px solid rgba(210,153,34,0.4); }}
    .badge-info     {{ background: rgba(121,192,255,0.15); color: var(--info); border: 1px solid rgba(121,192,255,0.3); }}
    .badge-ok       {{ background: rgba(63,185,80,0.15);  color: var(--success); border: 1px solid rgba(63,185,80,0.3); }}

    /* ── GC bar ── */
    .bar-wrap {{ display: flex; align-items: center; gap: 8px; min-width: 120px; }}
    .bar {{ height: 8px; border-radius: 4px; min-width: 2px; flex-shrink: 0; }}
    .bar-ok      {{ background: var(--success); }}
    .bar-warning {{ background: var(--warning); }}
    .bar-danger  {{ background: var(--danger);  box-shadow: 0 0 6px rgba(248,81,73,0.5); }}
    .bar-wrap span {{ font-size: 0.78rem; font-family: var(--mono); color: var(--text-muted); }}

    /* ── Charts ── */
    .charts-grid {{
      display: grid; grid-template-columns: repeat(auto-fit, minmax(640px, 1fr)); gap: 24px;
    }}
    .chart-card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 24px;
      box-shadow: var(--shadow);
      transition: transform 0.2s;
    }}
    .chart-card:hover {{ transform: translateY(-2px); }}
    .chart-title {{ font-size: 1rem; font-weight: 700; margin-bottom: 6px; }}
    .chart-desc  {{ font-size: 0.78rem; color: var(--text-muted); margin-bottom: 16px; }}
    .chart-img   {{ width: 100%; border-radius: 6px; display: block; }}
    .chart-placeholder {{ background: var(--surface2); border: 1px dashed var(--border); border-radius: var(--radius); padding: 40px; text-align: center; color: var(--text-muted); }}

    /* ── Recommendations ── */
    .rec-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(520px, 1fr)); gap: 20px; }}
    .rec-card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      overflow: hidden;
      box-shadow: var(--shadow);
      transition: transform 0.2s;
    }}
    .rec-card:hover {{ transform: translateY(-2px); }}
    .rec-header {{
      background: var(--surface2);
      padding: 14px 18px;
      display: flex; align-items: center; gap: 10px; flex-wrap: wrap;
      border-bottom: 1px solid var(--border);
    }}
    .rec-icon {{ font-size: 1.2rem; }}
    .rec-title {{ font-weight: 700; font-size: 0.9rem; flex: 1; font-family: var(--mono); color: var(--info); }}
    .rec-src   {{ font-size: 0.72rem; color: var(--text-muted); background: var(--bg); border-radius: 4px; padding: 2px 8px; }}
    .conf-badge {{ font-size: 0.65rem; font-weight: 700; padding: 2px 8px; border-radius: 10px; }}
    .conf-high {{ background: rgba(63,185,80,0.2); color: var(--success); }}
    .conf-mid  {{ background: rgba(210,153,34,0.2); color: var(--warning); }}
    .conf-low  {{ background: rgba(139,148,158,0.2); color: var(--text-muted); }}
    .rec-body  {{ padding: 16px 18px; font-size: 0.82rem; line-height: 1.7; color: var(--text); font-family: var(--mono); white-space: pre-wrap; }}

    /* ── Footer ── */
    .footer {{
      border-top: 1px solid var(--border);
      padding: 20px 0;
      text-align: center;
      font-size: 0.76rem;
      color: var(--text-muted);
    }}

    /* ── Scrollbar ── */
    ::-webkit-scrollbar {{ width: 8px; height: 8px; }}
    ::-webkit-scrollbar-track {{ background: var(--bg); }}
    ::-webkit-scrollbar-thumb {{ background: var(--border); border-radius: 4px; }}
    ::-webkit-scrollbar-thumb:hover {{ background: #484f58; }}

    /* ── Responsive ── */
    @media (max-width: 900px) {{
      .charts-grid, .rec-grid {{ grid-template-columns: 1fr; }}
    }}
    @media (max-width: 600px) {{
      .kpi-grid {{ grid-template-columns: repeat(2, 1fr); }}
      .header-inner {{ flex-direction: column; align-items: flex-start; }}
    }}
  </style>
</head>
<body>

<!-- ── Header ───────────────────────────────────────────────────────────── -->
<header class="header">
  <div class="container">
    <div class="header-inner">
      <div class="header-brand">
        <div class="brand-icon">🔥</div>
        <div class="brand-text">
          <h1>Spark YARN Metrics Monitor</h1>
          <p>Performance KPIs &middot; Anomaly Detection &middot; LLM Optimization</p>
        </div>
      </div>
      <div class="header-meta">
        <div>Generated by <strong>spark-yarn-metrics</strong></div>
        <div class="generated-at">{s['generated_at']}</div>
      </div>
    </div>
  </div>
</header>

<!-- ── Navigation ────────────────────────────────────────────────────────── -->
<nav class="nav">
  <div class="container">
    <div class="nav-inner">
      <a href="#overview">📊 Overview</a>
      <a href="#jobs">⚡ Job Metrics</a>
      <a href="#anomalies">🚨 Anomalies</a>
      <a href="#charts">📈 Charts</a>
      <a href="#recommendations">💡 Recommendations</a>
    </div>
  </div>
</nav>

<!-- ── Main ──────────────────────────────────────────────────────────────── -->
<main class="main">
<div class="container">

  <!-- KPI Summary -->
  <section id="overview">
    <div class="section-title">📊 Pipeline Overview</div>
    <div class="kpi-grid">
      <div class="kpi-card blue">
        <div class="kpi-label">Total Jobs</div>
        <div class="kpi-value">{s['total_jobs']}</div>
        <div class="kpi-sub">across all applications</div>
      </div>
      <div class="kpi-card red">
        <div class="kpi-label">Critical Anomalies</div>
        <div class="kpi-value">{s['critical_count']}</div>
        <div class="kpi-sub">require immediate action</div>
      </div>
      <div class="kpi-card yellow">
        <div class="kpi-label">Warnings</div>
        <div class="kpi-value">{s['warning_count']}</div>
        <div class="kpi-sub">should be investigated</div>
      </div>
      <div class="kpi-card yellow">
        <div class="kpi-label">Avg GC Ratio</div>
        <div class="kpi-value">{s['avg_gc_pct']}%</div>
        <div class="kpi-sub">target: &lt;15%</div>
      </div>
      <div class="kpi-card red">
        <div class="kpi-label">Max Data Skew</div>
        <div class="kpi-value">{s['max_skew']}×</div>
        <div class="kpi-sub">max / median task ratio</div>
      </div>
      <div class="kpi-card red">
        <div class="kpi-label">Total Disk Spill</div>
        <div class="kpi-value">{s['total_spill_gb']:.1f}</div>
        <div class="kpi-sub">GB spilled to disk</div>
      </div>
      <div class="kpi-card purple">
        <div class="kpi-label">Total Anomalies</div>
        <div class="kpi-value">{s['total_anomalies']}</div>
        <div class="kpi-sub">detected across all jobs</div>
      </div>
    </div>
  </section>

  <!-- Job Metrics -->
  <section id="jobs">
    <div class="section-title">⚡ Job Metrics</div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>App Name</th>
            <th>Job</th>
            <th>Duration</th>
            <th>Stages</th>
            <th>Tasks</th>
            <th>Input</th>
            <th>Shuffle Read</th>
            <th>Shuffle Write</th>
            <th>GC %</th>
            <th>Skew</th>
            <th>Disk Spill</th>
            <th>Containers</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
          {job_rows}
        </tbody>
      </table>
    </div>
  </section>

  <!-- Anomalies -->
  <section id="anomalies">
    <div class="section-title">🚨 Detected Anomalies</div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Severity</th>
            <th>Application</th>
            <th>Job</th>
            <th>Metric</th>
            <th>Value</th>
            <th>Description</th>
          </tr>
        </thead>
        <tbody>
          {anom_rows}
        </tbody>
      </table>
    </div>
  </section>

  <!-- Charts -->
  <section id="charts">
    <div class="section-title">📈 Visualisations</div>
    <div class="charts-grid">
      {chart_html}
    </div>
  </section>

  <!-- Recommendations -->
  <section id="recommendations">
    <div class="section-title">💡 Optimization Recommendations</div>
    <div class="rec-grid">
      {rec_cards}
    </div>
  </section>

</div>
</main>

<!-- ── Footer ────────────────────────────────────────────────────────────── -->
<footer class="footer">
  <div class="container">
    spark-yarn-metrics &mdash; Apache Spark Job Monitor &middot; Generated {s['generated_at']}
  </div>
</footer>

</body>
</html>"""


# ─── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate a static HTML dashboard from the Spark metrics SQLite DB."
    )
    parser.add_argument(
        "--no-open",
        action="store_true",
        help="Skip auto-opening the dashboard in the browser.",
    )
    args = parser.parse_args()

    if not DB_PATH.exists():
        print(f"ERROR: Database not found at {DB_PATH}", file=sys.stderr)
        print("Run  uv run main.py  first to populate the database.", file=sys.stderr)
        sys.exit(1)

    print("Gathering data from SQLite…")
    data = gather_data()

    print("Rendering HTML dashboard…")
    html = render_html(data)

    OUTPUT_HTML.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_HTML.write_text(html, encoding="utf-8")

    s = data["summary"]
    print(f"\n✅ Dashboard generated!")
    print(f"   Jobs:       {s['total_jobs']}")
    print(f"   Anomalies:  {s['total_anomalies']}  ({s['critical_count']} critical, {s['warning_count']} warnings)")
    print(f"   Charts:     {len(data['charts'])} embedded")
    print(f"\n   → {OUTPUT_HTML}")

    if not args.no_open:
        url = OUTPUT_HTML.resolve().as_uri()
        print(f"\n🌐 Opening in browser: {url}")
        webbrowser.open(url)
    else:
        print(f"\nOpen manually with:  open {OUTPUT_HTML}")
