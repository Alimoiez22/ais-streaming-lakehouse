"""Turn the configuration of one run into the parameters of the Flink and the Spark job.

Both engines get their constants from the same dictionary, so they cannot drift apart.
"""

from __future__ import annotations

import json
from pathlib import Path
from string import Template
from typing import Any

from aisbench.config import Config

WORKLOADS = ["w1", "w2", "w3"]


def job_params(cfg: Config, run_id: str, engine: str, topic: str, watermark: str) -> dict[str, Any]:
    """Parameters shared by both engines for one run."""
    w = cfg.workloads
    v = cfg.validity
    eng = cfg.raw["engine"]
    return {
        "run_id": run_id,
        "engine": engine,
        "topic": topic,
        "bootstrap": cfg.raw["kafka"]["bootstrap"],
        "parallelism": int(eng["parallelism"]),
        "commit_interval_s": int(eng["commit_interval_s"]),
        "idle_timeout_s": int(eng["idle_timeout_s"]),
        "watermark_s": cfg.watermark_s(watermark),
        "dedupe_window_s": w["dedupe_window_s"],
        "tumble_window_s": w["tumble_window_s"],
        "session_gap_s": w["session_gap_s"],
        "mobile_types": list(v["mobile_types"]),
        "mmsi_min": int(v["mmsi_min"]),
        "mmsi_max": int(v["mmsi_max"]),
        "lat_min": float(v["lat_min"]),
        "lat_max": float(v["lat_max"]),
        "lon_min": float(v["lon_min"]),
        "lon_max": float(v["lon_max"]),
        "out_dir": f"/lake/out/{run_id}",
        "checkpoint_dir": f"/lake/_checkpoints/spark/{run_id}",
        "workloads": WORKLOADS,
    }


def interval_sql(seconds: int) -> str:
    """A Flink SQL interval literal for a whole number of seconds (below 100 hours)."""
    h, rest = divmod(int(seconds), 3600)
    m, s = divmod(rest, 60)
    return f"INTERVAL '{h}:{m:02d}:{s:02d}' HOUR TO SECOND"


def render_flink_sql(template: str, p: dict[str, Any]) -> str:
    """Fill the Flink SQL template."""
    values = dict(p)
    for name in ("watermark", "dedupe_window", "tumble_window", "session_gap"):
        values[f"{name}_interval"] = interval_sql(p[f"{name}_s"])
    values["mobile_types"] = ", ".join("'" + t.replace("'", "''") + "'" for t in p["mobile_types"])
    values["tumble_window_ms"] = p["tumble_window_s"] * 1000
    values["session_gap_ms"] = p["session_gap_s"] * 1000
    return Template(template).substitute(values)


def write_job_files(p: dict[str, Any], template_path: Path, jobs_dir: Path) -> tuple[Path, Path]:
    """Write `<run_id>.sql` (Flink) and `<run_id>.json` (Spark, also the run's parameter record)."""
    jobs_dir.mkdir(parents=True, exist_ok=True)
    sql_path = jobs_dir / f"{p['run_id']}.sql"
    json_path = jobs_dir / f"{p['run_id']}.json"
    sql_path.write_text(render_flink_sql(template_path.read_text(encoding="utf-8"), p))
    json_path.write_text(json.dumps(p, indent=2) + "\n")
    return sql_path, json_path
