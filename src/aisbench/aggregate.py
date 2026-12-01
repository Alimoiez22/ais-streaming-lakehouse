"""Collect all run folders into flat CSV tables and a generated Markdown summary.

Every number in README.md and docs/ is copied from a file written here. Nothing is typed in
by hand.
"""

from __future__ import annotations

import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

RUNS = Path("experiments/results/runs")
OUT = Path("experiments/results")
ENGINE_CONTAINERS = {"flink": ["ais-flink-jm", "ais-flink-tm"], "spark": ["ais-spark"]}
ORDER = {"none": 0, "moderate": 1, "heavy": 2, "small": 0, "medium": 1, "large": 2}


def load_runs() -> list[dict[str, Any]]:
    """All finished runs, oldest first."""
    runs = [json.loads(p.read_text()) for p in sorted(RUNS.glob("*/run.json"))]
    return sorted(runs, key=lambda r: r["started_utc"])


def _num(x: Any) -> float | None:
    if x in (None, ""):
        return None
    return float(x)


def run_row(r: dict[str, Any]) -> dict[str, Any]:
    """One flat row per run: parameters, input rate, resources, provenance."""
    res = r.get("resources") or {}
    eng = [res[c] for c in ENGINE_CONTAINERS[r["engine"]] if c in res]
    rep = r.get("engine_report") or {}
    fail = r.get("failure") or {}
    return {
        "run_id": r["run_id"], "set": r["matrix_set"], "engine": r["engine"],
        "disorder": r["disorder"], "watermark": r["watermark"],
        "watermark_s": r["correctness"][0]["watermark_s"], "speed": r["speed"], "rep": r["rep"],
        "messages": r["produce"]["messages"],
        "input_rate_msgs_per_s": round(r["produce"]["mean_rate_msgs_per_s"], 1),
        "replay_length_s": round(r["produce"]["replay_length_s"], 1),
        "producer_lag_p99_s": round(r["produce"]["producer_lag_p99_s"], 4),
        "producer_lag_max_s": round(r["produce"]["producer_lag_max_s"], 4),
        "wait_after_replay_s": r.get("wait_after_replay_s"),
        "engine_cpu_mean_percent": round(sum(e["cpu_mean_percent"] for e in eng), 1) if eng else None,
        "engine_cpu_max_percent": round(sum(e["cpu_max_percent"] for e in eng), 1) if eng else None,
        "engine_mem_max_mib": round(sum(e["mem_max_mib"] for e in eng), 1) if eng else None,
        "kafka_cpu_mean_percent": (res.get("ais-kafka") or {}).get("cpu_mean_percent"),
        "sink_w1_kib": (r.get("sink_kib") or {}).get("w1"),
        "sink_w2_kib": (r.get("sink_kib") or {}).get("w2"),
        "sink_w3_kib": (r.get("sink_kib") or {}).get("w3"),
        "flink_checkpoints_completed": (rep.get("checkpoints") or {}).get("completed"),
        "flink_checkpoints_failed": (rep.get("checkpoints") or {}).get("failed"),
        "flink_restarts_seen": rep.get("restarts_seen"),
        "spark_batches_falling_behind": rep.get("batches_falling_behind"),
        "killed": bool(fail), "kill_epoch_s": fail.get("kill_epoch_s"),
        "stream_sha256": r["stream_manifest"]["sha256"][:16],
        "config_digest": r["config_digest"], "git_commit": r["environment"]["git_commit"][:10],
        "started_utc": r["started_utc"],
    }


def correctness_rows(r: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per run and workload, with derived shares."""
    out = []
    for c in r["correctness"]:
        row: dict[str, Any] = {"run_id": r["run_id"], "set": r["matrix_set"],
                               "disorder": r["disorder"], "watermark": r["watermark"],
                               "speed": r["speed"], "rep": r["rep"], **c}
        truth_msgs, out_msgs = _num(c.get("truth_msgs")), _num(c.get("output_msgs"))
        if truth_msgs:
            row["msgs_not_counted_share"] = round(1 - (out_msgs or 0) / truth_msgs, 6)
            if _num(c.get("ideal_msgs")) is not None:
                row["ideal_msgs_not_counted_share"] = round(
                    1 - float(c["ideal_msgs"]) / truth_msgs, 6)
        out.append(row)
    return out


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    fields: list[str] = []
    for r in rows:
        fields.extend(k for k in r if k not in fields)
    with path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def median_iqr(values: list[float]) -> tuple[float, float, float]:
    """Median, first and third quartile (inclusive method; equal to min/max for 3 values)."""
    if len(values) == 1:
        return values[0], values[0], values[0]
    q = statistics.quantiles(values, n=4, method="inclusive")
    return statistics.median(values), q[0], q[2]


SUMMARY_METRICS = ["exact_share", "missing", "mismatch", "extra", "duplicate_rows",
                   "msgs_not_counted_share", "ideal_msgs_not_counted_share",
                   "latency_excess_p50_s", "latency_excess_p95_s", "latency_excess_p99_s",
                   "latency_raw_p50_s", "latency_raw_p95_s", "latency_raw_p99_s"]


def summarise(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Median and quartiles over repetitions for every cell and workload."""
    cells: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        cells[(r["set"], r["engine"], r["disorder"], r["watermark"], int(r["speed"]),
               r["workload"])].append(r)
    out = []
    for key in sorted(cells, key=lambda k: (k[0], ORDER[k[2]], ORDER[k[3]], k[4], k[5], k[1])):
        group = cells[key]
        row: dict[str, Any] = dict(zip(["set", "engine", "disorder", "watermark", "speed",
                                        "workload"], key, strict=True))
        row["watermark_s"] = group[0]["watermark_s"]
        row["runs"] = len(group)
        row["truth_rows"] = group[0]["truth_rows"]
        for m in SUMMARY_METRICS:
            vals = [v for v in (_num(g.get(m)) for g in group) if v is not None]
            if vals:
                med, q1, q3 = median_iqr(vals)
                row[f"{m}_median"], row[f"{m}_q1"], row[f"{m}_q3"] = (round(med, 6), round(q1, 6),
                                                                     round(q3, 6))
        out.append(row)
    return out


def failure_rows(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Recovery after the injected kill: gap in sink commits around the kill, and correctness."""
    out = []
    for r in runs:
        fail = r.get("failure")
        if not fail:
            continue
        watch = RUNS / r["run_id"] / "watch.csv"
        times = sorted({float(x["first_seen_epoch_s"]) for x in csv.DictReader(watch.open())})
        kill = float(fail["kill_epoch_s"])
        before = [t for t in times if t <= kill]
        after = [t for t in times if t > kill]
        row: dict[str, Any] = {
            "run_id": r["run_id"], "engine": r["engine"], "rep": r["rep"], "victim": fail["victim"],
            "last_commit_before_kill_s": round(kill - before[-1], 1) if before else None,
            "first_commit_after_kill_s": round(after[0] - kill, 1) if after else None,
            "commit_gap_s": round(after[0] - before[-1], 1) if before and after else None,
        }
        for c in r["correctness"]:
            w = c["workload"]
            for m in ("exact_share", "missing", "mismatch", "extra", "duplicate_rows",
                      "uncommitted_files"):
                row[f"{w}_{m}"] = c[m]
        out.append(row)
    return out


def md_table(rows: list[dict[str, Any]], columns: list[tuple[str, str]]) -> str:
    """A Markdown table from selected columns: (key, header)."""
    def cell(v: Any) -> str:
        if v is None or v == "":
            return "n/a"
        if isinstance(v, float):
            return f"{v:.4f}".rstrip("0").rstrip(".") if abs(v) < 100 else f"{v:.1f}"
        return str(v)

    lines = ["| " + " | ".join(h for _, h in columns) + " |",
             "|" + "|".join("---" for _ in columns) + "|"]
    for r in rows:
        lines.append("| " + " | ".join(cell(r.get(k)) for k, _ in columns) + " |")
    return "\n".join(lines)


def write_summary_md(runs: list[dict[str, Any]], run_rows: list[dict[str, Any]],
                     summary: list[dict[str, Any]], failures: list[dict[str, Any]]) -> None:
    """experiments/results/summary.md: generated tables only, no interpretation."""
    env = runs[-1]["environment"]
    parts = [
        "# Results summary", "",
        "Generated by `aisbench aggregate` from `experiments/results/runs/*/run.json`. "
        "Do not edit by hand. All results are from ONE machine, not a cluster.", "",
        f"- Runs: {len(runs)} "
        f"(first {runs[0]['started_utc']}, last {runs[-1]['started_utc']})",
        f"- Host: {env['host_os']}, {env['host_logical_cpus']} logical CPUs; Docker VM: "
        f"{env['docker_vm_cpus']} CPUs, {env['docker_vm_memory_bytes'] / 2**30:.1f} GiB",
        "- Engine limits: 2.5 CPUs and 3072 MB per engine (docker-compose.yml)",
        f"- Git commits of the runs: {', '.join(sorted({r['git_commit'] for r in run_rows}))}", "",
    ]
    cols_c = [("disorder", "disorder"), ("watermark_s", "watermark (s)"), ("workload", "workload"),
              ("engine", "engine"), ("runs", "runs"), ("truth_rows", "truth rows"),
              ("exact_share_median", "exact share"), ("missing_median", "missing"),
              ("mismatch_median", "mismatch"), ("extra_median", "extra"),
              ("duplicate_rows_median", "duplicates")]
    cols_l = [("disorder", "disorder"), ("watermark_s", "watermark (s)"), ("workload", "workload"),
              ("engine", "engine"), ("latency_excess_p50_s_median", "excess p50 (s)"),
              ("latency_excess_p95_s_median", "excess p95 (s)"),
              ("latency_excess_p99_s_median", "excess p99 (s)"),
              ("latency_raw_p50_s_median", "raw p50 (s)"), ("latency_raw_p99_s_median", "raw p99 (s)")]
    for name, title in (("main", "Main matrix"), ("rate", "Input rate"), ("failure", "Failure runs"),
                        ("smoke", "Fixture (demo)")):
        block = [s for s in summary if s["set"] == name]
        if not block:
            continue
        extra = [("speed", "speed")] if name == "rate" else []
        parts += [f"## {title}: correctness (median over repetitions)", "",
                  md_table(block, extra + cols_c), "",
                  f"## {title}: visibility latency (median over repetitions)", "",
                  "Excess = time from the moment the watermark could first close the window to the "
                  "committed row being visible. Raw = time from the intended send time of the last "
                  "message of the window.", "", md_table(block, extra + cols_l), ""]
        res = defaultdict(list)
        for r in run_rows:
            if r["set"] == name:
                res[(r["engine"], r["speed"])].append(r)
        table = []
        for (engine, speed), group in sorted(res.items(), key=lambda kv: (kv[0][1], kv[0][0])):
            def med(key: str, group: list[dict[str, Any]] = group) -> float | None:
                vals = [float(g[key]) for g in group if g.get(key) is not None]
                return round(statistics.median(vals), 1) if vals else None
            table.append({"engine": engine, "speed": speed, "runs": len(group),
                          "rate": med("input_rate_msgs_per_s"), "cpu": med("engine_cpu_mean_percent"),
                          "cpu_max": med("engine_cpu_max_percent"), "mem": med("engine_mem_max_mib"),
                          "lag": med("producer_lag_max_s"), "w1": med("sink_w1_kib"),
                          "behind": med("spark_batches_falling_behind")})
        parts += [f"## {title}: input rate and resources (median over runs)", "",
                  md_table(table, [("engine", "engine"), ("speed", "replay speed"), ("runs", "runs"),
                                   ("rate", "input (msgs/s)"), ("cpu", "CPU mean (%)"),
                                   ("cpu_max", "CPU max (%)"), ("mem", "memory max (MiB)"),
                                   ("lag", "producer lag max (s)"), ("w1", "W1 sink (KiB)"),
                                   ("behind", "Spark batches over the trigger interval")]), ""]
    if failures:
        parts += ["## Failure runs: recovery", "",
                  md_table(failures, [("run_id", "run"), ("victim", "killed"),
                                      ("commit_gap_s", "commit gap (s)"),
                                      ("first_commit_after_kill_s", "first commit after kill (s)"),
                                      ("w1_exact_share", "W1 exact"), ("w1_duplicate_rows", "W1 dup"),
                                      ("w2_exact_share", "W2 exact"), ("w2_duplicate_rows", "W2 dup"),
                                      ("w3_exact_share", "W3 exact"), ("w3_duplicate_rows", "W3 dup"),
                                      ("w1_uncommitted_files", "W1 uncommitted files")]), ""]
    (OUT / "summary.md").write_text("\n".join(parts) + "\n", encoding="utf-8")


def aggregate() -> int:
    runs = load_runs()
    if not runs:
        print("no finished runs")
        return 1
    run_rows = [run_row(r) for r in runs]
    corr = [c for r in runs for c in correctness_rows(r)]
    summary = summarise(corr)
    failures = failure_rows(runs)
    write_csv(OUT / "runs.csv", run_rows)
    write_csv(OUT / "correctness.csv", corr)
    write_csv(OUT / "summary.csv", summary)
    if failures:
        write_csv(OUT / "failure.csv", failures)
    write_summary_md(runs, run_rows, summary, failures)
    print(f"aggregated {len(runs)} runs into {OUT}")
    return 0
