"""Figures, generated from the aggregated CSV files only.

Colour is by engine and never changes between figures: Flink blue, Spark orange. The ideal
single-watermark model is a grey dashed line. Each engine is also named in a legend, so
identity never depends on colour alone.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = Path("experiments/results")
FIGURES = Path("docs/figures")
COLOR = {"flink": "#2a78d6", "spark": "#eb6834"}
MARKER = {"flink": "o", "spark": "s"}
LABEL = {"flink": "Flink 2.2.1", "spark": "Spark 4.3.0"}
INK, MUTED, SURFACE = "#0b0b0b", "#52514e", "#fcfcfb"
WORKLOAD = {"w1": "W1 clean + dedupe", "w2": "W2 5-minute windows", "w3": "W3 trips (sessions)"}

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": "#c9c8c2", "axes.labelcolor": MUTED, "xtick.color": MUTED,
    "ytick.color": MUTED, "text.color": INK, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#e6e5e0", "grid.linewidth": 0.6, "font.size": 9,
    "axes.titlesize": 9.5, "axes.titleweight": "bold", "lines.linewidth": 2, "lines.markersize": 6,
    "legend.frameon": False,
})


def read(name: str) -> list[dict[str, Any]]:
    path = RESULTS / name
    return list(csv.DictReader(path.open())) if path.exists() else []


def f(row: dict[str, Any], key: str) -> float | None:
    v = row.get(key)
    return float(v) if v not in (None, "") else None


def series(rows: list[dict[str, Any]], x: str, y: str) -> tuple[list[float], list[float], list[float],
                                                              list[float]]:
    pts = sorted((float(r[x]), f(r, f"{y}_median"), f(r, f"{y}_q1"), f(r, f"{y}_q3")) for r in rows
                 if f(r, f"{y}_median") is not None)
    xs = [p[0] for p in pts]
    return xs, [p[1] for p in pts], [p[2] for p in pts], [p[3] for p in pts]  # type: ignore[misc]


def draw(ax: Any, rows: list[dict[str, Any]], x: str, y: str, scale: float = 1.0) -> None:
    for engine in ("flink", "spark"):
        xs, med, q1, q3 = series([r for r in rows if r["engine"] == engine], x, y)
        if not xs:
            continue
        ax.fill_between(xs, [v * scale for v in q1], [v * scale for v in q3], color=COLOR[engine],
                        alpha=0.15, linewidth=0)
        ax.plot(xs, [v * scale for v in med], color=COLOR[engine], marker=MARKER[engine],
                markeredgecolor=SURFACE, markeredgewidth=1.5, label=LABEL[engine])


def finish(fig: Any, name: str, note: str) -> None:
    fig.text(0.01, 0.005, note + " One machine, not a cluster.", fontsize=7, color=MUTED)
    FIGURES.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURES / name, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print("wrote", FIGURES / name)


def correctness_vs_watermark(summary: list[dict[str, Any]]) -> None:
    main = [r for r in summary if r["set"] == "main"]
    disorders = [d for d in ("none", "moderate", "heavy") if any(r["disorder"] == d for r in main)]
    if not main:
        return
    fig, axes = plt.subplots(3, len(disorders), figsize=(3.4 * len(disorders), 7.2), sharex=True,
                             sharey="row", squeeze=False)
    for i, w in enumerate(WORKLOAD):
        for j, d in enumerate(disorders):
            ax = axes[i][j]
            draw(ax, [r for r in main if r["workload"] == w and r["disorder"] == d],
                 "watermark_s", "exact_share", 100)
            ax.set_xscale("log")
            ax.set_xticks([10, 60, 300], labels=["10", "60", "300"])
            ax.minorticks_off()
            ax.set_title(f"{WORKLOAD[w]}, disorder: {d}")
            if j == 0:
                ax.set_ylabel("rows exactly equal to truth (%)")
            if i == 2:
                ax.set_xlabel("watermark delay (event-time s)")
    axes[0][0].legend(loc="lower right")
    fig.suptitle("Correctness against the DuckDB ground truth", x=0.01, ha="left", fontweight="bold")
    fig.tight_layout(rect=(0, 0.02, 1, 0.97))
    finish(fig, "correctness_vs_watermark.png",
           "Median of the repetitions; band = first to third quartile. Source: summary.csv.")


def late_messages(summary: list[dict[str, Any]]) -> None:
    rows = [r for r in summary if r["set"] == "main" and r["workload"] == "w2"
            and r["disorder"] != "none"]
    if not rows:
        return
    disorders = [d for d in ("moderate", "heavy") if any(r["disorder"] == d for r in rows)]
    fig, axes = plt.subplots(1, len(disorders), figsize=(4.2 * len(disorders), 3.4), sharey=True,
                             squeeze=False)
    for j, d in enumerate(disorders):
        ax = axes[0][j]
        block = [r for r in rows if r["disorder"] == d]
        draw(ax, block, "watermark_s", "msgs_not_counted_share", 100)
        xs, med, _, _ = series([r for r in block if r["engine"] == "flink"], "watermark_s",
                               "ideal_msgs_not_counted_share")
        ax.plot(xs, [v * 100 for v in med], color=MUTED, linestyle="--", linewidth=1.5,
                label="ideal single watermark (model)")
        ax.set_xscale("log")
        ax.set_xticks([10, 60, 300], labels=["10", "60", "300"])
        ax.minorticks_off()
        ax.set_title(f"disorder: {d}")
        ax.set_xlabel("watermark delay (event-time s)")
    axes[0][0].set_ylabel("valid messages not counted in W2 (%)")
    axes[0][-1].legend(loc="upper right")
    fig.suptitle("Late messages left out of the 5-minute windows", x=0.01, ha="left",
                 fontweight="bold")
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    finish(fig, "late_messages.png", "Median of the repetitions. Source: summary.csv.")


def latency_cdf(runs: list[dict[str, Any]]) -> None:
    picked = [r for r in runs if r["set"] == "main" and r["disorder"] == "moderate"
              and r["watermark"] == "medium"]
    if not picked:
        return
    fig, axes = plt.subplots(1, 2, figsize=(8.4, 3.4), sharey=True)
    for ax, w in zip(axes, ("w1", "w2"), strict=True):
        for engine in ("flink", "spark"):
            values: list[float] = []
            for r in picked:
                path = RESULTS / "runs" / r["run_id"] / f"latency_{w}.csv"
                if r["engine"] == engine and path.exists():
                    values += [float(x["excess_s"]) for x in csv.DictReader(path.open())
                               if x["closed_by_flush"] == "false"]
            if not values:
                continue
            values.sort()
            ys = [(k + 1) / len(values) for k in range(len(values))]
            ax.plot(values, ys, color=COLOR[engine], label=LABEL[engine])
        ax.set_title(WORKLOAD[w])
        ax.set_xlabel("visibility latency after the window could close (s)")
        ax.set_xlim(left=0)
    axes[0].set_ylabel("share of output rows")
    axes[0].legend(loc="lower right")
    fig.suptitle("Latency distribution (moderate disorder, 60 s watermark, all repetitions)", x=0.01,
                 ha="left", fontweight="bold")
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    finish(fig, "latency_cdf.png",
           "Rows equal to the truth and closed by the watermark. Source: runs/*/latency_w*.csv.")


def rate(summary: list[dict[str, Any]], runs: list[dict[str, Any]]) -> None:
    keep = [r for r in summary if r["disorder"] == "moderate" and r["watermark"] == "medium"
            and r["set"] in ("main", "rate") and r["workload"] == "w2"]
    if not any(r["set"] == "rate" for r in keep):
        return
    rate_of: dict[str, list[float]] = defaultdict(list)
    for r in runs:
        rate_of[r["speed"]].append(float(r["input_rate_msgs_per_s"]))
    for r in keep:
        r["rate"] = sum(rate_of[r["speed"]]) / len(rate_of[r["speed"]])
    fig, axes = plt.subplots(1, 2, figsize=(8.4, 3.4))
    draw(axes[0], keep, "rate", "latency_excess_p50_s")
    axes[0].set_title("median")
    draw(axes[1], keep, "rate", "latency_excess_p99_s")
    axes[1].set_title("99th percentile")
    for ax in axes:
        ax.set_xlabel("input rate (messages per second)")
        ax.set_ylim(bottom=0)
    axes[0].set_ylabel("W2 visibility latency after close (s)")
    axes[0].legend(loc="upper left")
    fig.suptitle("Latency against input rate (moderate disorder, 60 s watermark)", x=0.01, ha="left",
                 fontweight="bold")
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    finish(fig, "latency_vs_rate.png",
           "Median of the repetitions; band = quartiles. Source: summary.csv, runs.csv.")


def resources(runs: list[dict[str, Any]]) -> None:
    main = [r for r in runs if r["set"] == "main" and r["engine_cpu_mean_percent"] not in ("", None)]
    if not main:
        return
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.0))
    for ax, key, title, limit in ((axes[0], "engine_cpu_mean_percent", "CPU, mean (% of one core)", 250),
                                  (axes[1], "engine_mem_max_mib", "Memory, maximum (MiB)", 3072)):
        for k, engine in enumerate(("flink", "spark")):
            vals = sorted(float(r[key]) for r in main if r["engine"] == engine)
            if not vals:
                continue
            med = vals[len(vals) // 2]
            ax.bar(k, med, width=0.5, color=COLOR[engine])
            ax.plot([k, k], [vals[0], vals[-1]], color=INK, linewidth=1)
            ax.text(k, vals[-1], f" {med:.0f}", ha="center", va="bottom", color=INK)
        ax.axhline(limit, color=MUTED, linestyle="--", linewidth=1)
        ax.text(1.45, limit, "limit", color=MUTED, va="bottom", ha="right", fontsize=8)
        ax.set_xticks([0, 1], labels=[LABEL["flink"], LABEL["spark"]])
        ax.set_title(title)
        ax.grid(axis="x", visible=False)
    fig.suptitle("Resource use under equal limits (main matrix)", x=0.01, ha="left",
                 fontweight="bold")
    fig.tight_layout(rect=(0, 0.04, 1, 0.94))
    finish(fig, "resources.png", "Bar = median run, line = lowest to highest run. Source: runs.csv.")


def make_figures() -> int:
    summary, runs = read("summary.csv"), read("runs.csv")
    if not summary:
        print("no summary.csv; run `aisbench aggregate` first")
        return 1
    correctness_vs_watermark(summary)
    late_messages(summary)
    latency_cdf(runs)
    rate(summary, runs)
    resources(runs)
    return 0
