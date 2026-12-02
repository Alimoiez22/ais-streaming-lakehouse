"""Write the results block of README.md from the aggregated tables.

    uv run python scripts/readme_results.py

Reads experiments/results/{summary,runs,failure}.csv and replaces the text between the
RESULTS:START and RESULTS:END markers. No number in the block is typed by hand.
"""

from __future__ import annotations

import csv
import re
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "experiments" / "results"
NAMES = {"flink": "Flink", "spark": "Spark"}
WORK = {"w1": "W1 dedupe", "w2": "W2 5-min windows", "w3": "W3 trips"}
ENGINES = ("flink", "spark")
SPEEDS = (("main", "20"), ("rate", "60"), ("rate", "180"))


def read(name: str) -> list[dict[str, str]]:
    with (RES / name).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def pct(x: str, digits: int = 2) -> str:
    return f"{float(x) * 100:.{digits}f}"


def sec(x: str) -> str:
    return f"{float(x):.1f}"


def find(rows: list[dict[str, str]], **want: str) -> dict[str, str]:
    for r in rows:
        if all(r[k] == v for k, v in want.items()):
            return r
    raise KeyError(want)


def correctness(summary: list[dict[str, str]]) -> list[str]:
    out = ["**Rows exactly equal to the ground truth (%), replay at 20 times real time**\n",
           "| disorder | watermark delay | W1 Flink | W1 Spark | W2 Flink | W2 Spark "
           "| W3 Flink | W3 Spark |",
           "|---|---|---|---|---|---|---|---|"]
    for d in ("none", "moderate", "heavy"):
        for wm in ("10", "60", "300"):
            cells = [pct(find(summary, set="main", disorder=d, watermark_s=wm, workload=w,
                              engine=e)["exact_share_median"])
                     for w in ("w1", "w2", "w3") for e in ENGINES]
            out.append(f"| {d} | {wm} s | " + " | ".join(cells) + " |")
    out.append("\n![Correctness against the watermark delay]"
               "(docs/figures/correctness_vs_watermark.png)\n")
    return out


def late(summary: list[dict[str, str]]) -> list[str]:
    out = ["**Valid messages left out of the 5-minute windows (%).** The model column is what "
           "one watermark over the whole stream would leave out.\n",
           "| disorder | watermark delay | Flink | Spark | single-watermark model |",
           "|---|---|---|---|---|"]
    for d in ("moderate", "heavy"):
        for wm in ("10", "60", "300"):
            f, s = (find(summary, set="main", disorder=d, watermark_s=wm, workload="w2", engine=e)
                    for e in ENGINES)
            out.append(f"| {d} | {wm} s | {pct(f['msgs_not_counted_share_median'])} | "
                       f"{pct(s['msgs_not_counted_share_median'])} | "
                       f"{pct(f['ideal_msgs_not_counted_share_median'])} |")
    out.append("\n![Late messages](docs/figures/late_messages.png)\n")
    return out


def latency(summary: list[dict[str, str]], runs: list[dict[str, str]]) -> list[str]:
    out = ["**Seconds until a result is visible in committed Parquet, counted from the moment "
           "its window could close (moderate disorder, 60 s watermark)**\n",
           "| replay speed | input (msgs/s) | workload | Flink p50 | Flink p99 | Spark p50 "
           "| Spark p99 |",
           "|---|---|---|---|---|---|---|"]
    for st, speed in SPEEDS:
        rate = statistics.median(float(r["input_rate_msgs_per_s"]) for r in runs
                                 if r["set"] == st and r["speed"] == speed)
        for w in ("w1", "w2", "w3"):
            f, s = (find(summary, set=st, disorder="moderate", watermark_s="60", speed=speed,
                         workload=w, engine=e) for e in ENGINES)
            out.append(f"| x{speed} | {rate:,.0f} | {WORK[w]} | "
                       f"{sec(f['latency_excess_p50_s_median'])} | "
                       f"{sec(f['latency_excess_p99_s_median'])} | "
                       f"{sec(s['latency_excess_p50_s_median'])} | "
                       f"{sec(s['latency_excess_p99_s_median'])} |")
    out.append("\n![Latency distribution](docs/figures/latency_cdf.png)\n")
    out.append("![Latency against input rate](docs/figures/latency_vs_rate.png)\n")
    return out


def recovery(summary: list[dict[str, str]], failure: list[dict[str, str]]) -> list[str]:
    out = ["**Kill and recover (one kill at half of the replay; moderate disorder, 60 s "
           "watermark)**\n",
           "| run | killed | gap between commits (s) | duplicated rows (W1, W2, W3) "
           "| W1 exact (%) | W2 exact (%) | W3 exact (%) |",
           "|---|---|---|---|---|---|---|"]
    for r in failure:
        out.append(f"| {NAMES[r['engine']]} {r['rep']} | {r['victim']} | "
                   f"{float(r['commit_gap_s']):.1f} | {r['w1_duplicate_rows']}, "
                   f"{r['w2_duplicate_rows']}, {r['w3_duplicate_rows']} | "
                   f"{pct(r['w1_exact_share'])} | {pct(r['w2_exact_share'])} | "
                   f"{pct(r['w3_exact_share'])} |")
    base = []
    for e in ENGINES:
        w1, w2 = (find(summary, set="main", disorder="moderate", watermark_s="60", workload=w,
                       engine=e)["exact_share_median"] for w in ("w1", "w2"))
        base.append(f"{NAMES[e]} W1 {pct(w1)}, W2 {pct(w2)}")
    out.append("\nThe same cell without a kill (median of three runs): " + "; ".join(base) + ".\n")
    return out


def resources(runs: list[dict[str, str]]) -> list[str]:
    out = ["**Resources under the same limit of 2.5 CPUs and 3072 MB (median run)**\n",
           "| replay speed | engine | CPU mean (% of one core) | memory maximum (MiB) |",
           "|---|---|---|---|"]
    for st, speed in SPEEDS:
        for e in ENGINES:
            sel = [r for r in runs if r["set"] == st and r["speed"] == speed and r["engine"] == e]
            cpu = statistics.median(float(r["engine_cpu_mean_percent"]) for r in sel)
            mem = statistics.median(float(r["engine_mem_max_mib"]) for r in sel)
            out.append(f"| x{speed} | {NAMES[e]} | {cpu:.0f} | {mem:.0f} |")
    out.append("\n![Resources](docs/figures/resources.png)")
    return out


def build() -> str:
    summary, runs, failure = read("summary.csv"), read("runs.csv"), read("failure.csv")
    n = {s: sum(r["set"] == s for r in runs) for s in ("main", "rate", "failure")}
    first = min(r["started_utc"] for r in runs)
    last = max(r["started_utc"] for r in runs)
    out = [f"{len(runs)} runs ({n['main']} main matrix, {n['rate']} input rate, {n['failure']} "
           f"kill and recover), started between {first} and {last}, all on one laptop. Every "
           "cell is the median of three repetitions. Full tables: "
           "[experiments/results/summary.md](experiments/results/summary.md).\n"]
    out += correctness(summary) + late(summary) + latency(summary, runs)
    out += recovery(summary, failure) + resources(runs)
    return "\n".join(out)


def main() -> None:
    readme = ROOT / "README.md"
    text = readme.read_text(encoding="utf-8")
    block = f"<!-- RESULTS:START -->\n{build()}\n<!-- RESULTS:END -->"
    new, count = re.subn(r"<!-- RESULTS:START -->.*<!-- RESULTS:END -->", lambda _m: block, text,
                         flags=re.S)
    if count != 1:
        raise SystemExit("README.md has no RESULTS markers")
    readme.write_text(new, encoding="utf-8", newline="\n")
    print(f"README.md results block written ({len(block.splitlines())} lines)")


if __name__ == "__main__":
    main()
