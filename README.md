# AIS Streaming Lakehouse

**[Project report (PDF)](report/Project_Report.pdf)** · [read it on GitHub](report/Project_Report.md)

[![CI](https://github.com/Alimoiez22/ais-streaming-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Alimoiez22/ais-streaming-lakehouse/actions/workflows/ci.yml)

**Apache Flink and Spark Structured Streaming on late, out-of-order and duplicated ship
positions, with every output row checked against an exact DuckDB ground truth.**

The same recorded stream of real AIS messages is replayed through Kafka into each engine under
equal CPU and memory limits. Both engines clean and dedupe the messages, aggregate them in
5-minute windows per vessel and cut them into trips, and write Parquet. A comparator then reads
only the files each engine has committed and counts, key by key, which rows equal the truth,
which differ, which are missing and which are duplicated.

This is a small single-machine study, not a new benchmark and not a cluster result. It follows
the method of Karimov et al. (2018) for latency and adds what that work does not measure:
correctness against a ground truth while disorder and watermark delay are varied. See
[docs/RESEARCH.md](docs/RESEARCH.md) for the prior work and
[docs/LIMITATIONS.md](docs/LIMITATIONS.md) before using any number.

## Research questions

| | Question | Where it is answered |
|---|---|---|
| RQ1 | How far are each engine's event-time results from the exact truth? | summary.md, "correctness" |
| RQ2 | How many late messages are left out as the watermark delay grows, and is the curve the same in both engines? | figure 2 |
| RQ3 | How long until a result is visible in committed Parquet, and how does that change with the input rate? | figures 3 and 4 |
| RQ4 | After the engine is killed, is output lost or duplicated, and how long is the gap? | summary.md, "failure runs" |
| RQ5 | How much CPU and memory does each engine use under the same limits? | figure 5 |

## Data

Danish Maritime Authority (DMA) historical AIS data, daily file of 26 October 2026: the same
file as my [AIS mobility data warehouse](https://github.com/Alimoiez22/ais-mobility-warehouse),
pinned by SHA-256. Each run replays the two hours from 06:00 to 08:00 UTC. The raw file is not
in this repository; `make data` reads it from the folder named in `.env`.

Contains data from the Danish Maritime Authority (<https://www.dma.dk/safety-at-sea/navigational-information/ais-data>).

## Workloads

| | What | Engine feature used |
|---|---|---|
| W1 | Clean and dedupe: validity rules of the warehouse project, then one row per vessel and timestamp | 60-second tumbling window, first row by message id |
| W2 | Per vessel and 5 minutes: message count, sum and maximum of speed | tumbling window aggregate |
| W3 | Trips: a new trip after more than 30 minutes of silence | session window |

Exact definitions, including boundary cases, are in [docs/WORKLOADS.md](docs/WORKLOADS.md).
A fourth workload from the plan (geofence enter and exit events) is not built; see
[docs/DECISIONS.md](docs/DECISIONS.md), ADR-006.

## How it works

```
DMA CSV -> 2-hour slice -> recorded stream (seeded delays + duplicates) -> Kafka
        -> Flink SQL  or  PySpark Structured Streaming -> Parquet (hourly partitions)
        -> DuckDB: ground truth over the recorded stream, compared with committed files
```

- **Recorded stream.** Delays and duplicate copies are drawn once with a fixed seed and stored,
  so both engines and the truth read identical input.
- **Open-loop replay.** Each message has a scheduled send time. Latency is measured from that
  time, so a slow engine cannot hide its delay.
- **Fairness in code.** 2.5 CPUs and 3072 MB per engine, parallelism 2, the same commit
  interval. `aisbench check-fairness` reads the Compose file and the runner refuses to start
  if the engines are not equal.
- **Commit-aware reading.** Flink's in-progress files and Spark files that are not in its
  metadata log are never read.

More in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Results

<!-- RESULTS:START -->
72 runs (54 main matrix, 12 input rate, 6 kill and recover), started between 2026-12-01T22:57:45Z and 2026-12-02T07:44:44Z, all on one laptop. Every cell is the median of three repetitions. Full tables: [experiments/results/summary.md](experiments/results/summary.md).

**Rows exactly equal to the ground truth (%), replay at 20 times real time**

| disorder | watermark delay | W1 Flink | W1 Spark | W2 Flink | W2 Spark | W3 Flink | W3 Spark |
|---|---|---|---|---|---|---|---|
| none | 10 s | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 |
| none | 60 s | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 |
| none | 300 s | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 |
| moderate | 10 s | 97.21 | 99.97 | 85.91 | 99.75 | 99.96 | 100.00 |
| moderate | 60 s | 99.48 | 99.99 | 96.74 | 99.98 | 100.00 | 100.00 |
| moderate | 300 s | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 | 100.00 |
| heavy | 10 s | 78.97 | 93.82 | 43.02 | 64.19 | 99.75 | 100.00 |
| heavy | 60 s | 86.25 | 95.81 | 49.93 | 71.02 | 99.87 | 100.00 |
| heavy | 300 s | 98.20 | 99.45 | 83.69 | 93.42 | 100.00 | 100.00 |

![Correctness against the watermark delay](docs/figures/correctness_vs_watermark.png)

**Valid messages left out of the 5-minute windows (%).** The model column is what one watermark over the whole stream would leave out.

| disorder | watermark delay | Flink | Spark | single-watermark model |
|---|---|---|---|---|
| moderate | 10 s | 0.70 | 0.01 | 0.74 |
| moderate | 60 s | 0.14 | 0.00 | 0.14 |
| moderate | 300 s | 0.00 | 0.00 | 0.00 |
| heavy | 10 s | 9.85 | 2.87 | 10.01 |
| heavy | 60 s | 6.53 | 1.94 | 6.64 |
| heavy | 300 s | 0.85 | 0.29 | 0.86 |

![Late messages](docs/figures/late_messages.png)

**Seconds until a result is visible in committed Parquet, counted from the moment its window could close (moderate disorder, 60 s watermark)**

| replay speed | input (msgs/s) | workload | Flink p50 | Flink p99 | Spark p50 | Spark p99 |
|---|---|---|---|---|---|---|
| x20 | 3,744 | W1 dedupe | 2.7 | 4.9 | 9.2 | 12.2 |
| x20 | 3,744 | W2 5-min windows | 2.6 | 2.7 | 9.2 | 10.3 |
| x20 | 3,744 | W3 trips | 2.6 | 5.1 | 8.7 | 11.3 |
| x60 | 11,231 | W1 dedupe | 3.0 | 5.1 | 10.5 | 16.0 |
| x60 | 11,231 | W2 5-min windows | 2.2 | 2.3 | 9.2 | 15.4 |
| x60 | 11,231 | W3 trips | 3.0 | 5.3 | 11.0 | 14.1 |
| x180 | 33,692 | W1 dedupe | 4.3 | 10.2 | 36.6 | 47.9 |
| x180 | 33,692 | W2 5-min windows | 4.1 | 9.0 | 38.7 | 48.7 |
| x180 | 33,692 | W3 trips | 3.4 | 7.0 | 39.9 | 48.4 |

![Latency distribution](docs/figures/latency_cdf.png)

![Latency against input rate](docs/figures/latency_vs_rate.png)

**Kill and recover (one kill at half of the replay; moderate disorder, 60 s watermark)**

| run | killed | gap between commits (s) | duplicated rows (W1, W2, W3) | W1 exact (%) | W2 exact (%) | W3 exact (%) |
|---|---|---|---|---|---|---|
| Flink 1 | ais-flink-tm | 23.5 | 0, 0, 0 | 99.49 | 96.86 | 100.00 |
| Spark 1 | ais-spark | 18.0 | 0, 0, 0 | 99.99 | 99.98 | 100.00 |
| Flink 2 | ais-flink-tm | 19.5 | 0, 0, 0 | 99.50 | 96.87 | 100.00 |
| Spark 2 | ais-spark | 18.6 | 0, 0, 0 | 99.99 | 99.98 | 100.00 |
| Flink 3 | ais-flink-tm | 29.8 | 0, 0, 0 | 99.50 | 96.88 | 100.00 |
| Spark 3 | ais-spark | 17.2 | 0, 0, 0 | 99.99 | 99.87 | 100.00 |

The same cell without a kill (median of three runs): Flink W1 99.48, W2 96.74; Spark W1 99.99, W2 99.98.

**Resources under the same limit of 2.5 CPUs and 3072 MB (median run)**

| replay speed | engine | CPU mean (% of one core) | memory maximum (MiB) |
|---|---|---|---|
| x20 | Flink | 26 | 1315 |
| x20 | Spark | 76 | 1877 |
| x60 | Flink | 45 | 1214 |
| x60 | Spark | 140 | 2150 |
| x180 | Flink | 122 | 1420 |
| x180 | Spark | 136 | 1614 |

![Resources](docs/figures/resources.png)
<!-- RESULTS:END -->

Notes for reading the tables:

- **Known comparator defect in these runs.** In all 72 runs the ground truth for W1 was wrong
  for 19 of 777,330 rows (a NULL speed or course of the first report was replaced by the value
  of a second report with the same vessel and timestamp). Those 19 rows are counted as
  mismatches for both engines in every run, so "100.00" for W1 means "all but those 19". The
  defect was found after the runs, fixed, and covered by a test; the tables were not
  recomputed. Details: [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md), "Known issues".
- **Spark leaves out fewer late messages than Flink at the same watermark delay.** Flink
  follows the single-watermark model closely. Spark moves its watermark only between
  micro-batches, and at 20 times real time one 5-second batch spans 100 seconds of event time,
  so its windows stay open longer. This is an effect of the time compression used here
  (see [docs/LIMITATIONS.md](docs/LIMITATIONS.md)) as much as of the engine.
- A window that is short of one late message counts as a wrong row, which is why the W2
  shares fall much faster than the share of messages left out.
- At 180 times real time the replay lasts 41 seconds and Spark reported batches that took
  longer than the 5-second trigger; the latency there is a backlog, not a steady state.
- All of this is one machine, one 2-hour slice, default settings.

## Tools and why they were chosen

| Tool | What it does here | Why this one |
|---|---|---|
| Apache Kafka 4.4 | Carries the replayed ship messages | Both engines read the same topic |
| Apache Flink 2.2.1 (SQL) | First engine under test | Not the newest 2.3, because it had no Kafka SQL connector yet (ADR-001) |
| Spark 4.3.0 Structured Streaming (PySpark) | Second engine under test | The most common alternative, based on small batches |
| DuckDB | Computes the exact right answer and compares every row | One process, no server, fast on Parquet |
| Parquet | Output of both engines | The comparison can read both in the same way |
| Docker Compose | Runs everything with equal CPU and memory | Images are pinned by digest, and code checks that the limits match |
| pytest, ruff, mypy, GitHub Actions | Tests and CI | Run on every push |

## Build steps

1. **Record one stream.** Take two hours of real ship data and add delays and duplicates from a fixed seed, so both engines get the same input.
2. **Compute the truth** with DuckDB before running any engine.
3. **Write the same three jobs twice,** in Flink SQL and in PySpark.
4. **Replay at scheduled times,** so a slow engine cannot hide its delay.
5. **Compare row by row:** exact, different, missing or duplicated.
6. **Vary one thing at a time:** disorder, watermark delay, input rate, and a kill in the middle of a run.

## Problems found and how they were solved

| Problem | How it showed up | What fixed it |
|---|---|---|
| The "truth" was wrong for 19 rows | Of 777,330 rows, 19 counted as errors for both engines. DuckDB's `arg_min` skips empty values, so it took a later report's value | Switched to `arg_min_null`, with a test that fails on the old code. The stored runs could not be recomputed, so the error is stated next to the results |
| Spark never finished its last windows | The end marker was an invalid message. Spark filters bad rows before it moves its clock, and Flink after | The marker is now a valid message with a reserved ship number (ADR-007) |
| The full plan needed about 8 days of machine time | 648 runs of 15 minutes | All three jobs run together on a 2-hour slice, which made 72 runs (ADR-005) |
| Reading half-written files | An engine's unfinished output would look like wrong answers | Only files that the engine has committed are read |
| Latency that hides delays | If a slow engine slows the sender, its delay disappears from the numbers | Latency counts from when each message should have been sent |
| A job that could not be fair | Zone entry and exit needs hand-written state in Spark but not in Flink, so it would not be the same logic | Left out, and stated as a limitation (ADR-006) |

## Reproduce

Requirements: Docker with at least 6 GB for the Docker VM, [uv](https://docs.astral.sh/uv/),
GNU make. About 5 GB of disk for the images.

```
make setup        # build images, install the Python environment, check fairness
make test         # lint, type check, unit tests (no Docker needed)
make demo         # both engines on a synthetic fixture, compared with the truth (about 15 min)
```

With the DMA file (`aisdk-2026-10-26.csv`) in the folder named by `AIS_INPUT_DIR` in `.env`:

```
make data         # cut the slice, build the three recorded streams
make experiment   # main matrix, 54 runs of about 9 minutes each
make rate         # input-rate runs
make failure      # kill-and-recover runs
make results      # tables, summary.md and figures
uv run python scripts/readme_results.py   # copy the headline tables into this README
```

Runs that already have a `run.json` are skipped, so the matrix can be stopped and resumed.

## Tests

- Unit tests without Docker: the recorded stream (determinism, shares, caps), the DuckDB
  truth against a second implementation in plain Python, the comparator on hand-made sinks
  (missing, extra, wrong and duplicated rows; uncommitted files), job rendering, fairness rules.
- An integration test in CI: both engines run the synthetic fixture and every workload must
  equal the truth exactly.

## Repository guide

| Path | Content |
|---|---|
| `config/experiments.yaml` | every parameter of the study |
| `flink_jobs/`, `spark_jobs/` | the two implementations of W1 to W3 |
| `src/aisbench/` | replay, truth, comparator, runner, aggregation, figures |
| `experiments/results/` | one folder per run, aggregated tables, `summary.md` |
| `docs/RESEARCH.md` | research brief with verified references |
| `docs/DECISIONS.md` | decision records (ADR-001 to ADR-010) |
| `docs/WORKLOADS.md`, `docs/EXPERIMENTS.md` | exact definitions and the experiment protocol |
| `docs/LIMITATIONS.md` | what the results do not show |
| `scripts/` | README results block, cross-check against the warehouse project |

## Prior work this builds on

- Akidau et al., *The Dataflow Model*, PVLDB 2015: event time, watermarks, triggers.
- Karimov et al., *Benchmarking Distributed Stream Data Processing Systems*, ICDE 2018:
  driver separated from the system under test, event-time latency, warm-up.
- Armbrust et al., *Structured Streaming*, SIGMOD 2018; Carbone et al., *State Management in
  Apache Flink*, PVLDB 2017: the two engines' consistency models.
- My own warehouse project for the cleaning rules and the trip gap.

Full references: [docs/references.bib](docs/references.bib).

## How this was built

I built this project with Claude Code (an AI coding assistant). The research brief was written
on 21 November 2026; the code, the tests and the experiments were produced on 2 December 2026,
largely by the assistant working from my project brief, and the commit history shows those real
dates. I reviewed ADR-001 to ADR-004. The assistant proposed the rest of `docs/DECISIONS.md`,
and I accepted those as a batch on 9 December 2026 without an item-by-item review. Every number in the results tables of this README is copied by
`scripts/readme_results.py` from files that the code produced. The interpretation of the
results is mine to write; `docs/REPORT_OUTLINE.md` lists the questions it has to answer.

## Licence

Code: MIT. The AIS data belongs to the Danish Maritime Authority and is not redistributed here.
