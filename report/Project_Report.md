# AIS Streaming Lakehouse

Apache Flink and Spark on late and duplicated data

**Ali Moiez** | Data engineering study, 2026

[Download as PDF](Project_Report.pdf) | [Repository](https://github.com/Alimoiez22/ais-streaming-lakehouse)

I replayed the same stream of real ship messages through Apache Flink and Spark Structured Streaming with equal resource limits, and checked every output row against an exact answer.

| 72 | 2.6 s | 9.2 s | 0 |
|---|---|---|---|
| experiment runs | Flink median delay* | Spark median delay* | duplicate rows after a crash |

\* Until a 5-minute window is visible: 20 times real time, moderate disorder, 60 s watermark delay.

## The problem

Streaming data arrives late, out of order and twice. A streaming engine has to decide how long to wait, called the watermark delay. Waiting less gives faster but less complete results. I measured how far from correct each engine is, and what that costs in time and resources.

## Results

**Rows exactly right in the 5-minute windows (%)**, at 20 times real time:

| Disorder | Watermark delay | Flink | Spark |
|---|---:|---:|---:|
| Moderate | 10 s | 85.91 | 99.75 |
| Moderate | 300 s | 100.00 | 100.00 |
| Heavy | 10 s | 43.02 | 64.19 |
| Heavy | 300 s | 83.69 | 93.42 |

**CPU** at the same speed: Flink used 26% of one core on average and Spark 76%.

**After a crash,** neither engine wrote duplicate rows in three tests each. Output stopped for 19.5 to 29.8 seconds in Flink and 17.2 to 18.6 seconds in Spark.

Spark moves its watermark only between batches. At 20 times real time this keeps its windows open longer, so the gap between the engines comes partly from the speed of the replay.

## Charts

![Correct rows as the watermark delay grows](../docs/figures/correctness_vs_watermark.png)

*Correct rows as the watermark delay grows*

![Delay as the input rate grows](../docs/figures/latency_vs_rate.png)

*Delay as the input rate grows*

![CPU and memory under the same limits](../docs/figures/resources.png)

*CPU and memory under the same limits*

## Data

Two hours (06:00 to 08:00 UTC) of ship data from 26 October 2026, with added delays and duplicates from a fixed seed. Contains data from the Danish Maritime Authority.

## Tools

| Tool | What it does here | Why this one |
|---|---|---|
| Apache Kafka 4.4 | Carries the replayed ship messages | Both engines read the same topic |
| Apache Flink 2.2.1 (SQL) | First engine under test | Not the newest 2.3, because it had no Kafka SQL connector yet (ADR-001) |
| Spark 4.3.0 Structured Streaming (PySpark) | Second engine under test | The most common alternative, based on small batches |
| DuckDB | Computes the exact right answer and compares every row | One process, no server, fast on Parquet |
| Parquet | Output of both engines | The comparison can read both in the same way |
| Docker Compose | Runs everything with equal CPU and memory | Images are pinned by digest, and code checks that the limits match |
| pytest, ruff, mypy, GitHub Actions | Tests and CI | Run on every push |

## How I built it

1. **Record one stream.** Take two hours of real ship data and add delays and duplicates from a fixed seed, so both engines get the same input.
2. **Compute the truth** with DuckDB before running any engine.
3. **Write the same three jobs twice,** in Flink SQL and in PySpark.
4. **Replay at scheduled times,** so a slow engine cannot hide its delay.
5. **Compare row by row:** exact, different, missing or duplicated.
6. **Vary one thing at a time:** disorder, watermark delay, input rate, and a kill in the middle of a run.

## Problems found and how they were handled

| Problem | How it showed up | What fixed it |
|---|---|---|
| The "truth" was wrong for 19 rows | Of 777,330 rows, 19 counted as errors for both engines. DuckDB's `arg_min` skips empty values, so it took a later report's value | Switched to `arg_min_null`, with a test that fails on the old code. The stored runs could not be recomputed, so the error is stated next to the results |
| Spark never finished its last windows | The end marker was an invalid message. Spark filters bad rows before it moves its clock, and Flink after | The marker is now a valid message with a reserved ship number (ADR-007) |
| The full plan needed about 8 days of machine time | 648 runs of 15 minutes | All three jobs run together on a 2-hour slice, which made 72 runs (ADR-005) |
| Reading half-written files | An engine's unfinished output would look like wrong answers | Only files that the engine has committed are read |
| Latency that hides delays | If a slow engine slows the sender, its delay disappears from the numbers | Latency counts from when each message should have been sent |
| A job that could not be fair | Zone entry and exit needs hand-written state in Spark but not in Flink, so it would not be the same logic | Left out, and stated as a limitation (ADR-006) |

## Limits

- One laptop, a two-hour slice and default settings. It is not a cluster benchmark.
- Replaying faster than real time affects Spark's late-data results.
- The exact answer was wrong for 19 of 777,330 rows in one job. It was fixed afterwards, but the stored runs were not recomputed.

## How this was built

I built this with Claude Code (an AI coding assistant). The code, tests and experiments were largely produced by the assistant from my project brief. I reviewed the first four design decisions and accepted the rest as a batch on 9 December 2026. My own interpretation of the results is still to be written.

---

Report drafted in December 2026 with an AI assistant (Claude) from this repository's documentation and result files.
