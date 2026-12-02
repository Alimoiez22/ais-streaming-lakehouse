# Experiments

What was run, how each number is defined, and what went wrong. Parameters are in
`config/experiments.yaml`; this file explains them. Results are in
`experiments/results/summary.md` (generated) and in one folder per run under
`experiments/results/runs/`.

## Input

| Item | Value |
|---|---|
| Source | DMA daily file `aisdk-2026-10-26.csv`, pinned by SHA-256 in the configuration |
| Slice | 06:00 to 08:00 UTC, 1,362,895 messages (source rows 3,877,973 to 5,240,867) |
| Valid after the cleaning rules | 777,330 distinct (vessel, timestamp) reports, 49,406 five-minute windows, 2,399 trips |
| Recorded streams | `none` 1,362,895 messages; `moderate` 1,376,537; `heavy` 1,376,627 (the extra messages are injected copies) |

Disorder is injected once, with a fixed seed, in event-time seconds (ADR-010):

| Level | Delayed messages | Delay | Copies |
|---|---|---|---|
| none | 0% | none | 0% |
| moderate | 10% | exponential, mean 30 s, cap 900 s | 1% |
| heavy | 30% | exponential, mean 120 s, cap 900 s | 1% |

## Sets of runs

| Set | Engines | Disorder | Watermark delay | Replay speed | Repetitions | Runs |
|---|---|---|---|---|---|---|
| main | Flink, Spark | none, moderate, heavy | 10, 60, 300 s | x20 | 3 | 54 |
| rate | Flink, Spark | moderate | 60 s | x60, x180 | 3 | 12 |
| failure | Flink, Spark | moderate | 60 s | x20, one kill at half of the replay | 3 | 6 |

Replay speed x20 means the two hours are sent in 6 minutes (about 3,700 messages per second);
x60 in 2 minutes (about 11,200 per second); x180 in 41 seconds (about 33,700 per second). The
order inside a set alternates the engines, so slow drift of the machine does not favour one.

All 72 runs were made between 2026-12-01 22:57 UTC and 2026-12-02 07:45 UTC (start of the last run) from git commit
`9d962f1` with one configuration digest. No run failed and none was repeated or removed.

## One run

See `docs/ARCHITECTURE.md`, "The life of one run". In short: clean volume and topic, start
the engine, start the watcher and the resource sampler, replay, wait until the sink has been
quiet for 30 seconds, compare, store `run.json`.

There is no separate warm-up phase. Each run starts a fresh engine container, and latency is
computed over all windows of the run, including the first ones.

## Measures

**Correctness** (per workload, per run). The comparator joins the committed output with the
ground truth on the workload's key and puts every key in one class:

| Class | Meaning |
|---|---|
| exact | the key is in both and every value is equal |
| mismatch | the key is in both and a value differs (for W2 typically a window that is short of a late message) |
| missing | the key is in the truth only |
| extra | the key is in the output only (for W3: a trip that was cut in two) |
| duplicate rows | output rows beyond the first for a key |

*Exact share* = exact / rows of the truth. Sums of speed are compared with a relative
tolerance of 1e-9; everything else must be identical.

**Messages left out** (W2). 1 minus (messages counted by the output / messages counted by the
truth). The *single-watermark model* is the same share computed in DuckDB for one watermark
over the whole stream in arrival order (the largest event time seen so far minus the delay).
It is a model, not an engine: both engines keep one watermark per partition and take the
minimum.

**Visibility latency.** The watcher lists the sink every 0.2 s and records when each file
becomes visible to a correct reader: for Flink when the file loses its in-progress name, for
Spark when it appears in the `_spark_metadata` log. For each output row that equals the truth:

- *raw* = commit time minus the scheduled send time of the last message of that window;
- *excess* = commit time minus the earliest time at which the watermark could have closed the
  window (the scheduled send time of the first message that moves the single-watermark model
  past the window end).

Windows that only the end-of-input marker closed (ADR-007) are left out of the excess
percentiles. Excess latency removes the waiting time that the watermark delay itself imposes and is the
number used in the README. Both are in wall-clock seconds at the replay speed of the run.

**Resources.** `docker stats` sampled on the host during the replay: mean and maximum CPU (in
percent of one core, summed over the engine's containers) and maximum memory.

**Recovery** (failure set). *Gap between commits* = first commit after the kill minus last
commit before it. Lost or repeated output is read from the correctness classes of the same
run, compared with the same cell of the main matrix.

## Cross-check against the warehouse project

`scripts/crosscheck_p1.py` compares the W1 ground truth with the cleaned table of the
[warehouse project](https://github.com/Alimoiez22/ais-mobility-warehouse) for the same two
hours (result in `experiments/results/checks/p1_crosscheck.json`):

| | Rows |
|---|---|
| Warehouse `clean.ais`, 06:00 to 08:00 | 777,323 |
| W1 ground truth | 777,330 |
| Keys in both, same source row and same position | 777,323 |
| Only in the W1 truth | 7 |
| Only in the warehouse | 0 |

The stream does not apply the warehouse's rule 6 (position jumps), which needs the next
report of a vessel; the 7 extra rows are consistent with that rule but were not checked one
by one.

## Known issues

1. **Ground truth of W1 wrong for 19 rows in all published runs.** The truth picked the
   fields of the first report per (vessel, timestamp) with DuckDB's `arg_min`, which skips
   NULL values. Where the first of two different reports with the same key had no speed or
   course, the truth took the value of the second report. Both engines keep the first report
   unchanged, so these 19 rows are counted as *mismatch* for both engines in every run (with
   no disorder: 19 mismatches and nothing else). The truth now uses `arg_min_null`, and
   `tests/test_truth.py::test_w1_keeps_a_null_of_the_first_copy` fails on the old code. The
   one sink that still existed (the last failure run of Spark) was compared again with the
   corrected truth: W1 mismatches went from 53 to 34, everything else unchanged
   (`experiments/results/checks/`). The 72 stored results were **not** recomputed, because
   the sinks of the other runs no longer exist. W2 and W3 are not affected.
2. **Failed Flink checkpoints.** 19 of the 27 Flink runs of the main matrix and 2 of the 6
   Flink rate runs report one failed checkpoint and no restart. The cause was not
   investigated. Output is read only from committed files, so a failed checkpoint cannot add
   wrong rows, but it can delay a commit.
3. **Spark batches slower than the trigger.** Spark logged between 0 and 10 slow batches per
   run at x20, 6 to 11 at x60 and 14 to 15 at x180. At x180 the replay is shorter than the
   backlog, so those latencies describe a backlog and not a steady state.
4. **One Flink rate run differs from its repetitions.** `rate-flink-moderate-medium-x180-r3`
   has a W2 exact share of 0.840 against 0.985 and 0.983 in the other two. It is kept; the
   tables report the median.
5. **Excess latency of Flink's W2 moves with the cell** (0.8 s to 4.5 s across the main
   matrix). The 5-minute windows close on a regular grid and Flink commits every 5 s, so the
   result depends on where the window ends fall inside the commit interval at 20 times real
   time. The distribution over all rows is in figure 3.

## Reproducing

`make data`, `make experiment`, `make rate`, `make failure`, `make results`, then
`uv run python scripts/readme_results.py`. Runs with an existing `run.json` are skipped;
`aisbench run --redo` repeats them. Expect about 9 minutes per run at x20.
