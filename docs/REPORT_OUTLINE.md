# Report outline

This file is an outline, not a report. It lists, per research question, where the evidence
is and which questions the written interpretation has to answer. The interpretation is the
author's to write. Nothing below is a conclusion.

## RQ1: distance from the exact truth

- Evidence: `experiments/results/summary.md`, "Main matrix: correctness"; figure
  `correctness_vs_watermark.png`.
- To answer:
  - Why are W2's exact shares so much lower than the share of messages left out?
  - Why is W3 almost unaffected by the same disorder? (Think about what a late message can
    change in a session, and about the 30-minute gap against the 900-second delay cap.)
  - What do the "extra" rows of Flink's W3 mean in terms of trips?
  - Is "exact share of rows" the right measure for a user of each workload?

## RQ2: late messages against the watermark delay

- Evidence: figure `late_messages.png`; columns `msgs_not_counted_share` and
  `ideal_msgs_not_counted_share` in `summary.csv`.
- To answer:
  - Flink follows the single-watermark model closely and Spark leaves out fewer messages.
    How much of that comes from Spark's per-batch watermark together with the 20 times time
    compression (LIMITATIONS.md), and what would be needed to separate the two? (A run at
    real-time speed, or a shorter trigger, is not in this repository.)
  - Is leaving out fewer late messages "better", given that it comes with later results?

## RQ3: visibility latency and input rate

- Evidence: "visibility latency" tables in `summary.md`; figures `latency_cdf.png` and
  `latency_vs_rate.png`.
- To answer:
  - Which part of each engine's latency is the 5-second commit interval and which is not?
  - What explains the steps in Flink's distribution and the smooth shape of Spark's?
  - At x180, is Spark's latency a sustainable state? (EXPERIMENTS.md, known issue 3.)
  - Why should a reader not transfer these numbers to a cluster?

## RQ4: failure

- Evidence: "Failure runs: recovery" in `summary.md`; `failure.csv`.
- To answer:
  - No duplicated rows and no additional missing rows were measured in six runs. Which
    mechanism in each engine gives that (two-phase commit of the file sink; the metadata log),
    and which sources say so (RESEARCH.md)?
  - Why are the two engines' gaps not directly comparable (ADR-009)?
  - What can six runs with one kill each not show?

## RQ5: resources

- Evidence: "input rate and resources" tables; figure `resources.png`.
- To answer:
  - Spark runs three queries that each read the topic; Flink runs one job. How does that
    limit the comparison of CPU use?
  - What does maximum memory of a JVM under a container limit tell, and what not?

## Threats to validity (to write from LIMITATIONS.md and EXPERIMENTS.md)

- Internal: the 19-row ground-truth defect; failed checkpoints not investigated; no warm-up
  phase; other load on the laptop.
- External: one machine, one slice, synthetic disorder, default settings, time compression.

## Decisions waiting for the author's review

ADR-005 to ADR-010 in `docs/DECISIONS.md` are marked "proposed".
