# Limitations

Read these before using any number from this repository.

## Scope

- **One machine, not a cluster.** The producer, Kafka, the engine and the comparator share one
  laptop (Windows 11, Docker Desktop on WSL 2). Nothing here says how either engine scales
  out. Absolute numbers do not transfer to other hardware.
- **Small resources.** Each engine has 2.5 CPUs and 3072 MB. Both engines are built for far
  larger deployments and may rank differently there.
- **W4 (geofence events) is not built** (ADR-006). The study covers filtering, dedupe, tumbling
  windows and session windows only.
- **One day, one region, one 2-hour slice** of Danish AIS data (06:00 to 08:00 UTC,
  26 October 2026).
- **Flink is one minor version behind** the newest release, because the Kafka SQL connector
  for Flink 2.3 did not exist when the versions were pinned (ADR-001).
- **MinIO, Iceberg, Delta: not used.** The "lakehouse" is partitioned Parquet in a folder, read
  by DuckDB. There is no table format, no compaction and no schema evolution.

## Method

- **Time is compressed 20 times** in the main matrix. The engines' 5-second commit interval
  therefore covers 100 seconds of event time. Spark advances its watermark once per
  micro-batch, so compression makes its watermark coarser than it would be in real time;
  Flink's watermark advances continuously and is less affected. The effect of the watermark
  delay on dropped messages in Spark should be read with this in mind.
- **Three workloads share one engine.** Latency of each workload is measured while the other
  two run under the same limit (ADR-005). Flink reads the topic once for all three; Spark
  reads it three times.
- **The disorder is synthetic.** Delay distributions and the duplicate rate are invented
  (ADR-010). Real AIS delays were not measured.
- **Latency includes the commit interval** (5 s in both engines) and is resolved to 0.2 s by
  the watcher. It is the time until a row is visible in committed Parquet, not the time until
  the engine computed it.
- **Failure runs are not like for like** (ADR-009): the Flink task manager is killed and the
  job manager restarts the job; the whole Spark application is killed and resubmitted by the
  runner. One kill per run, three runs per engine: enough to see whether output is duplicated
  or lost, not enough for a distribution of recovery times.
- **Three repetitions per cell.** Medians and quartiles of three values are reported; they
  show spread but support no significance test.
- **Defaults, with matched settings.** Parallelism, commit interval, memory and CPU are
  matched; everything else is each engine's default. Neither engine was tuned. Someone who
  knows one engine well could make it faster.
- **Other load on the machine.** The runs were made on a laptop that was otherwise idle but
  not isolated; background processes of the operating system and light editing work were not
  stopped.
- **Rule 6 of Project 1** (position jumps) is not applied in the stream, so W1's output is not
  identical to Project 1's cleaned table (see the cross-check in EXPERIMENTS.md).

## Data

- The Danish Maritime Authority publishes historical AIS data free of charge; its page states
  no explicit licence. The raw file is not redistributed here. It is downloaded by the user
  and checked against a SHA-256.
- AIS positions and identifiers are self-reported by vessels and contain errors.
