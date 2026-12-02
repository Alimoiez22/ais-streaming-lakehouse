# Architecture

```
 DMA daily CSV (2026-10-26, pinned by SHA-256)
        |  aisbench prepare      DuckDB: 2-hour event-time slice, 8 columns + source_row
        v
 data/slice.parquet
        |  aisbench stream       seeded delays and duplicate copies, sorted by arrival time
        v
 data/streams/{none,moderate,heavy}.parquet        <-- the RECORDED STREAM
        |                                    \
        |  aisbench produce (open loop)       \  aisbench compare
        v                                      \     DuckDB ground truth, no watermark
 Kafka 4.4 (KRaft, 1 broker, 2 partitions)      \
        |                                        \
        +--> Flink 2.2.1  (SQL, 1 job, 3 inserts) \
        |        or                                 >  correctness.csv, latency_w*.csv
        +--> Spark 4.3.0  (PySpark, 3 queries)    /
                 |                               /
                 v                              /
        Parquet sink in a Docker volume  ------+
        /lake/out/<run>/{w1,w2,w3}/hr=<h>/part-*
                 ^
                 |  aisbench watch: records when each file becomes visible (commit time)
```

## Containers (docker-compose.yml)

| Service | Image | CPU limit | Memory limit | Role |
|---|---|---|---|---|
| `kafka` | apache/kafka:4.4.0 | 1.0 | 1024 MB | one broker and controller (KRaft), topic per run |
| `flink-jm` | flink:2.2.1 + Kafka connector 5.0.0-2.2 + Parquet format | 0.5 | 1024 MB | job manager |
| `flink-tm` | same | 2.0 | 2048 MB | task manager, 2 slots |
| `spark` | spark:4.3.0 + Kafka source jars | 2.5 | 3072 MB | driver and executor, `local[2]` |
| `tools` | python:3.12-slim + this package | 1.5 | 1536 MB | producer, watcher, DuckDB truth and comparator |

Every image is pinned by digest and every added jar by SHA-256 (`docker/*/Dockerfile`). Only
one engine runs at a time. Flink and Spark each get 2.5 CPUs and 3072 MB in total;
`aisbench check-fairness` reads the Compose file and the runner refuses to start if the totals,
the parallelism or the task slots differ.

## The life of one run (`src/aisbench/runner.py`)

1. Remove engine containers, empty the lake volume, delete old topics, create the run's topic.
2. Render the job from `config/experiments.yaml`: one dictionary of parameters becomes the
   Flink SQL file and the Spark parameter file.
3. Start the engine and submit the job. Wait until the Flink job is RUNNING with all tasks, or
   until all three Spark queries have started.
4. Start the sink watcher (in `tools`) and a `docker stats` sampler (on the host).
5. Replay the recorded stream. The producer sends each message at its scheduled time and
   never waits for the engine. In failure runs a second thread kills the engine once.
6. After the replay, wait until the sink has been quiet for 30 seconds.
7. Compare committed output with the truth; store `run.json` (parameters, stream checksum,
   configuration hash, git commit, image ids, hardware, producer log, resources, engine report).
8. Remove the engine containers.

## Why these pieces

- **A recorded stream, not live randomness.** Delays and duplicates are drawn once, with a
  seed, and stored. Both engines and the truth read the same file, and a run can be repeated
  exactly. The producer adds nothing random.
- **Open-loop producer.** The schedule is fixed before the run. Latency is measured from the
  scheduled send time, so an engine that falls behind cannot hide it by slowing the input
  (coordinated omission, Karimov et al. 2018).
- **DuckDB for the truth.** The truth is a batch query over the recorded stream with no
  watermark. The DuckDB SQL is itself tested against a second implementation written as plain
  Python loops (`tests/test_truth.py`).
- **A watcher for visibility.** "When could a reader first see this row" is a property of the
  commit protocol, not of a file's write time. The watcher sees exactly what a correct reader
  would see.
- **Flink in SQL, Spark in PySpark DataFrames.** No user code runs inside either engine's hot
  path: no Python UDFs, no Java. The comparison is between the engines' built-in operators.

## Repository layout

```
config/experiments.yaml     every parameter of the study
docker/                     Dockerfiles (pinned images and jars)
flink_jobs/                 Flink SQL template (W1 to W3)
spark_jobs/                 PySpark job (W1 to W3)
src/aisbench/               prepare, stream, producer, watcher, truth, sinkread, compare,
                            fairness, runner, aggregate, plots, fixture, cli
tests/                      unit tests (no Docker) and the fixture integration test
experiments/results/        run folders, aggregated CSV tables, summary.md
docs/                       research brief, decisions, workloads, experiments, limitations
```
