# AIS Streaming Lakehouse: Research Brief (Milestone R)

Status: draft for review · Prepared 2026-11-21 · Citation keys refer to `docs/references.bib`.
Every source cited here was checked at its official record (Crossref, the publisher, vldb.org or
arXiv). Where I read only the abstract, the bib entry's `note` field says so. Anything I could not
verify is in §10 "Unverified leads". Tool facts come from the official docs, read on 2026-11-21.
The data facts in §5.1 come from Project 1's committed outputs. Nothing in this brief was measured
in this project yet.

---

## 1. Research questions

**Main question.** We replay the same recorded AIS stream, with controlled lateness, disorder and
duplicates, through Apache Flink and Spark Structured Streaming. Both engines run under equal CPU,
memory and parallelism limits. How do they compare on:

- **RQ1 Correctness.** How far do event-time results for W1–W4 differ from an exact DuckDB ground
  truth? Measures: % of windows exactly equal, missing and extra windows, value error, and
  duplicate output rows.
- **RQ2 Lateness.** What share of late events is dropped and what share is included, as a
  function of watermark delay and disorder level? Is the trade-off curve the same in both engines?
- **RQ3 Performance.** What are end-to-end latency (p50/p95/p99, from producer timestamp to the
  row being visible in the sink) and sustainable throughput?
- **RQ4 Failure.** After a worker or task manager is killed, how long does recovery take, and how
  many duplicate or missing rows appear in the sink?
- **RQ5 Resources.** How much CPU and memory does each engine use under the same limits?

**Framing.** The goal is a fair, reproducible comparison of semantics and cost. The goal is not to
name a winner. One machine is not a cluster, so absolute numbers do not transfer (§9).

---

## 2. Background: concepts you must be able to explain

1. **Event time vs processing time.** Event time is when the vessel sent the report. Processing
   time is when an engine sees it. AIS reports reach the engine late and out of order (shore-station
   relays, our injected delays), so results must be defined on event time. Otherwise the same input
   gives different answers on every run [akidau2015dataflow].
2. **The four questions of the Dataflow model.** *What* is computed (the aggregation), *where* in
   event time (windows), *when* in processing time results are emitted (watermarks and triggers),
   and *how* refinements of a result relate to each other (accumulation mode)
   [akidau2015dataflow, §1].
3. **Watermarks are a heuristic.** A watermark claims that no more events older than time T will
   arrive. Dataflow names two failure modes. A watermark that is *too fast* makes some data late
   and wrong. A watermark that is *too slow* raises latency, because a single slow input holds back
   the whole pipeline [akidau2015dataflow, §2.3]. RQ2 measures exactly this trade-off.
4. **Allowed lateness and accumulation.** A late event can be dropped, or it can update a result
   that was already emitted. Updates come in three modes: discarding, accumulating, and
   accumulating with retractions [akidau2015dataflow, §2.3]. Begoli et al. bring the same ideas
   into SQL: a *time-varying relation* is a relation that changes over time; a watermark maps
   processing time to event time; and users choose when results are materialised
   [begoli2019onesql, §3].
5. **Session windows.** A session is a window with no fixed length, closed by a gap with no
   activity. Dataflow builds sessions by merging per-event windows [akidau2015dataflow]. W3 (trip
   segmentation) is a session window per MMSI.
6. **Consistent snapshots.** Flink injects markers into the stream that split it into epochs. Each
   operator snapshots its state when the markers pass, asynchronously. After a failure the job
   restores the last complete snapshot and replays the source from the matching offsets
   [carbone2017state, §3.2–3.3].
7. **Exactly-once covers state *and* output.** A snapshot makes internal state exactly-once. The
   sink must also be idempotent, or it must commit transactionally when the snapshot completes
   (pre-commit, then commit). Otherwise a rollback re-emits output [carbone2017state, §4.4].
   Spark reaches the same goal differently: a write-ahead log of source offsets per trigger, a
   replayable source and an idempotent sink [armbrust2018structured, §3].
8. **Prefix consistency.** Spark defines the result table over the whole input prefix processed so
   far. Results therefore never reflect a record without the records before it in the same source
   [armbrust2018structured, §4.2].
9. **Event-time latency, sustainable throughput, coordinated omission.** Latency measured only
   inside the system under test hides queueing time. Karimov et al. call this coordinated omission
   and show that it underestimates latency. They measure *event-time latency* (from event creation
   to output; for a window, from the newest contributing event) and define *sustainable
   throughput* as the highest load that runs without prolonged backpressure, i.e. without
   event-time latency rising continuously [karimov2018benchmarking, §IV].
10. **Lakehouse and Parquet.** A lakehouse stores tables in open columnar files such as Parquet
    and adds management on top [armbrust2021lakehouse]. A Parquet file holds *row groups*. Each
    row group has one *column chunk* per column, split into *pages*. A footer carries metadata and
    min/max statistics, which readers use to skip data [parquetdocs].

---

## 3. Related work

| Work | What it did | Relevance / limits for us |
|---|---|---|
| Dataflow model [akidau2015dataflow] | Windowing, triggers, watermarks and accumulation as one model | The vocabulary for RQ2. Its retrospective keeps event time and the futility of waiting for completeness, but calls the trigger API over-engineered and says streams and tables are two views of the same thing [akidau2026revisited] |
| One SQL [begoli2019onesql] | Event-time semantics and materialisation control in SQL; authors from Flink, Beam and Calcite | Basis for "identical logic in both engines" written as SQL |
| Structured Streaming [armbrust2018structured] | Incremental queries, output modes, `withWatermark`, exactly-once through a WAL and idempotent sinks | Reports about 2× Flink's throughput on a modified Yahoo benchmark (Spark 2.3.0 vs Flink 1.2.1, 5 EC2 workers). Vendor-authored and old versions: a claim we test, not one we assume |
| Flink state [carbone2017state] | Asynchronous epoch snapshots; idempotent and transactional sinks | Mechanism behind the RQ4 expectations for Flink |
| Karimov et al. [karimov2018benchmarking] | Driver separated from the system under test; event-time latency; sustainable throughput; 25% warm-up | Our method template. Their versions (Spark 2.0.1, Flink 1.1.3) are 8+ years old. They measure performance only, not correctness against ground truth |
| Yahoo benchmark [chintapalli2016benchmarking] | First widely used Storm/Flink/Spark comparison, with Kafka and Redis | Karimov and Armbrust both report that Redis or Kafka could be the bottleneck. A warning that the harness must not become the bottleneck |
| Maritime event recognition [patroumpas2017online] | Online tracking of vessel trajectories, compact synopses, complex events (e.g. protected-area entry) | Closest domain work to W3 and W4. Engine-specific results were not read |
| GeoFlink [shaikh2020geoflink] | Spatial types, grid index, range, kNN and join queries on Flink | Option for W4. A Flink-only extension breaks "identical logic", so it is not used (§7) |

**Gap.** The prior engine benchmarks (Yahoo, Karimov, the Structured Streaming evaluation) measure throughput
and latency on synthetic advertising events. None of them scores output correctness against an
exact ground truth while disorder and watermark delay are varied, and none uses real mobility data
with session and geofence semantics. That combination is this project's contribution. It is a
small, reproducible single-machine study, not a new benchmark suite.

---

## 4. How each engine implements the model (verified in the docs, 2026-11-21)

| Aspect | Flink 2.x SQL [flink23docs] | Spark 4.3 Structured Streaming [spark43docs] |
|---|---|---|
| Declaring event time | `WATERMARK FOR ts AS ts - INTERVAL 'n' SECOND` in DDL; `ts` must be `TIMESTAMP(3)` | `withWatermark("ts", "n seconds")` before the aggregation |
| Watermark value | Bounded out-of-orderness, computed per Kafka partition inside the source; the minimum over partitions; emitted periodically (`pipeline.auto-watermark-interval`) | Max event time seen minus the delay, computed at the start of each micro-batch; with several inputs, the default policy is `min` |
| Idle inputs | An idle partition holds the watermark back. Fix: `table.exec.source.idle-timeout` (default 0 = off) | Not needed per partition: one global max over the batch |
| Late-data guarantee | The window TVF emits one final result per window and then purges its state. The page does not document late-row handling (to test on fixtures) | Data later than the delay *may or may not* be dropped. Only data within the delay is guaranteed to be counted |
| Tumbling (W2) | `TUMBLE` TVF | `window()` |
| Session (W3) | `SESSION` TVF with `PARTITION BY`; streaming mode only | `session_window()`; static or dynamic gap; no Update mode |
| Dedup (W1) | ROW_NUMBER dedup (to verify in M3) | `dropDuplicatesWithinWatermark` (event time need not be in the key) |
| Emission | Final result once the watermark passes the window end | Append mode: once the watermark passes the window end. Update mode: every change |
| Kafka offsets | Restored from checkpoint state | Kept in the checkpoint, *not* committed to Kafka; one unique group per query |
| File sink | Bulk formats (Parquet) roll at checkpoints. In-progress and pending files are finalised on the next checkpoint. Partition commit with an optional `_SUCCESS` file; optional auto-compaction | File sink is exactly-once (the guide); visibility is per micro-batch |
| Low-latency mode | Per-record pipelined by default | Real-time Mode (4.1+), stateful since 4.3. **No** session windows, no `dropDuplicatesWithinWatermark`, no PySpark `transformWithState`, no file sink |

**Where they really differ.** (a) Flink's watermark is per partition and the minimum over
partitions; Spark's is global and only advances between micro-batches. With the same nominal delay,
the two engines can therefore drop different late events. RQ2 must report this, not hide it.
(b) Spark's guarantee is one-sided ("may or may not" drop), so the comparator must count late
events that were included as well as late events that were dropped. (c) Spark's default trigger
adds micro-batch latency; Flink processes record by record.

---

## 5. Data and tool facts

### 5.1 DMA AIS data (read in Project 1, D:\projects\ais-mobility-warehouse)
- The DMA offers historical AIS data free to download as zipped daily CSV files. Its page states
  no explicit licence [dmaais]. **We need to record this as a limitation and attribute the DMA.**
- Real header, verified from `aisdk-2026-10-26.csv`: 26 columns, and the first one is literally
  `# Timestamp`. Timestamps look like `26/10/2026 00:00:00` (day first, one-second resolution).
  Other columns: `Type of mobile, MMSI, Latitude, Longitude, Navigational status, ROT, SOG, COG,
  Heading, IMO, …, A, B, C, D`.
- Project 1's `results/cleaning.csv` for that day: 15,808,081 raw rows. **38.44% are exact
  duplicates.** Six rules removed 42.1% in total, leaving 9,145,393 rows.
- Consequence: the raw data already contains duplicates *before* we inject any. W1's dedupe key and
  the replay's duplicate injection must be defined so that natural and injected duplicates can be
  told apart. The proposal is a `msg_id` per produced message plus a `source_row` id.

### 5.2 Versions (current stable, verified on official pages 2026-11-21)
| Tool | Current | Note |
|---|---|---|
| Kafka | 4.4.0 (22 Oct 2026) | KRaft only since 4.0. Combined broker+controller mode is meant for small or dev setups and is not recommended for critical deployments [kafka44docs] |
| Flink | 2.3.0 latest stable; 2.2.1 also maintained | **The Flink 2.3 Kafka SQL page says no Kafka connector exists for 2.3 yet. The newest Kafka connector (5.0.0) supports Flink 2.1.x and 2.2.x** [flinkdownloads] |
| Spark | 4.3.0 (30 Oct 2026) | Kafka package `spark-sql-kafka-0-10_2.13:4.3.0`; brokers ≥ 0.10 |
| DuckDB | 2.0.1 LTS (20 Nov 2026) | 2.0 LTS supported until at least Oct 2027 [duckdb20docs] |

### 5.3 Kafka facts that shape the producer
- `enable.idempotence` defaults to true (it requires `acks=all`), so producer retries do not
  duplicate messages. The only duplicates are the ones we inject.
- `message.timestamp.type` defaults to `CreateTime`. The broker rejects CreateTime timestamps more
  than about 1 h in the future, and by default does not check past ones. **Decision: the record
  timestamp is the producer's wall-clock send time; `event_time` travels in the payload.** Replay
  of an old day then never trips the broker check.
- Transactional consumers need `isolation.level=read_committed` (the default is
  `read_uncommitted`) [kafka44docs].

### 5.4 DuckDB and Parquet facts that shape the ground truth and the lakehouse
- `read_parquet` reads globs and directories, auto-detects hive partitions, and pushes down
  filters and projections. `COPY … PARTITION_BY` writes hive-style folders. ASOF JOIN and QUALIFY
  are available. The spatial extension has `ST_Contains`, which is true for points on the
  boundary; `ST_ContainsProperly` excludes the boundary [duckdb20docs].
- DuckDB does not guarantee row order after joins or GROUP BY. Comparators must sort and match by
  key, and must compare floating-point values with a tolerance.
- The Parquet docs recommend 512 MB–1 GB row groups (HDFS-era guidance). A streaming sink that
  rolls a file at every checkpoint, into date/hour partitions, produces many small files. That is
  the small-file problem: more footers to read and fewer rows per row group [parquetdocs].

---

## 6. Design implications (because of X, I chose Y)

1. **Flink version.** No Kafka connector exists for Flink 2.3 [flinkdownloads], so I propose
   **Flink 2.2.1 with flink-sql-connector-kafka 5.0.0-2.2**. *Accepted: ADR-001.*
2. **Flink in pure SQL.** Jobs run as `.sql` files through `sql-client.sh -f` (verified in the 2.2
   SQL Client docs). No PyFlink and no Java, except possibly one UDF for W4 (implication 9).
3. **Spark in micro-batch mode, not Real-time Mode.** Real-time Mode does not support session
   windows, `dropDuplicatesWithinWatermark` or a file sink [spark43docs], so W1, W3 and the Parquet
   sink could not run in it. It is noted as future work.
4. **The same emission semantics in both engines.** Spark runs in Append mode; Flink uses window
   TVFs that emit one final result. Both emit once per window after the watermark. "Updated late
   results" (Spark Update mode) becomes a separate, clearly labelled experiment in RQ2.
5. **Equal visibility cadence.** Flink files become visible only at a checkpoint; Spark files at the
   end of each micro-batch. Visibility latency is therefore dominated by the checkpoint interval
   and the trigger interval, which we set to equal values. We report two latencies:
   *emit latency* (event to operator output, from engine metrics) and *visibility latency* (event to
   committed Parquet row). Both are in the measurement design.
6. **Readers must respect commit protocols.** Spark's file sink is exactly-once only for readers
   that honour its metadata log. Flink hides in-progress files. If DuckDB reads raw folders, it may
   count uncommitted or duplicate files. M3 must test this and read only committed files.
7. **Idle partitions.** Set `table.exec.source.idle-timeout` in Flink; otherwise a Kafka partition
   with no traffic (bursts, few MMSIs) stalls the watermark and inflates latency for reasons that
   have nothing to do with the engine.
8. **Benchmark method from Karimov.** The producer runs in its own container with pinned CPUs,
   separate from the engines. Sending is *open loop*: each message has an intended send time from
   the schedule, and latency is measured from that intended time, which avoids coordinated
   omission. Sustainable throughput is found by lowering the rate until latency stops growing.
   Warm-up (≥ 25% of the run, following [karimov2018benchmarking]) is excluded. The Kafka broker is
   sized so it is not the bottleneck, and broker CPU is checked in every run.
9. **W4 geofencing.** Neither engine has built-in point-in-polygon. A Flink-only library (GeoFlink)
   or Sedona would break "identical logic". Options: (a) one small UDF in each engine with the same
   ray-casting code and the same boundary rule as DuckDB's `ST_Contains`; or (b) restrict polygons
   to rectangles, expressible in plain SQL. *Your decision (§11).*
10. **Ground truth without lateness limits** (DuckDB over the recorded stream, by event time).
    Comparators also compute a *watermark-limited truth*: exactly what a perfect engine with the
    same delay would output. That separates "engine bug" from "expected watermark drop".
11. **Reuse Project 1.** W1 validity rules = Project 1's rules 2–5 in streaming form. Rule 6
    (jump filter) needs the next point and is not evaluated in the stream; this is documented. W3 is
    cross-checked against Project 1's 30-minute-gap trips (`sql/31_trips.sql`) for a sample of MMSIs.

---

## 7. Evaluation plan (summary; details go in EXPERIMENTS.md at M7)
- Matrix as in the brief: 2 engines × 4 workloads × 3 disorder levels × 3 watermark delays ×
  3 rates × ≥ 3 repetitions = 648 runs minimum. Too many for full-day replays on one machine, so I
  propose 15-minute runs on a fixed event-time slice. *To confirm at M7.*
- Report medians with IQR, latency CDFs, correctness-vs-watermark-delay curves, and
  throughput-vs-latency curves.
- Failure test: kill the TaskManager or Spark executor at a fixed offset; measure time until output
  resumes, and duplicate and missing rows against the truth.
- Every result row records versions, hardware, seeds, git commit and config hash (the Sentinel-AQ
  pattern).

## 8. Threats to validity
- **Single machine.** The producer, Kafka and the engine share memory bandwidth and disk. CPU
  pinning reduces interference but does not remove it. Results say nothing about cluster scaling.
- **Tuning bias.** I know some defaults better than others. Mitigation: use defaults except for
  the documented, matched parameters (parallelism, intervals, memory), listed in DECISIONS.md.
- **Version effects.** Flink is pinned one minor version behind the latest (implication 1).
- **Synthetic disorder.** Lateness distributions are injected, not observed. Real DMA delays are
  not known; the timestamp in the file is the only time we have.
- **One data day and region (Danish waters).** Traffic density differs elsewhere.
- **Windows host.** Docker Desktop on Windows runs a VM, which adds I/O overhead.

## 9. Limitations to state up front
One machine, not a cluster. No claims about scale-out. MinIO and Iceberg are stretch goals. The
DMA licence terms are not stated explicitly by the DMA.

## 10. Unverified leads (not cited)
- Carbone et al., "Apache Flink: Stream and Batch Processing in a Single Engine", IEEE Data Eng.
  Bull. 2015. The PDF host failed (TLS error) and DBLP blocked automated access. Secondary sources
  give 38(4), pp. 28–38. Please check by hand before citing.
- van Dongen & Van den Poel, "Evaluation of Stream Processing Frameworks", IEEE TPDS 31(8):1845–1858,
  2020 (DOI 10.1109/TPDS.2020.2978480, from Crossref). Metadata only; the findings were not read.
  Highly relevant (Flink vs Spark Structured Streaming vs Kafka Streams).
- van Dongen & Van den Poel, "A Performance Analysis of Fault Recovery in Stream Processing
  Frameworks", IEEE Access 9, 2021 (DOI 10.1109/ACCESS.2021.3093208). Metadata only; relevant to RQ4.
- Gulisano et al., "The DEBS 2018 Grand Challenge", DEBS 2018 (DOI 10.1145/3210284.3220510).
  Metadata only; AIS-based stream challenge.
- Juraszek et al., "Extended Kalman Filter for Large Scale Vessels Trajectory Tracking in
  Distributed Stream Processing Systems", LNCS 2020 (DOI 10.1007/978-3-030-39098-3_12). Flink and
  AIS; full text was paywalled (403).
- Emmens et al., "The promises and perils of Automatic Identification System data", Expert Systems
  with Applications 178, 2021 (DOI 10.1016/j.eswa.2021.114975). Metadata only; AIS data quality.
- Friedrich et al., coordinated omission in NoSQL benchmarking. Cited by Karimov; record not found.
- Gil Tene's "How Not to Measure Latency" talk. Context only, not peer-reviewed.

## 11. Decisions I need from you before M0
1. ~~Flink 2.2.1 or wait for a 2.3 connector?~~ **Decided 2026-11-21: Flink 2.2.1 + Kafka
   connector 5.0.0-2.2 (DECISIONS.md ADR-001).**
2. **W4 geometry**: ~~UDF or rectangles?~~ **Decided 2026-11-21: same UDF in both engines
   (DECISIONS.md ADR-004).** Still open: the polygons for `config/geofences.geojson` (needed by M4).
3. ~~Data day?~~ **Decided 2026-11-21: reuse 2026-10-26 from Project 1 (DECISIONS.md ADR-002).**
4. ~~Run length?~~ **Decided 2026-11-21: 15-minute runs, 25% warm-up excluded (DECISIONS.md ADR-003).**
