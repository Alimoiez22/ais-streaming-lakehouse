# Decision log (ADR style)

## ADR-001: Flink 2.2.1, not the latest 2.3.0

- **Date:** 2026-11-21 · **Status:** accepted (by the author, after Milestone R review)
- **Context.** The brief asks for Flink to read from Kafka through the SQL/Table API. On
  2026-11-21, Flink 2.3.0 is the latest stable release. However, the Flink 2.3 Kafka SQL connector
  page says no connector is available for 2.3 yet. The Flink downloads page lists Kafka connector
  5.0.0 as compatible with Flink 2.1.x and 2.2.x only (RESEARCH.md §5.2, [flinkdownloads]).
- **Options.**
  1. Flink 2.2.1 with `flink-sql-connector-kafka` 5.0.0-2.2: a released, documented pairing.
  2. Flink 2.3.0 with the 2.2 connector jar: an untested combination, with risk of runtime
     incompatibilities that would be confused with engine behaviour.
  3. Wait for a 2.3 connector: this blocks M0 for an unknown time.
- **Decision.** Option 1: Flink **2.2.1** and Kafka SQL connector **5.0.0-2.2**. Docker image tags
  and the connector jar will be pinned in M0 (by digest and checksum).
- **Consequences.**
  - The Flink side runs one minor version behind the latest release. This is stated as a threat to
    validity (RESEARCH.md §8). Features added only in 2.3 are not used.
  - The window TVF, watermark, checkpointing and filesystem-sink behaviour must be checked against
    the **2.2** docs before M3. The brief verified them on the 2.3 docs, so anything that differs
    gets noted here.
  - Revisit when a Kafka connector for 2.3 is released. An upgrade means rerunning the full
    experiment matrix, not mixing versions.

## ADR-002: Reuse the 2026-10-26 DMA day from Project 1

- **Date:** 2026-11-21 · **Status:** accepted (by the author)
- **Context.** The brief takes DMA daily AIS CSVs as input and asks for a cross-check against
  Project 1's MobilityDB trips. A cross-check only means something if both projects read the
  same raw input.
- **Options.**
  1. Reuse `aisdk-2026-10-26.zip`, which Project 1 already pinned and profiled
     (15,808,081 raw rows; 38.44% exact duplicates, from Project 1's `results/cleaning.csv`).
  2. Download a different day: new profiling work, and no trip cross-check.
- **Decision.** Option 1. The source file is pinned by the same checksum Project 1 uses
  (its `data.lock.json`):
  `http://aisdata.ais.dk/aisdk-2026-10-26.zip`, 567,515,915 bytes,
  SHA-256 `b4fb3ecb2968b235054f2d810b119026973e311a33a50f6a958728a3d40a7e19`.
- **Consequences.**
  - The W3 trips can be compared with Project 1's `mobility.trips` for a sample of MMSIs,
    using the same 30-minute gap.
  - One day and one region only: stated as a threat to validity (RESEARCH.md §8).
  - How the file reaches `data/input/` (copy, link or re-download with checksum check) is
    decided in the M0 plan. Raw data is never modified or deleted.

## ADR-003: 15-minute runs per experiment cell

- **Date:** 2026-11-21 · **Status:** accepted (by the author)
- **Context.** The full matrix (2 engines × 4 workloads × 3 disorder levels × 3 watermark delays ×
  3 rates × 3 repetitions) is 648 runs. Replaying a full day per run is not feasible on one machine.
- **Options.** (1) Full-day replays; (2) 15-minute runs; (3) shorter runs (e.g. 5 minutes),
  where the warm-up and the session windows of W3 (30-minute gap) would dominate.
- **Decision.** 15 minutes of wall-clock time per run. The first 25% (about 3.75 min) is warm-up
  and is excluded from the metrics, following Karimov et al. [karimov2018benchmarking]. Each
  run reads a fixed event-time slice of the recorded stream, the same for both engines, sized so
  the producer never runs out of input at the highest rate.
- **Consequences.**
  - Rough budget, an estimate and not a measurement: 648 runs × (15 min + about 2–3 min container
    start and teardown) comes to about 185–195 hours, so roughly 8 days of machine time. M7 must
    either accept this or propose a reduced design (for example, not fully crossing every factor).
    That choice will be brought back for a decision.
  - Session windows (W3) with a 30-minute gap close only after the gap plus the watermark delay.
    In a 15-minute run, many trips never close by event time, so W3 needs a longer replay of
    event time than of wall time (replay speed of 10x or more), or an end-of-input flush that is
    identical in both engines. This is to be settled in the M4 plan and documented in WORKLOADS.md.
  - The 5-minute `make demo` stays separate and runs on fixtures, not on this matrix.

## ADR-004: W4 geofencing via one shared point-in-polygon UDF in both engines

- **Date:** 2026-11-21 · **Status:** accepted (by the author); implementation details settled in M4
- **Context.** Neither Flink SQL nor Spark SQL has a built-in point-in-polygon function.
  Spatial add-ons exist only for one engine at a time (e.g. GeoFlink for Flink), which would
  break the rule that both engines run identical logic (RESEARCH.md §6, implication 9).
- **Options.** (1) The same small UDF in both engines; (2) rectangles only, in plain SQL;
  (3) engine-specific spatial libraries.
- **Decision.** Option 1. One point-in-polygon implementation (ray casting), wrapped as a Flink
  scalar function and as a Spark UDF. Polygons are loaded from `config/geofences.geojson`.
- **Rules this creates.**
  - **Boundary rule matches the ground truth.** DuckDB's `ST_Contains` counts a point on the
    boundary as inside; `ST_ContainsProperly` does not. The UDF and the truth must use the same
    rule, and the choice is written in WORKLOADS.md. Unit tests cover points exactly on edges and
    on vertices, and polygons with holes if any are used.
  - **Same runtime cost in both engines.** A Python UDF runs in a separate Python worker in both
    Flink and Spark, but the two pay different serialisation costs. Recommendation for M4: one JVM
    (Java) class used by both engines, so the UDF's cost is not a hidden difference between the
    engines. The final choice belongs in the M4 plan.
  - **No invented geometry.** The polygons come from the author or a source the author approves
    (CLAUDE.md). M4 cannot start until `config/geofences.geojson` exists.
- **Consequences.** W4 measures the engines plus one identical UDF. The UDF's own cost is measured
  separately (a microbenchmark) so that it can be subtracted from the comparison, not mistaken
  for an engine difference.

---

ADR-005 onwards were proposed by Claude (AI assistant) while building on 2026-12-02, with the
author away. **Status of each: proposed at first; on 2026-12-09 the author accepted them as a batch on Claude's recommendation, without an item-by-item review, and may still overturn any of them.**

## ADR-005: A reduced experiment matrix, with all three workloads in one job

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item. Supersedes the run length of ADR-003.
- **Context.** ADR-003 estimated about 8 days of machine time for the full matrix and asked for a
  reduced design at M7.
- **Decision.** (a) One run executes W1, W2 and W3 together, reading the same topic, so the
  workload is not a factor of the matrix. (b) Each run replays a fixed 2-hour event-time slice
  (06:00 to 08:00 UTC, 1,362,895 raw messages, `data/slice.manifest.json`) at 20 times real
  time, which takes 6 minutes. (c) Main matrix: 2 engines x 3 disorder levels x 3 watermark
  delays x 3 repetitions = 54 runs. (d) Input rate is varied separately at one disorder level
  and one delay (replay speeds 60 and 180). (e) Failure runs: one kill per run, 3 repetitions
  per engine.
- **Consequences.** Per-workload latency is measured while the other two workloads run in the
  same engine, under the same total limit. This is equal for both engines but it is not the
  latency of a workload running alone. Flink reads the topic once for all three workloads (one
  job, one source); Spark runs three queries with one Kafka reader each. That is how each
  engine naturally runs several outputs, and it is stated wherever results appear.
  Compressing time by 20 also compresses the engines' commit interval in event time: 5 s of
  wall clock is 100 s of event time. This makes Spark's per-batch watermark coarser than it
  would be in real time (LIMITATIONS.md).

## ADR-006: W4 (geofence events) is not built in this version

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item. ADR-004 stays the plan for W4.
- **Context.** Enter and exit events need, for every report, the zone of the vessel's previous
  report in event-time order. Flink SQL can express this (`LAG` over an event-time `OVER`
  window). Spark Structured Streaming has no ordered window function on a stream; it would need
  hand-written state code (`transformWithState`) that buffers and sorts reports until the
  watermark. The two implementations would not be "the same logic", and ADR-004 also requires
  polygons approved by the author, which do not exist yet.
- **Decision.** Build W1 to W3 properly and leave W4 out. Do not ship a W4 that only one
  engine runs or whose two versions cannot be shown to be equivalent.
- **Consequences.** The repository answers the research question for filter, dedupe, tumbling
  and session windows, not for stateful per-key event detection. Stated in LIMITATIONS.md.

## ADR-007: The end-of-input marker is a valid report

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item.
- **Context.** Windows close only when the watermark passes them, so the last windows of a
  finite replay never close without a final push. The first marker was an invalid report
  (MMSI 0). Flink closed everything; Spark closed nothing after the marker: its W3 sink stayed
  empty. Spark's optimizer moves the validity filter below the watermark operator, so rows that
  fail the filter never move Spark's watermark. In Flink the watermark is taken in the source,
  before any filter.
- **Decision.** The marker is a valid Class A report of the reserved MMSI 799999999 (not
  present in the slice) with an event time 3 hours after the slice.
- **Consequences.** Both engines flush. The same optimizer behaviour also means that during a
  run Spark's watermark follows valid reports only and Flink's follows all reports. In this
  data both kinds arrive every second, so the difference is at most about a second of event
  time; it is a real difference between the engines and is not hidden.

## ADR-008: Visibility is measured by a watcher, and latency is reported in two forms

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item.
- **Decision.** A separate process polls the sink folder every 0.2 s and records when a file
  becomes visible to a correct reader: the rename of a Flink part file, or the appearance of
  the Spark metadata log entry that lists the file. Latency of an output row is that time minus
  (a) *raw*: the intended send time of the last message of its window, and (b) *excess*: the
  intended send time of the first message that lets a single global watermark pass the end of
  the window. Latency is computed only for rows that equal the truth. Windows that are closed
  only by the end-of-input marker are left out of the excess latency.
- **Why two forms.** Raw latency includes the watermark delay itself, which is a setting, not
  engine behaviour. Excess latency is what the engine adds after the window *could* close.
- **Consequences.** The intended send time comes from the recorded stream, not from the
  producer's clock at send, so a late producer cannot hide latency (no coordinated omission).
  Resolution is the 0.2 s poll. Both latencies include the commit interval (5 s for both).

## ADR-009: Spark runs in local mode in one container

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item.
- **Decision.** Spark runs driver and executor in one JVM (`local[2]`) in a container with
  2.5 CPUs and 3072 MB. Flink runs a job manager (0.5 CPU, 1024 MB) and a task manager
  (2 CPUs, 2048 MB). The totals are equal and are checked by `aisbench check-fairness`.
- **Consequences.** In the failure runs "kill the worker" means different things: for Flink the
  task manager is killed and the job manager restarts the job from the last checkpoint; for
  Spark the whole application is killed and submitted again with the same checkpoint
  location. Recovery times are therefore not like for like, and are reported with this caveat.

## ADR-010: Injected disorder

- **Date:** 2026-12-02 · **Status:** accepted as a batch by the author on 2026-12-09, on Claude's recommendation ("Do it all the things Make all FInal steps Finished everything"); not reviewed item by item.
- **Decision.** Delays are in event-time seconds. *moderate*: 10% of messages delayed by an
  exponential delay with mean 30 s; *heavy*: 30% delayed, mean 120 s; both capped at 900 s. 1%
  of messages get a second copy that arrives later. *none*: file order, no copies. Watermark
  delays are 10 s, 60 s and 300 s. The seed is fixed (20261026).
- **Consequences.** The distributions are invented for the experiment; real AIS network delays
  were not measured (RESEARCH.md, section 8). The numbers were chosen so that the three
  watermark delays fall below, near and above the typical injected delay.
