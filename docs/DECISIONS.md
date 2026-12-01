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
