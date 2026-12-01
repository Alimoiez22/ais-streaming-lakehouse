# Workloads

Three workloads run in both engines with the same logic and the same constants. The constants
live in `config/experiments.yaml`; `aisbench render` writes them into the Flink SQL
(`flink_jobs/workloads.sql.tmpl`) and into the parameter file of the Spark job
(`spark_jobs/workloads.py`). A test checks that both engines receive identical values.

All three are event-time window aggregations that emit **one final row per window, after the
watermark has passed the end of the window** (Flink window table functions; Spark Append mode).
A message that arrives after its window was emitted is dropped. That is the behaviour the
experiments measure.

## Input message

One JSON object per Kafka message, keyed to a partition by `mmsi mod partitions`.

| Field | Type | Meaning |
|---|---|---|
| `msg_id` | integer | unique per message; injected copies get their own id, larger than every original |
| `source_row` | integer | row number in the DMA file (traceable to Project 1's `row_id`) |
| `mmsi` | integer or null | vessel identifier |
| `event_ms` | integer | event time, milliseconds since the epoch (UTC), from the DMA `# Timestamp` column |
| `mobile_type` | text | DMA "Type of mobile" |
| `lat`, `lon`, `sog`, `cog` | number or null | position, speed over ground (knots), course |

## Validity rules (used by all three workloads)

The streaming form of Project 1's cleaning rules 2 to 4:

1. `mobile_type` is `Class A` or `Class B` (rule 2, non-vessel transmitters removed);
2. `mmsi` between 200000000 and 799999999 (rule 3);
3. `lat` between 53 and 59 and `lon` between 2 and 17 (rule 4; also removes the 91/181
   "not available" codes and missing positions).

Not in the stream: rule 1 and rule 5 are covered by W1's dedupe (below). Rule 6 (position
jumps) needs the *next* report of the vessel and is not evaluated in the stream.

## W1: clean and dedupe

Inside each **60-second** tumbling window, for each `(mmsi, event_ms)`, keep the message with
the **smallest `msg_id`** and output its fields.

- Why this key: two reports of one vessel with the same timestamp are either exact duplicates
  (38% of the raw DMA rows, Project 1) or two readings in the same second; Project 1 keeps the
  first in file order (rules 1 and 5). The smallest `msg_id` is the first in file order.
- Why a window: the key contains the event time, so all copies of a report always fall in the
  same window. The dedupe is therefore exact for every copy that arrives before the window is
  emitted, and no state is kept after that.
- Flink: window Top-N with `ROW_NUMBER() ... ORDER BY msg_id` and `rn <= 1`.
  Spark: `groupBy(window, mmsi, event_ms)` with `min(struct(msg_id, ...))`.
- Neither engine's own dedupe operator is used (`dropDuplicatesWithinWatermark` in Spark, the
  rowtime deduplication in Flink), because their state and lateness rules differ from each
  other; the windowed form is the one definition both engines can run identically.

Output: `mmsi, event_ms, msg_id, source_row, lat, lon, sog, cog`. Key: `(mmsi, event_ms)`.

## W2: per-vessel tumbling windows

For each vessel and each **5-minute** tumbling window: number of valid messages (`n_msgs`,
copies included), sum and maximum of the reported speed (`sum_sog`, `max_sog`; NULL speeds are
ignored, and both are NULL if the vessel reported no speed in the window).

Output: `mmsi, win_start_ms, n_msgs, sum_sog, max_sog`. Key: `(mmsi, win_start_ms)`.

`n_msgs` counts copies on purpose: it makes every dropped late message visible as a wrong count.

## W3: trip segmentation

A trip is a **session window** per vessel: consecutive valid messages belong to the same trip
while the silence between them is **at most 30 minutes** (the gap Project 1 uses for its
MobilityDB trips).

- Boundary rule, verified in both engines on the fixture (`tests/test_truth.py`,
  `tests/test_integration.py`): two messages exactly 30 minutes apart are in the **same** trip;
  30 minutes and one second apart are in **different** trips.
- A single message is a trip of one message.

Output: `mmsi, session_start_ms, session_end_ms, n_msgs`, where `session_end_ms` is the event
time of the last message plus the gap. Key: `(mmsi, session_start_ms)`.

A late message that is dropped can remove a report from a trip, shorten it, or split what the
truth sees as one trip into two. The comparator reports these as mismatches and extra rows.

## End of input

After the last message the producer sends one marker per partition: a valid report of the
reserved vessel id 799999999 with an event time three hours after the slice. It moves the
watermark past every open window, so both engines emit everything. The marker's own windows
never close, so it produces no output. The marker has to be a *valid* report: Spark applies
filters before it computes the watermark, so a marker that failed the validity rules never
moved Spark's watermark (found in the first smoke test, ADR-007).

## Sinks

Parquet with Snappy compression, partitioned by the hour of the window (`hr=<0..23>`), in a
Docker volume: `/lake/out/<run>/<workload>/hr=<h>/part-*`.

A reader must respect each engine's commit protocol (`src/aisbench/sinkread.py`):

- Flink writes hidden in-progress files and renames them when a checkpoint completes.
  Committed = visible `part-*` files.
- Spark lists the files of each committed micro-batch in `_spark_metadata/`. Committed =
  files named in that log. A `part-*` file that is on disk but not in the log must not be read.

## W4 (geofence enter and exit events): not built

The brief also defines W4. It is not implemented. The reasons and what it would take are in
`docs/LIMITATIONS.md` and ADR-006.
