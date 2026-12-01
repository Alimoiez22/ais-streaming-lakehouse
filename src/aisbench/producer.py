"""Replay a recorded stream into Kafka on a fixed schedule (open loop).

Every message has an intended send time: run start + (arrival time - slice start) / speed.
The producer never waits for the engines, so a slow engine cannot slow the input down, and
latency is later measured from the INTENDED send time, not the actual one. This avoids
coordinated omission (RESEARCH.md, implication 8). The producer's own lag behind the
schedule is recorded, so a run in which the producer could not keep up can be rejected.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from confluent_kafka import Producer

from aisbench.config import Config

PAYLOAD_FIELDS = ["msg_id", "source_row", "mmsi", "event_ms", "mobile_type", "lat", "lon", "sog",
                  "cog"]


def encode_payloads(rows: dict[str, list[Any]]) -> list[bytes]:
    """JSON-encode every message once, before the clock starts."""
    n = len(rows["msg_id"])
    cols = [rows[f] for f in PAYLOAD_FIELDS]
    out: list[bytes] = []
    for i in range(n):
        out.append(
            json.dumps(
                {f: c[i] for f, c in zip(PAYLOAD_FIELDS, cols, strict=True)},
                separators=(",", ":"),
            ).encode()
        )
    return out


FLUSH_MMSI = 799999999


def flush_payload(partition: int, flush_ms: int) -> bytes:
    """End-of-input marker, one per partition.

    The marker is a VALID report of a reserved vessel id with an event time far after the
    slice. It has to pass the validity rules: Spark pushes filters below the watermark
    operator, so a marker that fails them would never move Spark's watermark. Its own
    windows never close (nothing follows it), so it produces no output in either engine.
    """
    return json.dumps(
        {"msg_id": -(partition + 1), "source_row": 0, "mmsi": FLUSH_MMSI, "event_ms": flush_ms,
         "mobile_type": "Class A", "lat": 56.0, "lon": 10.0, "sog": 0.0, "cog": 0.0},
        separators=(",", ":"),
    ).encode()


def replay(
    cfg: Config, stream_path: Path, topic: str, speed: float, log_path: Path,
    limit_event_s: float | None = None,
) -> dict[str, object]:
    """Publish the stream and the end-of-input markers; write and return the produce log."""
    table = pq.read_table(stream_path, columns=[*PAYLOAD_FIELDS, "arrival_ms", "partition"])
    if limit_event_s is not None:
        keep = table["arrival_ms"].to_numpy() < cfg.slice_start_ms + int(limit_event_s * 1000)
        table = table.filter(keep)
    rows = table.to_pydict()
    payloads = encode_payloads(rows)
    partitions = rows["partition"]
    offsets_s = (np.asarray(rows["arrival_ms"], dtype=np.int64) - cfg.slice_start_ms) / 1000.0 / speed
    n = len(payloads)

    producer = Producer(
        {
            "bootstrap.servers": cfg.raw["kafka"]["bootstrap"],
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "batch.num.messages": 10000,
            "queue.buffering.max.messages": 2000000,
            "compression.type": "lz4",
        }
    )
    errors: list[str] = []

    def on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            errors.append(str(err))

    lag_samples: list[float] = []
    start_wall = time.time()
    start = time.perf_counter()
    for i in range(n):
        due = offsets_s[i]
        now = time.perf_counter() - start
        if due > now:
            producer.poll(0)
            wait = due - (time.perf_counter() - start)
            if wait > 0:
                time.sleep(wait)
        if i % 1000 == 0:
            lag_samples.append(max(0.0, (time.perf_counter() - start) - due))
            producer.poll(0)
        producer.produce(topic, payloads[i], partition=partitions[i], on_delivery=on_delivery)
    replay_end_s = time.perf_counter() - start
    for p in range(cfg.partitions):
        producer.produce(topic, flush_payload(p, cfg.flush_ms), partition=p, on_delivery=on_delivery)
    producer.flush(120)
    end_s = time.perf_counter() - start

    lag = np.asarray(lag_samples) if lag_samples else np.zeros(1)
    log: dict[str, object] = {
        "topic": topic,
        "stream": stream_path.name,
        "speed": speed,
        "messages": n,
        "start_wall_epoch_s": start_wall,
        "scheduled_length_s": float(offsets_s[-1]) if n else 0.0,
        "replay_length_s": replay_end_s,
        "flush_sent_at_s": end_s,
        "mean_rate_msgs_per_s": n / replay_end_s if replay_end_s > 0 else 0.0,
        "producer_lag_p50_s": float(np.percentile(lag, 50)),
        "producer_lag_p99_s": float(np.percentile(lag, 99)),
        "producer_lag_max_s": float(lag.max()),
        "delivery_errors": len(errors),
    }
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(json.dumps(log, indent=2) + "\n")
    return log
