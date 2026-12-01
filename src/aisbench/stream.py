"""Build the recorded stream: the exact list of messages a run will publish, in order.

The stream is built once per disorder level from the slice and a seed, and written to
Parquet. The producer replays this file and the ground truth reads the same file, so both
engines and the truth see identical input (PROJECT_BRIEF.md, section 3).

Model (event-time seconds):
  - A message is created at its event time. With probability `late_share` it is delayed by
    Exponential(mean_s), capped at `cap_s`. Its arrival time is event time + delay.
  - With probability `dup_share` a second copy of the message is sent, arriving
    Exponential(dup_mean_s) after the first copy (also capped). The copy has its own
    `msg_id` and `is_dup = true`, so injected duplicates can be told apart from the
    duplicates that are already in the DMA file.
  - Messages are sent in order of arrival time; ties keep `msg_id` order.
  - The Kafka partition is `mmsi mod partitions` (NULL MMSI goes to partition 0), so all
    messages of one vessel stay in one partition.
"""

from __future__ import annotations

import json
import zlib
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from aisbench.config import Config, Disorder
from aisbench.prepare import sha256_file

STREAM_COLUMNS = [
    "msg_id",
    "source_row",
    "is_dup",
    "partition",
    "arrival_ms",
    "event_ms",
    "mobile_type",
    "mmsi",
    "lat",
    "lon",
    "sog",
    "cog",
]


def _rng(seed: int, name: str) -> np.random.Generator:
    """One independent generator per disorder level, derived from the seed."""
    return np.random.default_rng([seed, zlib.crc32(name.encode())])


def draw_delays_ms(
    rng: np.random.Generator, n: int, share: float, mean_s: float, cap_s: float
) -> np.ndarray:
    """Delay per message in whole milliseconds; 0 for messages that are not delayed."""
    if share <= 0 or mean_s <= 0 or n == 0:
        return np.zeros(n, dtype=np.int64)
    chosen = rng.random(n) < share
    delay = np.minimum(rng.exponential(mean_s, n), cap_s)
    return np.where(chosen, np.rint(delay * 1000), 0).astype(np.int64)


def build_stream(slice_table: pa.Table, disorder: Disorder, seed: int, partitions: int) -> pa.Table:
    """Return the recorded stream for one disorder level."""
    n = slice_table.num_rows
    rng = _rng(seed, disorder.name)
    event_ms = slice_table["event_ms"].to_numpy()
    delay_ms = draw_delays_ms(rng, n, disorder.late_share, disorder.mean_s, disorder.cap_s)

    is_copied = rng.random(n) < disorder.dup_share if disorder.dup_share > 0 else np.zeros(n, bool)
    copy_idx = np.flatnonzero(is_copied)
    copy_extra = np.minimum(rng.exponential(max(disorder.dup_mean_s, 1e-9), copy_idx.size),
                            disorder.cap_s)
    copy_delay_ms = np.minimum(
        delay_ms[copy_idx] + np.rint(copy_extra * 1000).astype(np.int64), int(disorder.cap_s * 1000)
    )

    idx = np.concatenate([np.arange(n), copy_idx])
    msg_id = np.arange(1, idx.size + 1, dtype=np.int64)
    is_dup = np.concatenate([np.zeros(n, bool), np.ones(copy_idx.size, bool)])
    arrival_ms = event_ms[idx] + np.concatenate([delay_ms, copy_delay_ms])

    order = np.lexsort((msg_id, arrival_ms))
    taken = slice_table.take(pa.array(idx[order]))
    mmsi = np.nan_to_num(taken["mmsi"].to_numpy(zero_copy_only=False).astype(float), nan=0.0)
    partition = mmsi.astype(np.int64) % partitions
    return pa.table(
        {
            "msg_id": msg_id[order],
            "source_row": taken["source_row"],
            "is_dup": is_dup[order],
            "partition": partition.astype(np.int32),
            "arrival_ms": arrival_ms[order],
            "event_ms": taken["event_ms"],
            "mobile_type": taken["mobile_type"],
            "mmsi": taken["mmsi"],
            "lat": taken["lat"],
            "lon": taken["lon"],
            "sog": taken["sog"],
            "cog": taken["cog"],
        }
    )


def stream_stats(stream: pa.Table) -> dict[str, object]:
    """Statistics of the recorded stream that the tests and the docs rely on."""
    arrival = stream["arrival_ms"].to_numpy()
    event = stream["event_ms"].to_numpy()
    delay_s = (arrival - event) / 1000.0
    running_max = np.maximum.accumulate(event)
    behind_s = (running_max - event) / 1000.0
    n = len(arrival)
    return {
        "messages": n,
        "injected_duplicates": int(np.sum(stream["is_dup"].to_numpy(zero_copy_only=False))),
        "delayed_share": float(np.mean(delay_s > 0)) if n else 0.0,
        "delay_mean_s_of_delayed": float(delay_s[delay_s > 0].mean()) if np.any(delay_s > 0) else 0.0,
        "delay_max_s": float(delay_s.max()) if n else 0.0,
        "out_of_order_share": float(np.mean(behind_s > 0)) if n else 0.0,
        "behind_max_event_p50_s": float(np.percentile(behind_s, 50)) if n else 0.0,
        "behind_max_event_p99_s": float(np.percentile(behind_s, 99)) if n else 0.0,
        "behind_max_event_max_s": float(behind_s.max()) if n else 0.0,
    }


def write_stream(cfg: Config, slice_path: Path, out_dir: Path, name: str) -> dict[str, object]:
    """Build one disorder level, write `<name>.parquet` and its manifest."""
    disorder = cfg.disorder(name)
    stream = build_stream(pq.read_table(slice_path), disorder, cfg.seed, cfg.partitions)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{name}.parquet"
    pq.write_table(stream, out, compression="zstd")
    manifest: dict[str, object] = {
        "disorder": name,
        "parameters": cfg.raw["disorder"][name],
        "seed": cfg.seed,
        "partitions": cfg.partitions,
        "slice_sha256": sha256_file(slice_path),
        "sha256": sha256_file(out),
        **stream_stats(stream),
    }
    out.with_suffix(".manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest
