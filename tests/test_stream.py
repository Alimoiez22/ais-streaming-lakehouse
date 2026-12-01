"""The recorded stream: determinism and the statistics the experiments rely on."""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from aisbench.config import Config, Disorder
from aisbench.stream import build_stream, draw_delays_ms, stream_stats


def big_slice(cfg: Config, n: int = 200_000) -> pa.Table:
    """A plain slice large enough for the shares to be tested with tight bounds."""
    rng = np.random.default_rng(1)
    event = cfg.slice_start_ms + np.sort(rng.integers(0, 7200, n)) * 1000
    return pa.table({
        "source_row": np.arange(1, n + 1), "event_ms": event,
        "mobile_type": pa.array(["Class A"] * n), "mmsi": 219000000 + rng.integers(0, 500, n),
        "lat": np.full(n, 55.0), "lon": np.full(n, 10.0), "sog": np.full(n, 5.0),
        "cog": np.full(n, 0.0),
    })


def test_same_seed_same_stream(cfg: Config, slice_table: pa.Table) -> None:
    a = build_stream(slice_table, cfg.disorder("heavy"), cfg.seed, cfg.partitions)
    b = build_stream(slice_table, cfg.disorder("heavy"), cfg.seed, cfg.partitions)
    assert a.equals(b)


def test_other_seed_other_stream(cfg: Config, slice_table: pa.Table) -> None:
    a = build_stream(slice_table, cfg.disorder("heavy"), cfg.seed, cfg.partitions)
    b = build_stream(slice_table, cfg.disorder("heavy"), cfg.seed + 1, cfg.partitions)
    assert not a.equals(b)


def test_no_disorder_keeps_file_order(cfg: Config, streams: dict[str, pa.Table],
                                      slice_table: pa.Table) -> None:
    s = streams["none"]
    assert s.num_rows == slice_table.num_rows
    assert s["source_row"].to_pylist() == slice_table["source_row"].to_pylist()
    assert s["arrival_ms"].to_pylist() == s["event_ms"].to_pylist()
    assert not any(s["is_dup"].to_pylist())


def test_stream_is_sorted_by_arrival_and_never_early(streams: dict[str, pa.Table]) -> None:
    for s in streams.values():
        arrival = s["arrival_ms"].to_numpy()
        assert np.all(np.diff(arrival) >= 0)
        assert np.all(arrival >= s["event_ms"].to_numpy())


def test_message_ids_are_unique_and_copies_are_flagged(streams: dict[str, pa.Table],
                                                       slice_table: pa.Table) -> None:
    n = slice_table.num_rows
    for s in streams.values():
        ids = s["msg_id"].to_numpy()
        assert len(set(ids.tolist())) == len(ids)
        is_dup = s["is_dup"].to_numpy(zero_copy_only=False)
        assert np.all(ids[is_dup] > n) and np.all(ids[~is_dup] <= n)
        # every original message is present exactly once
        assert sorted(s["source_row"].to_numpy()[~is_dup].tolist()) == list(range(1, n + 1))


def test_copy_never_arrives_before_its_original(streams: dict[str, pa.Table]) -> None:
    s = streams["heavy"].to_pydict()
    first = {r: a for r, a, d in zip(s["source_row"], s["arrival_ms"], s["is_dup"], strict=True)
             if not d}
    for r, a, d in zip(s["source_row"], s["arrival_ms"], s["is_dup"], strict=True):
        if d:
            assert a >= first[r]


def test_one_vessel_one_partition(cfg: Config, streams: dict[str, pa.Table]) -> None:
    s = streams["moderate"].to_pydict()
    for mmsi, part in zip(s["mmsi"], s["partition"], strict=True):
        assert part == (0 if mmsi is None else mmsi % cfg.partitions)


def test_delay_shares_and_cap(cfg: Config) -> None:
    d = cfg.disorder("heavy")
    delays = draw_delays_ms(np.random.default_rng(7), 400_000, d.late_share, d.mean_s, d.cap_s)
    delayed = delays[delays > 0] / 1000
    assert abs(len(delayed) / len(delays) - d.late_share) < 0.01
    assert delays.max() <= d.cap_s * 1000
    # Mean of an exponential capped at c is mean * (1 - exp(-c / mean)).
    expected = d.mean_s * (1 - np.exp(-d.cap_s / d.mean_s))
    assert abs(delayed.mean() - expected) / expected < 0.03


def test_zero_share_means_zero_delay() -> None:
    assert not draw_delays_ms(np.random.default_rng(0), 1000, 0.0, 30, 900).any()


def test_stream_statistics_match_the_configuration(cfg: Config) -> None:
    table = big_slice(cfg)
    for name in ("moderate", "heavy"):
        d: Disorder = cfg.disorder(name)
        stats = stream_stats(build_stream(table, d, cfg.seed, cfg.partitions))
        n = table.num_rows
        assert abs(int(stats["injected_duplicates"]) / n - d.dup_share) < 0.002  # type: ignore[call-overload]
        assert float(stats["delay_max_s"]) <= d.cap_s  # type: ignore[arg-type]
        assert float(stats["out_of_order_share"]) > 0  # type: ignore[arg-type]


def test_written_stream_round_trips(cfg: Config, stream_files: dict, streams: dict) -> None:
    assert pq.read_table(stream_files["moderate"]).equals(streams["moderate"])
