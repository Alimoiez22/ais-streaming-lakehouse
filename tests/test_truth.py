"""The DuckDB ground truth, checked against a second, independent implementation in Python."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from aisbench.config import Config
from aisbench.truth import create_truth


def is_valid(cfg: Config, r: dict[str, Any]) -> bool:
    v = cfg.validity
    return (r["mobile_type"] in v["mobile_types"] and r["mmsi"] is not None
            and v["mmsi_min"] <= r["mmsi"] <= v["mmsi_max"]
            and r["lat"] is not None and v["lat_min"] <= r["lat"] <= v["lat_max"]
            and r["lon"] is not None and v["lon_min"] <= r["lon"] <= v["lon_max"])


def reference(cfg: Config, stream: pa.Table) -> dict[str, Any]:
    """W1 to W3 computed with plain Python loops."""
    rows = [r for r in stream.to_pylist() if is_valid(cfg, r)]
    w = cfg.workloads
    w1: dict[tuple[int, int], dict[str, Any]] = {}
    for r in sorted(rows, key=lambda r: r["msg_id"]):
        w1.setdefault((r["mmsi"], r["event_ms"]), r)
    w2: dict[tuple[int, int], list[Any]] = defaultdict(lambda: [0, None, None])
    size = w["tumble_window_s"] * 1000
    for r in rows:
        cell = w2[(r["mmsi"], r["event_ms"] // size * size)]
        cell[0] += 1
        if r["sog"] is not None:
            cell[1] = (cell[1] or 0.0) + r["sog"]
            cell[2] = r["sog"] if cell[2] is None else max(cell[2], r["sog"])
    gap = w["session_gap_s"] * 1000
    by_ship: dict[int, list[int]] = defaultdict(list)
    for r in rows:
        by_ship[r["mmsi"]].append(r["event_ms"])
    w3: dict[tuple[int, int], tuple[int, int]] = {}
    for mmsi, times in by_ship.items():
        times.sort()
        start, last, n = times[0], times[0], 0
        for t in times:
            if t - last > gap:
                w3[(mmsi, start)] = (last + gap, n)
                start, n = t, 0
            last, n = t, n + 1
        w3[(mmsi, start)] = (last + gap, n)
    return {"valid": len(rows), "w1": w1, "w2": dict(w2), "w3": w3}


@pytest.fixture(scope="module", params=["none", "moderate", "heavy"])
def both(request: pytest.FixtureRequest, cfg: Config, streams: dict[str, pa.Table],
         stream_files: dict[str, Path]) -> tuple[duckdb.DuckDBPyConnection, dict[str, Any]]:
    con = duckdb.connect()
    create_truth(con, cfg, stream_files[request.param], watermark_s=60)
    return con, reference(cfg, streams[request.param])


def test_valid_row_count(both: tuple) -> None:
    con, ref = both
    assert con.execute("SELECT count(*) FROM valid").fetchone()[0] == ref["valid"]


def test_w1_keeps_the_first_copy(both: tuple) -> None:
    con, ref = both
    got = {(m, e): (i, lat, lon, sog) for m, e, i, lat, lon, sog in con.execute(
        "SELECT mmsi, event_ms, msg_id, lat, lon, sog FROM truth_w1").fetchall()}
    want = {k: (r["msg_id"], r["lat"], r["lon"], r["sog"]) for k, r in ref["w1"].items()}
    assert got == want


def test_w2_window_aggregates(both: tuple) -> None:
    con, ref = both
    got = {(m, s): (n, total, top) for m, s, n, total, top in con.execute(
        "SELECT mmsi, win_start_ms, n_msgs, sum_sog, max_sog FROM truth_w2").fetchall()}
    assert got.keys() == ref["w2"].keys()
    for key, (n, total, top) in ref["w2"].items():
        assert got[key][0] == n and got[key][2] == top
        assert (got[key][1] is None and total is None) or got[key][1] == pytest.approx(total)


def test_w3_sessions(both: tuple) -> None:
    con, ref = both
    got = {(m, s): (e, n) for m, s, e, n in con.execute(
        "SELECT mmsi, session_start_ms, session_end_ms, n_msgs FROM truth_w3").fetchall()}
    assert got == ref["w3"]


def test_every_valid_message_is_counted_once(both: tuple) -> None:
    con, ref = both
    for table, col in (("truth_w1", "n_copies"), ("truth_w2", "n_msgs"), ("truth_w3", "n_msgs")):
        assert con.execute(f"SELECT sum({col}) FROM {table}").fetchone()[0] == ref["valid"]


def test_session_gap_edge_cases(cfg: Config, stream_files: dict[str, Path]) -> None:
    """Exactly the gap apart = same trip; one second more would split (as in both engines)."""
    con = duckdb.connect()
    create_truth(con, cfg, stream_files["none"])
    sessions = dict(con.execute(
        "SELECT mmsi, count(*) FROM truth_w3 GROUP BY 1").fetchall())
    assert sessions[219000002] == 2   # silent for longer than the gap
    assert sessions[219000003] == 1   # silent for exactly the gap
    assert sessions[219000004] == 1   # silent for one second less than the gap
    assert sessions[219000006] == 1   # a single report is a session of one


def test_invalid_reports_never_reach_the_truth(cfg: Config, stream_files: dict[str, Path]) -> None:
    con = duckdb.connect()
    create_truth(con, cfg, stream_files["none"])
    ships = {m for (m,) in con.execute("SELECT DISTINCT mmsi FROM valid").fetchall()}
    assert ships == {219000001, 219000002, 219000003, 219000004, 265000005, 219000006, 219000007}


def test_ideal_watermark_drops_nothing_without_disorder(cfg: Config,
                                                        stream_files: dict[str, Path]) -> None:
    con = duckdb.connect()
    create_truth(con, cfg, stream_files["none"], watermark_s=10)
    assert con.execute("SELECT count(*) FROM ideal_valid WHERE late_w1 OR late_w2").fetchone()[0] == 0


def test_ideal_watermark_drops_less_with_a_longer_delay(cfg: Config,
                                                        stream_files: dict[str, Path]) -> None:
    late = []
    for delay in (10, 60, 300, 3600):
        con = duckdb.connect()
        create_truth(con, cfg, stream_files["heavy"], watermark_s=delay)
        late.append(con.execute("SELECT count(*) FROM ideal_valid WHERE late_w1").fetchone()[0])
    assert late == sorted(late, reverse=True) and late[0] > 0 and late[-1] == 0


def test_w1_keeps_a_null_of_the_first_copy(cfg: Config, streams: dict[str, pa.Table],
                                           tmp_path: Path) -> None:
    """Two different reports with one key: the first one's missing speed must stay missing.

    DuckDB's arg_min skips NULL arguments and would take the speed of the second report;
    both engines keep the first report as it is (19 such keys in the real 2-hour slice).
    """
    import pyarrow.parquet as pq

    base = next(r for r in streams["none"].to_pylist() if is_valid(cfg, r))
    first = {**base, "msg_id": 1, "source_row": 1, "sog": None, "cog": None}
    second = {**base, "msg_id": 2, "source_row": 2, "sog": 7.5, "cog": 90.0}
    path = tmp_path / "two.parquet"
    pq.write_table(pa.Table.from_pylist([second, first], schema=streams["none"].schema), path)
    con = duckdb.connect()
    create_truth(con, cfg, path)
    assert con.execute("SELECT msg_id, source_row, sog, cog FROM truth_w1").fetchall() == [
        (1, 1, None, None)]
