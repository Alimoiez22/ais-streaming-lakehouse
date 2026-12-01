"""The comparator and the commit-aware sink reader, on hand-made sink folders."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from aisbench.compare import compare_run
from aisbench.config import Config
from aisbench.sinkread import committed_files, uncommitted_files
from aisbench.truth import create_truth

COLUMNS = {
    "w1": "mmsi, event_ms, msg_id, source_row, lat, lon, sog, cog",
    "w2": "mmsi, win_start_ms, n_msgs, sum_sog, max_sog",
    "w3": "mmsi, session_start_ms, session_end_ms, n_msgs",
}


def write_sink(cfg: Config, stream: Path, root: Path, engine: str, edit: dict[str, str] | None = None
               ) -> None:
    """Write the truth as if an engine had produced it; `edit` maps a workload to a SELECT."""
    con = duckdb.connect()
    create_truth(con, cfg, stream)
    for name, cols in COLUMNS.items():
        folder = root / name / "hr=6"
        folder.mkdir(parents=True)
        query = (edit or {}).get(name, f"SELECT {cols} FROM truth_{name}")
        part = folder / "part-00000-test.snappy.parquet"
        con.execute(f"COPY ({query}) TO '{part.as_posix()}' (FORMAT parquet)")
        if engine == "spark":
            meta = root / name / "_spark_metadata"
            meta.mkdir()
            entry = {"path": f"file://{part.as_posix()}", "size": 1, "isDir": False, "action": "add"}
            (meta / "0").write_text("v1\n" + json.dumps(entry) + "\n")


def result(rows: list[dict], workload: str) -> dict:
    return next(r for r in rows if r["workload"] == workload)


@pytest.mark.parametrize("engine", ["flink", "spark"])
def test_perfect_output_is_all_exact(cfg: Config, stream_files: dict, tmp_path: Path,
                                     engine: str) -> None:
    write_sink(cfg, stream_files["moderate"], tmp_path / "out", engine)
    rows = compare_run(cfg, engine, tmp_path / "out", stream_files["moderate"], "medium", None,
                       None, tmp_path / "res")
    for r in rows:
        assert r["exact"] == r["truth_rows"] > 0
        assert r["mismatch"] == r["missing"] == r["extra"] == r["duplicate_rows"] == 0
        assert r["exact_share"] == 1.0
    assert (tmp_path / "res" / "correctness.csv").exists()


def test_missing_extra_mismatch_and_duplicates_are_counted(cfg: Config, stream_files: dict,
                                                           tmp_path: Path) -> None:
    edit = {
        # drop 3 windows, change the count of 2, add 1 that does not exist, repeat 4 rows
        "w2": """
            WITH t AS (SELECT mmsi, win_start_ms, n_msgs, sum_sog, max_sog,
                              row_number() OVER (ORDER BY mmsi, win_start_ms) AS i FROM truth_w2)
            SELECT mmsi, win_start_ms, n_msgs + (i IN (4, 5))::INT AS n_msgs, sum_sog, max_sog
            FROM t WHERE i > 3
            UNION ALL SELECT 219999999, 0, 1, 1.0, 1.0
            UNION ALL SELECT mmsi, win_start_ms, n_msgs, sum_sog, max_sog FROM t WHERE i BETWEEN 10 AND 13
        """,
    }
    write_sink(cfg, stream_files["none"], tmp_path / "out", "flink", edit)
    rows = compare_run(cfg, "flink", tmp_path / "out", stream_files["none"], "medium", None, None,
                       tmp_path / "res")
    w2 = result(rows, "w2")
    assert (w2["missing"], w2["mismatch"], w2["extra"], w2["duplicate_rows"]) == (3, 2, 1, 4)
    assert w2["exact"] == w2["truth_rows"] - 5
    assert result(rows, "w1")["exact_share"] == 1.0


def test_split_session_shows_as_mismatch_and_extra(cfg: Config, stream_files: dict,
                                                   tmp_path: Path) -> None:
    """A dropped late message can cut one trip in two: one wrong row and one extra row."""
    edit = {"w3": """
        SELECT mmsi, session_start_ms, session_end_ms - 60000 AS session_end_ms, n_msgs - 1 AS n_msgs
        FROM truth_w3 WHERE mmsi = 219000001
        UNION ALL SELECT 219000001, max(session_end_ms), max(session_end_ms) + 1, 1
        FROM truth_w3 WHERE mmsi = 219000001
        UNION ALL SELECT mmsi, session_start_ms, session_end_ms, n_msgs FROM truth_w3
        WHERE mmsi <> 219000001"""}
    write_sink(cfg, stream_files["none"], tmp_path / "out", "flink", edit)
    w3 = result(compare_run(cfg, "flink", tmp_path / "out", stream_files["none"], "medium", None,
                            None, tmp_path / "res"), "w3")
    assert (w3["mismatch"], w3["extra"], w3["missing"]) == (1, 1, 0)


def test_null_speed_sums_compare_equal(cfg: Config, stream_files: dict, tmp_path: Path) -> None:
    """Vessel 265000005 never reports a speed: NULL sums must count as equal, not as a mismatch."""
    write_sink(cfg, stream_files["none"], tmp_path / "out", "flink")
    w2 = result(compare_run(cfg, "flink", tmp_path / "out", stream_files["none"], "medium", None,
                            None, tmp_path / "res"), "w2")
    assert w2["mismatch"] == 0


def test_flink_reader_ignores_in_progress_files(tmp_path: Path) -> None:
    folder = tmp_path / "w1" / "hr=6"
    folder.mkdir(parents=True)
    (folder / "part-abc-0-0").write_bytes(b"x")
    (folder / ".part-abc-0-1.inprogress.1234").write_bytes(b"x")
    assert [Path(f).name for f in committed_files("flink", tmp_path / "w1")] == ["part-abc-0-0"]
    assert len(uncommitted_files("flink", tmp_path / "w1")) == 1


def test_spark_reader_trusts_only_the_metadata_log(tmp_path: Path) -> None:
    sink = tmp_path / "w2"
    folder = sink / "hr=6"
    folder.mkdir(parents=True)
    good, orphan = folder / "part-0-good.snappy.parquet", folder / "part-0-orphan.snappy.parquet"
    good.write_bytes(b"x")
    orphan.write_bytes(b"x")   # written by a batch that never committed
    meta = sink / "_spark_metadata"
    meta.mkdir()
    (meta / "0").write_text(
        "v1\n" + json.dumps({"path": f"file://{good.as_posix()}", "action": "add"}) + "\n")
    (meta / ".0.crc").write_text("ignored")
    assert committed_files("spark", sink) == [good.as_posix()]
    assert uncommitted_files("spark", sink) == [orphan.as_posix()]


def test_empty_sink_is_all_missing(cfg: Config, stream_files: dict, tmp_path: Path) -> None:
    (tmp_path / "out").mkdir()
    rows = compare_run(cfg, "spark", tmp_path / "out", stream_files["none"], "medium", None, None,
                       tmp_path / "res")
    for r in rows:
        assert r["output_rows"] == 0 and r["missing"] == r["truth_rows"] and r["exact_share"] == 0.0
