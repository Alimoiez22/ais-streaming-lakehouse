"""Compare one run's committed sink output with the ground truth.

For every workload the comparator reports, by key:
  exact      key present in both, all values equal
  mismatch   key present in both, some value differs
  missing    key in the truth, not in the output
  extra      key in the output, not in the truth
  duplicate  output rows beyond the first for the same key
and, where a commit log exists, the visibility latency of the exact rows.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import duckdb

from aisbench.config import Config
from aisbench.sinkread import commit_times, committed_files, uncommitted_files
from aisbench.truth import create_truth

REL_TOL = 1e-9

# workload -> (key columns, value-equality predicate between o (output) and t (truth))
SPEC: dict[str, tuple[list[str], str]] = {
    "w1": (
        ["mmsi", "event_ms"],
        "o.msg_id = t.msg_id AND o.source_row = t.source_row "
        "AND o.lat IS NOT DISTINCT FROM t.lat AND o.lon IS NOT DISTINCT FROM t.lon "
        "AND o.sog IS NOT DISTINCT FROM t.sog AND o.cog IS NOT DISTINCT FROM t.cog",
    ),
    "w2": (
        ["mmsi", "win_start_ms"],
        "o.n_msgs = t.n_msgs AND o.max_sog IS NOT DISTINCT FROM t.max_sog AND ("
        "(o.sum_sog IS NULL AND t.sum_sog IS NULL) OR "
        f"abs(o.sum_sog - t.sum_sog) <= {REL_TOL} * greatest(1, abs(t.sum_sog)))",
    ),
    "w3": (
        ["mmsi", "session_start_ms"],
        "o.session_end_ms = t.session_end_ms AND o.n_msgs = t.n_msgs",
    ),
}
CLOSE_COLUMN = {
    "w1": "event_ms // {dedupe_ms} * {dedupe_ms} + {dedupe_ms}",
    "w2": "win_start_ms + {tumble_ms}",
    "w3": "session_end_ms",
}


def load_output(con: duckdb.DuckDBPyConnection, name: str, files: list[str],
                times: dict[str, float]) -> None:
    """Create table out_<name> from the committed files, with each row's commit time."""
    con.execute("CREATE OR REPLACE TABLE commit_t (filename VARCHAR, commit_s DOUBLE)")
    if times:
        con.executemany("INSERT INTO commit_t VALUES (?, ?)", list(times.items()))
    if not files:
        cols = {"w1": "mmsi BIGINT, event_ms BIGINT, msg_id BIGINT, source_row BIGINT, lat DOUBLE,"
                      " lon DOUBLE, sog DOUBLE, cog DOUBLE",
                "w2": "mmsi BIGINT, win_start_ms BIGINT, n_msgs BIGINT, sum_sog DOUBLE,"
                      " max_sog DOUBLE",
                "w3": "mmsi BIGINT, session_start_ms BIGINT, session_end_ms BIGINT, n_msgs BIGINT"}
        con.execute(f"CREATE OR REPLACE TABLE out_{name} ({cols[name]}, commit_s DOUBLE)")
        return
    listing = "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    con.execute(
        f"""
        CREATE OR REPLACE TABLE out_{name} AS
        SELECT r.* EXCLUDE (filename, hr), c.commit_s
        FROM read_parquet({listing}, filename = true, hive_partitioning = true,
                          union_by_name = true) r
        LEFT JOIN commit_t c ON c.filename = r.filename
        """
    )


def _one(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    row = con.execute(sql).fetchone()
    return row[0] if row else None


def compare_workload(con: duckdb.DuckDBPyConnection, name: str) -> dict[str, Any]:
    """Key-by-key comparison of out_<name> with truth_<name>."""
    keys, equal = SPEC[name]
    on = " AND ".join(f"o.{k} = t.{k}" for k in keys)
    key_list = ", ".join(keys)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE first_{name} AS
        SELECT * FROM out_{name}
        QUALIFY row_number() OVER (PARTITION BY {key_list} ORDER BY commit_s NULLS LAST) = 1
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE cmp_{name} AS
        SELECT {", ".join(f"coalesce(o.{k}, t.{k}) AS {k}" for k in keys)},
               CASE WHEN o.{keys[0]} IS NULL THEN 'missing'
                    WHEN t.{keys[0]} IS NULL THEN 'extra'
                    WHEN {equal} THEN 'exact' ELSE 'mismatch' END AS verdict,
               o.commit_s, t.last_arrival_ms{", t.session_end_ms" if name == "w3" else ""}
        FROM first_{name} o FULL OUTER JOIN truth_{name} t ON {on}
        """
    )
    counts = dict(con.execute(f"SELECT verdict, count(*) FROM cmp_{name} GROUP BY 1").fetchall())
    truth_rows = _one(con, f"SELECT count(*) FROM truth_{name}")
    out_rows = _one(con, f"SELECT count(*) FROM out_{name}")
    first_rows = _one(con, f"SELECT count(*) FROM first_{name}")
    exact = int(counts.get("exact", 0))
    return {
        "truth_rows": truth_rows,
        "output_rows": out_rows,
        "exact": exact,
        "mismatch": int(counts.get("mismatch", 0)),
        "missing": int(counts.get("missing", 0)),
        "extra": int(counts.get("extra", 0)),
        "duplicate_rows": out_rows - first_rows,
        "exact_share": exact / truth_rows if truth_rows else None,
    }


def add_message_counts(con: duckdb.DuckDBPyConnection, name: str, row: dict[str, Any]) -> None:
    """Messages counted by the output vs the truth (W2, W3) and the ideal-watermark result."""
    if name in ("w2", "w3"):
        row["truth_msgs"] = _one(con, f"SELECT coalesce(sum(n_msgs), 0) FROM truth_{name}")
        row["output_msgs"] = _one(con, f"SELECT coalesce(sum(n_msgs), 0) FROM first_{name}")
    has_ideal = _one(con, "SELECT count(*) FROM information_schema.tables "
                          "WHERE table_name = 'ideal_valid'")
    if not has_ideal:
        return
    if name == "w1":
        row["ideal_rows"] = _one(con, "SELECT count(*) FROM ideal_w1")
        row["ideal_late_msgs"] = _one(con, "SELECT count(*) FROM ideal_valid WHERE late_w1")
    if name == "w2":
        row["ideal_msgs"] = _one(con, "SELECT coalesce(sum(n_msgs), 0) FROM ideal_w2")
        row["ideal_late_msgs"] = _one(con, "SELECT count(*) FROM ideal_valid WHERE late_w2")
        row["ideal_exact"] = _one(
            con,
            "SELECT count(*) FROM truth_w2 t JOIN ideal_w2 i USING (mmsi, win_start_ms) "
            "WHERE t.n_msgs = i.n_msgs",
        )


def add_latency(con: duckdb.DuckDBPyConnection, cfg: Config, name: str, row: dict[str, Any],
                stream_path: Path, watermark_s: int, produce: dict[str, Any],
                result_dir: Path) -> None:
    """Visibility latency of exact rows: raw, and in excess of the earliest possible close."""
    w = cfg.workloads
    close_expr = CLOSE_COLUMN[name].format(dedupe_ms=w["dedupe_window_s"] * 1000,
                                           tumble_ms=w["tumble_window_s"] * 1000)
    start = float(produce["start_wall_epoch_s"])
    speed = float(produce["speed"])
    t0 = cfg.slice_start_ms
    flush_s = float(produce["flush_sent_at_s"])
    path = stream_path.as_posix()
    # Watermark steps: the first arrival at which the highest event time so far reaches a value.
    con.execute(
        f"""
        CREATE OR REPLACE TABLE wm_steps AS
        SELECT max_event_ms, min(arrival_ms) AS arrival_ms FROM (
            SELECT arrival_ms, max(event_ms) OVER (ORDER BY arrival_ms, msg_id) AS max_event_ms
            FROM read_parquet('{path}'))
        GROUP BY 1
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE lat_{name} AS
        WITH rows AS (
            SELECT c.*, {close_expr} + {watermark_s * 1000} AS need_ms
            FROM cmp_{name} c WHERE verdict = 'exact' AND commit_s IS NOT NULL
        ),
        need AS (
            SELECT n.need_ms, min(s.arrival_ms) AS close_arrival_ms
            FROM (SELECT DISTINCT need_ms FROM rows) n
            LEFT JOIN wm_steps s ON s.max_event_ms >= n.need_ms
            GROUP BY 1
        )
        SELECT r.commit_s - ({start} + (r.last_arrival_ms - {t0}) / 1000.0 / {speed}) AS raw_s,
               r.commit_s - ({start} + coalesce((n.close_arrival_ms - {t0}) / 1000.0 / {speed},
                                                {flush_s})) AS excess_s,
               n.close_arrival_ms IS NULL AS closed_by_flush
        FROM rows r JOIN need n USING (need_ms)
        """
    )
    stats = con.execute(
        f"""
        SELECT count(*), count(*) FILTER (WHERE NOT closed_by_flush),
               quantile_cont(raw_s, [0.5, 0.95, 0.99]),
               quantile_cont(excess_s, [0.5, 0.95, 0.99]) FILTER (WHERE NOT closed_by_flush),
               max(excess_s) FILTER (WHERE NOT closed_by_flush)
        FROM lat_{name}
        """
    ).fetchone()
    if not stats or not stats[0]:
        return
    row["latency_rows"] = stats[0]
    row["latency_rows_closed_by_watermark"] = stats[1]
    for label, values in (("raw", stats[2]), ("excess", stats[3])):
        if values:
            for q, v in zip(("p50", "p95", "p99"), values, strict=True):
                row[f"latency_{label}_{q}_s"] = round(v, 3)
    row["latency_excess_max_s"] = round(stats[4], 3) if stats[4] is not None else None
    con.execute(
        f"COPY (SELECT round(excess_s, 3) AS excess_s, round(raw_s, 3) AS raw_s, closed_by_flush "
        f"FROM lat_{name} USING SAMPLE reservoir(20000 ROWS) REPEATABLE (1)) "
        f"TO '{(result_dir / f'latency_{name}.csv').as_posix()}' (HEADER)"
    )


def compare_run(cfg: Config, engine: str, run_root: Path, stream_path: Path, watermark: str,
                watch_log: Path | None, produce_log: Path | None,
                result_dir: Path) -> list[dict[str, Any]]:
    """Compare W1 to W3 of one run; write `correctness.csv` and return its rows."""
    result_dir.mkdir(parents=True, exist_ok=True)
    watermark_s = cfg.watermark_s(watermark)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    create_truth(con, cfg, stream_path, watermark_s)
    produce = json.loads(produce_log.read_text()) if produce_log and produce_log.exists() else None
    rows: list[dict[str, Any]] = []
    for name in SPEC:
        sink = run_root / name
        files = committed_files(engine, sink)
        times = (commit_times(engine, run_root, name, watch_log)
                 if watch_log and watch_log.exists() else {})
        load_output(con, name, files, times)
        row: dict[str, Any] = {"engine": engine, "workload": name, "watermark_s": watermark_s,
                               "committed_files": len(files),
                               "uncommitted_files": len(uncommitted_files(engine, sink))}
        row.update(compare_workload(con, name))
        add_message_counts(con, name, row)
        if produce and times:
            add_latency(con, cfg, name, row, stream_path, watermark_s, produce, result_dir)
        rows.append(row)
    fields: list[str] = []
    for r in rows:
        fields.extend(k for k in r if k not in fields)
    with (result_dir / "correctness.csv").open("w", newline="") as fh:
        out = csv.DictWriter(fh, fieldnames=fields)
        out.writeheader()
        out.writerows(rows)
    return rows
