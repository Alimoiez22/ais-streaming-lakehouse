"""Exact ground truth for W1 to W3, computed by DuckDB over the recorded stream.

The truth has no watermark: every message counts, however late it arrives. It is what a
batch job would compute over the same input. A second, "ideal watermark" result says what
an engine with one global watermark that advances on every message would output, so that
an expected watermark drop can be told apart from an engine fault.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from aisbench.config import Config


def valid_predicate(v: dict[str, Any]) -> str:
    """The validity rules as a SQL predicate (same constants as both engine jobs)."""
    types = ", ".join("'" + str(t).replace("'", "''") + "'" for t in v["mobile_types"])
    return (
        f"mobile_type IN ({types}) AND mmsi BETWEEN {int(v['mmsi_min'])} AND {int(v['mmsi_max'])} "
        f"AND lat BETWEEN {float(v['lat_min'])} AND {float(v['lat_max'])} "
        f"AND lon BETWEEN {float(v['lon_min'])} AND {float(v['lon_max'])}"
    )


def create_truth(con: duckdb.DuckDBPyConnection, cfg: Config, stream_path: Path | str,
                 watermark_s: int | None = None) -> None:
    """Create tables truth_w1, truth_w2, truth_w3 (and ideal_w1, ideal_w2 if a delay is given)."""
    w = cfg.workloads
    dedupe_ms = w["dedupe_window_s"] * 1000
    tumble_ms = w["tumble_window_s"] * 1000
    gap_ms = w["session_gap_s"] * 1000
    path = Path(stream_path).as_posix()
    con.execute(
        f"""
        CREATE OR REPLACE TABLE valid AS
        SELECT msg_id, source_row, is_dup, mmsi, event_ms, arrival_ms, lat, lon, sog, cog
        FROM read_parquet('{path}')
        WHERE {valid_predicate(cfg.validity)}
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TABLE truth_w1 AS
        SELECT mmsi, event_ms, arg_min(msg_id, msg_id) AS msg_id,
               arg_min_null(source_row, msg_id) AS source_row,
               arg_min_null(lat, msg_id) AS lat, arg_min_null(lon, msg_id) AS lon,
               arg_min_null(sog, msg_id) AS sog, arg_min_null(cog, msg_id) AS cog,
               count(*) AS n_copies, max(arrival_ms) AS last_arrival_ms
        FROM valid GROUP BY mmsi, event_ms
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE truth_w2 AS
        SELECT mmsi, event_ms // {tumble_ms} * {tumble_ms} AS win_start_ms,
               count(*) AS n_msgs, sum(sog) AS sum_sog, max(sog) AS max_sog,
               max(arrival_ms) AS last_arrival_ms
        FROM valid GROUP BY 1, 2
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE truth_w3 AS
        WITH marked AS (
            SELECT mmsi, event_ms, arrival_ms,
                   CASE WHEN event_ms - lag(event_ms) OVER w > {gap_ms} THEN 1 ELSE 0 END AS new_s
            FROM valid
            WINDOW w AS (PARTITION BY mmsi ORDER BY event_ms)
        ),
        numbered AS (
            SELECT *, sum(new_s) OVER (PARTITION BY mmsi ORDER BY event_ms
                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s
            FROM marked
        )
        SELECT mmsi, min(event_ms) AS session_start_ms, max(event_ms) + {gap_ms} AS session_end_ms,
               count(*) AS n_msgs, max(arrival_ms) AS last_arrival_ms
        FROM numbered GROUP BY mmsi, s
        """
    )
    if watermark_s is None:
        return
    # Ideal watermark: max event time of all EARLIER messages (any partition, valid or not,
    # as the watermark is taken at the source), minus the delay. A message is late for a
    # window when the watermark has already reached the end of that window.
    con.execute(
        f"""
        CREATE OR REPLACE TABLE ideal_valid AS
        WITH ordered AS (
            SELECT msg_id, event_ms,
                   max(event_ms) OVER (ORDER BY arrival_ms, msg_id
                                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
                   - {int(watermark_s) * 1000} AS wm_ms
            FROM read_parquet('{path}')
        )
        SELECT v.*, coalesce(o.wm_ms, -1) AS wm_ms,
               coalesce(o.wm_ms, -1) >= v.event_ms // {dedupe_ms} * {dedupe_ms} + {dedupe_ms}
                   AS late_w1,
               coalesce(o.wm_ms, -1) >= v.event_ms // {tumble_ms} * {tumble_ms} + {tumble_ms}
                   AS late_w2
        FROM valid v JOIN ordered o USING (msg_id)
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TABLE ideal_w1 AS
        SELECT mmsi, event_ms, min(msg_id) AS msg_id FROM ideal_valid WHERE NOT late_w1
        GROUP BY mmsi, event_ms
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE ideal_w2 AS
        SELECT mmsi, event_ms // {tumble_ms} * {tumble_ms} AS win_start_ms, count(*) AS n_msgs
        FROM ideal_valid WHERE NOT late_w2 GROUP BY 1, 2
        """
    )
