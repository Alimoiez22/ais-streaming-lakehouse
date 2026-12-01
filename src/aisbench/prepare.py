"""Cut one event-time slice out of the DMA daily CSV and store it as Parquet.

The slice keeps the eight columns the workloads need and the row's position in the
source file (`source_row`, 1-based, header not counted), so every message can be traced
back to the raw file and to Project 1's `row_id`.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import duckdb

from aisbench.config import Config

SLICE_COLUMNS = [
    "source_row",
    "event_ms",
    "mobile_type",
    "mmsi",
    "lat",
    "lon",
    "sog",
    "cog",
]


def sha256_file(path: Path) -> str:
    """SHA-256 of a file, read in 1 MB pieces."""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def slice_query(csv_path: str, start_ms: int, end_ms: int) -> str:
    """SQL that reads the raw CSV in file order and keeps rows of the slice.

    All columns are read as text and cast with TRY_CAST, so a malformed field becomes
    NULL and is then handled by the validity rules, not silently dropped here.
    """
    return f"""
    WITH numbered AS (
        SELECT row_number() OVER () AS source_row,
               "# Timestamp" AS ts, "Type of mobile" AS mobile_type, MMSI AS mmsi,
               Latitude AS lat, Longitude AS lon, SOG AS sog, COG AS cog
        FROM read_csv('{csv_path}', header = true, all_varchar = true, parallel = false)
    ),
    typed AS (
        SELECT source_row,
               epoch_ms(try_strptime(ts, '%d/%m/%Y %H:%M:%S')) AS event_ms,
               mobile_type,
               TRY_CAST(mmsi AS BIGINT) AS mmsi,
               TRY_CAST(lat AS DOUBLE) AS lat,
               TRY_CAST(lon AS DOUBLE) AS lon,
               TRY_CAST(sog AS DOUBLE) AS sog,
               TRY_CAST(cog AS DOUBLE) AS cog
        FROM numbered
    )
    SELECT * FROM typed
    WHERE event_ms >= {start_ms} AND event_ms < {end_ms}
    ORDER BY source_row
    """


def prepare_slice(cfg: Config, csv_path: Path, out_path: Path) -> dict[str, object]:
    """Write the slice and a manifest next to it; return the manifest."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    sql = slice_query(csv_path.as_posix(), cfg.slice_start_ms, cfg.slice_end_ms)
    con.execute(f"COPY ({sql}) TO '{out_path.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
    rows, first_row, last_row, null_ts, inversions = con.execute(
        f"""
        SELECT count(*), min(source_row), max(source_row),
               count(*) FILTER (WHERE event_ms IS NULL),
               (SELECT count(*) FROM (
                    SELECT event_ms < lag(event_ms) OVER (ORDER BY source_row) AS back
                    FROM '{out_path.as_posix()}') WHERE back)
        FROM '{out_path.as_posix()}'
        """
    ).fetchone() or (0, None, None, 0, 0)
    manifest: dict[str, object] = {
        "source_csv": csv_path.name,
        "slice_start_utc": cfg.slice_start.isoformat(),
        "slice_end_utc": cfg.slice_end.isoformat(),
        "rows": rows,
        "first_source_row": first_row,
        "last_source_row": last_row,
        "rows_out_of_file_order_by_time": inversions,
        "sha256": sha256_file(out_path),
        "duckdb": duckdb.__version__,
    }
    out_path.with_suffix(".manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest
