"""A small synthetic slice with known answers, for the tests and for `make demo`.

No DMA data is needed. The vessels below are invented and cover the cases the workloads
must get right: exact duplicate rows, two different reports of one vessel in the same
second, invalid transmitters, invalid MMSIs, positions outside the study area, missing
speeds, a silent period shorter than, equal to and longer than the session gap, and
reports exactly on a window boundary.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from aisbench.config import Config

Row = tuple[int, str, int | None, float | None, float | None, float | None, float | None]


def _track(mmsi: int, start_s: int, end_s: int, step_s: int, lat0: float, lon0: float,
           sog: float | None = 10.0, mobile: str = "Class A") -> list[Row]:
    rows: list[Row] = []
    for k, t in enumerate(range(start_s, end_s, step_s)):
        rows.append((t, mobile, mmsi, round(lat0 + 0.0005 * k, 6), round(lon0 + 0.0008 * k, 6),
                     sog, 45.0))
    return rows


def fixture_rows(gap_s: int) -> list[Row]:
    """All fixture reports as (seconds after slice start, type, mmsi, lat, lon, sog, cog)."""
    rows: list[Row] = []
    # A: steady vessel over the whole slice, a report every 10 s.
    rows += _track(219000001, 0, 7200, 10, 55.0, 10.0)
    # B: two trips with a silent period LONGER than the gap between them.
    rows += _track(219000002, 60, 1500, 20, 55.5, 11.0, sog=7.5)
    rows += _track(219000002, 1500 + gap_s + 400, 7000, 20, 55.6, 11.2, sog=7.5)
    # C: silent period EXACTLY equal to the gap (last report at 900, next at 900 + gap).
    rows += _track(219000003, 300, 901, 30, 56.0, 12.0, sog=3.0)
    rows += _track(219000003, 900 + gap_s, 900 + gap_s + 600, 30, 56.1, 12.1, sog=3.0)
    # D: silent period one second SHORTER than the gap: still one trip.
    rows += _track(219000004, 300, 901, 30, 56.5, 12.5, sog=4.0)
    rows += _track(219000004, 900 + gap_s - 1, 900 + gap_s + 600, 30, 56.6, 12.6, sog=4.0)
    # E: Class B vessel with no speed reported.
    rows += _track(265000005, 0, 3600, 60, 57.0, 9.0, sog=None, mobile="Class B")
    # F: a single report (a session of one message).
    rows.append((4000, "Class A", 219000006, 55.2, 10.2, 1.0, 0.0))
    # G: reports exactly on 5-minute and 1-minute window boundaries.
    for t in (0, 60, 300, 600, 3600, 7140):
        rows.append((t, "Class A", 219000007, 54.5, 10.5, 12.0, 90.0))
    # Exact duplicates: every 25th report of vessel A is in the file twice.
    rows += [r for i, r in enumerate(_track(219000001, 0, 7200, 10, 55.0, 10.0)) if i % 25 == 0]
    # Same vessel, same second, a different position (Project 1, rule 5): first in file wins.
    rows.append((120, "Class A", 219000002, 58.0, 16.0, 30.0, 180.0))
    # Invalid reports that W1 must remove.
    rows += _track(2190001, 0, 7200, 600, 55.0, 10.0, mobile="Base Station")   # not a vessel
    rows += _track(111000008, 0, 7200, 600, 55.0, 10.0)                        # MMSI out of range
    rows += _track(219000009, 0, 7200, 600, 91.0, 181.0)                       # not-available code
    rows.append((500, "Class A", 219000010, None, None, 5.0, 5.0))             # no position
    rows.append((700, "Class A", None, 55.0, 10.0, 5.0, 5.0))                  # no MMSI
    return rows


def build_fixture_slice(cfg: Config) -> pa.Table:
    """The fixture in slice format, ordered by time like the DMA file."""
    gap_s = cfg.workloads["session_gap_s"]
    indexed = sorted(enumerate(fixture_rows(gap_s)), key=lambda p: (p[1][0], p[0]))
    rows = [r for _, r in indexed]
    return pa.table(
        {
            "source_row": pa.array(range(1, len(rows) + 1), pa.int64()),
            "event_ms": pa.array([cfg.slice_start_ms + r[0] * 1000 for r in rows], pa.int64()),
            "mobile_type": pa.array([r[1] for r in rows], pa.string()),
            "mmsi": pa.array([r[2] for r in rows], pa.int64()),
            "lat": pa.array([r[3] for r in rows], pa.float64()),
            "lon": pa.array([r[4] for r in rows], pa.float64()),
            "sog": pa.array([r[5] for r in rows], pa.float64()),
            "cog": pa.array([r[6] for r in rows], pa.float64()),
        }
    )


def write_fixture(cfg: Config, out_dir: Path) -> Path:
    """Write `<out_dir>/slice.parquet` and return its path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "slice.parquet"
    pq.write_table(build_fixture_slice(cfg), path)
    return path
