r"""Cross-check of the W1 ground truth against Project 1's cleaned table (clean.ais).

Export the same two hours from the Project 1 database first:

    psql -c "\copy (select row_id, mmsi,
        (extract(epoch from ts_utc)*1000)::bigint as event_ms, lat, lon
      from clean.ais
      where ts_utc >= '2026-10-26 06:00' and ts_utc < '2026-10-26 08:00')
      to stdout csv header" > p1_window.csv

then run:  uv run python scripts/crosscheck_p1.py p1_window.csv
"""

from __future__ import annotations

import json
import sys

import duckdb

from aisbench.config import load_config
from aisbench.truth import create_truth

JOIN = "FROM p1 JOIN truth_w1 t USING (mmsi, event_ms)"
QUERIES = {
    "p1_rows_in_window": "SELECT count(*) FROM p1",
    "w1_truth_rows": "SELECT count(*) FROM truth_w1",
    "keys_in_both": f"SELECT count(*) {JOIN}",
    "keys_in_both_same_source_row": f"SELECT count(*) {JOIN} WHERE p1.row_id = t.source_row",
    "keys_in_both_same_position": f"SELECT count(*) {JOIN} WHERE p1.lat = t.lat AND p1.lon = t.lon",
    "only_in_w1_truth": "SELECT count(*) FROM truth_w1 t ANTI JOIN p1 USING (mmsi, event_ms)",
    "only_in_p1": "SELECT count(*) FROM p1 ANTI JOIN truth_w1 t USING (mmsi, event_ms)",
}


def main(csv_path: str) -> None:
    con = duckdb.connect()
    create_truth(con, load_config(), "data/streams/none.parquet")
    con.execute("CREATE TABLE p1 AS SELECT * FROM read_csv(?)", [csv_path])
    out = {}
    for name, sql in QUERIES.items():
        row = con.execute(sql).fetchone()
        out[name] = row[0] if row else None
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
