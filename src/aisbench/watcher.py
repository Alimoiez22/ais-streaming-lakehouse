"""Record when each sink file becomes VISIBLE to a reader that respects the commit protocol.

Flink: a part file is committed when it is renamed from its hidden in-progress name
(`.part-...inprogress...`) to its final name. Spark: a part file is committed when the
micro-batch that wrote it appears in `_spark_metadata/`. The watcher polls the output folder
and writes one line per event: first sight of a visible data file, and first sight of a
Spark metadata log entry. Commit times are derived from this log by `aisbench.sinkread`.
"""

from __future__ import annotations

import csv
import os
import time
from pathlib import Path


def scan(root: Path) -> list[tuple[str, str]]:
    """Return (kind, relative path) of every visible data file and Spark log entry."""
    found: list[tuple[str, str]] = []
    stack = [root]
    while stack:
        here = stack.pop()
        try:
            entries = list(os.scandir(here))
        except FileNotFoundError:
            continue
        for e in entries:
            name = e.name
            if e.is_dir(follow_symlinks=False):
                if name == "_spark_metadata":
                    for log in os.scandir(e.path):
                        if not log.name.startswith(".") and not log.name.endswith(".tmp"):
                            found.append(("spark_log", os.path.relpath(log.path, root)))
                elif not name.startswith((".", "_")):
                    stack.append(Path(e.path))
            elif name.startswith("part-") and not name.endswith(".crc"):
                found.append(("file", os.path.relpath(e.path, root)))
    return found


def watch(root: Path, log_path: Path, stop_file: Path, interval_s: float = 0.2) -> int:
    """Poll until `stop_file` exists; return the number of events written."""
    seen: set[str] = set()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", newline="") as fh:
        out = csv.writer(fh)
        out.writerow(["kind", "path", "first_seen_epoch_s"])
        while True:
            stopping = stop_file.exists()
            now = time.time()
            for kind, rel in scan(root):
                rel = rel.replace(os.sep, "/")
                if rel not in seen:
                    seen.add(rel)
                    out.writerow([kind, rel, f"{now:.3f}"])
            fh.flush()
            if stopping:
                return len(seen)
            time.sleep(interval_s)
