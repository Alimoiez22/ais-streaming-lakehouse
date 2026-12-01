"""Read a sink the way a correct reader must: committed files only, with their commit time.

Flink's filesystem sink hides files that are still being written (names start with a dot)
and renames them when a checkpoint completes. Spark's file sink lists the files of every
committed micro-batch in `_spark_metadata/`; a part file that is on disk but not in that log
belongs to a batch that did not commit and must be ignored (RESEARCH.md, implication 6).
"""

from __future__ import annotations

import csv
import json
import os
from pathlib import Path


def flink_committed(root: Path) -> list[str]:
    """Visible part files under a Flink sink folder (absolute POSIX paths)."""
    out: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if not d.startswith((".", "_"))]
        for f in filenames:
            if f.startswith("part-") and not f.endswith(".crc"):
                out.append((Path(dirpath) / f).as_posix())
    return sorted(out)


def spark_log_entries(root: Path) -> dict[str, list[str]]:
    """Map each `_spark_metadata` log file name to the part files it adds."""
    logs: dict[str, list[str]] = {}
    meta = root / "_spark_metadata"
    if not meta.is_dir():
        return logs
    for log in sorted(meta.iterdir()):
        if log.name.startswith(".") or log.name.endswith(".tmp"):
            continue
        added: list[str] = []
        for line in log.read_text(encoding="utf-8").splitlines()[1:]:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            if entry.get("action", "add") == "add":
                added.append(entry["path"].removeprefix("file://").removeprefix("file:"))
        logs[log.name] = added
    return logs


def spark_committed(root: Path) -> list[str]:
    """Part files listed in the Spark metadata log."""
    files: set[str] = set()
    for added in spark_log_entries(root).values():
        files.update(added)
    return sorted(files)


def committed_files(engine: str, root: Path) -> list[str]:
    """Committed part files of one sink folder for the given engine."""
    return flink_committed(root) if engine == "flink" else spark_committed(root)


def uncommitted_files(engine: str, root: Path) -> list[str]:
    """Part files on disk that a correct reader must NOT read (counted, never read)."""
    on_disk: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != "_spark_metadata"]
        for f in filenames:
            if "part-" in f and not f.endswith(".crc"):
                on_disk.append((Path(dirpath) / f).as_posix())
    return sorted(set(on_disk) - set(committed_files(engine, root)))


def commit_times(engine: str, run_root: Path, workload: str, watch_log: Path) -> dict[str, float]:
    """Commit time (epoch seconds, as seen by the watcher) of every committed file."""
    seen: dict[tuple[str, str], float] = {}
    with watch_log.open(newline="") as fh:
        for row in csv.DictReader(fh):
            seen[(row["kind"], row["path"])] = float(row["first_seen_epoch_s"])
    sink = run_root / workload
    times: dict[str, float] = {}
    if engine == "flink":
        for f in flink_committed(sink):
            rel = Path(f).relative_to(run_root).as_posix()
            if ("file", rel) in seen:
                times[f] = seen[("file", rel)]
        return times
    for log_name, added in spark_log_entries(sink).items():
        key = ("spark_log", f"{workload}/_spark_metadata/{log_name}")
        if key not in seen:
            continue
        for f in added:
            times[f] = min(times.get(f, float("inf")), seen[key])
    return times
