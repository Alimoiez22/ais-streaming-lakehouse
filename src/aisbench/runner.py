"""Experiment runner. Runs on the host and drives Docker Compose.

One run = one engine, one recorded stream, one watermark delay, one replay speed:
  1. clean state: no engine containers, empty output folder, fresh topic
  2. start the engine and submit the job (W1, W2 and W3 together)
  3. start the sink watcher and the resource sampler
  4. replay the stream (open loop); optionally kill the engine once (failure runs)
  5. wait until the sink is quiet, then stop everything
  6. compare the committed output with the ground truth
  7. write run.json with parameters, versions, hardware, commit and measurements
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import subprocess
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from aisbench.config import Config, load_config
from aisbench.fairness import check_fairness

RESULTS = Path("experiments/results/runs")
ENGINE_CONTAINERS = {"flink": ["ais-flink-jm", "ais-flink-tm"], "spark": ["ais-spark"]}
ENGINE_SERVICES = {"flink": ["flink-jm", "flink-tm"], "spark": ["spark"]}
SPARK_DRIVER_MEMORY = "2g"  # inside the 3072 MB container; Flink: 900m JM + 1900m TM processes
QUIET_S = 30.0
MAX_WAIT_S = 600.0


@dataclass(frozen=True)
class Run:
    """One cell of the experiment matrix."""

    matrix_set: str
    engine: str
    disorder: str
    watermark: str
    speed: int
    rep: int
    kill_at_fraction: float | None = None

    @property
    def run_id(self) -> str:
        return (f"{self.matrix_set}-{self.engine}-{self.disorder}-{self.watermark}"
                f"-x{self.speed}-r{self.rep}")


def sh(args: list[str], check: bool = True, timeout: float | None = 600) -> str:
    """Run a command and return its output (stdout and stderr together)."""
    env = dict(os.environ, MSYS_NO_PATHCONV="1")
    res = subprocess.run(args, capture_output=True, text=True, env=env, timeout=timeout,
                         encoding="utf-8", errors="replace")
    out = (res.stdout or "") + (res.stderr or "")
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(args)}\n{out[-2000:]}")
    return out


def dexec(container: str, command: str, detach: bool = False, check: bool = True,
          timeout: float | None = 3600) -> str:
    """`docker exec` a shell command."""
    args = ["docker", "exec"] + (["-d"] if detach else []) + [container, "sh", "-c", command]
    return sh(args, check=check, timeout=timeout)


def compose(*args: str, check: bool = True) -> str:
    return sh(["docker", "compose", "--profile", "flink", "--profile", "spark", *args], check=check)


def expand(cfg: Config, matrix_set: str, reps: int | None) -> list[Run]:
    """All runs of one matrix set, repetition by repetition so partial results stay balanced."""
    m = cfg.raw["matrix"]
    block = m[matrix_set]
    n = reps if reps is not None else int(m["repetitions"])
    runs: list[Run] = []
    for rep in range(1, n + 1):
        for disorder in block["disorder"]:
            for watermark in block["watermark"]:
                for speed in block["speed"]:
                    for engine in block["engines"]:
                        runs.append(Run(matrix_set, engine, disorder, watermark, int(speed), rep,
                                        block.get("kill_at_fraction")))
    return runs


def environment() -> dict[str, Any]:
    """Hardware, software versions and the git commit, stored with every result."""
    def first_line(args: list[str]) -> str:
        try:
            return sh(args, check=False, timeout=60).strip().splitlines()[0]
        except Exception:  # noqa: BLE001
            return "unknown"

    info = sh(["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}"],
              check=False).split()
    images = {}
    for image in ("ais-stream/flink:2.2.1", "ais-stream/spark:4.3.0", "ais-stream/tools:local"):
        images[image] = first_line(["docker", "image", "inspect", image, "--format", "{{.Id}}"])
    return {
        "host_os": platform.platform(),
        "host_cpu": platform.processor(),
        "host_logical_cpus": os.cpu_count(),
        "docker_vm_cpus": int(info[0]) if info else None,
        "docker_vm_memory_bytes": int(info[1]) if len(info) > 1 else None,
        "docker_server": info[2] if len(info) > 2 else None,
        "images": images,
        "git_commit": first_line(["git", "rev-parse", "HEAD"]),
        "git_dirty": bool(sh(["git", "status", "--porcelain"], check=False).strip()),
    }


class StatsSampler(threading.Thread):
    """Sample `docker stats` every few seconds for the engine and Kafka containers."""

    def __init__(self, containers: list[str], out_path: Path, interval_s: float = 2.0) -> None:
        super().__init__(daemon=True)
        self.containers = containers
        self.out_path = out_path
        self.interval_s = interval_s
        self._halt = threading.Event()

    def run(self) -> None:
        with self.out_path.open("w", newline="") as fh:
            out = csv.writer(fh)
            out.writerow(["epoch_s", "container", "cpu_percent", "mem_mib"])
            while not self._halt.is_set():
                t = time.time()
                try:
                    text = sh(["docker", "stats", "--no-stream", "--format",
                               "{{.Name}},{{.CPUPerc}},{{.MemUsage}}", *self.containers],
                              check=False, timeout=30)
                except Exception:  # noqa: BLE001
                    text = ""
                for line in text.splitlines():
                    parts = line.split(",")
                    if len(parts) != 3 or not parts[1].endswith("%"):
                        continue
                    out.writerow([f"{t:.1f}", parts[0], parts[1].rstrip("%"),
                                  f"{_mib(parts[2].split('/')[0]):.1f}"])
                fh.flush()
                self._halt.wait(self.interval_s)

    def stop(self) -> None:
        self._halt.set()
        self.join(timeout=40)


def _mib(text: str) -> float:
    text = text.strip()
    for unit, factor in (("GiB", 1024.0), ("MiB", 1.0), ("KiB", 1 / 1024), ("B", 1 / 1048576)):
        if text.endswith(unit):
            return float(text[: -len(unit)]) * factor
    return 0.0


def summarise_stats(path: Path, start: float, end: float) -> dict[str, dict[str, float]]:
    """Mean and max CPU and max memory per container between two times."""
    rows: dict[str, list[tuple[float, float]]] = {}
    with path.open(newline="") as fh:
        for r in csv.DictReader(fh):
            if start <= float(r["epoch_s"]) <= end:
                rows.setdefault(r["container"], []).append(
                    (float(r["cpu_percent"]), float(r["mem_mib"])))
    out: dict[str, dict[str, float]] = {}
    for name, vals in rows.items():
        cpu = [v[0] for v in vals]
        out[name] = {"samples": len(vals), "cpu_mean_percent": round(sum(cpu) / len(cpu), 1),
                     "cpu_max_percent": round(max(cpu), 1),
                     "mem_max_mib": round(max(v[1] for v in vals), 1)}
    return out


def reset_state(run_id: str) -> None:
    """No engine containers, an empty output folder, a fresh topic."""
    compose("rm", "-sf", "flink-jm", "flink-tm", "spark", check=False)
    compose("up", "-d", "--wait", "kafka", "tools")
    dexec("ais-tools", f"rm -rf /lake/out /lake/_checkpoints /lake/jobs && "
                       f"mkdir -p /lake/out/{run_id} /lake/_checkpoints/spark /lake/jobs && "
                       f"chmod -R 777 /lake")
    topics = dexec("ais-kafka", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "
                                "--list").split()
    for t in topics:
        if not t.startswith("__"):
            dexec("ais-kafka", f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "
                               f"--delete --topic {t}", check=False)


def create_topic(cfg: Config, topic: str) -> None:
    dexec("ais-kafka", f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "
                       f"--create --topic {topic} --partitions {cfg.partitions} "
                       f"--replication-factor 1")


def start_flink(run_id: str) -> None:
    compose("up", "-d", "flink-jm", "flink-tm")
    deadline = time.time() + 120
    while time.time() < deadline:
        out = dexec("ais-flink-jm", "curl -s localhost:8081/overview", check=False)
        if '"taskmanagers":1' in out:
            break
        time.sleep(2)
    else:
        raise RuntimeError("Flink task manager did not register")
    out = dexec("ais-flink-jm", f"/opt/flink/bin/sql-client.sh -f /lake/jobs/{run_id}.sql")
    if "successfully submitted" not in out:
        raise RuntimeError("Flink job was not submitted:\n" + out[-1500:])
    deadline = time.time() + 120
    while time.time() < deadline:
        jobs = json.loads(dexec("ais-flink-jm", "curl -s localhost:8081/jobs/overview") or "{}")
        tasks = [j["tasks"] for j in jobs.get("jobs", []) if j["state"] == "RUNNING"]
        if tasks and tasks[0]["running"] == tasks[0]["total"]:
            return
        time.sleep(1)
    raise RuntimeError("Flink job did not reach RUNNING")


def submit_spark(cfg: Config, run_id: str) -> None:
    par = int(cfg.raw["engine"]["parallelism"])
    dexec("ais-spark",
          f"/opt/spark/bin/spark-submit --master 'local[{par}]' "
          f"--driver-memory {SPARK_DRIVER_MEMORY} /jobs/spark/workloads.py "
          f"/lake/jobs/{run_id}.json >> /lake/out/{run_id}.spark.log 2>&1", detach=True)


def start_spark(cfg: Config, run_id: str) -> None:
    compose("up", "-d", "spark")
    submit_spark(cfg, run_id)
    wait_spark_ready(run_id)


def wait_spark_ready(run_id: str, since_lines: int = 0) -> None:
    """Ready when all three streaming queries have been started (their checkpoints exist)."""
    deadline = time.time() + 180
    probe = (f"ls /lake/_checkpoints/spark/{run_id}/w1/metadata "
             f"/lake/_checkpoints/spark/{run_id}/w2/metadata "
             f"/lake/_checkpoints/spark/{run_id}/w3/metadata >/dev/null 2>&1 && "
             f"pgrep -f workloads.py >/dev/null && echo READY")
    while time.time() < deadline:
        if "READY" in dexec("ais-spark", probe, check=False):
            time.sleep(8)  # let the queries reach their first trigger
            return
        time.sleep(2)
    raise RuntimeError("Spark queries did not start")


def start_engine(cfg: Config, run: Run) -> None:
    if run.engine == "flink":
        start_flink(run.run_id)
    else:
        start_spark(cfg, run.run_id)


def kill_and_recover(cfg: Config, run: Run, at_s: float, record: dict[str, Any]) -> None:
    """Failure injection: SIGKILL the worker once, then bring it back.

    Flink: kill the task manager container; the job manager restarts the job from the last
    completed checkpoint when the task manager is back. Spark (local mode, one process):
    kill the container and submit the same job again with the same checkpoint location.
    """
    time.sleep(at_s)
    victim = "ais-flink-tm" if run.engine == "flink" else "ais-spark"
    record["kill_epoch_s"] = time.time()
    sh(["docker", "kill", victim], check=False)
    sh(["docker", "start", victim], check=False)
    record["restart_epoch_s"] = time.time()
    if run.engine == "spark":
        submit_spark(cfg, run.run_id)
        record["resubmit_epoch_s"] = time.time()
    record["victim"] = victim


def wait_quiet(result_dir: Path, after_epoch: float) -> float:
    """Wait until the watcher has seen nothing new for QUIET_S; return the time waited."""
    log = result_dir / "watch.csv"
    start = time.time()
    while time.time() - start < MAX_WAIT_S:
        last = after_epoch
        if log.exists():
            with log.open(newline="") as fh:
                for row in csv.DictReader(fh):
                    last = max(last, float(row["first_seen_epoch_s"]))
        if time.time() - last >= QUIET_S:
            break
        time.sleep(2)
    return time.time() - start


def engine_report(run: Run) -> dict[str, Any]:
    """Engine-side facts: Flink checkpoint statistics, Spark warnings about slow batches."""
    if run.engine == "flink":
        jobs = json.loads(dexec("ais-flink-jm", "curl -s localhost:8081/jobs/overview",
                                check=False) or "{}")
        if not jobs.get("jobs"):
            return {}
        jid = jobs["jobs"][0]["jid"]
        cp = json.loads(dexec("ais-flink-jm", f"curl -s localhost:8081/jobs/{jid}/checkpoints",
                              check=False) or "{}")
        ex = json.loads(dexec("ais-flink-jm", f"curl -s localhost:8081/jobs/{jid}/exceptions",
                              check=False) or "{}")
        return {"job_state": jobs["jobs"][0]["state"], "checkpoints": cp.get("counts"),
                "checkpoint_duration_ms": (cp.get("summary") or {}).get("end_to_end_duration"),
                "restarts_seen": len((ex.get("exceptionHistory") or {}).get("entries", []))}
    out = dexec("ais-tools", f"grep -c 'falling behind' /lake/out/{run.run_id}.spark.log; "
                             f"grep -c -E 'ERROR|Exception' /lake/out/{run.run_id}.spark.log",
                check=False).split()
    return {"batches_falling_behind": int(out[0]) if out else None,
            "error_lines": int(out[1]) if len(out) > 1 else None}


def run_one(cfg: Config, run: Run, streams_dir: str, env: dict[str, Any]) -> dict[str, Any]:
    """Execute one run and return its record (also written to run.json)."""
    run_id = run.run_id
    result_dir = RESULTS / run_id
    result_dir.mkdir(parents=True, exist_ok=True)
    cres = f"/results/runs/{run_id}"
    stream = f"{streams_dir}/{run.disorder}.parquet"
    record: dict[str, Any] = {"run_id": run_id, **asdict(run), "config_digest": cfg.digest(),
                              "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    manifest = Path("data") / Path(streams_dir).relative_to("/data") / f"{run.disorder}.manifest.json"
    record["stream_manifest"] = json.loads(manifest.read_text())

    reset_state(run_id)
    create_topic(cfg, run_id)
    dexec("ais-tools", f"aisbench render --run-id {run_id} --engine {run.engine} --topic {run_id} "
                       f"--watermark {run.watermark} && chmod -R 777 /lake")
    start_engine(cfg, run)
    dexec("ais-tools", f"aisbench watch --root /lake/out/{run_id} --log {cres}/watch.csv "
                       f"--stop-file /lake/out/{run_id}.stop", detach=True)
    sampler = StatsSampler(ENGINE_CONTAINERS[run.engine] + ["ais-kafka"], result_dir / "stats.csv")
    sampler.start()

    failure: dict[str, Any] = {}
    killer: threading.Thread | None = None
    if run.kill_at_fraction is not None:
        length = float(cfg.raw["input"]["slice_minutes"]) * 60 / run.speed
        killer = threading.Thread(target=kill_and_recover, daemon=True,
                                  args=(cfg, run, run.kill_at_fraction * length, failure))
        killer.start()
    produce_start = time.time()
    dexec("ais-tools", f"aisbench produce --stream {stream} --topic {run_id} --speed {run.speed} "
                       f"--log {cres}/produce.json")
    produce_end = time.time()
    if killer:
        killer.join(timeout=120)
    record["wait_after_replay_s"] = round(wait_quiet(result_dir, produce_end), 1)
    record["engine_report"] = engine_report(run)
    dexec("ais-tools", f"touch /lake/out/{run_id}.stop && sleep 1")
    sampler.stop()

    dexec("ais-tools", f"aisbench compare --engine {run.engine} --out-root /lake/out/{run_id} "
                       f"--stream {stream} --watermark {run.watermark} --watch-log {cres}/watch.csv "
                       f"--produce-log {cres}/produce.json --result-dir {cres} > /dev/null")
    sizes = dexec("ais-tools", f"for w in w1 w2 w3; do du -sk /lake/out/{run_id}/$w | cut -f1; done",
                  check=False).split()
    record["sink_kib"] = dict(zip(["w1", "w2", "w3"], map(int, sizes), strict=False))
    record["produce"] = json.loads((result_dir / "produce.json").read_text())
    record["resources"] = summarise_stats(result_dir / "stats.csv", produce_start, produce_end)
    record["failure"] = failure or None
    record["environment"] = env
    with (result_dir / "correctness.csv").open(newline="") as fh:
        record["correctness"] = list(csv.DictReader(fh))
    if run.engine == "spark":
        dexec("ais-tools", f"tail -n 40 /lake/out/{run_id}.spark.log > {cres}/spark_log_tail.txt",
              check=False)
    (result_dir / "run.json").write_text(json.dumps(record, indent=2) + "\n")
    compose("rm", "-sf", *ENGINE_SERVICES[run.engine], check=False)
    return record


def main_run(a: argparse.Namespace) -> int:
    """Entry point of `aisbench run`."""
    cfg = load_config(a.config)
    problems = check_fairness(cfg, Path("docker-compose.yml"))
    if problems:
        for p in problems:
            print("FAIRNESS:", p)
        print("Refusing to run: the set-up is not fair.")
        return 2
    streams_dir = "/data/fixture/streams" if a.matrix_set == "smoke" else "/data/streams"
    runs = expand(cfg, a.matrix_set, a.reps)
    if a.only:
        runs = [r for r in runs if a.only in r.run_id]
    env = environment()
    done = failed = 0
    for i, run in enumerate(runs, 1):
        if (RESULTS / run.run_id / "run.json").exists() and not a.redo:
            print(f"[{i}/{len(runs)}] {run.run_id}: already done, skipping", flush=True)
            continue
        t = time.time()
        try:
            rec = run_one(cfg, run, streams_dir, env)
            shares = ", ".join(f"{c['workload']} {float(c['exact_share']):.4f}"
                               for c in rec["correctness"])
            print(f"[{i}/{len(runs)}] {run.run_id}: exact {shares} ({time.time() - t:.0f} s)",
                  flush=True)
            done += 1
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print(f"[{i}/{len(runs)}] {run.run_id}: FAILED {exc}", flush=True)
            (RESULTS / run.run_id).mkdir(parents=True, exist_ok=True)
            (RESULTS / run.run_id / "error.txt").write_text(str(exc))
    print(f"runs finished: {done}, failed: {failed}")
    return 0 if failed == 0 else 1
