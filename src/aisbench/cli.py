"""Command line entry point: `aisbench <command>`."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from aisbench.config import load_config


def _prepare(a: argparse.Namespace) -> int:
    from aisbench.prepare import prepare_slice

    cfg = load_config(a.config)
    print(json.dumps(prepare_slice(cfg, Path(a.csv), Path(a.out)), indent=2))
    return 0


def _stream(a: argparse.Namespace) -> int:
    from aisbench.stream import write_stream

    cfg = load_config(a.config)
    names = a.disorder or list(cfg.raw["disorder"])
    for name in names:
        print(json.dumps(write_stream(cfg, Path(a.slice), Path(a.out_dir), name), indent=2))
    return 0


def _fixture(a: argparse.Namespace) -> int:
    from aisbench.fixture import write_fixture
    from aisbench.stream import write_stream

    cfg = load_config(a.config)
    out = Path(a.out_dir)
    slice_path = write_fixture(cfg, out)
    for name in cfg.raw["disorder"]:
        m = write_stream(cfg, slice_path, out / "streams", name)
        print(name, m["messages"], "messages")
    return 0


def _render(a: argparse.Namespace) -> int:
    from aisbench.render import job_params, write_job_files

    cfg = load_config(a.config)
    p = job_params(cfg, a.run_id, a.engine, a.topic, a.watermark)
    sql, js = write_job_files(p, Path(a.template), Path(a.jobs_dir))
    print(sql, js)
    return 0


def _produce(a: argparse.Namespace) -> int:
    from aisbench.producer import replay

    cfg = load_config(a.config)
    log = replay(cfg, Path(a.stream), a.topic, a.speed, Path(a.log), a.limit_event_s)
    print(json.dumps(log, indent=2))
    return 0 if log["delivery_errors"] == 0 else 1


def _watch(a: argparse.Namespace) -> int:
    from aisbench.watcher import watch

    n = watch(Path(a.root), Path(a.log), Path(a.stop_file))
    print(f"watcher: {n} events")
    return 0


def _compare(a: argparse.Namespace) -> int:
    from aisbench.compare import compare_run

    cfg = load_config(a.config)
    rows = compare_run(cfg, a.engine, Path(a.out_root), Path(a.stream), a.watermark,
                       Path(a.watch_log) if a.watch_log else None,
                       Path(a.produce_log) if a.produce_log else None, Path(a.result_dir))
    print(json.dumps(rows, indent=2, default=str))
    return 0


def _fairness(a: argparse.Namespace) -> int:
    from aisbench.fairness import check_fairness

    problems = check_fairness(load_config(a.config), Path(a.compose))
    for p in problems:
        print("FAIRNESS:", p, file=sys.stderr)
    print("fairness: ok" if not problems else "fairness: FAILED")
    return 0 if not problems else 2


def _aggregate(_a: argparse.Namespace) -> int:
    from aisbench.aggregate import aggregate

    return aggregate()


def _figures(_a: argparse.Namespace) -> int:
    from aisbench.plots import make_figures

    return make_figures()


def _run(a: argparse.Namespace) -> int:
    from aisbench.runner import main_run

    return main_run(a)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="aisbench")
    ap.add_argument("--config", default="config/experiments.yaml")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("prepare", help="cut the event-time slice out of the DMA CSV")
    p.add_argument("--csv", required=True)
    p.add_argument("--out", default="data/slice.parquet")
    p.set_defaults(fn=_prepare)

    p = sub.add_parser("stream", help="build the recorded streams")
    p.add_argument("--slice", default="data/slice.parquet")
    p.add_argument("--out-dir", default="data/streams")
    p.add_argument("--disorder", action="append")
    p.set_defaults(fn=_stream)

    p = sub.add_parser("fixture", help="write the synthetic fixture slice and its streams")
    p.add_argument("--out-dir", default="data/fixture")
    p.set_defaults(fn=_fixture)

    p = sub.add_parser("render", help="write the Flink SQL and the Spark parameters of a run")
    p.add_argument("--run-id", required=True)
    p.add_argument("--engine", required=True, choices=["flink", "spark"])
    p.add_argument("--topic", required=True)
    p.add_argument("--watermark", required=True)
    p.add_argument("--template", default="flink_jobs/workloads.sql.tmpl")
    p.add_argument("--jobs-dir", default="/lake/jobs")
    p.set_defaults(fn=_render)

    p = sub.add_parser("produce", help="replay a recorded stream into Kafka")
    p.add_argument("--stream", required=True)
    p.add_argument("--topic", required=True)
    p.add_argument("--speed", type=float, required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--limit-event-s", type=float, default=None)
    p.set_defaults(fn=_produce)

    p = sub.add_parser("watch", help="record when sink files become visible")
    p.add_argument("--root", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--stop-file", required=True)
    p.set_defaults(fn=_watch)

    p = sub.add_parser("compare", help="compare one run's sink with the ground truth")
    p.add_argument("--engine", required=True, choices=["flink", "spark"])
    p.add_argument("--out-root", required=True)
    p.add_argument("--stream", required=True)
    p.add_argument("--watermark", required=True)
    p.add_argument("--watch-log")
    p.add_argument("--produce-log")
    p.add_argument("--result-dir", required=True)
    p.set_defaults(fn=_compare)

    p = sub.add_parser("check-fairness", help="check that both engines get equal resources")
    p.add_argument("--compose", default="docker-compose.yml")
    p.set_defaults(fn=_fairness)

    p = sub.add_parser("run", help="run experiments (on the host; drives Docker Compose)")
    p.add_argument("--set", dest="matrix_set", default="main",
                   help="main, rate, failure, or smoke")
    p.add_argument("--only", default=None, help="substring filter on run ids")
    p.add_argument("--reps", type=int, default=None)
    p.add_argument("--redo", action="store_true", help="rerun runs that already have results")
    p.set_defaults(fn=_run)
    sub.add_parser("aggregate", help="collect all runs into CSV tables").set_defaults(fn=_aggregate)
    sub.add_parser("figures", help="draw the figures from the tables").set_defaults(fn=_figures)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":
    raise SystemExit(main())
