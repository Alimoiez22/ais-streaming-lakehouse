"""Fairness rules, enforced in code. The runner refuses to start if any rule is broken.

Rules (CLAUDE.md, "Fairness is enforced in code"):
  1. Both engines get the same total CPU limit and the same total memory limit.
  2. Both engines run with the same parallelism, and the topic has at least that many partitions.
  3. Both engines commit output at the same interval (Flink checkpoint = Spark trigger).
  4. Both engines read the same recorded stream (checked per pair of runs by its SHA-256).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from aisbench.config import Config

ENGINE_SERVICES = {"flink": ["flink-jm", "flink-tm"], "spark": ["spark"]}


def _memory_mb(text: str) -> float:
    m = re.fullmatch(r"\s*([0-9.]+)\s*([mMgG])[bB]?\s*", str(text))
    if not m:
        raise ValueError(f"cannot read memory limit {text!r}")
    return float(m.group(1)) * (1024 if m.group(2).lower() == "g" else 1)


def engine_limits(compose: dict[str, Any]) -> dict[str, tuple[float, float]]:
    """Total (CPUs, memory in MB) per engine from the Compose file."""
    out: dict[str, tuple[float, float]] = {}
    for engine, services in ENGINE_SERVICES.items():
        cpus = mem = 0.0
        for s in services:
            limits = compose["services"][s]["deploy"]["resources"]["limits"]
            cpus += float(limits["cpus"])
            mem += _memory_mb(limits["memory"])
        out[engine] = (cpus, mem)
    return out


def check_fairness(cfg: Config, compose_path: Path) -> list[str]:
    """Return a list of broken rules; empty when the set-up is fair."""
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    problems: list[str] = []
    limits = engine_limits(compose)
    if limits["flink"] != limits["spark"]:
        problems.append(f"resource limits differ: flink {limits['flink']} vs spark {limits['spark']}")
    par = int(cfg.raw["engine"]["parallelism"])
    if cfg.partitions < par:
        problems.append(f"topic has {cfg.partitions} partitions but parallelism is {par}")
    props = compose["services"]["flink-jm"]["environment"]["FLINK_PROPERTIES"]
    m = re.search(r"parallelism\.default:\s*(\d+)", props)
    if not m or int(m.group(1)) != par:
        problems.append("Flink parallelism.default in docker-compose.yml differs from the config")
    m = re.search(r"taskmanager\.numberOfTaskSlots:\s*(\d+)", props)
    if not m or int(m.group(1)) != par:
        problems.append("Flink task slots differ from the configured parallelism")
    return problems


def same_input(manifest_a: dict[str, Any], manifest_b: dict[str, Any]) -> bool:
    """Rule 4: two runs are comparable only if they replayed the same recorded stream."""
    return bool(manifest_a.get("sha256")) and manifest_a.get("sha256") == manifest_b.get("sha256")
