"""Load and validate config/experiments.yaml."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG = Path("config/experiments.yaml")


@dataclass(frozen=True)
class Disorder:
    """Parameters of the injected lateness and duplicates (event-time seconds)."""

    name: str
    late_share: float
    mean_s: float
    cap_s: float
    dup_share: float
    dup_mean_s: float


@dataclass(frozen=True)
class Config:
    """The whole experiment configuration."""

    raw: dict[str, Any]

    @property
    def slice_start(self) -> datetime:
        day = self.raw["input"]["day"]
        start = self.raw["input"]["slice_start"]
        return datetime.fromisoformat(f"{day}T{start}").replace(tzinfo=UTC)

    @property
    def slice_end(self) -> datetime:
        return self.slice_start + timedelta(minutes=int(self.raw["input"]["slice_minutes"]))

    @property
    def slice_start_ms(self) -> int:
        return int(self.slice_start.timestamp() * 1000)

    @property
    def slice_end_ms(self) -> int:
        return int(self.slice_end.timestamp() * 1000)

    @property
    def partitions(self) -> int:
        return int(self.raw["kafka"]["partitions"])

    @property
    def seed(self) -> int:
        return int(self.raw["replay"]["seed"])

    @property
    def flush_ms(self) -> int:
        """Event time carried by the end-of-input marker."""
        return self.slice_end_ms + int(self.raw["replay"]["flush_ahead_s"]) * 1000

    def disorder(self, name: str) -> Disorder:
        return Disorder(name=name, **self.raw["disorder"][name])

    def watermark_s(self, name: str) -> int:
        return int(self.raw["watermark_delay_s"][name])

    @property
    def workloads(self) -> dict[str, int]:
        return {k: int(v) for k, v in self.raw["workloads"].items()}

    @property
    def validity(self) -> dict[str, Any]:
        return dict(self.raw["validity"])

    def digest(self) -> str:
        """Short hash of the configuration, stored with every result."""
        blob = json.dumps(self.raw, sort_keys=True, default=str).encode()
        return hashlib.sha256(blob).hexdigest()[:12]


def load_config(path: Path | str = DEFAULT_CONFIG) -> Config:
    """Read the YAML file and check the few invariants the code relies on."""
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    cfg = Config(raw=raw)
    w = cfg.workloads
    if w["tumble_window_s"] % w["dedupe_window_s"] != 0:
        raise ValueError("tumble_window_s must be a multiple of dedupe_window_s")
    max_cap = max(float(d["cap_s"]) for d in raw["disorder"].values())
    if raw["replay"]["flush_ahead_s"] <= w["session_gap_s"] + max_cap + max(
        raw["watermark_delay_s"].values()
    ):
        raise ValueError("flush_ahead_s must exceed session gap + largest delay + largest watermark")
    return cfg
