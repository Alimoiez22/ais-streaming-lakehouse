"""Shared fixtures: the configuration, the synthetic slice and its recorded streams."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest

from aisbench.config import Config, load_config
from aisbench.fixture import build_fixture_slice
from aisbench.stream import build_stream

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def cfg() -> Config:
    return load_config(ROOT / "config" / "experiments.yaml")


@pytest.fixture(scope="session")
def slice_table(cfg: Config) -> pa.Table:
    return build_fixture_slice(cfg)


@pytest.fixture(scope="session")
def streams(cfg: Config, slice_table: pa.Table) -> dict[str, pa.Table]:
    return {name: build_stream(slice_table, cfg.disorder(name), cfg.seed, cfg.partitions)
            for name in cfg.raw["disorder"]}


@pytest.fixture(scope="session")
def stream_files(streams: dict[str, pa.Table], tmp_path_factory: pytest.TempPathFactory
                 ) -> dict[str, Path]:
    import pyarrow.parquet as pq

    folder = tmp_path_factory.mktemp("streams")
    out: dict[str, Path] = {}
    for name, table in streams.items():
        out[name] = folder / f"{name}.parquet"
        pq.write_table(table, out[name])
    return out
