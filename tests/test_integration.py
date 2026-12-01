"""Checks on real engine output. Needs `aisbench run --set smoke` to have run first."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

RUNS = Path(__file__).resolve().parents[1] / "experiments" / "results" / "runs"


@pytest.mark.integration
@pytest.mark.parametrize("engine", ["flink", "spark"])
def test_engine_equals_truth_on_the_fixture_without_disorder(engine: str) -> None:
    run = RUNS / f"smoke-{engine}-none-medium-x60-r1" / "run.json"
    assert run.exists(), "run `aisbench run --set smoke --reps 1` first"
    record = json.loads(run.read_text())
    assert len(record["correctness"]) == 3
    for c in record["correctness"]:
        assert int(c["truth_rows"]) > 0
        assert int(c["exact"]) == int(c["truth_rows"]), c
        assert int(c["mismatch"]) == int(c["missing"]) == int(c["extra"]) == 0, c
        assert int(c["duplicate_rows"]) == 0 and int(c["uncommitted_files"]) == 0, c
