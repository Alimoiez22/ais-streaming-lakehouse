"""Job rendering, the fairness rules, the producer's payloads and the experiment matrix."""

from __future__ import annotations

import json
import re
from pathlib import Path

import duckdb
import yaml

from aisbench.config import Config
from aisbench.fairness import check_fairness, engine_limits, same_input
from aisbench.producer import FLUSH_MMSI, encode_payloads, flush_payload
from aisbench.render import interval_sql, job_params, render_flink_sql
from aisbench.runner import Run, expand
from aisbench.truth import valid_predicate

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = (ROOT / "flink_jobs" / "workloads.sql.tmpl").read_text(encoding="utf-8")


def test_interval_literals() -> None:
    assert interval_sql(10) == "INTERVAL '0:00:10' HOUR TO SECOND"
    assert interval_sql(300) == "INTERVAL '0:05:00' HOUR TO SECOND"
    assert interval_sql(1800) == "INTERVAL '0:30:00' HOUR TO SECOND"
    assert interval_sql(3661) == "INTERVAL '1:01:01' HOUR TO SECOND"


def test_flink_sql_renders_completely(cfg: Config) -> None:
    p = job_params(cfg, "run-1", "flink", "topic-1", "large")
    sql = render_flink_sql(TEMPLATE, p)
    assert "${" not in sql
    assert "INTERVAL '0:05:00' HOUR TO SECOND" in sql          # watermark large = 300 s
    assert "'topic' = 'topic-1'" in sql and "file:///lake/out/run-1/w3" in sql
    assert sql.count("INSERT INTO") == 3


def test_both_engines_get_the_same_constants(cfg: Config) -> None:
    flink = job_params(cfg, "r", "flink", "t", "medium")
    spark = job_params(cfg, "r", "spark", "t", "medium")
    assert {k: v for k, v in flink.items() if k != "engine"} == {
        k: v for k, v in spark.items() if k != "engine"}
    sql = render_flink_sql(TEMPLATE, flink)
    for key in ("mmsi_min", "mmsi_max", "lat_min", "lat_max", "lon_min", "lon_max"):
        assert re.search(rf"\b{re.escape(str(flink[key]))}\b", sql), key


def test_spark_job_uses_every_parameter_it_is_given(cfg: Config) -> None:
    source = (ROOT / "spark_jobs" / "workloads.py").read_text(encoding="utf-8")
    for key in ("watermark_s", "dedupe_window_s", "tumble_window_s", "session_gap_s",
                "commit_interval_s", "parallelism", "mobile_types", "mmsi_min", "lat_max",
                "lon_min", "out_dir", "checkpoint_dir"):
        assert f"p['{key}']" in source or f'p["{key}"]' in source, key


def test_compose_file_is_fair(cfg: Config) -> None:
    assert check_fairness(cfg, ROOT / "docker-compose.yml") == []
    limits = engine_limits(yaml.safe_load((ROOT / "docker-compose.yml").read_text()))
    assert limits["flink"] == limits["spark"] == (2.5, 3072.0)


def test_unequal_limits_are_refused(cfg: Config, tmp_path: Path) -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    compose["services"]["spark"]["deploy"]["resources"]["limits"]["memory"] = "4096M"
    bad = tmp_path / "compose.yml"
    bad.write_text(yaml.safe_dump(compose))
    problems = check_fairness(cfg, bad)
    assert len(problems) == 1 and "resource limits differ" in problems[0]


def test_unequal_parallelism_is_refused(cfg: Config, tmp_path: Path) -> None:
    text = (ROOT / "docker-compose.yml").read_text().replace("parallelism.default: 2",
                                                             "parallelism.default: 4")
    bad = tmp_path / "compose.yml"
    bad.write_text(text)
    assert any("parallelism" in p for p in check_fairness(cfg, bad))


def test_same_input_rule() -> None:
    assert same_input({"sha256": "abc"}, {"sha256": "abc"})
    assert not same_input({"sha256": "abc"}, {"sha256": "abd"})
    assert not same_input({}, {})


def test_payload_fields_and_nulls() -> None:
    rows = {"msg_id": [1], "source_row": [7], "mmsi": [219000001], "event_ms": [1000],
            "mobile_type": ["Class A"], "lat": [55.5], "lon": [None], "sog": [None], "cog": [1.0]}
    msg = json.loads(encode_payloads(rows)[0])
    assert msg == {"msg_id": 1, "source_row": 7, "mmsi": 219000001, "event_ms": 1000,
                   "mobile_type": "Class A", "lat": 55.5, "lon": None, "sog": None, "cog": 1.0}


def test_flush_marker_passes_the_validity_rules(cfg: Config) -> None:
    """Spark filters before it computes the watermark, so the marker must be a valid report."""
    marker = json.loads(flush_payload(1, cfg.flush_ms))
    assert marker["mmsi"] == FLUSH_MMSI and marker["event_ms"] == cfg.flush_ms
    con = duckdb.connect()
    con.execute("CREATE TABLE m AS SELECT ?::BIGINT AS mmsi, ?::VARCHAR AS mobile_type, "
                "?::DOUBLE AS lat, ?::DOUBLE AS lon",
                [marker["mmsi"], marker["mobile_type"], marker["lat"], marker["lon"]])
    assert con.execute(f"SELECT count(*) FROM m WHERE {valid_predicate(cfg.validity)}"
                       ).fetchone()[0] == 1


def test_flush_marker_is_after_every_window_can_close(cfg: Config) -> None:
    longest = max(float(d["cap_s"]) for d in cfg.raw["disorder"].values())
    need = cfg.slice_end_ms + (cfg.workloads["session_gap_s"] + longest
                               + max(cfg.raw["watermark_delay_s"].values())) * 1000
    assert cfg.flush_ms > need


def test_matrix_is_balanced_between_engines(cfg: Config) -> None:
    for name in ("main", "rate", "failure", "smoke"):
        runs = expand(cfg, name, None)
        flink = {(r.disorder, r.watermark, r.speed, r.rep) for r in runs if r.engine == "flink"}
        spark = {(r.disorder, r.watermark, r.speed, r.rep) for r in runs if r.engine == "spark"}
        assert flink == spark and flink
    assert len(expand(cfg, "main", None)) == 2 * 3 * 3 * 3


def test_run_ids_are_unique(cfg: Config) -> None:
    ids = [r.run_id for name in ("main", "rate", "failure") for r in expand(cfg, name, None)]
    assert len(ids) == len(set(ids))
    assert Run("main", "flink", "none", "small", 20, 1).run_id == "main-flink-none-small-x20-r1"
