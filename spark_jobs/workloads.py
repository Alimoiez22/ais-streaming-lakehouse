"""Spark Structured Streaming job: W1, W2 and W3 as three queries reading one Kafka topic.

The logic and the constants are the same as in flink_jobs/workloads.sql.tmpl. All parameters
arrive as one JSON document written by `aisbench render-spark`.

Run inside the spark container:
    spark-submit --master local[N] /jobs/spark/workloads.py /lake/jobs/<run_id>.json
"""

from __future__ import annotations

import json
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

SCHEMA = StructType(
    [
        StructField("msg_id", LongType()),
        StructField("source_row", LongType()),
        StructField("mmsi", LongType()),
        StructField("event_ms", LongType()),
        StructField("mobile_type", StringType()),
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("sog", DoubleType()),
        StructField("cog", DoubleType()),
    ]
)


def source(spark: SparkSession, p: dict[str, Any]) -> DataFrame:
    """Kafka source with the event-time watermark; one independent reader per query."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", p["bootstrap"])
        .option("subscribe", p["topic"])
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")
    return parsed.withColumn("event_time", F.timestamp_millis("event_ms")).withWatermark(
        "event_time", f"{p['watermark_s']} seconds"
    )


def valid(df: DataFrame, p: dict[str, Any]) -> DataFrame:
    """Validity rules (Project 1, rules 2 to 4). The end-of-input marker fails them."""
    return df.where(
        F.col("mobile_type").isin(p["mobile_types"])
        & F.col("mmsi").between(p["mmsi_min"], p["mmsi_max"])
        & F.col("lat").between(p["lat_min"], p["lat_max"])
        & F.col("lon").between(p["lon_min"], p["lon_max"])
    )


def hour_of(col: Any) -> Any:
    return ((F.floor(col / 3600000)) % 24).cast("int")


def w1(df: DataFrame, p: dict[str, Any]) -> DataFrame:
    """Clean + dedupe: per window, vessel and event time keep the copy with the smallest msg_id."""
    first = F.min(F.struct("msg_id", "source_row", "lat", "lon", "sog", "cog")).alias("f")
    return (
        df.groupBy(F.window("event_time", f"{p['dedupe_window_s']} seconds"), "mmsi", "event_ms")
        .agg(first)
        .select("mmsi", "event_ms", "f.msg_id", "f.source_row", "f.lat", "f.lon", "f.sog", "f.cog",
                hour_of(F.col("event_ms")).alias("hr"))
    )


def w2(df: DataFrame, p: dict[str, Any]) -> DataFrame:
    """Per-vessel tumbling windows."""
    size_ms = p["tumble_window_s"] * 1000
    return (
        df.groupBy(F.window("event_time", f"{p['tumble_window_s']} seconds"), "mmsi")
        .agg(F.min("event_ms").alias("min_ms"), F.count(F.lit(1)).alias("n_msgs"),
             F.sum("sog").alias("sum_sog"), F.max("sog").alias("max_sog"))
        .select("mmsi", (F.floor(F.col("min_ms") / size_ms) * size_ms).alias("win_start_ms"),
                "n_msgs", "sum_sog", "max_sog", hour_of(F.col("min_ms")).alias("hr"))
    )


def w3(df: DataFrame, p: dict[str, Any]) -> DataFrame:
    """Trips: session windows per vessel."""
    gap_ms = p["session_gap_s"] * 1000
    return (
        df.groupBy(F.session_window("event_time", f"{p['session_gap_s']} seconds"), "mmsi")
        .agg(F.min("event_ms").alias("session_start_ms"), F.max("event_ms").alias("max_ms"),
             F.count(F.lit(1)).alias("n_msgs"))
        .select("mmsi", "session_start_ms", (F.col("max_ms") + gap_ms).alias("session_end_ms"),
                "n_msgs", hour_of(F.col("session_start_ms")).alias("hr"))
    )


def main() -> None:
    with open(sys.argv[1], encoding="utf-8") as fh:
        p: dict[str, Any] = json.load(fh)
    spark = (
        SparkSession.builder.appName(p["run_id"])
        .config("spark.sql.shuffle.partitions", str(p["parallelism"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    builders = {"w1": w1, "w2": w2, "w3": w3}
    for name in p["workloads"]:
        out = builders[name](valid(source(spark, p), p), p)
        (
            out.writeStream.queryName(name)
            .format("parquet")
            .outputMode("append")
            .partitionBy("hr")
            .option("path", f"{p['out_dir']}/{name}")
            .option("checkpointLocation", f"{p['checkpoint_dir']}/{name}")
            .trigger(processingTime=f"{p['commit_interval_s']} seconds")
            .start()
        )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
