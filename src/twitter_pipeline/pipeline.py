"""Stage orchestration shared by the local CLI and the Databricks notebooks."""
from __future__ import annotations

import time

from pyspark.sql import SparkSession

from . import bronze as b
from . import gold as g
from . import io, quality
from . import silver as s
from .config import PipelineConfig


def _timed(label):
    def deco(fn):
        def wrapper(*a, **kw):
            t0 = time.time()
            print(f"\n=== {label} ===")
            out = fn(*a, **kw)
            print(f"=== {label} done in {time.time() - t0:.1f}s ===")
            return out
        return wrapper
    return deco


@_timed("BRONZE")
def run_bronze(spark: SparkSession, cfg: PipelineConfig) -> None:
    bronze = b.to_bronze(b.read_raw(spark, cfg.raw_path))
    print(f"  reading {cfg.raw_path}")
    target = io.write(bronze, cfg, "bronze", "tweets", partition_by=["dt"])
    quality.enforce(quality.check_bronze(io.read(spark, cfg, "bronze", "tweets"), cfg.max_corrupt_ratio))
    print(f"  -> {target}")


@_timed("SILVER")
def run_silver(spark: SparkSession, cfg: PipelineConfig) -> None:
    bronze = io.read(spark, cfg, "bronze", "tweets")
    io.write(s.quarantine(bronze), cfg, "silver", "quarantine")
    io.write(s.deletes(bronze), cfg, "silver", "deletes")
    target = io.write(s.to_silver(bronze), cfg, "silver", "tweets", partition_by=["event_date"])
    quality.enforce(quality.check_silver(io.read(spark, cfg, "silver", "tweets")))
    print(f"  -> {target}")


@_timed("GOLD")
def run_gold(spark: SparkSession, cfg: PipelineConfig) -> None:
    silver = io.read(spark, cfg, "silver", "tweets").cache()   # reused by 5 aggregations
    for name, (fn, parts) in g.GOLD_TABLES.items():
        target = io.write(fn(silver), cfg, "gold", name, partition_by=parts)
        print(f"  -> {target}")
    silver.unpersist()


def run_all(spark: SparkSession, cfg: PipelineConfig) -> None:
    run_bronze(spark, cfg)
    run_silver(spark, cfg)
    run_gold(spark, cfg)
