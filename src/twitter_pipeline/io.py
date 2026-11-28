"""Read/write helpers that hide the path-vs-table difference between environments."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from .config import PipelineConfig


def write(df: DataFrame, cfg: PipelineConfig, layer: str, name: str,
          partition_by: list[str] | None = None, mode: str = "overwrite") -> str:
    target = cfg.location(layer, name)
    w = df.write.format(cfg.table_format).mode(mode)
    if partition_by:
        w = w.partitionBy(*partition_by)
    if cfg.table_format == "delta":
        w = w.option("overwriteSchema", "true")
    if cfg.uses_tables:
        w.saveAsTable(target)
    else:
        w.save(target)
    return target


def read(spark: SparkSession, cfg: PipelineConfig, layer: str, name: str) -> DataFrame:
    target = cfg.location(layer, name)
    if cfg.uses_tables:
        return spark.table(target)
    return spark.read.format(cfg.table_format).load(target)
