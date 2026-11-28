"""
BRONZE = raw data, as-delivered, plus lineage metadata. No business logic.

Principle: if a downstream bug is found next month, we can rebuild silver/gold from
bronze without going back to the source system (HDFS logs may be rotated away).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import RAW_TWEET


def read_raw(spark: SparkSession, raw_path: str) -> DataFrame:
    """Read newline-delimited JSON with schema enforcement.

    * PERMISSIVE: bad lines don't kill the job; they're kept in `_corrupt_record`.
    * basePath: makes Spark turn `dt=.../hour=...` folders into columns
      (partition discovery) even though we pass an explicit schema.
    """
    return (
        spark.read
        .schema(RAW_TWEET)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("basePath", raw_path)
        .json(raw_path)
    )


def to_bronze(raw: DataFrame) -> DataFrame:
    return (
        raw
        # _metadata is Spark's hidden file-source column (works on Spark 3.3+ and Unity Catalog,
        # unlike the older input_file_name()).
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("record_type", F.when(F.col("_corrupt_record").isNotNull(), "corrupt")
                                    .when(F.col("delete").isNotNull(), "delete")
                                    .otherwise("tweet"))
        .withColumn("dt", F.col("dt").cast("string"))
        .withColumn("hour", F.lpad(F.col("hour").cast("string"), 2, "0"))
    )
