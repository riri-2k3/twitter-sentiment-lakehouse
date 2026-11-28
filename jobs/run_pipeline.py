#!/usr/bin/env python3
"""
Run the pipeline locally with PySpark.

  # from local disk
  python jobs/run_pipeline.py --stage all

  # from HDFS (Docker cluster running, raw data ingested with scripts/hdfs_ingest.sh)
  python jobs/run_pipeline.py --stage all --raw hdfs://localhost:8020/landing/twitter/raw

  # publish gold to BigQuery (needs GOOGLE_APPLICATION_CREDENTIALS or gcloud ADC)
  python jobs/run_pipeline.py --stage publish --bq-project my-gcp-project
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402

from twitter_pipeline import io, pipeline  # noqa: E402
from twitter_pipeline.config import PipelineConfig  # noqa: E402
from twitter_pipeline.gold import GOLD_TABLES  # noqa: E402


def build_spark(app: str = "twitter-sentiment") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))  # 200 is overkill locally
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Docker HDFS: reach the datanode by hostname (add `127.0.0.1 datanode` to /etc/hosts)
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .getOrCreate()
    )


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--stage", choices=["bronze", "silver", "gold", "all", "publish"], default="all")
    p.add_argument("--raw", default=None, help="raw JSON path (local dir or hdfs://...)")
    p.add_argument("--lake", default=None, help="output lake folder (default data/lake)")
    p.add_argument("--bq-project", default=os.getenv("GCP_PROJECT"))
    p.add_argument("--bq-dataset", default="twitter_analytics")
    p.add_argument("--pause", action="store_true",
                   help="keep Spark alive at the end so you can explore the Spark UI at http://localhost:4040")
    a = p.parse_args()

    cfg = PipelineConfig.local(a.raw, a.lake)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    if a.stage in ("bronze", "all"):
        pipeline.run_bronze(spark, cfg)
    if a.stage in ("silver", "all"):
        pipeline.run_silver(spark, cfg)
    if a.stage in ("gold", "all"):
        pipeline.run_gold(spark, cfg)
    if a.stage == "publish":
        if not a.bq_project:
            sys.exit("--bq-project (or GCP_PROJECT env var) is required for publish")
        from twitter_pipeline.bigquery_loader import BigQueryTarget, publish_gold
        frames = {n: io.read(spark, cfg, "gold", n) for n in GOLD_TABLES}
        publish_gold(frames, BigQueryTarget(project=a.bq_project, dataset=a.bq_dataset))
    if a.pause:
        input(f"\nSpark UI is live at {spark.sparkContext.uiWebUrl} - press Enter to stop Spark... ")
    spark.stop()


if __name__ == "__main__":
    main()
