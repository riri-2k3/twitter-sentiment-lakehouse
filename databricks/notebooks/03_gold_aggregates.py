# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — business aggregates
# MAGIC
# MAGIC **Concepts:** `groupBy().agg()`, `explode`, ranking windows (`row_number`, `dense_rank`),
# MAGIC `lag` for day-over-day growth, `cache()` when one DataFrame feeds many outputs.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../../src"))

from twitter_pipeline import io
from twitter_pipeline.config import PipelineConfig
from twitter_pipeline.gold import GOLD_TABLES

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "twitter")
cfg = PipelineConfig.databricks(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")

silver = io.read(spark, cfg, "silver", "tweets")

# COMMAND ----------

for name, (fn, parts) in GOLD_TABLES.items():
    target = io.write(fn(silver), cfg, "gold", name, partition_by=parts)
    print(f"{target}: {spark.table(target).count()} rows")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_date, hashtag, tweet_count, dod_growth_pct, avg_sentiment
# MAGIC FROM workspace.twitter.gold_trending_hashtags
# MAGIC WHERE volume_rank <= 5 ORDER BY event_date, volume_rank
