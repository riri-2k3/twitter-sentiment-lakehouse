# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — clean, flatten, dedupe, score sentiment
# MAGIC
# MAGIC **Concepts:** flattening nested structs/arrays, higher-order functions (`transform`),
# MAGIC window functions for dedup, broadcast `left_anti` joins, pandas UDFs (Arrow),
# MAGIC and reading the physical plan with `.explain()`.

# COMMAND ----------

# MAGIC %pip install vaderSentiment --quiet

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../../src"))

from twitter_pipeline import silver, quality, io
from twitter_pipeline.config import PipelineConfig

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "twitter")
cfg = PipelineConfig.databricks(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")

br = io.read(spark, cfg, "bronze", "tweets")

# COMMAND ----------

io.write(silver.quarantine(br), cfg, "silver", "quarantine")
io.write(silver.deletes(br), cfg, "silver", "deletes")

slv = silver.to_silver(br)
slv.explain(mode="formatted")   # look for: BroadcastHashJoin (LeftAnti), Window, ArrowEvalPython

# COMMAND ----------

target = io.write(slv, cfg, "silver", "tweets", partition_by=["event_date"])
quality.enforce(quality.check_silver(spark.table(target)))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check in SQL: does sentiment look sensible per hashtag?
# MAGIC SELECT h AS hashtag, COUNT(*) AS tweets, ROUND(AVG(sentiment_score), 3) AS avg_sentiment
# MAGIC FROM workspace.twitter.silver_tweets LATERAL VIEW explode(hashtags) t AS h
# MAGIC GROUP BY h ORDER BY avg_sentiment

# COMMAND ----------

# MAGIC %md ### Delta maintenance: compact small files & co-locate data
# MAGIC `OPTIMIZE … ZORDER BY` rewrites files so queries filtering on `user_id` skip more data.

# COMMAND ----------

display(spark.sql(f"OPTIMIZE {target} ZORDER BY (user_id)"))
