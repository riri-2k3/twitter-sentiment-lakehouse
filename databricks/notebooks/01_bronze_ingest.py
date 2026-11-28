# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — raw JSON → Delta
# MAGIC
# MAGIC **Concepts:** explicit schemas vs inference, `PERMISSIVE` mode + `_corrupt_record`,
# MAGIC partition discovery (`dt=…/hour=…`), the hidden `_metadata` column for lineage,
# MAGIC and Delta Lake tables (ACID, time travel).

# COMMAND ----------

# MAGIC %pip install vaderSentiment --quiet

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../../src"))   # import our package from the Git folder

from twitter_pipeline import bronze, quality, io
from twitter_pipeline.config import PipelineConfig

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "twitter")
cfg = PipelineConfig.databricks(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(cfg)

# COMMAND ----------

raw = bronze.read_raw(spark, cfg.raw_path)
raw.printSchema()

# COMMAND ----------

# MAGIC %md Peek at the mess before cleaning it: how many tweets / deletes / corrupt lines?

# COMMAND ----------

br = bronze.to_bronze(raw)
display(br.groupBy("dt", "record_type").count().orderBy("dt", "record_type"))

# COMMAND ----------

target = io.write(br, cfg, "bronze", "tweets", partition_by=["dt"])
quality.enforce(quality.check_bronze(spark.table(target), cfg.max_corrupt_ratio))

# COMMAND ----------

# MAGIC %md ### Delta Lake: every write is a versioned commit
# MAGIC Re-run this notebook and watch a new version appear. Try `SELECT * FROM … VERSION AS OF 0`.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {target}").select("version", "timestamp", "operation", "operationMetrics"))
