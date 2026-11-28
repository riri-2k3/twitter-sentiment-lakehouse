# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Publish gold → Google BigQuery
# MAGIC
# MAGIC **Concepts:** secrets management, BigQuery load jobs, partitioned + clustered tables.
# MAGIC
# MAGIC **One-time setup** (see `docs/04_bigquery.md`):
# MAGIC 1. GCP project with BigQuery API enabled (sandbox is fine, no card needed)
# MAGIC 2. Service account with roles *BigQuery Data Editor* + *BigQuery Job User* → download JSON key
# MAGIC 3. Store the key as a Databricks secret (never paste keys into notebooks / Git):
# MAGIC    ```
# MAGIC    databricks secrets create-scope gcp
# MAGIC    databricks secrets put-secret gcp bq-sa-key --string-value "$(cat key.json)"
# MAGIC    ```

# COMMAND ----------

# MAGIC %pip install google-cloud-bigquery pyarrow --quiet

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../../src"))

from twitter_pipeline import io
from twitter_pipeline.bigquery_loader import BigQueryTarget, publish_gold
from twitter_pipeline.config import PipelineConfig
from twitter_pipeline.gold import GOLD_TABLES

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "twitter")
dbutils.widgets.text("gcp_project", "")
dbutils.widgets.text("bq_dataset", "twitter_analytics")
cfg = PipelineConfig.databricks(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")

target = BigQueryTarget(
    project=dbutils.widgets.get("gcp_project"),
    dataset=dbutils.widgets.get("bq_dataset"),
    credentials_json=dbutils.secrets.get("gcp", "bq-sa-key"),
)
assert target.project, "Set the gcp_project widget"

# COMMAND ----------

frames = {name: io.read(spark, cfg, "gold", name) for name in GOLD_TABLES}
counts = publish_gold(frames, target)

# Reconciliation: row counts must match between Databricks and BigQuery
for name, df in frames.items():
    src = df.count()
    assert src == counts[name], f"{name}: Databricks {src} vs BigQuery {counts[name]}"
print("Reconciliation passed:", counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Alternative for big tables: the Spark BigQuery connector
# MAGIC On a **classic** cluster (not serverless/Free Edition) you can write straight from Spark,
# MAGIC staged through a GCS bucket — scales to billions of rows:
# MAGIC ```python
# MAGIC (df.write.format("bigquery")
# MAGIC    .option("table", f"{project}.twitter_analytics.hashtag_sentiment_hourly")
# MAGIC    .option("temporaryGcsBucket", "my-staging-bucket")
# MAGIC    .option("partitionField", "event_date").option("clusteredFields", "hashtag")
# MAGIC    .mode("overwrite").save())
# MAGIC ```
