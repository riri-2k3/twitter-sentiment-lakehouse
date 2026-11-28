# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — catalog objects + landing data
# MAGIC
# MAGIC **What you learn here:** Unity Catalog's 3-level namespace (`catalog.schema.table`),
# MAGIC **Volumes** (governed folders for raw files), and installing Python libs on serverless compute.
# MAGIC
# MAGIC | Object | Name | Purpose |
# MAGIC |---|---|---|
# MAGIC | Catalog | `workspace` | default catalog in Databricks Free Edition |
# MAGIC | Schema | `twitter` | holds all bronze/silver/gold tables |
# MAGIC | Volume | `landing` | raw JSON files copied out of HDFS |
# MAGIC
# MAGIC Raw data gets here in one of two ways:
# MAGIC 1. **The real path:** generate locally → ingest into Docker HDFS → `scripts/export_hdfs_to_databricks.sh`
# MAGIC 2. **Shortcut:** set `generate_here = yes` below to run the generator straight into the volume.

# COMMAND ----------

# MAGIC %pip install vaderSentiment google-cloud-bigquery pyarrow --quiet

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "twitter")
dbutils.widgets.dropdown("generate_here", "no", ["no", "yes"])
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT 'Twitter sentiment & engagement lakehouse'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing COMMENT 'Raw JSON exported from HDFS'")
display(spark.sql(f"SHOW VOLUMES IN {catalog}.{schema}"))

# COMMAND ----------

import os, subprocess, sys

raw_path = f"/Volumes/{catalog}/{schema}/landing/raw"
if dbutils.widgets.get("generate_here") == "yes":
    repo_root = os.path.abspath("../..")
    subprocess.run([sys.executable, f"{repo_root}/scripts/generate_tweets.py",
                    "--out", raw_path, "--days", "3", "--tweets-per-hour", "400"], check=True)

# Volumes behave like a normal folder for Python *and* Spark
display(dbutils.fs.ls(raw_path))
