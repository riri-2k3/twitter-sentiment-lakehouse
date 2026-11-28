"""
Publish gold tables to Google BigQuery.

Design choice: gold tables are SMALL (thousands of rows, not billions), so we
collect them to pandas and use BigQuery *load jobs* via the official Python client.

  + works everywhere: laptop, Databricks serverless/Free Edition (no JARs needed),
    and the free BigQuery sandbox (load jobs are free; streaming inserts are not)
  + atomic per table (WRITE_TRUNCATE replaces the table in one job)
  - not for big data: for large tables use the spark-bigquery connector instead
    (df.write.format("bigquery")...) on a classic cluster — see notebook 04.

Tables are created partitioned by event_date and clustered by the column BI tools
filter on most, which cuts BigQuery scan cost (you pay per byte scanned).
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

# table -> (partition column or None, clustering columns)
BQ_LAYOUT = {
    "hashtag_sentiment_hourly": ("event_date", ["hashtag"]),
    "daily_summary": ("event_date", ["lang"]),
    "top_influencers": ("event_date", ["screen_name"]),
    "trending_hashtags": ("event_date", ["hashtag"]),
    "engagement_by_time": (None, ["day_num", "hour_ist"]),
}


@dataclass
class BigQueryTarget:
    project: str
    dataset: str = "twitter_analytics"
    location: str = "US"           # sandbox datasets must be US or EU
    credentials_json: str | None = None  # service-account JSON string (e.g. from a Databricks secret)


def _client(t: BigQueryTarget):
    from google.cloud import bigquery
    if t.credentials_json:
        import json

        from google.oauth2 import service_account
        creds = service_account.Credentials.from_service_account_info(json.loads(t.credentials_json))
        return bigquery.Client(project=t.project, credentials=creds, location=t.location)
    # Falls back to GOOGLE_APPLICATION_CREDENTIALS or `gcloud auth application-default login`
    return bigquery.Client(project=t.project, location=t.location)


def ensure_dataset(t: BigQueryTarget):
    from google.cloud import bigquery
    client = _client(t)
    ds = bigquery.Dataset(f"{t.project}.{t.dataset}")
    ds.location = t.location
    client.create_dataset(ds, exists_ok=True)
    return client


def load_table(client, t: BigQueryTarget, name: str, df: DataFrame) -> int:
    from google.cloud import bigquery
    partition_col, cluster_cols = BQ_LAYOUT.get(name, (None, []))
    pdf = df.toPandas()
    # Spark hands back naive datetimes in the session time zone (we pin it to UTC).
    # Mark them as UTC so BigQuery types them TIMESTAMP rather than zone-less DATETIME.
    import pandas as pd
    for col in pdf.columns:
        if pd.api.types.is_datetime64_dtype(pdf[col]) and pdf[col].dt.tz is None:
            pdf[col] = pdf[col].dt.tz_localize("UTC")
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,  # idempotent re-runs
        clustering_fields=cluster_cols or None,
        time_partitioning=(bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY,
                                                     field=partition_col) if partition_col else None),
    )
    table_id = f"{t.project}.{t.dataset}.{name}"
    client.load_table_from_dataframe(pdf, table_id, job_config=job_config).result()
    n = client.get_table(table_id).num_rows
    print(f"  -> bq://{table_id}: {n} rows")
    return n


def publish_gold(gold_frames: dict[str, DataFrame], t: BigQueryTarget) -> dict[str, int]:
    client = ensure_dataset(t)
    return {name: load_table(client, t, name, df) for name, df in gold_frames.items()}
