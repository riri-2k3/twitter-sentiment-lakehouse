"""Tests the loader against a fake client (no GCP account needed)."""
import datetime as dt

import pytest

pytest.importorskip("google.cloud.bigquery")

from twitter_pipeline import bigquery_loader as bq  # noqa: E402


class FakeJob:
    def result(self):
        return self


class FakeClient:
    def __init__(self):
        self.loaded = {}

    def load_table_from_dataframe(self, pdf, table_id, job_config):
        self.loaded[table_id] = (pdf, job_config)
        return FakeJob()

    def get_table(self, table_id):
        return type("T", (), {"num_rows": len(self.loaded[table_id][0])})


def test_load_table_partitioning_and_utc(spark):
    df = spark.createDataFrame(
        [(dt.date(2026, 11, 1), dt.datetime(2026, 11, 1, 10, tzinfo=dt.timezone.utc), "ipl", 5)],
        "event_date date, event_hour timestamp, hashtag string, tweet_count long")
    client = FakeClient()
    n = bq.load_table(client, bq.BigQueryTarget(project="p"), "hashtag_sentiment_hourly", df)
    pdf, cfg = client.loaded["p.twitter_analytics.hashtag_sentiment_hourly"]
    assert n == 1
    assert cfg.time_partitioning.field == "event_date"
    assert cfg.clustering_fields == ["hashtag"]
    assert cfg.write_disposition == "WRITE_TRUNCATE"
    assert str(pdf["event_hour"].dt.tz) == "UTC"
    assert pdf["event_hour"].iloc[0].hour == 10      # 10:00 UTC preserved, not shifted
