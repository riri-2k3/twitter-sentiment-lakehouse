import datetime as dt

import pytest
from pyspark.sql import functions as F

from twitter_pipeline import gold, quality
from twitter_pipeline.sentiment import sentiment_label, vader_compound


def test_vader_labels(spark):
    df = spark.createDataFrame(
        [("I absolutely love this, amazing!",), ("This is terrible and I hate it",), ("Reading the news",), (None,)],
        ["t"])
    out = df.select(sentiment_label(vader_compound("t")).alias("l")).collect()
    assert [r["l"] for r in out] == ["positive", "negative", "neutral", "unscored"]


def _silver(spark, rows):
    cols = ["tweet_id", "user_id", "screen_name", "hashtags", "sentiment_score", "sentiment_label",
            "engagement", "engagement_rate", "followers_count", "is_verified", "is_retweet", "is_reply",
            "lang", "created_at"]
    df = spark.createDataFrame(rows, cols)
    return (df.withColumn("event_date", F.to_date("created_at"))
              .withColumn("event_hour", F.date_trunc("hour", "created_at")))


D1 = dt.datetime(2026, 11, 1, 10, 15, tzinfo=dt.timezone.utc)
D2 = dt.datetime(2026, 11, 2, 10, 15, tzinfo=dt.timezone.utc)


@pytest.fixture
def silver(spark):
    return _silver(spark, [
        (1, 1, "a", ["ipl"], 0.8, "positive", 10, 0.1, 100, False, False, False, "en", D1),
        (2, 2, "b", ["ipl", "ai"], -0.6, "negative", 30, 0.3, 100, True, False, False, "en", D1),
        (3, 1, "a", ["ipl"], 0.0, "neutral", 5, 0.05, 100, False, False, True, "en", D1),
        (4, 3, "c", ["ipl"], 0.5, "positive", 0, 0.0, 10, False, True, False, "en", D2),
        (5, 3, "c", ["ipl"], 0.5, "positive", 1, 0.1, 10, False, False, False, "en", D2),
        (6, 3, "c", ["ipl"], None, "unscored", 1, 0.1, 10, False, False, False, "hi", D2),
    ])


def test_hashtag_sentiment_hourly(silver):
    r = {x["hashtag"]: x for x in gold.hashtag_sentiment_hourly(silver)
         .filter(F.col("event_date") == dt.date(2026, 11, 1)).collect()}
    ipl = r["ipl"]
    assert (ipl["tweet_count"], ipl["unique_users"]) == (3, 2)
    assert (ipl["positive_tweets"], ipl["negative_tweets"], ipl["neutral_tweets"]) == (1, 1, 1)
    assert ipl["net_sentiment"] == 0.0 and ipl["total_engagement"] == 45
    assert r["ai"]["net_sentiment"] == -1.0


def test_trending_growth(silver):
    rows = {(x["event_date"], x["hashtag"]): x for x in gold.trending_hashtags(silver).collect()}
    day2 = rows[(dt.date(2026, 11, 2), "ipl")]
    assert day2["prev_day_count"] == 3 and day2["tweet_count"] == 3 and day2["dod_growth_pct"] == 0.0
    assert rows[(dt.date(2026, 11, 1), "ipl")]["volume_rank"] == 1


def test_top_influencers_excludes_retweets_and_ranks(silver):
    out = gold.top_influencers(silver).filter(F.col("event_date") == dt.date(2026, 11, 1)).orderBy("rank").collect()
    assert [(r["screen_name"], r["total_engagement"], r["rank"]) for r in out] == [("b", 30, 1), ("a", 15, 2)]
    day2 = gold.top_influencers(silver).filter(F.col("event_date") == dt.date(2026, 11, 2)).first()
    assert day2["original_tweets"] == 2  # tweet 4 is a retweet


def test_quality_gate_fails_on_duplicates(spark, silver):
    dupes = silver.unionByName(silver.limit(1))
    with pytest.raises(quality.DataQualityError):
        quality.enforce(quality.check_silver(dupes))
    quality.enforce(quality.check_silver(silver))  # clean data passes
