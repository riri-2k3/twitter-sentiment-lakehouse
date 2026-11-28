"""
SILVER = clean, flat, deduplicated, one row per tweet, enriched with sentiment
and engagement. This is the table analysts would query for ad-hoc questions.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .sentiment import sentiment_label, vader_compound

# Twitter format: "Sun Nov 01 14:10:27 +0000 2026". Spark 3+'s parser refuses to PARSE
# day-of-week ('EEE'), so we strip the first 4 chars instead of switching the whole
# session to spark.sql.legacy.timeParserPolicy=LEGACY (a common but sloppy fix).
TWITTER_TS = "MMM dd HH:mm:ss Z yyyy"


def parse_twitter_ts(col: str) -> F.Column:
    return F.to_timestamp(F.regexp_replace(F.col(col), r"^[A-Za-z]{3} ", ""), TWITTER_TS)

# Weighted engagement: a reply/quote costs the user more effort than a like.
ENGAGEMENT_WEIGHTS = {"favorite_count": 1, "retweet_count": 2, "reply_count": 3, "quote_count": 2}


def quarantine(bronze: DataFrame) -> DataFrame:
    """Malformed lines, kept for debugging / reprocessing."""
    return (bronze.filter(F.col("record_type") == "corrupt")
            .select("_corrupt_record", "_source_file", "_ingested_at", "dt", "hour"))


def deletes(bronze: DataFrame) -> DataFrame:
    """Tweet ids the platform told us to remove (compliance: must be honoured downstream)."""
    return (bronze.filter(F.col("record_type") == "delete")
            .select(F.col("delete.status.id").alias("tweet_id"),
                    F.col("delete.status.user_id").alias("user_id"),
                    (F.col("delete.timestamp_ms").cast("long") / 1000).cast("timestamp").alias("deleted_at"))
            .dropDuplicates(["tweet_id"]))


def clean_text(col: F.Column) -> F.Column:
    c = F.regexp_replace(col, r"^RT @\w+:\s*", "")        # retweet prefix
    c = F.regexp_replace(c, r"https?://\S+", "")           # links
    c = F.regexp_replace(c, r"@\w+", "")                   # mentions
    c = F.regexp_replace(c, r"#", "")                      # keep hashtag word, drop symbol
    c = F.regexp_replace(c, r"\s+", " ")
    return F.trim(c)


def flatten(bronze: DataFrame) -> DataFrame:
    t = bronze.filter(F.col("record_type") == "tweet")
    is_rt = F.col("retweeted_status").isNotNull()
    # For retweets, the meaningful text is the ORIGINAL tweet's full text.
    full_text = F.when(is_rt, F.coalesce("retweeted_status.extended_tweet.full_text", "retweeted_status.text")) \
                 .otherwise(F.coalesce("extended_tweet.full_text", "text"))

    return t.select(
        F.col("id").alias("tweet_id"),
        parse_twitter_ts("created_at").alias("created_at"),
        F.col("user.id").alias("user_id"),
        F.col("user.screen_name").alias("screen_name"),
        F.col("user.followers_count").alias("followers_count"),
        F.coalesce("user.verified", F.lit(False)).alias("is_verified"),
        F.col("lang"),
        full_text.alias("text"),
        F.array_distinct(F.transform("entities.hashtags", lambda h: F.lower(h["text"]))).alias("hashtags"),
        F.transform("entities.user_mentions", lambda m: m["screen_name"]).alias("mentions"),
        F.size(F.coalesce("entities.urls", F.array())).alias("url_count"),
        F.regexp_extract("source", r">([^<]+)<", 1).alias("source_app"),
        is_rt.alias("is_retweet"),
        F.col("in_reply_to_status_id").isNotNull().alias("is_reply"),
        F.coalesce("is_quote_status", F.lit(False)).alias("is_quote"),
        F.col("retweeted_status.id").alias("retweeted_tweet_id"),
        # A retweet object carries the ORIGINAL tweet's counts; zero them so we
        # don't double-count engagement in aggregates.
        *[F.when(is_rt, F.lit(0)).otherwise(F.coalesce(F.col(c), F.lit(0))).alias(c)
          for c in ENGAGEMENT_WEIGHTS],
        "_ingested_at", "_source_file",
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """The same tweet can be delivered several times as its counts grow.
    Keep the latest snapshot (highest engagement, then latest ingest)."""
    w = Window.partitionBy("tweet_id").orderBy(
        F.desc(F.col("favorite_count") + F.col("retweet_count")), F.desc("_ingested_at"), F.desc("_source_file"))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def enrich(df: DataFrame) -> DataFrame:
    engagement = sum(F.col(c) * w for c, w in ENGAGEMENT_WEIGHTS.items())
    score = F.when(F.col("lang") == "en", vader_compound(F.col("clean_text")))
    return (
        df.withColumn("clean_text", clean_text(F.col("text")))
          .withColumn("sentiment_score", score)
          .withColumn("sentiment_label", sentiment_label(F.col("sentiment_score")))
          .withColumn("engagement", engagement)
          .withColumn("engagement_rate",
                      F.round(F.col("engagement") / F.greatest(F.col("followers_count"), F.lit(1)), 6))
          .withColumn("event_date", F.to_date("created_at"))
          .withColumn("event_hour", F.date_trunc("hour", "created_at"))
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    tweets = deduplicate(flatten(bronze))
    deleted = F.broadcast(deletes(bronze).select("tweet_id"))   # small table -> broadcast join
    tweets = (tweets
              .join(deleted, "tweet_id", "left_anti")                                  # deleted tweets
              .join(deleted.withColumnRenamed("tweet_id", "retweeted_tweet_id"),
                    "retweeted_tweet_id", "left_anti"))                               # retweets of them
    return enrich(tweets.filter(F.col("created_at").isNotNull()))
