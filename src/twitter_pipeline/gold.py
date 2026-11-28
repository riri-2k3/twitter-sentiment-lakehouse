"""
GOLD = small, business-shaped aggregates. These are what get pushed to BigQuery
and drive BI dashboards. Each function answers one business question.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _sentiment_counts() -> list:
    return [
        F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0)).alias("positive_tweets"),
        F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_tweets"),
        F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0)).alias("neutral_tweets"),
        F.round(F.avg("sentiment_score"), 4).alias("avg_sentiment"),
    ]


def hashtag_sentiment_hourly(silver: DataFrame) -> DataFrame:
    """Q: How does sentiment for each hashtag move hour by hour? (campaign / crisis monitoring)"""
    return (
        silver.select("*", F.explode("hashtags").alias("hashtag"))
        .groupBy("event_date", "event_hour", "hashtag")
        .agg(F.count("*").alias("tweet_count"),
             F.countDistinct("user_id").alias("unique_users"),
             *_sentiment_counts(),
             F.sum("engagement").alias("total_engagement"))
        # Net Sentiment Score: (pos - neg) / scored tweets, in [-1, 1]
        .withColumn("net_sentiment",
                    F.round((F.col("positive_tweets") - F.col("negative_tweets"))
                            / F.greatest(F.col("positive_tweets") + F.col("negative_tweets")
                                         + F.col("neutral_tweets"), F.lit(1)), 4))
    )


def daily_summary(silver: DataFrame) -> DataFrame:
    """Q: Overall daily health of the conversation, per language."""
    return (
        silver.groupBy("event_date", "lang")
        .agg(F.count("*").alias("tweet_count"),
             F.sum(F.col("is_retweet").cast("int")).alias("retweets"),
             F.sum(F.col("is_reply").cast("int")).alias("replies"),
             F.countDistinct("user_id").alias("unique_users"),
             *_sentiment_counts(),
             F.sum("engagement").alias("total_engagement"),
             F.round(F.avg("engagement"), 2).alias("avg_engagement"))
    )


def top_influencers(silver: DataFrame, top_n: int = 100) -> DataFrame:
    """Q: Who drove the most engagement each day, and was their tone positive or negative?"""
    per_user = (
        silver.filter(~F.col("is_retweet"))
        .groupBy("event_date", "user_id", "screen_name")
        .agg(F.max("followers_count").alias("followers_count"),
             F.max(F.col("is_verified").cast("int")).cast("boolean").alias("is_verified"),
             F.count("*").alias("original_tweets"),
             F.sum("engagement").alias("total_engagement"),
             F.round(F.avg("engagement_rate"), 6).alias("avg_engagement_rate"),
             F.round(F.avg("sentiment_score"), 4).alias("avg_sentiment"))
    )
    w = Window.partitionBy("event_date").orderBy(F.desc("total_engagement"), F.asc("user_id"))
    return per_user.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= top_n)


def trending_hashtags(silver: DataFrame) -> DataFrame:
    """Q: Which hashtags are growing fastest day-over-day?"""
    daily = (silver.select("event_date", F.explode("hashtags").alias("hashtag"), "sentiment_score")
             .groupBy("event_date", "hashtag")
             .agg(F.count("*").alias("tweet_count"), F.round(F.avg("sentiment_score"), 4).alias("avg_sentiment")))
    w_tag = Window.partitionBy("hashtag").orderBy("event_date")
    w_day = Window.partitionBy("event_date").orderBy(F.desc("tweet_count"), F.asc("hashtag"))
    return (daily
            .withColumn("prev_day_count", F.lag("tweet_count").over(w_tag))
            .withColumn("dod_growth_pct",
                        F.round((F.col("tweet_count") - F.col("prev_day_count")) * 100.0 / F.col("prev_day_count"), 2))
            .withColumn("volume_rank", F.dense_rank().over(w_day)))


def engagement_by_time(silver: DataFrame) -> DataFrame:
    """Q: When should a brand post? Avg engagement by IST hour-of-day x day-of-week."""
    ist = F.from_utc_timestamp("created_at", "Asia/Kolkata")
    return (silver.filter(~F.col("is_retweet"))
            .groupBy(F.date_format(ist, "E").alias("day_of_week"),
                     F.dayofweek(ist).alias("day_num"),
                     F.hour(ist).alias("hour_ist"))
            .agg(F.count("*").alias("tweet_count"),
                 F.round(F.avg("engagement"), 2).alias("avg_engagement"),
                 F.round(F.percentile_approx("engagement", 0.5), 2).alias("median_engagement")))


GOLD_TABLES = {
    "hashtag_sentiment_hourly": (hashtag_sentiment_hourly, ["event_date"]),
    "daily_summary": (daily_summary, ["event_date"]),
    "top_influencers": (top_influencers, ["event_date"]),
    "trending_hashtags": (trending_hashtags, ["event_date"]),
    "engagement_by_time": (engagement_by_time, None),
}
