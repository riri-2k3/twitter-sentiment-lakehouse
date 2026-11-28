"""
Explicit schema for raw tweet JSON.

Why not let Spark infer it?
  * Inference scans the data (slow on TBs) and changes when a field happens to be
    missing in a batch -> silently different schemas between runs.
  * An explicit schema + PERMISSIVE mode + `_corrupt_record` gives us schema
    enforcement AND a quarantine for malformed lines.

Only the fields we actually use are declared; Spark ignores the rest.
"""
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

USER = StructType([
    StructField("id", LongType()),
    StructField("screen_name", StringType()),
    StructField("name", StringType()),
    StructField("followers_count", LongType()),
    StructField("friends_count", LongType()),
    StructField("verified", BooleanType()),
    StructField("location", StringType()),
    StructField("created_at", StringType()),
])

ENTITIES = StructType([
    StructField("hashtags", ArrayType(StructType([StructField("text", StringType())]))),
    StructField("user_mentions", ArrayType(StructType([
        StructField("screen_name", StringType()), StructField("id", LongType())]))),
    StructField("urls", ArrayType(StructType([StructField("expanded_url", StringType())]))),
])

# Fields shared by a tweet and the original tweet embedded in a retweet
_CORE = [
    StructField("created_at", StringType()),
    StructField("id", LongType()),
    StructField("text", StringType()),
    StructField("truncated", BooleanType()),
    StructField("extended_tweet", StructType([StructField("full_text", StringType())])),
    StructField("lang", StringType()),
    StructField("user", USER),
    StructField("entities", ENTITIES),
    StructField("retweet_count", LongType()),
    StructField("favorite_count", LongType()),
    StructField("reply_count", LongType()),
    StructField("quote_count", LongType()),
]

RAW_TWEET = StructType(_CORE + [
    StructField("source", StringType()),
    StructField("in_reply_to_status_id", LongType()),
    StructField("in_reply_to_screen_name", StringType()),
    StructField("is_quote_status", BooleanType()),
    StructField("quoted_status", StructType([StructField("id", LongType())])),
    StructField("retweeted_status", StructType(_CORE)),
    # Delete events share the stream: {"delete": {"status": {"id": ..., "user_id": ...}}}
    StructField("delete", StructType([
        StructField("status", StructType([
            StructField("id", LongType()), StructField("user_id", LongType())])),
        StructField("timestamp_ms", StringType()),
    ])),
    # Malformed lines land here instead of failing the job (PERMISSIVE mode)
    StructField("_corrupt_record", StringType()),
])
