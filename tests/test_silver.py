from conftest import tweet
from pyspark.sql import functions as F

from twitter_pipeline import bronze as b
from twitter_pipeline import silver as s


def _bronze(spark, path):
    return b.to_bronze(b.read_raw(spark, path)).cache()


def test_record_types_and_partitions(spark, make_raw):
    path = make_raw([tweet(1), '{"id": 2, "text": "trunc', {"delete": {"status": {"id": 1, "user_id": 1}}}])
    br = _bronze(spark, path)
    types = {r["record_type"]: r["count"] for r in br.groupBy("record_type").count().collect()}
    assert types == {"tweet": 1, "corrupt": 1, "delete": 1}
    row = br.filter("record_type = 'tweet'").first()
    assert (row["dt"], row["hour"]) == ("2026-11-01", "10")
    assert row["_source_file"].endswith("part.json")


def test_twitter_timestamp_parsing(spark):
    df = spark.createDataFrame([("Sun Nov 01 14:10:27 +0000 2026",), ("Mon Nov 02 00:00:01 +0530 2026",)], ["c"])
    # format inside Spark (session TZ = UTC); .collect() would convert to the machine's local TZ
    got = [r[0] for r in df.select(F.date_format(s.parse_twitter_ts("c"), "yyyy-MM-dd'T'HH:mm:ss")).collect()]
    assert got == ["2026-11-01T14:10:27", "2026-11-01T18:30:01"]  # +0530 converted to UTC


def test_clean_text(spark):
    df = spark.createDataFrame([("RT @bob: Loving #ipl so much @alice https://t.co/abc  !",)], ["t"])
    assert df.select(s.clean_text(F.col("t"))).first()[0] == "Loving ipl so much !"


def test_retweet_uses_original_text_and_zero_counts(spark, make_raw):
    original = tweet(10, text="original great tweet", favs=50, rts=5)
    rt = tweet(11, text="RT @user1: original great…", favs=50, rts=5, retweeted_status=original)
    silver = s.flatten(_bronze(spark, make_raw([original, rt])))
    r = silver.filter("tweet_id = 11").first()
    assert r["is_retweet"] and r["text"] == "original great tweet"
    assert r["favorite_count"] == 0 and r["retweet_count"] == 0  # no double counting
    assert r["retweeted_tweet_id"] == 10


def test_dedup_keeps_latest_snapshot(spark, make_raw):
    path = make_raw([tweet(1, favs=3), tweet(1, favs=9), tweet(2)])
    out = s.deduplicate(s.flatten(_bronze(spark, path)))
    assert out.count() == 2
    assert out.filter("tweet_id = 1").first()["favorite_count"] == 9


def test_deletes_remove_tweet_and_its_retweets(spark, make_raw):
    orig = tweet(1, text="to be deleted")
    path = make_raw([
        orig, tweet(2, retweeted_status=orig), tweet(3, text="keep me"),
        {"delete": {"status": {"id": 1, "user_id": 1}, "timestamp_ms": "1793000000000"}},
    ])
    out = s.to_silver(_bronze(spark, path))
    assert [r["tweet_id"] for r in out.collect()] == [3]


def test_hashtags_lowercased_and_distinct(spark, make_raw):
    path = make_raw([tweet(1, hashtags=["IPL", "ipl", "AI"])])
    tags = s.flatten(_bronze(spark, path)).first()["hashtags"]
    assert sorted(tags) == ["ai", "ipl"]


def test_engagement_and_rate(spark, make_raw):
    path = make_raw([tweet(1, favs=10, rts=5, replies=2, quotes=1, followers=1000)])
    r = s.to_silver(_bronze(spark, path)).first()
    assert r["engagement"] == 10 * 1 + 5 * 2 + 2 * 3 + 1 * 2  # 28
    assert r["engagement_rate"] == 0.028
