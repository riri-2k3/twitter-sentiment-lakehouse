-- BigQuery serving layer: DDL for the gold tables.
-- The Python loader creates these automatically; this file documents the contract
-- and lets you create them by hand to learn the syntax.
-- Run in the BigQuery console with your project selected.

CREATE SCHEMA IF NOT EXISTS twitter_analytics
OPTIONS (location = 'US', description = 'Twitter sentiment & engagement marts (from Databricks gold)');

-- PARTITION BY: queries filtered on event_date only scan those days  -> lower cost
-- CLUSTER BY  : rows sorted by hashtag inside each partition          -> even less scanned
CREATE TABLE IF NOT EXISTS twitter_analytics.hashtag_sentiment_hourly (
  event_date        DATE      NOT NULL,
  event_hour        TIMESTAMP NOT NULL,
  hashtag           STRING    NOT NULL,
  tweet_count       INT64,
  unique_users      INT64,
  positive_tweets   INT64,
  negative_tweets   INT64,
  neutral_tweets    INT64,
  avg_sentiment     FLOAT64,
  total_engagement  INT64,
  net_sentiment     FLOAT64 OPTIONS (description = '(pos - neg) / scored tweets, range -1..1')
)
PARTITION BY event_date
CLUSTER BY hashtag
OPTIONS (require_partition_filter = FALSE);

CREATE TABLE IF NOT EXISTS twitter_analytics.daily_summary (
  event_date DATE, lang STRING, tweet_count INT64, retweets INT64, replies INT64,
  unique_users INT64, positive_tweets INT64, negative_tweets INT64, neutral_tweets INT64,
  avg_sentiment FLOAT64, total_engagement INT64, avg_engagement FLOAT64
) PARTITION BY event_date CLUSTER BY lang;

CREATE TABLE IF NOT EXISTS twitter_analytics.top_influencers (
  event_date DATE, user_id INT64, screen_name STRING, followers_count INT64, is_verified BOOL,
  original_tweets INT64, total_engagement INT64, avg_engagement_rate FLOAT64,
  avg_sentiment FLOAT64, `rank` INT64
) PARTITION BY event_date CLUSTER BY screen_name;

CREATE TABLE IF NOT EXISTS twitter_analytics.trending_hashtags (
  event_date DATE, hashtag STRING, tweet_count INT64, avg_sentiment FLOAT64,
  prev_day_count INT64, dod_growth_pct FLOAT64, volume_rank INT64
) PARTITION BY event_date CLUSTER BY hashtag;

CREATE TABLE IF NOT EXISTS twitter_analytics.engagement_by_time (
  day_of_week STRING, day_num INT64, hour_ist INT64, tweet_count INT64,
  avg_engagement FLOAT64, median_engagement FLOAT64
) CLUSTER BY day_num, hour_ist;
