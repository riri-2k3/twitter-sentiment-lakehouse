-- Views = the stable contract for BI tools (Looker Studio / Power BI / Tableau).
-- Dashboards point at views, so table refactors don't break reports.

-- 1. Daily hashtag scorecard with 3-day rolling sentiment
CREATE OR REPLACE VIEW twitter_analytics.v_hashtag_daily AS
WITH daily AS (
  SELECT event_date, hashtag,
         SUM(tweet_count)                         AS tweets,
         SUM(total_engagement)                    AS engagement,
         SUM(positive_tweets)                     AS pos,
         SUM(negative_tweets)                     AS neg,
         SUM(positive_tweets + negative_tweets + neutral_tweets) AS scored
  FROM twitter_analytics.hashtag_sentiment_hourly
  GROUP BY event_date, hashtag
)
SELECT *,
       SAFE_DIVIDE(pos - neg, scored) AS net_sentiment,
       AVG(SAFE_DIVIDE(pos - neg, scored)) OVER (
         PARTITION BY hashtag ORDER BY event_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS net_sentiment_3d_avg
FROM daily;

-- 2. Crisis alerts: hours where a hashtag turned sharply negative on meaningful volume
CREATE OR REPLACE VIEW twitter_analytics.v_negative_spikes AS
WITH h AS (
  SELECT *,
         AVG(net_sentiment) OVER w  AS baseline_sentiment,
         STDDEV(net_sentiment) OVER w AS sd_sentiment
  FROM twitter_analytics.hashtag_sentiment_hourly
  WINDOW w AS (PARTITION BY hashtag ORDER BY event_hour ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING)
)
SELECT event_hour, hashtag, tweet_count, net_sentiment, baseline_sentiment,
       SAFE_DIVIDE(net_sentiment - baseline_sentiment, sd_sentiment) AS z_score
FROM h
WHERE tweet_count >= 20
  AND SAFE_DIVIDE(net_sentiment - baseline_sentiment, sd_sentiment) < -2;

-- 3. Share of voice per day
CREATE OR REPLACE VIEW twitter_analytics.v_share_of_voice AS
SELECT event_date, hashtag, tweet_count,
       ROUND(100 * tweet_count / SUM(tweet_count) OVER (PARTITION BY event_date), 2) AS share_pct
FROM twitter_analytics.trending_hashtags;
