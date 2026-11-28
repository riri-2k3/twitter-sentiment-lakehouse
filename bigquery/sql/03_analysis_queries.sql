-- Ad-hoc analysis queries. Tip: check "bytes processed" (top-right of the editor)
-- before running — that's what BigQuery bills. Partition filters shrink it.

-- Q1. Most positive vs most negative hashtags (min volume to avoid noise)
SELECT hashtag, SUM(tweets) AS tweets, ROUND(AVG(net_sentiment), 3) AS avg_net_sentiment
FROM twitter_analytics.v_hashtag_daily
GROUP BY hashtag HAVING tweets > 200
ORDER BY avg_net_sentiment DESC;

-- Q2. Best time to post (IST): top 10 hour/day slots by median engagement
SELECT day_of_week, hour_ist, tweet_count, median_engagement
FROM twitter_analytics.engagement_by_time
WHERE tweet_count >= 30
ORDER BY median_engagement DESC LIMIT 10;

-- Q3. Influencers who are consistently in the top 10 (appear on 2+ days)
SELECT screen_name, COUNT(*) AS days_in_top10, SUM(total_engagement) AS engagement,
       ROUND(AVG(avg_sentiment), 3) AS tone
FROM twitter_analytics.top_influencers
WHERE `rank` <= 10
GROUP BY screen_name HAVING days_in_top10 >= 2
ORDER BY engagement DESC;

-- Q4. Partition pruning demo: compare "bytes processed" for these two
SELECT COUNT(*) FROM twitter_analytics.hashtag_sentiment_hourly;                                  -- full scan
SELECT COUNT(*) FROM twitter_analytics.hashtag_sentiment_hourly WHERE event_date = '2026-11-02';   -- 1 partition

-- Q5. Peak hour per hashtag (QUALIFY filters on a window function, BigQuery-specific)
SELECT hashtag, event_hour, tweet_count
FROM twitter_analytics.hashtag_sentiment_hourly
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY hashtag ORDER BY tweet_count DESC) = 1
ORDER BY tweet_count DESC;
