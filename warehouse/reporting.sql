-- Run in the same Snowflake database/schema used by pipelines.load_snowflake.
-- QOE_GOLD is created by that loader; values are sums, not pre-averaged ratios.
CREATE OR REPLACE VIEW DAILY_QOE AS
SELECT TO_DATE(TO_TIMESTAMP_NTZ(window_start)) AS day,
       region, cdn, SUM(samples) AS samples,
       SUM(rebuffer_ms) / NULLIF(SUM(play_ms), 0) AS rebuffer_ratio,
       SUM(errors) / NULLIF(SUM(samples), 0) AS error_rate,
       SUM(startup_ms) / NULLIF(SUM(samples), 0) AS avg_startup_ms,
       SUM(bitrate_kbps) / NULLIF(SUM(samples), 0) AS avg_bitrate_kbps
FROM QOE_GOLD GROUP BY 1, 2, 3;

-- Dedup/replay audit: this query should return no rows.
SELECT window_start, stream, region, cdn, COUNT(*) AS copies
FROM QOE_GOLD GROUP BY 1, 2, 3, 4 HAVING COUNT(*) > 1;
