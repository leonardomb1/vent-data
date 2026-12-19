-- Open-Meteo's weather history (ERA5 reanalysis) for the 27 capitals, one row a
-- capital and day (local days, America/Sao_Paulo) from `start` to `end`, merged
-- by capital and day. By default the 15 days ending two days ago, which the
-- archive has settled; wider ranges backfill (at most 1,999 days a run).
-- Each capital's arrays are cast once to typed lists, read by index (from 1).
-- Open-Meteo data is CC BY 4.0.

-- The first day, YYYY-MM-DD; empty for 16 days ago.
PARAM start STRING DEFAULT '';
-- The last day, YYYY-MM-DD; empty for two days ago.
PARAM end STRING DEFAULT '';

LET s = CASE WHEN $start = '' THEN strftime(current_date - INTERVAL 16 DAY, '%Y-%m-%d') ELSE $start END;
LET e = CASE WHEN $end = '' THEN strftime(current_date - INTERVAL 2 DAY, '%Y-%m-%d') ELSE $end END;

LOAD INTO 's3://vent-data/lake/weather_daily/' WITH (format = 'delta') UPSERT ON (pos, date) AS
WITH resp AS (
  SELECT coalesce(location_id, 0) AS pos,
         CAST(daily AS STRUCT(time LIST(STRING), temperature_2m_max LIST(DOUBLE), temperature_2m_min LIST(DOUBLE),
                              temperature_2m_mean LIST(DOUBLE), precipitation_sum LIST(DOUBLE))) AS d
  FROM 'https://archive-api.open-meteo.com/v1/archive?latitude=-9.9754,-9.6658,0.0349,-3.1190,-12.9714,-3.7319,-15.7939,-20.3155,-16.6869,-2.5307,-15.6014,-20.4697,-19.9167,-1.4558,-7.1195,-25.4284,-8.0476,-5.0920,-22.9068,-5.7945,-30.0346,-8.7612,2.8235,-27.5954,-23.5505,-10.9472,-10.2491&longitude=-67.8249,-35.7353,-51.0694,-60.0217,-38.5014,-38.5267,-47.8828,-40.3128,-49.2648,-44.3068,-56.0979,-54.6201,-43.9345,-48.4902,-34.8450,-49.2733,-34.8770,-42.8038,-43.1729,-35.2110,-51.2177,-63.9004,-60.6758,-48.5480,-46.6333,-37.0731,-48.3243&start_date=${s}&end_date=${e}&daily=temperature_2m_max,temperature_2m_min,temperature_2m_mean,precipitation_sum&timezone=America%2FSao_Paulo' WITH (format = 'json')
),
idx AS (SELECT * FROM range(2000))
SELECT pos,
       CAST(d.time[idx.range + 1] AS DATE) AS date,
       d.temperature_2m_max[idx.range + 1] AS max_c,
       d.temperature_2m_min[idx.range + 1] AS min_c,
       d.temperature_2m_mean[idx.range + 1] AS mean_c,
       d.precipitation_sum[idx.range + 1] AS precipitation_mm,
       now() AS fetched_at
FROM resp CROSS JOIN idx
WHERE d.time[idx.range + 1] IS NOT NULL;

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/weather_daily.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_daily/';
