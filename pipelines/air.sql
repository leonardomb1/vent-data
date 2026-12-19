-- Open-Meteo air quality (CAMS) for the 27 capitals, coordinates in
-- capitals.pos order: each hour from yesterday to three days ahead, merged by
-- capital and hour. Times are UTC. Open-Meteo data is CC BY 4.0.

LOAD INTO 's3://vent-data/lake/air_hourly/' WITH (format = 'delta') UPSERT ON (pos, time) AS
WITH idx AS (SELECT * FROM range(96)),
resp AS (
  SELECT coalesce(location_id, 0) AS pos, hourly
  FROM 'https://air-quality-api.open-meteo.com/v1/air-quality?latitude=-9.9754,-9.6658,0.0349,-3.1190,-12.9714,-3.7319,-15.7939,-20.3155,-16.6869,-2.5307,-15.6014,-20.4697,-19.9167,-1.4558,-7.1195,-25.4284,-8.0476,-5.0920,-22.9068,-5.7945,-30.0346,-8.7612,2.8235,-27.5954,-23.5505,-10.9472,-10.2491&longitude=-67.8249,-35.7353,-51.0694,-60.0217,-38.5014,-38.5267,-47.8828,-40.3128,-49.2648,-44.3068,-56.0979,-54.6201,-43.9345,-48.4902,-34.8450,-49.2733,-34.8770,-42.8038,-43.1729,-35.2110,-51.2177,-63.9004,-60.6758,-48.5480,-46.6333,-37.0731,-48.3243&hourly=pm2_5,pm10,us_aqi,ozone,nitrogen_dioxide,carbon_monoxide&past_days=1&forecast_days=3&timezone=GMT' WITH (format = 'json')
)
SELECT pos,
       CAST(strptime(json_get(hourly, 'time[' || CAST(idx.range AS VARCHAR) || ']'), '%Y-%m-%dT%H:%M') AS TIMESTAMP) AS time,
       CAST(json_get(hourly, 'pm2_5[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS pm2_5,
       CAST(json_get(hourly, 'pm10[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS pm10,
       CAST(json_get(hourly, 'us_aqi[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS us_aqi,
       CAST(json_get(hourly, 'ozone[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS ozone,
       CAST(json_get(hourly, 'nitrogen_dioxide[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS no2,
       CAST(json_get(hourly, 'carbon_monoxide[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS co,
       now() AS fetched_at
FROM resp CROSS JOIN idx
WHERE json_get(hourly, 'time[' || CAST(idx.range AS VARCHAR) || ']') IS NOT NULL;

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/air_hourly.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/air_hourly/';
