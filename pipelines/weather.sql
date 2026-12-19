-- Open-Meteo weather for the 27 capitals, one request listing their coordinates
-- in capitals.pos order: the conditions now (weather_now, replaced each run) and
-- each hour from yesterday to seven days ahead (weather_hourly, merged by
-- capital and hour, so a forecast hour is overwritten as it nears and passes).
-- Times are UTC. Open-Meteo data is CC BY 4.0.

LET resp = TABLE (
  SELECT coalesce(location_id, 0) AS pos, current, hourly
  FROM 'https://api.open-meteo.com/v1/forecast?latitude=-9.9754,-9.6658,0.0349,-3.1190,-12.9714,-3.7319,-15.7939,-20.3155,-16.6869,-2.5307,-15.6014,-20.4697,-19.9167,-1.4558,-7.1195,-25.4284,-8.0476,-5.0920,-22.9068,-5.7945,-30.0346,-8.7612,2.8235,-27.5954,-23.5505,-10.9472,-10.2491&longitude=-67.8249,-35.7353,-51.0694,-60.0217,-38.5014,-38.5267,-47.8828,-40.3128,-49.2648,-44.3068,-56.0979,-54.6201,-43.9345,-48.4902,-34.8450,-49.2733,-34.8770,-42.8038,-43.1729,-35.2110,-51.2177,-63.9004,-60.6758,-48.5480,-46.6333,-37.0731,-48.3243&current=temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,weather_code,wind_speed_10m,is_day&hourly=temperature_2m,apparent_temperature,relative_humidity_2m,precipitation_probability,precipitation,weather_code,wind_speed_10m&past_days=1&forecast_days=7&timezone=GMT' WITH (format = 'json')
);

LOAD INTO 's3://vent-data/lake/weather_now/' WITH (format = 'delta') REPLACE AS
SELECT pos,
       CAST(strptime(json_get(current, 'time'), '%Y-%m-%dT%H:%M') AS TIMESTAMP) AS time,
       CAST(json_get(current, 'temperature_2m') AS DOUBLE) AS temperature_c,
       CAST(json_get(current, 'apparent_temperature') AS DOUBLE) AS feels_like_c,
       CAST(json_get(current, 'relative_humidity_2m') AS DOUBLE) AS humidity_pct,
       CAST(json_get(current, 'precipitation') AS DOUBLE) AS precipitation_mm,
       CAST(json_get(current, 'weather_code') AS INT) AS weather_code,
       CAST(json_get(current, 'wind_speed_10m') AS DOUBLE) AS wind_kmh,
       CAST(json_get(current, 'is_day') AS INT) = 1 AS is_day,
       now() AS fetched_at
FROM resp;

LOAD INTO 's3://vent-data/lake/weather_hourly/' WITH (format = 'delta') UPSERT ON (pos, time) AS
WITH idx AS (SELECT * FROM range(192))
SELECT pos,
       CAST(strptime(json_get(hourly, 'time[' || CAST(idx.range AS VARCHAR) || ']'), '%Y-%m-%dT%H:%M') AS TIMESTAMP) AS time,
       CAST(json_get(hourly, 'temperature_2m[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS temperature_c,
       CAST(json_get(hourly, 'apparent_temperature[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS feels_like_c,
       CAST(json_get(hourly, 'relative_humidity_2m[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS humidity_pct,
       CAST(json_get(hourly, 'precipitation_probability[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS rain_chance_pct,
       CAST(json_get(hourly, 'precipitation[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS precipitation_mm,
       CAST(json_get(hourly, 'weather_code[' || CAST(idx.range AS VARCHAR) || ']') AS INT) AS weather_code,
       CAST(json_get(hourly, 'wind_speed_10m[' || CAST(idx.range AS VARCHAR) || ']') AS DOUBLE) AS wind_kmh,
       now() AS fetched_at
FROM resp CROSS JOIN idx
WHERE json_get(hourly, 'time[' || CAST(idx.range AS VARCHAR) || ']') IS NOT NULL;

-- The serving snapshots vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/weather_now.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_now/';
LOAD INTO 's3://vent-data/serve/weather_hourly.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_hourly/';
