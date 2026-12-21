-- NOAA's hourly weather stations (GHCNh), some 12,600 in 200 countries that report
-- this year, 510 of them in Brazil, added up by day:
--   weather_stations      where each station is
--   weather_station_days  each station's day: temperature, humidity, wind, pressure
-- A day is the station's own, by the sun: UTC moved by its longitude, 15 degrees an
-- hour. Readings NOAA flags as suspect or wrong are left out, and so are
-- temperatures outside -95 to 60 °C or over 30 °C from the average of the
-- station's day, faults NOAA lets through; `readings` says how many made the day, and few
-- make a poor maximum or minimum. Rain is not here: stations report it over
-- periods that overlap, and most outside the US not at all (climate_days has it).
-- A year's first or last day lacks the hours NOAA files under the year beside it.
-- One year a run, one serving file a year; the files are downloaded first
-- (windmill/fetch/weather_stations.ts). US government work, public domain.

-- The folder of the downloaded files, and their year.
PARAM dir STRING;
PARAM year INT;

LOAD INTO 's3://vent-data/serve/weather_stations.parquet' REPLACE AS
SELECT s."GHCN_ID" AS station_id, trim(s."NAME") AS name, s."ISO_CODE" AS country, NULLIF(trim(s."STATE"), '') AS state,
       CAST(s."LATITUDE" AS DOUBLE) AS latitude, CAST(s."LONGITUDE" AS DOUBLE) AS longitude, TRY_CAST(s."ELEVATION" AS DOUBLE) AS elevation_m,
       NULLIF(trim(s."ICAO"), '') AS airport, NULLIF(trim(s."WMO_ID"), '') AS wmo_id, now() AS fetched_at
FROM (SELECT * FROM '${dir}/stations.csv' WITH (format = 'csv', all_varchar = true)) s
ORDER BY country, station_id;

-- An eighth of the stations at a time: their average temperature of each day, then
-- the readings again beside it.
FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS part FROM RANGE(8)) AS (part)
SEQUENTIAL
LOAD INTO '${dir}/average/${part}.parquet' REPLACE AS
SELECT o."STATION" AS station_id, CAST(CAST(o."DATE" AS TIMESTAMP) + INTERVAL (CAST(round(o."LONGITUDE" / 15) AS INT)) HOUR AS DATE) AS date,
       avg(CASE WHEN (o."temperature_Quality_Code" IS NULL OR o."temperature_Quality_Code" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) AND CAST(o.temperature AS DOUBLE) BETWEEN -95 AND 60 THEN CAST(o.temperature AS DOUBLE) END) AS t
FROM '${dir}/readings/${part}/' o
GROUP BY o."STATION", CAST(CAST(o."DATE" AS TIMESTAMP) + INTERVAL (CAST(round(o."LONGITUDE" / 15) AS INT)) HOUR AS DATE);

LOAD INTO '${dir}/days/${part}.parquet' REPLACE AS
WITH r AS (
  SELECT o."STATION" AS station_id, CAST(CAST(o."DATE" AS TIMESTAMP) + INTERVAL (CAST(round(o."LONGITUDE" / 15) AS INT)) HOUR AS DATE) AS date,
         CASE WHEN (o."temperature_Quality_Code" IS NULL OR o."temperature_Quality_Code" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) AND CAST(o.temperature AS DOUBLE) BETWEEN -95 AND 60 THEN CAST(o.temperature AS DOUBLE) END AS t,
         CASE WHEN (o."relative_humidity_Quality_Code" IS NULL OR o."relative_humidity_Quality_Code" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.relative_humidity AS DOUBLE) END AS h,
         CASE WHEN (o."wind_speed_Quality_Code" IS NULL OR o."wind_speed_Quality_Code" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.wind_speed AS DOUBLE) END AS w,
         CASE WHEN (o."sea_level_pressure_Quality_Code" IS NULL OR o."sea_level_pressure_Quality_Code" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.sea_level_pressure AS DOUBLE) END AS p
  FROM '${dir}/readings/${part}/' o
),
k AS (
  SELECT r.station_id, r.date, r.h, r.w, r.p, CASE WHEN abs(r.t - m.t) <= 30 THEN r.t END AS t
  FROM r JOIN '${dir}/average/${part}.parquet' m ON m.station_id = r.station_id AND m.date = r.date
)
SELECT CAST($year AS INT) AS year, station_id, date,
       min(t) AS min_c, max(t) AS max_c, round(avg(t), 2) AS mean_c, count(t) AS readings,
       round(avg(h), 1) AS humidity_pct, round(avg(w), 2) AS wind_m_s, max(w) AS max_wind_m_s, round(avg(p), 1) AS pressure_hpa,
       now() AS fetched_at
FROM k
GROUP BY station_id, date
HAVING count(t) + count(h) + count(w) + count(p) > 0
ORDER BY station_id, date;
END FOR;

LOAD INTO 's3://vent-data/serve/weather_station_days/${year}.parquet' REPLACE AS
SELECT * FROM '${dir}/days/' WHERE year(date) = $year ORDER BY station_id, date;
