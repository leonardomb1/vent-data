-- NOAA's daily climate network (GHCN-Daily), some 38,000 stations that report this
-- year: each day's rain, snow and highest and lowest temperature:
--   climate_stations  where each station is and its country
--   climate_days      the days, one serving file a year
-- This is where rain is. Most stations are in the US, Canada, Australia and Europe;
-- only 7 in Brazil still report, and none reports rain: weather_station_days covers
-- Brazil's temperatures. Values NOAA's checks reject are left out. One year a run.
-- US government work, public domain.

-- The year; 0 for this one, and in January's first week the last one.
PARAM year INT DEFAULT 0;

LET y = CAST(CASE WHEN $year = 0 THEN CAST(strftime(current_date - INTERVAL 7 DAY, '%Y') AS INT) ELSE $year END AS VARCHAR);

LOAD INTO 's3://vent-data/serve/climate_stations.parquet' REPLACE AS
SELECT substr(l.rec, 1, 11) AS station_id, substr(l.rec, 1, 2) AS country_code, trim(substr(l.rec, 42, 30)) AS name,
       NULLIF(trim(substr(l.rec, 39, 2)), '') AS state,
       CAST(trim(substr(l.rec, 13, 8)) AS DOUBLE) AS latitude, CAST(trim(substr(l.rec, 22, 9)) AS DOUBLE) AS longitude,
       NULLIF(CAST(trim(substr(l.rec, 32, 6)) AS DOUBLE), -999.9) AS elevation_m, now() AS fetched_at
FROM lines('https://noaa-ghcn-pds.s3.amazonaws.com/ghcnd-stations.txt') l
WHERE length(l.rec) > 40
ORDER BY station_id;

LOAD INTO 's3://vent-data/serve/climate_days/${y}.parquet' REPLACE AS
SELECT CAST($y AS INT) AS year, d."ID" AS station_id, CAST(strptime(d."DATE", '%Y%m%d') AS DATE) AS date,
       max(CASE WHEN d."ELEMENT" = 'PRCP' THEN CAST(d."DATA_VALUE" AS DOUBLE) / 10 END) AS rain_mm,
       max(CASE WHEN d."ELEMENT" = 'SNOW' THEN CAST(d."DATA_VALUE" AS DOUBLE) END) AS snow_mm,
       max(CASE WHEN d."ELEMENT" = 'TMAX' THEN CAST(d."DATA_VALUE" AS DOUBLE) / 10 END) AS max_c,
       max(CASE WHEN d."ELEMENT" = 'TMIN' THEN CAST(d."DATA_VALUE" AS DOUBLE) / 10 END) AS min_c,
       now() AS fetched_at
FROM (SELECT * FROM 'https://noaa-ghcn-pds.s3.amazonaws.com/csv/by_year/${y}.csv' WITH (format = 'csv', all_varchar = true)) d
WHERE d."ELEMENT" IN ('PRCP', 'SNOW', 'TMAX', 'TMIN') AND (d."Q_FLAG" IS NULL OR d."Q_FLAG" = '')
GROUP BY d."ID", d."DATE"
ORDER BY station_id, date;
