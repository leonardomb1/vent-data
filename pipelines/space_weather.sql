-- Space weather now, from NOAA's Space Weather Prediction Center; public domain:
--   space_weather_days    NOAA's storm scales for today and the chance of storms in
--                         the next three days
--   space_weather_kp      the Kp index each three hours of the last week and forecast
--                         for the next three days
--   solar_flares          the Sun's X-ray flares, kept since December 2026
--   space_weather_alerts  NOAA's watches, warnings and alerts, kept likewise
-- G is for magnetic storms (power grids, GPS, auroras), R for radio blackouts, S for
-- radiation storms; each goes from 0, none, to 5, extreme. A Kp of 5 is a G1 storm.
-- A flare's class goes A, B, C, M, X, each ten times the one before. Times are UTC.
-- NOAA's own page is the official word: https://www.swpc.noaa.gov.

PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/space_weather_days.parquet' REPLACE AS
SELECT CAST(day AS DATE) AS day, CAST(ahead AS INT) AS days_ahead, try_cast(g AS INT) AS magnetic_storm_g, try_cast(r AS INT) AS radio_blackout_r, try_cast(s AS INT) AS radiation_storm_s,
       try_cast(minor AS INT) AS minor_blackout_pct, try_cast(major AS INT) AS major_blackout_pct, try_cast(proton AS INT) AS radiation_storm_pct, now() AS fetched_at
FROM '${dir}/scales.ndjson' ORDER BY days_ahead;

LOAD INTO 's3://vent-data/serve/space_weather_kp.parquet' REPLACE AS
SELECT CAST(time_tag AS TIMESTAMP) AS starts_at, CAST(kp AS DOUBLE) AS kp, observed AS status, CASE WHEN kp >= 9 THEN 5 WHEN kp >= 8 THEN 4 WHEN kp >= 7 THEN 3 WHEN kp >= 6 THEN 2 WHEN kp >= 5 THEN 1 ELSE 0 END AS storm_g, now() AS fetched_at
FROM '${dir}/kp.ndjson' ORDER BY starts_at;

LOAD INTO 's3://vent-data/lake/solar_flares/' WITH (format = 'delta') UPSERT ON (began_at, satellite) AS
SELECT CAST(begin_datetime AS TIMESTAMP) AS began_at, CAST(max_datetime AS TIMESTAMP) AS peaked_at, CAST(end_datetime AS TIMESTAMP) AS ended_at, particulars1 AS class, observatory AS satellite, nullif(location, '') AS sun_position, try_cast(region AS INT) AS sunspot_region, now() AS fetched_at
FROM '${dir}/flares.ndjson'
WHERE particulars1 IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY begin_datetime, observatory ORDER BY max_datetime DESC) = 1;

LOAD INTO 's3://vent-data/lake/space_weather_alerts/' WITH (format = 'delta') UPSERT ON (product_id, issued_at) AS
SELECT product_id, CAST(issue_datetime AS TIMESTAMP) AS issued_at, regexp_extract(message, '\n((WATCH|WARNING|ALERT|SUMMARY|EXTENDED WARNING|CONTINUED ALERT|CANCEL[A-Z ]*)[^\r\n]*)', 1) AS title, replace(message, '\r', '') AS message, now() AS fetched_at
FROM '${dir}/alerts.ndjson'
QUALIFY row_number() OVER (PARTITION BY product_id, issue_datetime ORDER BY length(message) DESC) = 1;

LOAD INTO 's3://vent-data/serve/solar_flares.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/solar_flares/' ORDER BY began_at;
LOAD INTO 's3://vent-data/serve/space_weather_alerts.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/space_weather_alerts/' ORDER BY issued_at;
