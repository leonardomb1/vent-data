-- EIA, the US energy agency, its bulk files:
--   eia_series  what each series measures: name, unit, frequency, place
--   eia_data    its values: petroleum, natural gas, US electricity, the monthly
--               outlook with its forecast (Brent, WTI and Henry Hub by month among
--               them), and energy by country
-- EIA marks each series with its copyright. Only those marked `None` are kept: the
-- daily spot prices of oil and gas are Thomson-Reuters's. Power plants are kept by
-- year only. A period is stored as its first day; a value that is not a number
-- (withheld, not available) is NULL and left out. The files are whole, so both
-- tables are replaced; they are downloaded first (windmill/fetch/eia.ts). US government work, public domain.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/eia_series.parquet' REPLACE AS
SELECT s.series_id, 'petroleum' AS dataset, s.name, s.units, CASE s.f WHEN 'A' THEN 'year' WHEN 'Q' THEN 'quarter' WHEN 'M' THEN 'month' WHEN 'W' THEN 'week' WHEN '4' THEN 'four weeks' WHEN 'D' THEN 'day' ELSE s.f END AS frequency,
       s.geography AS geography, CAST(NULL AS VARCHAR) AS last_measured, s."start" AS first_period, s."end" AS last_period, CAST(s.last_updated AS VARCHAR) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/PET.zip :: PET.txt' WITH (format = 'ndjson', sample = 20000)) s
WHERE s.copyright = 'None'
UNION ALL
SELECT s.series_id, 'natural gas' AS dataset, s.name, s.units, CASE s.f WHEN 'A' THEN 'year' WHEN 'Q' THEN 'quarter' WHEN 'M' THEN 'month' WHEN 'W' THEN 'week' WHEN '4' THEN 'four weeks' WHEN 'D' THEN 'day' ELSE s.f END AS frequency,
       s.geography AS geography, CAST(NULL AS VARCHAR) AS last_measured, s."start" AS first_period, s."end" AS last_period, CAST(s.last_updated AS VARCHAR) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/NG.zip :: NG.txt' WITH (format = 'ndjson', sample = 20000)) s
WHERE s.copyright = 'None'
UNION ALL
SELECT s.series_id, 'electricity' AS dataset, s.name, s.units, CASE s.f WHEN 'A' THEN 'year' WHEN 'Q' THEN 'quarter' WHEN 'M' THEN 'month' WHEN 'W' THEN 'week' WHEN '4' THEN 'four weeks' WHEN 'D' THEN 'day' ELSE s.f END AS frequency,
       s.geography AS geography, CAST(NULL AS VARCHAR) AS last_measured, s."start" AS first_period, s."end" AS last_period, CAST(s.last_updated AS VARCHAR) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/ELEC.zip :: ELEC.txt' WITH (format = 'ndjson', sample = 20000)) s
WHERE s.copyright = 'None' AND (s.series_id NOT LIKE 'ELEC.PLANT.%' OR s.f = 'A')
UNION ALL
SELECT s.series_id, 'outlook' AS dataset, s.name, s.units, CASE s.f WHEN 'A' THEN 'year' WHEN 'Q' THEN 'quarter' WHEN 'M' THEN 'month' WHEN 'W' THEN 'week' WHEN '4' THEN 'four weeks' WHEN 'D' THEN 'day' ELSE s.f END AS frequency,
       s.geography AS geography, s."lastHistoricalPeriod" AS last_measured, s."start" AS first_period, s."end" AS last_period, CAST(s.last_updated AS VARCHAR) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/STEO.zip :: STEO.txt' WITH (format = 'ndjson', sample = 20000)) s
WHERE s.copyright = 'None'
UNION ALL
SELECT s.series_id, 'international' AS dataset, s.name, s.units, CASE s.f WHEN 'A' THEN 'year' WHEN 'Q' THEN 'quarter' WHEN 'M' THEN 'month' WHEN 'W' THEN 'week' WHEN '4' THEN 'four weeks' WHEN 'D' THEN 'day' ELSE s.f END AS frequency,
       s.geography AS geography, CAST(NULL AS VARCHAR) AS last_measured, s."start" AS first_period, s."end" AS last_period, CAST(s.last_updated AS VARCHAR) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/INTL.zip :: INTL.txt' WITH (format = 'ndjson', sample = 20000)) s
WHERE s.copyright = 'None'
ORDER BY series_id;

LOAD INTO 's3://vent-data/serve/eia_data.parquet' REPLACE AS
WITH q AS (
  SELECT s.series_id, json_get(p, '$[0]') AS period, TRY_CAST(json_get(p, '$[1]') AS DOUBLE) AS value
  FROM (SELECT * FROM '${dir}/PET.zip :: PET.txt' WITH (format = 'ndjson', sample = 20000)) s CROSS JOIN UNNEST(JSON_EACH(s.data)) AS p
  WHERE s.copyright = 'None'
  UNION ALL
  SELECT s.series_id, json_get(p, '$[0]') AS period, TRY_CAST(json_get(p, '$[1]') AS DOUBLE) AS value
  FROM (SELECT * FROM '${dir}/NG.zip :: NG.txt' WITH (format = 'ndjson', sample = 20000)) s CROSS JOIN UNNEST(JSON_EACH(s.data)) AS p
  WHERE s.copyright = 'None'
  UNION ALL
  SELECT s.series_id, json_get(p, '$[0]') AS period, TRY_CAST(json_get(p, '$[1]') AS DOUBLE) AS value
  FROM (SELECT * FROM '${dir}/ELEC.zip :: ELEC.txt' WITH (format = 'ndjson', sample = 20000)) s CROSS JOIN UNNEST(JSON_EACH(s.data)) AS p
  WHERE s.copyright = 'None' AND (s.series_id NOT LIKE 'ELEC.PLANT.%' OR s.f = 'A')
  UNION ALL
  SELECT s.series_id, json_get(p, '$[0]') AS period, TRY_CAST(json_get(p, '$[1]') AS DOUBLE) AS value
  FROM (SELECT * FROM '${dir}/STEO.zip :: STEO.txt' WITH (format = 'ndjson', sample = 20000)) s CROSS JOIN UNNEST(JSON_EACH(s.data)) AS p
  WHERE s.copyright = 'None'
  UNION ALL
  SELECT s.series_id, json_get(p, '$[0]') AS period, TRY_CAST(json_get(p, '$[1]') AS DOUBLE) AS value
  FROM (SELECT * FROM '${dir}/INTL.zip :: INTL.txt' WITH (format = 'ndjson', sample = 20000)) s CROSS JOIN UNNEST(JSON_EACH(s.data)) AS p
  WHERE s.copyright = 'None'
)
SELECT q.series_id,
       CASE WHEN length(q.period) = 4 THEN make_date(CAST(q.period AS INT), 1, 1)
            WHEN substr(q.period, 5, 1) = 'Q' THEN make_date(CAST(substr(q.period, 1, 4) AS INT), CAST(substr(q.period, 6, 1) AS INT) * 3 - 2, 1)
            WHEN length(q.period) = 6 THEN make_date(CAST(substr(q.period, 1, 4) AS INT), CAST(substr(q.period, 5, 2) AS INT), 1)
            ELSE make_date(CAST(substr(q.period, 1, 4) AS INT), CAST(substr(q.period, 5, 2) AS INT), CAST(substr(q.period, 7, 2) AS INT)) END AS date,
       q.value, now() AS fetched_at
FROM q WHERE q.value IS NOT NULL
ORDER BY q.series_id, date;
