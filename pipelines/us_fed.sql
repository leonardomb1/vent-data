-- The Federal Reserve Board's statistical releases, each a file of series:
-- interest rates (H.15, daily since 1954), exchange rates (H.10, daily since 1971),
-- industrial production and capacity (G.17), consumer credit (G.19) and the money
-- stock (H.6):
--   us_fed_series  what each series measures, its unit and frequency
--   us_fed_data    its values
-- A value times `unit_multiplier` is in the unit named. The files are downloaded
-- first (windmill/fetch/us_fed.ts), as the server makes them on request, and whole,
-- so both tables are replaced. The Board withdraws these files on 2027-03-31: from
-- then on this fails and the tables keep what they hold. Public domain, citing the
-- Board.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/us_fed_series.parquet' REPLACE AS
SELECT s."SERIES_NAME" AS series_id, 'H15' AS release, 'interest rates' AS subject,
       json_get(s."Annotations", '$.Annotation[1].AnnotationText') AS name,
       CASE s."FREQ" WHEN '8' THEN 'day' WHEN '9' THEN 'business day' WHEN '129' THEN 'month' WHEN '162' THEN 'quarter' WHEN '203' THEN 'year' ELSE CASE WHEN CAST(s."FREQ" AS INT) BETWEEN 16 AND 22 THEN 'week' WHEN CAST(s."FREQ" AS INT) BETWEEN 67 AND 80 THEN 'two weeks' ELSE s."FREQ" END END AS frequency,
       replace(s."UNIT", '_', ' ') AS unit, CAST(s."UNIT_MULT" AS DOUBLE) AS unit_multiplier, NULLIF(s."CURRENCY", 'NA') AS currency, now() AS fetched_at
FROM (SELECT * FROM '${dir}/H15.zip :: H15_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s
UNION ALL
SELECT s."SERIES_NAME" AS series_id, 'H10' AS release, 'exchange rates' AS subject,
       json_get(s."Annotations", '$.Annotation[1].AnnotationText') AS name,
       CASE s."FREQ" WHEN '8' THEN 'day' WHEN '9' THEN 'business day' WHEN '129' THEN 'month' WHEN '162' THEN 'quarter' WHEN '203' THEN 'year' ELSE CASE WHEN CAST(s."FREQ" AS INT) BETWEEN 16 AND 22 THEN 'week' WHEN CAST(s."FREQ" AS INT) BETWEEN 67 AND 80 THEN 'two weeks' ELSE s."FREQ" END END AS frequency,
       replace(s."UNIT", '_', ' ') AS unit, CAST(s."UNIT_MULT" AS DOUBLE) AS unit_multiplier, NULLIF(s."CURRENCY", 'NA') AS currency, now() AS fetched_at
FROM (SELECT * FROM '${dir}/H10.zip :: H10_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s
UNION ALL
SELECT s."SERIES_NAME" AS series_id, 'G17' AS release, 'industrial production' AS subject,
       json_get(s."Annotations", '$.Annotation[1].AnnotationText') AS name,
       CASE s."FREQ" WHEN '8' THEN 'day' WHEN '9' THEN 'business day' WHEN '129' THEN 'month' WHEN '162' THEN 'quarter' WHEN '203' THEN 'year' ELSE CASE WHEN CAST(s."FREQ" AS INT) BETWEEN 16 AND 22 THEN 'week' WHEN CAST(s."FREQ" AS INT) BETWEEN 67 AND 80 THEN 'two weeks' ELSE s."FREQ" END END AS frequency,
       replace(s."UNIT", '_', ' ') AS unit, CAST(s."UNIT_MULT" AS DOUBLE) AS unit_multiplier, NULLIF(s."CURRENCY", 'NA') AS currency, now() AS fetched_at
FROM (SELECT * FROM '${dir}/G17.zip :: G17_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s
UNION ALL
SELECT s."SERIES_NAME" AS series_id, 'G19' AS release, 'consumer credit' AS subject,
       json_get(s."Annotations", '$.Annotation[1].AnnotationText') AS name,
       CASE s."FREQ" WHEN '8' THEN 'day' WHEN '9' THEN 'business day' WHEN '129' THEN 'month' WHEN '162' THEN 'quarter' WHEN '203' THEN 'year' ELSE CASE WHEN CAST(s."FREQ" AS INT) BETWEEN 16 AND 22 THEN 'week' WHEN CAST(s."FREQ" AS INT) BETWEEN 67 AND 80 THEN 'two weeks' ELSE s."FREQ" END END AS frequency,
       replace(s."UNIT", '_', ' ') AS unit, CAST(s."UNIT_MULT" AS DOUBLE) AS unit_multiplier, NULLIF(s."CURRENCY", 'NA') AS currency, now() AS fetched_at
FROM (SELECT * FROM '${dir}/G19.zip :: G19_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s
UNION ALL
SELECT s."SERIES_NAME" AS series_id, 'H6' AS release, 'money stock' AS subject,
       json_get(s."Annotations", '$.Annotation[1].AnnotationText') AS name,
       CASE s."FREQ" WHEN '8' THEN 'day' WHEN '9' THEN 'business day' WHEN '129' THEN 'month' WHEN '162' THEN 'quarter' WHEN '203' THEN 'year' ELSE CASE WHEN CAST(s."FREQ" AS INT) BETWEEN 16 AND 22 THEN 'week' WHEN CAST(s."FREQ" AS INT) BETWEEN 67 AND 80 THEN 'two weeks' ELSE s."FREQ" END END AS frequency,
       replace(s."UNIT", '_', ' ') AS unit, CAST(s."UNIT_MULT" AS DOUBLE) AS unit_multiplier, NULLIF(s."CURRENCY", 'NA') AS currency, now() AS fetched_at
FROM (SELECT * FROM '${dir}/H6.zip :: H6_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s
ORDER BY series_id;

LOAD INTO 's3://vent-data/serve/us_fed_data.parquet' REPLACE AS
WITH q AS (
  SELECT s."SERIES_NAME" AS series_id, json_get(p, '@TIME_PERIOD') AS period, json_get(p, '@OBS_VALUE') AS value, json_get(p, '@OBS_STATUS') AS status
  FROM (SELECT * FROM '${dir}/H15.zip :: H15_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s CROSS JOIN UNNEST(JSON_EACH(s."Obs")) AS p
  UNION ALL
  SELECT s."SERIES_NAME" AS series_id, json_get(p, '@TIME_PERIOD') AS period, json_get(p, '@OBS_VALUE') AS value, json_get(p, '@OBS_STATUS') AS status
  FROM (SELECT * FROM '${dir}/H10.zip :: H10_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s CROSS JOIN UNNEST(JSON_EACH(s."Obs")) AS p
  UNION ALL
  SELECT s."SERIES_NAME" AS series_id, json_get(p, '@TIME_PERIOD') AS period, json_get(p, '@OBS_VALUE') AS value, json_get(p, '@OBS_STATUS') AS status
  FROM (SELECT * FROM '${dir}/G17.zip :: G17_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s CROSS JOIN UNNEST(JSON_EACH(s."Obs")) AS p
  UNION ALL
  SELECT s."SERIES_NAME" AS series_id, json_get(p, '@TIME_PERIOD') AS period, json_get(p, '@OBS_VALUE') AS value, json_get(p, '@OBS_STATUS') AS status
  FROM (SELECT * FROM '${dir}/G19.zip :: G19_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s CROSS JOIN UNNEST(JSON_EACH(s."Obs")) AS p
  UNION ALL
  SELECT s."SERIES_NAME" AS series_id, json_get(p, '@TIME_PERIOD') AS period, json_get(p, '@OBS_VALUE') AS value, json_get(p, '@OBS_STATUS') AS status
  FROM (SELECT * FROM '${dir}/H6.zip :: H6_data.xml' WITH (format = 'xml', row = 'Series', all_varchar = true)) s CROSS JOIN UNNEST(JSON_EACH(s."Obs")) AS p
)
SELECT q.series_id, CAST(q.period AS DATE) AS date, TRY_CAST(q.value AS DOUBLE) AS value, now() AS fetched_at
FROM q WHERE q.status <> 'ND' AND TRY_CAST(q.value AS DOUBLE) IS NOT NULL
ORDER BY q.series_id, date;
