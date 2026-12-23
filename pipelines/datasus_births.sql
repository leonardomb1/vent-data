-- DATASUS: every live birth registered in Brazil since 1996 (SINASC), counted, never
-- one by one: the same counts the health ministry's own TabNet answers.
--   births_city   by year and the city the mother lives in
--   births_state  by month and state
-- Each count beside `births` is of those births the record says it of; where many
-- records leave a field blank, in the first years most of all, it falls short. São
-- Paulo's births of 1996 have no month, only the year. The
-- latest year or two are preliminary and still grow. The years' files are downloaded
-- and unpacked first (windmill/fetch/datasus_births.ts). Brazilian federal open data.

-- The folder of the prepared files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/births_city/${y}.parquet' REPLACE AS
  WITH b AS (
    SELECT CASE WHEN "CODMUNRES" LIKE '53%' THEN '530010' ELSE substr("CODMUNRES", 1, 6) END AS city, "SEXO" AS sex, TRY_CAST("IDADEMAE" AS INT) AS age, "PARTO" AS delivery,
           "GESTACAO" AS weeks, TRY_CAST("PESO" AS INT) AS weight, "GRAVIDEZ" AS babies, "CONSULTAS" AS visits
    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
  ),
  n AS (
    SELECT city, count(*) AS births, count(CASE WHEN sex IN ('1', 'M') THEN 1 END) AS boys, count(CASE WHEN sex IN ('2', 'F') THEN 1 END) AS girls,
           count(CASE WHEN delivery = '2' THEN 1 END) AS cesareans, count(CASE WHEN age BETWEEN 10 AND 19 THEN 1 END) AS mothers_under_20,
           count(CASE WHEN age BETWEEN 35 AND 60 THEN 1 END) AS mothers_35_or_older, count(CASE WHEN weeks IN ('1', '2', '3', '4') THEN 1 END) AS premature,
           count(CASE WHEN weight BETWEEN 100 AND 2499 THEN 1 END) AS low_weight, count(CASE WHEN babies IN ('2', '3') THEN 1 END) AS twins_or_more,
           count(CASE WHEN visits = '4' THEN 1 END) AS prenatal_7_visits_or_more
    FROM b GROUP BY city
  )
  SELECT CAST($y AS INT) AS year, m.municipality_id, m.uf, n.births, n.boys, n.girls, n.cesareans, n.mothers_under_20, n.mothers_35_or_older, n.premature, n.low_weight,
         n.twins_or_more, n.prenatal_7_visits_or_more, now() AS fetched_at
  FROM n JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = n.city
  ORDER BY municipality_id;
  LOAD INTO 's3://vent-data/serve/births_state/${y}.parquet' REPLACE AS
  WITH states AS (
    SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)
  ),
  b AS (
    SELECT substr("CODMUNRES", 1, 2) AS state, substr("DTNASC", 3, 2) AS month, "SEXO" AS sex, TRY_CAST("IDADEMAE" AS INT) AS age, "PARTO" AS delivery,
           "GESTACAO" AS weeks, TRY_CAST("PESO" AS INT) AS weight, "GRAVIDEZ" AS babies, "CONSULTAS" AS visits
    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
  ),
  n AS (
    SELECT state, month, count(*) AS births, count(CASE WHEN sex IN ('1', 'M') THEN 1 END) AS boys, count(CASE WHEN sex IN ('2', 'F') THEN 1 END) AS girls,
           count(CASE WHEN delivery = '2' THEN 1 END) AS cesareans, count(CASE WHEN age BETWEEN 10 AND 19 THEN 1 END) AS mothers_under_20,
           count(CASE WHEN age BETWEEN 35 AND 60 THEN 1 END) AS mothers_35_or_older, count(CASE WHEN weeks IN ('1', '2', '3', '4') THEN 1 END) AS premature,
           count(CASE WHEN weight BETWEEN 100 AND 2499 THEN 1 END) AS low_weight, count(CASE WHEN babies IN ('2', '3') THEN 1 END) AS twins_or_more,
           count(CASE WHEN visits = '4' THEN 1 END) AS prenatal_7_visits_or_more
    FROM b GROUP BY state, month
  )
  SELECT CAST($y AS INT) AS year, TRY_CAST($y || '-' || n.month || '-01' AS DATE) AS month, s.uf, n.births, n.boys, n.girls, n.cesareans, n.mothers_under_20, n.mothers_35_or_older,
         n.premature, n.low_weight, n.twins_or_more, n.prenatal_7_visits_or_more, now() AS fetched_at
  FROM n LEFT JOIN states s ON s.code = n.state
  ORDER BY uf, month;
END FOR;
