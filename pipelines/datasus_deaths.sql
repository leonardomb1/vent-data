-- DATASUS: every death registered in Brazil since 1996 (SIM), counted, never one by
-- one: the same counts the health ministry's own TabNet answers.
--   deaths_city    by year, the city the person lived in and cause (ICD-10, 3 characters)
--   deaths_state   by month, state, cause, sex and age group
--   disease_codes  what each ICD-10 code of 3 and 4 characters is, in Portuguese
-- Stillbirths are not in. A person whose city is not known counts in the state, or
-- under no state at all. A few of the older ones have no month, only the year. The latest year or two are preliminary and still grow. The
-- years' files are downloaded and unpacked first (windmill/fetch/datasus_deaths.ts).
-- Brazilian federal open data.

-- The folder of the prepared files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

LOAD INTO 's3://vent-data/serve/disease_codes.parquet' REPLACE AS
SELECT "CID10" AS code, length("CID10") AS characters, substr("CID10", 1, 3) AS cause_code,
       trim(regexp_replace("DESCR", '^[A-Z][0-9]{2}(\.[0-9])? +', '')) AS name, now() AS fetched_at
FROM (SELECT * FROM '${dir}/codes.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) c
WHERE "CID10" <> ''
ORDER BY code;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/deaths_city/${y}.parquet' REPLACE AS
  WITH d AS (
    SELECT CASE WHEN "CODMUNRES" LIKE '53%' THEN '530010' ELSE substr("CODMUNRES", 1, 6) END AS city, substr("CAUSABAS", 1, 3) AS cause_code
    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    WHERE "TIPOBITO" IS NULL OR "TIPOBITO" <> '1'
  ),
  n AS (SELECT city, cause_code, count(*) AS deaths FROM d GROUP BY city, cause_code)
  SELECT CAST($y AS INT) AS year, m.municipality_id, m.uf, n.cause_code, n.deaths, now() AS fetched_at
  FROM n JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = n.city
  ORDER BY municipality_id, cause_code;
  LOAD INTO 's3://vent-data/serve/deaths_state/${y}.parquet' REPLACE AS
  WITH states AS (
    SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)
  ),
  d AS (
    SELECT substr("CODMUNRES", 1, 2) AS state, substr("DTOBITO", 3, 2) AS month, substr("CAUSABAS", 1, 3) AS cause_code,
           CASE WHEN "SEXO" IN ('1', 'M') THEN 'male' WHEN "SEXO" IN ('2', 'F') THEN 'female' ELSE 'unknown' END AS sex,
           CASE WHEN "IDADE" LIKE '5%' THEN 100 WHEN "IDADE" LIKE '4%' THEN CAST(substr("IDADE", 2, 2) AS INT) WHEN regexp_matches("IDADE", '^[0-3][0-9]{2}$') AND "IDADE" <> '000' THEN 0 END AS age
    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    WHERE "TIPOBITO" IS NULL OR "TIPOBITO" <> '1'
  ),
  g AS (
    SELECT state, month, cause_code, sex,
           CASE WHEN age IS NULL THEN 'unknown' WHEN age < 1 THEN 'under 1' WHEN age < 5 THEN '1-4' WHEN age < 15 THEN '5-14' WHEN age < 25 THEN '15-24' WHEN age < 35 THEN '25-34'
                WHEN age < 45 THEN '35-44' WHEN age < 55 THEN '45-54' WHEN age < 65 THEN '55-64' WHEN age < 75 THEN '65-74' WHEN age < 85 THEN '75-84' ELSE '85+' END AS age_group
    FROM d
  ),
  n AS (SELECT state, month, cause_code, sex, age_group, count(*) AS deaths FROM g GROUP BY state, month, cause_code, sex, age_group)
  SELECT CAST($y AS INT) AS year, TRY_CAST($y || '-' || n.month || '-01' AS DATE) AS month, s.uf, n.cause_code, n.sex, n.age_group, n.deaths, now() AS fetched_at
  FROM n LEFT JOIN states s ON s.code = n.state
  ORDER BY cause_code, uf, month;
END FOR;
