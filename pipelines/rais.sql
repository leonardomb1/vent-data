-- How many formal jobs there are in each Brazilian city, by activity, on 31 December
-- of each year since 2006: the yearly census every employer answers (RAIS), civil
-- servants included, counted, never one by one:
--   jobs_stock/<year>    by city and activity (CNAE, 7 digits)
--   jobs_stock_city      by city and section of the economy, all years
-- `employers` have at least one job that day; `statutory_jobs` are civil servants
-- under their own statute and `government_jobs` all those of public bodies. Jobs are
-- counted where the employer's branch is, which for a state government is often its
-- capital. The way employers declare changed as they moved to eSocial, all of them by
-- 2022, so a jump about then may be the count and not the jobs. In 2006 to 2008 one or
-- two jobs in a hundred have no activity stated. The files are
-- downloaded and counted first (windmill/fetch/rais.ts). Brazilian federal open data.

-- The folder of the prepared files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (year)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/jobs_stock/${year}.parquet' REPLACE AS
  WITH sections (first_division, last_division, section, sector) AS (
    VALUES (1, 3, 'A', 'Farming, forestry and fishing'), (5, 9, 'B', 'Mining'), (10, 33, 'C', 'Manufacturing'), (35, 35, 'D', 'Electricity and gas'), (36, 39, 'E', 'Water, sewage and waste'),
           (41, 43, 'F', 'Construction'), (45, 47, 'G', 'Trade and vehicle repair'), (49, 53, 'H', 'Transport, storage and mail'), (55, 56, 'I', 'Hotels and restaurants'),
           (58, 63, 'J', 'Information and communication'), (64, 66, 'K', 'Finance and insurance'), (68, 68, 'L', 'Real estate'), (69, 75, 'M', 'Professional and technical services'),
           (77, 82, 'N', 'Administrative and support services'), (84, 84, 'O', 'Government'), (85, 85, 'P', 'Education'), (86, 88, 'Q', 'Health and social care'),
           (90, 93, 'R', 'Arts, culture and sport'), (94, 96, 'S', 'Other services'), (97, 97, 'T', 'Household work'), (99, 99, 'U', 'International bodies')
  ),
  divisions AS (SELECT lpad(CAST(d.range AS VARCHAR), 2, '0') AS division, s.section, s.sector FROM RANGE(1, 100) d JOIN sections s ON d.range BETWEEN s.first_division AND s.last_division),
  names AS (SELECT lpad(CAST("Código" AS VARCHAR), 7, '0') AS code, "Descrição" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'subclasse')) x),
  g AS (
    SELECT CASE WHEN city LIKE '53%' THEN '530010' ELSE city END AS city, activity, sum(CAST(employers AS BIGINT)) AS employers, sum(CAST(jobs AS BIGINT)) AS jobs, sum(CAST(statutory AS BIGINT)) AS statutory_jobs,
           sum(CASE WHEN employer_kind = 'government' THEN CAST(jobs AS BIGINT) ELSE 0 END) AS government_jobs
    FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    GROUP BY CASE WHEN city LIKE '53%' THEN '530010' ELSE city END, activity
  )
  SELECT CAST($year AS INT) AS year, m.municipality_id, m.municipality, m.uf, coalesce(d.section, 'Z') AS section, coalesce(d.sector, 'Not stated') AS sector, CASE WHEN g.activity NOT LIKE '%-1' THEN g.activity END AS activity_code, n.name AS activity,
         g.employers, g.jobs, g.statutory_jobs, g.government_jobs, now() AS fetched_at
  FROM g LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = g.city
  LEFT JOIN divisions d ON d.division = substr(g.activity, 1, 2) LEFT JOIN names n ON n.code = g.activity
  ORDER BY municipality_id, activity_code;
END FOR;

LOAD INTO 's3://vent-data/serve/jobs_stock_city.parquet' REPLACE AS
SELECT year, municipality_id, municipality, uf, section, sector, sum(employers) AS employers, sum(jobs) AS jobs, sum(statutory_jobs) AS statutory_jobs, sum(government_jobs) AS government_jobs, max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/jobs_stock/'
GROUP BY year, municipality_id, municipality, uf, section, sector
ORDER BY municipality_id, section, year;
