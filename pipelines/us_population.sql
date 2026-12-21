-- The US Census Bureau's population estimates (vintage 2025): people, births,
-- deaths and net migration of each state and county, on 1 July of 2020 to 2025. A
-- new vintage comes each March under a new name and revises every year: change the
-- link and the years here. Run by hand. 2020's births, deaths and migration only
-- count April to June. US government work, public domain.

LOAD INTO 's3://vent-data/lake/us_population/' WITH (format = 'delta') REPLACE AS
WITH p AS (
  SELECT * FROM 'https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/counties/totals/co-est2025-alldata.csv' WITH (format = 'csv', encoding = 'latin1', all_varchar = true)
),
y AS (
  SELECT 2020 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2020 AS population, BIRTHS2020 AS births, DEATHS2020 AS deaths, INTERNATIONALMIG2020 AS from_abroad, DOMESTICMIG2020 AS from_other_places FROM p
  UNION ALL
  SELECT 2021 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2021 AS population, BIRTHS2021 AS births, DEATHS2021 AS deaths, INTERNATIONALMIG2021 AS from_abroad, DOMESTICMIG2021 AS from_other_places FROM p
  UNION ALL
  SELECT 2022 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2022 AS population, BIRTHS2022 AS births, DEATHS2022 AS deaths, INTERNATIONALMIG2022 AS from_abroad, DOMESTICMIG2022 AS from_other_places FROM p
  UNION ALL
  SELECT 2023 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2023 AS population, BIRTHS2023 AS births, DEATHS2023 AS deaths, INTERNATIONALMIG2023 AS from_abroad, DOMESTICMIG2023 AS from_other_places FROM p
  UNION ALL
  SELECT 2024 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2024 AS population, BIRTHS2024 AS births, DEATHS2024 AS deaths, INTERNATIONALMIG2024 AS from_abroad, DOMESTICMIG2024 AS from_other_places FROM p
  UNION ALL
  SELECT 2025 AS year, SUMLEV, STATE, COUNTY, STNAME, CTYNAME, POPESTIMATE2025 AS population, BIRTHS2025 AS births, DEATHS2025 AS deaths, INTERNATIONALMIG2025 AS from_abroad, DOMESTICMIG2025 AS from_other_places FROM p
)
SELECT CASE SUMLEV WHEN '040' THEN 'state' ELSE 'county' END AS level, STATE || CASE WHEN SUMLEV = '040' THEN '' ELSE COUNTY END AS fips,
       STNAME AS state, CTYNAME AS place, CAST(year AS INT) AS year,
       CAST(population AS BIGINT) AS population, CAST(births AS INT) AS births, CAST(deaths AS INT) AS deaths,
       CAST(from_abroad AS INT) AS net_from_abroad, CAST(from_other_places AS INT) AS net_from_other_places, now() AS fetched_at
FROM y;
LOAD INTO 's3://vent-data/serve/us_population.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_population/' ORDER BY level, fips, year;
