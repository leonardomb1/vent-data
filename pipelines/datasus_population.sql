-- DATASUS: the people of each Brazilian city by sex and age group every year since
-- 2000, the health ministry's estimates, made for its rates: divide the counts of
-- deaths_city, births_city and diseases_city by them. Age groups are those of
-- deaths_state, 75-84 and 85+ joined as 75+, for the files stop at 80. The years'
-- files are downloaded and unpacked first (windmill/fetch/datasus_population.ts).
-- Brazilian federal open data.

-- The folder of the prepared files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/population_ages.parquet' REPLACE AS
WITH p AS (
  SELECT CAST("COD_MUN" AS INT) AS code, CAST("ANO" AS INT) AS year, CASE "SEXO" WHEN '1' THEN 'male' WHEN '2' THEN 'female' END AS sex,
         CAST("IDADE" AS INT) AS age, CAST("POP" AS BIGINT) AS people
  FROM (SELECT * FROM '${dir}/*.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
),
g AS (
  SELECT code, year, sex, people,
         CASE WHEN age < 1 THEN 'under 1' WHEN age < 5 THEN '1-4' WHEN age < 15 THEN '5-14' WHEN age < 25 THEN '15-24' WHEN age < 35 THEN '25-34'
              WHEN age < 45 THEN '35-44' WHEN age < 55 THEN '45-54' WHEN age < 65 THEN '55-64' WHEN age < 75 THEN '65-74' ELSE '75+' END AS age_group
  FROM p
),
n AS (SELECT code, year, sex, age_group, sum(people) AS people FROM g GROUP BY code, year, sex, age_group)
SELECT n.year, m.municipality_id, m.uf, n.sex, n.age_group, n.people, now() AS fetched_at
FROM n JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = n.code
ORDER BY year, municipality_id, sex, age_group;
