-- What homes rent for in Brazil, from the households IBGE visits for the PNAD
-- Contínua (first visit; 2016 to 2019 and 2022 on, as 2020 and 2021 did not ask
-- about housing):
--   rent_households  each rented home in the sample: rent paid, type, bedrooms,
--                    income, where it is, and how many homes it stands for
--   rents            typical rents by year, state, area, type and bedrooms, with
--                    each home counted for the homes it stands for
-- An area is the state's capital, the rest of its metropolitan region, the rest
-- of the state, or one of IBGE's groups of municipalities, known by its code
-- alone (`3551`): the survey is too small to tell cities apart. Rents are the
-- ones being paid, old contracts included, in reais of the year, without
-- condominium fees or IPTU. The file is downloaded first (windmill/fetch/rents.ts), with
-- the place of each question in the year's layout. Data from IBGE.

PARAM file STRING;
PARAM year INT;
PARAM at_type INT;
PARAM at_rooms INT;
PARAM at_bedrooms INT;
PARAM at_tenure INT;
PARAM at_rent INT;
PARAM at_income INT;

FOR EACH ROW OF (SELECT 'PNADC_' || CAST($year AS VARCHAR) || '_visita1.txt') AS (member)
  LOAD INTO 's3://vent-data/lake/rent_households/' WITH (format = 'delta') UPSERT ON (year, household) AS
  WITH l AS (
    SELECT CAST(rec AS VARCHAR) AS s FROM lines('${file} :: ${member}')
  )
  SELECT $year AS year,
         substr(s, 12, 9) || substr(s, 28, 4) AS household,
         m.uf,
         CASE substr(s, 33, 1) WHEN '1' THEN 'capital' WHEN '4' THEN 'rest of the state' ELSE 'rest of the metropolitan region' END AS area,
         substr(s, 21, 4) AS stratum,
         substr(s, 32, 1) = '1' AS urban,
         CASE substr(s, $at_type, 1) WHEN '1' THEN 'house' WHEN '2' THEN 'flat' ELSE 'rooming house' END AS home_type,
         try_cast(substr(s, $at_rooms, 2) AS INT) AS rooms,
         try_cast(substr(s, $at_bedrooms, 2) AS INT) AS bedrooms,
         try_cast(substr(s, 88, 2) AS INT) AS residents,
         try_cast(trim(substr(s, $at_rent, 8)) AS INT) AS rent_brl,
         try_cast(trim(substr(s, $at_income, 8)) AS INT) AS income_per_person_brl,
         CAST(substr(s, 58, 15) AS DOUBLE) AS homes,
         now() AS fetched_at
  FROM l
  JOIN (SELECT DISTINCT uf, substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code FROM 's3://vent-data/lake/municipalities/') AS m ON m.code = substr(s, 6, 2)
  WHERE substr(s, 92, 2) = '01' AND substr(s, $at_tenure, 1) = '3'
    AND try_cast(trim(substr(s, $at_rent, 8)) AS INT) > 0;
END FOR;

LOAD INTO 's3://vent-data/serve/rent_households.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/rent_households/' ORDER BY uf, year, household;

-- Each home is counted in its own area, type and size and in the totals over
-- them (`all`). The middle rent is the one half of the homes, not of the
-- answers, pay less than.
LOAD INTO 's3://vent-data/serve/rents.parquet' REPLACE AS
WITH h AS (
  SELECT year, uf, area, stratum, home_type,
         CASE WHEN bedrooms >= 3 THEN '3 or more' ELSE CAST(bedrooms AS VARCHAR) END AS bedrooms,
         rent_brl, homes, fetched_at
  FROM 's3://vent-data/lake/rent_households/'
), a AS (
  SELECT year, uf, 'all' AS area, home_type, bedrooms, rent_brl, homes, fetched_at FROM h
  UNION ALL SELECT year, uf, area, home_type, bedrooms, rent_brl, homes, fetched_at FROM h
  UNION ALL SELECT year, uf, stratum, home_type, bedrooms, rent_brl, homes, fetched_at FROM h
), t AS (
  SELECT * FROM a
  UNION ALL SELECT year, uf, area, 'all', bedrooms, rent_brl, homes, fetched_at FROM a
), b AS (
  SELECT * FROM t
  UNION ALL SELECT year, uf, area, home_type, 'all', rent_brl, homes, fetched_at FROM t
), r AS (
  SELECT *,
         sum(homes) OVER (PARTITION BY year, uf, area, home_type, bedrooms ORDER BY rent_brl) AS upto,
         sum(homes) OVER (PARTITION BY year, uf, area, home_type, bedrooms) AS total
  FROM b
)
SELECT year, uf, area, home_type, bedrooms,
       count(*) AS answers,
       CAST(round(sum(homes)) AS BIGINT) AS homes,
       min(CASE WHEN upto >= 0.25 * total THEN rent_brl END) AS low_quarter_brl,
       min(CASE WHEN upto >= 0.50 * total THEN rent_brl END) AS median_brl,
       min(CASE WHEN upto >= 0.75 * total THEN rent_brl END) AS high_quarter_brl,
       CAST(round(sum(rent_brl * homes) / sum(homes)) AS INT) AS mean_brl,
       max(fetched_at) AS fetched_at
FROM r
GROUP BY year, uf, area, home_type, bedrooms
ORDER BY uf, area, home_type, bedrooms, year;
