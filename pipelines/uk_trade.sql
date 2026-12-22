-- The UK's trade in goods month by month since 2018, from HM Revenue & Customs:
--   uk_trade            imports and exports by product (6 digits) and country:
--                       pounds and kg; one file a year
--   uk_trade_countries  the same by month and country alone, all years
-- A NULL product is trade whose code is kept secret or that is too small to be
-- told apart. Imports are valued as they arrive (CIF), exports as they leave (FOB).
-- Trade with the EU was gathered another way before 2021 (exports) and 2022
-- (imports), so those years do not compare well. The months are asked first by
-- windmill/fetch/uk_trade.ts and checked against the published totals. Open
-- Government Licence v3.0.

-- The folder of the prepared files and their months, comma-separated.
PARAM dir STRING;
PARAM months STRING;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/uk_trade/${ym}.parquet' REPLACE AS
  WITH t AS (
    SELECT CASE WHEN u.flow IN ('1', '3') THEN 'import' ELSE 'export' END AS flow, CAST(u.commodity AS INT) AS commodity, u.country AS id,
           CAST(u.gbp AS DOUBLE) AS gbp, CAST(NULLIF(u.kg, '') AS DOUBLE) AS kg
    FROM (SELECT * FROM '${dir}/${ym}.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) u
  )
  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, t.flow, NULLIF(c.code, '') AS country, max(c.country) AS country_name,
         CASE WHEN t.commodity >= 1000000 THEN substr(lpad(CAST(t.commodity AS VARCHAR), 8, '0'), 1, 6) END AS hs6,
         sum(t.gbp) AS gbp, sum(t.kg) AS kg, now() AS fetched_at
  FROM t LEFT JOIN (SELECT * FROM '${dir}/countries.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) c ON c.id = t.id
  GROUP BY t.flow, NULLIF(c.code, ''), CASE WHEN t.commodity >= 1000000 THEN substr(lpad(CAST(t.commodity AS VARCHAR), 8, '0'), 1, 6) END;
END FOR;

FOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/uk_trade/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/uk_trade/' WHERE year = CAST($y AS INT) ORDER BY country, flow, hs6, month;
END FOR;

LOAD INTO 's3://vent-data/serve/uk_trade_countries.parquet' REPLACE AS
SELECT country, max(country_name) AS country_name, flow, month, sum(gbp) AS gbp, sum(kg) AS kg, max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/uk_trade/'
GROUP BY country, flow, month
ORDER BY country, flow, month;
