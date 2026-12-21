-- US foreign trade in goods, month by month, from the Census Bureau's full files,
-- which begin in 2013:
--   us_trade_monthly        exports and imports by product (10 digits: Schedule B
--                           for exports, HTS for imports) and country: dollars,
--                           quantity, weight, and the duty charged; one file a year
--   us_trade_products       the same by month and product (6 digits, which every
--                           country shares, Brazil's NCM too), all years
--   us_trade_countries      the same by month and country alone
--   us_trade_codes          what each code of 2, 4 and 6 digits is
--   us_trade_country_names  the Census's country codes
-- Exports count foreign goods sent on; imports are all goods as they arrive
-- (general imports), valued without freight. Duty falls on what is released for
-- use (`released_usd`), so the average rate is duty over that. Weight is only of
-- goods that came or went by air or sea. The months' files are downloaded first
-- (windmill/fetch/us_trade.ts). US government work, public domain.

-- The folder of the downloaded files, their months, comma-separated, and the last.
PARAM dir STRING;
PARAM months STRING;
PARAM latest STRING;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/us_trade/${ym}.parquet' REPLACE AS
  WITH t AS (
    SELECT 'export' AS flow, substr(rec, 2, 10) AS code, substr(rec, 12, 4) AS country_code, CAST(substr(rec, 69, 15) AS BIGINT) AS usd, CAST(substr(rec, 39, 15) AS BIGINT) AS quantity,
           CAST(substr(rec, 99, 15) AS BIGINT) + CAST(substr(rec, 129, 15) AS BIGINT) AS air_sea_kg, CAST(NULL AS BIGINT) AS released_usd, CAST(NULL AS BIGINT) AS duty_usd
    FROM lines('${dir}/ex_${ym}.zip :: EXP_DETL.TXT')
    UNION ALL
    SELECT 'import', substr(rec, 1, 10), substr(rec, 11, 4), CAST(substr(rec, 179, 15) AS BIGINT), CAST(substr(rec, 149, 15) AS BIGINT), CAST(substr(rec, 239, 15) AS BIGINT) + CAST(substr(rec, 284, 15) AS BIGINT), CAST(substr(rec, 74, 15) AS BIGINT), CAST(substr(rec, 104, 15) AS BIGINT)
    FROM lines('${dir}/im_${ym}.zip :: IMP_DETL.TXT')
  )
  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, flow, code, country_code,
         sum(usd) AS usd, sum(quantity) AS quantity, sum(air_sea_kg) AS air_sea_kg, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd,
         now() AS fetched_at
  FROM t
  GROUP BY flow, code, country_code
  HAVING sum(usd) > 0 OR sum(released_usd) > 0;
END FOR;

FOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/us_trade_monthly/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/us_trade/' WHERE year = CAST($y AS INT) ORDER BY code, flow, month, country_code;
END FOR;

LOAD INTO 's3://vent-data/serve/us_trade_products.parquet' REPLACE AS
SELECT substr(code, 1, 6) AS hs6, flow, month, sum(usd) AS usd, sum(air_sea_kg) AS air_sea_kg, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd,
       max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/us_trade_monthly/'
GROUP BY substr(code, 1, 6), flow, month
ORDER BY hs6, flow, month;

LOAD INTO 's3://vent-data/serve/us_trade_countries.parquet' REPLACE AS
SELECT country_code, flow, month, sum(usd) AS usd, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd, max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/us_trade_monthly/'
GROUP BY country_code, flow, month
ORDER BY country_code, flow, month;

LOAD INTO 's3://vent-data/serve/us_trade_codes.parquet' REPLACE AS
SELECT trim(substr(rec, 1, 6)) AS code, length(trim(substr(rec, 1, 6))) AS digits, trim(substr(rec, 7, 150)) AS name, now() AS fetched_at
FROM lines('${dir}/ex_${latest}.zip :: HSDESC.TXT')
WHERE trim(rec) <> ''
ORDER BY code;

LOAD INTO 's3://vent-data/serve/us_trade_country_names.parquet' REPLACE AS
SELECT substr(rec, 1, 4) AS country_code, trim(substr(rec, 12, 50)) AS country, now() AS fetched_at
FROM lines('${dir}/ex_${latest}.zip :: COUNTRY.TXT')
WHERE trim(rec) <> ''
ORDER BY country_code;
